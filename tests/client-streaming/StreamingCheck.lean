import Grpc
import GrpcLeanin.Error
import GrpcLeanin.Body
import GrpcLeanin.Channel
import GrpcLeanin.Call
import GrpcLeanin.Unary
import GrpcLeanin.Stream
import TransportLeanin.Client
import Http.Client
import Http.Client.Config
import Http.Engine
import Http.Session.Transport
import Http.Value
import Http.Wire.Types
import Lean.Data.Json
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Sched.Executor
import Std.Time

/-!
Loopback behavior check for the `GrpcLeanin` streaming and bidirectional projection surface and
the raw HTTP/2 streaming transport boundary.

The executable starts the loopback fixtures (`tests/peers/cmd/grpcpeer` and
`tests/peers/cmd/rawpeer`), runs rows ST1–ST12 and RT1–RT5, prints `PASS <id>` or
`FAIL <id>: detail` for each row, and exits nonzero when any row fails. All traffic stays on
`127.0.0.1`; peer processes run under the offline Go environment with a per-run certificate
directory.

Run from the repository root:

```bash
nix develop "path:$PWD" -c bash -c 'lake build client-streaming-check && lake exe client-streaming-check'
```
-/

namespace ClientStreamingCheck

open GrpcLeanin

private def grpcPeerCommand : String :=
  "go run -C tests/peers ./cmd/grpcpeer"

private def rawPeerCommand : String :=
  "go run -C tests/peers ./cmd/rawpeer"

private def serverStreamPath : String :=
  "/leanin.grpc.test.Interop/ServerStream"

private def clientStreamPath : String :=
  "/leanin.grpc.test.Interop/ClientStream"

private def bidiEchoPath : String :=
  "/leanin.grpc.test.Interop/BidiEcho"

/-! ## Row result monad -/

/-- A check-row computation whose failure is a short diagnostic string. -/
private structure RowState (α : Type) where
  run : LeanIn.Task.Async (Except String α)

private instance : Monad RowState where
  pure value := ⟨pure (.ok value)⟩
  bind action next := ⟨⟨fun k ctx =>
    action.run.step (fun result ctx' =>
      match result with
      | .ok value => (next value).run.step k ctx'
      | .error detail => k (.error detail) ctx') ctx⟩⟩

private instance : MonadExcept String RowState where
  throw detail := ⟨pure (.error detail)⟩
  tryCatch action handler := ⟨⟨fun k ctx =>
    action.run.step (fun result ctx' =>
      match result with
      | .ok value => k (.ok value) ctx'
      | .error detail => (handler detail).run.step k ctx') ctx⟩⟩

private def ioAsync {α : Type} (action : IO α) : LeanIn.Task.Async α :=
  LeanIn.Task.Async.ofIO action

private def liftAsync {α : Type} (action : LeanIn.Task.Async α) : RowState α :=
  ⟨do
    let value ← action
    pure (.ok value)⟩

private def liftRowIO {α : Type} (action : IO α) : RowState α :=
  liftAsync (ioAsync action)

private def ensure (condition : Bool) (detail : String) : RowState Unit :=
  if condition then pure () else throw detail

private def spawnRow {α : Type} (row : RowState α) :
    RowState (LeanIn.Task.Task (Except String α)) :=
  liftAsync (LeanIn.Task.Async.spawn row.run)

private def awaitRowTask {α : Type} (task : LeanIn.Task.Task α) : RowState α :=
  liftAsync (LeanIn.Task.Async.await task)

/-- Lift an action whose failure is a typed `GrpcLeanin.Error`, keeping the `Except` as a value. -/
private def liftRaw {α : Type} (action : LeanIn.Task.Async (Except GrpcLeanin.Error α)) :
    RowState (Except GrpcLeanin.Error α) :=
  liftAsync action

private def showError (error : GrpcLeanin.Error) : String :=
  s!"code {reprStr (GrpcLeanin.Error.code error)} message {reprStr (GrpcLeanin.Error.message error)} raw {reprStr error}"

/-- Lift an action whose failure is a typed `GrpcLeanin.Error` into the row channel. -/
private def liftRow {α : Type} (action : LeanIn.Task.Async (Except GrpcLeanin.Error α)) :
    RowState α := do
  match ← liftRaw action with
  | .ok value => pure value
  | .error error => throw (showError error)

/-! ## Diagnostics -/

private def bytesEq (a b : ByteArray) : Bool :=
  a.toList == b.toList

private def bytesOfList (xs : List UInt8) : ByteArray :=
  xs.foldl (fun acc byte => acc.push byte) ByteArray.empty

private def fillBytes (n : Nat) (byte : UInt8) : ByteArray :=
  ByteArray.mk (Array.replicate n byte)

private def concatBytes (chunks : List ByteArray) : ByteArray :=
  chunks.foldl (fun acc chunk => acc ++ chunk) ByteArray.empty

private def hasSubstring (haystack needle : String) : Bool :=
  (haystack.toLower.splitOn needle).length > 1

private def containsWantRead (text : String) : Bool :=
  hasSubstring text "wantread"

private def statusParts (error : GrpcLeanin.Error) :
    Option (Grpc.Status × List Grpc.MetaEntry × List Grpc.MetaEntry × Bool ×
      Option GrpcLeanin.ErrorCause) :=
  match error with
  | .status status headers trailers trailersOnly cause =>
      some (status, headers, trailers, trailersOnly, cause)
  | _ => none

private def expectStatus (error : GrpcLeanin.Error) (code : Grpc.StatusCode)
    (predicate : Option GrpcLeanin.ErrorCause → Bool := fun _ => true) : Bool :=
  match statusParts error with
  | some (status, _, _, _, cause) => status.code == code && predicate cause
  | none => false

private def isSendRefusal (error : GrpcLeanin.Error) : Bool :=
  expectStatus error .failedPrecondition || expectStatus error .cancelled

private def isOwnerLaneError (error : GrpcLeanin.Error)
    (refusal : GrpcLeanin.OwnerLaneRefusal) : Bool :=
  match error with
  | .ownerLane actual => actual == refusal
  | _ => false

private def asciiMeta (name value : String) : Grpc.MetaEntry :=
  { name := name, value := .ascii value }

private def binMeta (name : String) (value : ByteArray) : Grpc.MetaEntry :=
  { name := name, value := .binary value }

private def metaValue (entries : List Grpc.MetaEntry) (name : String) :
    Option Grpc.MetadataValue :=
  (entries.find? fun entry => entry.name == name).map (·.value)

private def metaAscii (entries : List Grpc.MetaEntry) (name expected : String) : Bool :=
  match metaValue entries name with
  | some (.ascii value) => value == expected
  | _ => false

private def metaBinary (entries : List Grpc.MetaEntry) (name : String)
    (expected : ByteArray) : Bool :=
  match metaValue entries name with
  | some (.binary value) => bytesEq value expected
  | _ => false

/-! ## Fixture processes -/

private abbrev PeerChild := IO.Process.Child
  { stdin := .piped, stdout := .piped, stderr := .inherit }

private structure PeerReady where
  addr : String
  ca : String
  cert : String
  key : String

private structure Peer where
  child : PeerChild
  ready : PeerReady
  tempDir : System.FilePath

private inductive WatchOutcome (α : Type) where
  | value (value : α)
  | failure (detail : String)

private def withWatchdog {α : Type} (ms : UInt32) (label : String) (action : IO α) :
    IO α := do
  let promise ← IO.Promise.new (α := Option (WatchOutcome α))
  let _worker ← IO.asTask (do
    try
      let value ← action
      promise.resolve (some (.value value))
    catch error =>
      promise.resolve (some (.failure (toString error)))) _root_.Task.Priority.dedicated
  let _timer ← IO.asTask (do
    IO.sleep ms
    promise.resolve (some (.failure s!"watchdog timeout: {label} after {ms} ms")))
    _root_.Task.Priority.dedicated
  match ← IO.wait promise.result? with
  | some (some (.value value)) => pure value
  | some (some (.failure detail)) => throw (IO.userError detail)
  | _ => throw (IO.userError s!"watchdog: {label} resolved without an outcome")

private def readLineFrom (handle : IO.FS.Handle) (limit : Nat) : IO String := do
  let mut bytes : Array UInt8 := #[]
  let mut go := true
  while go && bytes.size < limit do
    let chunk ← handle.read 1
    if chunk.size == 0 then
      go := false
    else if chunk.get! 0 == 10 then
      go := false
    else
      bytes := bytes.push (chunk.get! 0)
  pure (String.fromUTF8? (ByteArray.mk bytes) |>.getD "")

private def takeUntilQuote (text : String) : String :=
  String.ofList (text.toList.takeWhile fun c => c != '"')

private def jsonStringField (line field : String) : Option String :=
  let key := "\"" ++ field ++ "\":\""
  match line.splitOn key with
  | [] => none
  | [_] => none
  | _ :: rest =>
      let tail := String.intercalate key rest
      let value := takeUntilQuote tail
      if value.isEmpty then none else some value

private def parseReady (line : String) : Option PeerReady := do
  let addr ← jsonStringField line "addr"
  let ca ← jsonStringField line "ca"
  let cert ← jsonStringField line "cert"
  let key ← jsonStringField line "key"
  pure { addr, ca, cert, key }

private def peerScript (command : String) (extraArgs : String) : String :=
  "set -e\n" ++
  "fifo=\"$1/peer-stdin.fifo\"\n" ++
  "mkfifo \"$fifo\"\n" ++
  command ++ " -cert-dir \"$1\"" ++ extraArgs ++ " < \"$fifo\" 3>&- &\n" ++
  "pid=$!\n" ++
  "exec 3>\"$fifo\"\n" ++
  "read -r _ || true\n" ++
  "exec 3>&-\n" ++
  "wait $pid\n"

private def startPeerWith (command : String) (extraArgs : String := "") : IO Peer := do
  let tempDir ← IO.FS.createTempDir
  let root ← IO.currentDir
  let child ←
    try
      IO.Process.spawn {
        cmd := "bash"
        args := #["-c", peerScript command extraArgs, "_", tempDir.toString]
        cwd := some root
        env := #[
          ("GOPROXY", some "off"),
          ("GOSUMDB", some "off"),
          ("GOWORK", some "off"),
          ("GOTOOLCHAIN", some "local") ]
        inheritEnv := true
        stdin := .piped
        stdout := .piped
        stderr := .inherit }
    catch error => do
      try IO.FS.removeDirAll tempDir catch _ => pure ()
      throw (IO.userError s!"could not start peer: {error}")
  let line ←
    try withWatchdog 20000 "peer ready line" (readLineFrom child.stdout 8192)
    catch error => do
      try child.kill catch _ => pure ()
      try let _ ← child.wait catch _ => pure ()
      try IO.FS.removeDirAll tempDir catch _ => pure ()
      throw error
  let text := line.trimAscii.toString
  match parseReady text with
  | some ready => pure { child := child, ready := ready, tempDir := tempDir }
  | none => do
      try child.kill catch _ => pure ()
      try let _ ← child.wait catch _ => pure ()
      try IO.FS.removeDirAll tempDir catch _ => pure ()
      throw (IO.userError s!"peer printed no valid ready line: {reprStr text}")

private def startPeer (command : String) : IO Peer :=
  startPeerWith command ""

private def stopPeerProcess (peer : Peer) : IO Unit := do
  try
    peer.child.stdin.putStr "stop\n"
    peer.child.stdin.flush
  catch _ => pure ()
  let finished ← IO.Promise.new (α := Option Bool)
  let _waiter ← IO.asTask (do
    try
      let _ ← peer.child.wait
      finished.resolve (some true)
    catch _ =>
      finished.resolve (some true)) _root_.Task.Priority.dedicated
  let _timer ← IO.asTask (do
    IO.sleep 5000
    finished.resolve (some false)) _root_.Task.Priority.dedicated
  let done ← match ← IO.wait finished.result? with
    | some (some finished) => pure finished
    | _ => pure false
  if !done then
    try peer.child.kill catch _ => pure ()
    try let _ ← peer.child.wait catch _ => pure ()

private def stopPeer (peer : Peer) : IO Unit := do
  stopPeerProcess peer
  try IO.FS.removeDirAll peer.tempDir catch _ => pure ()

/-! ## Worker-lane helpers -/

private def pinnedAction {α : Type} (action : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync (LeanIn.Task.EAsync.ofAsync action))

private def callOnWorker {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (action : LeanIn.Task.Async α) : LeanIn.Task.Async (Except String α) := do
  match ← LeanIn.Runtime.Pinned.startOn e worker (pinnedAction action) with
  | .error refusal => pure (.error s!"Pinned.startOn {worker} refused: {reprStr refusal}")
  | .ok entry =>
      match ← LeanIn.Runtime.PinnedEntry.await entry with
      | .completed value => pure (.ok value)
      | .failed cause => pure (.error s!"the pinned entry failed: {cause}")
      | .cancelled cause => pure (.error s!"the pinned entry was cancelled: {cause}")
      | .laneStopped => pure (.error "the pinned entry settled laneStopped")

private def callRow {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (action : LeanIn.Task.Async α) : RowState α :=
  ⟨callOnWorker e worker action⟩

private def onWorker {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (row : RowState α) : RowState α where
  run := ⟨fun k ctx =>
    (callOnWorker e worker row.run).step (fun result ctx' =>
      match result with
      | .ok value => k value ctx'
      | .error detail => k (.error detail) ctx') ctx⟩

/-- Run an action with a synthetic context naming a lane of `e`, without driving the executor.
Only used for action paths whose owner-lane check returns before touching the transport. -/
private def runWithBareLane {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap)
    (worker : Nat) (action : LeanIn.Task.Async α) : IO (Option α) := do
  let cell ← IO.mkRef (none : Option α)
  let cancel ← LeanIn.Task.Cancel.new
  let ctx := LeanIn.Task.Ctx.at cancel
    (fun _ _ => pure ()) (fun _ => pure ())
    (fun _ _ => pure (.refused : LeanIn.Sched.Executor.PinnedAdmission))
    (LeanIn.Sched.Executor.ownerToken e) {} worker
    (ownerIdentities := LeanIn.Runtime.ownerIdentities e)
  action.step (fun value _ => cell.set (some value)) ctx
  cell.get

/-- Run an action with a context that names no owner lane. -/
private def runUnbound {α : Type} (action : LeanIn.Task.Async α) : IO (Option α) := do
  let cell ← IO.mkRef (none : Option α)
  let cancel ← LeanIn.Task.Cancel.new
  let ctx := LeanIn.Task.Ctx.unbound cancel (fun _ => pure ())
  action.step (fun value _ => cell.set (some value)) ctx
  cell.get

private def ownerOp {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap)
    (action : LeanIn.Task.Async (Except GrpcLeanin.Error α)) : RowState α := do
  match ← callRow e 0 action with
  | .ok value => pure value
  | .error error => throw (showError error)

private def openChannelOn {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (peer : PeerReady) : RowState GrpcLeanin.Channel :=
  onWorker e worker do
    let hooks ← liftRowIO LeanIn.Runtime.Hooks.new
    let hc ← liftRowIO LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
    let controls ← liftRowIO (TransportLeanin.Controls.withoutStop hooks clock)
    let config : GrpcLeanin.ChannelConfig :=
      { authority := peer.addr,
        tls := { verification := { caFile := some peer.ca } } }
    let result ← liftRaw (ioAsync (GrpcLeanin.Channel.new e config clock (pure controls)))
    match result with
    | .ok channel => pure channel
    | .error error => throw s!"Channel.new failed: {showError error}"

private def expectOwnerLane {α : Type} (result : Except GrpcLeanin.Error α)
    (refusal : GrpcLeanin.OwnerLaneRefusal) (label : String) : RowState Unit := do
  match result with
  | .ok _ => throw s!"{label}: expected ownerLane {reprStr refusal}, got success"
  | .error error =>
      ensure (isOwnerLaneError error refusal)
        s!"{label}: expected ownerLane {reprStr refusal}, got {showError error}"

private def expectOwnerLaneOption {α : Type} (result : Option (Except GrpcLeanin.Error α))
    (refusal : GrpcLeanin.OwnerLaneRefusal) (label : String) : RowState Unit := do
  match result with
  | none => throw s!"{label}: owner check yielded instead of returning a typed refusal"
  | some (.ok _) => throw s!"{label}: expected ownerLane {reprStr refusal}, got success"
  | some (.error error) =>
      ensure (isOwnerLaneError error refusal)
        s!"{label}: expected ownerLane {reprStr refusal}, got {showError error}"

private def runWithExecutorN (workers : Nat)
    (program : LeanIn.Runtime.Executor 256 → RowState (Option GrpcLeanin.Channel)) :
    IO (Except String Unit) := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 workers
  let (_, result) ← LeanIn.Runtime.runCarriers e workers (program e).run
  match result with
  | .error detail => pure (.error detail)
  | .ok channel? =>
      match channel? with
      | none => pure (.ok ())
      | some channel =>
          match ← GrpcLeanin.Channel.close channel with
          | none => pure (.ok ())
          | some error => pure (.error s!"Channel.close returned error: {showError error}")

/-! ## Raw request and stream helpers -/

private abbrev PolicyFailure := Http.Session.StreamPolicyFailure TransportLeanin.Client.Error

private def liftPolicy {α : Type}
    (action : LeanIn.Task.Async (Except PolicyFailure α)) : RowState α := do
  match ← liftAsync action with
  | .ok value => pure value
  | .error failure => throw s!"stream failure: {reprStr failure}"

private def rawUrl (addr path : String) : RowState Http.Url := do
  match Http.Url.parse? ("https://" ++ addr ++ path) with
  | some url => pure url
  | none => throw s!"invalid raw peer URL: https://{addr}{path}"

private def rawStreamOptions : Http.Session.StreamOptions :=
  { retainBody := false
    followRedirects := false }

private def openRawStream (channel : GrpcLeanin.Channel) (addr path : String)
    (queue : GrpcLeanin.BodyQueue) : RowState TransportLeanin.Client.StreamHandle := do
  let url ← rawUrl addr path
  let request : Http.Request := {
    method := .post
    url := url
    headers := #[]
    body := ByteArray.empty
    bodySource := some (GrpcLeanin.BodyQueue.toHttpSource queue) }
  let result ← liftRaw (GrpcLeanin.Channel.openStream channel request .streaming rawStreamOptions)
  match result with
  | .ok handle => pure handle
  | .error error => throw s!"Channel.openStream failed: {showError error}"

private def streamNext (handle : TransportLeanin.Client.StreamHandle) :
    RowState (Option Http.Session.StreamEvent) :=
  liftPolicy (TransportLeanin.Client.StreamHandle.next? handle)

private def streamCancel (handle : TransportLeanin.Client.StreamHandle) : RowState Unit :=
  liftPolicy (TransportLeanin.Client.StreamHandle.cancel handle)

private def streamDeadline (handle : TransportLeanin.Client.StreamHandle) : RowState Unit :=
  liftPolicy (TransportLeanin.Client.StreamHandle.deadline handle)

private def queueSendOk (queue : GrpcLeanin.BodyQueue) (bytes : ByteArray)
    (label : String) : RowState Unit := do
  let result ← liftRowIO (GrpcLeanin.BodyQueue.send queue bytes)
  match result with
  | .ok () => pure ()
  | .error error => throw s!"{label}: BodyQueue.send failed: {reprStr error}"

private def awaitParkedAtLeast (queue : GrpcLeanin.BodyQueue) (count : Nat)
    (label : String) : RowState Unit := do
  let result ← liftRowIO do
    let maxPolls := 10000
    let mut polls := 0
    let mut parked ← GrpcLeanin.BodyQueue.parkedCount queue
    while parked < count && polls < maxPolls do
      IO.sleep 1
      polls := polls + 1
      parked ← GrpcLeanin.BodyQueue.parkedCount queue
    pure (parked, maxPolls)
  if result.1 < count then
    throw s!"{label}: parkedCount stayed {result.1} below {count} after {result.2} polls"
  else
    pure ()

private def awaitParkedZero (queue : GrpcLeanin.BodyQueue) (label : String) : RowState Unit := do
  let result ← liftRowIO do
    let maxPolls := 10000
    let mut polls := 0
    let mut parked ← GrpcLeanin.BodyQueue.parkedCount queue
    while parked != 0 && polls < maxPolls do
      IO.sleep 1
      polls := polls + 1
      parked ← GrpcLeanin.BodyQueue.parkedCount queue
    pure (parked, maxPolls)
  if result.1 != 0 then
    throw s!"{label}: parkedCount stayed {result.1} after {result.2} polls"

private def describeStreamHeaders (headers : Array Http.Header) : String :=
  reprStr (headers.toList.map fun h => (h.name, h.value))

private def headerValueEq (headers : Array Http.Header) (name expected : String) : Bool :=
  match headers.find? (fun h => h.nameEq name) with
  | some h => h.value == expected
  | none => false

private def headersExact (headers : Array Http.Header) (expected : List (String × String)) : Bool :=
  let actual := headers.toList.map fun h => (h.name, h.value)
  actual.length == expected.length &&
    expected.all fun (name, value) =>
      match actual.find? (fun p => p.1 == name) with
      | some p => p.2 == value
      | none => false

private def describeEvent? : Option Http.Session.StreamEvent → String
  | none => "none"
  | some (.head response) =>
      s!"head(status={response.status.code}, headers={describeStreamHeaders response.headers})"
  | some (.data bytes) => s!"data({bytes.size} octets)"
  | some (.trailers fields) => s!"trailers({describeStreamHeaders fields})"
  | some .end => "end"
  | some (.piece _) => "piece"
  | some (.message bytes) => s!"message({bytes.size} octets)"

private def expectHeadEvent (label : String)
    (event? : Option Http.Session.StreamEvent) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) : RowState Unit := do
  match event? with
  | some (.head response) =>
      ensure (response.status.code == expectedStatus)
        s!"{label}: expected head status {expectedStatus}, got {response.status.code}"
      ensure (headersExact response.headers expectedHeaders)
        s!"{label}: expected head headers {reprStr expectedHeaders}, got {describeStreamHeaders response.headers}"
  | other => throw s!"{label}: expected head event, got {describeEvent? other}"

private def expectDataEvent (label : String)
    (event? : Option Http.Session.StreamEvent) (expected : ByteArray) : RowState Unit := do
  match event? with
  | some (.data bytes) =>
      ensure (bytesEq bytes expected)
        s!"{label}: expected {expected.size} data octets, got {bytes.size} differing octets"
  | other => throw s!"{label}: expected data event, got {describeEvent? other}"

private def expectTrailersField (label : String)
    (event? : Option Http.Session.StreamEvent) (name expected : String) : RowState Unit := do
  match event? with
  | some (.trailers fields) =>
      ensure (headerValueEq fields name expected)
        s!"{label}: expected trailer {name}: {expected}, got {describeStreamHeaders fields}"
  | other => throw s!"{label}: expected trailers event, got {describeEvent? other}"

private def expectEndEvent (label : String)
    (event? : Option Http.Session.StreamEvent) : RowState Unit := do
  match event? with
  | some .end => pure ()
  | other => throw s!"{label}: expected end event, got {describeEvent? other}"

private def expectNextNone (label : String)
    (event? : Option Http.Session.StreamEvent) : RowState Unit := do
  match event? with
  | none => pure ()
  | other => throw s!"{label}: expected none, got {describeEvent? other}"

/-! ## Raw frame log parsing -/

private structure WireFrame where
  seq : Nat
  direction : String
  type : String
  flags : Nat
  flagNames : List String
  streamId : Nat
  length : Nat
  payload : ByteArray
  headers : List (String × String)
deriving Repr

private def jsonOptional (json : Lean.Json) (field : String) : Option Lean.Json :=
  match json.getObjVal? field with
  | .ok value => some value
  | .error _ => none

private def jsonStringOpt (json : Lean.Json) (field : String) : Option String :=
  match jsonOptional json field with
  | some (.str value) => some value
  | _ => none

private def parseHeaderJson (json : Lean.Json) : Option (String × String) :=
  match json.getObjValAs? String "name", json.getObjValAs? String "value" with
  | .ok name, .ok value => some (name, value)
  | _, _ => none

private def parseWireFrame (line : String) : Except String WireFrame := do
  let json ← Lean.Json.parse line
  let _ ← json.getObj?
  let direction ← json.getObjValAs? String "direction"
  let seq ← json.getObjValAs? Nat "seq"
  let ty ← json.getObjValAs? String "type"
  let flags ← json.getObjValAs? Nat "flags"
  let streamId ← json.getObjValAs? Nat "stream_id"
  let length ← json.getObjValAs? Nat "length"
  let flagNames :=
    match jsonOptional json "flag_names" with
    | some (.arr items) =>
        items.toList.filterMap fun item =>
          match item with
          | .str value => some value
          | _ => none
    | _ => []
  let payload :=
    match jsonStringOpt json "payload" with
    | some encoded =>
        match Grpc.decodeBase64 encoded with
        | .ok bytes => bytes
        | .error _ => ByteArray.empty
    | none => ByteArray.empty
  let headers :=
    match jsonOptional json "headers" with
    | some (.arr items) => items.toList.filterMap parseHeaderJson
    | _ => []
  pure { seq, direction, type := ty, flags, flagNames, streamId, length, payload, headers }

private def readFramesFile (path : System.FilePath) : IO (Except String (List WireFrame)) := do
  let text ← IO.FS.readFile path
  let lines := (text.splitOn "\n").filter fun line => !line.trimAscii.toString.isEmpty
  let mut frames : Array WireFrame := #[]
  for line in lines do
    match parseWireFrame line with
    | .ok frame => frames := frames.push frame
    | .error detail =>
        return .error s!"frame log parse failed: {detail} in line {line}"
  pure (.ok frames.toList)

private def stopRawPeerAndReadFrames (peer : Peer) :
    IO (Except String (List WireFrame)) := do
  stopPeerProcess peer
  let framesPath := peer.tempDir / "frames.jsonl"
  let result ←
    try readFramesFile framesPath
    catch error => pure (.error s!"could not read frame log: {error}")
  try IO.FS.removeDirAll peer.tempDir catch _ => pure ()
  pure result

private def frameHasFlag (frame : WireFrame) (name : String) : Bool :=
  frame.flagNames.contains name ||
    (name == "END_STREAM" && (frame.flags % 2 == 1)) ||
    (name == "END_HEADERS" && ((frame.flags / 4) % 2 == 1)) ||
    (name == "ACK" && (frame.flags % 2 == 1))

private def frameHeaderValue (frame : WireFrame) (name : String) : Option String :=
  (frame.headers.find? fun entry => entry.1 == name).map (·.2)

private def indexWhere {α : Type} (items : List α) (predicate : α → Bool) : Option Nat :=
  let rec go (index : Nat) (rest : List α) : Option Nat :=
    match rest with
    | [] => none
    | item :: tail => if predicate item then some index else go (index + 1) tail
  go 0 items

private def requestStreamIds (frames : List WireFrame) (path : String) : List Nat :=
  let ids := frames.filterMap fun frame =>
    if frame.direction == "recv" && frame.type == "HEADERS" &&
        frameHeaderValue frame ":path" == some path then
      some frame.streamId
    else
      none
  ids.foldl (fun acc id => if acc.contains id then acc else acc ++ [id]) []

private def recvDataConcat (frames : List WireFrame) (streamId : Nat) : ByteArray :=
  (frames.filter fun frame =>
      frame.direction == "recv" && frame.type == "DATA" && frame.streamId == streamId)
    |>.foldl (fun acc frame => acc ++ frame.payload) ByteArray.empty

private def sendDataConcat (frames : List WireFrame) (streamId : Nat) : ByteArray :=
  (frames.filter fun frame =>
      frame.direction == "send" && frame.type == "DATA" && frame.streamId == streamId)
    |>.foldl (fun acc frame => acc ++ frame.payload) ByteArray.empty

private def readU32BE? (bytes : ByteArray) : Option Nat :=
  if bytes.size != 4 then none
  else
    let b0 := (bytes.get! 0).toNat
    let b1 := (bytes.get! 1).toNat
    let b2 := (bytes.get! 2).toNat
    let b3 := (bytes.get! 3).toNat
    some ((((b0 * 256 + b1) * 256 + b2) * 256 + b3) % 0x80000000)

private def windowUpdateIncrements (frames : List WireFrame) (streamId : Nat) :
    Except String (List Nat) := do
  let updateFrames := frames.filter fun frame =>
    frame.direction == "recv" && frame.type == "WINDOW_UPDATE" && frame.streamId == streamId
  let mut increments : List Nat := []
  for frame in updateFrames do
    match readU32BE? frame.payload with
    | some increment => increments := increments ++ [increment]
    | none => throw s!"stream {streamId}: malformed WINDOW_UPDATE payload of {frame.payload.size} octets"
  pure increments

private def sumNat (xs : List Nat) : Nat :=
  xs.foldl (· + ·) 0

private def listOfFramesTrace (frames : List WireFrame) : String :=
  String.intercalate "\n" (frames.map fun frame =>
    s!"frame seq={frame.seq} direction={frame.direction} type={frame.type} stream={frame.streamId} flags={reprStr frame.flagNames} headers={reprStr frame.headers} payload={frame.payload.size}")

/-! ## Rows ST1–ST4 -/

private def rowST1 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    onWorker e 0 do
      let options : CallOptions := {
        metadata := [
          asciiMeta "x-grpc-test-count" "3",
          asciiMeta "x-echo-meta" "stream-metadata" ] }
      let payload := "server-stream-payload".toUTF8
      let stream ← liftRow (ServerStream.open channel serverStreamPath payload options)
      for index in List.range 3 do
        let next ← liftRow (ServerStream.receiveNext stream)
        match next with
        | some bytes =>
            ensure (bytesEq bytes payload)
              s!"receiveNext {index}: payload differs from request"
        | none => throw s!"receiveNext {index}: expected a payload, got none"
      match ← liftRow (ServerStream.receiveNext stream) with
      | none => pure ()
      | some _ => throw "receiveNext after three messages did not return none"
      let info ← liftRow (ServerStream.terminal stream)
      ensure (info.status.code == .ok)
        s!"terminal status was {reprStr info.status.code}, expected ok"
      ensure (!info.trailersOnly) "OK terminal response was marked trailers-only"
      ensure (metaAscii info.headers "x-echo-meta" "stream-metadata")
        "response headers lack echoed x-echo-meta metadata"
      ensure (metaAscii info.trailers "x-echo-meta" "stream-metadata")
        "response trailers lack echoed x-echo-meta metadata"
      pure (some channel)

private def rowST2 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    onWorker e 0 do
      let options : CallOptions := {
        metadata := [asciiMeta "x-grpc-test-count" "0"] }
      let stream ← liftRow (ServerStream.open channel serverStreamPath "zero".toUTF8 options)
      match ← liftRow (ServerStream.receiveNext stream) with
      | none => pure ()
      | some _ => throw "zero-count server stream delivered a message"
      let info ← liftRow (ServerStream.terminal stream)
      ensure (info.status.code == .ok)
        s!"terminal status was {reprStr info.status.code}, expected ok"
      ensure (!info.trailersOnly) "OK zero-message terminal response was marked trailers-only"
      pure (some channel)

private def rowST3 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    onWorker e 0 do
      let stream ← liftRow (ClientStream.open channel clientStreamPath)
      let p1 := "client-payload-one".toUTF8
      let p2 := "client-payload-two".toUTF8
      let p3 := "client-payload-three".toUTF8
      liftRow (ClientStream.send stream p1)
      liftRow (ClientStream.send stream p2)
      liftRow (ClientStream.send stream p3)
      liftRow (ClientStream.closeSend stream)
      let reply ← liftRow (ClientStream.reply stream)
      ensure (bytesEq reply.payload (p1 ++ p2 ++ p3))
        "reply payload differs from the concatenated request payloads"
      ensure (reply.info.status.code == .ok)
        s!"reply status was {reprStr reply.info.status.code}, expected ok"
      match ← liftRaw (ClientStream.send stream "late-send".toUTF8) with
      | .ok () => throw "late send after reply was accepted"
      | .error error =>
          ensure (isSendRefusal error)
            s!"late send expected failedPrecondition or cancelled status, got {showError error}"
      pure (some channel)

private def rowST4 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    onWorker e 0 do
      let stream ← liftRow (ClientStream.open channel clientStreamPath)
      liftRow (ClientStream.closeSend stream)
      let reply ← liftRow (ClientStream.reply stream)
      ensure (reply.payload.size == 0)
        s!"zero-message reply had {reply.payload.size} payload octets, expected 0"
      ensure (reply.info.status.code == .ok)
        s!"reply status was {reprStr reply.info.status.code}, expected ok"
      pure (some channel)

/-! ## Rows ST5–ST8 -/

private def rowST5 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    onWorker e 0 do
      let options : CallOptions := {
        metadata := [asciiMeta "x-grpc-test-delay-ms" "60000"] }
      let stream ← liftRow (ClientStream.open channel clientStreamPath options)
      let chunk := fillBytes 16384 0x5A
      let (accepted, refusal?) ← (List.range 64).foldlM
        (fun (acc : Nat × Option GrpcLeanin.Error) _ => do
          match acc.2 with
          | some _ => pure acc
          | none =>
              match ← liftRaw (ClientStream.send stream chunk) with
              | .ok () => pure (acc.1 + 1, none)
              | .error error => pure (acc.1, some error))
        (0, none)
      let refusal ← match refusal? with
        | some error => pure error
        | none =>
            throw s!"bounded send pump reached 64 sends without a typed refusal ({accepted} accepted)"
      ensure (accepted >= 1) "bounded send pump accepted no sends before refusal"
      ensure (expectStatus refusal .resourceExhausted (fun cause =>
          match cause with
          | some (.bodyLimit _) => true
          | _ => false))
        s!"backpressure refusal expected resourceExhausted/bodyLimit, got {showError refusal}"
      liftRow (ClientStream.cancel stream)
      match ← liftRaw (ClientStream.send stream chunk) with
      | .ok () => throw "late send after cancel was accepted"
      | .error error =>
          ensure (isSendRefusal error)
            s!"late send after cancel expected typed refusal, got {showError error}"
      let siblingPayload := "sibling-after-backpressure".toUTF8
      let sibling ← liftRow
        (ServerStream.open channel serverStreamPath siblingPayload {
          metadata := [asciiMeta "x-grpc-test-count" "2"] })
      for index in List.range 2 do
        match ← liftRow (ServerStream.receiveNext sibling) with
        | some bytes =>
            ensure (bytesEq bytes siblingPayload)
              s!"sibling receiveNext {index}: payload differs"
        | none => throw s!"sibling receiveNext {index}: expected payload, got none"
      match ← liftRow (ServerStream.receiveNext sibling) with
      | none => pure ()
      | some _ => throw "sibling server stream did not end after two messages"
      let info ← liftRow (ServerStream.terminal sibling)
      ensure (info.status.code == .ok)
        s!"sibling terminal status was {reprStr info.status.code}, expected ok"
      pure (some channel)

private def rowST6 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    onWorker e 0 do
      let call ← liftRow (BidiCall.open channel bidiEchoPath)
      let p1 := "bidi-payload-one".toUTF8
      let p2 := "bidi-payload-two".toUTF8
      liftRow (BidiCall.send call p1)
      match ← liftRow (BidiCall.receiveNext call) with
      | some bytes =>
          ensure (bytesEq bytes p1) "first interleaved echo differs from P1"
      | none => throw "first receiveNext before closeSend returned none"
      liftRow (BidiCall.send call p2)
      match ← liftRow (BidiCall.receiveNext call) with
      | some bytes =>
          ensure (bytesEq bytes p2) "second interleaved echo differs from P2"
      | none => throw "second receiveNext before closeSend returned none"
      liftRow (BidiCall.closeSend call)
      match ← liftRow (BidiCall.receiveNext call) with
      | none => pure ()
      | some _ => throw "receiveNext after closeSend did not return none"
      let info ← liftRow (BidiCall.terminal call)
      ensure (info.status.code == .ok)
        s!"terminal status was {reprStr info.status.code}, expected ok"
      ensure (!info.trailersOnly) "bidi terminal response was marked trailers-only"
      pure (some channel)

private def rowST7 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    onWorker e 0 do
      let call ← liftRow (BidiCall.open channel bidiEchoPath)
      liftRow (BidiCall.closeSend call)
      match ← liftRow (BidiCall.receiveNext call) with
      | none => pure ()
      | some _ => throw "zero-message bidi receiveNext delivered a message"
      let info ← liftRow (BidiCall.terminal call)
      ensure (info.status.code == .ok)
        s!"terminal status was {reprStr info.status.code}, expected ok"
      ensure (!info.trailersOnly) "zero-message bidi terminal response was marked trailers-only"
      pure (some channel)

private def rowST8 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    onWorker e 0 do
      let serverPayload := "concurrent-server-payload".toUTF8
      let cP1 := "concurrent-client-one".toUTF8
      let cP2 := "concurrent-client-two".toUTF8
      let bP1 := "concurrent-bidi-one".toUTF8
      let bP2 := "concurrent-bidi-two".toUTF8
      let serverRow : RowState Unit := do
        let stream ← liftRow
          (ServerStream.open channel serverStreamPath serverPayload {
            metadata := [asciiMeta "x-grpc-test-count" "1"] })
        match ← liftRow (ServerStream.receiveNext stream) with
        | some bytes =>
            ensure (bytesEq bytes serverPayload) "server stream payload differs"
        | none => throw "server stream received no payload"
        match ← liftRow (ServerStream.receiveNext stream) with
        | none => pure ()
        | some _ => throw "server stream did not end after one payload"
        let info ← liftRow (ServerStream.terminal stream)
        ensure (info.status.code == .ok)
          s!"server stream terminal status was {reprStr info.status.code}"
        ensure (!info.trailersOnly) "server stream terminal was marked trailers-only"
      let clientRow : RowState Unit := do
        let stream ← liftRow (ClientStream.open channel clientStreamPath)
        liftRow (ClientStream.send stream cP1)
        liftRow (ClientStream.send stream cP2)
        liftRow (ClientStream.closeSend stream)
        let reply ← liftRow (ClientStream.reply stream)
        ensure (bytesEq reply.payload (cP1 ++ cP2))
          "concurrent client stream reply differs from concatenated payloads"
        ensure (reply.info.status.code == .ok)
          s!"concurrent client stream status was {reprStr reply.info.status.code}"
      let bidiRow : RowState Unit := do
        let call ← liftRow (BidiCall.open channel bidiEchoPath)
        liftRow (BidiCall.send call bP1)
        match ← liftRow (BidiCall.receiveNext call) with
        | some bytes => ensure (bytesEq bytes bP1) "bidi first echo differs"
        | none => throw "bidi first receiveNext returned none"
        liftRow (BidiCall.send call bP2)
        match ← liftRow (BidiCall.receiveNext call) with
        | some bytes => ensure (bytesEq bytes bP2) "bidi second echo differs"
        | none => throw "bidi second receiveNext returned none"
        liftRow (BidiCall.closeSend call)
        match ← liftRow (BidiCall.receiveNext call) with
        | none => pure ()
        | some _ => throw "bidi receiveNext after closeSend delivered a message"
        let info ← liftRow (BidiCall.terminal call)
        ensure (info.status.code == .ok)
          s!"bidi terminal status was {reprStr info.status.code}"
        ensure (!info.trailersOnly) "bidi terminal was marked trailers-only"
      let hServer ← spawnRow serverRow
      let hClient ← spawnRow clientRow
      let hBidi ← spawnRow bidiRow
      let serverResult ← awaitRowTask hServer
      let clientResult ← awaitRowTask hClient
      let bidiResult ← awaitRowTask hBidi
      let errors :=
        (match serverResult with
          | .error detail => [s!"server: {detail}"]
          | .ok () => []) ++
        (match clientResult with
          | .error detail => [s!"client: {detail}"]
          | .ok () => []) ++
        (match bidiResult with
          | .error detail => [s!"bidi: {detail}"]
          | .ok () => [])
      let detail := String.intercalate "; " errors
      if errors.isEmpty then
        liftRowIO (IO.println "ST8 wantRead: none observed")
      else
        if containsWantRead detail then
          liftRowIO (IO.println s!"ST8 wantRead: {detail}")
        else
          liftRowIO (IO.println "ST8 wantRead: none observed")
        throw detail
      pure (some channel)

/-! ## Rows ST9–ST12 -/

private def rowST9 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    onWorker e 0 do
      let options : CallOptions := {
        metadata := [
          asciiMeta "x-grpc-test-trailers-only" "1",
          asciiMeta "x-grpc-test-status" "3",
          asciiMeta "x-grpc-test-message" "bad",
          asciiMeta "x-echo-note" "present" ] }
      let stream ← liftRow (ServerStream.open channel serverStreamPath "req".toUTF8 options)
      let checkError : Except GrpcLeanin.Error (Option ByteArray) → RowState Unit
        | .ok _ => throw "trailers-only response delivered a message"
        | .error error =>
            match statusParts error with
            | none => throw s!"expected Error.status, got {showError error}"
            | some (status, headers, trailers, trailersOnly, _) => do
                ensure (status.code == .invalidArgument)
                  s!"expected invalidArgument, got {reprStr status.code}"
                ensure (status.message == "bad")
                  s!"expected message \"bad\", got {reprStr status.message}"
                ensure trailersOnly "trailers-only response was not classified trailers-only"
                ensure trailers.isEmpty
                  s!"expected empty trailers, got {reprStr trailers}"
                ensure (metaAscii headers "x-echo-note" "present")
                  "response headers lack echoed x-echo-note: present metadata"
                ensure (metaValue headers "grpc-status").isNone
                  "response headers contain reserved grpc-status metadata"
      let nextOutcome ← liftRaw (ServerStream.receiveNext stream)
      checkError nextOutcome
      pure (some channel)

private def rowST10 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    onWorker e 0 do
      let targetOptions : CallOptions := {
        metadata := [asciiMeta "x-grpc-test-delay-ms" "5000"] }
      let target ← liftRow (BidiCall.open channel bidiEchoPath targetOptions)
      liftRow (BidiCall.send target "cancel-target".toUTF8)
      let siblingPayload := "sibling-after-cancel".toUTF8
      let sibling ← liftRow
        (ServerStream.open channel serverStreamPath siblingPayload {
          metadata := [asciiMeta "x-grpc-test-count" "1"] })
      liftRow (BidiCall.cancel target)
      let checkCancelled {α : Type} (label : String)
          (outcome : Except GrpcLeanin.Error α) : RowState Unit := do
        match outcome with
        | .ok _ => throw s!"{label}: expected cancelled error, got success"
        | .error error =>
            ensure (expectStatus error .cancelled (fun cause =>
              match cause with
              | some .cancelled => true
              | _ => false))
              s!"{label}: expected cancelled/cancelled, got {showError error}"
      checkCancelled "target receiveNext" (← liftRaw (BidiCall.receiveNext target))
      checkCancelled "target terminal" (← liftRaw (BidiCall.terminal target))
      match ← liftRaw (BidiCall.send target "late-after-cancel".toUTF8) with
      | .ok () => throw "late send after cancel was accepted"
      | .error error =>
          ensure (isSendRefusal error)
            s!"late send expected typed refusal, got {showError error}"
      match ← liftRow (ServerStream.receiveNext sibling) with
      | some bytes =>
          ensure (bytesEq bytes siblingPayload) "sibling payload differs"
      | none => throw "sibling server stream delivered no payload"
      match ← liftRow (ServerStream.receiveNext sibling) with
      | none => pure ()
      | some _ => throw "sibling server stream delivered more than one payload"
      let info ← liftRow (ServerStream.terminal sibling)
      ensure (info.status.code == .ok)
        s!"sibling terminal status was {reprStr info.status.code}"
      pure (some channel)

private def rowST11 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    onWorker e 0 do
      let manualTime := CallTime.manual (pure 0) (fun _ => pure ())
      let targetOptions : CallOptions := {
        metadata := [asciiMeta "x-grpc-test-delay-ms" "5000"]
        timeout? := some { nanoseconds := 1000000000 }
        time? := some manualTime }
      let target ← liftRow (BidiCall.open channel bidiEchoPath targetOptions)
      let siblingPayload := "sibling-after-deadline-stream".toUTF8
      let sibling ← liftRow
        (ServerStream.open channel serverStreamPath siblingPayload {
          metadata := [asciiMeta "x-grpc-test-count" "1"] })
      match ← liftRaw (BidiCall.receiveNext target) with
      | .ok _ => throw "deadline target returned a message instead of a deadline error"
      | .error error =>
          ensure (expectStatus error .deadlineExceeded (fun cause =>
            match cause with
            | some .deadline => true
            | _ => false))
            s!"expected deadlineExceeded/deadline, got {showError error}"
      match ← liftRow (ServerStream.receiveNext sibling) with
      | some bytes =>
          ensure (bytesEq bytes siblingPayload) "sibling payload differs"
      | none => throw "sibling server stream delivered no payload"
      match ← liftRow (ServerStream.receiveNext sibling) with
      | none => pure ()
      | some _ => throw "sibling server stream delivered more than one payload"
      let info ← liftRow (ServerStream.terminal sibling)
      ensure (info.status.code == .ok)
        s!"sibling terminal status was {reprStr info.status.code}"
      pure (some channel)

private def rowST12 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 2 fun e => do
    let channel ← openChannelOn e 0 peer
    -- ServerStream: foreign receiveNext is refused; owner completes normally.
    let serverPayload := "owner-server-stream".toUTF8
    let server ← ownerOp e
      (ServerStream.open channel serverStreamPath serverPayload {
        metadata := [asciiMeta "x-grpc-test-count" "1"] })
    expectOwnerLane
      (← callRow e 1 (ServerStream.receiveNext server))
      .wrongWorker "ServerStream.receiveNext on worker 1"
    match ← ownerOp e (ServerStream.receiveNext server) with
    | some bytes =>
        ensure (bytesEq bytes serverPayload) "owner server stream payload differs"
    | none => throw "owner server stream received no payload"
    match ← ownerOp e (ServerStream.receiveNext server) with
    | none => pure ()
    | some _ => throw "owner server stream delivered more than one payload"
    let serverInfo ← ownerOp e (ServerStream.terminal server)
    ensure (serverInfo.status.code == .ok)
      s!"owner server stream terminal was {reprStr serverInfo.status.code}"
    -- BidiCall: foreign owner-bound operations refused; owner response and terminal intact.
    let bidiPayload := "owner-bidi-payload".toUTF8
    let bidi ← ownerOp e (BidiCall.open channel bidiEchoPath)
    ownerOp e (BidiCall.send bidi bidiPayload)
    expectOwnerLane
      (← callRow e 1 (BidiCall.receiveNext bidi))
      .wrongWorker "BidiCall.receiveNext on worker 1"
    expectOwnerLane
      (← callRow e 1 (BidiCall.terminal bidi))
      .wrongWorker "BidiCall.terminal on worker 1"
    expectOwnerLane
      (← callRow e 1 (BidiCall.cancel bidi))
      .wrongWorker "BidiCall.cancel on worker 1"
    expectOwnerLane
      (← callRow e 1 (BidiCall.deadline bidi))
      .wrongWorker "BidiCall.deadline on worker 1"
    let e2 ← liftRowIO (LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1)
    let foreignLane ← liftRowIO (runWithBareLane e2 0 (BidiCall.receiveNext bidi))
    expectOwnerLaneOption foreignLane .wrongExecutor "BidiCall.receiveNext on foreign executor"
    let unbound ← liftRowIO (runUnbound (BidiCall.deadline bidi))
    expectOwnerLaneOption unbound .unboundContext "BidiCall.deadline with unbound context"
    match ← ownerOp e (BidiCall.receiveNext bidi) with
    | some bytes =>
        ensure (bytesEq bytes bidiPayload) "owner bidi payload differs after foreign attempts"
    | none => throw "owner bidi receiveNext returned none"
    ownerOp e (BidiCall.closeSend bidi)
    match ← ownerOp e (BidiCall.receiveNext bidi) with
    | none => pure ()
    | some _ => throw "owner bidi receiveNext delivered a second message"
    let bidiInfo ← ownerOp e (BidiCall.terminal bidi)
    ensure (bidiInfo.status.code == .ok)
      s!"owner bidi terminal status was {reprStr bidiInfo.status.code}"
    -- ClientStream: foreign reply is refused after the documented idempotent half-close and
    -- consumes no response or terminal state; owner reply still completes.
    let clientPayload := "owner-client-payload".toUTF8
    let client ← ownerOp e (ClientStream.open channel clientStreamPath)
    ownerOp e (ClientStream.send client clientPayload)
    expectOwnerLane
      (← callRow e 1 (ClientStream.reply client))
      .wrongWorker "ClientStream.reply on worker 1"
    let reply ← ownerOp e (ClientStream.reply client)
    ensure (bytesEq reply.payload clientPayload)
      "owner client-stream reply differs after foreign reply attempt"
    ensure (reply.info.status.code == .ok)
      s!"owner client-stream status was {reprStr reply.info.status.code}"
    -- Foreign queue-only send/closeSend on a separate handle enqueue and the owner completes.
    let queuedPayload := "foreign-queued-client-payload".toUTF8
    let queuedClient ← ownerOp e (ClientStream.open channel clientStreamPath)
    let foreignSend ← callRow e 1 (ClientStream.send queuedClient queuedPayload)
    match foreignSend with
    | .ok () => pure ()
    | .error error =>
        throw s!"foreign ClientStream.send should be queue-only, got {showError error}"
    let foreignClose ← callRow e 1 (ClientStream.closeSend queuedClient)
    match foreignClose with
    | .ok () => pure ()
    | .error error =>
        throw s!"foreign ClientStream.closeSend should be queue-only, got {showError error}"
    let queuedReply ← ownerOp e (ClientStream.reply queuedClient)
    ensure (bytesEq queuedReply.payload queuedPayload)
      "owner reply payload differs after foreign queue sends"
    ensure (queuedReply.info.status.code == .ok)
      s!"owner queued client-stream status was {reprStr queuedReply.info.status.code}"
    pure (some channel)

/-! ## Rows RT1–RT5 -/

private def combineRowChecks (opResult : Except String Unit)
    (framesResult : Except String (List WireFrame))
    (frameCheck : List WireFrame → Except String Unit) : Except String Unit :=
  match opResult with
  | .error detail => .error detail
  | .ok () =>
      match framesResult with
      | .error detail => .error detail
      | .ok frames => frameCheck frames

private def rowRT1 : IO (Except String Unit) := do
  let peer ← startPeerWith rawPeerCommand " -frames \"$1/frames.jsonl\""
  let ready := peer.ready
  let opResult ←
    try
      runWithExecutorN 1 fun e => do
        let channel ← openChannelOn e 0 ready
        onWorker e 0 do
          let queue ← liftRowIO (GrpcLeanin.BodyQueue.new 16)
          queueSendOk queue "req".toUTF8 "RT1 request body"
          let handle ← openRawStream channel ready.addr "/script/early" queue
          let headEvent ← streamNext handle
          expectHeadEvent "RT1 head" headEvent 200 [("content-type", "text/plain")]
          let dataEvent ← streamNext handle
          expectDataEvent "RT1 early data" dataEvent "early".toUTF8
          liftRowIO (GrpcLeanin.BodyQueue.closeSend queue)
          let trailersEvent ← streamNext handle
          expectTrailersField "RT1 trailers" trailersEvent "x-script" "early"
          let endEvent ← streamNext handle
          expectEndEvent "RT1 end" endEvent
          let noneEvent ← streamNext handle
          expectNextNone "RT1 final next" noneEvent
          pure (some channel)
    catch error => pure (.error s!"exception: {error}")
  let framesResult ← stopRawPeerAndReadFrames peer
  pure (combineRowChecks opResult framesResult checkRT1Frames)
where
  checkRT1Frames (frames : List WireFrame) : Except String Unit := do
    let streamIds := requestStreamIds frames "/script/early"
    let streamId ← match streamIds with
      | [id] => pure id
      | _ => throw s!"expected one /script/early request stream, got {streamIds}"
    let onStream := frames.filter (·.streamId == streamId)
    let requestHeadIdx ← match indexWhere onStream fun frame =>
        frame.direction == "recv" && frame.type == "HEADERS" &&
          frameHeaderValue frame ":path" == some "/script/early" with
      | some index => pure index
      | none => throw "frame log lacks the request HEADERS for /script/early"
    let requestEndIdx ← match indexWhere onStream fun frame =>
        frame.direction == "recv" && frameHasFlag frame "END_STREAM" with
      | some index => pure index
      | none => throw "frame log lacks the request END_STREAM frame"
    let responseHeadIdx ← match indexWhere onStream fun frame =>
        frame.direction == "send" && frame.type == "HEADERS" &&
          frameHeaderValue frame ":status" == some "200" with
      | some index => pure index
      | none => throw "frame log lacks the response HEADERS frame"
    let responseDataIdx ← match indexWhere onStream fun frame =>
        frame.direction == "send" && frame.type == "DATA" &&
          bytesEq frame.payload "early".toUTF8 with
      | some index => pure index
      | none => throw "frame log lacks the response DATA frame carrying early"
    let trailersIdx ← match indexWhere onStream fun frame =>
        frame.direction == "send" && frame.type == "HEADERS" &&
          frameHasFlag frame "END_STREAM" &&
          frameHeaderValue frame "x-script" == some "early" with
      | some index => pure index
      | none => throw "frame log lacks the response trailers HEADERS frame"
    if requestHeadIdx >= responseHeadIdx then
      throw "request HEADERS did not precede response HEADERS"
    if !(responseHeadIdx < requestEndIdx) then
      throw "response HEADERS did not precede the request END_STREAM frame"
    if !(responseDataIdx < requestEndIdx) then
      throw "response early DATA did not precede the request END_STREAM frame"
    if !(requestEndIdx < trailersIdx) then
      throw "response trailers did not follow the request END_STREAM frame"

private def rowRT2 : IO (Except String Unit) := do
  let peer ← startPeerWith rawPeerCommand " -frames \"$1/frames.jsonl\""
  let ready := peer.ready
  let opResult ←
    try
      runWithExecutorN 1 fun e => do
        let channel ← openChannelOn e 0 ready
        onWorker e 0 do
          let queue ← liftRowIO (GrpcLeanin.BodyQueue.new 16)
          queueSendOk queue "req".toUTF8 "RT2 request body"
          liftRowIO (GrpcLeanin.BodyQueue.closeSend queue)
          let handle ← openRawStream channel ready.addr "/script/trailers-only" queue
          let headEvent ← streamNext handle
          expectHeadEvent "RT2 head" headEvent 200 [
            ("content-type", "text/plain"),
            ("x-script", "trailers-only") ]
          let endEvent ← streamNext handle
          expectEndEvent "RT2 end" endEvent
          let noneEvent ← streamNext handle
          expectNextNone "RT2 final next" noneEvent
          pure (some channel)
    catch error => pure (.error s!"exception: {error}")
  let framesResult ← stopRawPeerAndReadFrames peer
  pure (combineRowChecks opResult framesResult checkRT2Frames)
where
  checkRT2Frames (frames : List WireFrame) : Except String Unit := do
    let streamIds := requestStreamIds frames "/script/trailers-only"
    let streamId ← match streamIds with
      | [id] => pure id
      | _ => throw s!"expected one /script/trailers-only request stream, got {streamIds}"
    let responseFrames := frames.filter fun frame =>
      frame.streamId == streamId && frame.direction == "send"
    match responseFrames with
    | [frame] =>
        if frame.type != "HEADERS" then
          throw s!"expected one response HEADERS frame, got {frame.type}"
        if !(frameHasFlag frame "END_STREAM") then
          throw "trailers-only response HEADERS lacked END_STREAM"
        if frameHeaderValue frame ":status" != some "200" then
          throw s!"trailers-only response status was {reprStr (frameHeaderValue frame ":status")}"
        if frameHeaderValue frame "x-script" != some "trailers-only" then
          throw "trailers-only response HEADERS lacked x-script: trailers-only"
    | _ =>
        throw s!"expected exactly one response frame, got {String.intercalate ", " (responseFrames.map (·.type))}"

private def rt3ChunkA0 : ByteArray := fillBytes 1000 0x41
private def rt3ChunkA1 : ByteArray := fillBytes 1500 0x42
private def rt3ChunkA2 : ByteArray := fillBytes 2000 0x43
private def rt3ControlPayload : ByteArray := fillBytes 2048 0x52
private def rt3SiblingPayload : ByteArray := fillBytes 512 0x53

private def rowRT3 : IO (Except String Unit) := do
  let peer ← startPeerWith rawPeerCommand " -frames \"$1/frames.jsonl\""
  let ready := peer.ready
  let opResult ←
    try
      runWithExecutorN 1 fun e => do
        let channel ← openChannelOn e 0 ready
        onWorker e 0 do
          -- Consumed control stream: one data piece, all consumed.
          let controlQueue ← liftRowIO (GrpcLeanin.BodyQueue.new 16)
          queueSendOk controlQueue rt3ControlPayload "RT3 control body"
          liftRowIO (GrpcLeanin.BodyQueue.closeSend controlQueue)
          let controlHandle ← openRawStream channel ready.addr "/script/echo" controlQueue
          let controlHead ← streamNext controlHandle
          expectHeadEvent "RT3 control head" controlHead 200 [("content-type", "text/plain")]
          let controlData ← streamNext controlHandle
          expectDataEvent "RT3 control data" controlData rt3ControlPayload
          let controlTrailers ← streamNext controlHandle
          expectTrailersField "RT3 control trailers" controlTrailers "x-script" "echo"
          let controlEnd ← streamNext controlHandle
          expectEndEvent "RT3 control end" controlEnd
          expectNextNone "RT3 control next" (← streamNext controlHandle)
          -- Stream A: sends three chunks; consumes only head and the first data piece.
          let queueA ← liftRowIO (GrpcLeanin.BodyQueue.new 16)
          queueSendOk queueA rt3ChunkA0 "RT3 A chunk 0"
          queueSendOk queueA rt3ChunkA1 "RT3 A chunk 1"
          queueSendOk queueA rt3ChunkA2 "RT3 A chunk 2"
          liftRowIO (GrpcLeanin.BodyQueue.closeSend queueA)
          let handleA ← openRawStream channel ready.addr "/script/echo" queueA
          let headA ← streamNext handleA
          expectHeadEvent "RT3 A head" headA 200 [("content-type", "text/plain")]
          let dataA ← streamNext handleA
          expectDataEvent "RT3 A first data" dataA rt3ChunkA0
          -- Sibling B completes while A's remaining response DATA is unconsumed.
          let queueB ← liftRowIO (GrpcLeanin.BodyQueue.new 16)
          queueSendOk queueB rt3SiblingPayload "RT3 B body"
          liftRowIO (GrpcLeanin.BodyQueue.closeSend queueB)
          let handleB ← openRawStream channel ready.addr "/script/echo" queueB
          let headB ← streamNext handleB
          expectHeadEvent "RT3 B head" headB 200 [("content-type", "text/plain")]
          let dataB ← streamNext handleB
          expectDataEvent "RT3 B data" dataB rt3SiblingPayload
          let trailersB ← streamNext handleB
          expectTrailersField "RT3 B trailers" trailersB "x-script" "echo"
          expectEndEvent "RT3 B end" (← streamNext handleB)
          expectNextNone "RT3 B next" (← streamNext handleB)
          -- A is cancelled as the controlled disposal of its remaining unread data.
          streamCancel handleA
          pure (some channel)
    catch error => pure (.error s!"exception: {error}")
  let framesResult ← stopRawPeerAndReadFrames peer
  pure (combineRowChecks opResult framesResult checkRT3Frames)
where
  findStreamByRequest (frames : List WireFrame) (expected : ByteArray)
      (label : String) : Except String Nat := do
    let ids := requestStreamIds frames "/script/echo"
    let matched := ids.filter fun id => bytesEq (recvDataConcat frames id) expected
    match matched with
    | [id] => pure id
    | _ => throw s!"expected one {label} stream with the recorded request body, got {matched.length} of {ids.length}"
  checkRT3Frames (frames : List WireFrame) : Except String Unit := do
    let aBody := rt3ChunkA0 ++ rt3ChunkA1 ++ rt3ChunkA2
    let idA ← findStreamByRequest frames aBody "stream A"
    let idControl ← findStreamByRequest frames rt3ControlPayload "control"
    let idB ← findStreamByRequest frames rt3SiblingPayload "sibling B"
    if idA == idControl || idA == idB || idControl == idB then
      throw s!"expected distinct stream IDs, got A={idA} control={idControl} B={idB}"
    let allIds := requestStreamIds frames "/script/echo"
    if allIds.length != 3 then
      throw s!"expected three request streams on the connection, got {allIds.length}"
    let incrementsA ← windowUpdateIncrements frames idA
    if sumNat incrementsA != rt3ChunkA0.size then
      throw s!"stream A WINDOW_UPDATE credit {sumNat incrementsA} != consumed credit {rt3ChunkA0.size}"
    let incrementsControl ← windowUpdateIncrements frames idControl
    if incrementsControl != [rt3ControlPayload.size] then
      throw s!"control WINDOW_UPDATE increments {incrementsControl} != [{rt3ControlPayload.size}]"
    if !bytesEq (sendDataConcat frames idB) rt3SiblingPayload then
      throw "sibling B recorded response DATA differs from its payload"
    let bTrailers := frames.filter fun frame =>
      frame.direction == "send" && frame.type == "HEADERS" && frame.streamId == idB &&
        frameHasFlag frame "END_STREAM" && frameHeaderValue frame "x-script" == some "echo"
    if bTrailers.isEmpty then
      throw "sibling B frame log lacks response trailers with x-script: echo"

private def rt4Sibling1 : ByteArray := fillBytes 640 0x61
private def rt4Sibling2 : ByteArray := fillBytes 768 0x62

private def rowRT4 : IO (Except String Unit) := do
  let peer ← startPeerWith rawPeerCommand " -frames \"$1/frames.jsonl\""
  let ready := peer.ready
  let opResult ←
    try
      runWithExecutorN 1 fun e => do
        let channel ← openChannelOn e 0 ready
        onWorker e 0 do
          -- Cancel target A.
          let queueA ← liftRowIO (GrpcLeanin.BodyQueue.new 16)
          let handleA ← openRawStream channel ready.addr "/script/echo" queueA
          awaitParkedAtLeast queueA 1 "RT4 cancel target transport reader"
          let readerA ← liftRowIO ((GrpcLeanin.BodyQueue.toHttpSource queueA).openReader)
          let parkedTaskA ← liftRowIO (IO.asTask readerA.next _root_.Task.Priority.dedicated)
          awaitParkedAtLeast queueA 2 "RT4 cancel target extra reader"
          -- Sibling B is open before the reset and stays usable.
          let queueB ← liftRowIO (GrpcLeanin.BodyQueue.new 16)
          queueSendOk queueB rt4Sibling1 "RT4 sibling 1"
          liftRowIO (GrpcLeanin.BodyQueue.closeSend queueB)
          let handleB ← openRawStream channel ready.addr "/script/echo" queueB
          streamCancel handleA
          liftRowIO (GrpcLeanin.BodyQueue.stop queueA (.error "cancelled"))
          let wokeA ← liftRowIO (withWatchdog 5000 "RT4 cancel parked reader" (IO.wait parkedTaskA))
          match wokeA with
          | .ok (.error "cancelled") => pure ()
          | .ok .end => throw "RT4 cancel parked reader woke with .end, expected .error cancelled"
          | .ok (.piece _) => throw "RT4 cancel parked reader woke with .piece, expected .error cancelled"
          | .ok (.error detail) => throw s!"RT4 cancel parked reader woke with .error {detail}"
          | .error error => throw s!"RT4 cancel parked reader task failed: {error}"
          awaitParkedZero queueA "RT4 cancel target"
          match ← liftRowIO (GrpcLeanin.BodyQueue.send queueA "late-after-cancel".toUTF8) with
          | .error (.stopped "cancelled") => pure ()
          | other => throw s!"RT4 late send after cancel expected .stopped cancelled, got {reprStr other}"
          let headB ← streamNext handleB
          expectHeadEvent "RT4 sibling 1 head" headB 200 [("content-type", "text/plain")]
          let dataB ← streamNext handleB
          expectDataEvent "RT4 sibling 1 data" dataB rt4Sibling1
          let trailersB ← streamNext handleB
          expectTrailersField "RT4 sibling 1 trailers" trailersB "x-script" "echo"
          expectEndEvent "RT4 sibling 1 end" (← streamNext handleB)
          expectNextNone "RT4 sibling 1 next" (← streamNext handleB)
          -- Deadline target D.
          let queueD ← liftRowIO (GrpcLeanin.BodyQueue.new 16)
          let handleD ← openRawStream channel ready.addr "/script/echo" queueD
          awaitParkedAtLeast queueD 1 "RT4 deadline target transport reader"
          let readerD ← liftRowIO ((GrpcLeanin.BodyQueue.toHttpSource queueD).openReader)
          let parkedTaskD ← liftRowIO (IO.asTask readerD.next _root_.Task.Priority.dedicated)
          awaitParkedAtLeast queueD 2 "RT4 deadline target extra reader"
          let queueE ← liftRowIO (GrpcLeanin.BodyQueue.new 16)
          queueSendOk queueE rt4Sibling2 "RT4 sibling 2"
          liftRowIO (GrpcLeanin.BodyQueue.closeSend queueE)
          let handleE ← openRawStream channel ready.addr "/script/echo" queueE
          streamDeadline handleD
          liftRowIO (GrpcLeanin.BodyQueue.stop queueD .close)
          let wokeD ← liftRowIO (withWatchdog 5000 "RT4 deadline parked reader" (IO.wait parkedTaskD))
          match wokeD with
          | .ok .end => pure ()
          | .ok (.error detail) => throw s!"RT4 deadline parked reader woke with .error {detail}, expected .end"
          | .ok (.piece _) => throw "RT4 deadline parked reader woke with .piece, expected .end"
          | .error error => throw s!"RT4 deadline parked reader task failed: {error}"
          awaitParkedZero queueD "RT4 deadline target"
          match ← liftRowIO (GrpcLeanin.BodyQueue.send queueD "late-after-deadline".toUTF8) with
          | .error .closed => pure ()
          | other => throw s!"RT4 late send after deadline expected .closed, got {reprStr other}"
          let headE ← streamNext handleE
          expectHeadEvent "RT4 sibling 2 head" headE 200 [("content-type", "text/plain")]
          let dataE ← streamNext handleE
          expectDataEvent "RT4 sibling 2 data" dataE rt4Sibling2
          let trailersE ← streamNext handleE
          expectTrailersField "RT4 sibling 2 trailers" trailersE "x-script" "echo"
          expectEndEvent "RT4 sibling 2 end" (← streamNext handleE)
          expectNextNone "RT4 sibling 2 next" (← streamNext handleE)
          pure (some channel)
    catch error => pure (.error s!"exception: {error}")
  let framesResult ← stopRawPeerAndReadFrames peer
  pure (combineRowChecks opResult framesResult checkRT4Frames)
where
  checkRT4Frames (frames : List WireFrame) : Except String Unit := do
    let ids := requestStreamIds frames "/script/echo"
    let sibling1Id ← match ids.filter fun id => bytesEq (recvDataConcat frames id) rt4Sibling1 with
      | [id] => pure id
      | _ => throw "expected one sibling stream with the first sibling payload"
    let sibling2Id ← match ids.filter fun id => bytesEq (recvDataConcat frames id) rt4Sibling2 with
      | [id] => pure id
      | _ => throw "expected one sibling stream with the second sibling payload"
    let targets := ids.filter fun id =>
      id != sibling1Id && id != sibling2Id && (recvDataConcat frames id).isEmpty
    if targets.length != 2 then
      throw s!"expected two reset target streams, got {targets}"
    let rstIds := frames.filterMap fun frame =>
      if frame.direction == "recv" && frame.type == "RST_STREAM" then some frame.streamId else none
    let rstUnique := rstIds.foldl (fun acc id => if acc.contains id then acc else acc ++ [id]) []
    if rstUnique.length != 2 then
      throw s!"expected RST_STREAM for exactly two streams, got {rstUnique}"
    for target in targets do
      if !rstUnique.contains target then
        throw s!"target stream {target} lacks RST_STREAM"
      if !(recvDataConcat frames target).isEmpty then
        throw s!"target stream {target} carried late request DATA"
    for reset in rstUnique do
      if !targets.contains reset then
        throw s!"unexpected RST_STREAM on stream {reset}"
      if reset == sibling1Id || reset == sibling2Id then
        throw s!"sibling stream {reset} was reset"
    if !bytesEq (sendDataConcat frames sibling1Id) rt4Sibling1 then
      throw "sibling 1 response DATA differs from its payload"
    if !bytesEq (sendDataConcat frames sibling2Id) rt4Sibling2 then
      throw "sibling 2 response DATA differs from its payload"
    for siblingId in [sibling1Id, sibling2Id] do
      let trailers := frames.filter fun frame =>
        frame.direction == "send" && frame.type == "HEADERS" && frame.streamId == siblingId &&
          frameHasFlag frame "END_STREAM" && frameHeaderValue frame "x-script" == some "echo"
      if trailers.isEmpty then
        throw s!"sibling {siblingId} lacks response trailers with x-script: echo"

private def rt5Chunks0 : List ByteArray := ["rt5-a0".toUTF8, "rt5-a1".toUTF8]
private def rt5Chunks1 : List ByteArray := ["rt5-b0".toUTF8]
private def rt5Chunks2 : List ByteArray := ["rt5-c0".toUTF8, "rt5-c1".toUTF8, "rt5-c2".toUTF8]

private def rowRT5 : IO (Except String Unit) := do
  let peer ← startPeerWith rawPeerCommand " -frames \"$1/frames.jsonl\""
  let ready := peer.ready
  let opResult ←
    try
      runWithExecutorN 1 fun e => do
        let channel ← openChannelOn e 0 ready
        onWorker e 0 do
          let openStreamWithChunks (chunks : List ByteArray) : RowState
                (TransportLeanin.Client.StreamHandle × GrpcLeanin.BodyQueue × List ByteArray) := do
            let queue ← liftRowIO (GrpcLeanin.BodyQueue.new 16)
            let handle ← openRawStream channel ready.addr "/script/echo" queue
            pure (handle, queue, chunks)
          let (handle0, queue0, chunks0) ← openStreamWithChunks rt5Chunks0
          let (handle1, queue1, chunks1) ← openStreamWithChunks rt5Chunks1
          let (handle2, queue2, chunks2) ← openStreamWithChunks rt5Chunks2
          let runStream (label : String) (handle : TransportLeanin.Client.StreamHandle)
              (queue : GrpcLeanin.BodyQueue) (chunks : List ByteArray) : RowState Unit := do
            let head ← streamNext handle
            expectHeadEvent s!"{label} head" head 200 [("content-type", "text/plain")]
            for chunk in chunks do
              queueSendOk queue chunk s!"{label} body"
              let data ← streamNext handle
              expectDataEvent s!"{label} echo" data chunk
            liftRowIO (GrpcLeanin.BodyQueue.closeSend queue)
            let trailers ← streamNext handle
            expectTrailersField s!"{label} trailers" trailers "x-script" "echo"
            expectEndEvent s!"{label} end" (← streamNext handle)
            expectNextNone s!"{label} next" (← streamNext handle)
          let h0 ← spawnRow (runStream "stream 0" handle0 queue0 chunks0)
          let h1 ← spawnRow (runStream "stream 1" handle1 queue1 chunks1)
          let h2 ← spawnRow (runStream "stream 2" handle2 queue2 chunks2)
          let r0 ← awaitRowTask h0
          let r1 ← awaitRowTask h1
          let r2 ← awaitRowTask h2
          let errors :=
            (match r0 with | .error detail => [s!"stream 0: {detail}"] | .ok () => []) ++
            (match r1 with | .error detail => [s!"stream 1: {detail}"] | .ok () => []) ++
            (match r2 with | .error detail => [s!"stream 2: {detail}"] | .ok () => [])
          if !errors.isEmpty then
            throw (String.intercalate "; " errors)
          pure (some channel)
    catch error => pure (.error s!"exception: {error}")
  let framesResult ← stopRawPeerAndReadFrames peer
  let wantReadInOp := match opResult with | .error detail => containsWantRead detail | .ok () => false
  let wantReadDetail := match opResult with | .error detail => detail | .ok () => ""
  if wantReadInOp then
    match framesResult with
    | .ok frames => IO.println s!"RT5 wantRead: {wantReadDetail}\n{listOfFramesTrace frames}"
    | .error _ => IO.println s!"RT5 wantRead: {wantReadDetail}"
  else
    IO.println "RT5 wantRead: none observed"
  pure (combineRowChecks opResult framesResult checkRT5Frames)
where
  checkRT5Frames (frames : List WireFrame) : Except String Unit := do
    let ids := requestStreamIds frames "/script/echo"
    if ids.length != 3 then
      throw s!"expected three concurrent request streams, got {ids.length}"
    let expectedBodies := [concatBytes rt5Chunks0, concatBytes rt5Chunks1, concatBytes rt5Chunks2]
    let reqBodies := ids.map fun id => recvDataConcat frames id
    for id in ids do
      let reqBody := recvDataConcat frames id
      let respBody := sendDataConcat frames id
      if !bytesEq reqBody respBody then
        throw s!"stream {id}: response DATA differs from request body"
      if !expectedBodies.any (fun expected => bytesEq expected reqBody) then
        throw s!"stream {id}: request body matches no expected payload"
      let trailers := frames.filter fun frame =>
        frame.direction == "send" && frame.type == "HEADERS" && frame.streamId == id &&
          frameHasFlag frame "END_STREAM" && frameHeaderValue frame "x-script" == some "echo"
      if trailers.isEmpty then
        throw s!"stream {id}: missing response trailers with x-script: echo"
    for expected in expectedBodies do
      if !reqBodies.any (fun actual => bytesEq expected actual) then
        throw "one expected concurrent payload is absent from the frame log"
    let rstOrGoAway := frames.filter fun frame =>
      frame.direction == "recv" && (frame.type == "RST_STREAM" || frame.type == "GOAWAY")
    if !rstOrGoAway.isEmpty then
      throw s!"unexpected client reset or GOAWAY frames: {rstOrGoAway.length}"

/-! ## Reporting and entry point -/

private def reportRow (id : String) (result : Except String Unit) : IO Bool := do
  match result with
  | .ok () =>
      IO.println s!"PASS {id}"
      pure true
  | .error detail =>
      IO.println s!"FAIL {id}: {detail}"
      pure false

private def runRow (id : String) (action : IO (Except String Unit)) : IO Bool := do
  let result ←
    try action
    catch error => pure (.error s!"exception: {error}")
  reportRow id result

def main : IO UInt32 := do
  let failureCount ← IO.mkRef (0 : Nat)
  let report (id : String) (action : IO (Except String Unit)) : IO Unit := do
    let ok ← runRow id action
    if !ok then failureCount.modify (· + 1)
  let reportSetupFailure (ids : List String) (detail : String) : IO Unit := do
    for id in ids do
      report id (pure (.error detail))
  let stIds := ["ST1", "ST2", "ST3", "ST4", "ST5", "ST6", "ST7", "ST8", "ST9", "ST10", "ST11", "ST12"]
  let grpcPeer? ←
    try
      let peer ← startPeer grpcPeerCommand
      pure (some peer)
    catch error => do
      IO.eprintln s!"setup: grpcpeer: {error}"
      pure none
  match grpcPeer? with
  | some peer =>
      let ready := peer.ready
      report "ST1" (rowST1 ready)
      report "ST2" (rowST2 ready)
      report "ST3" (rowST3 ready)
      report "ST4" (rowST4 ready)
      report "ST5" (rowST5 ready)
      report "ST6" (rowST6 ready)
      report "ST7" (rowST7 ready)
      report "ST8" (rowST8 ready)
      report "ST9" (rowST9 ready)
      report "ST10" (rowST10 ready)
      report "ST11" (rowST11 ready)
      report "ST12" (rowST12 ready)
      stopPeer peer
  | none =>
      reportSetupFailure stIds "grpcpeer fixture did not start"
  report "RT1" rowRT1
  report "RT2" rowRT2
  report "RT3" rowRT3
  report "RT4" rowRT4
  report "RT5" rowRT5
  let failures ← failureCount.get
  if failures == 0 then
    pure 0
  else
    pure 1

end ClientStreamingCheck

def main : IO UInt32 := ClientStreamingCheck.main
