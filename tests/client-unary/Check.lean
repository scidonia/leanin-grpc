import Grpc
import GrpcLeanin.Error
import GrpcLeanin.Body
import GrpcLeanin.Channel
import GrpcLeanin.Call
import GrpcLeanin.Unary
import TransportLeanin.Client
import Http.Client
import Http.Client.Config
import Http.Engine
import Http.Session.Transport
import Http.Value
import Http.Wire.Types
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Sched.Executor

/-!
Loopback behavior check for the `GrpcLeanin` channel, call, body-queue, error, and unary surface.

The executable starts the loopback fixtures (`tests/peers/cmd/grpcpeer` and
`tests/client-unary/statuspeer`), runs rows U1–U14, prints `PASS <id>` or `FAIL <id>: detail` for
each row, and exits nonzero when any row fails. All traffic stays on `127.0.0.1`; peer processes run
under the offline Go environment with a per-run certificate directory.

Run from the repository root:

```bash
nix develop "path:$PWD" -c bash -c 'lake build client-unary-check && lake exe client-unary-check'
```
-/

namespace ClientUnaryCheck

open GrpcLeanin

private def grpcPeerCommand : String :=
  "go run -C tests/peers ./cmd/grpcpeer"

private def statusPeerCommand : String :=
  "go run -C tests/client-unary/statuspeer ."

private def unaryPath : String := "/leanin.grpc.test.Interop/Unary"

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

private def ensure (condition : Bool) (detail : String) : RowState Unit :=
  if condition then pure () else throw detail

private def liftRowIO {α : Type} (action : IO α) : RowState α :=
  ⟨⟨fun k ctx => do
    let value ← action
    k (.ok value) ctx⟩⟩

/-- Lift an action whose failure is a typed `GrpcLeanin.Error`, keeping the `Except` as a value. -/
private def liftRaw {α : Type} (action : LeanIn.Task.Async (Except GrpcLeanin.Error α)) :
    RowState (Except GrpcLeanin.Error α) :=
  ⟨⟨fun k ctx => action.step (fun result ctx' => k (.ok result) ctx') ctx⟩⟩

/-! ## Diagnostics -/

private def bytesEq (a b : ByteArray) : Bool :=
  a.toList == b.toList

private def bytesOfList (xs : List UInt8) : ByteArray :=
  xs.foldl (fun acc byte => acc.push byte) ByteArray.empty

private def showError (error : GrpcLeanin.Error) : String :=
  s!"code {reprStr (GrpcLeanin.Error.code error)} message {reprStr (GrpcLeanin.Error.message error)}"

/-- Lift an action whose failure is a typed `GrpcLeanin.Error` into the row channel. -/
private def liftRow {α : Type} (action : LeanIn.Task.Async (Except GrpcLeanin.Error α)) :
    RowState α :=
  ⟨⟨fun k ctx => action.step (fun result ctx' =>
    match result with
    | .ok value => k (.ok value) ctx'
    | .error error => k (.error (showError error)) ctx') ctx⟩⟩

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

/-- The peer wrapper keeps a FIFO as the peer's stdin. The wrapper reads one control line from
its own stdin; on teardown it closes the FIFO write end, which gives the peer a clean stdin EOF
before the wrapper waits for it. -/
private def peerScript (command : String) : String :=
  "set -e\n" ++
  "fifo=\"$1/peer-stdin.fifo\"\n" ++
  "mkfifo \"$fifo\"\n" ++
  command ++ " -cert-dir \"$1\" < \"$fifo\" 3>&- &\n" ++
  "pid=$!\n" ++
  "exec 3>\"$fifo\"\n" ++
  "read -r _ || true\n" ++
  "exec 3>&-\n" ++
  "wait $pid\n"

private def startPeer (command : String) : IO Peer := do
  let tempDir ← IO.FS.createTempDir
  let root ← IO.currentDir
  let child ←
    try
      IO.Process.spawn {
        cmd := "bash"
        args := #["-c", peerScript command, "_", tempDir.toString]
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

private def openChannelOn {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (peer : PeerReady) : RowState GrpcLeanin.Channel := do
  let hooks ← liftRowIO LeanIn.Runtime.Hooks.new
  let hc ← liftRowIO LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  let controls ← liftRowIO (TransportLeanin.Controls.withoutStop hooks clock)
  let config : GrpcLeanin.ChannelConfig :=
    { authority := peer.addr,
      tls := { verification := { caFile := some peer.ca } } }
  let result ← callRow e worker
    (ioAsync (GrpcLeanin.Channel.new e config clock (pure controls)))
  match result with
  | .ok channel => pure channel
  | .error error => throw s!"Channel.new failed: {showError error}"

private def openCallOn {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (channel : GrpcLeanin.Channel) (path : String) (shape : GrpcLeanin.CallShape)
    (options : GrpcLeanin.CallOptions) : RowState GrpcLeanin.Call := do
  let result ← callRow e worker (GrpcLeanin.Call.open channel path shape options)
  match result with
  | .ok call => pure call
  | .error error => throw s!"Call.open failed: {showError error}"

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

/-! ## Rows U1–U7 -/

private def rowU1 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    let payload := "unary-echo-payload".toUTF8
    let result ← liftRaw (GrpcLeanin.unary channel unaryPath payload {})
    match result with
    | .ok response => do
        ensure (bytesEq response.payload payload) "echoed payload differs from request"
        ensure (response.info.status.code == .ok)
          s!"expected status ok, got {reprStr response.info.status.code}"
        ensure (!response.info.trailersOnly) "OK unary response was marked trailers-only"
        pure (some channel)
    | .error error => throw s!"expected OK unary result, got {showError error}"

private def rowU2 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    let details := bytesOfList [1, 2, 3, 4]
    let options : GrpcLeanin.CallOptions := {
      metadata := [
        asciiMeta "x-grpc-test-status" "5",
        asciiMeta "x-grpc-test-message" "not%20found",
        binMeta "x-grpc-test-status-details-bin" details,
        asciiMeta "x-echo-note" "present" ] }
    let result ← liftRaw (GrpcLeanin.unary channel unaryPath "req".toUTF8 options)
    match result with
    | .ok _ => throw "expected a non-OK status error, got an OK result"
    | .error error =>
        match statusParts error with
        | none => throw s!"expected Error.status, got {showError error}"
        | some (status, headers, trailers, trailersOnly, _) => do
            ensure (status.code == .notFound) s!"expected notFound, got {reprStr status.code}"
            ensure (status.message == "not found")
              s!"expected decoded message \"not found\", got {reprStr status.message}"
            ensure (match status.detailsBin with
                    | some bytes => bytesEq bytes details
                    | none => false) "raw details bytes differ"
            ensure (!trailersOnly) "non-trailers-only response marked trailers-only"
            ensure (metaAscii headers "x-echo-note" "present")
              "response headers lack echoed metadata"
            ensure (metaAscii trailers "x-echo-note" "present")
              "response trailers lack echoed metadata"
            pure (some channel)

private def rowU3 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    let options : GrpcLeanin.CallOptions := {
      metadata := [
        asciiMeta "x-grpc-test-trailers-only" "1",
        asciiMeta "x-grpc-test-status" "12",
        asciiMeta "x-grpc-test-message" "no-server" ] }
    let result ← liftRaw (GrpcLeanin.unary channel unaryPath "req".toUTF8 options)
    match result with
    | .ok _ => throw "expected a trailers-only status error, got an OK result"
    | .error error =>
        match statusParts error with
        | none => throw s!"expected Error.status, got {showError error}"
        | some (status, _headers, _trailers, trailersOnly, _) => do
            ensure (status.code == .unimplemented)
              s!"expected unimplemented, got {reprStr status.code}"
            ensure (status.message == "no-server")
              s!"expected head-header message \"no-server\", got {reprStr status.message}"
            ensure trailersOnly "trailers-only response was not classified trailers-only"
            pure (some channel)

private def rowU4 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    let raw := bytesOfList [0, 1, 2, 3]
    let options : GrpcLeanin.CallOptions := {
      metadata := [
        asciiMeta "x-echo-foo" "bar",
        binMeta "x-echo-trace-bin" raw ] }
    let payload := "echo-metadata".toUTF8
    let result ← liftRaw (GrpcLeanin.unary channel unaryPath payload options)
    match result with
    | .error error => throw s!"expected OK metadata echo, got {showError error}"
    | .ok response => do
        ensure (bytesEq response.payload payload) "echoed payload differs from request"
        ensure (metaAscii response.info.headers "x-echo-foo" "bar")
          "initial headers lack ASCII echoed metadata"
        ensure (metaBinary response.info.headers "x-echo-trace-bin" raw)
          "initial headers lack binary echoed metadata"
        ensure (metaAscii response.info.trailers "x-echo-foo" "bar")
          "trailers lack ASCII echoed metadata"
        ensure (metaBinary response.info.trailers "x-echo-trace-bin" raw)
          "trailers lack binary echoed metadata"
        pure (some channel)

private def rowU5 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    let manualTime := GrpcLeanin.CallTime.manual (pure 0) (fun _ => pure ())
    let options : GrpcLeanin.CallOptions := {
      metadata := [asciiMeta "x-grpc-test-delay-ms" "5000"]
      timeout? := some { nanoseconds := 1000000000 }
      time? := some manualTime }
    let delayed ← liftRaw (GrpcLeanin.unary channel unaryPath "slow".toUTF8 options)
    match delayed with
    | .ok _ => throw "expected deadlineExceeded, got an OK result"
    | .error error =>
        ensure (expectStatus error .deadlineExceeded (fun cause =>
          match cause with
          | some .deadline => true
          | _ => false))
          s!"expected deadlineExceeded with cause deadline, got {showError error}"
    let payload := "sibling-after-deadline".toUTF8
    let sibling ← liftRaw (GrpcLeanin.unary channel unaryPath payload {})
    match sibling with
    | .error error => throw s!"sibling call failed after deadline: {showError error}"
    | .ok response => do
        ensure (bytesEq response.payload payload) "sibling echoed payload differs"
        pure (some channel)

private def rowU6 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    let options : GrpcLeanin.CallOptions := {
      metadata := [asciiMeta "x-grpc-test-delay-ms" "5000"] }
    let call ← openCallOn e 0 channel unaryPath .unary options
    let payload := "cancel-me".toUTF8
    let sent ← callRow e 0 (GrpcLeanin.Call.send call payload)
    match sent with
    | .ok () => pure ()
    | .error error => throw s!"Call.send failed: {showError error}"
    let closedSend ← callRow e 0 (GrpcLeanin.Call.closeSend call)
    match closedSend with
    | .ok () => pure ()
    | .error error => throw s!"Call.closeSend failed: {showError error}"
    let cancelled ← callRow e 0 (GrpcLeanin.Call.cancel call)
    match cancelled with
    | .ok () => pure ()
    | .error error => throw s!"Call.cancel failed: {showError error}"
    let next ← callRow e 0 (GrpcLeanin.Call.receiveNext call)
    match next with
    | .ok _ => throw "expected cancelled receive outcome, got a message"
    | .error error =>
        ensure (expectStatus error .cancelled (fun cause =>
          match cause with
          | some .cancelled => true
          | _ => false))
          s!"expected cancelled with cause cancelled, got {showError error}"
    let sibling ← liftRaw (GrpcLeanin.unary channel unaryPath payload {})
    match sibling with
    | .error error => throw s!"sibling call failed after cancel: {showError error}"
    | .ok response => do
        ensure (bytesEq response.payload payload) "sibling echoed payload differs"
        pure (some channel)

private def rowU7 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    -- Oversized send is refused before the wire.
    let sendOptions : GrpcLeanin.CallOptions := { maxSendMessageBytes := 4 }
    let overSend ← liftRaw (GrpcLeanin.unary channel unaryPath "0123456789".toUTF8 sendOptions)
    match overSend with
    | .ok _ => throw "oversized send was accepted"
    | .error error =>
        ensure (expectStatus error .resourceExhausted (fun cause =>
          match cause with
          | some (.bodyLimit limit) => limit == 4
          | _ => false))
          s!"oversized send expected resourceExhausted/bodyLimit 4, got {showError error}"
    -- Oversized received message is refused by the receive decoder.
    let receiveOptions : GrpcLeanin.CallOptions := {
      maxSendMessageBytes := 1024
      maxReceiveMessageBytes := 4 }
    let overReceive ← liftRaw
      (GrpcLeanin.unary channel unaryPath "sixteen-byte-msg".toUTF8 receiveOptions)
    match overReceive with
    | .ok _ => throw "oversized received message was accepted"
    | .error error =>
        ensure (expectStatus error .resourceExhausted)
          s!"oversized receive expected resourceExhausted, got {showError error}"
    -- A sibling under both limits succeeds.
    let siblingOptions : GrpcLeanin.CallOptions := {
      maxSendMessageBytes := 64
      maxReceiveMessageBytes := 64 }
    let payload := "ok".toUTF8
    let sibling ← liftRaw (GrpcLeanin.unary channel unaryPath payload siblingOptions)
    match sibling with
    | .error error => throw s!"under-limit sibling failed: {showError error}"
    | .ok response => do
        ensure (bytesEq response.payload payload) "under-limit sibling payload differs"
        pure (some channel)

/-! ## Rows U8–U10 -/

private def rowU8 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    let result ← liftRaw (GrpcLeanin.unary channel "/notfound" "x".toUTF8 {})
    match result with
    | .ok _ => throw "expected HTTP 404 status error, got an OK result"
    | .error error => do
        ensure (expectStatus error .unimplemented)
          s!"HTTP 404 expected unimplemented, got {showError error}"
        pure (some channel)

private def rowU9 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    let result ← liftRaw (GrpcLeanin.unary channel "/unavailable" "x".toUTF8 {})
    match result with
    | .ok _ => throw "expected HTTP 503 status error, got an OK result"
    | .error error => do
        ensure (expectStatus error .unavailable)
          s!"HTTP 503 expected unavailable, got {showError error}"
        pure (some channel)

private def rowU10 : IO (Except String Unit) := do
  let peer ← startPeer grpcPeerCommand
  let ready := peer.ready
  stopPeerProcess peer
  let result ← runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 ready
    let outcome ← liftRaw (GrpcLeanin.unary channel unaryPath "x".toUTF8 {})
    match outcome with
    | .ok _ => throw "expected unreachable server to fail, got an OK result"
    | .error error => do
        ensure (expectStatus error .unavailable (fun cause =>
          match cause with
          | some (.transport failure _) => Grpc.mapTransportFailure failure == .unavailable
          | _ => false))
          s!"unreachable server expected unavailable with transport cause, got {showError error}"
        pure (some channel)
  try IO.FS.removeDirAll peer.tempDir catch _ => pure ()
  pure result

/-! ## Row U11 -/

private def rowU11 (peer : PeerReady) : IO (Except String Unit) :=
  runWithExecutorN 2 fun e => do
    let channel ← openChannelOn e 0 peer
    let call ← openCallOn e 0 channel unaryPath .unary {}
    let payload := "owner-lane-payload".toUTF8
    -- Control: `Call.send` is queue-only and accepted from a foreign worker lane.
    let sent ← callRow e 1 (GrpcLeanin.Call.send call payload)
    match sent with
    | .ok () => pure ()
    | .error error =>
        throw s!"Call.send from worker 1 should be queue-only, got {showError error}"
    -- Foreign owner-bound operations on worker 1 are refused typed.
    expectOwnerLane (← callRow e 1 (GrpcLeanin.Call.receiveNext call))
      .wrongWorker "receiveNext on worker 1"
    expectOwnerLane (← callRow e 1 (GrpcLeanin.Call.cancel call))
      .wrongWorker "cancel on worker 1"
    expectOwnerLane (← callRow e 1 (GrpcLeanin.Call.terminal call))
      .wrongWorker "terminal on worker 1"
    expectOwnerLane (← callRow e 1 (GrpcLeanin.Call.deadline call))
      .wrongWorker "deadline on worker 1"
    -- Foreign-executor control: a lane of another executor is refused typed.
    let e2 ← liftRowIO (LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1)
    let foreignLane ← liftRowIO
      (runWithBareLane e2 0 (GrpcLeanin.Call.receiveNext call))
    expectOwnerLaneOption foreignLane .wrongExecutor "receiveNext on foreign executor"
    -- Unbound control: a context with no owner lane is refused typed.
    let unbound ← liftRowIO (runUnbound (GrpcLeanin.Call.cancel call))
    expectOwnerLaneOption unbound .unboundContext "cancel with unbound context"
    -- Owner completes the call; the foreign cancel/deadline attempts had no effect.
    let closedSend ← callRow e 0 (GrpcLeanin.Call.closeSend call)
    match closedSend with
    | .ok () => pure ()
    | .error error => throw s!"owner Call.closeSend failed: {showError error}"
    let next ← callRow e 0 (GrpcLeanin.Call.receiveNext call)
    match next with
    | .error error => throw s!"owner Call.receiveNext failed: {showError error}"
    | .ok none => throw "owner Call.receiveNext returned no message"
    | .ok (some bytes) =>
        ensure (bytesEq bytes payload)
          "owner received a different payload (foreign call had an effect)"
    let terminal ← callRow e 0 (GrpcLeanin.Call.terminal call)
    match terminal with
    | .error error => throw s!"owner Call.terminal failed: {showError error}"
    | .ok info =>
        ensure (info.status.code == .ok)
          s!"owner terminal status was {reprStr info.status.code}, not ok"
    pure (some channel)

/-! ## Rows U12–U13 -/

private def collectFailures (failures : IO.Ref (Array String)) : IO (Except String Unit) := do
  let items ← failures.get
  if items.isEmpty then pure (.ok ())
  else pure (.error (String.intercalate "; " items.toList))

/-- Poll `parkedCount` with a bounded watchdog until the reader task is parked. -/
private def awaitParked (queue : GrpcLeanin.BodyQueue) (label : String) : IO Unit := do
  let maxPolls := 10000
  let mut polls := 0
  let mut parked ← GrpcLeanin.BodyQueue.parkedCount queue
  while parked < 1 && polls < maxPolls do
    IO.sleep 1
    polls := polls + 1
    parked ← GrpcLeanin.BodyQueue.parkedCount queue
  if parked < 1 then
    throw (IO.userError s!"{label}: parkedCount stayed 0 after {maxPolls} polls")

private def sendOk : Except GrpcLeanin.BodySendError Unit → Bool
  | .ok () => true
  | .error _ => false

private def sendError? : Except GrpcLeanin.BodySendError Unit → Option GrpcLeanin.BodySendError
  | .ok _ => none
  | .error error => some error

private def rowU12 : IO (Except String Unit) := do
  let failures ← IO.mkRef (#[] : Array String)
  let check (condition : Bool) (detail : String) : IO Unit := do
    if !condition then failures.modify (·.push detail)
  -- Bounded capacity.
  let qFull ← GrpcLeanin.BodyQueue.new 2
  let first ← GrpcLeanin.BodyQueue.send qFull "a".toUTF8
  let second ← GrpcLeanin.BodyQueue.send qFull "b".toUTF8
  check (sendOk first && sendOk second) "capacity 2 rejected an initial send"
  let third ← GrpcLeanin.BodyQueue.send qFull "c".toUTF8
  check (sendError? third == some (.full 2)) "third send did not report .full 2"
  let fullCount ← GrpcLeanin.BodyQueue.pendingCount qFull
  check (fullCount == 2) s!"pendingCount was {fullCount}, expected 2"
  GrpcLeanin.BodyQueue.stop qFull .close
  -- closeSend drains queued pieces and then ends; late sends are refused.
  let qClose ← GrpcLeanin.BodyQueue.new 4
  let _ ← GrpcLeanin.BodyQueue.send qClose "one".toUTF8
  GrpcLeanin.BodyQueue.closeSend qClose
  let closeReader ← (GrpcLeanin.BodyQueue.toHttpSource qClose).openReader
  let piece ← closeReader.next
  check (piece == Http.BodyRead.piece "one".toUTF8)
    "closeSend first read was not the queued piece"
  let ended ← closeReader.next
  check (ended == .end) "closeSend drain did not end with .end"
  let lateClose ← GrpcLeanin.BodyQueue.send qClose "late".toUTF8
  check (sendError? lateClose == some .closed)
    "late send after closeSend did not report .closed"
  -- Control: stop .close discards a queued entry before any read and ends the reader.
  let qStopCloseDiscard ← GrpcLeanin.BodyQueue.new 4
  let _ ← GrpcLeanin.BodyQueue.send qStopCloseDiscard "queued".toUTF8
  let stopCloseDiscardReader ←
    (GrpcLeanin.BodyQueue.toHttpSource qStopCloseDiscard).openReader
  GrpcLeanin.BodyQueue.stop qStopCloseDiscard .close
  let stopCloseCount ← GrpcLeanin.BodyQueue.pendingCount qStopCloseDiscard
  check (stopCloseCount == 0) "stop .close did not discard queued entries"
  let lateStopCloseDiscard ← GrpcLeanin.BodyQueue.send qStopCloseDiscard "late".toUTF8
  check (sendError? lateStopCloseDiscard == some .closed)
    "late send after stop .close did not report .closed"
  let discardNext ← stopCloseDiscardReader.next
  check (discardNext == .end)
    "stop .close did not yield .end after discarding queued entry"
  -- Control: stop .close wakes a parked reader on an empty queue with .end.
  let qStopClosePark ← GrpcLeanin.BodyQueue.new 4
  let stopCloseReader ← (GrpcLeanin.BodyQueue.toHttpSource qStopClosePark).openReader
  let parkedClose ← IO.asTask (stopCloseReader.next) _root_.Task.Priority.dedicated
  awaitParked qStopClosePark "stop close parked"
  GrpcLeanin.BodyQueue.stop qStopClosePark .close
  let wokeClose ← IO.wait parkedClose
  match wokeClose with
  | .ok (Http.BodyRead.end) => pure ()
  | .ok _ => check false "stop .close woke the reader with a non-.end value"
  | .error error => check false s!"stop .close reader task failed: {error}"
  let stopCloseParked ← GrpcLeanin.BodyQueue.parkedCount qStopClosePark
  check (stopCloseParked == 0)
    s!"stop .close parkedCount was {stopCloseParked} after wake, expected 0"
  let lateStopClose ← GrpcLeanin.BodyQueue.send qStopClosePark "late".toUTF8
  check (sendError? lateStopClose == some .closed)
    "late send after stop .close did not report .closed"
  -- Control: stop .error wakes a parked reader with that typed error and refuses late sends.
  let qStopErr ← GrpcLeanin.BodyQueue.new 4
  let stopErrReader ← (GrpcLeanin.BodyQueue.toHttpSource qStopErr).openReader
  let parkedErr ← IO.asTask (stopErrReader.next) _root_.Task.Priority.dedicated
  awaitParked qStopErr "stop error"
  GrpcLeanin.BodyQueue.stop qStopErr (.error "boom")
  let wokeErr ← IO.wait parkedErr
  match wokeErr with
  | .ok (.error "boom") => pure ()
  | .ok _ => check false "stop .error did not wake the reader with .error \"boom\""
  | .error error => check false s!"stop .error reader task failed: {error}"
  let stopErrParked ← GrpcLeanin.BodyQueue.parkedCount qStopErr
  check (stopErrParked == 0)
    s!"stop .error parkedCount was {stopErrParked} after wake, expected 0"
  let lateStopErr ← GrpcLeanin.BodyQueue.send qStopErr "late".toUTF8
  check (sendError? lateStopErr == some (.stopped "boom"))
    "late send after stop .error did not report .stopped \"boom\""
  collectFailures failures

private def rowU13 : IO (Except String Unit) := do
  let failures ← IO.mkRef (#[] : Array String)
  let check (condition : Bool) (detail : String) : IO Unit := do
    if !condition then failures.modify (·.push detail)
  -- Constructed status error keeps all fields.
  let details := bytesOfList [9, 8, 7]
  let headers := [asciiMeta "x-h" "v"]
  let trailers := [binMeta "x-t-bin" (bytesOfList [1])]
  let constructed : GrpcLeanin.Error :=
    GrpcLeanin.Error.status (Grpc.Status.error .notFound "missing" (some details))
      headers trailers true (some .status)
  check (GrpcLeanin.Error.code constructed == .notFound)
    "constructed status error lost its code"
  check (GrpcLeanin.Error.message constructed == "missing")
    "constructed status error lost its message"
  match constructed with
  | .status status gotHeaders gotTrailers gotTrailersOnly gotCause => do
      check (match status.detailsBin with
             | some bytes => bytesEq bytes details
             | none => false) "constructed status error lost its raw details"
      check (metaAscii gotHeaders "x-h" "v")
        "constructed status error lost response headers"
      check (metaBinary gotTrailers "x-t-bin" (bytesOfList [1]))
        "constructed status error lost response trailers"
      check gotTrailersOnly "constructed status error lost trailersOnly"
      check (match gotCause with | some .status => true | _ => false)
        "constructed status error lost its cause"
  | _ => check false "Error.status did not construct a status error"
  -- Transport failures map by constructor, not prose.
  let (resetA, resetDetailA) := GrpcLeanin.Error.mapTransportError
    (TransportLeanin.Error.receiveFailed "RST_STREAM 0x7 REFUSED_STREAM")
  let (resetB, _) := GrpcLeanin.Error.mapTransportError
    (TransportLeanin.Error.receiveFailed "CANCEL code 8 prose")
  check (resetA == .streamReset) "receiveFailed did not map to streamReset"
  check (Grpc.mapTransportFailure resetA == .unavailable)
    "streamReset did not map to unavailable"
  check (resetB == .streamReset && Grpc.mapTransportFailure resetB == .unavailable)
    "coarse reset mapping depended on detail prose"
  check (resetDetailA == "RST_STREAM 0x7 REFUSED_STREAM")
    "transport detail was not preserved"
  check ((GrpcLeanin.Error.mapTransportError
      (TransportLeanin.Error.connectFailed "refused")).1 == .connectionLost)
    "connectFailed did not map to connectionLost"
  check ((GrpcLeanin.Error.mapTransportError
      (TransportLeanin.Error.protocolFailed Http.Engine.Failure.deadlineExpired)).1 ==
    .deadlineExceeded) "deadlineExpired did not map to deadlineExceeded"
  check ((GrpcLeanin.Error.mapTransportError
      (TransportLeanin.Error.protocolFailed Http.Engine.Failure.cancelled)).1 ==
    .cancelled) "cancelled did not map to cancelled"
  check ((GrpcLeanin.Error.mapTransportError
      (TransportLeanin.Error.protocolFailed
        (Http.Engine.Failure.wire (Http.Wire.WireError.bodyTooLarge 7)))).1 ==
    .bodyLimitExceeded) "wire bodyTooLarge did not map to bodyLimitExceeded"
  check ((GrpcLeanin.Error.mapTransportError
      (TransportLeanin.Error.protocolFailed
        (Http.Engine.Failure.wire Http.Wire.WireError.bareLf))).1 ==
    .protocolViolation) "other wire failure did not map to protocolViolation"
  check ((GrpcLeanin.Error.mapTransportError
      (TransportLeanin.Error.sendFailed "short write")).1 == .sendFailed)
    "sendFailed did not map to sendFailed"
  check ((GrpcLeanin.Error.mapTransportError
      (TransportLeanin.Error.invalidUrl "bad")).1 == .protocolViolation)
    "invalidUrl did not map to protocolViolation"
  check ((GrpcLeanin.Error.mapTransportError
      (TransportLeanin.Error.resolveFailed "no address")).1 == .connectionLost)
    "resolveFailed did not map to connectionLost"
  check ((GrpcLeanin.Error.mapTransportError
      (TransportLeanin.Error.cleanupFailed "close failed")).1 == .connectionLost)
    "cleanupFailed did not map to connectionLost"
  check ((GrpcLeanin.Error.mapTransportError
      (TransportLeanin.Error.unsupportedAlpn "http/1.1")).1 == .connectionLost)
    "unsupportedAlpn did not map to connectionLost"
  check ((GrpcLeanin.Error.mapTransportError
      (TransportLeanin.Error.protocolFailed
        (Http.Engine.Failure.invalidRequestBody "both body forms"))).1 == .sendFailed)
    "invalidRequestBody did not map to sendFailed"
  -- Client error rows.
  let goAwayError := GrpcLeanin.Error.mapClientError (.goAwayUnprocessed 5)
  check (GrpcLeanin.Error.code goAwayError == .unavailable)
    "goAwayUnprocessed did not map to unavailable"
  check (match goAwayError with
         | .status _ _ _ _ (some (.transport .goAway _)) => true
         | _ => false) "goAwayUnprocessed lost its goAway transport cause"
  let lostError := GrpcLeanin.Error.mapClientError (.connectionLost "lost")
  check (GrpcLeanin.Error.code lostError == .unavailable)
    "connectionLost did not map to unavailable"
  check (match lostError with
         | .status _ _ _ _ (some (.transport .connectionLost _)) => true
         | _ => false) "connectionLost lost its connectionLost cause"
  let frameError := GrpcLeanin.Error.mapClientError (.h2ResponseFrameBudgetExceeded 10)
  check (GrpcLeanin.Error.code frameError == .resourceExhausted)
    "h2ResponseFrameBudgetExceeded did not map to resourceExhausted"
  check (match frameError with
         | .status _ _ _ _ (some (.transport .frameLimitExceeded _)) => true
         | _ => false) "h2ResponseFrameBudgetExceeded lost its frameLimit cause"
  let closedError := GrpcLeanin.Error.mapClientError (.closed)
  check (GrpcLeanin.Error.code closedError == .unknown)
    "closed lifecycle error did not map to other/unknown"
  let busyError := GrpcLeanin.Error.mapClientError (.busy "busy")
  check (GrpcLeanin.Error.code busyError == .unknown)
    "busy lifecycle error did not map to other/unknown"
  let closingError := GrpcLeanin.Error.mapClientError .closing
  check (GrpcLeanin.Error.code closingError == .unknown)
    "closing lifecycle error did not map to other/unknown"
  let resetClientError := GrpcLeanin.Error.mapClientError
    (.transport (TransportLeanin.Error.receiveFailed "reset prose"))
  check (GrpcLeanin.Error.code resetClientError == .unavailable)
    "client transport reset did not map to unavailable"
  check (match resetClientError with
         | .status _ _ _ _ (some (.transport .streamReset _)) => true
         | _ => false) "client transport reset lost its streamReset cause"
  -- Stream policy rows.
  let ownerPolicy : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error :=
    .refusal .wrongWorker
  check (isOwnerLaneError (GrpcLeanin.Error.mapStreamPolicyFailure ownerPolicy) .wrongWorker)
    "stream policy wrongWorker did not map to ownerLane wrongWorker"
  let unboundPolicy : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error :=
    .refusal .unboundContext
  check (isOwnerLaneError (GrpcLeanin.Error.mapStreamPolicyFailure unboundPolicy)
      .unboundContext) "stream policy unboundContext did not map to ownerLane unboundContext"
  let bodyLimitPolicy : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error :=
    .refusal (.bodyTooLarge 10)
  let bodyLimitError := GrpcLeanin.Error.mapStreamPolicyFailure bodyLimitPolicy
  check (expectStatus bodyLimitError .resourceExhausted (fun cause =>
    match cause with
    | some (.bodyLimit limit) => limit == 10
    | _ => false)) "stream policy bodyTooLarge did not map to resourceExhausted/bodyLimit"
  let cancelledPolicy : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error :=
    .stream .cancelled
  let cancelledError := GrpcLeanin.Error.mapStreamPolicyFailure cancelledPolicy
  check (expectStatus cancelledError .cancelled (fun cause =>
    match cause with
    | some .cancelled => true
    | _ => false)) "stream cancelled did not map to cancelled/cancelled"
  let deadlinePolicy : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error :=
    .stream .deadline
  let deadlineError := GrpcLeanin.Error.mapStreamPolicyFailure deadlinePolicy
  check (expectStatus deadlineError .deadlineExceeded (fun cause =>
    match cause with
    | some .deadline => true
    | _ => false)) "stream deadline did not map to deadlineExceeded/deadline"
  let resetPolicy : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error :=
    .stream (.transport (.transport (TransportLeanin.Error.receiveFailed "reset prose")))
  let resetPolicyError := GrpcLeanin.Error.mapStreamPolicyFailure resetPolicy
  check (expectStatus resetPolicyError .unavailable (fun cause =>
    match cause with
    | some (.transport .streamReset _) => true
    | _ => false)) "stream transport reset did not map to unavailable/streamReset"
  let unsupportedPolicy : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error :=
    .refusal (.unsupportedKind .awaitOnly)
  let unsupportedError := GrpcLeanin.Error.mapStreamPolicyFailure unsupportedPolicy
  check (expectStatus unsupportedError .internal (fun cause =>
    match cause with
    | some (.protocol _) => true
    | _ => false)) "unsupported stream kind did not map to internal/protocol"
  let unsupportedLocationPolicy :
      Http.Session.StreamPolicyFailure TransportLeanin.Client.Error :=
    .refusal (.unsupportedLocation "bad-location")
  let unsupportedLocationError :=
    GrpcLeanin.Error.mapStreamPolicyFailure unsupportedLocationPolicy
  check (expectStatus unsupportedLocationError .internal (fun cause =>
    match cause with
    | some (.protocol _) => true
    | _ => false)) "unsupported location did not map to internal/protocol"
  let deliveryPolicy : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error :=
    .deliveryFailed "worker failed"
  let deliveryError := GrpcLeanin.Error.mapStreamPolicyFailure deliveryPolicy
  check (expectStatus deliveryError .internal (fun cause =>
    match cause with
    | some (.protocol _) => true
    | _ => false)) "delivery failure did not map to internal/protocol"
  -- Accessor rows for non-status errors.
  check (GrpcLeanin.Error.code (GrpcLeanin.Error.ownerLane .wrongWorker) ==
    .failedPrecondition) "ownerLane Error.code was not failedPrecondition"
  check (!(GrpcLeanin.Error.message (GrpcLeanin.Error.ownerLane .wrongWorker)).isEmpty)
    "ownerLane Error.message was empty"
  check (GrpcLeanin.Error.code (GrpcLeanin.Error.protocol "detail") == .internal)
    "protocol Error.code was not internal"
  check (!(GrpcLeanin.Error.message (GrpcLeanin.Error.protocol "detail")).isEmpty)
    "protocol Error.message was empty"
  collectFailures failures

private def rowU14 : IO (Except String Unit) := do
  let failures ← IO.mkRef (#[] : Array String)
  let check (condition : Bool) (detail : String) : IO Unit := do
    if !condition then failures.modify (·.push detail)
  -- Control: send wakes a parked reader on a fresh empty queue with the arriving piece.
  let qSend ← GrpcLeanin.BodyQueue.new 4
  let sendReader ← (GrpcLeanin.BodyQueue.toHttpSource qSend).openReader
  let parkedSend ← IO.asTask (sendReader.next) _root_.Task.Priority.dedicated
  awaitParked qSend "send wake"
  let sent ← GrpcLeanin.BodyQueue.send qSend "wake-me".toUTF8
  check (sendOk sent) "send wake: send did not report .ok ()"
  let wokeSend? ←
    try
      let woke ← withWatchdog 5000 "send wake" (IO.wait parkedSend)
      pure (some woke)
    catch error => do
      check false s!"send wake: reader task did not complete: {error}"
      pure none
  match wokeSend? with
  | none => pure ()
  | some (.ok (Http.BodyRead.piece bytes)) =>
      check (bytesEq bytes "wake-me".toUTF8)
        "send wake: reader returned a different piece"
  | some (.ok _) => check false "send wake: reader did not return .piece"
  | some (.error error) => check false s!"send wake: reader task failed: {error}"
  let sendParked ← GrpcLeanin.BodyQueue.parkedCount qSend
  check (sendParked == 0)
    s!"send wake: parkedCount was {sendParked} after wake, expected 0"
  GrpcLeanin.BodyQueue.closeSend qSend
  let afterPiece ← sendReader.next
  check (afterPiece == .end) "send wake: closeSend/next did not return .end"
  let lateSend ← GrpcLeanin.BodyQueue.send qSend "late".toUTF8
  check (sendError? lateSend == some .closed)
    "send wake: late send after closeSend did not report .closed"
  -- Control: closeSend wakes a parked reader on a separate fresh empty queue with .end.
  let qCloseSend ← GrpcLeanin.BodyQueue.new 4
  let closeSendReader ← (GrpcLeanin.BodyQueue.toHttpSource qCloseSend).openReader
  let parkedCloseSend ← IO.asTask (closeSendReader.next) _root_.Task.Priority.dedicated
  awaitParked qCloseSend "closeSend wake"
  GrpcLeanin.BodyQueue.closeSend qCloseSend
  let wokeCloseSend? ←
    try
      let woke ← withWatchdog 5000 "closeSend wake" (IO.wait parkedCloseSend)
      pure (some woke)
    catch error => do
      check false s!"closeSend wake: reader task did not complete: {error}"
      pure none
  match wokeCloseSend? with
  | none => pure ()
  | some (.ok Http.BodyRead.end) => pure ()
  | some (.ok _) => check false "closeSend wake: closeSend did not wake the reader with .end"
  | some (.error error) => check false s!"closeSend wake: reader task failed: {error}"
  let closeSendParked ← GrpcLeanin.BodyQueue.parkedCount qCloseSend
  check (closeSendParked == 0)
    s!"closeSend wake: parkedCount was {closeSendParked} after wake, expected 0"
  let lateCloseSend ← GrpcLeanin.BodyQueue.send qCloseSend "late".toUTF8
  check (sendError? lateCloseSend == some .closed)
    "closeSend wake: late send after closeSend did not report .closed"
  collectFailures failures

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
      report "U1" (rowU1 ready)
      report "U2" (rowU2 ready)
      report "U3" (rowU3 ready)
      report "U4" (rowU4 ready)
      report "U5" (rowU5 ready)
      report "U6" (rowU6 ready)
      report "U7" (rowU7 ready)
      report "U11" (rowU11 ready)
      stopPeer peer
  | none =>
      reportSetupFailure ["U1", "U2", "U3", "U4", "U5", "U6", "U7", "U11"]
        "grpcpeer fixture did not start"
  let statusPeer? ←
    try
      let peer ← startPeer statusPeerCommand
      pure (some peer)
    catch error => do
      IO.eprintln s!"setup: statuspeer: {error}"
      pure none
  match statusPeer? with
  | some peer =>
      let ready := peer.ready
      report "U8" (rowU8 ready)
      report "U9" (rowU9 ready)
      stopPeer peer
  | none =>
      reportSetupFailure ["U8", "U9"] "statuspeer fixture did not start"
  report "U10" rowU10
  report "U12" rowU12
  report "U13" rowU13
  report "U14" rowU14
  let failures ← failureCount.get
  if failures == 0 then
    pure 0
  else
    pure 1

end ClientUnaryCheck

def main : IO UInt32 := ClientUnaryCheck.main
