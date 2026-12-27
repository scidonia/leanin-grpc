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
import «Interop».«helloworld»
import «Interop».«helloworldGrpc»

/-!
Loopback interop matrix for the generated `leanin.grpc.test.Interop` client.

The executable starts the T0 gRPC peer once (`tests/peers/cmd/grpcpeer` with per-run
certificates and the offline Go environment), creates one channel with `maxConnections := 1`,
runs rows I1–I10 against it, prints `PASS <id>` or `FAIL <id>: detail` for each row, and exits
nonzero when any row fails or setup fails. All traffic stays on `127.0.0.1`; no row asserts a
receive-window default or wall-clock elapsed time.

Run from the repository root:

```bash
nix develop "path:$PWD" -c bash -c 'lake build interop-check && lake exe interop-check'
```
-/

namespace InteropCheck

open GrpcLeanin
open «leanin».«grpc».«test»

private def grpcPeerCommand : String :=
  "go run -C tests/peers ./cmd/grpcpeer"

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

private def liftAsync {α : Type} (action : LeanIn.Task.Async α) : RowState α :=
  ⟨do
    let value ← action
    pure (.ok value)⟩

private def liftRowIO {α : Type} (action : IO α) : RowState α :=
  liftAsync (LeanIn.Task.Async.ofIO action)

private def ensure (condition : Bool) (detail : String) : RowState Unit :=
  if condition then pure () else throw detail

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

private def ensureCancelled (label : String) {α : Type}
    (outcome : Except GrpcLeanin.Error α) : RowState Unit := do
  match outcome with
  | .ok _ => throw s!"{label}: expected cancelled error, got success"
  | .error error =>
      ensure (expectStatus error .cancelled (fun cause =>
        match cause with
        | some .cancelled => true
        | _ => false))
        s!"{label}: expected cancelled/cancelled, got {showError error}"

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

private def helloRequest (name : String) : «HelloRequest» :=
  { «name» := name }

private def expectOkTerminal (label : String) (info : Grpc.ResponseInfo) : RowState Unit := do
  ensure (info.status.code == .ok)
    s!"{label}: terminal status was {reprStr info.status.code}, expected ok"
  ensure (!info.trailersOnly) s!"{label}: OK terminal response was marked trailers-only"

private def expectNext (label : String) (expected : String)
    (outcome : Except GrpcLeanin.Error (Option «HelloReply»)) : RowState Unit := do
  match outcome with
  | .error error => throw s!"{label}: receiveNext failed: {showError error}"
  | .ok none => throw s!"{label}: expected message {reprStr expected}, got none"
  | .ok (some reply) =>
      ensure (reply.«message» == expected)
        s!"{label}: expected message {reprStr expected}, got {reprStr reply.«message»}"

private def expectEnd (label : String)
    (outcome : Except GrpcLeanin.Error (Option «HelloReply»)) : RowState Unit := do
  match outcome with
  | .error error => throw s!"{label}: receiveNext failed: {showError error}"
  | .ok none => pure ()
  | .ok (some reply) =>
      throw s!"{label}: receiveNext after closeSend delivered {reprStr reply.«message»}"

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

private def onWorker {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (row : RowState α) : RowState α where
  run := ⟨fun k ctx =>
    (callOnWorker e worker row.run).step (fun result ctx' =>
      match result with
      | .ok value => k value ctx'
      | .error detail => k (.error detail) ctx') ctx⟩

private def openChannelOn {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (peer : PeerReady) : RowState GrpcLeanin.Channel :=
  onWorker e worker do
    let hooks ← liftRowIO LeanIn.Runtime.Hooks.new
    let hc ← liftRowIO LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
    let controls ← liftRowIO (TransportLeanin.Controls.withoutStop hooks clock)
    let config : GrpcLeanin.ChannelConfig :=
      { authority := peer.addr,
        tls := { verification := { caFile := some peer.ca } },
        maxConnections := 1 }
    let result ← liftRaw (LeanIn.Task.Async.ofIO
      (GrpcLeanin.Channel.new e config clock (pure controls)))
    match result with
    | .ok channel => pure channel
    | .error error => throw s!"Channel.new failed: {showError error}"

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

private def catchRow (action : RowState Unit) : RowState (Except String Unit) :=
  try
    action
    pure (.ok ())
  catch detail =>
    pure (.error detail)

/-! ## Rows I1–I10 -/

private def rowI1 (channel : GrpcLeanin.Channel) : RowState Unit := do
  let client : «InteropClient» := { channel := channel }
  let reply ← liftRow («InteropClient».«Unary» client (helloRequest "unary-hello"))
  ensure (reply.«message» == "unary-hello")
    s!"expected HelloReply.message \"unary-hello\", got {reprStr reply.«message»}"

private def rowI2 (channel : GrpcLeanin.Channel) : RowState Unit := do
  let client : «InteropClient» := { channel := channel }
  let options : CallOptions := {
    metadata := [asciiMeta "x-grpc-test-count" "3"] }
  let stream ← liftRow
    («InteropClient».«ServerStream» client (helloRequest "stream-hello") options)
  for index in List.range 3 do
    expectNext s!"receiveNext {index}"
      "stream-hello" (← liftRaw («ServerStreamStream».receiveNext stream))
  expectEnd "receiveNext after three messages"
    (← liftRaw («ServerStreamStream».receiveNext stream))
  let info ← liftRow («ServerStreamStream».terminal stream)
  expectOkTerminal "terminal" info

private def rowI3 (channel : GrpcLeanin.Channel) : RowState Unit := do
  let client : «InteropClient» := { channel := channel }
  let stream ← liftRow («InteropClient».«ClientStream» client)
  liftRow («ClientStreamSender».send stream (helloRequest "first"))
  liftRow («ClientStreamSender».send stream (helloRequest "second"))
  liftRow («ClientStreamSender».closeSend stream)
  let reply ← liftRow («ClientStreamSender».reply stream)
  ensure (reply.«message» == "second")
    s!"expected last-wins reply message \"second\", got {reprStr reply.«message»}"

private def rowI4 (channel : GrpcLeanin.Channel) : RowState Unit := do
  let client : «InteropClient» := { channel := channel }
  let call ← liftRow («InteropClient».«BidiEcho» client)
  liftRow («BidiEchoCall».send call (helloRequest "one"))
  expectNext "first echo" "one" (← liftRaw («BidiEchoCall».receiveNext call))
  liftRow («BidiEchoCall».send call (helloRequest "two"))
  expectNext "second echo" "two" (← liftRaw («BidiEchoCall».receiveNext call))
  liftRow («BidiEchoCall».closeSend call)
  expectEnd "after closeSend" (← liftRaw («BidiEchoCall».receiveNext call))
  let info ← liftRow («BidiEchoCall».terminal call)
  expectOkTerminal "terminal" info

private def rowI5 (channel : GrpcLeanin.Channel) : RowState Unit := do
  let client : «InteropClient» := { channel := channel }
  -- Keep one bidi stream open for the whole row.
  let anchor ← liftRow («InteropClient».«BidiEcho» client)
  liftRow («BidiEchoCall».send anchor (helloRequest "anchor"))
  expectNext "anchor first echo" "anchor"
    (← liftRaw («BidiEchoCall».receiveNext anchor))
  -- Generated unary on the same channel.
  let unaryReply ← liftRow («InteropClient».«Unary» client (helloRequest "reuse-unary"))
  ensure (unaryReply.«message» == "reuse-unary")
    s!"unary echo differs: {reprStr unaryReply.«message»}"
  -- Generated server-streaming on the same channel.
  let stream ← liftRow
    («InteropClient».«ServerStream» client (helloRequest "reuse-stream") {
      metadata := [asciiMeta "x-grpc-test-count" "1"] })
  expectNext "reuse server-stream" "reuse-stream"
    (← liftRaw («ServerStreamStream».receiveNext stream))
  expectEnd "reuse server-stream end"
    (← liftRaw («ServerStreamStream».receiveNext stream))
  expectOkTerminal "reuse server-stream"
    (← liftRow («ServerStreamStream».terminal stream))
  -- Generated client-streaming on the same channel.
  let upload ← liftRow («InteropClient».«ClientStream» client)
  liftRow («ClientStreamSender».send upload (helloRequest "reuse-client"))
  liftRow («ClientStreamSender».closeSend upload)
  let uploadReply ← liftRow («ClientStreamSender».reply upload)
  ensure (uploadReply.«message» == "reuse-client")
    s!"client-stream echo differs: {reprStr uploadReply.«message»}"
  -- A second generated bidi exchange on the same channel.
  let second ← liftRow («InteropClient».«BidiEcho» client)
  liftRow («BidiEchoCall».send second (helloRequest "reuse-bidi"))
  expectNext "second bidi echo" "reuse-bidi"
    (← liftRaw («BidiEchoCall».receiveNext second))
  liftRow («BidiEchoCall».closeSend second)
  expectEnd "second bidi end" (← liftRaw («BidiEchoCall».receiveNext second))
  expectOkTerminal "second bidi" (← liftRow («BidiEchoCall».terminal second))
  -- Finish the anchor stream.
  liftRow («BidiEchoCall».closeSend anchor)
  expectEnd "anchor end" (← liftRaw («BidiEchoCall».receiveNext anchor))
  expectOkTerminal "anchor" (← liftRow («BidiEchoCall».terminal anchor))

private def rowI6 (channel : GrpcLeanin.Channel) : RowState Unit := do
  let client : «InteropClient» := { channel := channel }
  let traceBytes := bytesOfList [0, 1, 2, 3]
  let options : CallOptions := {
    metadata := [
      asciiMeta "x-grpc-test-count" "1",
      asciiMeta "x-echo-foo" "bar",
      binMeta "x-echo-trace-bin" traceBytes ] }
  let stream ← liftRow
    («InteropClient».«ServerStream» client (helloRequest "metadata-hello") options)
  expectNext "metadata echo message" "metadata-hello"
    (← liftRaw («ServerStreamStream».receiveNext stream))
  expectEnd "metadata echo end" (← liftRaw («ServerStreamStream».receiveNext stream))
  let info ← liftRow («ServerStreamStream».terminal stream)
  ensure (info.status.code == .ok)
    s!"terminal status was {reprStr info.status.code}, expected ok"
  ensure (metaAscii info.headers "x-echo-foo" "bar")
    s!"response headers lack x-echo-foo: bar: {reprStr info.headers}"
  ensure (metaAscii info.trailers "x-echo-foo" "bar")
    s!"response trailers lack x-echo-foo: bar: {reprStr info.trailers}"
  ensure (metaBinary info.headers "x-echo-trace-bin" traceBytes)
    s!"response headers lack x-echo-trace-bin raw bytes: {reprStr info.headers}"
  ensure (metaBinary info.trailers "x-echo-trace-bin" traceBytes)
    s!"response trailers lack x-echo-trace-bin raw bytes: {reprStr info.trailers}"

private def rowI7 (channel : GrpcLeanin.Channel) : RowState Unit := do
  let client : «InteropClient» := { channel := channel }
  let detailsBytes := bytesOfList [10, 4, 116, 101, 115, 116]
  let options : CallOptions := {
    metadata := [
      asciiMeta "x-grpc-test-status" "5",
      asciiMeta "x-grpc-test-message" "not%20found",
      binMeta "x-grpc-test-status-details-bin" detailsBytes,
      asciiMeta "x-echo-k" "v" ] }
  match ← liftRaw («InteropClient».«Unary» client (helloRequest "status") options) with
  | .ok reply =>
      throw s!"expected non-OK status, got HelloReply {reprStr reply.«message»}"
  | .error error =>
      match statusParts error with
      | none => throw s!"expected Error.status, got {showError error}"
      | some (status, headers, trailers, trailersOnly, cause) => do
          ensure (status.code == .notFound)
            s!"expected code notFound, got {reprStr status.code}"
          ensure (status.message == "not found")
            s!"expected message \"not found\", got {reprStr status.message}"
          ensure (match status.detailsBin with
              | some bytes => bytesEq bytes detailsBytes
              | none => false)
            s!"expected detailsBin {reprStr detailsBytes.toList}, got {reprStr status.detailsBin}"
          ensure (!trailersOnly) "expected trailersOnly false"
          ensure (metaAscii headers "x-echo-k" "v")
            s!"response headers lack x-echo-k: v: {reprStr headers}"
          ensure (metaAscii trailers "x-echo-k" "v")
            s!"response trailers lack x-echo-k: v: {reprStr trailers}"
          ensure (match cause with | some .status => true | _ => false)
            s!"expected cause .status, got {reprStr cause}"

private def rowI8 (channel : GrpcLeanin.Channel) : RowState Unit := do
  let client : «InteropClient» := { channel := channel }
  let options : CallOptions := {
    metadata := [
      asciiMeta "x-grpc-test-trailers-only" "1",
      asciiMeta "x-grpc-test-status" "3",
      asciiMeta "x-grpc-test-message" "bad",
      asciiMeta "x-echo-note" "present" ] }
  match ← liftRaw («InteropClient».«Unary» client (helloRequest "trailers-only") options) with
  | .ok _ => throw "trailers-only response delivered a message"
  | .error error =>
      match statusParts error with
      | none => throw s!"expected Error.status, got {showError error}"
      | some (status, headers, trailers, trailersOnly, _) => do
          ensure (status.code == .invalidArgument)
            s!"expected code invalidArgument, got {reprStr status.code}"
          ensure (status.message == "bad")
            s!"expected message \"bad\", got {reprStr status.message}"
          ensure trailersOnly "expected trailersOnly true"
          ensure trailers.isEmpty
            s!"expected empty trailers, got {reprStr trailers}"
          ensure (metaAscii headers "x-echo-note" "present")
            s!"response headers lack x-echo-note: present: {reprStr headers}"
          ensure (metaValue headers "grpc-status").isNone
            "response headers contain reserved grpc-status metadata"

private def rowI9 (channel : GrpcLeanin.Channel) : RowState Unit := do
  let client : «InteropClient» := { channel := channel }
  let options : CallOptions := {
    metadata := [asciiMeta "x-grpc-test-delay-ms" "5000"],
    timeout? := some { nanoseconds := 1000000000 },
    time? := some (CallTime.manual (pure 0) (fun _ => pure ())) }
  match ← liftRaw («InteropClient».«Unary» client (helloRequest "deadline") options) with
  | .ok _ => throw "deadline call returned success"
  | .error error =>
      ensure (expectStatus error .deadlineExceeded (fun cause =>
          match cause with
          | some .deadline => true
          | _ => false))
        s!"expected deadlineExceeded/deadline, got {showError error}"
  let sibling ← liftRow («InteropClient».«Unary» client (helloRequest "after-deadline"))
  ensure (sibling.«message» == "after-deadline")
    s!"sibling unary echo differs: {reprStr sibling.«message»}"

private def rowI10 (channel : GrpcLeanin.Channel) : RowState Unit := do
  let client : «InteropClient» := { channel := channel }
  let target ← liftRow
    («InteropClient».«BidiEcho» client {
      metadata := [asciiMeta "x-grpc-test-delay-ms" "5000"] })
  liftRow («BidiEchoCall».send target (helloRequest "cancel"))
  liftRow («BidiEchoCall».cancel target)
  ensureCancelled "receiveNext" (← liftRaw («BidiEchoCall».receiveNext target))
  ensureCancelled "terminal" (← liftRaw («BidiEchoCall».terminal target))
  match ← liftRaw («BidiEchoCall».send target (helloRequest "late")) with
  | .ok () => throw "late send after cancel was accepted"
  | .error error =>
      ensure (isSendRefusal error)
        s!"late send expected failedPrecondition or cancelled, got {showError error}"
  let sibling ← liftRow («InteropClient».«Unary» client (helloRequest "after-cancel"))
  ensure (sibling.«message» == "after-cancel")
    s!"sibling unary echo differs: {reprStr sibling.«message»}"

/-! ## Entry point -/

def main : IO UInt32 := do
  let ids := ["I1", "I2", "I3", "I4", "I5", "I6", "I7", "I8", "I9", "I10"]
  let failureCount ← IO.mkRef (0 : Nat)
  let reportedCount ← IO.mkRef (0 : Nat)
  let grpcPeer? ←
    try
      let peer ← startPeer grpcPeerCommand
      pure (Except.ok peer)
    catch error => do
      IO.eprintln s!"setup: grpcpeer: {error}"
      pure (Except.error (toString error))
  match grpcPeer? with
  | .error detail =>
      for id in ids do
        IO.println s!"FAIL {id}: grpcpeer fixture did not start: {detail}"
      return 1
  | .ok peer =>
      let ready := peer.ready
      let runResult ←
        try
          runWithExecutorN 1 fun e => do
            let channel ← openChannelOn e 0 ready
            onWorker e 0 do
              let rows : List (String × RowState Unit) := [
                ("I1", rowI1 channel),
                ("I2", rowI2 channel),
                ("I3", rowI3 channel),
                ("I4", rowI4 channel),
                ("I5", rowI5 channel),
                ("I6", rowI6 channel),
                ("I7", rowI7 channel),
                ("I8", rowI8 channel),
                ("I9", rowI9 channel),
                ("I10", rowI10 channel) ]
              for (id, row) in rows do
                liftRowIO (reportedCount.modify (· + 1))
                match ← catchRow row with
                | .ok () =>
                    liftRowIO (IO.println s!"PASS {id}")
                | .error detail => do
                    liftRowIO (IO.println s!"FAIL {id}: {detail}")
                    liftRowIO (failureCount.modify (· + 1))
              pure (some channel)
        catch error => pure (.error s!"exception: {error}")
      let reported ← reportedCount.get
      match runResult with
      | .ok () => pure ()
      | .error detail =>
          if reported == 0 then
            for id in ids do
              IO.println s!"FAIL {id}: {detail}"
            failureCount.set ids.length
          else do
            IO.println s!"FAIL close: {detail}"
            failureCount.modify (· + 1)
      stopPeer peer
      let failures ← failureCount.get
      if failures == 0 then
        pure 0
      else
        pure 1

end InteropCheck

def main : IO UInt32 := InteropCheck.main
