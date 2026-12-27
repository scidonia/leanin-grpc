import Grpc
import GrpcLeanin.Error
import GrpcLeanin.Channel
import GrpcLeanin.Call
import GrpcLeanin.Unary
import TransportLeanin.Client
import TransportLeanin.Error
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
Loopback behavior check for the typed reset-code mapping and GOAWAY-unprocessed classification.

The executable starts the loopback fixture `tests/reset/resetpeer`, runs rows R1–R7, prints
`PASS <id>` or `FAIL <id>: detail` for each row, and exits nonzero when any row fails. Rows
R1–R6 drive a `GrpcLeanin.Channel` over one executor worker against the peer's TLS ALPN h2
listener; row R7 is a pure check of the transport-error mapping. All traffic stays on
`127.0.0.1`; the peer runs under the offline Go environment with a per-run certificate directory.

Run from the repository root:

```bash
nix develop "path:$PWD" -c bash -c 'lake build reset-check && lake exe reset-check'
```
-/

namespace ResetCheck

open GrpcLeanin

private def resetPeerCommand : String :=
  "go run -C tests/reset/resetpeer ."

private def cancelPath : String := "/reset/cancel"
private def refusedPath : String := "/reset/refused"
private def calmPath : String := "/reset/calm"
private def securityPath : String := "/reset/security"
private def defaultPath : String := "/reset/default"
private def goAwayUnprocessedPath : String := "/goaway/unprocessed"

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

private def showError (error : GrpcLeanin.Error) : String :=
  s!"code {reprStr (GrpcLeanin.Error.code error)} message {reprStr (GrpcLeanin.Error.message error)} raw {reprStr error}"

private def isCoarseResetCause (error : GrpcLeanin.Error) : Bool :=
  match error with
  | .status _ _ _ _ (some (.transport .streamReset _)) => true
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

private def withChannelRow (peer : PeerReady)
    (body : GrpcLeanin.Channel → RowState Unit) : IO (Except String Unit) :=
  runWithExecutorN 1 fun e => do
    let channel ← openChannelOn e 0 peer
    body channel
    pure (some channel)

/-! ## Rows R1–R5: reset-code mapping -/

private def expectResetRow (peer : PeerReady) (path : String) (expected : Grpc.StatusCode)
    (label : String) : IO (Except String Unit) :=
  withChannelRow peer fun channel => do
    let result ← liftRaw (GrpcLeanin.unary channel path "req".toUTF8 {})
    match result with
    | .ok _ => throw s!"{label}: expected a reset error, got an OK result"
    | .error error => do
        ensure (GrpcLeanin.Error.code error == expected)
          s!"{label}: expected code {reprStr expected}, got {showError error}"
        ensure (!isCoarseResetCause error)
          s!"{label}: expected a typed reset cause, got the coarse streamReset cause ({showError error})"

private def rowR1 (peer : PeerReady) : IO (Except String Unit) :=
  expectResetRow peer cancelPath .cancelled "R1"

private def rowR2 (peer : PeerReady) : IO (Except String Unit) :=
  expectResetRow peer refusedPath .unavailable "R2"

private def rowR3 (peer : PeerReady) : IO (Except String Unit) :=
  expectResetRow peer calmPath .resourceExhausted "R3"

private def rowR4 (peer : PeerReady) : IO (Except String Unit) :=
  expectResetRow peer securityPath .permissionDenied "R4"

private def rowR5 (peer : PeerReady) : IO (Except String Unit) :=
  expectResetRow peer defaultPath .internal "R5"

/-! ## Row R6: GOAWAY unprocessed mapping -/

private def rowR6 (peer : PeerReady) : IO (Except String Unit) :=
  withChannelRow peer fun channel => do
    let result ← liftRaw (GrpcLeanin.unary channel goAwayUnprocessedPath "req".toUTF8 {})
    match result with
    | .ok _ => throw "R6: expected a GOAWAY-unprocessed error, got an OK result"
    | .error error => do
        ensure (GrpcLeanin.Error.code error == .unavailable)
          s!"R6: expected code unavailable, got {showError error}"
        ensure (match error with
                | .status _ _ _ _ (some (.transport .goAway _)) => true
                | _ => false)
          s!"R6: expected cause transport goAway, got {showError error}"

/-! ## Row R7: transport receiveFailed mapping -/

private def rowR7 : IO (Except String Unit) := do
  let (failure, detail) := GrpcLeanin.Error.mapTransportError
    (TransportLeanin.Error.receiveFailed "reset prose")
  let mappedCode := Grpc.mapTransportFailure failure
  if failure != .streamReset then
    pure (.error s!"R7: receiveFailed mapped to {reprStr failure}, expected streamReset")
  else if mappedCode != .unavailable then
    pure (.error s!"R7: streamReset mapped to {reprStr mappedCode}, expected unavailable")
  else if detail != "reset prose" then
    pure (.error s!"R7: detail was {reprStr detail}, expected \"reset prose\"")
  else
    let clientError := GrpcLeanin.Error.mapClientError
      (.transport (TransportLeanin.Error.receiveFailed "reset prose"))
    if GrpcLeanin.Error.code clientError != .unavailable then
      pure (.error s!"R7: mapClientError code was {showError clientError}")
    else if match clientError with
            | .status _ _ _ _ (some (.transport .streamReset got)) => got == "reset prose"
            | _ => false then
      pure (.ok ())
    else
      pure (.error s!"R7: mapClientError lost streamReset cause/detail: {showError clientError}")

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
  let peer? ←
    try
      let peer ← startPeer resetPeerCommand
      pure (some peer)
    catch error => do
      IO.eprintln s!"setup: resetpeer: {error}"
      pure none
  match peer? with
  | some peer =>
      let ready := peer.ready
      report "R1" (rowR1 ready)
      report "R2" (rowR2 ready)
      report "R3" (rowR3 ready)
      report "R4" (rowR4 ready)
      report "R5" (rowR5 ready)
      report "R6" (rowR6 ready)
      stopPeer peer
  | none =>
      reportSetupFailure ["R1", "R2", "R3", "R4", "R5", "R6"]
        "resetpeer fixture did not start"
  report "R7" rowR7
  let failures ← failureCount.get
  if failures == 0 then
    pure 0
  else
    pure 1

end ResetCheck

def main : IO UInt32 := ResetCheck.main
