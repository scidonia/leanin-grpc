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
Loopback behavior check for the explicit cleartext h2c channel mode.

The executable starts a cleartext `tests/peers/cmd/grpcpeer` per peer-backed row, runs rows
H1a, H1b, H2–H10, H11a, H11b, H12a, and H12b, prints `PASS <id>` or `FAIL <id>: detail` for each
row, and exits nonzero when any row fails or a row's peer setup cannot start. All traffic stays on
`127.0.0.1`; cleartext peer processes run under the offline Go environment with a per-row
temporary directory.

Run from the repository root:

```bash
nix develop "path:$PWD" -c bash -c 'lake build h2c-check && lake exe h2c-check'
```
-/

namespace H2CCheck

open GrpcLeanin

private def cleartextPeerCommand : String :=
  "go run -C tests/peers ./cmd/grpcpeer"

private def otlpPath : String :=
  "/opentelemetry.proto.collector.traces.v1.TraceService/Export"

private def unusedLoopbackAuthority : String :=
  "127.0.0.1:9"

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
  s!"code {reprStr (GrpcLeanin.Error.code error)} message {reprStr (GrpcLeanin.Error.message error)} error {reprStr error}"

private def statusParts (error : GrpcLeanin.Error) :
    Option (Grpc.Status × List Grpc.MetaEntry × List Grpc.MetaEntry × Bool ×
      Option GrpcLeanin.ErrorCause) :=
  match error with
  | .status status headers trailers trailersOnly cause =>
      some (status, headers, trailers, trailersOnly, cause)
  | _ => none

private def isDeadlineCause : Option GrpcLeanin.ErrorCause → Bool
  | some .deadline => true
  | _ => false

private def isCancelledCause : Option GrpcLeanin.ErrorCause → Bool
  | some .cancelled => true
  | _ => false

private def isStatusCause : Option GrpcLeanin.ErrorCause → Bool
  | some .status => true
  | _ => false

private def isTransportCause : Option GrpcLeanin.ErrorCause → Bool
  | some (.transport _ _) => true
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

private def hasMeta (entries : List Grpc.MetaEntry) (name : String) : Bool :=
  (metaValue entries name).isSome

/-! ## Fixture processes -/

private abbrev PeerChild := IO.Process.Child
  { stdin := .piped, stdout := .piped, stderr := .inherit }

private structure Peer where
  child : PeerChild
  addr : String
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

private def parseCleartextReady (line : String) : Option String :=
  jsonStringField line "addr"

/-- The cleartext peer wrapper keeps a FIFO as the peer's stdin. The wrapper reads one control line
from its own stdin; on teardown it closes the FIFO write end, which gives the peer a clean stdin EOF
before the wrapper waits for it. No `-cert-dir` is passed in cleartext mode. -/
private def cleartextPeerScript : String :=
  "set -e\n" ++
  "fifo=\"$1/peer-stdin.fifo\"\n" ++
  "mkfifo \"$fifo\"\n" ++
  "go run -C tests/peers ./cmd/grpcpeer -cleartext -conn-log \"$1/conn.jsonl\" < \"$fifo\" 3>&- &\n" ++
  "pid=$!\n" ++
  "exec 3>\"$fifo\"\n" ++
  "read -r _ || true\n" ++
  "exec 3>&-\n" ++
  "wait $pid\n"

private def startCleartextPeer : IO Peer := do
  let tempDir ← IO.FS.createTempDir
  let root ← IO.currentDir
  let child ←
    try
      IO.Process.spawn {
        cmd := "bash"
        args := #["-c", cleartextPeerScript, "_", tempDir.toString]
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
      throw (IO.userError s!"could not start cleartext peer: {error}")
  let line ←
    try withWatchdog 30000 "cleartext peer ready line" (readLineFrom child.stdout 8192)
    catch error => do
      try child.kill catch _ => pure ()
      try let _ ← child.wait catch _ => pure ()
      try IO.FS.removeDirAll tempDir catch _ => pure ()
      throw error
  let text := line.trimAscii.toString
  match parseCleartextReady text with
  | some addr => pure { child := child, addr := addr, tempDir := tempDir }
  | none => do
      try child.kill catch _ => pure ()
      try let _ ← child.wait catch _ => pure ()
      try IO.FS.removeDirAll tempDir catch _ => pure ()
      throw (IO.userError s!"cleartext peer printed no valid ready line: {reprStr text}")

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

private def withCleartextPeer (action : Peer → IO (Except String Unit)) :
    IO (Except String Unit) := do
  let started ←
    try
      let peer ← startCleartextPeer
      pure (Except.ok peer)
    catch error =>
      pure (.error s!"peer setup failed: {error}")
  match started with
  | .error detail => pure (.error detail)
  | .ok peer =>
      let result ←
        try action peer
        catch error => pure (.error s!"exception: {error}")
      stopPeer peer
      pure result

private def peerPort (addr : String) : RowState String := do
  match addr.splitOn ":" with
  | [_host, port] =>
      ensure (!port.isEmpty) s!"peer ready line has an empty port: {reprStr addr}"
      pure port
  | _ => throw s!"peer ready line address is not host:port: {reprStr addr}"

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

private def newChannelWith {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (config : GrpcLeanin.ChannelConfig) : RowState GrpcLeanin.Channel := do
  let hooks ← liftRowIO LeanIn.Runtime.Hooks.new
  let hc ← liftRowIO LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  let controls ← liftRowIO (TransportLeanin.Controls.withoutStop hooks clock)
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

private def rawStreamOptions : Http.Session.StreamOptions :=
  { retainBody := false
    followRedirects := false }

private def parseUrl (text : String) : RowState Http.Url := do
  match Http.Url.parse? text with
  | some url => pure url
  | none => throw s!"invalid absolute URL: {reprStr text}"

private def rawRequest (url : Http.Url) : Http.Request :=
  { method := .post
    url := url
    headers := #[]
    body := ByteArray.empty
    bodySource := none }

private def streamOutcomeLabel : Except GrpcLeanin.Error TransportLeanin.Client.StreamHandle →
    String
  | .ok _ => "a stream handle"
  | .error error => s!"Error: {showError error}"

private def expectSchemeRefusal (result : Except GrpcLeanin.Error
    TransportLeanin.Client.StreamHandle)
    (expectedScheme wrongScheme : String) (label : String) : RowState Unit := do
  let expectedDetail :=
    s!"request scheme \"{wrongScheme}\" does not match channel security (expected \"{expectedScheme}\")"
  match result with
  | .ok _ => throw s!"{label}: expected Error.protocol scheme refusal, got {streamOutcomeLabel result}"
  | .error error =>
      match error with
      | .protocol detail => do
          ensure (detail == expectedDetail)
            s!"{label}: expected exact refusal detail {reprStr expectedDetail}, got {reprStr detail}"
      | other => throw s!"{label}: expected Error.protocol, got {showError other}"

/-! ## Rows H1a, H1b, H11a — channel creation without a peer -/

private def rowH1a : IO (Except String Unit) := do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0
      { authority := "localhost:4317", security := .cleartext }
    ensure (GrpcLeanin.Channel.authority channel == "localhost:4317")
      s!"Channel.authority was {reprStr (GrpcLeanin.Channel.authority channel)}, expected \"localhost:4317\""
    pure (some channel)

private def rowH1b : IO (Except String Unit) := do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0
      { authority := "127.0.0.1:4317", security := .cleartext }
    ensure (GrpcLeanin.Channel.authority channel == "127.0.0.1:4317")
      s!"Channel.authority was {reprStr (GrpcLeanin.Channel.authority channel)}, expected \"127.0.0.1:4317\""
    pure (some channel)

private def rowH11a : IO (Except String Unit) := do
  runWithExecutorN 1 fun _e => do
    let defaultConfig : GrpcLeanin.ChannelConfig := { authority := "127.0.0.1:4317" }
    ensure (defaultConfig.security == .tls)
      s!"default ChannelConfig.security was {reprStr defaultConfig.security}, expected .tls"
    let tlsCtor : GrpcLeanin.ChannelSecurity := .tls
    let cleartextCtor : GrpcLeanin.ChannelSecurity := .cleartext
    ensure (tlsCtor != cleartextCtor)
      "ChannelSecurity.tls and ChannelSecurity.cleartext must be distinct public constructors"
    pure none

/-! ## Rows H2–H8 — unary calls over h2c -/

private def rowH2 : IO (Except String Unit) := withCleartextPeer fun peer => do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0
      { authority := peer.addr, security := .cleartext }
    let payload := bytesOfList [0x0a, 0x02, 0x68, 0x69]
    let result ← liftRaw (GrpcLeanin.unary channel otlpPath payload {})
    match result with
    | .ok response => do
        ensure (response.info.status.code == .ok)
          s!"expected status ok, got {reprStr response.info.status.code}"
        ensure (!response.info.trailersOnly)
          "OK unary response was marked trailers-only"
        ensure (bytesEq response.payload payload)
          "echoed payload differs from the OTLP request payload"
        pure (some channel)
    | .error error => throw s!"expected OK unary result over h2c, got {showError error}"

private def rowH3 : IO (Except String Unit) := withCleartextPeer fun peer => do
  runWithExecutorN 1 fun e => do
    let port ← peerPort peer.addr
    let authority := "localhost:" ++ port
    let channel ← newChannelWith e 0
      { authority := authority, security := .cleartext }
    let payload := bytesOfList [0x0a, 0x03, 0x6c, 0x6f, 0x63]
    let result ← liftRaw (GrpcLeanin.unary channel otlpPath payload {})
    match result with
    | .ok response => do
        ensure (response.info.status.code == .ok)
          s!"expected status ok for localhost authority, got {reprStr response.info.status.code}"
        ensure (!response.info.trailersOnly)
          "OK unary response over localhost authority was marked trailers-only"
        ensure (bytesEq response.payload payload)
          "echoed payload differs for localhost authority"
        pure (some channel)
    | .error error =>
        throw s!"expected OK unary result over h2c with localhost authority, got {showError error}"

private def rowH4 : IO (Except String Unit) := withCleartextPeer fun peer => do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0
      { authority := peer.addr, security := .cleartext }
    let options : GrpcLeanin.CallOptions := {
      metadata := [asciiMeta "x-grpc-test-empty-response" "1"] }
    let result ← liftRaw
      (GrpcLeanin.unary channel otlpPath (bytesOfList [0x0a, 0x01, 0x7a]) options)
    match result with
    | .ok response => do
        ensure (response.info.status.code == .ok)
          s!"expected status ok for zero-byte response message, got {reprStr response.info.status.code}"
        ensure (!response.info.trailersOnly)
          "OK zero-byte response was marked trailers-only"
        ensure (response.payload.size == 0)
          s!"expected empty response payload, got {response.payload.size} bytes"
        ensure (bytesEq response.payload ByteArray.empty)
          "zero-byte response payload is not byte-equal to empty"
        pure (some channel)
    | .error error =>
        throw s!"expected OK unary result with zero-byte message, got {showError error}"

private def rowH5 : IO (Except String Unit) := withCleartextPeer fun peer => do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0 {
      authority := peer.addr
      security := .cleartext
      defaultMetadata := [asciiMeta "x-echo-default" "d"] }
    let raw := bytesOfList [0, 1, 2, 3]
    let options : GrpcLeanin.CallOptions := {
      metadata := [
        asciiMeta "x-echo-foo" "bar",
        binMeta "x-echo-trace-bin" raw ] }
    let payload := bytesOfList [0x0a, 0x02, 0x6d, 0x64]
    let result ← liftRaw (GrpcLeanin.unary channel otlpPath payload options)
    match result with
    | .ok response => do
        ensure (response.info.status.code == .ok)
          s!"expected status ok for metadata round-trip, got {reprStr response.info.status.code}"
        ensure (bytesEq response.payload payload)
          "echoed payload differs on metadata round-trip"
        ensure (metaAscii response.info.headers "x-echo-default" "d")
          "response headers lack echoed default metadata"
        ensure (metaAscii response.info.trailers "x-echo-default" "d")
          "response trailers lack echoed default metadata"
        ensure (metaAscii response.info.headers "x-echo-foo" "bar")
          "response headers lack echoed per-call ASCII metadata"
        ensure (metaBinary response.info.headers "x-echo-trace-bin" raw)
          "response headers lack exact echoed per-call binary metadata"
        ensure (metaAscii response.info.trailers "x-echo-foo" "bar")
          "response trailers lack echoed per-call ASCII metadata"
        ensure (metaBinary response.info.trailers "x-echo-trace-bin" raw)
          "response trailers lack exact echoed per-call binary metadata"
        pure (some channel)
    | .error error => throw s!"expected OK metadata round-trip over h2c, got {showError error}"

private def rowH6 : IO (Except String Unit) := withCleartextPeer fun peer => do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0
      { authority := peer.addr, security := .cleartext }
    let details := bytesOfList [9, 8, 7]
    let options : GrpcLeanin.CallOptions := {
      metadata := [
        asciiMeta "x-grpc-test-status" "5",
        asciiMeta "x-grpc-test-message" "not%20found",
        binMeta "x-grpc-test-status-details-bin" details,
        asciiMeta "x-echo-note" "present" ] }
    let result ← liftRaw (GrpcLeanin.unary channel otlpPath (bytesOfList [0x01]) options)
    match result with
    | .ok _ => throw "expected a non-OK status error, got an OK result"
    | .error error =>
        match statusParts error with
        | none => throw s!"expected Error.status, got {showError error}"
        | some (status, headers, trailers, trailersOnly, cause) => do
            ensure (status.code == .notFound)
              s!"expected notFound, got {reprStr status.code}"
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
            ensure (isStatusCause cause)
              s!"expected cause .status, got {reprStr cause}"
            pure (some channel)

private def rowH7 : IO (Except String Unit) := withCleartextPeer fun peer => do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0
      { authority := peer.addr, security := .cleartext }
    let options : GrpcLeanin.CallOptions := {
      metadata := [
        asciiMeta "x-grpc-test-trailers-only" "1",
        asciiMeta "x-grpc-test-status" "3",
        asciiMeta "x-grpc-test-message" "bad",
        asciiMeta "x-echo-note" "present" ] }
    let result ← liftRaw (GrpcLeanin.unary channel otlpPath (bytesOfList [0x01]) options)
    match result with
    | .ok _ => throw "expected a trailers-only status error, got an OK result"
    | .error error =>
        match statusParts error with
        | none => throw s!"expected Error.status, got {showError error}"
        | some (status, headers, trailers, trailersOnly, _cause) => do
            ensure (status.code == .invalidArgument)
              s!"expected invalidArgument, got {reprStr status.code}"
            ensure (status.message == "bad")
              s!"expected head-header message \"bad\", got {reprStr status.message}"
            ensure trailersOnly "trailers-only response was not classified trailers-only"
            ensure (trailers.isEmpty)
              s!"expected empty trailers, got {reprStr trailers}"
            ensure (metaAscii headers "x-echo-note" "present")
              "trailers-only response headers lack echoed metadata"
            ensure (!hasMeta headers "grpc-status")
              "response headers expose a reserved grpc-status metadata entry"
            ensure (!hasMeta trailers "grpc-status")
              "response trailers expose a reserved grpc-status metadata entry"
            pure (some channel)

private def rowH8 : IO (Except String Unit) := withCleartextPeer fun peer => do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0
      { authority := peer.addr, security := .cleartext }
    let manualTime := GrpcLeanin.CallTime.manual (pure 0) (fun _ => pure ())
    let options : GrpcLeanin.CallOptions := {
      metadata := [asciiMeta "x-grpc-test-delay-ms" "5000"]
      timeout? := some { nanoseconds := 1000000000 }
      time? := some manualTime }
    let delayed ← liftRaw (GrpcLeanin.unary channel otlpPath (bytesOfList [0x01]) options)
    match delayed with
    | .ok _ => throw "expected deadlineExceeded, got an OK result"
    | .error error =>
        ensure (match statusParts error with
          | some (status, _, _, _, cause) =>
              status.code == .deadlineExceeded && isDeadlineCause cause
          | none => false)
          s!"expected deadlineExceeded with cause deadline, got {showError error}"
    let payload := bytesOfList [0x0a, 0x05, 0x73, 0x69, 0x62, 0x6c, 0x69]
    let sibling ← liftRaw (GrpcLeanin.unary channel otlpPath payload {})
    match sibling with
    | .error error => throw s!"sibling call failed after deadline: {showError error}"
    | .ok response => do
        ensure (response.info.status.code == .ok)
          s!"sibling status was {reprStr response.info.status.code}, not ok"
        ensure (bytesEq response.payload payload) "sibling echoed payload differs"
        pure (some channel)

/-! ## Row H9 — cancellation over h2c with sibling isolation -/

private def rowH9 : IO (Except String Unit) := withCleartextPeer fun peer => do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0
      { authority := peer.addr, security := .cleartext }
    let options : GrpcLeanin.CallOptions := {
      metadata := [asciiMeta "x-grpc-test-delay-ms" "5000"] }
    let call ← openCallOn e 0 channel otlpPath .unary options
    let payload := bytesOfList [0x0a, 0x05, 0x63, 0x61, 0x6e, 0x63, 0x65]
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
        ensure (match statusParts error with
          | some (status, _, _, _, cause) =>
              status.code == .cancelled && isCancelledCause cause
          | none => false)
          s!"expected cancelled with cause cancelled from receiveNext, got {showError error}"
    let terminal ← callRow e 0 (GrpcLeanin.Call.terminal call)
    match terminal with
    | .ok _ => throw "expected cancelled terminal outcome, got response info"
    | .error error =>
        ensure (match statusParts error with
          | some (status, _, _, _, cause) =>
              status.code == .cancelled && isCancelledCause cause
          | none => false)
          s!"expected cancelled with cause cancelled from terminal, got {showError error}"
    let siblingPayload := bytesOfList [0x0a, 0x03, 0x73, 0x69, 0x62]
    let sibling ← liftRaw (GrpcLeanin.unary channel otlpPath siblingPayload {})
    match sibling with
    | .error error => throw s!"sibling call failed after cancel: {showError error}"
    | .ok response => do
        ensure (response.info.status.code == .ok)
          s!"sibling status after cancel was {reprStr response.info.status.code}, not ok"
        ensure (bytesEq response.payload siblingPayload)
          "sibling echoed payload differs after cancel"
        pure (some channel)

/-! ## Row H10 — connection reuse over h2c -/

private def rowH10 : IO (Except String Unit) := withCleartextPeer fun peer => do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0 {
      authority := peer.addr
      security := .cleartext
      maxConnections := 1 }
    let payloads : List (List UInt8) := [
      [0x0a, 0x03, 0x6f, 0x6e, 0x65],
      [0x0a, 0x03, 0x74, 0x77, 0x6f],
      [0x0a, 0x05, 0x74, 0x68, 0x72, 0x65, 0x65] ]
    for bytes in payloads do
      let payload := bytesOfList bytes
      let result ← liftRaw (GrpcLeanin.unary channel otlpPath payload {})
      match result with
      | .ok response => do
          ensure (response.info.status.code == .ok)
            s!"reuse call status was {reprStr response.info.status.code}, not ok"
          ensure (bytesEq response.payload payload)
            "reuse call echoed payload differs from request"
      | .error error => throw s!"reuse call failed: {showError error}"
    let logPath := peer.tempDir / "conn.jsonl"
    let logText ← liftRowIO (IO.FS.readFile logPath)
    let records := (logText.splitOn "\n").filter fun line => !line.trimAscii.toString.isEmpty
    ensure (records.length == 1)
      s!"expected exactly one accepted TCP connection record, got {records.length}: {reprStr logText}"
    pure (some channel)

/-! ## Row H11b — explicit TLS channel does not downgrade to a cleartext peer -/

private def rowH11b : IO (Except String Unit) := withCleartextPeer fun peer => do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0
      { authority := peer.addr, security := .tls }
    let payload := bytesOfList [0x0a, 0x02, 0x74, 0x6c]
    let result ← liftRaw (GrpcLeanin.unary channel otlpPath payload {})
    match result with
    | .ok _ => throw "explicit .tls channel unexpectedly succeeded against a cleartext peer"
    | .error error =>
        match statusParts error with
        | none => throw s!"expected Error.status with unavailable transport cause, got {showError error}"
        | some (status, _headers, _trailers, _trailersOnly, cause) => do
            ensure (status.code == .unavailable)
              s!"expected unavailable status, got {reprStr status.code}"
            ensure (isTransportCause cause)
              s!"expected transport cause, got {reprStr cause}"
            pure (some channel)

/-! ## Rows H12a, H12b — request scheme coherence on openStream -/

private def rowH12a : IO (Except String Unit) := do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0
      { authority := unusedLoopbackAuthority, security := .cleartext }
    let url ← parseUrl ("https://" ++ unusedLoopbackAuthority ++ "/")
    let result ← callRow e 0
      (GrpcLeanin.Channel.openStream channel (rawRequest url) .streaming rawStreamOptions)
    expectSchemeRefusal result "http" "https" "cleartext channel with https request"
    pure (some channel)

private def rowH12b : IO (Except String Unit) := do
  runWithExecutorN 1 fun e => do
    let channel ← newChannelWith e 0 { authority := unusedLoopbackAuthority }
    let url ← parseUrl ("http://" ++ unusedLoopbackAuthority ++ "/")
    let result ← callRow e 0
      (GrpcLeanin.Channel.openStream channel (rawRequest url) .streaming rawStreamOptions)
    expectSchemeRefusal result "https" "http" "default TLS channel with http request"
    pure (some channel)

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
  report "H1a" rowH1a
  report "H1b" rowH1b
  report "H2" rowH2
  report "H3" rowH3
  report "H4" rowH4
  report "H5" rowH5
  report "H6" rowH6
  report "H7" rowH7
  report "H8" rowH8
  report "H9" rowH9
  report "H10" rowH10
  report "H11a" rowH11a
  report "H11b" rowH11b
  report "H12a" rowH12a
  report "H12b" rowH12b
  let failures ← failureCount.get
  if failures == 0 then
    pure 0
  else
    pure 1

end H2CCheck

def main : IO UInt32 := H2CCheck.main
