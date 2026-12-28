import Grpc
import Http.Client
import Http.Client.Config
import Http.Session.Transport
import Http.Value
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex
import TransportLeanin.Client
import GrpcLeanin.Error
import GrpcLeanin.Body
import GrpcLeanin.Channel

namespace GrpcLeanin

/-- The four gRPC call shapes. All share the same call operations and transport mapping. -/
inductive CallShape where
  | unary | serverStreaming | clientStreaming | bidirectional
deriving Repr, BEq, DecidableEq

/-- Per-call options: metadata, deadline, message and body bounds, and the deadline clock. -/
structure CallOptions where
  metadata : List Grpc.MetaEntry := []
  timeout? : Option Grpc.GrpcTimeout := none
  maxSendMessageBytes : Nat := 4 * 1024 * 1024
  maxReceiveMessageBytes : Nat := 4 * 1024 * 1024
  maxResponseBodyBytes : Nat := 4 * 1024 * 1024
  time? : Option CallTime := none
deriving Repr

private structure CallState where
  decoder : Grpc.DecoderState
  pending : List ByteArray := []
  headStatus? : Option Nat := none
  responseHeaders : List Grpc.Header := []
  responseTrailers : List Grpc.Header := []
  discardBody : Bool := false
  terminal? : Option (Except Error Grpc.ResponseInfo) := none

private structure CallImpl where
  binding : ChannelInternal.ChannelBinding
  shape : CallShape
  handle : TransportLeanin.Client.StreamHandle
  queue : BodyQueue
  maxSendMessageBytes : Nat
  state : Std.Mutex CallState

private structure CallSpec where
  ty : Type
  ofImpl : CallImpl → ty
  toImpl : ty → CallImpl

private def callSpecImpl : CallSpec where
  ty := CallImpl
  ofImpl := id
  toImpl := id

private opaque callSpec : CallSpec := callSpecImpl

/-- An opaque bidirectional-ready gRPC call. -/
def Call : Type := callSpec.ty

private def mkCall (impl : CallImpl) : Call := callSpec.ofImpl impl

private def callImpl (call : Call) : CallImpl := callSpec.toImpl call

private def getState (impl : CallImpl) : IO CallState :=
  impl.state.atomically do pure (← get)

private def mapFrameError : Grpc.FrameError → Error
  | .messageTooLarge length limit =>
      .status (Grpc.Status.error .resourceExhausted
          s!"received message of {length} bytes exceeds the {limit}-byte limit")
        [] [] false (some (.bodyLimit limit))
  | .compressedUnsupported =>
      .protocol "compressed gRPC message is not supported"
  | .reservedCompressedFlag flag =>
      .protocol s!"reserved gRPC compressed flag: {flag}"
  | .truncatedFrame => .protocol "truncated gRPC message frame"

private def mapResponseError : Grpc.ResponseError → Error
  | .httpStatus _ st =>
      .status st [] [] false (some .status)
  | .invalidContentType none => .protocol "response is missing content-type"
  | .invalidContentType (some value) => .protocol s!"unexpected content-type: {value}"
  | .missingGrpcStatus => .protocol "response is missing grpc-status"
  | .invalidGrpcStatus value => .protocol s!"invalid grpc-status: {value}"
  | .invalidGrpcMessage value => .protocol s!"invalid grpc-message: {value}"
  | .invalidMetadata name => .protocol s!"invalid response metadata: {name}"

private def recordTerminal (impl : CallImpl) (result : Except Error Grpc.ResponseInfo) :
    LeanIn.Task.Async Bool := do
  LeanIn.Task.Async.ofIO (impl.state.atomically do
    let state ← get
    if state.terminal?.isSome then pure false
    else
      set { state with terminal? := some result }
      pure true)

private def finishAtEnd (impl : CallImpl) : LeanIn.Task.Async Unit := do
  let state ← LeanIn.Task.Async.ofIO (getState impl)
  match state.terminal? with
  | some _ => pure ()
  | none =>
      match Grpc.finish state.decoder with
      | .error frameError => do
          let error := mapFrameError frameError
          let _ ← recordTerminal impl (.error error)
          let _ ← LeanIn.Task.Async.ofIO (BodyQueue.stop impl.queue .close)
          pure ()
      | .ok () =>
          let result : Except Error Grpc.ResponseInfo :=
            match state.headStatus? with
            | none => .error (.protocol "response ended without a head")
            | some httpStatus =>
                match Grpc.classifyResponse httpStatus state.responseHeaders
                    state.responseTrailers with
                | .ok info => .ok info
                | .error responseError => .error (mapResponseError responseError)
          let _ ← recordTerminal impl result
          let _ ← LeanIn.Task.Async.ofIO (BodyQueue.stop impl.queue .close)
          pure ()

private def feedData (impl : CallImpl) (bytes : ByteArray) (keepMessages : Bool) :
    LeanIn.Task.Async (Except Error Unit) := do
  let state ← LeanIn.Task.Async.ofIO (getState impl)
  match Grpc.feedChunk state.decoder bytes with
  | .error frameError => do
      let error := mapFrameError frameError
      let _ ← LeanIn.Task.Async.ofIO
        (BodyQueue.stop impl.queue (.error (Error.message error)))
      let _ ← recordTerminal impl (.error error)
      pure (.error error)
  | .ok (messages, decoder') => do
      let _ ← LeanIn.Task.Async.ofIO (impl.state.atomically do
        let current ← get
        set { current with
          decoder := decoder'
          pending := if keepMessages then current.pending ++ messages else current.pending })
      pure (.ok ())

private def handleEvent (impl : CallImpl) (event : Http.Session.StreamEvent)
    (keepMessages : Bool) : LeanIn.Task.Async (Except Error Unit) := do
  match event with
  | .head response =>
      let headers := response.headers.toList.map fun header =>
        ({ name := header.name, value := header.value } : Grpc.Header)
      let discardBody :=
        match Grpc.classifyResponse response.status.code headers [] with
        | .error (.httpStatus _ _) => true
        | .error (.invalidContentType _) => true
        | _ => false
      let _ ← LeanIn.Task.Async.ofIO (impl.state.atomically do
        let current ← get
        set { current with
          headStatus? := some response.status.code
          responseHeaders := headers
          discardBody := discardBody })
      pure (.ok ())
  | .data bytes =>
      let state ← LeanIn.Task.Async.ofIO (getState impl)
      match state.headStatus? with
      | none => do
          let error := Error.protocol "response data arrived before the response head"
          let _ ← LeanIn.Task.Async.ofIO
            (BodyQueue.stop impl.queue (.error (Error.message error)))
          let _ ← recordTerminal impl (.error error)
          pure (.error error)
      | some _ =>
          if state.discardBody then
            pure (.ok ())
          else
            feedData impl bytes keepMessages
  | .trailers fields =>
      let trailing := fields.toList.map fun header =>
        ({ name := header.name, value := header.value } : Grpc.Header)
      let _ ← LeanIn.Task.Async.ofIO (impl.state.atomically do
        let current ← get
        set { current with responseTrailers := current.responseTrailers ++ trailing })
      pure (.ok ())
  | .end => do
      finishAtEnd impl
      pure (.ok ())
  | .message _ => do
      let error := Error.protocol "unexpected subscription message on a gRPC stream"
      let _ ← LeanIn.Task.Async.ofIO
        (BodyQueue.stop impl.queue (.error (Error.message error)))
      let _ ← recordTerminal impl (.error error)
      pure (.error error)
  | .piece _ => do
      let error := Error.protocol "unexpected legacy stream piece on a gRPC stream"
      let _ ← LeanIn.Task.Async.ofIO
        (BodyQueue.stop impl.queue (.error (Error.message error)))
      let _ ← recordTerminal impl (.error error)
      pure (.error error)

private def recordStreamFailure (impl : CallImpl)
    (failure : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) :
    LeanIn.Task.Async Error := do
  let error := Error.mapStreamPolicyFailure failure
  let _ ← LeanIn.Task.Async.ofIO
    (BodyQueue.stop impl.queue (.error (Error.message error)))
  let _ ← recordTerminal impl (.error error)
  let state ← LeanIn.Task.Async.ofIO (getState impl)
  match state.terminal? with
  | some (.error existing) => pure existing
  | _ => pure error

private def receiveOutcomeFromTerminal :
    Except Error Grpc.ResponseInfo → Except Error (Option ByteArray)
  | .ok info =>
      if info.status.code == .ok then
        .ok none
      else
        .error (.status info.status info.headers info.trailers info.trailersOnly
          (some .status))
  | .error error => .error error

private partial def receiveNextLoop (impl : CallImpl) :
    LeanIn.Task.Async (Except Error (Option ByteArray)) := do
  let state ← LeanIn.Task.Async.ofIO (getState impl)
  match state.pending with
  | message :: _ =>
      let _ ← LeanIn.Task.Async.ofIO (impl.state.atomically do
        let current ← get
        match current.pending with
        | _ :: tail => set { current with pending := tail }
        | [] => pure ())
      pure (.ok (some message))
  | [] =>
      match state.terminal? with
      | some result => pure (receiveOutcomeFromTerminal result)
      | none =>
          match ← TransportLeanin.Client.StreamHandle.next? impl.handle with
          | .error failure => do
              let error ← recordStreamFailure impl failure
              pure (.error error)
          | .ok none => do
              finishAtEnd impl
              receiveNextLoop impl
          | .ok (some event) => do
              let after ← LeanIn.Task.Async.ofIO (getState impl)
              match after.terminal? with
              | some result => pure (receiveOutcomeFromTerminal result)
              | none =>
                  match ← handleEvent impl event true with
                  | .ok () => receiveNextLoop impl
                  | .error error => pure (.error error)

private partial def terminalLoop (impl : CallImpl) :
    LeanIn.Task.Async (Except Error Grpc.ResponseInfo) := do
  let state ← LeanIn.Task.Async.ofIO (getState impl)
  match state.terminal? with
  | some result => pure result
  | none => do
      if !state.pending.isEmpty then
        let _ ← LeanIn.Task.Async.ofIO (impl.state.atomically do
          let current ← get
          set { current with pending := [] })
      match ← TransportLeanin.Client.StreamHandle.next? impl.handle with
      | .error failure => do
          let error ← recordStreamFailure impl failure
          pure (.error error)
      | .ok none => do
          finishAtEnd impl
          terminalLoop impl
      | .ok (some event) => do
          let after ← LeanIn.Task.Async.ofIO (getState impl)
          match after.terminal? with
          | some result => pure result
          | none =>
              match ← handleEvent impl event false with
              | .ok () => terminalLoop impl
              | .error error => pure (.error error)

private def checkCallOwner (impl : CallImpl) :
    LeanIn.Task.Async (Except Error Unit) :=
  ChannelInternal.checkBinding impl.binding

private def deliverCancel (impl : CallImpl) : LeanIn.Task.Async (Except Error Unit) := do
  let error : Error :=
    .status (Grpc.Status.error .cancelled "call cancelled") [] [] false (some .cancelled)
  let first ← LeanIn.Task.Async.ofIO (impl.state.atomically do
    let state ← get
    if state.terminal?.isSome then pure false
    else
      set { state with terminal? := some (.error error) }
      pure true)
  if !first then
    pure (.ok ())
  else do
    let _ ← LeanIn.Task.Async.ofIO (BodyQueue.stop impl.queue (.error "cancelled"))
    match ← TransportLeanin.Client.StreamHandle.cancel impl.handle with
    | .ok () => pure (.ok ())
    | .error failure => pure (.error (Error.mapStreamPolicyFailure failure))

private def deliverDeadline (impl : CallImpl) : LeanIn.Task.Async (Except Error Unit) := do
  let error : Error :=
    .status (Grpc.Status.error .deadlineExceeded "deadline exceeded")
      [] [] false (some .deadline)
  let first ← LeanIn.Task.Async.ofIO (impl.state.atomically do
    let state ← get
    if state.terminal?.isSome then pure false
    else
      set { state with terminal? := some (.error error) }
      pure true)
  if !first then
    pure (.ok ())
  else do
    let _ ← LeanIn.Task.Async.ofIO (BodyQueue.stop impl.queue (.error "deadline exceeded"))
    match ← TransportLeanin.Client.StreamHandle.deadline impl.handle with
    | .ok () => pure (.ok ())
    | .error failure => pure (.error (Error.mapStreamPolicyFailure failure))

private def requestHeaders (headers : List Grpc.Header) : Except Error (Array Http.Header) :=
  let rec go : List Grpc.Header → Array Http.Header → Except Error (Array Http.Header)
    | [], acc => .ok acc
    | header :: rest, acc =>
        match header.name.toList with
        | ':' :: _ => go rest acc
        | _ =>
            match Http.Header.ofText? header.name header.value with
            | .ok httpHeader => go rest (acc.push httpHeader)
            | .error headerError =>
                .error (.protocol s!"invalid request header {header.name}: {reprStr headerError}")
  go headers #[]

private def mapSendError : BodySendError → Error
  | .full capacity =>
      .status (Grpc.Status.error .resourceExhausted
          s!"body queue is full (capacity {capacity})")
        [] [] false (some (.bodyLimit capacity))
  | .closed =>
      .status (Grpc.Status.error .failedPrecondition "send side is closed")
        [] [] false (some (.call "send after closeSend"))
  | .stopped detail =>
      .status (Grpc.Status.error .cancelled s!"send side stopped: {detail}")
        [] [] false (some (.call detail))

namespace Call

/-- Open one call on the channel's owner executor, binding it to the current worker lane. -/
def «open» (channel : Channel) (path : String) (shape : CallShape := .bidirectional)
    (options : CallOptions := {}) : LeanIn.Task.Async (Except Error Call) := do
  match ← ChannelInternal.bindCurrent channel with
  | .error error => pure (.error error)
  | .ok binding => do
        let config := ChannelInternal.config channel
        let channelScheme := ChannelInternal.scheme channel
        let time := options.time?.getD (CallTime.live (ChannelInternal.clock channel))
        let now ← LeanIn.Task.Async.ofIO time.nowNanos
        let deadline? := options.timeout?.map fun timeout =>
          Grpc.Deadline.fromTimeout { nowNanos := now } timeout
        let spec : Grpc.RequestSpec := {
          authority := config.authority
          path := path
          scheme := channelScheme
          userAgent := config.userAgent
          metadata := config.defaultMetadata ++ options.metadata
          deadline := deadline?
          clock := { nowNanos := now } }
        match Grpc.buildRequestHead spec with
        | .error detail => pure (.error (.protocol detail))
        | .ok head =>
            match requestHeaders head.headers with
            | .error error => pure (.error error)
            | .ok headers => do
                let queue ← LeanIn.Task.Async.ofIO (BodyQueue.new 16)
                let url : Http.Url := {
                  scheme := channelScheme.toWire
                  host := ChannelInternal.host channel
                  port := ChannelInternal.port channel
                  path := path }
                let request : Http.Request := {
                  method := .post
                  url := url
                  headers := headers
                  body := ByteArray.empty
                  bodySource := some (BodyQueue.toHttpSource queue) }
                let streamOptions : Http.Session.StreamOptions := {
                  retainBody := false
                  followRedirects := false
                  maxBodyBytes := some options.maxResponseBodyBytes }
                match ← Channel.openStream channel request .streaming streamOptions with
                | .error error => do
                    let _ ← LeanIn.Task.Async.ofIO
                      (BodyQueue.stop queue (.error (Error.message error)))
                    pure (.error error)
                | .ok handle => do
                    let state ← LeanIn.Task.Async.ofIO (Std.Mutex.new ({
                      decoder := Grpc.DecoderState.empty options.maxReceiveMessageBytes
                    } : CallState))
                    let impl : CallImpl := {
                      binding := binding
                      shape := shape
                      handle := handle
                      queue := queue
                      maxSendMessageBytes := options.maxSendMessageBytes
                      state := state }
                    let call := mkCall impl
                    match options.timeout? with
                    | none => pure (.ok call)
                    | some timeout => do
                        let _timer ← LeanIn.Task.Async.spawn (do
                          let _ ← time.sleepNanos timeout.nanoseconds
                          let _ ← deliverDeadline impl
                          pure ())
                        pure (.ok call)

/-- The call's declared shape marker. -/
def shape (call : Call) : CallShape :=
  (callImpl call).shape

/-- Frame and enqueue one request message. Queue-only; callable from any lane or thread. -/
def send (call : Call) (payload : ByteArray) : LeanIn.Task.Async (Except Error Unit) := do
  let impl := callImpl call
  if payload.size > impl.maxSendMessageBytes then
    pure (.error (.status (Grpc.Status.error .resourceExhausted
        s!"message of {payload.size} bytes exceeds the {impl.maxSendMessageBytes}-byte send limit")
      [] [] false (some (.bodyLimit impl.maxSendMessageBytes))))
  else do
    let framed := Grpc.encodeMessage payload
    match ← LeanIn.Task.Async.ofIO (BodyQueue.send impl.queue framed) with
    | .ok () => pure (.ok ())
    | .error error => pure (.error (mapSendError error))

/-- Close the request send side. Queue-only; no owner-lane check. -/
def closeSend (call : Call) : LeanIn.Task.Async (Except Error Unit) := do
  let impl := callImpl call
  let _ ← LeanIn.Task.Async.ofIO (BodyQueue.closeSend impl.queue)
  pure (.ok ())

/-- Read the next response message, or `none` at a clean OK end of stream. -/
def receiveNext (call : Call) : LeanIn.Task.Async (Except Error (Option ByteArray)) := do
  let impl := callImpl call
  match ← checkCallOwner impl with
  | .error error => pure (.error error)
  | .ok () => receiveNextLoop impl

/-- Read the call's terminal response status and metadata. -/
def terminal (call : Call) : LeanIn.Task.Async (Except Error Grpc.ResponseInfo) := do
  let impl := callImpl call
  match ← checkCallOwner impl with
  | .error error => pure (.error error)
  | .ok () => terminalLoop impl

/-- Cancel the call: stop the body queue, reset the stream, and record `cancelled`. -/
def cancel (call : Call) : LeanIn.Task.Async (Except Error Unit) := do
  let impl := callImpl call
  match ← checkCallOwner impl with
  | .error error => pure (.error error)
  | .ok () => deliverCancel impl

/-- Deliver the call's deadline: stop the body queue, close the stream, and record
`deadlineExceeded`. -/
def deadline (call : Call) : LeanIn.Task.Async (Except Error Unit) := do
  let impl := callImpl call
  match ← checkCallOwner impl with
  | .error error => pure (.error error)
  | .ok () => deliverDeadline impl

end Call

end GrpcLeanin
