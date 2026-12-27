import Grpc
import Http.H2.Exchange
import Http.Session.Transport
import TransportLeanin.Error
import TransportLeanin.Client.Error

namespace GrpcLeanin

/-- Why a call or channel operation was refused because the current owner lane did not match. -/
inductive OwnerLaneRefusal where
  | wrongWorker
  | unboundContext
  | wrongExecutor
deriving Repr, BEq, DecidableEq

/-- The typed cause carried by a gRPC status error. -/
inductive ErrorCause where
  | status
  | transport (failure : Grpc.TransportFailure) (detail : String)
  | ownerLane (refusal : OwnerLaneRefusal)
  | protocol (detail : String)
  | cancelled
  | deadline
  | bodyLimit (limit : Nat)
  | call (detail : String)
  | streamProtocol (error : Http.H2.ProtocolError)
deriving Repr

/-- A typed gRPC client failure: a response status with metadata, an owner-lane refusal, or a
protocol violation. -/
inductive Error where
  | status (status : Grpc.Status) (headers : List Grpc.MetaEntry := [])
      (trailers : List Grpc.MetaEntry := []) (trailersOnly : Bool := false)
      (cause : Option ErrorCause := none)
  | ownerLane (refusal : OwnerLaneRefusal)
  | protocol (detail : String)
deriving Repr

/-- The reported status code of an error. -/
def Error.code : Error → Grpc.StatusCode
  | .status st _ _ _ _ => st.code
  | .ownerLane _ => .failedPrecondition
  | .protocol _ => .internal

/-- A one-line description of an error. -/
def Error.message : Error → String
  | .status st _ _ _ _ => st.message
  | .ownerLane refusal =>
      match refusal with
      | .wrongWorker => "call is bound to another worker lane"
      | .unboundContext => "no owner-lane context is available"
      | .wrongExecutor => "the owner lane belongs to a different executor"
  | .protocol detail => detail

private def transportErrorDetail : TransportLeanin.Error → String
  | .unsupportedScheme scheme => s!"unsupported scheme: {scheme}"
  | .invalidUrl detail => detail
  | .resolveFailed detail => detail
  | .connectFailed detail => detail
  | .sendFailed detail => detail
  | .receiveFailed detail => detail
  | .tlsFailed error => s!"TLS failure: {reprStr error}"
  | .unsupportedAlpn protocol => s!"unsupported ALPN selection: {protocol}"
  | .invalidRecvChunkSize => "recvChunkSize must be greater than zero"
  | .protocolFailed failure => s!"protocol failure: {reprStr failure}"
  | .cleanupFailed detail => detail

/-- Map one typed HTTP/2 protocol refusal onto a gRPC status code and a constructed detail line.
The mapping matches constructors and numeric reset codes only; no prose is parsed. -/
def Error.mapProtocolError (error : Http.H2.ProtocolError) : Grpc.StatusCode × String :=
  match error with
  | .reset 0x8 => (.cancelled, "HTTP/2 stream reset: CANCEL (0x8)")
  | .reset 0x7 => (.unavailable, "HTTP/2 stream reset: REFUSED_STREAM (0x7)")
  | .reset 0xB => (.resourceExhausted, "HTTP/2 stream reset: ENHANCE_YOUR_CALM (0xB)")
  | .reset 0xC => (.permissionDenied, "HTTP/2 stream reset: INADEQUATE_SECURITY (0xC)")
  | .reset code => (.internal, s!"HTTP/2 stream reset: error code {code}")
  | .goAway code lastStreamId =>
      (.unavailable, s!"HTTP/2 GOAWAY: error code {code}, last stream {lastStreamId}")
  | error => (.internal, s!"HTTP/2 protocol refusal: {reprStr error}")

/-- Map a client error carrying a typed HTTP/2 protocol refusal onto a gRPC status error that
keeps the typed cause. -/
private def mapStreamProtocol (error : Http.H2.ProtocolError) : Error :=
  let (code, detail) := Error.mapProtocolError error
  .status (Grpc.Status.error code detail) [] [] false (some (.streamProtocol error))

/-- Map one adapter transport error onto the shared transport-failure table, preserving the
adapter's detail text. The mapping is by constructor only; no prose is parsed. -/
def Error.mapTransportError : TransportLeanin.Error → Grpc.TransportFailure × String
  | .connectFailed _ => (.connectionLost, "connection failed")
  | .resolveFailed _ => (.connectionLost, "name resolution failed")
  | .receiveFailed detail => (.streamReset, detail)
  | .sendFailed _ => (.sendFailed, "carrier write failed")
  | .protocolFailed .deadlineExpired => (.deadlineExceeded, "deadline expired")
  | .protocolFailed .cancelled => (.cancelled, "cancelled")
  | .protocolFailed (.wire (.bodyTooLarge _)) =>
      (.bodyLimitExceeded, "response body exceeded its limit")
  | .protocolFailed (.wire _) => (.protocolViolation, "wire protocol failure")
  | .protocolFailed (.invalidRequestBody detail) => (.sendFailed, detail)
  | .tlsFailed error => (.connectionLost, s!"TLS failure: {reprStr error}")
  | .unsupportedAlpn alpn => (.connectionLost, s!"unsupported ALPN selection: {alpn}")
  | .cleanupFailed detail => (.connectionLost, detail)
  | .invalidRecvChunkSize => (.protocolViolation, "recvChunkSize must be greater than zero")
  | .invalidUrl detail => (.protocolViolation, detail)
  | .unsupportedScheme scheme => (.protocolViolation, s!"unsupported scheme: {scheme}")

private def mapClientErrorPair :
    TransportLeanin.Client.Error → Grpc.TransportFailure × String
  | .goAwayUnprocessed lastStreamId =>
      (.goAway, s!"the peer reported GOAWAY leaving stream {lastStreamId} unprocessed")
  | .connectionLost detail => (.connectionLost, detail)
  | .h2ResponseFrameBudgetExceeded limit =>
      (.frameLimitExceeded, s!"HTTP/2 response frame budget exceeded: {limit} frames")
  | .transport error => Error.mapTransportError error
  | error => (.other (error.toString), error.toString)

/-- Map a client-facade failure onto the typed gRPC error, preserving transport causes. -/
def Error.mapClientError : TransportLeanin.Client.Error → Error
  | .unboundContext => .ownerLane .unboundContext
  | .wrongWorker _ _ => .ownerLane .wrongWorker
  | .wrongExecutor => .ownerLane .wrongExecutor
  | .streamProtocol error => mapStreamProtocol error
  | error =>
      let (failure, detail) := mapClientErrorPair error
      .status (Grpc.Status.error (Grpc.mapTransportFailure failure) detail)
        [] [] false (some (.transport failure detail))

/-- Map a stream-policy failure onto the typed gRPC error. -/
def Error.mapStreamPolicyFailure :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Error
  | .refusal .wrongWorker => .ownerLane .wrongWorker
  | .refusal .unboundContext => .ownerLane .unboundContext
  | .refusal (.bodyTooLarge limit) =>
      .status (Grpc.Status.error .resourceExhausted
          s!"response body exceeded the {limit}-octet limit")
        [] [] false (some (.bodyLimit limit))
  | .stream .cancelled =>
      .status (Grpc.Status.error .cancelled "call cancelled")
        [] [] false (some .cancelled)
  | .stream .deadline =>
      .status (Grpc.Status.error .deadlineExceeded "deadline exceeded")
        [] [] false (some .deadline)
  | .stream (.transport (.streamProtocol error)) => mapStreamProtocol error
  | .stream (.transport error) =>
      let (failure, detail) := mapClientErrorPair error
      .status (Grpc.Status.error (Grpc.mapTransportFailure failure) detail)
        [] [] false (some (.transport failure detail))
  | .stream .unsupported =>
      .status (Grpc.Status.error .internal "stream transport is unsupported")
        [] [] false (some (.protocol "stream transport is unsupported"))
  | .stream .invalidRetryBudget =>
      .status (Grpc.Status.error .internal "retry budget permits no first attempt")
        [] [] false (some (.protocol "retry budget permits no first attempt"))
  | .stream (.adapterFailure detail) =>
      .status (Grpc.Status.error .internal detail)
        [] [] false (some (.protocol detail))
  | .refusal (.unsupportedKind kind) =>
      let detail := s!"unsupported stream kind: {reprStr kind}"
      .status (Grpc.Status.error .internal detail) [] [] false (some (.protocol detail))
  | .refusal (.unsupportedLocation value) =>
      let detail := s!"unsupported redirect location: {value}"
      .status (Grpc.Status.error .internal detail) [] [] false (some (.protocol detail))
  | .deliveryFailed detail =>
      let detail' := s!"subscription delivery failed: {detail}"
      .status (Grpc.Status.error .internal detail') [] [] false (some (.protocol detail'))

/-- Whether a mapped error's typed HTTP/2 protocol cause proves the peer did not process
`streamId`: `REFUSED_STREAM` (0x7) or a GOAWAY above the reported last-stream identifier.
Every other cause is `false`. -/
def Error.unprocessedFor? (streamId : UInt32) : Error → Bool
  | .status _ _ _ _ (some (.streamProtocol error)) =>
      Http.Session.h2Unprocessed? streamId (.protocol error)
  | _ => false

/-- Whether a transport client error proves the peer left `streamId` unprocessed, delegating to
the adapter's replay-safe predicate. -/
def Error.clientUnprocessedFor? (streamId : UInt32)
    (error : TransportLeanin.Client.Error) : Bool :=
  TransportLeanin.Client.Error.unprocessedFor? streamId error

end GrpcLeanin
