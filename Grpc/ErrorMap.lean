import Grpc.Status

namespace Grpc

/-- Abstract transport-layer failures mapped onto gRPC status codes. -/
inductive TransportFailure where
  | connectionLost
  | goAway
  | deadlineExceeded
  | cancelled
  | bodyLimitExceeded
  | frameLimitExceeded
  | streamReset
  | protocolViolation
  | sendFailed
  | receiveFailed
  | other (detail : String)
  deriving DecidableEq, Repr, Inhabited

/--
Map a transport failure to the gRPC status code reported for it.

`streamReset` is the legacy coarse row for `receiveFailed` transport failures: every such
failure maps to `unavailable` and its detail prose is not parsed. Typed HTTP/2 protocol
refusals carry `Http.H2.ProtocolError` through `GrpcLeanin.Error` instead: stream resets map
by code (`0x8` cancelled, `0x7` unavailable, `0xb` resourceExhausted, `0xc` permissionDenied,
other codes internal), and GOAWAY maps to `unavailable`.
-/
def mapTransportFailure : TransportFailure → StatusCode
  | .connectionLost => .unavailable
  | .goAway => .unavailable
  | .deadlineExceeded => .deadlineExceeded
  | .cancelled => .cancelled
  | .bodyLimitExceeded => .resourceExhausted
  | .frameLimitExceeded => .resourceExhausted
  | .streamReset => .unavailable
  | .protocolViolation => .internal
  | .sendFailed => .unavailable
  | .receiveFailed => .unavailable
  | .other _ => .unknown

end Grpc
