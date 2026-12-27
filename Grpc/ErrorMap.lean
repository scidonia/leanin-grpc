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

`streamReset` is a deliberately coarse row: the pinned transport facade flattens
`RST_STREAM` error codes into prose and exposes no typed reset-cause value, so every
stream reset maps to `unavailable` and the prose is not parsed. This mapping should
revisit once a typed reset cause is available.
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
