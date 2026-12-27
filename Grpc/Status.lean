namespace Grpc

private instance : Repr ByteArray where
  reprPrec b _ := repr b.toList

/-- gRPC status codes: the seventeen standard codes plus unrecognized numeric values. -/
inductive StatusCode where
  | ok | cancelled | unknown | invalidArgument | deadlineExceeded | notFound
  | alreadyExists | permissionDenied | resourceExhausted | failedPrecondition
  | aborted | outOfRange | unimplemented | internal | unavailable | dataLoss
  | unauthenticated | unrecognized (code : UInt32)
  deriving DecidableEq, Repr, Inhabited

/-- The numeric gRPC status code, preserving unrecognized values unchanged. -/
def StatusCode.number : StatusCode → UInt32
  | .ok => 0
  | .cancelled => 1
  | .unknown => 2
  | .invalidArgument => 3
  | .deadlineExceeded => 4
  | .notFound => 5
  | .alreadyExists => 6
  | .permissionDenied => 7
  | .resourceExhausted => 8
  | .failedPrecondition => 9
  | .aborted => 10
  | .outOfRange => 11
  | .unimplemented => 12
  | .internal => 13
  | .unavailable => 14
  | .dataLoss => 15
  | .unauthenticated => 16
  | .unrecognized code => code

/-- Map a numeric status code to its constructor, preserving unknown numbers. -/
def StatusCode.ofNumber (n : UInt32) : StatusCode :=
  match n.toNat with
  | 0 => .ok
  | 1 => .cancelled
  | 2 => .unknown
  | 3 => .invalidArgument
  | 4 => .deadlineExceeded
  | 5 => .notFound
  | 6 => .alreadyExists
  | 7 => .permissionDenied
  | 8 => .resourceExhausted
  | 9 => .failedPrecondition
  | 10 => .aborted
  | 11 => .outOfRange
  | 12 => .unimplemented
  | 13 => .internal
  | 14 => .unavailable
  | 15 => .dataLoss
  | 16 => .unauthenticated
  | _ => .unrecognized n

/-- A gRPC status with an optional raw `grpc-status-details-bin` payload. -/
structure Status where
  code : StatusCode
  message : String := ""
  detailsBin : Option ByteArray := none
  deriving Repr

def Status.ok : Status :=
  { code := .ok }

def Status.error (code : StatusCode) (message : String := "")
    (detailsBin : Option ByteArray := none) : Status :=
  { code := code, message := message, detailsBin := detailsBin }

end Grpc
