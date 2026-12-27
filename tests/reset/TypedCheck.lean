import Grpc
import GrpcLeanin.Error
import TransportLeanin.Error
import Http.H2.Exchange
import Http.Session.Transport

/-!
Pure behavior check for the typed HTTP/2 protocol cause, reset-code mapping, and replay-safe
unprocessed predicates.

The file runs without sockets or a peer. It prints one `PASS <id>` or `FAIL <id>: detail` line
per row and exits nonzero when any row fails.

Run from the repository root:

```bash
nix develop "path:$PWD" -c lake env lean --run tests/reset/TypedCheck.lean
```
-/

namespace ResetTypedCheck

open GrpcLeanin

private abbrev PolicyFailure := Http.Session.StreamPolicyFailure TransportLeanin.Client.Error

private def expectEq {α : Type} [BEq α] [Repr α] (label : String)
    (expected actual : α) (failures : List String) : List String :=
  if expected == actual then failures
  else failures ++ [s!"{label}: expected {repr expected}, got {repr actual}"]

private def expectTrue (label : String) (condition : Bool) (failures : List String) :
    List String :=
  if condition then failures else failures ++ [label]

private def statusCode? (error : GrpcLeanin.Error) : Option Grpc.StatusCode :=
  match error with
  | .status status _ _ _ _ => some status.code
  | _ => none

private def messageOf (error : GrpcLeanin.Error) : Option String :=
  match error with
  | .status status _ _ _ _ => some status.message
  | _ => none

private def causeText (error : GrpcLeanin.Error) : String :=
  match error with
  | .status _ _ _ _ cause => reprStr cause
  | _ => "<non-status>"

private def expectMappedStatus (label : String) (error : GrpcLeanin.Error)
    (expectedCode : Grpc.StatusCode) (expectedMessage : String)
    (expectedCause : GrpcLeanin.ErrorCause) (failures : List String) : List String :=
  let failures := expectEq s!"{label} code" (some expectedCode) (statusCode? error) failures
  let failures := expectEq s!"{label} message" (some expectedMessage) (messageOf error) failures
  expectEq s!"{label} cause" (reprStr (some expectedCause)) (causeText error) failures

private def resetCase (label : String) (code : UInt32) (expectedCode : Grpc.StatusCode)
    (expectedDetail : String) (failures : List String) : List String :=
  let protocolError : Http.H2.ProtocolError := .reset code
  let expectedCause : GrpcLeanin.ErrorCause := .streamProtocol protocolError
  let viaClient := GrpcLeanin.Error.mapClientError (.streamProtocol protocolError)
  let failures := expectMappedStatus s!"{label} mapClientError" viaClient expectedCode
    expectedDetail expectedCause failures
  let viaPolicy := GrpcLeanin.Error.mapStreamPolicyFailure
    (.stream (.transport (.streamProtocol protocolError)))
  let failures := expectMappedStatus s!"{label} mapStreamPolicyFailure" viaPolicy
    expectedCode expectedDetail expectedCause failures
  expectEq s!"{label} mapProtocolError" (expectedCode, expectedDetail)
    (GrpcLeanin.Error.mapProtocolError protocolError) failures

/-! ## Row T1: typed reset-code table -/

private def rowT1 : List String :=
  let failures := resetCase "reset 0x8 CANCEL" 0x8 .cancelled
    "HTTP/2 stream reset: CANCEL (0x8)" []
  let failures := resetCase "reset 0x7 REFUSED_STREAM" 0x7 .unavailable
    "HTTP/2 stream reset: REFUSED_STREAM (0x7)" failures
  let failures := resetCase "reset 0xb ENHANCE_YOUR_CALM" 0xB .resourceExhausted
    "HTTP/2 stream reset: ENHANCE_YOUR_CALM (0xB)" failures
  let failures := resetCase "reset 0xc INADEQUATE_SECURITY" 0xC .permissionDenied
    "HTTP/2 stream reset: INADEQUATE_SECURITY (0xC)" failures
  let failures := resetCase "reset 0x2 INTERNAL_ERROR" 0x2 .internal
    "HTTP/2 stream reset: error code 2" failures
  resetCase "reset 0x99 unknown" 0x99 .internal
    "HTTP/2 stream reset: error code 153" failures

/-! ## Row T2: ordinary protocol errors are not prose-parsed -/

private def ordinaryProtocolCase (label : String) (error : Http.H2.ProtocolError)
    (failures : List String) : List String :=
  let expectedDetail := s!"HTTP/2 protocol refusal: {reprStr error}"
  let expectedCause : GrpcLeanin.ErrorCause := .streamProtocol error
  let viaClient := GrpcLeanin.Error.mapClientError (.streamProtocol error)
  let failures := expectMappedStatus s!"{label} mapClientError" viaClient .internal
    expectedDetail expectedCause failures
  let viaPolicy := GrpcLeanin.Error.mapStreamPolicyFailure
    (.stream (.transport (.streamProtocol error)))
  expectMappedStatus s!"{label} mapStreamPolicyFailure" viaPolicy .internal
    expectedDetail expectedCause failures

private def rowT2 : List String :=
  let flowError : Http.H2.ProtocolError := .flowControl "reset 0x8 CANCEL"
  let failures := ordinaryProtocolCase "flowControl prose" flowError []
  let failures := ordinaryProtocolCase "invalidStatus" (.invalidStatus "8") failures
  let failures := ordinaryProtocolCase "missingStatus" .missingStatus failures
  -- Even prose naming a reset code stays internal and carries the typed cause unchanged.
  let mapped := GrpcLeanin.Error.mapClientError (.streamProtocol flowError)
  expectTrue "flowControl prose did not map to internal" (statusCode? mapped == some .internal)
    failures

/-! ## Row T3: GOAWAY and unprocessed truth tables -/

private def rowT3 : List String :=
  let goAwayError : Http.H2.ProtocolError := .goAway 11 5
  let goAwayDetail := "HTTP/2 GOAWAY: error code 11, last stream 5"
  let goAwayCause : GrpcLeanin.ErrorCause := .streamProtocol goAwayError
  let mappedGoAway := GrpcLeanin.Error.mapClientError (.streamProtocol goAwayError)
  let failures := expectMappedStatus "typed GOAWAY mapClientError" mappedGoAway
    .unavailable goAwayDetail goAwayCause []
  let failures := expectEq "typed GOAWAY mapProtocolError"
    ((.unavailable : Grpc.StatusCode), goAwayDetail)
    (GrpcLeanin.Error.mapProtocolError goAwayError) failures
  -- Existing mapping: goAwayUnprocessed maps to unavailable with transport goAway cause.
  let mappedGoAwayUnprocessed := GrpcLeanin.Error.mapClientError (.goAwayUnprocessed 5)
  let failures := expectEq "goAwayUnprocessed code" (some (.unavailable : Grpc.StatusCode))
    (statusCode? mappedGoAwayUnprocessed) failures
  let failures := expectEq "goAwayUnprocessed message"
    (some "the peer reported GOAWAY leaving stream 5 unprocessed")
    (messageOf mappedGoAwayUnprocessed) failures
  let failures := expectTrue "goAwayUnprocessed lost transport goAway cause"
    (match mappedGoAwayUnprocessed with
     | .status _ _ _ _ (some (.transport .goAway got)) =>
         got == "the peer reported GOAWAY leaving stream 5 unprocessed"
     | _ => false) failures
  -- clientUnprocessedFor? delegates to the upstream predicate.
  let failures := expectEq "clientUnprocessedFor? goAwayUnprocessed above"
    true (GrpcLeanin.Error.clientUnprocessedFor? 6 (.goAwayUnprocessed 5)) failures
  let failures := expectEq "clientUnprocessedFor? goAwayUnprocessed at"
    false (GrpcLeanin.Error.clientUnprocessedFor? 5 (.goAwayUnprocessed 5)) failures
  let failures := expectEq "clientUnprocessedFor? goAwayUnprocessed below"
    false (GrpcLeanin.Error.clientUnprocessedFor? 4 (.goAwayUnprocessed 5)) failures
  let failures := expectEq "clientUnprocessedFor? reset 7"
    true (GrpcLeanin.Error.clientUnprocessedFor? 1 (.streamProtocol (.reset 0x7))) failures
  let failures := expectEq "clientUnprocessedFor? reset 8"
    false (GrpcLeanin.Error.clientUnprocessedFor? 1 (.streamProtocol (.reset 0x8))) failures
  let failures := expectEq "clientUnprocessedFor? goAway above"
    true (GrpcLeanin.Error.clientUnprocessedFor? 6 (.streamProtocol (.goAway 11 5))) failures
  let failures := expectEq "clientUnprocessedFor? goAway at"
    false (GrpcLeanin.Error.clientUnprocessedFor? 5 (.streamProtocol (.goAway 11 5))) failures
  let failures := expectEq "clientUnprocessedFor? goAway below"
    false (GrpcLeanin.Error.clientUnprocessedFor? 4 (.streamProtocol (.goAway 11 5))) failures
  let failures := expectEq "clientUnprocessedFor? transport"
    false (GrpcLeanin.Error.clientUnprocessedFor? 1
      (.transport (TransportLeanin.Error.receiveFailed "reset 7"))) failures
  let failures := expectEq "clientUnprocessedFor? closed"
    false (GrpcLeanin.Error.clientUnprocessedFor? 1 .closed) failures
  -- Mapped Error.unprocessedFor? classifies only typed streamProtocol causes.
  let reset7 := GrpcLeanin.Error.mapClientError (.streamProtocol (.reset 0x7))
  let reset8 := GrpcLeanin.Error.mapClientError (.streamProtocol (.reset 0x8))
  let typedGoAway := GrpcLeanin.Error.mapClientError (.streamProtocol (.goAway 11 5))
  let failures := expectEq "unprocessedFor? mapped reset 7"
    true (GrpcLeanin.Error.unprocessedFor? 1 reset7) failures
  let failures := expectEq "unprocessedFor? mapped reset 8"
    false (GrpcLeanin.Error.unprocessedFor? 1 reset8) failures
  let failures := expectEq "unprocessedFor? mapped goAway above"
    true (GrpcLeanin.Error.unprocessedFor? 6 typedGoAway) failures
  let failures := expectEq "unprocessedFor? mapped goAway at"
    false (GrpcLeanin.Error.unprocessedFor? 5 typedGoAway) failures
  let failures := expectEq "unprocessedFor? mapped goAway below"
    false (GrpcLeanin.Error.unprocessedFor? 4 typedGoAway) failures
  let failures := expectEq "unprocessedFor? mapped goAwayUnprocessed is not streamProtocol"
    false (GrpcLeanin.Error.unprocessedFor? 6 mappedGoAwayUnprocessed) failures
  let failures := expectEq "unprocessedFor? non-status error"
    false (GrpcLeanin.Error.unprocessedFor? 1 (.protocol "reset 7")) failures
  expectEq "unprocessedFor? status without cause"
    false (GrpcLeanin.Error.unprocessedFor? 1
      (.status (Grpc.Status.error .unavailable "no"))) failures

/-! ## Row T4: loopback-observed R6 GOAWAY and R2 refused shapes -/

/-- R6 drives one unary request as the first stream on a fresh channel (stream 1); the peer's
GOAWAY reports last-stream 0 and no reset or response. -/
private def r6StreamId : UInt32 := 1
private def r6LastStreamId : UInt32 := 0

private def rowT4 : List String :=
  let observedGoAway : TransportLeanin.Client.Error := .goAwayUnprocessed r6LastStreamId
  let failures := expectTrue "R6 observed goAwayUnprocessed is unprocessed for stream 1"
    (GrpcLeanin.Error.clientUnprocessedFor? r6StreamId observedGoAway) []
  let failures := expectEq "R6 observed goAwayUnprocessed at stream 0"
    false (GrpcLeanin.Error.clientUnprocessedFor? r6LastStreamId observedGoAway) failures
  let mappedObserved := GrpcLeanin.Error.mapClientError observedGoAway
  let failures := expectTrue "R6 mapped code unavailable"
    (statusCode? mappedObserved == some .unavailable) failures
  let failures := expectTrue "R6 mapped cause transport goAway"
    (match mappedObserved with
     | .status _ _ _ _ (some (.transport .goAway _)) => true
     | _ => false) failures
  -- The typed protocol GOAWAY shape with the same ids also classifies unprocessed.
  let typedObserved := GrpcLeanin.Error.mapClientError
    (.streamProtocol (.goAway 0 r6LastStreamId))
  let failures := expectEq "R6 typed goAway unprocessedFor? above"
    true (GrpcLeanin.Error.unprocessedFor? r6StreamId typedObserved) failures
  let failures := expectEq "R6 typed goAway unprocessedFor? at"
    false (GrpcLeanin.Error.unprocessedFor? r6LastStreamId typedObserved) failures
  let failures := expectEq "R6 typed goAway clientUnprocessedFor? above"
    true (GrpcLeanin.Error.clientUnprocessedFor? r6StreamId
      (.streamProtocol (.goAway 0 r6LastStreamId))) failures
  -- R2 refused-stream shape: reset 0x7 on stream 1 is replay-safe, other resets are not.
  let refused := GrpcLeanin.Error.mapClientError (.streamProtocol (.reset 0x7))
  let failures := expectEq "R2 refused stream is unprocessed"
    true (GrpcLeanin.Error.unprocessedFor? r6StreamId refused) failures
  let cancelled := GrpcLeanin.Error.mapClientError (.streamProtocol (.reset 0x8))
  let failures := expectEq "R1 cancel is not unprocessed"
    false (GrpcLeanin.Error.unprocessedFor? r6StreamId cancelled) failures
  expectEq "R2 refused stream clientUnprocessedFor? is unprocessed"
    true (GrpcLeanin.Error.clientUnprocessedFor? r6StreamId
      (.streamProtocol (.reset 0x7))) failures

/-! ## Reporting and entry point -/

private def reportRow (id : String) (failures : List String) : IO Bool := do
  match failures with
  | [] =>
      IO.println s!"PASS {id}"
      pure true
  | _ =>
      IO.println s!"FAIL {id}: {String.intercalate "; " failures}"
      pure false

def main : IO UInt32 := do
  let mut failed := 0
  if !(← reportRow "T1" rowT1) then failed := failed + 1
  if !(← reportRow "T2" rowT2) then failed := failed + 1
  if !(← reportRow "T3" rowT3) then failed := failed + 1
  if !(← reportRow "T4" rowT4) then failed := failed + 1
  if failed == 0 then
    pure 0
  else
    IO.Process.exit 1

end ResetTypedCheck

def main : IO UInt32 := ResetTypedCheck.main
