import Grpc.Status
import Grpc.Metadata

namespace Grpc

/-- Decoded response status, metadata, and whether it arrived trailers-only. -/
structure ResponseInfo where
  status : Status
  headers : List MetaEntry
  trailers : List MetaEntry
  trailersOnly : Bool
  deriving Repr

/-- Reasons a response cannot be classified into a gRPC outcome. -/
inductive ResponseError where
  | httpStatus (http : Nat) (status : Status)
  | invalidContentType (value : Option String)
  | missingGrpcStatus
  | invalidGrpcStatus (value : String)
  | invalidGrpcMessage (value : String)
  | invalidMetadata (name : String)
  deriving Repr

/-- Map a non-200 HTTP status to the gRPC status code used for that failure. -/
def httpStatusToCode (http : Nat) : StatusCode :=
  match http with
  | 400 => .internal
  | 401 => .unauthenticated
  | 403 => .permissionDenied
  | 404 => .unimplemented
  | 429 | 502 | 503 | 504 => .unavailable
  | _ => .unknown

private def strStartsWith (s pre : String) : Bool :=
  let sl := s.toList
  let pl := pre.toList
  pl.length ≤ sl.length &&
    (pl.zip (sl.take pl.length)).all (fun p => p.1 == p.2)

private def strEndsWith (s suffix : String) : Bool :=
  let sl := s.toList
  let sf := suffix.toList
  sf.length ≤ sl.length &&
    (sf.zip (sl.drop (sl.length - sf.length))).all (fun p => p.1 == p.2)

private def isPrintableAsciiString (s : String) : Bool :=
  s.toUTF8.toList.all (fun b =>
    let v := b.toNat
    decide (32 ≤ v ∧ v ≤ 126))

private def isTrimChar (c : Char) : Bool :=
  let v := c.toNat
  decide (v == 32 ∨ v == 9 ∨ v == 10 ∨ v == 13)

private def dropTrimLeading : List Char → List Char
  | [] => []
  | c :: rest => if isTrimChar c then dropTrimLeading rest else c :: rest

private def trimAscii (s : String) : String :=
  let cs := s.toList
  String.ofList ((dropTrimLeading cs.reverse).reverse |> dropTrimLeading)

private def contentTypeAccepted (v : String) : Bool :=
  let t := trimAscii v
  t == "application/grpc" || strStartsWith t "application/grpc+" ||
    strStartsWith t "application/grpc;"

private def findHeader (name : String) (hs : List Header) : Option String :=
  match hs.find? (fun h => h.name == name) with
  | some h => some h.value
  | none => none

private def isDigitChar (c : Char) : Bool :=
  let v := c.toNat
  decide (48 ≤ v ∧ v ≤ 57)

private def digitVal (c : Char) : Nat :=
  c.toNat - 48

private def parseStatusNumber (raw : String) : Option StatusCode :=
  let cs := raw.toList
  if cs.isEmpty then none
  else
    let rec go (acc : Nat) : List Char → Option Nat
      | [] => some acc
      | c :: rest =>
        if isDigitChar c then
          let next := acc * 10 + digitVal c
          if next > 4294967295 then none else go next rest
        else none
    match go 0 cs with
    | none => none
    | some n => some (StatusCode.ofNumber (UInt32.ofNat n))

private def skipResponseHeaderName (name : String) : Bool :=
  strStartsWith name ":" || strStartsWith name "grpc-" ||
    name == "content-type" || name == "te" || name == "user-agent"

private def decodeResponseMetadata (hs : List Header) : Except ResponseError (List MetaEntry) :=
  let rec go : List Header → List MetaEntry → Except ResponseError (List MetaEntry)
    | [], acc => .ok acc.reverse
    | h :: rest, acc =>
      if skipResponseHeaderName h.name then
        go rest acc
      else if !isValidMetadataName h.name || isReservedMetadataName h.name then
        .error (.invalidMetadata h.name)
      else if strEndsWith h.name "-bin" then
        match decodeBase64 h.value with
        | .error _ => .error (.invalidMetadata h.name)
        | .ok bytes => go rest ({ name := h.name, value := .binary bytes } :: acc)
      else if isPrintableAsciiString h.value then
        go rest ({ name := h.name, value := .ascii h.value } :: acc)
      else
        .error (.invalidMetadata h.name)
  go hs []

private def buildResponse (statusBlock : List Header) (trailersOnly : Bool)
    (headers trailers : List Header) : Except ResponseError ResponseInfo :=
  match findHeader "grpc-status" statusBlock with
  | none => .error .missingGrpcStatus
  | some rawStatus =>
    match parseStatusNumber rawStatus with
    | none => .error (.invalidGrpcStatus rawStatus)
    | some code =>
      let messageResult : Except ResponseError String :=
        match findHeader "grpc-message" statusBlock with
        | none => .ok ""
        | some raw =>
          match decodeGrpcMessage raw with
          | .ok m => .ok m
          | .error _ => .error (.invalidGrpcMessage raw)
      match messageResult with
      | .error e => .error e
      | .ok message =>
        let detailsResult : Except ResponseError (Option ByteArray) :=
          match findHeader "grpc-status-details-bin" statusBlock with
          | none => .ok none
          | some raw =>
            match decodeBase64 raw with
            | .ok b => .ok (some b)
            | .error _ => .error (.invalidMetadata "grpc-status-details-bin")
        match detailsResult with
        | .error e => .error e
        | .ok detailsBin =>
          match decodeResponseMetadata headers with
          | .error e => .error e
          | .ok decodedHeaders =>
            match decodeResponseMetadata trailers with
            | .error e => .error e
            | .ok decodedTrailers =>
              .ok {
                status := { code := code, message := message, detailsBin := detailsBin },
                headers := decodedHeaders,
                trailers := decodedTrailers,
                trailersOnly := trailersOnly
              }

/-- Classify an HTTP response into a gRPC outcome or a protocol error. -/
def classifyResponse (httpStatus : Nat) (headers : List Header) (trailers : List Header) :
    Except ResponseError ResponseInfo :=
  if httpStatus ≠ 200 then
    .error (.httpStatus httpStatus
      { code := httpStatusToCode httpStatus, message := s!"HTTP {httpStatus}" })
  else
    match findHeader "content-type" headers with
    | none => .error (.invalidContentType none)
    | some ct =>
      if !contentTypeAccepted ct then
        .error (.invalidContentType (some ct))
      else
        match findHeader "grpc-status" trailers, findHeader "grpc-status" headers with
        | some _, _ => buildResponse trailers false headers trailers
        | none, some _ => buildResponse headers true headers trailers
        | none, none => .error .missingGrpcStatus

end Grpc
