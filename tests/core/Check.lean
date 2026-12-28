import Grpc

open Grpc

namespace CoreChecks

def bytesOf (xs : List UInt8) : ByteArray :=
  xs.foldl (fun acc b => acc.push b) ByteArray.empty

def bytesFromString (s : String) : ByteArray :=
  s.toUTF8

def cat (a b : ByteArray) : ByteArray :=
  bytesOf (a.toList ++ b.toList)

def cats (xs : List ByteArray) : ByteArray :=
  xs.foldl cat ByteArray.empty

def sliceBytes (bs : ByteArray) (start stop : Nat) : ByteArray :=
  bytesOf ((bs.toList.drop start).take (stop - start))

def bytesEq (a b : ByteArray) : Bool :=
  a.toList == b.toList

def optBytesEq (a b : Option ByteArray) : Bool :=
  match a, b with
  | none, none => true
  | some x, some y => bytesEq x y
  | _, _ => false

def isNone {α : Type} : Option α → Bool
  | none => true
  | some _ => false

def check (name : String) (ok : Bool) : List String :=
  if ok then [] else [name]

def checkAll (name : String) (bs : List Bool) : List String :=
  if bs.all (fun b => b) then [] else [name]

def metadataValueEq : MetadataValue → MetadataValue → Bool
  | .ascii a, .ascii b => a == b
  | .binary a, .binary b => bytesEq a b
  | _, _ => false

def metaEntriesEq (a b : List MetaEntry) : Bool :=
  a.length == b.length &&
    (a.zip b).all (fun p => p.1.name == p.2.name && metadataValueEq p.1.value p.2.value)

def header (name value : String) : Header :=
  { name := name, value := value }

def mAscii (name value : String) : MetaEntry :=
  { name := name, value := .ascii value }

def mBin (name : String) (bytes : ByteArray) : MetaEntry :=
  { name := name, value := .binary bytes }

def decodeMessageIs (input expected : String) : Bool :=
  match decodeGrpcMessage input with
  | .ok v => v == expected
  | .error _ => false

def decodeMessageFails (input : String) : Bool :=
  match decodeGrpcMessage input with
  | .error _ => true
  | .ok _ => false

def messageRoundtrip (s : String) : Bool :=
  match decodeGrpcMessage (encodeGrpcMessage s) with
  | .ok v => v == s
  | .error _ => false

def decodeBase64Is (input : String) (expected : ByteArray) : Bool :=
  match decodeBase64 input with
  | .ok v => bytesEq v expected
  | .error _ => false

def decodeBase64Fails (input : String) : Bool :=
  match decodeBase64 input with
  | .error _ => true
  | .ok _ => false

def base64Roundtrip (b : ByteArray) : Bool :=
  match decodeBase64 (encodeBase64 b) with
  | .ok v => bytesEq v b
  | .error _ => false

def validateAccepts (entries : List MetaEntry) : Bool :=
  match validateMetadata entries with
  | .ok out => metaEntriesEq entries out
  | .error _ => false

def validateRejects (entries : List MetaEntry) : Bool :=
  match validateMetadata entries with
  | .error _ => true
  | .ok _ => false

def feedAll (state : DecoderState) : List ByteArray → Except FrameError (List ByteArray × DecoderState)
  | [] => .ok ([], state)
  | chunk :: rest =>
      match feedChunk state chunk with
      | .error e => .error e
      | .ok (msgs, st) =>
          match feedAll st rest with
          | .error e => .error e
          | .ok (msgs2, st2) => .ok (msgs ++ msgs2, st2)

def feedBytes (state : DecoderState) : List UInt8 → Except FrameError (List ByteArray × DecoderState)
  | [] => .ok ([], state)
  | b :: rest =>
      match feedChunk state (bytesOf [b]) with
      | .error e => .error e
      | .ok (msgs, st) =>
          match feedBytes st rest with
          | .error e => .error e
          | .ok (msgs2, st2) => .ok (msgs ++ msgs2, st2)

def messagesEq (msgs expected : List ByteArray) : Bool :=
  msgs.length == expected.length &&
    (msgs.zip expected).all (fun p => bytesEq p.1 p.2)

def finishOk (state : DecoderState) : Bool :=
  match finish state with
  | .ok () => true
  | .error _ => false

def finishTruncated (state : DecoderState) : Bool :=
  match finish state with
  | .error .truncatedFrame => true
  | _ => false

def feedFinishesClean (chunks : List ByteArray) (expected : List ByteArray) : Bool :=
  match feedAll (DecoderState.empty) chunks with
  | .error _ => false
  | .ok (msgs, st) => messagesEq msgs expected && finishOk st

def feedBytesFinishesClean (stream : ByteArray) (expected : List ByteArray) : Bool :=
  match feedBytes (DecoderState.empty) stream.toList with
  | .error _ => false
  | .ok (msgs, st) => messagesEq msgs expected && finishOk st

def feedErrorIs (state : DecoderState) (chunk : ByteArray) (expected : FrameError) : Bool :=
  match feedChunk state chunk with
  | .error e => e == expected
  | .ok _ => false

def feedOnceEq (state : DecoderState) (chunk : ByteArray) (expected : List ByteArray) : Bool :=
  match feedChunk state chunk with
  | .ok (msgs, _) => messagesEq msgs expected
  | .error _ => false

def partialFeedFinishesTruncated (chunk : ByteArray) : Bool :=
  match feedChunk (DecoderState.empty) chunk with
  | .ok (msgs, st) => msgs.length == 0 && finishTruncated st
  | .error _ => false

def headIs (spec : RequestSpec) (expected : List Header) : Bool :=
  match buildRequestHead spec with
  | .ok head => head.headers == expected
  | .error _ => false

def headRejects (spec : RequestSpec) : Bool :=
  match buildRequestHead spec with
  | .error _ => true
  | .ok _ => false

def responseErrorIs (result : Except ResponseError ResponseInfo)
    (pred : ResponseError → Bool) : Bool :=
  match result with
  | .error e => pred e
  | .ok _ => false

def infoMatches (info : ResponseInfo) (code : StatusCode) (message : String)
    (details : Option ByteArray) (trailersOnly : Bool)
    (headers expectedTrailers : List MetaEntry) : Bool :=
  info.status.code == code &&
    info.status.message == message &&
    optBytesEq info.status.detailsBin details &&
    info.trailersOnly == trailersOnly &&
    metaEntriesEq info.headers headers &&
    metaEntriesEq info.trailers expectedTrailers

def describeError : ResponseError → String
  | .httpStatus http status =>
      s!"httpStatus {http} {repr status.code} {repr status.message}"
  | .invalidContentType v => s!"invalidContentType {repr v}"
  | .missingGrpcStatus => "missingGrpcStatus"
  | .invalidGrpcStatus v => s!"invalidGrpcStatus {repr v}"
  | .invalidGrpcMessage v => s!"invalidGrpcMessage {repr v}"
  | .invalidMetadata n => s!"invalidMetadata {repr n}"

def describeInfo (info : ResponseInfo) : String :=
  s!"status {repr info.status.code} message {repr info.status.message} trailersOnly {info.trailersOnly} headers {info.headers.length} trailers {info.trailers.length}"

def expectInfo (name : String) (result : Except ResponseError ResponseInfo)
    (code : StatusCode) (message : String) (details : Option ByteArray)
    (trailersOnly : Bool) (headers expectedTrailers : List MetaEntry) : List String :=
  match result with
  | .error e => [s!"{name}: expected response, got error {describeError e}"]
  | .ok info =>
      if infoMatches info code message details trailersOnly headers expectedTrailers then []
      else [s!"{name}: unexpected response {describeInfo info}"]

def expectError (name : String) (result : Except ResponseError ResponseInfo)
    (pred : ResponseError → Bool) : List String :=
  if responseErrorIs result pred then []
  else
    match result with
    | .ok info => [s!"{name}: expected error, got response {describeInfo info}"]
    | .error e => [s!"{name}: unexpected error {describeError e}"]

def isHttpError (http : Nat) (code : StatusCode) : ResponseError → Bool
  | .httpStatus h st =>
      h == http && st.code == code && st.message == s!"HTTP {http}" && isNone st.detailsBin
  | _ => false

def isInvalidContentType (value : Option String) : ResponseError → Bool
  | .invalidContentType v => v == value
  | _ => false

def isMissingStatus : ResponseError → Bool
  | .missingGrpcStatus => true
  | _ => false

def isInvalidStatus (raw : String) : ResponseError → Bool
  | .invalidGrpcStatus v => v == raw
  | _ => false

def isInvalidMessage (raw : String) : ResponseError → Bool
  | .invalidGrpcMessage v => v == raw
  | _ => false

def isInvalidMetadata (name : String) : ResponseError → Bool
  | .invalidMetadata n => n == name
  | _ => false

def responseOkWithContentType (contentType : String) : Bool :=
  match classifyResponse 200 [header "content-type" contentType] [header "grpc-status" "0"] with
  | .ok info =>
      info.status.code == StatusCode.ok && !info.trailersOnly &&
        info.headers.length == 0 && info.trailers.length == 0
  | .error _ => false

def parseTimeoutIs (input : String) (nanoseconds : Nat) : Bool :=
  match parseGrpcTimeout input with
  | .ok t => t.nanoseconds == nanoseconds
  | .error _ => false

def parseTimeoutFails (input : String) : Bool :=
  match parseGrpcTimeout input with
  | .error _ => true
  | .ok _ => false

def formatTimeoutIs (nanoseconds : Nat) (expected : String) : Bool :=
  formatGrpcTimeout { nanoseconds := nanoseconds } == expected

def timeoutRoundtrip (nanoseconds : Nat) : Bool :=
  match parseGrpcTimeout (formatGrpcTimeout { nanoseconds := nanoseconds }) with
  | .ok t => t.nanoseconds == nanoseconds
  | .error _ => false

def statusChecks : List String :=
  let known : List (UInt32 × StatusCode) :=
    [(0, StatusCode.ok), (1, StatusCode.cancelled), (2, StatusCode.unknown),
     (3, StatusCode.invalidArgument), (4, StatusCode.deadlineExceeded),
     (5, StatusCode.notFound), (6, StatusCode.alreadyExists),
     (7, StatusCode.permissionDenied), (8, StatusCode.resourceExhausted),
     (9, StatusCode.failedPrecondition), (10, StatusCode.aborted),
     (11, StatusCode.outOfRange), (12, StatusCode.unimplemented),
     (13, StatusCode.internal), (14, StatusCode.unavailable),
     (15, StatusCode.dataLoss), (16, StatusCode.unauthenticated)]
  let raw := bytesOf [0, 255, 128, 65]
  let st := Status.error StatusCode.internal (message := "boom") (detailsBin := some raw)
  known.flatMap (fun p =>
    let n := p.1
    let code := p.2
    check s!"status {n} number-to-code" (StatusCode.ofNumber n == code) ++
    check s!"status {n} code-to-number" (StatusCode.number code == n) ++
    check s!"status {n} roundtrip" (StatusCode.number (StatusCode.ofNumber n) == n)) ++
  check "status unknown 17 preserved"
    (StatusCode.ofNumber 17 == StatusCode.unrecognized 17) ++
  check "status unknown 17 number"
    (StatusCode.number (StatusCode.unrecognized 17) == 17) ++
  check "status unknown max preserved"
    (StatusCode.ofNumber 4294967295 == StatusCode.unrecognized 4294967295) ++
  check "status unknown max number"
    (StatusCode.number (StatusCode.unrecognized 4294967295) == 4294967295) ++
  check "status error carries code" (st.code == StatusCode.internal) ++
  check "status error carries message" (st.message == "boom") ++
  check "status error preserves raw details bytes" (optBytesEq st.detailsBin (some raw)) ++
  check "status ok defaults"
    (Status.ok.code == StatusCode.ok && Status.ok.message == "" && isNone Status.ok.detailsBin) ++
  check "status error defaults"
    ((Status.error StatusCode.unknown).message == "" &&
      isNone (Status.error StatusCode.unknown).detailsBin)

def metadataChecks : List String :=
  let validNames : List String := ["x", "abc", "x-bin", "x.y_z-1", "a..b", "0", "x--y"]
  let invalidNames : List String := ["", "Upper", "x y", "x:y", "x/y", "x\ty", "café", "x+y"]
  let reservedNames : List String :=
    [":path", ":method", "grpc-timeout", "grpc-status", "grpc-status-details-bin",
     "grpc-", "grpc-x", "content-type", "te", "user-agent"]
  let ordinaryNames : List String := ["x-foo", "grpcfoo", "x-te"]
  validNames.flatMap (fun n => check s!"metadata valid name {n}" (isValidMetadataName n)) ++
  invalidNames.flatMap (fun n => check s!"metadata invalid name {repr n}" (!isValidMetadataName n)) ++
  reservedNames.flatMap (fun n =>
    check s!"metadata reserved name {n}" (isReservedMetadataName n)) ++
  ordinaryNames.flatMap (fun n =>
    check s!"metadata ordinary name {n}" (!isReservedMetadataName n)) ++
  check "metadata validates mixed ASCII and binary entries unchanged"
    (validateAccepts
      [mAscii "x-ascii" "hello", mAscii "x-printable" " ~!", mAscii "0" "",
       mBin "x-bin" (bytesOf [0, 255]), mBin "y-bin" ByteArray.empty]) ++
  check "metadata rejects reserved names" (
    [mAscii "grpc-timeout" "1S", mAscii "content-type" "application/grpc",
     mAscii "te" "trailers", mAscii "user-agent" "ua", mAscii ":path" "/a"].all
      (fun e => validateRejects [e])) ++
  check "metadata rejects invalid names" (
    [mAscii "Upper" "v", mAscii "a b" "v", mAscii "" "v", mAscii "x:y" "v"].all
      (fun e => validateRejects [e])) ++
  check "metadata rejects wrong value kind" (
    [mBin "x-plain" ByteArray.empty, mAscii "x-bin" "abc"].all
      (fun e => validateRejects [e])) ++
  check "metadata rejects non-printable ASCII values" (
    [mAscii "x-ctrl" "a\nb", mAscii "x-tab" "a\tb", mAscii "x-high" "café"].all
      (fun e => validateRejects [e])) ++
  check "metadata rejects after a valid entry"
    (validateRejects [mAscii "x-ok" "v", mAscii "Bad" "v"]) ++
  let encodeCases : List (String × String) :=
    [("hello", "hello"), ("hello world", "hello world"), ("a%b", "a%25b"),
     ("%", "%25"), ("a\nb", "a%0Ab"), ("a\tb", "a%09b"),
     ("é", "%C3%A9"), ("☃", "%E2%98%83")]
  encodeCases.flatMap (fun p =>
    check s!"grpc-message encode {repr p.1}" (encodeGrpcMessage p.1 == p.2)) ++
  let decodeCases : List (String × String) :=
    [("hello", "hello"), ("a%20b", "a b"), ("a%2fb", "a/b"), ("%41%42", "AB"),
     ("a%25b", "a%b"), ("%C3%A9", "é"), ("%E2%98%83", "☃"), ("", "")]
  decodeCases.flatMap (fun p =>
    check s!"grpc-message decode {repr p.1}" (decodeMessageIs p.1 p.2)) ++
  check "grpc-message decode rejects malformed escapes and bytes" (
    ["%", "%2", "%GG", "%2g", "%2G", "a%", "é", "%FF", "%C3", "%C3%28", "%E2%98"].all
      decodeMessageFails) ++
  check "grpc-message encode-decode roundtrip" (
    ["hello", "a%b", "line\nbreak", "café", "☃ snow"].all messageRoundtrip) ++
  let b64EncodeCases : List (String × String) :=
    [("", ""), ("f", "Zg=="), ("fo", "Zm8="), ("foo", "Zm9v"),
     ("foob", "Zm9vYg=="), ("fooba", "Zm9vYmE="), ("foobar", "Zm9vYmFy")]
  b64EncodeCases.flatMap (fun p =>
    check s!"base64 encode {repr p.1}"
      (encodeBase64 (bytesFromString p.1) == p.2)) ++
  check "base64 encode raw bytes"
    (encodeBase64 (bytesOf [0, 255]) == "AP8=") ++
  let b64DecodeCases : List (String × String) :=
    [("Zg==", "f"), ("Zg", "f"), ("Zm8=", "fo"), ("Zm8", "fo"),
     ("Zm9v", "foo"), ("Zm9vYg==", "foob"), ("Zm9vYg", "foob"),
     ("Zm9vYmE=", "fooba"), ("Zm9vYmE", "fooba"), ("Zm9vYmFy", "foobar"),
     ("", "")]
  b64DecodeCases.flatMap (fun p =>
    check s!"base64 decode {repr p.1}"
      (decodeBase64Is p.1 (bytesFromString p.2))) ++
  check "base64 decode padded raw bytes"
    (decodeBase64Is "AP8=" (bytesOf [0, 255])) ++
  check "base64 decode unpadded raw bytes"
    (decodeBase64Is "AP8" (bytesOf [0, 255])) ++
  check "base64 encode-decode roundtrip" (
    [bytesOf [0, 255, 128, 1], ByteArray.empty, bytesOf [65, 66, 67]].all
      base64Roundtrip) ++
  check "base64 decode rejects malformed input" (
    ["!", "Zm9v!", "Zm9v ", "Zm 9v", "Zm9v\n", "A", "ABCDE", "Zm9vYmFyA",
     "====", "=", "Zg=", "Zg===", "Z===", "Zm=8", "Zg==Zg==", "=Zg=",
     "Zg=A", "Zm9v=", "Zh==", "Zh", "Zm9", "AAAA=", "A==="].all
      decodeBase64Fails)

def framingChecks : List String :=
  let emptyPayload : ByteArray := ByteArray.empty
  let hello := bytesFromString "hello"
  let m1 := bytesFromString "alpha"
  let m2 := bytesFromString ""
  let m3 := bytesFromString "omega"
  let stream := cats [encodeMessage m1, encodeMessage m2, encodeMessage m3]
  let expected := [m1, m2, m3]
  let streamLen := stream.toList.length
  check "frame empty payload encoding"
    (bytesEq (encodeMessage emptyPayload) (bytesOf [0, 0, 0, 0, 0])) ++
  check "frame hello payload encoding"
    (bytesEq (encodeMessage hello)
      (bytesOf [0, 0, 0, 0, 5, 104, 101, 108, 108, 111])) ++
  check "frame binary payload encoding"
    (bytesEq (encodeMessage (bytesOf [255, 0, 1]))
      (bytesOf [0, 0, 0, 0, 3, 255, 0, 1])) ++
  check "frame multiple messages in one chunk"
    (feedFinishesClean [stream] expected) ++
  check "frame every split point of multi-message stream"
    ((List.range (streamLen + 1)).all (fun k =>
      feedFinishesClean [sliceBytes stream 0 k, sliceBytes stream k streamLen] expected)) ++
  check "frame byte-by-byte feed of multi-message stream"
    (feedBytesFinishesClean stream expected) ++
  check "frame compressed flag rejected"
    (feedErrorIs (DecoderState.empty) (bytesOf [1, 0, 0, 0, 1, 65])
      FrameError.compressedUnsupported) ++
  check "frame reserved flags rejected"
    (([2, 3, 127, 255] : List UInt8).all (fun f =>
      feedErrorIs (DecoderState.empty) (bytesOf [f, 0, 0, 0, 1, 65])
        (FrameError.reservedCompressedFlag f))) ++
  check "frame configurable limit accepts equal length"
    (feedOnceEq (DecoderState.empty 4) (bytesOf [0, 0, 0, 0, 4, 1, 2, 3, 4])
      [bytesOf [1, 2, 3, 4]]) ++
  check "frame configurable limit rejects oversize header"
    (feedErrorIs (DecoderState.empty 4) (bytesOf [0, 0, 0, 0, 5])
      (FrameError.messageTooLarge 5 4)) ++
  check "frame oversize rejected once header completes" (
    match feedChunk (DecoderState.empty 4) (bytesOf [0, 0, 0]) with
    | .ok (msgs, st) =>
        msgs.length == 0 && feedErrorIs st (bytesOf [0, 5]) (FrameError.messageTooLarge 5 4)
    | .error _ => false) ++
  check "frame default limit rejects oversize header"
    (feedErrorIs (DecoderState.empty) (bytesOf [0, 0, 64, 0, 1])
      (FrameError.messageTooLarge 4194305 4194304)) ++
  check "frame finish empty ok" (finishOk (DecoderState.empty)) ++
  check "frame finish partial header 3 bytes truncated"
    (partialFeedFinishesTruncated (bytesOf [0, 0, 0])) ++
  check "frame finish partial header 4 bytes truncated"
    (partialFeedFinishesTruncated (bytesOf [0, 0, 0, 0])) ++
  check "frame finish partial payload truncated"
    (partialFeedFinishesTruncated (bytesOf [0, 0, 0, 0, 3, 1])) ++
  check "frame finish partial second frame truncated" (
    match feedChunk (DecoderState.empty)
        (cat (encodeMessage (bytesFromString "a")) (bytesOf [0, 0, 0, 0, 2, 65])) with
    | .ok (msgs, st) =>
        messagesEq msgs [bytesFromString "a"] && finishTruncated st
    | .error _ => false)

def headChecks : List String :=
  let goldenClock : Clock := { nowNanos := 1000 }
  let goldenTimeout : GrpcTimeout := { nanoseconds := 5000000 }
  let goldenSpec : RequestSpec :=
    { authority := "example.com:443",
      path := "/example.Echo/Unary",
      metadata := [mAscii "x-ascii" "hello", mBin "x-bin" (bytesOf [1, 2, 3])],
      deadline := some (Deadline.fromTimeout goldenClock goldenTimeout),
      clock := goldenClock }
  let goldenExpected : List Header :=
    [header ":method" "POST",
     header ":scheme" "https",
     header ":path" "/example.Echo/Unary",
     header ":authority" "example.com:443",
     header "content-type" "application/grpc",
     header "te" "trailers",
     header "user-agent" "leanin-grpc/0.2.1",
     header "grpc-accept-encoding" "identity",
     header "grpc-timeout" "5000000n",
     header "x-ascii" "hello",
     header "x-bin" "AQID"]
  let plainSpec : RequestSpec :=
    { authority := "example.com",
      path := "/pkg.Svc/Call",
      userAgent := "test-agent/1.0" }
  let plainExpected : List Header :=
    [header ":method" "POST",
     header ":scheme" "https",
     header ":path" "/pkg.Svc/Call",
     header ":authority" "example.com",
     header "content-type" "application/grpc",
     header "te" "trailers",
     header "user-agent" "test-agent/1.0",
     header "grpc-accept-encoding" "identity"]
  let httpSpec : RequestSpec :=
    { authority := "example.com",
      path := "/pkg.Svc/Call",
      scheme := .http,
      userAgent := "test-agent/1.0" }
  let httpExpected : List Header :=
    [header ":method" "POST",
     header ":scheme" "http",
     header ":path" "/pkg.Svc/Call",
     header ":authority" "example.com",
     header "content-type" "application/grpc",
     header "te" "trailers",
     header "user-agent" "test-agent/1.0",
     header "grpc-accept-encoding" "identity"]
  check "request head golden headers with metadata and deadline"
    (headIs goldenSpec goldenExpected) ++
  check "request head without deadline or metadata"
    (headIs plainSpec plainExpected) ++
  check "request head http scheme"
    (headIs httpSpec httpExpected) ++
  check "request head rejects empty authority"
    (headRejects { authority := "", path := "/a" }) ++
  check "request head rejects path without leading slash"
    (headRejects { authority := "a", path := "pkg.Svc/Call" }) ++
  check "request head rejects empty path"
    (headRejects { authority := "a", path := "" }) ++
  check "request head rejects reserved metadata"
    (headRejects { authority := "a", path := "/a",
                   metadata := [mAscii "grpc-timeout" "1S"] }) ++
  check "request head rejects invalid metadata name"
    (headRejects { authority := "a", path := "/a",
                   metadata := [mAscii "Bad-Name" "v"] }) ++
  check "request head rejects binary value on ASCII metadata key"
    (headRejects { authority := "a", path := "/a",
                   metadata := [mBin "x-plain" (bytesOf [1])] }) ++
  check "request head rejects ASCII value on binary metadata key"
    (headRejects { authority := "a", path := "/a",
                   metadata := [mAscii "x-bin" "abc"] })

def responseChecks : List String :=
  let contentHeader := header "content-type" "application/grpc"
  let httpTable : List (Nat × StatusCode) :=
    [(400, StatusCode.internal), (401, StatusCode.unauthenticated),
     (403, StatusCode.permissionDenied), (404, StatusCode.unimplemented),
     (429, StatusCode.unavailable), (502, StatusCode.unavailable),
     (503, StatusCode.unavailable), (504, StatusCode.unavailable),
     (418, StatusCode.unknown), (500, StatusCode.unknown),
     (204, StatusCode.unknown)]
  let badStatuses : List String :=
    ["abc", "-1", "+1", " 0", "0 ", "0x1", "", "4294967296"]
  let badMessages : List String :=
    ["%", "%2", "%GG", "%2g", "bad%FF", "%C3", "caf%C3", "é", "bad%"]
  let badDetails : List String := ["!!!", "A", "Zh==", "Zg=", "Zm9"]
  let badMeta : List (List Header × String) :=
    [([contentHeader, header "Bad-Key" "v"], "Bad-Key"),
     ([contentHeader, header "x-key" "line\nbreak"], "x-key"),
     ([contentHeader, header "x-key" "café"], "x-key"),
     ([contentHeader, header "x-bin" "!!!"], "x-bin"),
     ([contentHeader, header "x-bin" "Zh=="], "x-bin")]
  expectInfo "response normal OK trailers with metadata"
    (classifyResponse 200
      [header ":status" "200", contentHeader, header "te" "trailers",
       header "user-agent" "ua", header "grpc-extra" "any value",
       header "x-header" "value", header "x-data-bin" "AQID"]
      [header "grpc-status" "0", header "x-trailer" "ok", header "x-bin-bin" "AQID"])
    StatusCode.ok "" none false
    [mAscii "x-header" "value", mBin "x-data-bin" (bytesOf [1, 2, 3])]
    [mAscii "x-trailer" "ok", mBin "x-bin-bin" (bytesOf [1, 2, 3])] ++
  expectInfo "response non-OK trailers with error metadata and details"
    (classifyResponse 200
      [header ":status" "200", contentHeader]
      [header "grpc-status" "7",
       header "grpc-message" "permission%20denied%20%E2%9C%93",
       header "grpc-status-details-bin" "AQIDBA==",
       header "x-a" "detail", header "x-b-bin" "AQID"])
    StatusCode.permissionDenied "permission denied ✓"
    (some (bytesOf [1, 2, 3, 4])) false []
    [mAscii "x-a" "detail", mBin "x-b-bin" (bytesOf [1, 2, 3])] ++
  expectInfo "response error status with absent message"
    (classifyResponse 200 [contentHeader]
      [header "grpc-status" "5", header "x-err" "detail"])
    StatusCode.notFound "" none false []
    [mAscii "x-err" "detail"] ++
  expectInfo "response unknown numeric status"
    (classifyResponse 200 [contentHeader] [header "grpc-status" "42"])
    (StatusCode.unrecognized 42) "" none false [] [] ++
  expectInfo "response max uint32 status"
    (classifyResponse 200 [contentHeader] [header "grpc-status" "4294967295"])
    (StatusCode.unrecognized 4294967295) "" none false [] [] ++
  expectInfo "response trailers-only OK status from initial headers"
    (classifyResponse 200
      [header ":status" "200", contentHeader, header "grpc-status" "0",
       header "x-header" "h", header "x-bin-bin" "AQID"] [])
    StatusCode.ok "" none true
    [mAscii "x-header" "h", mBin "x-bin-bin" (bytesOf [1, 2, 3])] [] ++
  expectInfo "response trailers-only error status from initial headers"
    (classifyResponse 200
      [header ":status" "200", contentHeader, header "grpc-status" "3",
       header "grpc-message" "bad%20arg", header "grpc-status-details-bin" "AQID",
       header "x-err" "detail"] [])
    StatusCode.invalidArgument "bad arg" (some (bytesOf [1, 2, 3])) true
    [mAscii "x-err" "detail"] [] ++
  expectInfo "response trailers-only fallback when trailers lack status"
    (classifyResponse 200
      [header ":status" "200", contentHeader, header "grpc-status" "0",
       header "x-header" "h"]
      [header "x-trailer" "t"])
    StatusCode.ok "" none true
    [mAscii "x-header" "h"] [mAscii "x-trailer" "t"] ++
  check "http status code mapping table" (
    httpTable.all (fun p => httpStatusToCode p.1 == p.2)) ++
  httpTable.flatMap (fun p =>
    expectError s!"response HTTP {p.1} maps to status code"
      (classifyResponse p.1 [] []) (isHttpError p.1 p.2)) ++
  expectError "response HTTP non-200 precedes content-type check"
    (classifyResponse 503 [header "content-type" "text/plain"]
      [header "grpc-status" "0"])
    (isHttpError 503 StatusCode.unavailable) ++
  check "response content-type accepted variants" (
    ["application/grpc", "application/grpc+proto", "application/grpc; charset=utf-8",
     "  application/grpc  "].all responseOkWithContentType) ++
  expectError "response missing content-type"
    (classifyResponse 200 [header ":status" "200"] [header "grpc-status" "0"])
    (isInvalidContentType none) ++
  expectError "response wrong content-type"
    (classifyResponse 200 [header "content-type" "application/json"]
      [header "grpc-status" "0"])
    (isInvalidContentType (some "application/json")) ++
  expectError "response content-type prefix near miss"
    (classifyResponse 200 [header "content-type" "application/grpcx"]
      [header "grpc-status" "0"])
    (isInvalidContentType (some "application/grpcx")) ++
  expectError "response content-type case-sensitive"
    (classifyResponse 200 [header "content-type" "Application/grpc"]
      [header "grpc-status" "0"])
    (isInvalidContentType (some "Application/grpc")) ++
  expectError "response content-type checked before missing status"
    (classifyResponse 200 [header "content-type" "text/plain"] [])
    (isInvalidContentType (some "text/plain")) ++
  expectError "response missing grpc-status"
    (classifyResponse 200 [contentHeader] []) isMissingStatus ++
  badStatuses.flatMap (fun raw =>
    expectError s!"response invalid grpc-status {repr raw}"
      (classifyResponse 200 [contentHeader] [header "grpc-status" raw])
      (isInvalidStatus raw)) ++
  expectError "response invalid grpc-status in initial headers"
    (classifyResponse 200 [contentHeader, header "grpc-status" "nope"] [])
    (isInvalidStatus "nope") ++
  badMessages.flatMap (fun raw =>
    expectError s!"response invalid grpc-message {repr raw}"
      (classifyResponse 200 [contentHeader]
        [header "grpc-status" "0", header "grpc-message" raw])
      (isInvalidMessage raw)) ++
  badDetails.flatMap (fun raw =>
    expectError s!"response invalid status-details-bin {repr raw}"
      (classifyResponse 200 [contentHeader]
        [header "grpc-status" "0", header "grpc-status-details-bin" raw])
      (isInvalidMetadata "grpc-status-details-bin")) ++
  badMeta.flatMap (fun p =>
    expectError s!"response invalid custom metadata {p.2}"
      (classifyResponse 200 p.1 [header "grpc-status" "0"])
      (isInvalidMetadata p.2)) ++
  expectError "response invalid custom metadata in trailers"
    (classifyResponse 200 [contentHeader]
      [header "grpc-status" "0", header "x-bin" "!!!"])
    (isInvalidMetadata "x-bin")

def timeoutChecks : List String :=
  let clock0 : Clock := { nowNanos := 1000 }
  let timeout : GrpcTimeout := { nanoseconds := 500 }
  let deadline := Deadline.fromTimeout clock0 timeout
  let parseCases : List (String × Nat) :=
    [("1H", 3600000000000), ("2M", 120000000000), ("3S", 3000000000),
     ("4m", 4000000), ("5u", 5000), ("6n", 6), ("0n", 0),
     ("99999999H", 359999996400000000000), ("12345678n", 12345678),
     ("99999999n", 99999999), ("00000001S", 1000000000)]
  let badTimeoutInputs : List String :=
    ["", "n", "1", "1x", "1N", "1h", "1s", "1 S", " 1S", "1S ", "+1S", "-1S",
     "1.5S", "123456789n", "100000000n", "999999999H", "1234567890S",
     "000000001n", "12a34S", "1_000n", "1SS"]
  let formatCases : List (Nat × String) :=
    [(0, "0n"), (1, "1n"), (99999999, "99999999n"),
     (100000000, "100000u"), (100000001, "100001u"),
     (99999999000, "99999999u"), (99999999001, "100000m"),
     (100000000000, "100000m"), (100000000001, "100001m"),
     (3600000000000, "3600000m"),
     (99999999000000, "99999999m"), (99999999000001, "100000S"),
     (99999999000000000, "99999999S"), (99999999000000001, "1666667M"),
     (999999990000000000, "16666667M"),
     (5999999940000000000, "99999999M"), (5999999940000000001, "1666667H"),
     (359999996400000000000, "99999999H"),
     (359999996400000000001, "99999999H"),
     (360000000000000000000, "99999999H")]
  parseCases.flatMap (fun p =>
    check s!"timeout parse {p.1}" (parseTimeoutIs p.1 p.2)) ++
  badTimeoutInputs.flatMap (fun s =>
    check s!"timeout parse rejects {repr s}" (parseTimeoutFails s)) ++
  formatCases.flatMap (fun p =>
    check s!"timeout format {p.1}" (formatTimeoutIs p.1 p.2)) ++
  check "timeout format-parse roundtrip" (
    [0, 1, 99999999, 100000000, 3600000000000, 359999996400000000000].all
      timeoutRoundtrip) ++
  check "deadline fromTimeout adds timeout to now"
    (deadline.deadlineNanos == 1500) ++
  check "deadline remaining before expiry"
    (Deadline.remainingNanos { nowNanos := 1000 } deadline == 500) ++
  check "deadline remaining midway"
    (Deadline.remainingNanos { nowNanos := 1200 } deadline == 300) ++
  check "deadline remaining at expiry"
    (Deadline.remainingNanos { nowNanos := 1500 } deadline == 0) ++
  check "deadline remaining saturates at zero"
    (Deadline.remainingNanos { nowNanos := 5000 } deadline == 0) ++
  check "deadline not expired before"
    (!Deadline.expired { nowNanos := 1499 } deadline) ++
  check "deadline expired at exact time"
    (Deadline.expired { nowNanos := 1500 } deadline) ++
  check "deadline expired after"
    (Deadline.expired { nowNanos := 1501 } deadline) ++
  check "deadline fromTimeout with zero duration"
    ((Deadline.fromTimeout { nowNanos := 0 } { nanoseconds := 0 }).deadlineNanos == 0)

def failureChecks : List String :=
  check "transport failure connectionLost maps to unavailable"
    (mapTransportFailure .connectionLost == StatusCode.unavailable) ++
  check "transport failure goAway maps to unavailable"
    (mapTransportFailure .goAway == StatusCode.unavailable) ++
  check "transport failure deadlineExceeded maps to deadlineExceeded"
    (mapTransportFailure .deadlineExceeded == StatusCode.deadlineExceeded) ++
  check "transport failure cancelled maps to cancelled"
    (mapTransportFailure .cancelled == StatusCode.cancelled) ++
  check "transport failure bodyLimitExceeded maps to resourceExhausted"
    (mapTransportFailure .bodyLimitExceeded == StatusCode.resourceExhausted) ++
  check "transport failure frameLimitExceeded maps to resourceExhausted"
    (mapTransportFailure .frameLimitExceeded == StatusCode.resourceExhausted) ++
  check "transport failure streamReset maps to unavailable"
    (mapTransportFailure .streamReset == StatusCode.unavailable) ++
  check "transport failure protocolViolation maps to internal"
    (mapTransportFailure .protocolViolation == StatusCode.internal) ++
  check "transport failure sendFailed maps to unavailable"
    (mapTransportFailure .sendFailed == StatusCode.unavailable) ++
  check "transport failure receiveFailed maps to unavailable"
    (mapTransportFailure .receiveFailed == StatusCode.unavailable) ++
  check "transport failure other maps to unknown"
    (mapTransportFailure (.other "detail") == StatusCode.unknown)

def allFailures : List String :=
  statusChecks ++ metadataChecks ++ framingChecks ++ headChecks ++
    responseChecks ++ timeoutChecks ++ failureChecks

end CoreChecks

def main : IO Unit := do
  let failures := CoreChecks.allFailures
  if failures.isEmpty then
    IO.println "grpc core checks passed"
  else
    IO.println s!"grpc core checks failed: {failures.length}"
    for name in failures do
      IO.println s!"  FAILED: {name}"
    throw (IO.userError s!"{failures.length} grpc core check(s) failed")
