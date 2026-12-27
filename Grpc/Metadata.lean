namespace Grpc

private instance : Repr ByteArray where
  reprPrec b _ := repr b.toList

/-- A raw HTTP header name and value. -/
structure Header where
  name : String
  value : String
  deriving DecidableEq, Repr, Inhabited

/-- A validated metadata value: printable ASCII text or raw binary bytes. -/
inductive MetadataValue where
  | ascii (value : String)
  | binary (value : ByteArray)
  deriving Repr

/-- A metadata entry pairing a validated name with its value. -/
structure MetaEntry where
  name : String
  value : MetadataValue
  deriving Repr

private def bytesOfList (xs : List UInt8) : ByteArray :=
  xs.foldl (fun acc b => acc.push b) ByteArray.empty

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

private def isLowerMetadataChar (c : Char) : Bool :=
  let v := c.toNat
  decide ((97 ≤ v ∧ v ≤ 122) ∨ (48 ≤ v ∧ v ≤ 57) ∨ v == 46 ∨ v == 95 ∨ v == 45)

/-- A metadata name is non-empty and consists of lowercase ASCII letters, digits, `.`, `_`, `-`. -/
def isValidMetadataName (name : String) : Bool :=
  name.toList.length > 0 && name.toList.all isLowerMetadataChar

/-- Pseudo-headers, `grpc-` names, and the transport-controlled headers are reserved. -/
def isReservedMetadataName (name : String) : Bool :=
  strStartsWith name ":" || strStartsWith name "grpc-" ||
    name == "content-type" || name == "te" || name == "user-agent"

private def isPrintableAsciiByte (b : UInt8) : Bool :=
  let v := b.toNat
  decide (32 ≤ v ∧ v ≤ 126)

private def isPrintableAsciiString (s : String) : Bool :=
  s.toUTF8.toList.all isPrintableAsciiByte

private def validateEntry (e : MetaEntry) : Except String MetaEntry :=
  if !isValidMetadataName e.name then
    .error s!"invalid metadata name: {e.name}"
  else if isReservedMetadataName e.name then
    .error s!"reserved metadata name: {e.name}"
  else if strEndsWith e.name "-bin" then
    match e.value with
    | .binary _ => .ok e
    | .ascii _ => .error s!"binary value required for metadata key {e.name}"
  else
    match e.value with
    | .ascii v =>
      if isPrintableAsciiString v then .ok e
      else .error s!"non-printable ASCII value for metadata key {e.name}"
    | .binary _ => .error s!"ASCII value required for metadata key {e.name}"

/-- Validate every metadata entry in order, returning the list unchanged on success. -/
def validateMetadata (entries : List MetaEntry) : Except String (List MetaEntry) :=
  let rec go : List MetaEntry → List MetaEntry → Except String (List MetaEntry)
    | [], acc => .ok acc.reverse
    | e :: rest, acc =>
      match validateEntry e with
      | .error err => .error err
      | .ok e' => go rest (e' :: acc)
  go entries []

private def hexByte (n : Nat) : UInt8 :=
  UInt8.ofNat (if n < 10 then 48 + n else 55 + n)

/-- Percent-encode a `grpc-message` value as UTF-8 bytes with uppercase hex escapes. -/
def encodeGrpcMessage (s : String) : String :=
  let out := s.toUTF8.foldl (fun (acc : ByteArray) (b : UInt8) =>
    let v := b.toNat
    if v < 0x20 ∨ v > 0x7E ∨ v == 0x25 then
      (acc.push 0x25).push (hexByte (v / 16)) |>.push (hexByte (v % 16))
    else
      acc.push b) ByteArray.empty
  (String.fromUTF8? out).getD ""

private def hexVal (b : UInt8) : Option Nat :=
  let v := b.toNat
  if 48 ≤ v ∧ v ≤ 57 then some (v - 48)
  else if 65 ≤ v ∧ v ≤ 70 then some (v - 55)
  else if 97 ≤ v ∧ v ≤ 102 then some (v - 87)
  else none

private def decodeGrpcBytes : List UInt8 → Except String (List UInt8)
  | [] => .ok []
  | b :: rest =>
    let v := b.toNat
    if v < 0x20 ∨ v > 0x7E then
      .error "non-printable byte in grpc-message"
    else if v == 0x25 then
      match rest with
      | b1 :: b2 :: tail =>
        match hexVal b1, hexVal b2 with
        | some hi, some lo =>
          match decodeGrpcBytes tail with
          | .error e => .error e
          | .ok out => .ok (UInt8.ofNat (hi * 16 + lo) :: out)
        | _, _ => .error "invalid percent escape in grpc-message"
      | _ => .error "truncated percent escape in grpc-message"
    else
      match decodeGrpcBytes rest with
      | .error e => .error e
      | .ok out => .ok (b :: out)

/-- Percent-decode a `grpc-message` value, rejecting malformed escapes and invalid UTF-8. -/
def decodeGrpcMessage (s : String) : Except String String :=
  match decodeGrpcBytes s.toUTF8.toList with
  | .error e => .error e
  | .ok out =>
    match String.fromUTF8? (bytesOfList out) with
    | some str => .ok str
    | none => .error "invalid UTF-8 in grpc-message"

private def base64Alphabet : ByteArray :=
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".toUTF8

private def alpha (idx : Nat) : UInt8 :=
  base64Alphabet.get! idx

private def encodeBase64Bytes : List UInt8 → List UInt8
  | [] => []
  | [b0] =>
    let v0 := b0.toNat
    [alpha (v0 / 4), alpha ((v0 % 4) * 16), 61, 61]
  | [b0, b1] =>
    let v0 := b0.toNat
    let v1 := b1.toNat
    [alpha (v0 / 4), alpha ((v0 % 4) * 16 + v1 / 16),
     alpha ((v1 % 16) * 4), 61]
  | b0 :: b1 :: b2 :: rest =>
    let v0 := b0.toNat
    let v1 := b1.toNat
    let v2 := b2.toNat
    alpha (v0 / 4) :: alpha ((v0 % 4) * 16 + v1 / 16) ::
      alpha ((v1 % 16) * 4 + v2 / 64) :: alpha (v2 % 64) ::
        encodeBase64Bytes rest

/-- Encode bytes as RFC 4648 §4 standard padded base64. -/
def encodeBase64 (bytes : ByteArray) : String :=
  (String.fromUTF8? (bytesOfList (encodeBase64Bytes bytes.toList))).getD ""

private def base64DecodeVal (c : Char) : Option Nat :=
  let v := c.toNat
  if 65 ≤ v ∧ v ≤ 90 then some (v - 65)
  else if 97 ≤ v ∧ v ≤ 122 then some (v - 97 + 26)
  else if 48 ≤ v ∧ v ≤ 57 then some (v - 48 + 52)
  else if v == 43 then some 62
  else if v == 47 then some 63
  else none

private def splitAtPad : List Char → List Char × List Char
  | [] => ([], [])
  | c :: rest =>
    if c == '=' then ([], c :: rest)
    else
      let (body, pad) := splitAtPad rest
      (c :: body, pad)

private def allPad (cs : List Char) : Bool :=
  cs.all (fun c => c == '=')

private def charsToVals : List Char → Option (List Nat)
  | [] => some []
  | c :: rest =>
    match base64DecodeVal c, charsToVals rest with
    | some v, some vs => some (v :: vs)
    | _, _ => none

private def decodeBase64Vals : List Nat → Except String (List UInt8)
  | [] => .ok []
  | [_] => .error "invalid base64 length"
  | [a, b] =>
    if b % 16 != 0 then .error "non-canonical base64 trailing bits"
    else .ok [UInt8.ofNat (a * 4 + b / 16)]
  | [a, b, c] =>
    if c % 4 != 0 then .error "non-canonical base64 trailing bits"
    else .ok [UInt8.ofNat (a * 4 + b / 16),
              UInt8.ofNat ((b % 16) * 16 + c / 4)]
  | a :: b :: c :: d :: rest =>
    match decodeBase64Vals rest with
    | .error e => .error e
    | .ok out =>
      .ok (UInt8.ofNat (a * 4 + b / 16) ::
           UInt8.ofNat ((b % 16) * 16 + c / 4) ::
           UInt8.ofNat ((c % 4) * 64 + d) :: out)

private def decodeBase64Chars (cs : List Char) : Except String ByteArray :=
  let (body, pad) := splitAtPad cs
  let bodyLen := body.length
  let padLen := pad.length
  if padLen > 0 then
    if padLen > 2 || !allPad pad then
      .error "invalid base64 padding"
    else if (bodyLen + padLen) % 4 != 0 then
      .error "invalid padded base64 length"
    else if padLen == 1 && bodyLen % 4 != 3 then
      .error "invalid base64 padding position"
    else if padLen == 2 && bodyLen % 4 != 2 then
      .error "invalid base64 padding position"
    else
      match charsToVals body with
      | none => .error "invalid base64 character"
      | some vals =>
        match decodeBase64Vals vals with
        | .error e => .error e
        | .ok out => .ok (bytesOfList out)
  else
    if bodyLen % 4 == 1 then
      .error "invalid base64 length"
    else
      match charsToVals body with
      | none => .error "invalid base64 character"
      | some vals =>
        match decodeBase64Vals vals with
        | .error e => .error e
        | .ok out => .ok (bytesOfList out)

/-- Decode canonical padded or unpadded RFC 4648 standard base64. -/
def decodeBase64 (s : String) : Except String ByteArray :=
  decodeBase64Chars s.toList

end Grpc
