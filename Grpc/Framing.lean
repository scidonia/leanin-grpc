namespace Grpc

private instance : Repr ByteArray where
  reprPrec b _ := repr b.toList

/-- Framing errors for the length-prefixed gRPC message stream. -/
inductive FrameError where
  | reservedCompressedFlag (flag : UInt8)
  | compressedUnsupported
  | messageTooLarge (length : Nat) (limit : Nat)
  | truncatedFrame
  deriving DecidableEq, Repr, Inhabited

/-- Incremental decoder state: leftover bytes and the per-message size limit. -/
structure DecoderState where
  buffer : ByteArray
  maxMessageSize : Nat
  deriving Repr

/-- A fresh decoder with the default 4 MiB message limit. -/
def DecoderState.empty (maxMessageSize : Nat := 4 * 1024 * 1024) : DecoderState :=
  { buffer := ByteArray.empty, maxMessageSize := maxMessageSize }

private def bytesOfList (xs : List UInt8) : ByteArray :=
  xs.foldl (fun acc b => acc.push b) ByteArray.empty

/-- Encode one uncompressed gRPC message: flag `0`, 4-byte big-endian length, payload. -/
def encodeMessage (payload : ByteArray) : ByteArray :=
  let n := payload.size
  let header := bytesOfList [
    0,
    UInt8.ofNat ((n / 16777216) % 256),
    UInt8.ofNat ((n / 65536) % 256),
    UInt8.ofNat ((n / 256) % 256),
    UInt8.ofNat (n % 256)
  ]
  payload.toList.foldl (fun acc b => acc.push b) header

private def takeN (n : Nat) (xs : List UInt8) : List UInt8 × List UInt8 :=
  let rec go (k : Nat) (acc : List UInt8) : List UInt8 → List UInt8 × List UInt8
    | [] => (acc.reverse, [])
    | y :: ys =>
      if k == 0 then (acc.reverse, y :: ys)
      else go (k - 1) (y :: acc) ys
  go n [] xs

private def feedLoop (state : DecoderState) (bytes : List UInt8)
    (msgs : List ByteArray) (fuel : Nat) : Except FrameError (List ByteArray × DecoderState) :=
  match fuel with
  | 0 => .ok (msgs.reverse, { state with buffer := bytesOfList bytes })
  | fuel' + 1 =>
    match bytes with
    | [] => .ok (msgs.reverse, { state with buffer := ByteArray.empty })
    | flag :: rest =>
      if bytes.length < 5 then
        .ok (msgs.reverse, { state with buffer := bytesOfList bytes })
      else
        match rest with
        | b1 :: b2 :: b3 :: b4 :: afterHeader =>
          let len := b1.toNat * 16777216 + b2.toNat * 65536 +
            b3.toNat * 256 + b4.toNat
          if flag.toNat == 1 then
            .error .compressedUnsupported
          else if flag.toNat != 0 then
            .error (.reservedCompressedFlag flag)
          else if len > state.maxMessageSize then
            .error (.messageTooLarge len state.maxMessageSize)
          else if bytes.length < 5 + len then
            .ok (msgs.reverse, { state with buffer := bytesOfList bytes })
          else
            let (payload, remaining) := takeN len afterHeader
            feedLoop state remaining (bytesOfList payload :: msgs) fuel'
        | _ => .ok (msgs.reverse, { state with buffer := bytesOfList bytes })

/-- Append a DATA chunk and emit every complete message now available. -/
def feedChunk (state : DecoderState) (chunk : ByteArray) :
    Except FrameError (List ByteArray × DecoderState) :=
  let combined := state.buffer.toList ++ chunk.toList
  feedLoop state combined [] combined.length

/-- Finish the stream, reporting any leftover partial frame as truncated. -/
def finish (state : DecoderState) : Except FrameError Unit :=
  if state.buffer.size == 0 then .ok () else .error .truncatedFrame

end Grpc
