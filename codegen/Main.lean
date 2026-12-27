import Protobuf
import Codegen

open Codegen

def main : IO UInt32 := do
  let stdin ← IO.getStdin
  let stdout ← IO.getStdout
  let stderr ← IO.getStderr
  let input ← stdin.readBinToEnd
  let response := handleRequest input
  match Protobuf.encode response with
  | .ok bytes =>
      stdout.write bytes
      return 0
  | .error error =>
      stderr.putStrLn s!"protoc-gen-lean4-grpc: failed to serialize protobuf: {error}"
      return 1
