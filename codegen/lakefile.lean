import Lake
open Lake DSL

package «protoc-gen-lean4-grpc» where
  version := v!"0.1.0"
  description := "protoc plugin generating Lean gRPC service modules."
  license := "Apache-2.0"
  fixedToolchain := true

/-- Protobuf wire encoding and generated message support, pinned to the `v0.4.0`
release tag, the same revision the root package uses. -/
require protobuf from git "https://github.com/Lean-zh/protobuf.git" @ "v0.4.0"

lean_lib Codegen where
  roots := #[`Codegen]

lean_exe «protoc-gen-lean4-grpc» where
  root := `Main
