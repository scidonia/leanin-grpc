import Lake
open Lake DSL

/-!
The `client-leanin` package view: the `GrpcLeanin` adapter over TransportLeanin.Client.

The root `leanin-grpc` package builds the same library directly from this directory; this manifest
exists for standalone package resolution and mirrors the library roots. The library discovers its
submodules and includes the root `GrpcLeanin.lean` once present.
-/

package «client-leanin» where
  version := v!"0.1.0"
  description := "The LeanIn gRPC client adapter over TransportLeanin.Client."
  keywords := #["grpc", "http/2", "client", "leanin"]
  license := "Apache-2.0"
  fixedToolchain := true

/-- The parent package carrying the pure `Grpc` protocol core. -/
require «leanin-grpc» from "../.."

/-- The shared HTTP package and its H2/TLS core, pinned to `v0.34.0`. -/
require http from git "https://github.com/scidonia/sc-http-lean.git" @ "v0.34.0"

/-- The LeanIn HTTP/2 and TLS client adapter. -/
require «transport-leanin» from git "https://github.com/scidonia/sc-http-lean.git" @ "v0.34.0" / "packages/transport-leanin"

/-- LeanIn, pinned to the same `v0.34.1` tag as the adapter. -/
require leanin from git "https://github.com/scidonia/leanin" @ "v0.34.1"

/-- The shared TLS session, pinned to the same `v0.9.0` tag as the adapter. -/
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git" @ "v0.9.0"

private def grpcLeaninRootPresent : Bool :=
  run_io do
    return ← (__dir__ / "GrpcLeanin.lean").pathExists

/-- The LeanIn gRPC client adapter modules. -/
@[default_target]
lean_lib GrpcLeanin where
  srcDir := "."
  roots := #[`GrpcLeanin]
  globs := #[.submodules `GrpcLeanin] ++
    (if grpcLeaninRootPresent then #[.one `GrpcLeanin] else #[])
