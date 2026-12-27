import Lake
open Lake DSL

/-!
The `leanin-grpc` package: a gRPC client for Lean 4 on LeanIn. This root carries the pinned
dependency graph, the pure `Grpc` protocol core, and the compile-only smoke module.
-/

package «leanin-grpc» where
  version := v!"0.1.0"
  description := "A gRPC client for Lean 4 on LeanIn."
  keywords := #["grpc", "http/2", "client", "leanin"]
  license := "Apache-2.0"
  licenseFiles := #["LICENSE", "NOTICE"]
  fixedToolchain := true

/-- The shared HTTP package and its H2/TLS core. Pinned to the `v0.33.0` release tag;
`lake-manifest.json` records the commit the tag resolves to. -/
require http from git "https://github.com/scidonia/sc-http-lean.git" @ "v0.33.0"

/-- The LeanIn HTTP/2 and TLS client adapter, a package of `sc-http-lean`. It pins LeanIn
`v0.34.1` and `sc_tls` `v0.9.0` in turn; `lake-manifest.json` records all three commits. -/
require «transport-leanin» from git "https://github.com/scidonia/sc-http-lean.git" @ "v0.33.0" / "packages/transport-leanin"

/-- LeanIn, declared directly at the same tag `transport-leanin` requires. LeanIn's lakefile
requires its local `leanin-core` subpackage by path, so a direct pin resolves that path package
from this package's own LeanIn checkout in a clean tree instead of through the adapter's build
directory. -/
require leanin from git "https://github.com/scidonia/leanin" @ "v0.34.1"

/-- Protobuf wire encoding and generated message support, pinned to the `v0.4.0` release tag.
It requires `Lean-zh/binary`, materialized from its own pinned revision. -/
require protobuf from git "https://github.com/Lean-zh/protobuf.git" @ "v0.4.0"

/-- The shared TLS session `transport-leanin` requires, pinned directly at the same `v0.9.0` tag
so its commit and input revision are recorded at the root of the manifest. -/
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git" @ "v0.9.0"

/-- The pure gRPC protocol core: status, metadata, framing, request head, response
classification, and transport-failure mapping. -/
@[default_target]
lean_lib Grpc where
  roots := #[`Grpc]

/-- The compile-only smoke module. It imports `Protobuf` and `TransportLeanin.Client` so a
plain `lake build` resolves and compiles the pinned dependency graph together with the smoke
module's use of their public symbols. -/
@[default_target]
lean_lib Smoke where
  srcDir := "tests/smoke"
  roots := #[`Smoke]
