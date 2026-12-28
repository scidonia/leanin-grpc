import Lake
open Lake DSL

/-!
The `leanin-grpc` package: a gRPC client for Lean 4 on LeanIn. This root carries the pinned
dependency graph, the pure `Grpc` protocol core, and the compile-only smoke module.
-/

package «leanin-grpc» where
  version := v!"0.2.1"
  description := "A gRPC client for Lean 4 on LeanIn."
  keywords := #["grpc", "http/2", "client", "leanin"]
  license := "Apache-2.0"
  licenseFiles := #["LICENSE", "NOTICE"]
  fixedToolchain := true

/-- The shared HTTP package and its H2/TLS core. Pinned to the `v0.34.3` release tag;
`lake-manifest.json` records the commit the tag resolves to. -/
require http from git "https://github.com/scidonia/sc-http-lean.git" @ "v0.34.3"

/-- The LeanIn HTTP/2 and TLS client adapter, a package of `sc-http-lean`. It pins LeanIn
`v0.36.0` and `sc_tls` `v0.9.0` in turn; `lake-manifest.json` records all three commits. -/
require «transport-leanin» from git "https://github.com/scidonia/sc-http-lean.git" @ "v0.34.3" / "packages/transport-leanin"

/-- LeanIn, declared directly at the same tag `transport-leanin` requires. LeanIn's lakefile
requires its local `leanin-core` subpackage by path, so a direct pin resolves that path package
from this package's own LeanIn checkout in a clean tree instead of through the adapter's build
directory. -/
require leanin from git "https://github.com/scidonia/leanin" @ "v0.36.0"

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

private def grpcLeaninRootPresent : Bool :=
  run_io do
    return ← (__dir__ / "packages" / "client-leanin" / "GrpcLeanin.lean").pathExists

/-- The LeanIn gRPC client adapter modules. Submodules (the call, channel, body, error, and unary
modules, plus a later `GrpcLeanin/Stream.lean`) are discovered from `packages/client-leanin`; the
root `GrpcLeanin.lean` joins the build once present (reconfigure Lake once if its cached lakefile
configuration predates the file). -/
@[default_target]
lean_lib GrpcLeanin where
  srcDir := "packages/client-leanin"
  roots := #[`GrpcLeanin]
  globs := #[.submodules `GrpcLeanin] ++
    (if grpcLeaninRootPresent then #[.one `GrpcLeanin] else #[])

/-- The generated interop fixture modules: `helloworld.lean` (messages) and
`helloworldGrpc.lean` (the `Interop` client and streaming handles). The explicit roots pin the two
checked-in generated modules. -/
lean_lib InteropGenerated where
  srcDir := "tests/interop/generated"
  roots := #[`Interop.helloworld, `Interop.helloworldGrpc]

/-- The compile-only smoke module. It imports `Protobuf` and `TransportLeanin.Client` so a
plain `lake build` resolves and compiles the pinned dependency graph together with the smoke
module's use of their public symbols. -/
@[default_target]
lean_lib Smoke where
  srcDir := "tests/smoke"
  roots := #[`Smoke]

/-- The loopback client behavior check: one `PASS` or `FAIL` row per scenario over TLS ALPN h2
against the loopback fixtures. It is not a default target; the executable links libuv and OpenSSL
for LeanIn and the TLS bridge. -/
lean_exe «client-unary-check» where
  root := `Check
  srcDir := "tests/client-unary"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The loopback streaming client behavior check: one `PASS` or `FAIL` row per scenario over TLS
ALPN h2 against the loopback fixtures. It is not a default target; the executable links libuv and
OpenSSL for LeanIn and the TLS bridge. -/
lean_exe «client-streaming-check» where
  root := `StreamingCheck
  srcDir := "tests/client-streaming"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The loopback reset-mapping and GOAWAY behavior check: one `PASS` or `FAIL` row per scenario
over TLS ALPN h2 against the loopback fixture. It is not a default target; the executable links
libuv and OpenSSL for LeanIn and the TLS bridge. -/
lean_exe «reset-check» where
  root := `ResetCheck
  srcDir := "tests/reset"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The generated-client interop matrix: one `PASS` or `FAIL` row per row over TLS ALPN h2
against the loopback gRPC peer on one reused channel. It is not a default target; the executable
links libuv and OpenSSL for LeanIn and the TLS bridge. -/
lean_exe «interop-check» where
  root := `interop.Check
  srcDir := "tests"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]

/-- The loopback cleartext h2c client behavior check: one `PASS` or `FAIL` row per scenario over
cleartext HTTP/2 prior knowledge against the loopback gRPC peer. It is not a default target; the
executable links libuv and OpenSSL for LeanIn and the TLS bridge. -/
lean_exe «h2c-check» where
  root := `h2c.Check
  srcDir := "tests"
  moreLinkArgs := #["-luv", "-lssl", "-lcrypto"]
