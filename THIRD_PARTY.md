# Third-party software

This package depends on the following Lean packages, fetched by Lake at the pinned git
revisions recorded in `lake-manifest.json`, `flake.lock`, and (for the generator package)
`codegen/lake-manifest.json`. No third-party Lean or Go source is vendored in this repository.
The `codegen/` package carries byte-identical copies of
`google/protobuf/compiler/plugin.proto` and `google/protobuf/descriptor.proto` from the pinned
`Lean-zh/protobuf` `v0.4.0` source for the plugin protocol.

## Lean dependencies

| Package | Upstream | Version | Commit | License |
| --- | --- | --- | --- | --- |
| `sc-http-lean` | <https://github.com/scidonia/sc-http-lean> | `v0.34.2` | `705c54b8b8ded60cf364067d30e15096d7cffcb0` | Apache License 2.0 |
| `transport-leanin` (subpackage of `sc-http-lean`) | <https://github.com/scidonia/sc-http-lean/tree/v0.34.2/packages/transport-leanin> | `v0.34.2` | `705c54b8b8ded60cf364067d30e15096d7cffcb0` | Apache License 2.0 |
| `leanin` | <https://github.com/scidonia/leanin> | `v0.35.0` | `919801f4aae2acb81992d727fce05d5dc84fe33e` | Apache License 2.0 |
| `sc_tls` | <https://github.com/scidonia/sc-tls-lean> | `v0.9.0` | `d6496a88f9a08288b9fb418a40144095175deb86` | Apache License 2.0 |
| `protobuf` (Lean-zh/protobuf) | <https://github.com/Lean-zh/protobuf> | `v0.4.0` | `406da521c0ebb47207be28e3d9ef738de95a4dd3` | MIT |
| `binary` (Lean-zh/binary) | <https://github.com/Lean-zh/binary> | pinned git revision | `c1adb7380ea3a538cd800bc5974a1fa05d8b488e` | MIT |

`transport-leanin` requires `leanin` and `sc_tls` transitively; `protobuf` requires `binary`
transitively. The generator package's `codegen/lake-manifest.json` pins `protobuf` at `v0.4.0`
(`406da521c0ebb47207be28e3d9ef738de95a4dd3`). Each upstream package carries its own license text
in its source tree.

## Reference-only prior art

- Project: `lean-grpc`
- Copyright: © 2026, Riley Betts Ltd (rileybetts.ai)
- Upstream: <https://github.com/RileyBetts/lean-grpc>
- License: Apache License 2.0

`RileyBetts/lean-grpc` is prior art for the gRPC mapping, status and interop vectors, and
generated stub shape. It is not a Lake dependency of this package, and no files from it are
adapted or copied at this stage.
