# Repository instructions

## Toolchain

`lean-toolchain` pins `leanprover/lean4:v4.35.0`. The flake builds that exact release and
provides it in the dev shell. Run every command that needs Lean or Lake through the flake:

```bash
nix develop "path:$PWD" -c lake build
```

`path:$PWD` names the flake source explicitly, so an uncommitted tree is exercised. Never depend
on an activated shell or `direnv`: each command brings its own environment. Where the flake
cannot be built, run the same command with the toolchain `lean-toolchain` names and say which of
the two ran.

The dev shell provides Lean 4.35.0, `protoc`, Go, Python 3, `cc`, the OpenSSL and libuv headers
and libraries, `pkg-config`, and the treefmt wrapper.

## Build and checks

- The root package carries the pinned dependency graph, the pure `Grpc` protocol core (no `IO`,
  no transport adapter, no protobuf dependency), the `GrpcLeanin` adapter over
  `TransportLeanin.Client` (`packages/client-leanin/`), the compile-only `Smoke` module, and the
  checked-in generated interop modules (`InteropGenerated`). The root `lakefile.lean` targets are
  `Grpc`, `GrpcLeanin`, and `Smoke` as default targets, plus `InteropGenerated`, `client-unary-check`,
  `client-streaming-check`, `reset-check`, `interop-check`, and `h2c-check`.
- `nix develop "path:$PWD" -c lake build` builds the pinned dependencies, the default libraries,
  and the `Smoke` module, which imports `Protobuf` and `TransportLeanin.Client` and checks public
  symbols from both.
- The smoke file compiles on its own once the build has materialized the dependency oleans:

  ```bash
  nix develop "path:$PWD" -c lake env lean tests/smoke/Smoke.lean
  ```

- `tests/smoke/Smoke.lean` is compile-only: it asserts no behavior and runs no code. It is an
  ordinary (non-`module`) file because `Protobuf` is a module file while
  `TransportLeanin.Client` is an ordinary file, and only an ordinary file can import both.
- LeanIn's interpreter externs live in its built `libleanin_LeanIn.so`. After `lake build`
  produces it, the dev shell's `lean` entry loads that library for a plain
  `lake env lean <file>` elaboration; an explicit `--load-dynlib` flag still works.

Pure checks, shape checks, and loopback checks (all from the repository root):

```bash
# Pure gRPC core vectors; prints "grpc core checks passed".
nix develop "path:$PWD" -c lake env lean --run tests/core/Check.lean

# Compile-only shape checks of the exported client surfaces.
nix develop "path:$PWD" -c lake env lean tests/client-unary/ShapeCheck.lean
nix develop "path:$PWD" -c lake env lean tests/client-streaming/ShapeCheck.lean

# Loopback behavior checks over TLS ALPN h2 that print PASS/FAIL rows.
nix develop "path:$PWD" -c bash -c 'lake build client-unary-check && lake exe client-unary-check'
nix develop "path:$PWD" -c bash -c 'lake build client-streaming-check && lake exe client-streaming-check'
nix develop "path:$PWD" -c bash -c 'lake build reset-check && lake exe reset-check'
nix develop "path:$PWD" -c bash -c 'lake build interop-check && lake exe interop-check'

# Loopback cleartext h2c check; prints PASS H1a, H1b, H2..H10, H11a, H11b, H12a, H12b.
nix develop "path:$PWD" -c bash -c 'lake build h2c-check && lake exe h2c-check'

# Typed reset mapping vectors; prints PASS T1..T4.
nix develop "path:$PWD" -c lake env lean --run tests/reset/TypedCheck.lean

# Loopback peers' own Go tests, offline with no module downloads.
nix develop "path:$PWD" -c bash -c 'cd "$PWD/tests/peers" && GOPROXY=off GOSUMDB=off GOWORK=off GOTOOLCHAIN=local go test ./...'

# Focused loopback cleartext Go peer contract; prints PASS G1..G6.
nix develop "path:$PWD" -c bash -c 'cd "$PWD/tests/peers" && GOPROXY=off GOSUMDB=off GOWORK=off GOTOOLCHAIN=local go test -run "^TestCleartext" -v ./...'
```

`interop-check` drives the generated helloworld-shaped client against the loopback gRPC peer on
one reused channel (`maxConnections := 1`) over TLS HTTP/2 and prints `PASS I1` … `PASS I10`;
its rows and the upstream #259 cross-check are recorded in `tests/interop/interop.contract.md`.

## Codegen and regeneration

`codegen/` is a self-contained Lake package (`codegen/lakefile.lean`,
`codegen/lake-manifest.json`) that builds `protoc-gen-lean4-grpc`; see `codegen/README.md` for
naming and generated surface details. From the repository root:

```bash
# Build the service-stub protoc plugin.
nix develop "path:$PWD" -c bash -c 'cd "$PWD/codegen" && lake build protoc-gen-lean4-grpc'

# Codegen fixture checks: prints PASS build, determinism, surface, compile, errors.
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/codegen/check.sh all'

# Regenerate codegen fixtures, then confirm the checked-in tree is unchanged.
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && codegen/generate.sh --out tests/codegen/fixtures'
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && git diff --exit-code -- tests/codegen/fixtures'

# Regenerate the checked-in interop stubs and check determinism;
# --check prints "PASS interop-generate".
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/interop/generate.sh'
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/interop/generate.sh --check'
```

## Dependencies

The package pins the following sources by git tag; `lake-manifest.json` records the commit each
tag resolves to, and `flake.lock` records the same commits as non-flake inputs:

- `sc-http-lean` `v0.34.2` (`705c54b8b8ded60cf364067d30e15096d7cffcb0`), including its
  `transport-leanin` subpackage at the same tag and commit, which requires LeanIn `v0.35.0`
  (`919801f4aae2acb81992d727fce05d5dc84fe33e`) and `sc_tls` `v0.9.0` (`d6496a88`).
- `Lean-zh/protobuf` `v0.4.0` (`406da52`), which requires `Lean-zh/binary` at its pinned
  revision (`c1adb738`).

The root and `packages/client-leanin` package versions are `0.2.0`; the default user-agent is
`leanin-grpc/0.2.0`.

`codegen/lake-manifest.json` pins `Lean-zh/protobuf` `v0.4.0`
(`406da521c0ebb47207be28e3d9ef738de95a4dd3`) for the generator package. Root
`lake-manifest.json`, `flake.lock`, and `codegen/lake-manifest.json` are the materialized pins:
a tag or revision change must update every manifest that resolves it, then rerun the build, the
smoke compile, and the checks above. The dependency sources are fetched from their git URLs by
Lake; no sibling checkout is used.
