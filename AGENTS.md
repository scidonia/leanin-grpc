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

- This root package carries the pinned dependency graph and a compile-only smoke module under
  `tests/smoke/`. There are no production Lean modules at the root yet.
- `nix develop "path:$PWD" -c lake build` builds the pinned dependencies and the `Smoke` module,
  which imports `Protobuf` and `TransportLeanin.Client` and checks public symbols from both.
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

## Dependencies

The package pins the following sources by git tag; `lake-manifest.json` records the commit each
tag resolves to, and `flake.lock` records the same commits as non-flake inputs:

- `sc-http-lean` `v0.33.0` (`55ecb905`), including its `transport-leanin` subpackage, which
  requires LeanIn `v0.34.1` (`8fd028ee`) and `sc_tls` `v0.9.0` (`d6496a88`).
- `Lean-zh/protobuf` `v0.4.0` (`406da52`), which requires `Lean-zh/binary` at its pinned
  revision (`c1adb738`).

The dependency sources are fetched from their git URLs by Lake; no sibling checkout is used. A
tag or revision change requires updating both files and re-running the build and smoke compile
above.
