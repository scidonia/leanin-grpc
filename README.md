# leanin-grpc

A gRPC client for Lean 4 on LeanIn, running over TLS HTTP/2 with ALPN `h2`, with an explicit
cleartext h2c channel mode selected at channel creation.

Implemented status:

- `Grpc` — pure gRPC protocol core: status codes (0–16 plus unknown numeric preservation), ASCII
  and binary metadata with percent and base64 codecs, incremental message framing
  (`Grpc.encodeMessage` / `Grpc.feedChunk` / `Grpc.finish`), request head construction, response
  classification including trailers-only, `grpc-timeout` formatting/parsing, and transport-failure
  mapping. No `IO`, no transport adapter, no protobuf dependency.
- `GrpcLeanin` (`packages/client-leanin/`) — LeanIn client adapter over
  `TransportLeanin.Client`: channel, call abstraction, owner-lane rule, queue-backed request body
  source, deadlines/cancel, typed errors with typed HTTP/2 reset mapping, unary,
  server-streaming, client-streaming, and bidirectional calls, plus an explicit cleartext h2c
  channel mode (`ChannelSecurity`, `.tls` default, `.cleartext` for HTTP/2 prior knowledge).
- `codegen/` — `protoc-gen-lean4-grpc` plugin generating service-client modules for the
  `GrpcLeanin` surface, paired with `protoc-gen-lean4` message generation.
- `tests/peers/` — stdlib-only Go loopback gRPC and raw HTTP/2 peers, TLS with per-run
  certificates and a cleartext HTTP/2 prior-knowledge (h2c) mode, and offline Go tests.
- `tests/interop/` — checked-in generated helloworld-shaped client and the `interop-check` matrix
  (rows I1–I10) against the T0 gRPC peer over TLS HTTP/2 on one reused channel.
- `tests/h2c/` — loopback cleartext h2c behavior check (`h2c-check`, rows H1a, H1b, H2–H10,
  H11a, H11b, H12a, H12b) against the cleartext gRPC peer.
- `tests/core/`, `tests/client-unary/`, `tests/client-streaming/`, `tests/reset/`,
  `tests/codegen/`, `tests/smoke/` — pure vectors, loopback checks, typed reset checks, codegen
  fixtures/checks, and the compile-only smoke module.

## Pinned versions

The root `lake-manifest.json` and `flake.lock` materialize these pins, and
`codegen/lake-manifest.json` pins `Lean-zh/protobuf` `v0.4.0` for the generator package:

| Component | Version | Commit |
| --- | --- | --- |
| Lean | `v4.35.0` (`leanprover/lean4:v4.35.0`) | — |
| `sc-http-lean` | `v0.34.3` | `e51a749c06958cfa45f1b640d670bad9dcec1b6e` |
| `transport-leanin` (subpackage of `sc-http-lean`) | `v0.34.3` | `e51a749c06958cfa45f1b640d670bad9dcec1b6e` |
| `LeanIn` | `v0.36.0` | `02b5feb520ee03e2a33eef7cb38591c84be6e70a` |
| `sc_tls` | `v0.9.0` | `d6496a88f9a08288b9fb418a40144095175deb86` |
| `protobuf` (`Lean-zh/protobuf`) | `v0.4.0` | `406da521c0ebb47207be28e3d9ef738de95a4dd3` |
| `binary` (`Lean-zh/binary`) | pinned revision | `c1adb7380ea3a538cd800bc5974a1fa05d8b488e` |

The package version is `0.2.1` and the default user-agent is `leanin-grpc/0.2.1`.

A tag or revision change must update every manifest that resolves it
(`lake-manifest.json`, `flake.lock`, and `codegen/lake-manifest.json` when it resolves the
changed package), then rerun the build and checks below.

## Repository layout

- `Grpc/`, `Grpc.lean` — pure protocol core.
- `packages/client-leanin/` — `GrpcLeanin` client adapter.
- `codegen/` — `protoc-gen-lean4-grpc` Lake package (`codegen/lakefile.lean`,
  `codegen/lake-manifest.json`), generator sources, and vendored protobuf plugin protos.
- `tests/smoke/` — compile-only smoke module for the pinned dependency graph.
- `tests/core/` — pure core check (`tests/core/Check.lean`).
- `tests/peers/` — loopback gRPC and raw HTTP/2 peers (TLS and cleartext h2c), their contracts,
  and their Go tests.
- `tests/h2c/` — cleartext h2c loopback check and contract (`tests/h2c/h2c.contract.md`).
- `tests/client-unary/` — unary loopback check, shape check, and contract.
- `tests/client-streaming/` — streaming/bidi loopback check, shape check, and contract.
- `tests/reset/` — reset mapping loopback check, typed reset check, and contract.
- `tests/codegen/` — codegen fixtures, probes, fixture compile check, and `check.sh`.
- `tests/interop/` — proto, `generate.sh`, checked-in generated modules, `Check.lean`, and
  `interop.contract.md` (rows I1–I10 and the upstream #259 cross-check).
- `README.md`, `AGENTS.md`, `ROADMAP.md`, `THIRD_PARTY.md` — documentation and pins.

## Build and checks

Run all commands from the repository root. Every command brings its own environment through
`nix develop "path:$PWD"`, which exercises the exact tree at `$PWD` without an activated shell or
`direnv`; the dev shell provides Lean 4.35.0, `protoc`, Go, Python 3, `cc`, OpenSSL, and libuv.
Read-only `git diff --exit-code` checks are wrapped in the same flake shell.

### Build and smoke compile

```bash
nix develop "path:$PWD" -c lake build
```
Expected: exit 0 and `Build completed successfully (<N> jobs).`

```bash
nix develop "path:$PWD" -c lake env lean tests/smoke/Smoke.lean
```
Expected: exit 0, no output (compile-only).

### Pure core and shape checks

```bash
nix develop "path:$PWD" -c lake env lean --run tests/core/Check.lean
```
Expected: exit 0 and `grpc core checks passed`.

```bash
nix develop "path:$PWD" -c lake env lean tests/client-unary/ShapeCheck.lean
nix develop "path:$PWD" -c lake env lean tests/client-streaming/ShapeCheck.lean
```
Expected: exit 0 for each, no output (compile-only shape checks).

### Loopback checks (TLS ALPN `h2`)

```bash
nix develop "path:$PWD" -c bash -c 'lake build client-unary-check && lake exe client-unary-check'
```
Expected: exit 0 and `PASS U1` through `PASS U14`.

```bash
nix develop "path:$PWD" -c bash -c 'lake build client-streaming-check && lake exe client-streaming-check'
```
Expected: exit 0, `PASS ST1` through `PASS ST12` and `PASS RT1` through `PASS RT5`, with
`ST8 wantRead: none observed` and `RT5 wantRead: none observed` printed before `PASS ST8` /
`PASS RT5`.

```bash
nix develop "path:$PWD" -c bash -c 'lake build reset-check && lake exe reset-check'
```
Expected: exit 0 and `PASS R1` through `PASS R7`.

```bash
nix develop "path:$PWD" -c lake env lean --run tests/reset/TypedCheck.lean
```
Expected: exit 0 and `PASS T1` through `PASS T4`.

```bash
nix develop "path:$PWD" -c bash -c 'lake build interop-check && lake exe interop-check'
```
Expected: exit 0 and `PASS I1` through `PASS I10` (no `FAIL` rows).

### Loopback check (cleartext h2c)

```bash
nix develop "path:$PWD" -c bash -c 'lake build h2c-check && lake exe h2c-check'
```
Expected: exit 0 and `PASS H1a`, `PASS H1b`, `PASS H2` through `PASS H10`, `PASS H11a`,
`PASS H11b`, `PASS H12a`, and `PASS H12b` (no `FAIL` rows). Peer-backed rows start
`tests/peers/cmd/grpcpeer -cleartext -conn-log <per-row temp dir>/conn.jsonl` and speak HTTP/2
prior knowledge on loopback (`127.0.0.1` and `localhost` authorities); channel-creation and
scheme-refusal rows open no peer. The rows are specified in `tests/h2c/h2c.contract.md`.

### Offline peer tests

```bash
nix develop "path:$PWD" -c bash -c 'cd "$PWD/tests/peers" && GOPROXY=off GOSUMDB=off GOWORK=off GOTOOLCHAIN=local go test ./...'
```
Expected: exit 0 and `ok leanin-grpc/tests/peers`, `ok leanin-grpc/tests/peers/internal/h2`,
with `[no test files]` for the two command packages. This run includes the cleartext peer
contract (`TestCleartextPeerContract`, rows G1–G6 in `tests/peers/cleartext.contract.md`). The
focused command is:

```bash
nix develop "path:$PWD" -c bash -c 'cd "$PWD/tests/peers" && GOPROXY=off GOSUMDB=off GOWORK=off GOTOOLCHAIN=local go test -run "^TestCleartext" -v ./...'
```
Expected: exit 0 with `--- PASS: TestCleartextPeerContract` and `PASS` for subtests `G1` through
`G6`.

### Codegen package and regression checks

```bash
nix develop "path:$PWD" -c bash -c 'cd "$PWD/codegen" && lake build protoc-gen-lean4-grpc'
```
Expected: exit 0 and `Build completed successfully (<N> jobs).`

```bash
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/codegen/check.sh all'
```
Expected: exit 0 and `PASS build`, `PASS determinism`, `PASS surface`, `PASS compile`,
`PASS errors`.

```bash
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/interop/generate.sh --check'
```
Expected: exit 0 and `PASS interop-generate` (checked-in generated modules match regeneration,
with no timestamp, absolute path, missing, or extra files).

## Reproducible examples

### Run the generated-client interop matrix

```bash
nix develop "path:$PWD" -c bash -c 'lake build interop-check && lake exe interop-check'
```
This starts the T0 gRPC peer once (`tests/peers/cmd/grpcpeer` with a per-run certificate
directory), creates one `GrpcLeanin.Channel` with `maxConnections := 1`, and drives the generated
`InteropClient` through all four RPC shapes plus metadata echo, non-OK status with details,
trailers-only, deadline with injected manual time, and cancel with sibling isolation. The matrix
rows and the upstream #259 cross-check outcome are recorded in
[`tests/interop/interop.contract.md`](tests/interop/interop.contract.md): rows I1–I10, and the
cross-check of `transport-leanin-https-h2-streaming-contract` on `sc-http-lean` v0.34.0 (ST1–ST12
and RT1–RT5 green, `.wantRead` none observed; the upstream C-peer executable was not invoked and
no production TLS fix is claimed).

### Create an explicit cleartext h2c channel

A channel is cleartext only when `.cleartext` is set on `ChannelConfig`; the default
`security` is `.tls`, and a `.tls` channel never falls back to cleartext. A cleartext channel
speaks HTTP/2 prior knowledge (h2c, not HTTP/1.1 Upgrade) with no TLS configuration or
certificates and accepts bare `host:port` authorities such as `localhost:4317` or
`127.0.0.1:4317`. Use it only for trusted or loopback endpoints; TLS (`.tls`, the default)
remains the path for remote servers.

```lean
import GrpcLeanin

-- Channel configuration fragment; omitting `security` keeps the `.tls` default.
-- e, clock, and controls are the caller's LeanIn executor, clock, and TransportLeanin controls.
let config : GrpcLeanin.ChannelConfig := {
  authority := "127.0.0.1:4317",
  security := GrpcLeanin.ChannelSecurity.cleartext
}
-- Channel.new e config clock controls : IO (Except GrpcLeanin.Error GrpcLeanin.Channel).
-- On the channel's owner lane, GrpcLeanin.unary performs the OTLP Export unary call:
let result : LeanIn.Task.Async (Except GrpcLeanin.Error GrpcLeanin.UnaryResult) :=
  GrpcLeanin.unary channel
    "/opentelemetry.proto.collector.traces.v1.TraceService/Export"
    payload {}
-- On success result.payload holds the unframed protobuf response payload; a single
-- zero-byte response message yields an empty payload. Errors are typed GrpcLeanin.Error
-- values (including non-OK status and trailers-only classification).
```

The `scheme` of `Grpc.RequestSpec` and of the request URL follows the channel security (`https`
for `.tls`, `http` for `.cleartext`), and `GrpcLeanin.Channel.openStream` refuses a request whose
URL scheme does not match the channel's security with a typed protocol error before transport.
`h2c` streaming parity is not part of this release; the cleartext channel is exercised for unary
calls by `h2c-check` and `TestCleartextPeerContract`.

### Regenerate and verify the interop stubs

```bash
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/interop/generate.sh'
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/interop/generate.sh --check'
```
The first command runs `protoc` with `protoc-gen-lean4` and `protoc-gen-lean4-grpc` and writes
`tests/interop/generated/Interop/{helloworld,helloworldGrpc}.lean` only after generation
succeeds; the second prints `PASS interop-generate`. To confirm the regeneration left the
checked-in tree unchanged:

```bash
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && git diff --exit-code -- tests/interop/generated'
```
Expected: exit 0, no output.

### Regenerate and verify the codegen fixtures

```bash
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && codegen/generate.sh --out tests/codegen/fixtures'
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/codegen/check.sh all'
nix develop "path:$PWD" -c bash -c 'cd "$PWD" && git diff --exit-code -- tests/codegen/fixtures'
```
Expected: the regeneration is silent and exits 0, `check.sh all` prints the five `PASS` rows
listed above, and the combined `git diff --exit-code` exits 0 with no diff. See
`codegen/README.md` for generated naming and surface details.

### Confirm no receive-window defaults are asserted

```bash
nix develop "path:$PWD" -c bash -c '! grep -RniE "65535|65536|WINDOW_UPDATE|window size" tests/interop/Check.lean tests/interop/generated'
```
Expected: exit 0, no output (the negated grep succeeds only when no pattern matches; the matrix
leaves receive-window, limit, and chunk-size defaults untouched).

## Loopback and offline notes

- All peer traffic binds or connects to `127.0.0.1` on ephemeral ports; no public network service
  is reached.
- TLS certificates are generated per run into a temporary directory; the sc-http-lean test
  certificates are not reused.
- The cleartext peer used by `h2c-check` and `TestCleartextPeerContract` serves HTTP/2 prior
  knowledge on loopback with no TLS certificates and can write a JSONL connection log for
  reuse assertions.
- The T0 peer is stdlib-only Go (`net/http` HTTP/2 + TLS), with no `grpc-go` or `grpcio`
  dependency; its tests run with `GOPROXY=off`, `GOSUMDB=off`, `GOWORK=off`, and
  `GOTOOLCHAIN=local`.
- Deadline behavior uses the injected manual `CallTime`, and tests assert no wall-clock elapsed
  time; no receive-window defaults or raw frame cadence are hardcoded.
- The toolchain comes from the flake with `path:$PWD`; no activated shell or `direnv` is required.

## License

Apache License 2.0. Copyright 2026 Scidonia Limited. See `LICENSE` and `NOTICE`;
`THIRD_PARTY.md` records dependency licenses and reference-only prior art.
