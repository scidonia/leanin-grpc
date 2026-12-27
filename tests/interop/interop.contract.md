# Generated client interop behavior rows

The executable `interop-check` (`tests/interop/Check.lean`) runs rows I1–I10 against the loopback
T0 gRPC peer and prints one line per row:

```
PASS <id>
FAIL <id>: <detail>
```

The exit status is nonzero if any row reports `FAIL` or if a setup step cannot reach its row.
Rows I1–I10 drive the generated helloworld-shaped client (`InteropClient` from
`tests/interop/generated`) over the public `GrpcLeanin` channel, call, streaming, and error
surfaces.

## Fixture and single-channel setup

- **gRPC peer.** The T0 peer `tests/peers/cmd/grpcpeer` is started once as a child process with
  `-cert-dir <per-run temp dir>` under the offline Go environment (`GOPROXY=off`, `GOSUMDB=off`,
  `GOWORK=off`, `GOTOOLCHAIN=local`) from the repository root. It serves the method paths
  `/leanin.grpc.test.Interop/Unary`, `/ServerStream`, `/ClientStream`, and `/BidiEcho` and honors
  the `x-grpc-test-*` triggers and `x-echo-*` metadata echoes.
- **Loopback only.** Every socket binds or connects to `127.0.0.1`. No external network, public
  clock, or model is reached; watchdogs only bound setup hangs, and deadline behavior uses the
  injected manual `CallTime`, never wall-clock elapsed time.
- **One channel for all rows.** The check creates one `GrpcLeanin.Channel` with `ChannelConfig`
  setting `authority` to the peer address, `tls := { verification := { caFile := some peer.ca } }`
  with the per-run CA, and `maxConnections := 1` only. Receive-window size, stream/connection
  limits, and chunk-size fields are left at their defaults. One executor/worker lane drives the
  calls. All rows run on that same channel; the check closes the channel and peer at the end.

## Proto and module mapping

- **Proto.** `tests/interop/proto/helloworld.proto` declares package `leanin.grpc.test`, service
  `Interop` with `Unary`, `ServerStream`, `ClientStream`, and `BidiEcho`, message
  `HelloRequest { string name = 1; }`, and message `HelloReply { string message = 1; }`. The
  generated method paths match the T0 peer path constants in `tests/peers/grpcpeer.go`.
- **Generated modules.** `tests/interop/generate.sh` runs `protoc` with prefix `Interop` and
  writes checked-in modules under `tests/interop/generated`:
  `Interop/helloworld.lean` (module `«Interop».«helloworld»`) and
  `Interop/helloworldGrpc.lean` (module `«Interop».«helloworldGrpc»`). The service namespace is
  `«leanin».«grpc».«test»` with `«HelloRequest»`, `«HelloReply»`, `«InteropClient»`, methods
  `«Unary»`, `«ServerStream»`, `«ClientStream»`, `«BidiEcho»`, and handles
  `«ServerStreamStream»`, `«ClientStreamSender»`, and `«BidiEchoCall»`.
- **Echo shape.** `HelloRequest.name` and `HelloReply.message` are both field number 1,
  length-delimited strings, so the T0 peer's raw unary, server-streaming, and bidi payload echo
  decodes as `HelloReply` with `message` equal to the sent `name`.
- **Client-streaming concatenation.** The T0 `handleClientStream` concatenates the raw payloads
  of all request messages into one reply payload rather than re-encoding protobuf. Sending
  `HelloRequest{name := "first"}` then `HelloRequest{name := "second"}` produces two field-1
  records; singular-field decode takes the last value, so the observed reply is
  `HelloReply{message := "second"}`. Row I3 asserts this concatenation/last-singular-field
  outcome.

## Rows

### I1 — Unary echo on the generated client

- **Actor.** A repository caller invoking `lake exe interop-check`, driving the generated
  `«InteropClient»` over the single loopback channel.
- **Boundary.** `«InteropClient».«Unary»` on `/leanin.grpc.test.Interop/Unary` with
  `HelloRequest{name := "unary-hello"}`.
- **Outcome.** Returns `HelloReply{message := "unary-hello"}` with no error.
- **Row behavior.** `PASS I1` when the decoded reply message equals `"unary-hello"` and the call
  succeeds; `FAIL I1: <detail>` otherwise.
- **Why.** The generated unary method must encode the request, call the peer path, and decode the
  echoed reply.

### I2 — Server-streaming echo and terminal metadata

- **Actor.** A repository caller invoking `lake exe interop-check`, driving the generated
  `«InteropClient»` over the single loopback channel.
- **Boundary.** `«InteropClient».«ServerStream»` on `/leanin.grpc.test.Interop/ServerStream`
  with `HelloRequest{name := "stream-hello"}` and metadata `x-grpc-test-count: 3`.
- **Outcome.** Three decoded `HelloReply{message := "stream-hello"}` messages, then `none`;
  terminal `Grpc.ResponseInfo` has status `.ok` and `trailersOnly = false`.
- **Row behavior.** `PASS I2` when all three messages decode exactly, the stream ends, and the
  terminal status and trailers-only flag match; `FAIL I2: <detail>` otherwise.
- **Why.** The generated server-streaming handle must deliver every message in order and expose
  the terminal response info.

### I3 — Client-streaming concatenation and last-singular-field reply

- **Actor.** A repository caller invoking `lake exe interop-check`, driving the generated
  `«InteropClient»` over the single loopback channel.
- **Boundary.** `«InteropClient».«ClientStream»` on `/leanin.grpc.test.Interop/ClientStream`:
  send `HelloRequest{name := "first"}`, send `HelloRequest{name := "second"}`, `closeSend`, then
  `reply`.
- **Outcome.** Reply is `HelloReply{message := "second"}`, matching the T0 peer's raw payload
  concatenation and Protobuf last-singular-field decode.
- **Row behavior.** `PASS I3` when the decoded reply message equals `"second"`; `FAIL I3: <detail>`
  otherwise.
- **Why.** The generated client-streaming handle must frame multiple requests, half-close, and
  decode the single reply.

### I4 — Bidirectional interleaved echo and half-close

- **Actor.** A repository caller invoking `lake exe interop-check`, driving the generated
  `«InteropClient»` over the single loopback channel.
- **Boundary.** `«InteropClient».«BidiEcho»` on `/leanin.grpc.test.Interop/BidiEcho`: send
  `"one"`, receive `"one"` before `closeSend`, send `"two"`, receive `"two"`, `closeSend`,
  receive `none`, then `terminal`.
- **Outcome.** Exact interleaved echoes, end of receive stream, and terminal status `.ok` with
  `trailersOnly = false`.
- **Row behavior.** `PASS I4` when both echoes interleave exactly, the receive stream ends after
  half-close, and the terminal status matches; `FAIL I4: <detail>` otherwise.
- **Why.** The generated bidi call must interleave sends and receives on one stream and honor
  half-close.

### I5 — Connection reuse across generated methods

- **Actor.** A repository caller invoking `lake exe interop-check`, driving the generated
  `«InteropClient»` over the single channel with `maxConnections := 1`.
- **Boundary.** One open `«BidiEcho»` stream anchored with `"anchor"` kept open while generated
  unary, server-stream (`x-grpc-test-count: 1`), client-stream, and a second bidi exchange
  complete on the same channel.
- **Outcome.** All exchanges succeed on the single channel without opening another connection.
- **Row behavior.** `PASS I5` when every concurrent and sequential exchange completes with its
  exact echo and OK status while the anchor stream stays open; `FAIL I5: <detail>` otherwise.
- **Why.** All four generated RPC shapes must share one reused TLS HTTP/2 connection.

### I6 — Metadata echo in response headers and trailers

- **Actor.** A repository caller invoking `lake exe interop-check`, driving the generated
  `«InteropClient»` over the single loopback channel.
- **Boundary.** `«InteropClient».«ServerStream»` with `x-grpc-test-count: 1` and metadata
  `x-echo-foo: "bar"` and `x-echo-trace-bin` raw binary `[0,1,2,3]`.
- **Outcome.** Terminal `ResponseInfo.headers` and `ResponseInfo.trailers` each decode
  `x-echo-foo` ASCII `"bar"` and `x-echo-trace-bin` binary `[0,1,2,3]`; status `.ok`.
- **Row behavior.** `PASS I6` when both metadata entries decode in both header and trailer maps
  and the status is OK; `FAIL I6: <detail>` otherwise.
- **Why.** The generated call must carry metadata through and surface echoed ASCII and binary
  metadata in both response sections.

### I7 — Non-OK status with message, details, and metadata

- **Actor.** A repository caller invoking `lake exe interop-check`, driving the generated
  `«InteropClient»` over the single loopback channel.
- **Boundary.** `«InteropClient».«Unary»` with metadata `x-grpc-test-status: 5`,
  `x-grpc-test-message: not%20found`, `x-grpc-test-status-details-bin` raw binary bytes, and
  `x-echo-k: v`.
- **Outcome.** Typed `Error.status` with code `.notFound`, message `"not found"`, details bytes
  equal to the sent binary bytes, `trailersOnly = false`, headers and trailers each echo
  `x-echo-k: v`, and cause `.status`.
- **Row behavior.** `PASS I7` when every typed status field, details byte equality, trailers-only
  flag, metadata echo, and cause match; `FAIL I7: <detail>` otherwise.
- **Why.** Non-OK status must map to the typed error with details and metadata preserved, never
  prose parsing.

### I8 — Trailers-only status in initial headers

- **Actor.** A repository caller invoking `lake exe interop-check`, driving the generated
  `«InteropClient»` over the single loopback channel.
- **Boundary.** `«InteropClient».«Unary»` with metadata `x-grpc-test-trailers-only: 1`,
  `x-grpc-test-status: 3`, `x-grpc-test-message: bad`, and `x-echo-note: present`.
- **Outcome.** Typed `Error.status` with code `.invalidArgument`, message `"bad"`,
  `trailersOnly = true`, empty trailers, headers containing `x-echo-note: present` and no
  reserved `grpc-status` metadata; no message delivered.
- **Row behavior.** `PASS I8` when the typed error carries the trailers-only classification,
  empty trailers, echoed non-reserved header, absence of reserved `grpc-status` metadata, and no
  delivered message; `FAIL I8: <detail>` otherwise.
- **Why.** Trailers-only status lives in the initial headers and must classify without treating
  the response as a missing-status body failure.

### I9 — Deadline scope with injected manual time

- **Actor.** A repository caller invoking `lake exe interop-check`, driving the generated
  `«InteropClient»` over the single loopback channel.
- **Boundary.** `«InteropClient».«Unary»` with `x-grpc-test-delay-ms: 5000`,
  `timeout? := some { nanoseconds := 1000000000 }`, and
  `time? := some (CallTime.manual (pure 0) (fun _ => pure ()))`, followed by a sibling generated
  unary on the same channel.
- **Outcome.** The delayed target fails with typed `Error.status`, code `.deadlineExceeded`,
  cause `.deadline`; the sibling succeeds with its exact echo; no wall-clock assertion is read.
- **Row behavior.** `PASS I9` when the deadline is delivered through the injected clock, the
  target carries the exact code and cause, and the sibling echoes exactly; `FAIL I9: <detail>`
  otherwise.
- **Why.** Deadline expiry must be driven by the injectable call clock and remain scoped to one
  call without poisoning a sibling.

### I10 — Cancel scope, late send, and sibling isolation

- **Actor.** A repository caller invoking `lake exe interop-check`, driving the generated
  `«InteropClient»` over the single loopback channel.
- **Boundary.** `«InteropClient».«BidiEcho»` with `x-grpc-test-delay-ms: 5000`, send `"cancel"`,
  then `«BidiEchoCall».cancel`; then `receiveNext`, `terminal`, a late `send`, and a sibling
  generated unary on the same channel.
- **Outcome.** Cancel returns ok; `receiveNext` and `terminal` fail with typed `Error.status`
  code `.cancelled` and cause `.cancelled`; the late send is a typed refusal
  (`.failedPrecondition` or `.cancelled`); the sibling unary echoes exactly.
- **Row behavior.** `PASS I10` when cancellation is typed, both subsequent receives fail with the
  exact code and cause, the late send is refused with one of the allowed typed codes, and the
  sibling echoes exactly; `FAIL I10: <detail>` otherwise.
- **Why.** Cancellation must be typed, scoped to one generated call, and drop late sends without
  poisoning siblings on the same channel.

## Receive-window and frame-cadence note

No row hardcodes receive-window defaults or asserts frame cadence. Payloads are short strings and
binary details bytes unrelated to 65,535/65,536; no row asserts a window size, per-frame
`WINDOW_UPDATE` cadence, or frame budget, and the executable does not inspect raw frames.

## Upstream #259 HTTPS bidi cross-check

- **Upstream contract:** `transport-leanin-https-h2-streaming-contract`
  (`packages/transport-leanin/check/HttpsH2StreamingContract.lean` in sc-http-lean).
- **Pin checked:** sc-http-lean `v0.34.0`, commit
  `cff057467fd38cd71c49d1e35ba64775f06e69f1`, annotated tag object
  `36a95c352a0d5c19518328e58532bf207a6c1f06`.
- **Command run:**
  `nix develop "path:$PWD" -c bash -c 'lake build client-streaming-check && lake exe client-streaming-check'`
  in this repository on the `v0.34.0` pin, against the base revision
  `18885520fb112b9cb7c908e0930c06d79df07bb6` extracted to a throwaway directory with the built
  `.lake` cache symlinked in.
- **Observed result:** exit status 0; every row printed `PASS`:
  `ST1`, `ST2`, `ST3`, `ST4`, `ST5`, `ST6`, `ST7`, `ST8`, `ST9`, `ST10`, `ST11`, `ST12`,
  `RT1`, `RT2`, `RT3`, `RT4`, `RT5`. The HTTPS bidi rows printed `ST8 wantRead: none observed`
  and `RT5 wantRead: none observed`; no `.wantRead`-during-write failure was observed.
- **Rerun at the final-tree revision:** the same command was rerun at HEAD
  `d0334339dc6ca6fd9a82eaeb38cac8a3f301a688` with the uncommitted Slice 2 documentation changes
  present in the working tree (`M AGENTS.md`, `M ROADMAP.md`, `M THIRD_PARTY.md`, `?? README.md`);
  exit status 0, `PASS ST1` through `PASS ST12` and `PASS RT1` through `PASS RT5`, with
  `ST8 wantRead: none observed` before `PASS ST8` and `RT5 wantRead: none observed` before
  `PASS RT5`; same outcome.
- **Limit:** this is the local project check over loopback TLS ALPN `h2`; the upstream C-peer
  contract executable itself was not invoked for this cross-check.

## Base observation (new surface)

The generated-client interop executable is a new external surface at the base revision
`18885520fb112b9cb7c908e0930c06d79df07bb6` (clean working tree). No pre-fix assertion red is
available because the intended boundary is absent under any name; the base observation below
establishes the absence and the detector's validity on the same detectors.

The base revision was extracted with
`git archive 18885520fb112b9cb7c908e0930c06d79df07bb6 | tar -x -C <tmp>` outside the repository,
with the built dependency cache symlinked as `<tmp>/.lake`, and all commands below ran from
`<tmp>` through `nix develop "path:<tmp>" -c ...`.

### Absence evidence

- `test ! -e tests/interop` — exit status 0 (`tests/interop` does not exist).
- `test ! -e README.md` — exit status 0 (`README.md` does not exist).
- `grep -nE 'interop-check|InteropGenerated' lakefile.lean` — no matches, exit status 1. The
  root `lakefile.lean` at base defines only `Grpc`, `GrpcLeanin`, `Smoke`, `client-unary-check`,
  `client-streaming-check`, and `reset-check`.
- `nix develop "path:<tmp>" -c lake build interop-check` — exit status 1, output ends with:
  `error: unknown target \`interop-check\``. No `PASS I#` line can be produced.

### Detector-validity control

- `nix develop "path:<tmp>" -c lake build client-unary-check` — exit status 0,
  `Build completed successfully (462 jobs).` The same Lake target resolution that refused
  `interop-check` builds an existing executable target on the same base revision.
- The file-presence detector is likewise green on existing test directories on the same base
  (for example `tests/client-unary` and `tests/client-streaming` exist and contain their check
  executables), so the absence of `tests/interop` and `README.md` is not a broken lookup.

### Equivalent-exposure check

- `tests/client-unary/Check.lean` and `tests/client-streaming/StreamingCheck.lean` drive the
  hand-written `GrpcLeanin` API (`GrpcLeanin.unary`, `ServerStream`, `ClientStream`, `BidiCall`)
  against the T0 peer paths `/leanin.grpc.test.Interop/Unary`, `/ServerStream`, `/ClientStream`,
  and `/BidiEcho`; they do not use a generated client.
- `tests/codegen/FixtureCheck.lean` is compile-only: it names the generated
  `CodegenFixture` types with `#check`/`example` and runs nothing against a peer.
- No checked-in `.proto` generates a client for `leanin.grpc.test.Interop`: the only protos at
  base are `codegen/proto/google/protobuf/**` (compiler plugin protocol) and
  `tests/codegen/proto/codegenfixture/v1/*.proto` (echo/view fixture).
- No other root Lake target runs a generated client against the T0 peer under another name.

## README command verification

Each command below is copied exactly as shown in `README.md` and was executed from the repository
root through the flake shell. All runs used the final-tree revision: HEAD
`d0334339dc6ca6fd9a82eaeb38cac8a3f301a688` with the uncommitted Slice 2 documentation changes
present in the working tree (`M AGENTS.md`, `M ROADMAP.md`, `M THIRD_PARTY.md`, `?? README.md`).
The `leanin-grpc: Lean (version 4.35.0, ...)` line emitted by the flake shell hook is omitted from
the outputs below.

### Build and smoke compile

- `nix develop "path:$PWD" -c lake build` — exit 0; `Build completed successfully (514 jobs).`
- `nix develop "path:$PWD" -c lake env lean tests/smoke/Smoke.lean` — exit 0; no compiler output.

### Pure core and shape checks

- `nix develop "path:$PWD" -c lake env lean --run tests/core/Check.lean` — exit 0;
  `grpc core checks passed`.
- `nix develop "path:$PWD" -c lake env lean tests/client-unary/ShapeCheck.lean` — exit 0; no
  compiler output.
- `nix develop "path:$PWD" -c lake env lean tests/client-streaming/ShapeCheck.lean` — exit 0; no
  compiler output.

### Loopback checks (TLS ALPN `h2`)

- `nix develop "path:$PWD" -c bash -c 'lake build client-unary-check && lake exe client-unary-check'`
  — exit 0; `PASS U1` through `PASS U14` (all fourteen rows printed `PASS`).
- `nix develop "path:$PWD" -c bash -c 'lake build client-streaming-check && lake exe client-streaming-check'`
  — exit 0; `PASS ST1` through `PASS ST12` and `PASS RT1` through `PASS RT5`, with
  `ST8 wantRead: none observed` printed before `PASS ST8` and `RT5 wantRead: none observed`
  printed before `PASS RT5`.
- `nix develop "path:$PWD" -c bash -c 'lake build reset-check && lake exe reset-check'` — exit 0;
  `PASS R1` through `PASS R7`.
- `nix develop "path:$PWD" -c lake env lean --run tests/reset/TypedCheck.lean` — exit 0;
  `PASS T1` through `PASS T4`.
- `nix develop "path:$PWD" -c bash -c 'lake build interop-check && lake exe interop-check'` —
  exit 0; `PASS I1` through `PASS I10`, no `FAIL` rows.

### Offline peer tests

- `nix develop "path:$PWD" -c bash -c 'cd "$PWD/tests/peers" && GOPROXY=off GOSUMDB=off GOWORK=off GOTOOLCHAIN=local go test ./...'`
  — exit 0; `ok leanin-grpc/tests/peers`, `ok leanin-grpc/tests/peers/internal/h2`, with
  `[no test files]` for `leanin-grpc/tests/peers/cmd/grpcpeer` and
  `leanin-grpc/tests/peers/cmd/rawpeer`.

### Codegen package and regression checks

- `nix develop "path:$PWD" -c bash -c 'cd "$PWD/codegen" && lake build protoc-gen-lean4-grpc'`
  — exit 0; `Build completed successfully (132 jobs).`
- `nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/codegen/check.sh all'` — exit 0;
  `PASS build`, `PASS determinism`, `PASS surface`, `PASS compile`, `PASS errors`.
- `nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/interop/generate.sh --check'` —
  exit 0; `PASS interop-generate`.

### Reproducible examples

- `nix develop "path:$PWD" -c bash -c 'lake build interop-check && lake exe interop-check'` —
  exit 0; `PASS I1` through `PASS I10`, no `FAIL` rows (same command as the loopback interop
  row above).
- `nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/interop/generate.sh'` — exit 0; no
  output; checked-in generated modules left unchanged, as confirmed by the `--check` and
  `git diff` commands below.
- `nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/interop/generate.sh --check'` —
  exit 0; `PASS interop-generate`.
- `nix develop "path:$PWD" -c bash -c 'cd "$PWD" && git diff --exit-code -- tests/interop/generated'`
  — exit 0; no output.
- `nix develop "path:$PWD" -c bash -c 'cd "$PWD" && codegen/generate.sh --out tests/codegen/fixtures'`
  — exit 0; no output.
- `nix develop "path:$PWD" -c bash -c 'cd "$PWD" && bash tests/codegen/check.sh all'` — exit 0;
  `PASS build`, `PASS determinism`, `PASS surface`, `PASS compile`, `PASS errors`.
- `nix develop "path:$PWD" -c bash -c 'cd "$PWD" && git diff --exit-code -- tests/codegen/fixtures'`
  — exit 0; no output.

### Confirm no receive-window defaults are asserted

- `nix develop "path:$PWD" -c bash -c '! grep -RniE "65535|65536|WINDOW_UPDATE|window size" tests/interop/Check.lean tests/interop/generated'`
  — exit 0; no output. The equivalent direct
  `grep -RniE '65535|65536|WINDOW_UPDATE|window size' tests/interop/Check.lean tests/interop/generated`
  exited 1 with no matches.
