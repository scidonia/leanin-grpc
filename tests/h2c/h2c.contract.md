# Explicit cleartext h2c channel behavior rows

The executable `h2c-check` (`tests/h2c/Check.lean`, root module `h2c.Check`) runs the rows below
against the loopback cleartext peer and prints one line per row:

```
PASS <id>
FAIL <id>: <detail>
```

Every row is independent and sets up its own channel and, where needed, its own peer process. The
check exits nonzero if any row reports `FAIL` or if a peer setup cannot reach its row. No row
asserts elapsed wall-clock time; watchdogs bound setup hangs only.

## Fixtures

- **Cleartext gRPC peer.** `tests/peers/cmd/grpcpeer`, started for each peer-backed row with
  `-cleartext -conn-log <per-row temp dir>/conn.jsonl` under the offline Go environment
  (`GOPROXY=off`, `GOSUMDB=off`, `GOWORK=off`, `GOTOOLCHAIN=local`) and a repository-root working
  directory. The child prints one JSON ready line carrying `addr` (e.g. `127.0.0.1:<port>`); it
  serves HTTP/2 prior knowledge with no TLS certificates (`-cert-dir` is not passed with
  `-cleartext`). The check terminates the child after the row by closing the peer's stdin FIFO
  (with a bounded wait, then kill) and removes the per-row temp directory. The peer serves the
  OTLP unary path as a unary echo, supports the status/message/details/trailers-only/delay/echo
  triggers, an empty-response trigger, and writes one JSONL record per accepted TCP connection.
- **Loopback only.** Every socket binds or connects to loopback (`127.0.0.1` or `localhost`
  authority resolving to loopback). No external network, public clock, or model is reached.

## Base observation at `d83f0e6`

The nominated base revision is `d83f0e6ced7276dd03cbb712536adc38a6052da8`.

### Shared absence evidence (`new surface` rows)

At `d83f0e6` the explicit cleartext h2c boundary selected at channel creation does not exist under
any name:

- `git grep -n -E 'ChannelSecurity|securityWireScheme|securityScheme' d83f0e6 -- packages Grpc tests`
  returned no matches (exit status 1).
- `git show d83f0e6:packages/client-leanin/GrpcLeanin/Channel.lean` defines `ChannelConfig` at
  line 19 with `authority`, `tls`, and the other fields, with no `security` field and no
  `ChannelSecurity` type; `parseAuthority` at line 91 hardcodes
  `Http.Url.parse? ("https://" ++ authority ++ "/")`, so an `http://` authority string is rejected
  and no cleartext mode exists.
- `git show d83f0e6:packages/client-leanin/GrpcLeanin/Call.lean` hardcodes `scheme := "https"` at
  line 368 in the request URL.
- `git show d83f0e6:Grpc/Head.lean` defines `RequestSpec` at line 100 with no `scheme` field and
  emits the hardcoded `{ name := ":scheme", value := "https" }` at line 131.

No scenario file referencing the explicit cleartext channel API can produce a pre-change
assertion failure at base, because there is no cleartext channel creation mode to invoke.

### Detector-validity control (separate role, same detector)

On the same base tree, the same search detector finds existing public channel/call symbols:

- `git grep -n 'structure ChannelConfig' d83f0e6 -- packages/client-leanin/GrpcLeanin/Channel.lean`
  matched `d83f0e6...:packages/client-leanin/GrpcLeanin/Channel.lean:19:structure ChannelConfig where`.
- `git grep -n 'scheme := "https"' d83f0e6 -- packages/client-leanin/GrpcLeanin/Call.lean` matched
  `d83f0e6...:packages/client-leanin/GrpcLeanin/Call.lean:368:                  scheme := "https"`.

The build detector used for the H12b base probe was also shown green on an existing target in the
isolated base extraction: `lake build client-unary-check` built `«client-unary-check»:exe`
successfully (exit status 0).

### Equivalent-exposure check

Base public surfaces offer no equivalent `GrpcLeanin.unary`-over-h2c or channel-security boundary
under another name: `ChannelConfig` has only `authority` and `tls` with no security selector;
`parseAuthority` always prefixes `https://`; `Call.open` always builds an `https` URL;
`Grpc.RequestSpec` has no `scheme`; and `Channel.openStream` accepts a raw `Http.Request` but does
not drive `GrpcLeanin.Call`/`GrpcLeanin.unary` (the call implementation is private and `unary`
takes a `Channel`, not a stream handle). The lower-level raw-stream call is the existing boundary
exercised by row H12b below; its base result is not a protocol refusal.

### H12b base assertion failure (`red`)

An isolated throwaway extraction of `d83f0e6` (source from `git archive d83f0e6...` into
`/tmp/h12b-base-probe`, with the base-only probe at `tests/h12b/Probe.lean` using only base API:
`Channel.new` with `ChannelConfig{authority := "127.0.0.1:9"}`, then `Channel.openStream` with an
`http://127.0.0.1:9/` request on the owner lane; the probe imports no new-API contract file) was
built and run against a closed loopback port. The base source is exactly `d83f0e6`'s `Grpc/` and
`packages/client-leanin/`; the dependency packages in the throwaway copy were taken from the
project's materialized cache at the current pins because the older dependency commits are not
available offline, and the behavior under assertion comes from the base `Channel.lean`/`Error.lean`
source.

Command (from `/tmp/h12b-base-probe`):

```bash
nix develop "path:/home/maren/.omp/agent/work-feature/leanin-grpc-h2c/tree" \
  -c bash -c 'lake build h12b-probe && lake exe h12b-probe'
```

Exit status 1. Observed failure:

```
FAIL H12b: expected Error.protocol scheme refusal, got code Grpc.StatusCode.unavailable message "the HTTP/2 connect failed: ECONNREFUSED (-111)" error GrpcLeanin.Error.status
  { code := Grpc.StatusCode.unavailable,
    message := "the HTTP/2 connect failed: ECONNREFUSED (-111)",
    detailsBin := none }
  []
  []
  false
  (some (GrpcLeanin.ErrorCause.transport
     (Grpc.TransportFailure.connectionLost)
     "the HTTP/2 connect failed: ECONNREFUSED (-111)"))
```

Base `Channel.openStream` has no request-scheme check and maps stream/transport failures without a
`.protocol` error, so the row's `Then` assertion expecting `.error (.protocol _)` fails at base.

## Rows

### H1a — Explicit cleartext channel accepts `localhost:4317`

- **Actor.** A Lean caller with an executor, clock, and controls for one channel.
- **Boundary.** `GrpcLeanin.Channel.new` with
  `ChannelConfig{authority := "localhost:4317", security := .cleartext}` and no TLS
  config/certificates.
- **Outcome.** Returns `.ok channel`; `GrpcLeanin.Channel.authority channel` equals
  `"localhost:4317"`; `GrpcLeanin.Channel.close channel` returns `none`; no socket is opened by
  `Channel.new`.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above (`ChannelSecurity`/`security` absent; base
  authority parse is hardcoded `https`); no pre-change observation.
- **Mock shape.** None (no peer/socket); per-row harness executor/clock/controls.
- **Row behavior.** `PASS H1a` when `Channel.new` succeeds, `Channel.authority` matches, and
  `Channel.close` returns `none`; `FAIL H1a: <detail>` otherwise.
- **Why.** A cleartext channel must be constructible for a `localhost` authority without TLS
  material and without opening a socket at creation.

### H1b — Explicit cleartext channel accepts `127.0.0.1:4317`

- **Actor.** A Lean caller with an executor, clock, and controls.
- **Boundary.** `GrpcLeanin.Channel.new` with
  `ChannelConfig{authority := "127.0.0.1:4317", security := .cleartext}` and no TLS
  config/certificates.
- **Outcome.** Returns `.ok channel`; `GrpcLeanin.Channel.authority channel` equals
  `"127.0.0.1:4317"`; `GrpcLeanin.Channel.close channel` returns `none`.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** None.
- **Row behavior.** `PASS H1b` when `Channel.new` succeeds, `Channel.authority` matches, and
  `Channel.close` returns `none`; `FAIL H1b: <detail>` otherwise.
- **Why.** The literal IPv4 loopback authority form must be accepted by the cleartext channel
  constructor without TLS material.

### H2 — OTLP unary turns over h2c at `127.0.0.1`

- **Actor.** A Lean caller holding a `.cleartext` channel to the loopback cleartext peer.
- **Boundary.** `GrpcLeanin.unary channel "/opentelemetry.proto.collector.traces.v1.TraceService/Export" payload options`
  with a non-empty unframed protobuf payload (channel authority `peer.addr`, no TLS
  config/certificates).
- **Outcome.** `UnaryResult` has `info.status.code == .ok`, `info.trailersOnly == false`, and
  `payload` byte-equal to the request payload; the peer accepted an HTTP/2 prior-knowledge request
  (its handler rejects non-HTTP/2) over cleartext.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** Cleartext `grpcpeer` subprocess; per-row channel/peer.
- **Row behavior.** `PASS H2` when status is OK, not trailers-only, and the echoed payload is
  byte-equal; `FAIL H2: <detail>` otherwise.
- **Why.** OTLP unary calls must work over explicit cleartext h2c with unframed payload bytes.

### H3 — OTLP unary over h2c with `localhost` authority

- **Actor.** A Lean caller holding a `.cleartext` channel whose authority host is `localhost`.
- **Boundary.** `GrpcLeanin.unary` on `/opentelemetry.proto.collector.traces.v1.TraceService/Export`
  with authority `"localhost:<port>"` (port taken from the cleartext peer ready line; peer listens
  on `127.0.0.1:0`), no TLS config/certificates.
- **Outcome.** OK result with `trailersOnly == false` and payload byte-equal to the non-empty
  request payload, matching H2; if loopback resolution cannot reach the peer the row fails and
  reports the error.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** Cleartext `grpcpeer` subprocess; per-row channel/peer.
- **Row behavior.** `PASS H3` when the status is OK, not trailers-only, and the echoed payload is
  byte-equal; `FAIL H3: <detail>` with the observed error otherwise.
- **Why.** The `localhost` authority form must reach the loopback cleartext peer over h2c.

### H4 — Single zero-byte response message succeeds with `.payload = []`

- **Actor.** A Lean caller holding a `.cleartext` channel to the loopback cleartext peer.
- **Boundary.** `GrpcLeanin.unary` on the OTLP path with a non-empty request payload and request
  metadata `x-grpc-test-empty-response: "1"`; the peer writes one zero-length gRPC frame (5-byte
  header with length 0) and OK trailers.
- **Outcome.** Call succeeds with `info.status.code == .ok`, `info.trailersOnly == false`, and
  `payload.size == 0` (byte-equal empty `[]`); the H2 non-empty echo row is the control that a
  response message is actually decoded and returned.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; the zero-length decoder path already exists
  in `Grpc.feedChunk`/`GrpcLeanin.unary`, but the h2c channel boundary is absent at base.
- **Mock shape.** Cleartext `grpcpeer` subprocess; empty-response trigger; per-row channel/peer.
- **Row behavior.** `PASS H4` when the OK response is not trailers-only and its payload is
  empty/byte-equal `[]`; `FAIL H4: <detail>` otherwise.
- **Why.** An OTLP empty response message must succeed with `.payload = []` rather than being
  mistaken for a missing message.

### H5 — Metadata round-trips over h2c

- **Actor.** A Lean caller holding a `.cleartext` channel.
- **Boundary.** `GrpcLeanin.unary` over h2c with `ChannelConfig.defaultMetadata` containing ASCII
  `x-echo-default: "d"` and `CallOptions.metadata` containing ASCII `x-echo-foo: "bar"` and binary
  `x-echo-trace-bin` bytes `[0,1,2,3]`.
- **Outcome.** Status OK; `info.headers` and `info.trailers` each decode the echoed ASCII value
  and the binary value to the exact original bytes; both default and per-call metadata are
  observed by the peer echo.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** Cleartext `grpcpeer` subprocess (echoes `x-echo-*` in initial headers and
  trailers); per-row channel/peer.
- **Row behavior.** `PASS H5` when status is OK, the payload echoes, and headers and trailers each
  decode the default ASCII, per-call ASCII, and exact per-call binary entries; `FAIL H5: <detail>`
  otherwise.
- **Why.** Default and per-call ASCII and binary metadata must round-trip over h2c.

### H6 — Typed non-OK status over h2c

- **Actor.** A Lean caller holding a `.cleartext` channel.
- **Boundary.** `GrpcLeanin.unary` over h2c with metadata `x-grpc-test-status: "5"`,
  `x-grpc-test-message: "not%20found"`, raw binary `x-grpc-test-status-details-bin` bytes
  `[9,8,7]`, and `x-echo-note: "present"`.
- **Outcome.** Returns `Error.status` with `status.code == .notFound`,
  `status.message == "not found"`, `status.detailsBin` byte-equal to the original raw bytes,
  `trailersOnly == false`, the echoed `x-echo-note` decoded to `"present"` in response headers and
  trailers, and cause `.status`.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** Cleartext `grpcpeer` subprocess with the existing status/message/details
  metadata triggers; per-row channel/peer.
- **Row behavior.** `PASS H6` when every typed field, metadata echo, and cause matches;
  `FAIL H6: <detail>` names the first mismatch or unexpected outcome.
- **Why.** Non-OK status classification and typed metadata must be preserved over h2c.

### H7 — Trailers-only classification over h2c

- **Actor.** A Lean caller holding a `.cleartext` channel.
- **Boundary.** `GrpcLeanin.unary` over h2c with metadata `x-grpc-test-trailers-only: "1"`,
  `x-grpc-test-status: "3"`, `x-grpc-test-message: "bad"`, and `x-echo-note: "present"`.
- **Outcome.** Returns `Error.status` with `status.code == .invalidArgument`,
  `status.message == "bad"`, `trailersOnly == true`, empty trailers, response headers containing
  decoded `x-echo-note: present` and no reserved `grpc-status` metadata entry, and no delivered
  message.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** Cleartext `grpcpeer` subprocess; trailers-only trigger emits initial headers with
  END_STREAM and no body; per-row channel/peer.
- **Row behavior.** `PASS H7` when the typed status, trailers-only flag, empty trailers, echoed
  header metadata, and absence of reserved `grpc-status` metadata all match; `FAIL H7: <detail>`
  otherwise.
- **Why.** A trailers-only response over h2c must be classified from the initial head without
  inventing a message or exposing reserved metadata.

### H8 — Deadline over h2c with sibling isolation

- **Actor.** A Lean caller holding a `.cleartext` channel.
- **Boundary.** `GrpcLeanin.unary` over h2c with `x-grpc-test-delay-ms: "5000"`,
  `timeout? := some { nanoseconds := 1000000000 }`, and
  `time? := some (CallTime.manual (pure 0) (fun _ => pure ()))`; then a sibling
  `GrpcLeanin.unary` on the same channel with no delay/timeout.
- **Outcome.** The delayed target fails with `Error.status`, code `.deadlineExceeded`, cause
  `.deadline`; the sibling succeeds with its exact echoed payload; no assertion reads elapsed
  wall-clock time.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** Cleartext `grpcpeer` subprocess with delay trigger; injected manual clock;
  per-row channel/peer.
- **Row behavior.** `PASS H8` when the delayed target returns typed `.deadlineExceeded`/cause
  `.deadline` and the sibling returns OK with its exact echoed payload; `FAIL H8: <detail>`
  otherwise.
- **Why.** Deadline expiry must be driven by the injected call clock and must not poison sibling
  calls on the same h2c channel.

### H9 — Cancellation over h2c with sibling isolation

- **Actor.** A Lean caller holding a `.cleartext` channel and an open call on its owner worker
  lane.
- **Boundary.** `Call.open channel "/opentelemetry.proto.collector.traces.v1.TraceService/Export" .unary options`
  with `x-grpc-test-delay-ms: "5000"`, then `Call.send`, `Call.closeSend`, `Call.cancel`,
  `Call.receiveNext`, and `Call.terminal`; after cancellation, a sibling `GrpcLeanin.unary` on the
  same channel.
- **Outcome.** `Call.cancel` returns `.ok ()`; `receiveNext` and `terminal` return `Error.status`
  with code `.cancelled` and cause `.cancelled`; the sibling unary succeeds with its exact echoed
  payload; the connection remains usable.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** Cleartext `grpcpeer` subprocess with delay trigger; owner-lane execution using
  the existing check harness; per-row channel/peer.
- **Row behavior.** `PASS H9` when cancel succeeds, both `receiveNext` and `terminal` return typed
  cancelled, and the sibling succeeds with its exact echoed payload; `FAIL H9: <detail>`
  otherwise.
- **Why.** Cancellation must be typed and scoped to one h2c call without breaking the shared
  channel.

### H10 — Connection reuse over h2c

- **Actor.** A Lean caller holding one `.cleartext` channel with `maxConnections := 1`.
- **Boundary.** Three sequential `GrpcLeanin.unary` calls on the OTLP path with distinct non-empty
  payloads against one cleartext peer started with `-conn-log <tempdir>/conn.jsonl`.
- **Outcome.** Every unary call succeeds with its exact echoed payload and OK status; the peer
  connection log contains exactly one JSONL line (one accepted TCP connection), proving reuse of a
  single h2c connection for all calls.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** Cleartext `grpcpeer` subprocess with `-conn-log`; the check reads the log file
  after the calls while the peer and channel are still open, then closes them; no other
  connections to that peer.
- **Row behavior.** `PASS H10` when all three calls succeed with exact echoes and the connection
  log has exactly one non-empty line; `FAIL H10: <detail>` otherwise.
- **Why.** Multiple unary calls on one channel must reuse a single cleartext h2c connection.

### H11a — Default channel security is TLS

- **Actor.** A Lean caller constructing a `ChannelConfig` without naming `security`.
- **Boundary.** `({ authority := "127.0.0.1:4317" } : GrpcLeanin.ChannelConfig)` and the
  `GrpcLeanin.ChannelSecurity` type/constructors.
- **Outcome.** The default `security` field equals `.tls`; `ChannelSecurity.tls` and
  `ChannelSecurity.cleartext` are public constructors; no socket is opened.
- **Reachability.** `new surface` (`ChannelConfig.security` and `ChannelSecurity` are absent at
  base; the scenario references the new public field).
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** None.
- **Row behavior.** `PASS H11a` when the omitted `security` field is `.tls` and both public
  constructors exist and are distinct; `FAIL H11a: <detail>` otherwise.
- **Why.** TLS must remain the default security mode, with cleartext selected explicitly.

### H11b — Explicit `.tls` channel does not downgrade to a cleartext peer

- **Actor.** A Lean caller holding an explicit `.tls` channel to the loopback cleartext peer.
- **Boundary.** `Channel.new` with `ChannelConfig{authority := peer.addr, security := .tls}`
  (default empty TLS config) and `GrpcLeanin.unary` on the OTLP path with a non-empty payload
  against the cleartext peer.
- **Outcome.** The unary call returns `.error` and never `.ok`; the typed transport
  classification is `Error.status` with code `.unavailable` and cause `.transport _ _` (a TLS
  transport failure); the peer is otherwise reachable in cleartext as H2 shows, proving there is
  no silent fallback to cleartext.
- **Reachability.** `new surface` (the scenario uses the new explicit `security := .tls` field; the
  field is absent at base).
- **Base observation.** Shared absence evidence above; no pre-change observation. The row is not a
  base red: the no-downgrade guarantee is pinned as part of the explicit-security surface, with
  base-red H12b and the existing TLS contracts supporting it.
- **Mock shape.** Cleartext `grpcpeer` subprocess; per-row channel/peer.
- **Row behavior.** `PASS H11b` when the call returns `.error` with `.unavailable` status and a
  transport cause; `FAIL H11b: <detail>` otherwise (including an unexpected success or a different
  typed error shape, which is reported rather than relaxed).
- **Why.** An explicit TLS channel must fail rather than silently downgrade when a peer offers
  cleartext only.

### H12a — Cleartext channel refuses an `https` request on `openStream`

- **Actor.** A Lean caller on the channel's owner worker lane holding a `.cleartext` channel.
- **Boundary.** `GrpcLeanin.Channel.openStream` with an `Http.Request` whose URL scheme is `https`
  (valid absolute URL `https://127.0.0.1:9/` on an unused/closed loopback port) and
  `.streaming`/options; no peer is required.
- **Outcome.** Returns `.error (.protocol detail)` before any transport handle/network attempt;
  detail reports the request scheme does not match the channel security.
- **Reachability.** `new surface` (requires the new `.cleartext` channel creation mode).
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** Loopback unused/closed authority only; no peer.
- **Row behavior.** `PASS H12a` when `openStream` returns `Error.protocol` whose detail equals the
  exact contiguous sentence `request scheme "https" does not match channel security (expected
  "http")`, binding `https` in the `request scheme "<wrong>"` quoted slot and `http` in the
  `expected "<expected>"` quoted slot around `does not match`; `FAIL H12a: <detail>` for a handle,
  another error shape, or any other detail text.
- **Why.** A cleartext channel must refuse an `https` request on the public stream boundary before
  transport, preventing cross-scheme use.

### H12b — TLS channel refuses an `http` request on `openStream`

- **Actor.** A Lean caller on the channel's owner worker lane holding a default `.tls` channel.
- **Boundary.** `GrpcLeanin.Channel.openStream` on a `Channel.new` created with
  `ChannelConfig{authority := "127.0.0.1:9"}` (no `security` field; default `.tls`) and an
  `Http.Request` whose URL scheme is `http` (`http://127.0.0.1:9/`); no peer is required.
- **Outcome.** Returns `.error (.protocol detail)` before any transport handle/network attempt.
- **Reachability.** `red` (existing public boundary `Channel.openStream` at `d83f0e6`).
- **Base observation.** Isolated base extraction at `d83f0e6` ran the base-only probe above and
  failed its own `Then` assertion: base `Channel.openStream` returned `Error.status` with code
  `.unavailable` and a `.transport .connectionLost` cause (`the HTTP/2 connect failed:
  ECONNREFUSED (-111)`), not `Error.protocol`. The base source has only the owner check and
  `Error.mapStreamPolicyFailure`, with no request-scheme check.
- **Mock shape.** Loopback unused/closed authority, no peer, no TLS config; deterministic immediate
  refusal on the final tree and immediate transport result at base.
- **Row behavior.** `PASS H12b` when `openStream` returns `Error.protocol` whose detail equals the
  exact contiguous sentence `request scheme "http" does not match channel security (expected
  "https")`, binding `http` in the `request scheme "<wrong>"` quoted slot and `https` in the
  `expected "<expected>"` quoted slot around `does not match`; `FAIL H12b: <detail>` for a handle,
  another error shape, or any other detail text.
- **Why.** A TLS channel must refuse an `http` request on the public stream boundary before
  transport, preventing cross-scheme use and silent downgrade.
