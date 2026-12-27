# leanin-grpc client roadmap

Status: initial client plan. Nothing is implemented yet; this records the layers, pins, decisions,
and order of work for gRPC client support on LeanIn.

Pins this plan was measured against:

- Lean `v4.35.0`.
- `sc-http-lean` `v0.33.0` (`55ecb905`): `TransportLeanin.Client` / `Standalone` / `OriginPool`,
  `Http.H2`, `http-server-leanin`. `transport-leanin` pins LeanIn `v0.34.1` and `sc_tls` `v0.9.0`.
- `Lean-zh/protobuf` `v0.4.0` (`406da52`), dependency `Lean-zh/binary`; its `lean-toolchain` says
  4.32.0 but the library and `protoc-gen-lean4` plugin build unchanged under 4.35.0.
- `protoc` from the flake (libprotoc 37.0 was exercised; the dependency's CI pins 35.0).
- gRPC over HTTP/2 (`PROTOCOL-HTTP2.md`), RFC 9113, `google.rpc.Status`.

LeanIn only. `TransportStd`, `Std.Async`, and the `Http.H2.Carrier` / `Http.H2Driver.Multiplexer`
single-stream driver are not client paths here. A server is a later consumer of the same pure core,
not part of this milestone.

## 1. Verdict and split

The HTTP/2 and TLS work already exists. A gRPC client is the gRPC-over-HTTP/2 mapping, a LeanIn
call layer above `TransportLeanin.Client`, and a service-stub generator above
`Lean-zh/protobuf` messages.

| Piece | Source | Notes |
| --- | --- | --- |
| Verified TLS HTTP/2 with ALPN `h2` | `sc-http-lean` `transport-leanin` | `.negotiate` or explicit `.http2`; the client drives the pure `Http.H2.Multiplexer.State` over a pinned carrier |
| Response trailers, incremental DATA, flow-control credit | `TransportLeanin.Client.StreamHandle` | `.streaming` with `retainBody := false` for server streams; `.duplex` with a streamed `Request.bodySource` for client and bidi streams |
| gRPC framing, status, metadata, deadlines, call shapes | this repository: `Grpc` pure core | no IO, no runtime dependency |
| gRPC client transport | this repository: `GrpcLeanin` package | over `TransportLeanin.Client` |
| Messages, wire codec, descriptors | `Lean-zh/protobuf` + `protoc-gen-lean4` | already builds under 4.35; no service stubs |
| Service stubs | this repository: `protoc-gen-lean4-grpc` | reads the descriptor and imports the message module produced by `protoc-gen-lean4` |

`RileyBetts/lean-grpc` is prior art for the gRPC mapping, status/interop vectors, and generated
stub shape, not a dependency: it carries its own HTTP/2, TLS, protobuf wire codec, and
`Std.Async` API. Reuse is reference-only unless code is deliberately adapted with Apache-2.0
attribution in `NOTICE`.

## 2. Layering

```mermaid
flowchart TB
  Generated["Generated service stubs (protoc-gen-lean4-grpc)"]
  Messages["Generated messages (Lean-zh/protobuf + protoc-gen-lean4)"]
  GrpcLeanin["GrpcLeanin: channel, calls, streams, deadlines"]
  Core["Grpc: framing, status, metadata, call-shape mapping (pure)"]
  Transport["TransportLeanin.Client / Standalone (sc-http-lean v0.33.0)"]
  Http["Http.H2 / TLS / LeanIn"]

  Generated --> GrpcLeanin
  Generated --> Messages
  Generated --> Core
  GrpcLeanin --> Core
  GrpcLeanin --> Transport
  GrpcLeanin --> Messages
  Transport --> Http
```

Recommended repository layout, following the `sc-graphql-lean` split between pure core, transport
adapter, and generator:

- root package: `Grpc` pure core (no `IO`, no transport adapter, no protobuf dependency);
- `packages/client-leanin`: `GrpcLeanin` adapter, the only package that imports
  `TransportLeanin.Client`;
- `codegen/`: generator library and `protoc-gen-lean4-grpc` executable;
- `tests/`: pure checks, codegen fixtures, and loopback interop peers;
- generated message modules stay outside the repository's own library in each consumer; fixture
  modules live under `tests/` or `fixtures/`.

## 3. Client call mapping

`TransportLeanin.Client.Client.openStream` takes a `Request`, a `StreamKind`, and `StreamOptions`.
The gRPC call shapes map to it as follows. Bidi is a first-class target from the start: the call
layer and generated service surface are designed for all four shapes before unary is implemented,
even if the streaming transport work lands later.

| gRPC shape | Request side | Response side | Transport kind and options |
| --- | --- | --- | --- |
| Unary | one framed message as the body | one framed message, status in trailers | `.awaitOnly` (or `.streaming` retaining if a chunked read is needed); `maxBodyBytes` covers the whole body |
| Server streaming | one framed message | many framed messages, then status trailers | `.streaming`, `retainBody := false`; consume `.head` / `.data` / `.trailers` / `.end`; DATA credit returns as each piece is consumed |
| Client streaming | many framed messages via `Request.bodySource`, then end | one framed message, status trailers | `.streaming` + `bodySource` + `retainBody := false`; early head/data/trailers/end and non-retaining |
| Bidirectional | many framed messages via `Request.bodySource` | many framed messages, status trailers | `.streaming` + `bodySource` + `retainBody := false`; request pulls and response events interleave on HTTP/2 |

Request metadata: `POST https://authority/<package.Service>/<Method>`, `content-type:
application/grpc`, `te: trailers`, `user-agent`, `grpc-timeout` when a deadline is set,
`grpc-accept-encoding: identity` initially, and caller metadata. Pseudo-headers are refused;
`-bin` metadata is base64 encoded on send and decoded on receive.

Response classification rules live in the pure core and must cover: HTTP non-200 mapping, invalid
or missing `content-type`, missing `grpc-status`, status in initial headers (trailers-only), status
in trailing headers, `grpc-message` percent decoding, `grpc-status-details-bin` base64 decoding, and
transport failures. A zero-message unary response, or a server stream that ends before trailers,
is a protocol error, not an empty message. `TransportLeanin.Client` confirms that a trailers-only
response on `.streaming` yields `.head` then `.end` with no `.trailers` event, and its
`grpc-status` lands in `Response.headers` / the `.head` headers with empty `Response.trailers`;
the classifier must treat that shape as trailers-only from the initial headers.

### Request-body source for streaming sends

`Request.bodySource` is pull-based (`BodySource.openReader` yields a `BodyReader.next : IO
BodyRead`), while a caller needs to push framed messages and eventually close the send side. The
adapter supplies a queue-backed body source:

- `send` frames one message and enqueues it; `closeSend` enqueues `.end`;
- the reader blocks until a piece or `.end` is available;
- the queue is bounded and the HTTP/2 stream window provides the second backpressure stage;
- the reader runs off the caller lane, so it uses a thread-safe queue and never touches owner-bound
  handles;
- `BodyReader.next : IO BodyRead` carries no cancellation token, so the transport cannot
  force-interrupt a blocked read on handle cancel/deadline. The queue must observe the call's
  stop/close signal and wake a parked `next` with `.end` or `.error` so the dedicated body task
  does not leak.

Do not use `PolicyStream.complete` as close-send: at v0.33.0 it is a `.ok ()` no-op for `.awaitOnly`
and `.duplex`; the request ends when the body reader reports `.end`.

### Bidirectional readiness

The selected transport mapping is **`.streaming` with a `bodySource` and `retainBody := false`**:

- `H2Connection.openRequest` accepts a `bodySource` for any kind and runs the body worker off-lane;
  `.streaming` + `retainBody := false` submits non-retaining, emits `.head` / non-empty `.data` /
  non-empty `.trailers` / `.end`, withholds stream credit until each DATA piece is acknowledged,
  and does not count non-retaining DATA against the 1,024-frame response budget. Request body
  pulls and response events interleave on HTTP/2.
- No existing contract drives exactly HTTPS H2 + `bodySource` + non-retaining `.streaming`
  interleaving: the duplex receive contract and PX9 streaming pass-through are h2c, and the TLS
  contract covers non-retaining streaming GETs and `Standalone.run` source upload separately. Add
  our own loopback TLS contract before fixing the adapter API. It must observe response DATA
  before request END_STREAM, concurrent `next?` and body pulls under credit, trailers-only, and
  cancellation waking a parked body reader.
- `.duplex` is not the bidi mapping. `effectiveRetain := retainBody || kind != .streaming` makes it
  always retaining; `next?` returns only `.piece (.data bytes)`, headers/status/trailers arrive
  only via the terminal `await`, and the 1,024-frame retaining budget applies to it as a
  connection-level `h2ResponseFrameBudgetExceeded` refusal. No non-retaining duplex is planned in
  v0.34.0 (`#128` is later and policy-shaped). If the TLS `.streaming` probe fails, a non-retaining
  duplex mode in `sc-http-lean` becomes a prerequisite rather than a reason to narrow the gRPC API.

Design constraints that keep bidi open regardless of which transport shape wins:

- The pure core exposes incremental `encodeFrame` / `decodeStream` operations, never a
  `Request → Response` or whole-message-only primitive.
- The call abstraction is a bidirectional call from the start: `send(message)`, `closeSend`,
  receive-next-message, terminal status/headers/trailers, `cancel`, `deadline`. Unary,
  server-streaming and client-streaming calls are projections of that abstraction; unary is not
  the primitive the other shapes are bolted onto.
- The body source, send queue, receive loop and decoder are independent of the transport kind, so
  switching between `.streaming` and `.duplex` changes only the adapter's `StreamKind` mapping.
- Owner-lane checks stay on the call/handle operations and the send path only enqueues into a
  thread-safe bounded queue, so send and receive can be driven concurrently without moving the
  handle off its opening lane.

### Deadlines, cancellation, errors

- `StreamHandle.deadline` is a caller-delivered signal, not a timer. `GrpcLeanin` owns the timer
  (injected sleep/clock for deterministic checks), sends `grpc-timeout`, and delivers `deadline` on
  expiry; the resulting status is `DEADLINE_EXCEEDED`.
- Caller cancellation resets only that stream and returns `CANCELLED`; sibling streams stay usable.
- `TransportLeanin.Client.Error.goAwayUnprocessed` is preserved on the gRPC error for later
  retry policy; the Client facade's `StreamHandle` exposes no `unprocessed?` field at v0.33.0
  (its public operations are `streamId?`, `next?`, `await`, `complete`, `cancel`, `deadline`).
  No automatic retry in the first client.
- Transport errors map to gRPC status codes in one table in the pure core (`UNAVAILABLE` for
  connection loss/GOAWAY, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED` for body/frame limits), with the
  adapter error preserved as the cause.
- Exact `RST_STREAM` code mapping is currently limited by the transport surface:
  `errorOfStreamOutcome` in `TransportLeanin.Client.H2Connection` renders a reset as
  `.transport (.receiveFailed "HTTP/2 protocol refusal: ...")` rather than a typed code, and
  `Client.Error` has no reset constructor. The pure `Http.H2.Multiplexer` `ProtocolError.reset code`
  exists, but the Client facade flattens it to prose. No typed reset is planned in v0.34.0. The
  pure table is written first; decide between requesting a typed reset surface upstream and
  coarse `UNAVAILABLE`/`INTERNAL` mapping before claiming precise RFC/gRPC mapping. Do not parse
  prose long-term.

## 4. Work items

### 0. Scaffold and pins

- Flake on Lean 4.35.0 with `protoc`, a C compiler, OpenSSL, and libuv; `lakefile.lean` requiring
  `sc-http-lean` at `v0.33.0` and `Lean-zh/protobuf` at `v0.4.0`, plus their transitive pins.
- `lean-toolchain`, `LICENSE` (Apache-2.0), `NOTICE`/`THIRD_PARTY` for `Lean-zh/protobuf` and
  `Lean-zh/binary` (MIT) and any adapted `RileyBetts/lean-grpc` material (Apache-2.0), and
  `AGENTS.md` with toolchain and check commands.
- Smoke checks: `lake build` of the empty core; compile a generated message module with
  `protoc-gen-lean4`; build and run `protoc-gen-lean4` under 4.35 with the pinned `protoc`; import
  `TransportLeanin.Client` and compile a minimal program.
- Bidi transport probe/contract (before any call API is fixed): against a loopback TLS HTTP/2 peer,
  open `.streaming` with `bodySource` + `retainBody := false` and verify response DATA arrives
  before request END_STREAM, `.head` / `.data` / `.trailers` / `.end` ordering, flow-control
  credit/backpressure, trailers-only (`.head` then `.end`), and that after cancel/deadline the
  stream resets, `BodyGate` finishes, late body offers are dropped, and a caller stop/queue close
  unblocks a parked `BodyReader.next` (the adapter does not force-interrupt that plain `IO` read).
  This exact HTTPS combination has no upstream contract; record the observation.
- Decide the loopback interop oracle (Go `grpc-go` or Python `grpcio`, pinned in the flake) and how
  per-run TLS certificates are generated. The sc-http-lean loopback certificates are test-only and
  are not reused.

Exit: reproducible `nix develop -c lake build`; dependency pins checked by a manifest/import check.

### 1. Pure gRPC core (`Grpc`)

- Status enum 0-16 plus unknown numeric preservation; `StatusDetails` model carrying raw
  `grpc-status-details-bin` bytes and optional decoded `google.rpc.Status`.
- Metadata type with ASCII and binary entries, validation rules, reserved-name refusal, percent
  codec for `grpc-message`, and base64 codec for `-bin` values.
- Message framing: 5-byte `compressed` + length prefix encode/decode with an incremental decoder
  that accepts arbitrary DATA chunk boundaries, enforces configurable message size, rejects
  reserved compressed flags, and handles multiple messages per chunk.
- Request head builder and response classifier, including trailers-only, HTTP status mapping,
  content-type validation, missing status handling, and error metadata.
- `grpc-timeout` formatter/parser (units H, M, S, m, u, n; up to 8 digits) and deadline arithmetic
  with an injected clock.
- Pure transport-failure mapping table (typed `TransportLeanin.Client.Error` categories plus
  generic GOAWAY/connection loss; RST code row as a documented gap).
- Checks: table-driven vectors for every status/header/HTTP-status rule, framing across every
  split point of a message, malformed inputs, and golden request heads. No sockets or peer process.

### 2. LeanIn unary client (`GrpcLeanin`)

- Channel over `TransportLeanin.Client.Client` (pooled per destination) with TLS/h2 config,
  authority, default metadata, and channel close; evaluate whether `Standalone` needs a separate
  wrapper or can share one call interface.
- Call options: metadata, deadline, max send/receive message sizes, max response body, deadline
  clock/sleeper.
- Unary call: build request, open stream, enforce response limit, decode one message, classify
  status/trailers-only/non-200, return response metadata and typed error.
- Owner-lane API rule: `openStream` may be called from any worker lane of the client's executor
  (with `Standalone`, only its constructing owner worker), and binds the handle to that worker.
  Every handle operation (`next?`, `await`, `cancel`, `deadline`, `complete`) must run on that
  worker lane; foreign lanes refuse typed. Recommended caller pattern: open the call and run the
  response-consumer task on that worker lane; the request-body producer may run on another lane or
  thread. Document this in the generated API and test that a foreign-lane call is refused typed,
  not silently retried.
- Loopback check against the interop peer: OK unary, non-OK status, trailers-only response,
  metadata echo, deadline expiry, caller cancel, oversized message, HTTP 404/503 mapping, and
  unreachable server.

Exit: a hand-written helloworld request/response round-trips against the peer over TLS ALPN `h2`
and every failure class above is observed at the wire.

### 3. Streaming RPCs

- Server streaming: non-retaining `.streaming` pull handle; parse framed messages incrementally;
  deliver messages before END_STREAM; expose backpressure by consuming one message at a time; read
  status trailers at completion; enforce per-message and total limits; cancel/deadline cleanly.
- Client streaming: queue-backed body source; send N messages, close send, collect the single
  response and trailers; verify the peer observes request DATA and END_STREAM before responding.
- Bidirectional: concurrent send queue and receive loop on `.streaming` + `bodySource` +
  `retainBody := false`; half-close from the client and server; backpressure in both directions;
  cancellation and deadline while one side is parked; sibling-stream isolation on the same
  connection. If the TLS probe cannot support this combination, require a non-retaining duplex mode
  from `sc-http-lean` before claiming long-stream bidi support.
- Wire check against the interop peer for all three shapes, including a bidi echo with interleaved
  messages and a zero-message stream. Explicitly exercise the HTTPS request-body streaming path:
  upstream has no contract combining TLS request-body streaming with incremental response DATA, and
  the single-read-arm/`TlsLock` can return `.sendFailed` when `Tls.Session.write` reports
  `.wantRead`; report that upstream if observed under concurrent traffic.
- Decide and record the stream handle type surface for callers (owner-bound `LeanIn.Task.Async`
  handles, close/cancel semantics, what happens to queued sends on cancel).

Exit: all four RPC shapes pass over one TLS connection; connection reuse across calls and streams
holds; no sibling is reset by one stream's error.

### 4. Service-stub codegen

- `protoc-gen-lean4-grpc`: protoc plugin reading raw `CodeGeneratorRequest` from stdin and writing
  `CodeGeneratorResponse`; supports the same `lean4_prefix` naming as `protoc-gen-lean4`, and one
  output module per generated service (or per proto file with a service section; decide from the
  `Lean-zh/protobuf` module layout).
- Read message type, field, enum, oneof, service, method, and streaming flags from the descriptor;
  reject unsafe Lean identifiers and name collisions; deterministic output with no timestamps or
  absolute paths; emit an error response, not a nonzero process exit, for generation errors.
- Generated client surface (emit all four shapes from the first generator version):
  - a per-service client record holding the channel;
  - unary method returning `Call<T>` or `Async (Except Grpc.Error Reply)`;
  - server-streaming method returning a message stream handle;
  - client-streaming method returning a sender with `send` / `closeSend` / terminal reply;
  - bidi method returning a call handle with send and receive;
  - method path `/<package>.<Service>/<Method>`; imports of the message module and `GrpcLeanin`;
  - doc comments naming the service/method and the owner-lane rule.
- Codegen checks: regenerate fixtures from checked-in `.proto` inputs and require no diff; compile
  every generated module from a clean tree with `lake`; compile-failure probes for unsupported
  identifiers or missing types; run the generated helloworld client (unary + all three streams)
  against the interop peer.

Exit: a checked-in `.proto` plus its generated message and service modules builds, and generated
calls pass the same loopback matrix as the hand-written client.

### 5. Client hardening, polish, and release

- Typed `grpc-status-details-bin` decoding when `google/rpc/status.proto` is supplied by the
  consumer; status message percent-decoding edge cases; error metadata round-trip.
- Channel close/drain semantics and connection reuse under concurrent calls; clean cancellation of
  queued work; no leaked timers or body-worker tasks.
- Metadata size limits documented and enforced before the request HEADERS block hits the peer
  `MAX_FRAME_SIZE` (no request CONTINUATION fragmentation in the v0.33.0 client; response header
  lists cap at 65,536 octets and HPACK table at 4,096).
- Compression: identity only in the first release; `grpc-accept-encoding` and compressed flag
  parsing reserved for a following item (`gzip` decode, then encode).
- Interop matrix report and README/codegen documentation with exact pins and reproducible
  commands; update `NOTICE`/`THIRD_PARTY`.
- Before release, re-check `sc-http-lean` for the in-flight v0.34.0 HTTP/2 flow-control/window work
  (`#255`, `#256`, `#257`); do not bake current window defaults into tests or public API.

Exit: the loopback matrix, codegen regeneration/compile checks, and pure checks are green from a
clean flake shell, with the pins recorded.

## 5. Upstream follow-ups (sc-http-lean)

Coordinated with the sc-http-lean maintainer: start on v0.33.0 (`55ecb905`) and move to v0.34.0
when tagged. Both asks below were pulled into the v0.34.0 wave as issues **#258** and **#259**
(dispatched as combined item N258), alongside #255/#256/#257; v0.34.0 releases when all land.

- **Typed HTTP/2 stream/reset cause in `TransportLeanin.Client` — #258, v0.34.0, not a v0.33.x
  patch.** Adding a constructor to the public `Client.Error` inductive can break exhaustive
  matches, so it ships in a minor release with contracts/docs. Agreed shape: preserve the typed
  protocol value (`streamProtocol (error : Http.H2.ProtocolError)`, or `Http.H2.StreamError` if
  hpack/transport classes are needed too; keep `h2ResponseFrameBudgetExceeded` for
  `.tooManyFrames`), retain the existing human-facing `toString` detail, and add replay-safe
  `unprocessed?` classification bound to the stream id matching `Http.Session.h2Unprocessed?`
  (`REFUSED_STREAM` 0x7 true, GOAWAY above the handle's stream id true, everything else false).
  Do not flatten to an integer or parse prose. We share a prototype `streamProtocol` patch against
  v0.33.0 for comparison/adaptation; sc-http-lean owns the final contract/fix. The existing
  `isResetStream` test helper in `TlsH2ClientContract` moves to the new constructor.
- **HTTPS H2 `.streaming` + `Request.bodySource` + `retainBody := false` contract — #259, v0.34.0.**
  sc-http-lean owns/registers it in `packages/transport-leanin/check/`; we send the Phase 0 draft
  (or a `.wantRead` peer trace/reproducer) for cross-check. Expected rows: response `.head`/`.data`
  before request `END_STREAM` while gated body pulls continue under credit; non-retaining
  per-stream credit withheld until `.data` consumption/ack with sibling/connection credit usable;
  trailers-only gives `.head` then `.end` with no `.trailers` and status in headers;
  cancel/deadline resets only that stream, finishes `BodyGate`, stops late offers, and the
  caller's stop/queue close unblocks `next` (do not require the adapter to interrupt a blocked
  `BodyReader.next`); interleaved burst avoids `tlsWriteHeld`/`.wantRead`. A real `.wantRead`
  during write on HTTPS bidi is treated as a bug to fix: report the exact peer trace/reproducer.
  Early workaround if hit: small/backpressured request chunks, consume/ack response DATA
  concurrently, avoid unmapped `postHandshakeAuth`, and classify write `.sendFailed` as retryable
  at the gRPC layer.
- **v0.34.0 wave:** #255 improves receive window/credit throughput (additive config/defaults),
  #256 makes retaining `.streaming` `maxBodyBytes` incremental, #257 adds async embedding helpers,
  #258 adds the typed reset cause and replay-safe predicate, #259 adds the HTTPS bidi contract. Do
  not hardcode 65,535-byte windows or per-frame credit cadence.

## 6. Deferred beyond the first client

- Server support: reuses `Grpc` framing/status/metadata and the `http-server-leanin` trailer-aware
  H2 routes; generated server registration is a separate generator item.
- Automatic retry/hedging, load balancing, health checking, reflection, channelz, xDS, ADC, ALTS,
  mTLS client identity beyond what `TransportLeanin.Client` already exposes, and gRPC-Web/Connect.
- Compression codecs beyond identity, request trailers, and streaming interactive APIs for the raw
  `TransportLeanin.H2.Outbound` h2c route (not part of the TLS client path).

## 7. Open decisions and risks

1. **RST_STREAM mapping.** The typed reset code is not exposed through
   `TransportLeanin.Client.StreamHandle` on v0.33.0; the upstream typed-cause addition is accepted
   for v0.34.0 as issue #258 (see section 5). While pinned to v0.33.0, map resets coarse
   (`UNAVAILABLE`/`INTERNAL`) with the adapter detail kept; do not parse prose long-term. Once
   v0.34.0 lands, switch to the typed cause and expose replay-safe `REFUSED_STREAM`/GOAWAY
   classification.
2. **Trailers-only detection.** A trailers-only response carries `grpc-status` in the initial
   HEADERS with END_STREAM; `.streaming` emits `.head` then `.end` with no `.trailers` event, and
   `Response.trailers` is empty. The classifier must read status from the head/headers, and a wire
   check must pin the behavior.
3. **Bidi transport route.** `.streaming` + `bodySource` + `retainBody := false` is selected and
   supported by the implementation, but the exact HTTPS H2 combination has no upstream contract;
   confirm it with our loopback TLS probe. `.duplex` is contract-tested (h2c) but retains the
   response body, applies the 1,024-frame budget, exposes only DATA through `next?`, and returns
   headers/trailers only at `await`; non-retaining duplex is not planned in v0.34.0.
4. **Stream API owner model.** Handles are owner-lane bound; `openStream` may be called from any
   worker lane of the client's executor, and every handle operation stays on the opening worker
   lane. Decide whether generated callers expose that lane rule directly or a worker-owned stream
   service for other lanes. Do not hide lane checks behind a generic `IO` wrapper; the request-body
   queue must wake a parked `BodyReader.next` on cancel since the transport cannot interrupt it.
5. **Deadline timer source.** Choose the LeanIn timer/clock integration and keep it injectable so
   deadline tests are deterministic.
6. **Generated module naming.** Align `protoc-gen-lean4-grpc` output paths/imports with
   `protoc-gen-lean4`'s `<prefix>` and proto-path-to-module rules in the first codegen check;
   mismatches there are build failures across every service.
7. **Dependency drift.** `sc-http-lean` v0.33.0 is pinned; start there and move to v0.34.0 when
   tagged. v0.34.0 work (#255 receive-window scaling/batched credit, #256 retaining body-bound
   timing, #257 additive async helpers) is additive and does not change `StreamKind`/`StreamHandle`/
   `retainBody` semantics, but avoid hardcoding 65,535-byte windows or per-frame WINDOW_UPDATE
   assumptions. Record the exact commit and re-run the interop matrix when moving the pin.
8. **HTTPS bidi coverage gap.** No v0.33.0 contract combines TLS request-body streaming with
   incremental response DATA, and `tlsWriteHeld` maps `Tls.Session.write` `.wantRead` to
   `.sendFailed` while one read arm owns the TLS session. Treat as a practical risk for long HTTPS
   bidi; test it explicitly and report any `.wantRead`-during-write failure upstream.
9. **Header-block limits.** Request HEADERS are not fragmented and response header lists are
   capped; large binary metadata must fail locally with a clear gRPC error rather than a connection
   loss.
