# leanin-grpc client roadmap

Status: implemented. The pure `Grpc` core, the `GrpcLeanin` LeanIn client (TLS default plus an
explicit cleartext h2c channel mode), the `protoc-gen-lean4-grpc` codegen package, the loopback
peers, the typed reset mapping, the generated-client interop matrix, and the documentation are in
the tree and their checks pass.
This file remains the design/decision record: layers, pins, decisions, order of work, and
historical notes for gRPC client support on LeanIn.

Pins the implementation is measured against:

- Lean `v4.35.0`.
- `sc-http-lean` `v0.34.2` (`705c54b8b8ded60cf364067d30e15096d7cffcb0`):
  `TransportLeanin.Client` / `Standalone` / `OriginPool`, `Http.H2`, `http-server-leanin`.
  `transport-leanin` is the same tag and commit and pins LeanIn `v0.35.0`
  (`919801f4aae2acb81992d727fce05d5dc84fe33e`) and `sc_tls` `v0.9.0`
  (`d6496a88f9a08288b9fb418a40144095175deb86`).
- `Lean-zh/protobuf` `v0.4.0` (`406da521c0ebb47207be28e3d9ef738de95a4dd3`), dependency
  `Lean-zh/binary` (`c1adb7380ea3a538cd800bc5974a1fa05d8b488e`); protobuf's `lean-toolchain`
  says 4.32.0 but the library and `protoc-gen-lean4` plugin build unchanged under 4.35.0.
- `protoc` from the flake (libprotoc 37.0 was exercised; the dependency's CI pins 35.0).
- gRPC over HTTP/2 (`PROTOCOL-HTTP2.md`), RFC 9113, `google.rpc.Status`.
- Released package version `0.2.0` (`leanin-grpc/0.2.0` default user-agent).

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
| Response trailers, incremental DATA, flow-control credit | `TransportLeanin.Client.StreamHandle` | `.streaming` with `retainBody := false` for server streams, client streams, and bidi streams; client and bidi streams supply a streamed `Request.bodySource` (`.duplex` was rejected; see section 3) |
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
  Transport["TransportLeanin.Client / Standalone (sc-http-lean v0.34.2)"]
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

Request metadata: `POST <scheme>://authority/<package.Service>/<Method>` (`https` for the default
`.tls` channel, `http` for an explicit `.cleartext` channel), `content-type:
application/grpc`, `te: trailers`, `user-agent`, `grpc-timeout` when a deadline is set,
`grpc-accept-encoding: identity` initially, and caller metadata. Pseudo-headers are refused;
`-bin` metadata is base64 encoded on send and decoded on receive.

Response classification rules live in the pure core and must cover: HTTP non-200 mapping, invalid
or missing `content-type`, missing `grpc-status`, status in initial headers (trailers-only), status
in trailing headers, `grpc-message` percent decoding, `grpc-status-details-bin` base64 decoding, and
transport failures. A zero-message unary response, or a server stream that ends before trailers,
is a protocol error, not an empty message. A single response message whose framed payload is zero
bytes is a valid message and yields `.payload = []` (checked over cleartext h2c for OTLP-style
empty response messages). `TransportLeanin.Client` confirms that a trailers-only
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

Do not use `PolicyStream.complete` as close-send: at the v0.33.0 starting point it was a `.ok ()`
no-op for `.awaitOnly` and `.duplex`; the request ends when the body reader reports `.end`.

### Bidirectional readiness

The selected transport mapping is **`.streaming` with a `bodySource` and `retainBody := false`**:

- `H2Connection.openRequest` accepts a `bodySource` for any kind and runs the body worker off-lane;
  `.streaming` + `retainBody := false` submits non-retaining, emits `.head` / non-empty `.data` /
  non-empty `.trailers` / `.end`, withholds stream credit until each DATA piece is acknowledged,
  and does not count non-retaining DATA against the 1,024-frame response budget. Request body
  pulls and response events interleave on HTTP/2.
- The upstream contract `transport-leanin-https-h2-streaming-contract` (issue #259, shipped in
  sc-http-lean v0.34.0) now drives HTTPS H2 + `bodySource` + non-retaining `.streaming`
  interleaving on a loopback TLS peer: response DATA before request END_STREAM, concurrent
  `next?` and body pulls under credit, trailers-only, and cancellation waking a parked body
  reader. The project cross-check on v0.34.0 observed ST1–ST12 and RT1–RT5 green, with
  `.wantRead` none observed; the upstream C-peer executable itself was not invoked, and no
  production TLS fix is claimed.
- `.duplex` is not the bidi mapping; it is the rejected mapping. `effectiveRetain := retainBody || kind != .streaming` makes it
  always retaining; `next?` returns only `.piece (.data bytes)`, headers/status/trailers arrive
  only via the terminal `await`, and the 1,024-frame retaining budget applies to it as a
  connection-level `h2ResponseFrameBudgetExceeded` refusal. No non-retaining duplex exists in
  v0.34.0 (`#128` is later and policy-shaped).

Design constraints that shaped the call abstraction:

- The pure core exposes incremental `Grpc.encodeMessage` / `Grpc.feedChunk` / `Grpc.finish`
  operations, never a `Request → Response` or whole-message-only primitive.
- The call abstraction is a bidirectional call from the start: `send(message)`, `closeSend`,
  receive-next-message, terminal status/headers/trailers, `cancel`, `deadline`. Unary,
  server-streaming and client-streaming calls are projections of that abstraction; unary is not
  the primitive the other shapes are bolted onto.
- The body source, send queue, receive loop and decoder are independent of the transport kind, so
  the adapter's `StreamKind` mapping is the only place where `.streaming` and `.duplex` would
  differ; the implementation selects `.streaming` with `Request.bodySource` and
  `retainBody := false` for every streaming shape.
- Owner-lane checks stay on the call/handle operations and the send path only enqueues into a
  thread-safe bounded queue, so send and receive can be driven concurrently without moving the
  handle off its opening lane.

### Deadlines, cancellation, errors

- `StreamHandle.deadline` is a caller-delivered signal, not a timer. `GrpcLeanin` owns the timer
  (injected sleep/clock for deterministic checks), sends `grpc-timeout`, and delivers `deadline` on
  expiry; the resulting status is `DEADLINE_EXCEEDED`.
- Caller cancellation resets only that stream and returns `CANCELLED`; sibling streams stay usable.
- `TransportLeanin.Client.Error.goAwayUnprocessed` is preserved on the gRPC error for later
  retry policy. At the v0.33.0 starting point the Client facade's `StreamHandle` exposed no
  `unprocessed?` field (its public operations were `streamId?`, `next?`, `await`, `complete`,
  `cancel`, `deadline`); v0.34.0 (#258) adds `Error.unprocessedFor?` and the owner-checked
  `StreamHandle.unprocessed?`. No automatic retry in the first client.
- Transport errors map to gRPC status codes in one table in the pure core (`UNAVAILABLE` for
  connection loss/GOAWAY, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED` for body/frame limits), with the
  adapter error preserved as the cause.
- Typed `RST_STREAM` mapping: at v0.33.0 `errorOfStreamOutcome` in
  `TransportLeanin.Client.H2Connection` rendered a reset as
  `.transport (.receiveFailed "HTTP/2 protocol refusal: ...")`, `Client.Error` had no reset
  constructor, and the Client facade flattened `ProtocolError.reset code` to prose. That
  motivated upstream #258, which shipped in sc-http-lean v0.34.0. `GrpcLeanin.Error` now maps
  typed `Http.H2.ProtocolError` reset codes without prose parsing (CANCEL 0x8 → `CANCELLED`,
  REFUSED_STREAM 0x7 → `UNAVAILABLE`, ENHANCE_YOUR_CALM 0xB → `RESOURCE_EXHAUSTED`,
  INADEQUATE_SECURITY 0xC → `PERMISSION_DENIED`, other codes → `INTERNAL`) and GOAWAY to
  `UNAVAILABLE`, keeping the typed cause. `Grpc/ErrorMap.lean` retains only the legacy coarse
  `receiveFailed`/`streamReset` row for untyped transport failures.

## 4. Work items

### 0. Scaffold and pins

- Flake on Lean 4.35.0 with `protoc`, a C compiler, OpenSSL, and libuv; `lakefile.lean` requiring
  `sc-http-lean` at `v0.34.0` and `Lean-zh/protobuf` at `v0.4.0`, plus their transitive pins.
  (Historical: the scaffold started on `v0.33.0`; U1 bumped it to `v0.34.0`.)
- `lean-toolchain`, `LICENSE` (Apache-2.0), `NOTICE`/`THIRD_PARTY` for `Lean-zh/protobuf` and
  `Lean-zh/binary` (MIT) and any adapted `RileyBetts/lean-grpc` material (Apache-2.0), and
  `AGENTS.md` with toolchain and check commands.
- Smoke checks: `lake build` of the empty core; compile a generated message module with
  `protoc-gen-lean4`; build and run `protoc-gen-lean4` under 4.35 with the pinned `protoc`; import
  `TransportLeanin.Client` and compile a minimal program.
- Bidi transport probe/contract: against a loopback TLS HTTP/2 peer, open `.streaming` with
  `bodySource` + `retainBody := false` and verify response DATA arrives before request
  END_STREAM, `.head` / `.data` / `.trailers` / `.end` ordering, flow-control
  credit/backpressure, trailers-only (`.head` then `.end`), and that after cancel/deadline the
  stream resets, `BodyGate` finishes, late body offers are dropped, and a caller stop/queue close
  unblocks a parked `BodyReader.next` (the adapter does not force-interrupt that plain `IO` read).
  Upstream #259 shipped this contract as `transport-leanin-https-h2-streaming-contract` in
  v0.34.0; the project cross-check observed ST1–ST12 and RT1–RT5 green with `.wantRead` none
  observed, without invoking the upstream C-peer executable and without claiming a production TLS
  fix.
- Loopback interop oracle resolved as stdlib-only Go in `tests/peers`: Go `net/http` HTTP/2 + TLS,
  no `grpc-go`, no `grpcio`; certificates are generated per run, the peer binds an ephemeral
  `127.0.0.1` port, and the go env is offline (`GOPROXY=off GOSUMDB=off GOWORK=off
  GOTOOLCHAIN=local`). The sc-http-lean loopback certificates are test-only and are not reused.

Exit: reproducible `nix develop -c lake build`; dependency pins checked by a manifest/import check.

### 1. Pure gRPC core (`Grpc`)

- Status enum 0-16 plus unknown numeric preservation; `Grpc.Status.detailsBin : Option ByteArray`
  carries raw `grpc-status-details-bin` bytes, with optional details supplied via
  `Status.error`.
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
  connection. The TLS combination is supported on v0.34.0 (#259); a non-retaining duplex mode is
  not needed.
- Wire check against the interop peer for all three shapes, including a bidi echo with interleaved
  messages and a zero-message stream. The HTTPS request-body streaming path is exercised by the
  generated-client interop matrix and the client streaming check; #259 shipped the upstream
  contract and the project cross-check observed `.wantRead` none during write, with the upstream
  C-peer executable not invoked.
- Stream handle type surface recorded for callers: owner-bound `LeanIn.Task.Async` handles whose
  response-side operations run on the channel's owner worker lane, while streaming `send` /
  `closeSend` are queue-only and may run from any lane; cancel/deadline drop queued sends and close
  the body queue.

Exit: all four RPC shapes pass over one TLS connection; connection reuse across calls and streams
holds; no sibling is reset by one stream's error.

### 4. Service-stub codegen

- `protoc-gen-lean4-grpc`: protoc plugin reading raw `CodeGeneratorRequest` from stdin and writing
  `CodeGeneratorResponse`; supports the same `lean4_prefix` naming as `protoc-gen-lean4`, and one
  output module per generated service beside the message module (a proto file with at least one
  service gets `<stem>Grpc.lean`, matching the `Lean-zh/protobuf` module layout).
- Read message type, field, enum, oneof, service, method, and streaming flags from the descriptor;
  reject unsafe Lean identifiers and name collisions; deterministic output with no timestamps or
  absolute paths; emit an error response, not a nonzero process exit, for generation errors.
- Generated client surface (emit all four shapes from the first generator version):
  - a per-service client record holding the channel;
  - unary method returning `Async (Except GrpcLeanin.Error Reply)`;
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
  consumer (raw details bytes are already exposed as `Grpc.Status.detailsBin`); status message
  percent-decoding edge cases; error metadata round-trip.
- Channel close/drain semantics and connection reuse under concurrent calls; clean cancellation of
  queued work; no leaked timers or body-worker tasks.
- Metadata size limits documented and enforced before the request HEADERS block hits the peer
  `MAX_FRAME_SIZE` (no request CONTINUATION fragmentation in the pinned client; response header
  lists cap at 65,536 octets and HPACK table at 4,096).
- Compression: identity only in the first release; `grpc-accept-encoding` and compressed flag
  parsing reserved for a following item (`gzip` decode, then encode).
- Interop matrix report and README/codegen documentation with exact pins and reproducible
  commands; update `NOTICE`/`THIRD_PARTY`.
- `sc-http-lean` v0.34.0 shipped the HTTP/2 flow-control/window work (`#255`, `#256`, `#257`);
  do not bake window defaults into tests or public API, and the interop matrix asserts no window
  constants.

Exit: the loopback matrix, codegen regeneration/compile checks, and pure checks are green from a
clean flake shell, with the pins recorded.

## 5. Upstream follow-ups (sc-http-lean)

Coordinated with the sc-http-lean maintainer. **sc-http-lean v0.34.0 was released at
`cff057467fd38cd71c49d1e35ba64775f06e69f1`** (LeanIn v0.34.1, sc_tls v0.9.0); **U1 landed**,
pinning every manifest that resolves it to v0.34.0. Historically the build started on v0.33.0
(`55ecb905`) and stayed there until U1. The v0.34.0 wave carried #255/#256/#257 plus both gRPC
asks (#258/#259, dispatched as N258).

- **Typed HTTP/2 stream/reset cause in `TransportLeanin.Client` — #258, shipped in v0.34.0.**
  `Client.Error` gains `streamProtocol (error : Http.H2.ProtocolError)` for peer protocol/reset
  causes, keeping the human-facing `toString` detail and `h2ResponseFrameBudgetExceeded`;
  `Error.unprocessedFor?` and the owner-checked `StreamHandle.unprocessed?` give replay-safe
  classification for `REFUSED_STREAM` (reset 7) and GOAWAY above `lastStreamId`. Existing reset
  assertions match `.streamProtocol (.reset code)`; the contract is
  `transport-leanin-client-h2-protocol-error-contract`. U1 landed and maps `CANCEL`,
  `REFUSED_STREAM`, `ENHANCE_YOUR_CALM`, and `INADEQUATE_SECURITY` from the typed cause without
  parsing prose; the legacy coarse `receiveFailed` row remains only for untyped transport
  failures.
- **HTTPS H2 `.streaming` + `Request.bodySource` + `retainBody := false` contract — #259, shipped
  in v0.34.0.** `transport-leanin-https-h2-streaming-contract` drives a loopback TLS peer and pins
  early `.head`/`.data` before request `END_STREAM` under credit, `WINDOW_UPDATE` timing and
  sibling reuse, headers-only (`.head` then `.end`, no `.trailers`), cancel/deadline scoping with
  a parked reader, and a TLS KeyUpdate burst probe. The project cross-check observed ST1–ST12 and
  RT1–RT5 green on v0.34.0 with `.wantRead` none observed; the upstream C-peer executable itself
  was not invoked, and no production TLS fix is claimed. Caller note remains: cancel/deadline do
  not force-interrupt a blocked `BodyReader.next`, so the adapter closes its queue/stop flag.
- **v0.34.0 wave outcome:** #255 receive window/credit throughput, #256 incremental
  `maxBodyBytes` on retaining `.streaming`, #257 async embedding helpers, #258 typed reset cause
  and replay-safe predicate, #259 HTTPS bidi contract. Do not hardcode 65,535-byte windows or
  per-frame credit cadence.

## 6. Deferred beyond the first client

- Server support: reuses `Grpc` framing/status/metadata and the `http-server-leanin` trailer-aware
  H2 routes; generated server registration is a separate generator item.
- Automatic retry/hedging, load balancing, health checking, reflection, channelz, xDS, ADC, ALTS,
  mTLS client identity beyond what `TransportLeanin.Client` already exposes, and gRPC-Web/Connect.
- Compression codecs beyond identity, request trailers, and streaming interactive APIs for the raw
  `TransportLeanin.H2.Outbound` h2c route (not part of the TLS client path).

## 7. Open decisions and risks

1. **RST_STREAM mapping.** At the v0.33.0 starting point the typed reset code was not exposed
   through `TransportLeanin.Client.StreamHandle` and the facade flattened resets to prose; that
   motivated upstream issue #258, which shipped in v0.34.0 (see section 5). `GrpcLeanin.Error`
   maps typed `Http.H2.ProtocolError` reset codes (`CANCEL`, `REFUSED_STREAM`,
   `ENHANCE_YOUR_CALM`, `INADEQUATE_SECURITY`, other codes `INTERNAL`) and GOAWAY to gRPC
   statuses without prose parsing, keeping the typed cause; `Grpc/ErrorMap.lean` retains the
   legacy coarse `receiveFailed` row only for untyped transport failures.
2. **Trailers-only detection.** A trailers-only response carries `grpc-status` in the initial
   HEADERS with END_STREAM; `.streaming` emits `.head` then `.end` with no `.trailers` event, and
   `Response.trailers` is empty. The classifier reads status from the head/headers, and loopback
   rows I8 and the client checks pin the behavior.
3. **Bidi transport route.** `.streaming` + `bodySource` + `retainBody := false` is the selected
   route and supports the HTTPS H2 combination; upstream #259 shipped the contract
   `transport-leanin-https-h2-streaming-contract` in v0.34.0, and the project cross-check observed
   ST1–ST12 and RT1–RT5 green with `.wantRead` none observed (the upstream C-peer executable was
   not invoked; no production TLS fix is claimed). `.duplex` remains the rejected mapping: it is
   contract-tested (h2c) but retains the response body, applies the 1,024-frame budget, exposes
   only DATA through `next?`, and returns headers/trailers only at `await`; non-retaining duplex
   does not exist in v0.34.0.
4. **Stream API owner model.** Handles are owner-lane bound; `openStream` may be called from any
   worker lane of the client's executor, and every handle operation stays on the opening worker
   lane. Generated callers state the lane rule directly in doc comments: open the call and invoke
   response-side operations on the channel's owner worker lane, while `send` and `closeSend` on
   streaming handles are queue-only and may run from any lane. Lane checks stay typed rather than
   hidden behind a generic `IO` wrapper; the request-body queue wakes a parked `BodyReader.next`
   on cancel since the transport cannot interrupt it.
5. **Deadline timer source.** Deadline expiry uses the LeanIn timer/clock integration and stays
   injectable (`CallTime` with a manual clock) so deadline tests are deterministic; the matrix
   row I9 uses injected manual time and no wall-clock assertion.
6. **Generated module naming.** `protoc-gen-lean4-grpc` output paths and imports align with
   `protoc-gen-lean4`'s `<prefix>` and proto-path-to-module rules, pinned by the codegen fixture
   checks and the generated interop modules.
7. **Dependency drift.** `sc-http-lean` is pinned at v0.34.2
   (`705c54b8b8ded60cf364067d30e15096d7cffcb0`) with LeanIn v0.35.0
   (`919801f4aae2acb81992d727fce05d5dc84fe33e`), materialized in root `lake-manifest.json` and
   `flake.lock`. The earlier v0.34.0 work (#255 receive-window scaling/batched credit, #256
   retaining body-bound timing, #257 additive async helpers, #258 typed reset cause, #259 HTTPS
   bidi contract) is additive and does not change `StreamKind`/`StreamHandle`/`retainBody`
   semantics, but avoid hardcoding 65,535-byte windows or per-frame WINDOW_UPDATE assumptions. A
   pin change records the exact commit, updates every manifest that resolves it, and reruns the
   interop matrix and checks.
8. **HTTPS bidi coverage gap.** Historically no v0.33.0 contract combined TLS request-body
   streaming with incremental response DATA, and `tlsWriteHeld` mapped `Tls.Session.write`
   `.wantRead` to `.sendFailed` while one read arm owned the TLS session. Issue #259 shipped the
   HTTPS contract in v0.34.0 and the project cross-check observed no `.wantRead` during write;
   the upstream C-peer executable was not invoked, so the cross-check remains project-side and
   claims no production TLS fix.
9. **Header-block limits.** Request HEADERS are not fragmented and response header lists are
   capped; large binary metadata must fail locally with a clear gRPC error rather than a connection
   loss.
10. **Cleartext h2c channel mode.** `ChannelSecurity` (`.tls` default, `.cleartext`) is selected
    explicitly through `ChannelConfig.security`; `ChannelConfig.authority` remains a bare
    `host[:port]` authority. `.cleartext` parses the authority under `http://`, builds
    `TransportLeanin.Client.Config` with `protocol := .http2` and an empty TLS config, and accepts
    `localhost:4317` / `127.0.0.1:4317` with no certificates. `.tls` never falls back to
    cleartext; `Channel.openStream` refuses a request whose URL scheme does not match the channel
    security with a typed protocol error before transport, and `Grpc.RequestSpec.scheme` carries
    `https` or `http`. The cleartext path is HTTP/2 prior knowledge (not HTTP/1.1 Upgrade) and is
    for trusted/loopback endpoints; TLS remains the remote path. Unary over h2c is covered by the
    `h2c-check` rows H1a–H12b and the loopback cleartext Go peer rows G1–G6; h2c streaming parity
    remains out of scope.

## 8. Work DAG

The work DAG started on `sc-http-lean` v0.33.0: F0, P1, T0, A1, A2 and G1 proceeded before the
upstream pin bump. U1 was the pin-bump item for released sc-http-lean v0.34.0 (commit
`cff057467fd38cd71c49d1e35ba64775f06e69f1`, #258/#259), and has landed. X1 followed U1 and
closed the interop matrix and documentation. The JSON below is the historical item/amendment
record and is left untouched.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "P1 adds the Grpc Lake target in lakefile.lean, which F0 owned and landed; no item is in flight",
      "changes": [
        {
          "item": "P1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Grpc.lean",
            "Grpc",
            "tests/core"
          ],
          "to": [
            "Grpc.lean",
            "Grpc",
            "tests/core",
            "lakefile.lean"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 3,
      "source": "#proposal",
      "reason": "P1 wiki doc-gap: X1 final documentation must own AGENTS.md build/check commands and ROADMAP status/API prose; both stale after P1 lands",
      "changes": [
        {
          "item": "X1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "tests/interop",
            "README.md"
          ],
          "to": [
            "tests/interop",
            "README.md",
            "AGENTS.md",
            "ROADMAP.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 4,
      "source": "#proposal",
      "reason": "A1 must wire packages/client-leanin into the root Lake build; root lakefile.lean is owned by landed P1 and no A1/T0 item touches it",
      "changes": [
        {
          "item": "A1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/client-leanin/lakefile.lean",
            "packages/client-leanin/GrpcLeanin/Call.lean",
            "packages/client-leanin/GrpcLeanin/Channel.lean",
            "packages/client-leanin/GrpcLeanin/Body.lean",
            "packages/client-leanin/GrpcLeanin/Error.lean",
            "packages/client-leanin/GrpcLeanin/Unary.lean",
            "tests/client-unary"
          ],
          "to": [
            "packages/client-leanin/lakefile.lean",
            "packages/client-leanin/GrpcLeanin/Call.lean",
            "packages/client-leanin/GrpcLeanin/Channel.lean",
            "packages/client-leanin/GrpcLeanin/Body.lean",
            "packages/client-leanin/GrpcLeanin/Error.lean",
            "packages/client-leanin/GrpcLeanin/Unary.lean",
            "tests/client-unary",
            "lakefile.lean"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 5,
      "source": "#proposal",
      "reason": "A2 streaming checks need a linked lean_exe target in root lakefile.lean (A1's unary check established lake env lean --run does not link LeanIn/sc_tls externs); A1 is landed and no A2 item is in flight",
      "changes": [
        {
          "item": "A2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/client-leanin/GrpcLeanin.lean",
            "packages/client-leanin/GrpcLeanin/Stream.lean",
            "tests/client-streaming"
          ],
          "to": [
            "packages/client-leanin/GrpcLeanin.lean",
            "packages/client-leanin/GrpcLeanin/Stream.lean",
            "tests/client-streaming",
            "lakefile.lean"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 6,
      "source": "#proposal",
      "reason": "U1 pin bump must update flake.nix's sc-http-lean input URL (currently v0.33.0) alongside flake.lock/lakefile manifests; F0 landed and no U1 item is in flight",
      "changes": [
        {
          "item": "U1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "lakefile.lean",
            "flake.lock",
            "lake-manifest.json",
            "packages/client-leanin/lakefile.lean",
            "packages/client-leanin/GrpcLeanin/Error.lean"
          ],
          "to": [
            "lakefile.lean",
            "flake.nix",
            "flake.lock",
            "lake-manifest.json",
            "packages/client-leanin/lakefile.lean",
            "packages/client-leanin/GrpcLeanin/Error.lean"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 7,
      "source": "#proposal",
      "reason": "U1 evidence requires loopback typed reset mapping checks; add tests/reset/ to U1 scope before further work",
      "changes": [
        {
          "item": "U1",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "lakefile.lean",
            "flake.nix",
            "flake.lock",
            "lake-manifest.json",
            "packages/client-leanin/lakefile.lean",
            "packages/client-leanin/GrpcLeanin/Error.lean"
          ],
          "to": [
            "lakefile.lean",
            "flake.nix",
            "flake.lock",
            "lake-manifest.json",
            "packages/client-leanin/lakefile.lean",
            "packages/client-leanin/GrpcLeanin/Error.lean",
            "tests/reset"
          ]
        }
      ]
    },
    {
      "revision": 8,
      "source": "#proposal",
      "reason": "U1 wiki high doc-gap: stale Grpc/ErrorMap.lean comment must be corrected with the v0.34.0 typed reset mapping; grant U1 the comment file",
      "changes": [
        {
          "item": "U1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "lakefile.lean",
            "flake.nix",
            "flake.lock",
            "lake-manifest.json",
            "packages/client-leanin/lakefile.lean",
            "packages/client-leanin/GrpcLeanin/Error.lean",
            "tests/reset"
          ],
          "to": [
            "lakefile.lean",
            "flake.nix",
            "flake.lock",
            "lake-manifest.json",
            "packages/client-leanin/lakefile.lean",
            "packages/client-leanin/GrpcLeanin/Error.lean",
            "tests/reset",
            "Grpc/ErrorMap.lean"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 9,
      "source": "#proposal",
      "reason": "U1 wiki medium doc-gap: THIRD_PARTY.md carries stale v0.33.0 pin; X1 final documentation needs ownership of it",
      "changes": [
        {
          "item": "X1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "tests/interop",
            "README.md",
            "AGENTS.md",
            "ROADMAP.md"
          ],
          "to": [
            "tests/interop",
            "README.md",
            "AGENTS.md",
            "ROADMAP.md",
            "THIRD_PARTY.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 10,
      "source": "#proposal",
      "reason": "X1 interop matrix executes a generated client over TLS LeanIn; needs a linked lean_exe target in root lakefile.lean (established by A1/A2/U1 checks); U1 landed and no X1 item is in flight",
      "changes": [
        {
          "item": "X1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "tests/interop",
            "README.md",
            "AGENTS.md",
            "ROADMAP.md",
            "THIRD_PARTY.md"
          ],
          "to": [
            "tests/interop",
            "README.md",
            "AGENTS.md",
            "ROADMAP.md",
            "THIRD_PARTY.md",
            "lakefile.lean"
          ],
          "basis": "boundary"
        }
      ]
    }
  ],
  "collector": "dag/grpc-client",
  "base": "main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop -c lake build",
  "interfaces": [
    {
      "id": "CORE",
      "name": "pure gRPC protocol core",
      "owner": "P1",
      "surface": [
        "Grpc.lean",
        "Grpc/Status.lean",
        "Grpc/Metadata.lean",
        "Grpc/Framing.lean",
        "Grpc/Head.lean",
        "Grpc/Response.lean",
        "Grpc/ErrorMap.lean"
      ]
    },
    {
      "id": "PEER",
      "name": "loopback gRPC and raw HTTP/2 TLS peer harness",
      "owner": "T0",
      "surface": [
        "tests/peers/"
      ]
    },
    {
      "id": "CALL",
      "name": "GrpcLeanin call abstraction, channel, body source, errors and unary",
      "owner": "A1",
      "surface": [
        "packages/client-leanin/GrpcLeanin/Call.lean",
        "packages/client-leanin/GrpcLeanin/Channel.lean",
        "packages/client-leanin/GrpcLeanin/Body.lean",
        "packages/client-leanin/GrpcLeanin/Error.lean",
        "packages/client-leanin/GrpcLeanin/Unary.lean"
      ]
    },
    {
      "id": "STREAM",
      "name": "GrpcLeanin streaming surface and root module",
      "owner": "A2",
      "surface": [
        "packages/client-leanin/GrpcLeanin.lean",
        "packages/client-leanin/GrpcLeanin/Stream.lean"
      ]
    },
    {
      "id": "GEN",
      "name": "protobuf message and gRPC service stub generator",
      "owner": "G1",
      "surface": [
        "codegen/",
        "tests/codegen/"
      ]
    }
  ],
  "settlements": [],
  "items": [
    {
      "id": "F0",
      "title": "Foundation and pinned build",
      "outcome": "leanin-grpc is a Lean 4.35.0 Lake package with a Nix dev shell providing protoc, Go, Python, a C compiler, OpenSSL and libuv; the root package requires sc-http-lean v0.33.0 and Lean-zh/protobuf v0.4.0 with materialized pins, license/notice files and AGENTS.md build/check instructions; a smoke module importing Protobuf and TransportLeanin.Client compiles and lake build succeeds.",
      "dependsOn": [],
      "ownedPaths": [
        "flake.nix",
        "flake.lock",
        "lean-toolchain",
        "lakefile.lean",
        "lake-manifest.json",
        ".gitignore",
        "AGENTS.md",
        "LICENSE",
        "NOTICE",
        "THIRD_PARTY.md",
        "tests/smoke/"
      ],
      "profile": "Focused",
      "workflow": "build-first",
      "evidence": [
        "nix develop -c lake build",
        "nix develop -c lake env lean tests/smoke/Smoke.lean imports Protobuf and TransportLeanin.Client and compiles",
        "flake.lock and lake-manifest.json pin sc-http-lean v0.33.0 (55ecb905), Lean-zh/protobuf v0.4.0 (406da52), LeanIn v0.34.1 and sc_tls v0.9.0",
        "shell probes report lean 4.35.0, protoc version, go version, python3 version and cc"
      ],
      "commit": "build: scaffold the Lean package and pinned toolchain"
    },
    {
      "id": "P1",
      "title": "Pure gRPC protocol core",
      "outcome": "Grpc is a pure core with no IO or protobuf dependency: status 0-16 plus unknown numeric preservation and raw grpc-status-details-bin bytes, validated ASCII and binary metadata with grpc-message percent and -bin base64 codecs, incremental 5-byte message framing across arbitrary DATA chunk boundaries, request head construction, response classification including trailers-only status in initial headers, grpc-timeout formatter/parser with injected clock, and an abstract transport-failure mapping table with coarse reset mapping.",
      "dependsOn": [
        "F0"
      ],
      "ownedPaths": [
        "Grpc.lean",
        "Grpc",
        "tests/core",
        "lakefile.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "tests/core checks cover every status and header/HTTP-status rule, trailers-only, percent and base64 edge cases and malformed inputs",
        "framing vectors cover every split point of a multi-message stream and reject reserved flags and oversized messages",
        "golden request heads and timeout formatting/parsing with injected clock",
        "checks use no sockets, peers or IO and pass with nix develop -c lake env lean --run tests/core/Check.lean"
      ],
      "commit": "grpc: add the pure protocol core"
    },
    {
      "id": "T0",
      "title": "Loopback gRPC and raw HTTP/2 TLS peers",
      "outcome": "tests/peers provides a pinned offline-loopback gRPC interop peer serving unary, server-streaming, client-streaming and bidi shapes with metadata echo, non-OK status, trailers-only and deadline behavior, plus a raw HTTP/2 TLS peer helper for wire-level checks; certificates are generated per run, and the harness uses 127.0.0.1 ephemeral ports with no public network.",
      "dependsOn": [
        "F0"
      ],
      "ownedPaths": [
        "tests/peers/"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "peer build and self-test commands run from nix develop -c with vendored or flake-provided dependencies",
        "gRPC peer exercises all four shapes, metadata echo, status errors, trailers-only and deadline expiry on an ephemeral loopback port",
        "raw HTTP/2 TLS peer completes a handshake with a per-run generated certificate and records frames for wire assertions"
      ],
      "commit": "tests: add loopback gRPC and HTTP/2 TLS peers"
    },
    {
      "id": "A1",
      "title": "LeanIn call abstraction and unary client",
      "outcome": "The GrpcLeanin package over TransportLeanin.Client v0.33.0 exposes a bidirectional-ready call abstraction (call options, metadata, owner-lane rule, bounded queue-backed body source whose blocked next wakes on caller stop/close, cancel/deadline, typed status errors, coarse reset mapping) and executes unary calls over TLS ALPN h2.",
      "dependsOn": [
        "F0",
        "P1",
        "T0"
      ],
      "consumes": [
        "CORE",
        "PEER"
      ],
      "ownedPaths": [
        "packages/client-leanin/lakefile.lean",
        "packages/client-leanin/GrpcLeanin/Call.lean",
        "packages/client-leanin/GrpcLeanin/Channel.lean",
        "packages/client-leanin/GrpcLeanin/Body.lean",
        "packages/client-leanin/GrpcLeanin/Error.lean",
        "packages/client-leanin/GrpcLeanin/Unary.lean",
        "tests/client-unary",
        "lakefile.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "unary loopback checks over TLS against the T0 gRPC peer cover OK, non-OK status, trailers-only, metadata echo, deadline expiry, caller cancel, oversized message, HTTP 404/503 mapping and unreachable server",
        "foreign owner-lane calls are refused typed and not retried silently",
        "body-source queue wakes a parked BodyReader.next on caller stop/close and late sends are refused",
        "call abstraction types and operations cover send, closeSend, receive-next, terminal status and cancel/deadline for all four shapes"
      ],
      "commit": "transport: add the LeanIn call abstraction and unary client"
    },
    {
      "id": "A2",
      "title": "Streaming and bidirectional client",
      "outcome": "GrpcLeanin exports the complete client surface and executes server-streaming, client-streaming and bidirectional RPCs over HTTPS HTTP/2 using .streaming with Request.bodySource and retainBody := false, incremental message decoding, credit/backpressure, half-close, per-stream cancel/deadline, and sibling isolation; the TLS interleaving contract and all streaming shapes pass against the loopback peers.",
      "dependsOn": [
        "F0",
        "P1",
        "T0",
        "A1"
      ],
      "consumes": [
        "CORE",
        "PEER",
        "CALL"
      ],
      "ownedPaths": [
        "packages/client-leanin/GrpcLeanin.lean",
        "packages/client-leanin/GrpcLeanin/Stream.lean",
        "tests/client-streaming",
        "lakefile.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "raw HTTP/2 TLS peer check confirms HTTPS .streaming + bodySource + retainBody := false delivers response head/data before request END_STREAM, emits .head/.data/.trailers/.end, withholds stream credit until data consumption, and keeps sibling/connection credit usable",
        "trailers-only yields .head then .end with no .trailers and status in headers",
        "cancel/deadline resets only that stream, finishes BodyGate, drops late offers, and caller stop/queue close unblocks a parked next; any .wantRead during write is reported with the peer trace",
        "server-streaming, client-streaming and bidi checks against the gRPC peer cover echo, zero-message streams, half-close, backpressure, concurrent traffic and connection reuse"
      ],
      "commit": "transport: add streaming and bidirectional gRPC calls"
    },
    {
      "id": "G1",
      "title": "Message and service-stub codegen",
      "outcome": "codegen contains protoc-gen-lean4-grpc, a protoc plugin that reads CodeGeneratorRequest and writes CodeGeneratorResponse, generates Lean message modules through Lean-zh/protobuf's protoc-gen-lean4 and emits deterministic service clients for all four RPC shapes against the CALL/STREAM surface with matching lean4_prefix module naming, unsafe-identifier and collision refusal, and compile-verified checked-in fixtures.",
      "dependsOn": [
        "F0",
        "P1",
        "A1",
        "A2"
      ],
      "consumes": [
        "CORE",
        "CALL",
        "STREAM"
      ],
      "ownedPaths": [
        "codegen/",
        "tests/codegen/"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "protoc-gen-lean4-grpc generates fixtures from checked-in .proto inputs containing unary, server-streaming, client-streaming and bidi services",
        "deterministic regeneration produces no diff and contains no timestamps or absolute paths",
        "generated message modules compile under Lean 4.35.0 and generated service modules compile against GrpcLeanin",
        "unsafe identifiers, name collisions and malformed requests produce a CodeGeneratorResponse error with a clean process exit"
      ],
      "commit": "codegen: add protobuf message and gRPC service stub generation"
    },
    {
      "id": "U1",
      "title": "sc-http-lean v0.34.0 pin and typed reset mapping",
      "outcome": "The build pins sc-http-lean v0.34.0 across every manifest that resolves it; GrpcLeanin consumes the upstream #258 typed HTTP/2 stream/reset cause and replay-safe unprocessed predicate, maps CANCEL, REFUSED_STREAM, ENHANCE_YOUR_CALM and INADEQUATE_SECURITY reset codes to gRPC statuses without prose parsing, and records the cross-check of the upstream #259 HTTPS bidi contract.",
      "dependsOn": [
        "F0",
        "A1",
        "A2"
      ],
      "consumes": [
        "CORE",
        "CALL",
        "STREAM"
      ],
      "ownedPaths": [
        "lakefile.lean",
        "flake.nix",
        "flake.lock",
        "lake-manifest.json",
        "packages/client-leanin/lakefile.lean",
        "packages/client-leanin/GrpcLeanin/Error.lean",
        "tests/reset",
        "Grpc/ErrorMap.lean"
      ],
      "overlap": "serialize",
      "overlapNote": "shares root pin manifests and Error.lean with F0/A1/A2, which land first; U1 is dispatched only after the upstream v0.34.0 pin is communicated",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "upstream sc-http-lean v0.34.0 tag exists and flake.lock plus lake-manifest.json materialize the pin",
        "typed reset mapping checks cover CANCEL, REFUSED_STREAM, ENHANCE_YOUR_CALM, INADEQUATE_SECURITY and GOAWAY unprocessed classification on loopback peers",
        "the mapping consumes typed Http.H2.ProtocolError values and contains no prose parsing",
        "nix develop -c lake build and the client checks pass on the v0.34.0 pin"
      ],
      "commit": "transport: pin sc-http-lean v0.34.0 and map typed resets"
    },
    {
      "id": "X1",
      "title": "Generated client interop matrix and documentation",
      "outcome": "The generated helloworld-shaped client runs against the interop peer over TLS HTTP/2 for all four RPC shapes on a reused connection, the interop matrix and upstream #259 cross-check outcome are recorded, and README.md documents the pinned versions, build and check commands with reproducible examples.",
      "dependsOn": [
        "T0",
        "A1",
        "A2",
        "G1",
        "U1"
      ],
      "consumes": [
        "CORE",
        "PEER",
        "CALL",
        "STREAM",
        "GEN"
      ],
      "ownedPaths": [
        "tests/interop",
        "README.md",
        "AGENTS.md",
        "ROADMAP.md",
        "THIRD_PARTY.md",
        "lakefile.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "tests/interop runs a generated client through unary, server-streaming, client-streaming and bidi RPCs against the T0 gRPC peer over TLS on one connection",
        "matrix rows cover metadata, non-OK status, trailers-only, deadline and cancel; no test hardcodes receive-window defaults",
        "README commands are executed from a clean flake shell and match the recorded evidence",
        "previous pinned checks and codegen regeneration checks pass on the final collector tip"
      ],
      "commit": "tests: add the generated client interop matrix and docs"
    }
  ]
}
```
