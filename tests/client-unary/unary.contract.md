# Client unary and call-abstraction behavior rows

The executable `client-unary-check` (`tests/client-unary/Check.lean`) runs the rows below against the
loopback fixtures and prints one line per row:

```
PASS <id>
FAIL <id>: <detail>
```

Every row is independent and sets up its own channel, call, and fixture state. The check exits
nonzero if any row reports `FAIL` or if a setup step cannot reach its row. The compile-only API check
is `tests/client-unary/ShapeCheck.lean`; it opens no socket and drives no peer.

## Fixtures

- **gRPC peer.** `tests/peers/cmd/grpcpeer`, started with `-cert-dir <per-run temp dir>` under the
  offline Go environment (`GOPROXY=off`, `GOSUMDB=off`, `GOWORK=off`, `GOTOOLCHAIN=local`) and a
  repository-root working directory. The child prints one JSON ready line
  `{addr, ca, cert, key}`; the check uses `ca` as the TLS trust anchor, `addr` as the channel authority,
  and terminates the child after the row by closing the peer's stdin (with a bounded wait, then kill).
- **HTTP status peer.** `tests/client-unary/statuspeer`, started with the same `-cert-dir` and offline
  environment protocol. It listens on `127.0.0.1:0` over TLS ALPN `h2`, answers `/notfound` with HTTP
  404 and `/unavailable` with HTTP 503 as plain text, and prints the same JSON ready line.
- **Loopback only.** Every socket binds or connects to `127.0.0.1`. No external network, public clock,
  or model is reached.

## Rows

### U1 — Unary OK round-trip

- **Actor.** A Lean caller holding a `GrpcLeanin.Channel` for the loopback gRPC peer.
- **Boundary.** `GrpcLeanin.unary` over TLS ALPN `h2` to `tests/peers/cmd/grpcpeer` at the unary
  method path, with one framed request payload.
- **Outcome.** The call returns a `UnaryResult` whose `info.status.code` is `.ok`, whose
  `info.trailersOnly` is false, and whose `payload` is byte-equal to the request payload. The peer
  receives exactly one message and replies with exactly one echo.
- **Row behavior.** `PASS U1` when the echoed payload and OK response match; `FAIL U1: <detail>` for a
  non-OK status, an error, a mismatched payload, or a trailers-only/OK inconsistency.
- **Why.** The unary projection must complete the basic TLS HTTP/2 request/response round trip.

### U2 — Non-OK status with percent-decoded message and raw details

- **Actor.** A Lean caller sending a unary request with test-control metadata.
- **Boundary.** `GrpcLeanin.unary` to the gRPC peer, with metadata `x-grpc-test-status: 5`,
  `x-grpc-test-message: not%20found`, `x-grpc-test-status-details-bin` carrying the binary details
  value, and `x-echo-note: present`.
- **Outcome.** The call fails with `Error.status`; its `status.code` is `.notFound`, its
  `status.message` is the percent-decoded `"not found"`, its `status.detailsBin` is the original raw
  details bytes, `trailersOnly` is false, and the echoed response metadata is present in the response
  headers and trailers.
- **Row behavior.** `PASS U2` when every field matches; `FAIL U2: <detail>` names the first mismatched
  field.
- **Why.** Status errors must carry the parsed status and response metadata, not prose.

### U3 — Trailers-only status classification

- **Actor.** A Lean caller sending a unary request with `x-grpc-test-trailers-only: 1` and a non-OK
  `x-grpc-test-status`.
- **Boundary.** `GrpcLeanin.unary` to the gRPC peer.
- **Outcome.** The call fails with `Error.status` classified trailers-only: `trailersOnly` is true and
  the status code and message come from the head headers (`grpc-status`/`grpc-message` in the initial
  response head).
- **Row behavior.** `PASS U3` when the typed error carries the expected code and `trailersOnly = true`;
  `FAIL U3: <detail>` otherwise.
- **Why.** A response with no body and status in the head must not be misread as a missing status or a
  protocol violation.

### U4 — Header and trailer metadata echo

- **Actor.** A Lean caller sending ASCII and binary metadata on a unary request.
- **Boundary.** `GrpcLeanin.unary` to the gRPC peer with `x-echo-foo: bar` and
  `x-echo-trace-bin` carrying the raw bytes `[0, 1, 2, 3]`.
- **Outcome.** The peer echoes both metadata entries in the response initial headers and in the
  trailers; the `UnaryResult.info.headers` and `UnaryResult.info.trailers` each decode `x-echo-foo` to
  the ASCII value `"bar"` and `x-echo-trace-bin` to the raw bytes `[0, 1, 2, 3]`.
- **Row behavior.** `PASS U4` when both entries are decoded identically in headers and trailers;
  `FAIL U4: <detail>` for a missing, mis-typed, or mis-decoded entry.
- **Why.** ASCII metadata stays ASCII, and `-bin` metadata round-trips through base64 to raw bytes in
  both metadata sections.

### U5 — Deadline expiry without wall-clock wait

- **Actor.** A Lean caller holding a channel to the gRPC peer.
- **Boundary.** `GrpcLeanin.unary` with a short `timeout?`, a manual `CallTime` whose `sleepNanos`
  returns immediately, and a peer request delayed by `x-grpc-test-delay-ms: 5000`.
- **Outcome.** The delayed call fails with `Error.status` code `.deadlineExceeded` with cause
  `.deadline`; a sibling unary call on the same channel with no delay succeeds with its echoed
  payload. No assertion reads elapsed wall-clock time; the deterministic clock fires the deadline.
- **Row behavior.** `PASS U5` when the delayed call returns `.deadlineExceeded` and the sibling
  succeeds; `FAIL U5: <detail>` otherwise.
- **Why.** Deadline expiry must be driven by the injected call clock and must not poison sibling
  streams on the same channel.

### U6 — Caller cancellation

- **Actor.** A Lean caller holding an open `GrpcLeanin.Call` on the owner lane.
- **Boundary.** `Call.open`/`Call.send`/`Call.closeSend`/`Call.cancel`/`Call.receiveNext` against a
  request delayed by `x-grpc-test-delay-ms: 5000`.
- **Outcome.** `Call.cancel` returns success; the call's subsequent receive/terminal outcome is
  `Error.status` code `.cancelled` with cause `.cancelled`; a sibling unary call on the channel
  succeeds with its echoed payload.
- **Row behavior.** `PASS U6` when cancellation produces the typed cancelled outcome and the sibling
  succeeds; `FAIL U6: <detail>` otherwise.
- **Why.** Caller cancellation must be typed and must stay scoped to the one call.

### U7 — Oversized send and receive refusal

- **Actor.** A Lean caller sending unary requests with explicit message-size limits.
- **Boundary.** `GrpcLeanin.unary`/`CallOptions.maxSendMessageBytes` and `maxReceiveMessageBytes`
  against the gRPC peer.
- **Outcome.** A payload larger than `maxSendMessageBytes` is refused before the wire with
  `Error.status` code `.resourceExhausted` and cause `.bodyLimit`; a payload accepted on send but
  larger than `maxReceiveMessageBytes` is refused with `Error.status` code `.resourceExhausted`; a
  sibling request under both limits succeeds and echoes its payload.
- **Row behavior.** `PASS U7` when both over-limit requests produce typed `resourceExhausted`
  failures and the under-limit sibling succeeds; `FAIL U7: <detail>` otherwise.
- **Why.** Both send and receive message bounds must refuse typed rather than truncating or reading an
  unbounded message.

### U8 — HTTP 404 mapping

- **Actor.** A Lean caller holding a channel to `tests/client-unary/statuspeer`.
- **Boundary.** `GrpcLeanin.unary` to path `/notfound`, which the fixture answers with HTTP 404 and a
  plain-text body.
- **Outcome.** The call fails with `Error.status` whose code is `.unimplemented`.
- **Row behavior.** `PASS U8` when the typed status error has code `.unimplemented`; `FAIL U8: <detail>`
  otherwise.
- **Why.** A non-200 HTTP response must map through the shared gRPC HTTP-status table.

### U9 — HTTP 503 mapping

- **Actor.** A Lean caller holding a channel to `tests/client-unary/statuspeer`.
- **Boundary.** `GrpcLeanin.unary` to path `/unavailable`, which the fixture answers with HTTP 503 and
  a plain-text body.
- **Outcome.** The call fails with `Error.status` whose code is `.unavailable`.
- **Row behavior.** `PASS U9` when the typed status error has code `.unavailable`; `FAIL U9: <detail>`
  otherwise.
- **Why.** A 503 response maps to the unavailable status code.

### U10 — Unreachable loopback server

- **Actor.** A Lean caller holding a channel to a loopback authority whose peer has already stopped.
- **Boundary.** `GrpcLeanin.unary` over TLS to the closed `127.0.0.1:<port>` authority.
- **Outcome.** The call fails with `Error.status` whose code is `.unavailable` and whose cause is
  `.transport failure detail` with `Grpc.mapTransportFailure failure = .unavailable`.
- **Row behavior.** `PASS U10` when the typed unavailable status carries a transport cause; `FAIL U10:
  <detail>` otherwise.
- **Why.** A refused loopback connection is a transport failure, not a raw IO exception or an
  unclassified status.

### U11 — Owner-lane refusal and owner isolation

- **Actor.** Two Lean callers sharing a two-worker executor: worker 0 opens a call and worker 1 acts on
  it from a foreign lane; separate foreign-executor and unbound controls act on the same call.
- **Boundary.** `Call.open` and owner-bound operations `Call.receiveNext`, `Call.terminal`,
  `Call.cancel`, and `Call.deadline` on a call opened on worker 0; `Call.send` and `Call.closeSend` are
  queue-only operations callable from any lane.
- **Outcome.** Worker 1's owner-bound operations each return `Error.ownerLane .wrongWorker`; a
  foreign-executor control returns `Error.ownerLane .wrongExecutor`; an unbound control returns
  `Error.ownerLane .unboundContext`. The foreign operations have no effect on the owner's call: a
  payload sent from worker 1 through the queue-only `Call.send` is still received by worker 0 after
  the foreign cancel/deadline attempts, and the owner's call terminates OK. No silent retry occurs.
- **Row behavior.** `PASS U11` when every foreign owner-bound operation is refused with the exact
  typed refusal and the owner still receives its response; `FAIL U11: <detail>` otherwise. The owner
  receiving its response after the foreign cancel attempts is the control that detects a shared-handle
  or silent-retry near-miss.
- **Why.** Owner-lane checks must be typed and must not mutate the owner's call from another lane.

### U12 — Bounded body queue wakes and late-send refusal

- **Actor.** A Lean IO caller holding a `GrpcLeanin.BodyQueue` and a `BodyReader` from
  `BodyQueue.toHttpSource`, observing queued reads and, on empty queues, a reader task parked in
  `next` with `GrpcLeanin.BodyQueue.parkedCount`.
- **Boundary.** `BodyQueue.new`, `send`, `closeSend`, `stop`, `toHttpSource`, `BodyReader.next`,
  `pendingCount`, and `parkedCount`.
- **Outcome.** With capacity 2, the third `send` returns `.error (.full 2)`. `BodyReader.next`
  returns an available queued entry immediately and parks only when no entry is available. On a fresh
  queue, `closeSend` drains queued pieces and then yields `.end`, and a late `send` returns
  `.error .closed`. On a fresh queue with a queued entry and no read started yet, `stop .close`
  discards queued entries (`pendingCount = 0`), refuses a late `send` with `.error .closed`, and a
  subsequent `reader.next` returns `.end`. On a fresh empty queue with a reader task calling `next`,
  the stop is issued only after polling `parkedCount` with a bounded watchdog until it is at least 1,
  proving the reader is parked; `stop .close` then wakes it with `.end`, leaves `parkedCount = 0`
  after the reader wakes, and refuses a late `send` with `.error .closed`. On another fresh empty
  queue, the same parked-count synchronization precedes `stop (.error "boom")`, which wakes it with
  `.error "boom"`, leaves `parkedCount = 0` after the reader wakes, and refuses a late `send` with
  `.error (.stopped "boom")`. The queued-discard, parked-`.end`, and parked-`.error` paths are
  checked on separate fresh queues as controls, so a lost wake or a shared stop flag cannot pass all.
- **Row behavior.** `PASS U12` when all queue wake, parked-count, capacity, and late-send outcomes
  match; `FAIL U12: <detail>` names the failing path (`full`, `closeSend`, `stop close discard`,
  `stop close parked`, or `stop error`).
- **Why.** A parked reader must always wake on close or stop, once, and later sends must be refused
  typed.

### U13 — Typed error mapping without prose parsing

- **Actor.** A Lean caller constructing `TransportLeanin.Error`, `TransportLeanin.Client.Error`, and
  `Http.Session.StreamPolicyFailure` values directly.
- **Boundary.** `Error.mapTransportError`, `Error.mapClientError`, `Error.mapStreamPolicyFailure`,
  `Error.code`, and `Error.message`, together with a constructed `Error.status` value.
- **Outcome.** A constructed `Error.status` retains its status code, message, raw details, response
  metadata, trailers-only flag, and cause through `Error.code`/`Error.message`. Mapping
  `receiveFailed` maps to `.streamReset` and `Grpc.mapTransportFailure` maps it to `.unavailable` for
  two different prose payloads, showing no prose parsing; `connectFailed` maps to `.connectionLost`;
  `protocolFailed .deadlineExpired` to `.deadlineExceeded`; `protocolFailed .cancelled` to
  `.cancelled`; a wire `bodyTooLarge` to `.bodyLimitExceeded`; other wire failures to
  `.protocolViolation`; `sendFailed` to `.sendFailed`. Client errors map `goAwayUnprocessed` to
  `.goAway` / `.unavailable`, `connectionLost` to `.connectionLost`, `h2ResponseFrameBudgetExceeded`
  to `.frameLimitExceeded` / `.resourceExhausted`, and lifecycle refusals to `.other`. Stream policy
  failures map owner refusals to `Error.ownerLane`, `bodyTooLarge` to a `resourceExhausted` status with
  cause `.bodyLimit`, `.stream .cancelled` to a `cancelled` status with cause `.cancelled`,
  `.stream .deadline` to `deadlineExceeded` with cause `.deadline`, transport failures through
  `Grpc.mapTransportFailure` with a `.transport` cause, and unsupported stream kinds to an internal
  status with a `.protocol` cause.
- **Row behavior.** `PASS U13` when every mapping and accessor matches; `FAIL U13: <detail>` names
  the failing mapping.
- **Why.** Typed failures and their coarse mappings must be decided by constructors, not by matching
  detail text.

### U14 — Parked body queue reader woken by send

- **Actor.** A Lean IO caller holding a `GrpcLeanin.BodyQueue` and a `BodyReader` from
  `BodyQueue.toHttpSource`, observing queued reads and, on empty queues, a reader task parked in
  `next` with `GrpcLeanin.BodyQueue.parkedCount`.
- **Boundary.** `BodyQueue.new`, `send`, `closeSend`, `toHttpSource`, `BodyReader.next`, and
  `parkedCount`.
- **Outcome.** On a fresh empty queue with capacity 4, a reader task parked in `next` wakes when
  `send` enqueues a piece: `send` returns `.ok ()`, the parked task completes with
  `.piece "wake-me"`, and `parkedCount` returns to 0 after the wake. After `closeSend`, the same
  reader's next read returns `.end`, and a late `send` returns `.error .closed`. On a separate
  fresh empty queue with capacity 4, a reader task parked in `next` wakes when `closeSend` closes
  the queue: the task completes with `.end`, `parkedCount` returns to 0 after the wake, and a late
  `send` returns `.error .closed`. The send-wake and closeSend-wake paths are checked on separate
  fresh queues, so a send-wake path and a closeSend-wake path are distinguished.
- **Row behavior.** `PASS U14` when both parked wakes and their late-send refusals match;
  `FAIL U14: <detail>` names the failing path (`send wake` or `closeSend wake`).
- **Why.** A parked reader must be woken by an arriving entry as well as by close.
