# Client streaming and bidirectional behavior rows

The executable `client-streaming-check` (`tests/client-streaming/StreamingCheck.lean`) runs the rows
below against the loopback fixtures and prints one line per row:

```
PASS <id>
FAIL <id>: <detail>
```

Every row is independent and sets up its own channel, call, and fixture state. The check exits
nonzero if any row reports `FAIL` or if a setup step cannot reach its row. The compile-only API
check is `tests/client-streaming/ShapeCheck.lean`; it opens no socket and drives no peer.

## Fixtures

- **gRPC peer.** `tests/peers/cmd/grpcpeer`, started with `-cert-dir <per-run temp dir>` under the
  offline Go environment (`GOPROXY=off`, `GOSUMDB=off`, `GOWORK=off`, `GOTOOLCHAIN=local`) and a
  repository-root working directory. The child prints one JSON ready line
  `{addr, ca, cert, key}`; the check uses `ca` as the TLS trust anchor, `addr` as the channel authority,
  and terminates the child after the row by closing the peer's stdin (with a bounded wait, then kill).
  The peer serves the gRPC test method paths `/ServerStream`, `/ClientStream`, and `/BidiEcho` and the
  request metadata triggers `x-grpc-test-count`, `x-grpc-test-delay-ms`, `x-grpc-test-trailers-only`,
  `x-grpc-test-status`, `x-grpc-test-message`, and `x-echo-*`.
- **Raw HTTP/2 TLS peer.** `tests/peers/cmd/rawpeer`, started with `-cert-dir <per-run temp dir>` and
  `-frames <per-run temp dir>/frames.jsonl` under the same offline environment and ready-line
  protocol. The script paths `/script/early`, `/script/echo`, `/script/trailers-only`, and
  `/script/reset` return `text/plain` responses. The frame log records ordered HTTP/2 frames with
  direction, sequence, type, flags, stream ID, decoded headers, and payload; frame assertions run
  after peer teardown and log flush.
- **Loopback only.** Every socket binds or connects to `127.0.0.1`. No external network, public clock,
  or model is reached. Synchronization uses the ready line, `BodyQueue.parkedCount`, operation
  completion, and ordered teardown frame logs; watchdogs only bound setup hangs.

## Rows

### ST1 — Server-streaming OK echo and terminal metadata

- **Actor.** A Lean caller holding a `GrpcLeanin.Channel` for the loopback gRPC peer.
- **Boundary.** `ServerStream.open`, `ServerStream.receiveNext`, and `ServerStream.terminal` on
  `/ServerStream` with request metadata `x-grpc-test-count: 3` and `x-echo-meta: stream-metadata`.
- **Outcome.** `ServerStream.open` sends the single request payload `P0` and half-closes. Three
  successive `receiveNext` calls each return `some` payload byte-equal to `P0` in order, followed by
  `.ok none`. `terminal` returns a `Grpc.ResponseInfo` with `status.code = .ok`,
  `trailersOnly = false`, and the echoed `x-echo-meta: stream-metadata` entry in both response headers
  and trailers.
- **Row behavior.** `PASS ST1` when all payloads, the end-of-stream, and the terminal metadata match;
  `FAIL ST1: <detail>` names the mismatched field.
- **Why.** Server streaming must deliver every framed message incrementally in order and read the
  terminal trailers.

### ST2 — Server-streaming zero-message stream

- **Actor.** A Lean caller holding a `GrpcLeanin.Channel` for the loopback gRPC peer.
- **Boundary.** `ServerStream.open`, `ServerStream.receiveNext`, and `ServerStream.terminal` on
  `/ServerStream` with request metadata `x-grpc-test-count: 0`.
- **Outcome.** The first `receiveNext` returns `.ok none`; `terminal` returns a `Grpc.ResponseInfo`
  with `status.code = .ok` and `trailersOnly = false`.
- **Row behavior.** `PASS ST2` when the stream ends with no message and an OK terminal status;
  `FAIL ST2: <detail>` otherwise.
- **Why.** A zero-message stream is valid and not a protocol error.

### ST3 — Client-streaming echo, half-close, and late-send refusal

- **Actor.** A Lean caller holding a `GrpcLeanin.Channel` for the loopback gRPC peer.
- **Boundary.** `ClientStream.open`, `ClientStream.send`, `ClientStream.closeSend`, and
  `ClientStream.reply` on `/ClientStream`, with three distinct request payloads `P1`, `P2`, `P3`.
- **Outcome.** The peer, which replies only after request EOF, returns a `UnaryResult` whose `payload`
  is byte-equal to `P1 ++ P2 ++ P3` and whose `info.status.code = .ok`. A further `ClientStream.send`
  after the reply is refused with a typed `Error.status` whose code is `.failedPrecondition` or
  `.cancelled`.
- **Row behavior.** `PASS ST3` when the concatenated reply, OK status, and late-send refusal match;
  `FAIL ST3: <detail>` otherwise.
- **Why.** Client streaming must frame multiple messages, half-close, receive the single reply, and
  refuse late sends.

### ST4 — Client-streaming zero-message stream

- **Actor.** A Lean caller holding a `GrpcLeanin.Channel` for the loopback gRPC peer.
- **Boundary.** `ClientStream.open`, `ClientStream.closeSend`, and `ClientStream.reply` on
  `/ClientStream` with no request messages.
- **Outcome.** `reply` returns a `UnaryResult` whose `payload.size = 0` and whose
  `info.status.code = .ok`.
- **Row behavior.** `PASS ST4` when the reply is empty with an OK terminal status; `FAIL ST4: <detail>`
  otherwise.
- **Why.** Zero request messages still half-close and yield the peer's single empty reply.

### ST5 — Client-streaming bounded-send backpressure

- **Actor.** A Lean caller holding a `GrpcLeanin.Channel` for the loopback gRPC peer.
- **Boundary.** `ClientStream.open`, `ClientStream.send`, `ClientStream.cancel`, and a sibling
  `ServerStream` call on the same channel; the client-stream call carries
  `x-grpc-test-delay-ms: 60000` so the peer delays before reading.
- **Outcome.** A bounded pump of 16 KiB payloads attempts up to 64 sends: at least one send succeeds,
  and before the cap the bounded queue/window path returns a typed `Error.status` with code
  `.resourceExhausted` and cause `.bodyLimit` (no silent drop). `ClientStream.cancel` returns `.ok ()`;
  a further send returns a typed `Error.status` refusal; a sibling server-stream call on the same
  channel completes with its exact payload and OK terminal status.
- **Row behavior.** `PASS ST5` when the typed refusal occurs within the cap with at least one accepted
  send, cancel succeeds, the late send is refused, and the sibling completes; `FAIL ST5: <detail>`
  otherwise, including when the cap is reached without a typed refusal.
- **Why.** Bounded queue and flow-control backpressure must surface typed rather than dropping or
  blocking forever.

### ST6 — Bidirectional interleaved echo and client half-close

- **Actor.** A Lean caller holding a `GrpcLeanin.Channel` for the loopback gRPC peer.
- **Boundary.** `BidiCall.open`, `BidiCall.send`, `BidiCall.receiveNext`, `BidiCall.closeSend`, and
  `BidiCall.terminal` on `/BidiEcho`.
- **Outcome.** After sending `P1`, `receiveNext` returns `P1` while the send side is still open (no
  `closeSend` yet). After sending `P2`, `receiveNext` returns `P2`. After `closeSend`, `receiveNext`
  returns `.ok none`, and `terminal` returns OK with `trailersOnly = false`.
- **Row behavior.** `PASS ST6` when both interleaved echoes, the end-of-stream, and the OK terminal
  status match; `FAIL ST6: <detail>` otherwise.
- **Why.** Bidirectional calls must interleave request sends and response receives over one stream and
  honor half-close.

### ST7 — Bidirectional zero-message stream

- **Actor.** A Lean caller holding a `GrpcLeanin.Channel` for the loopback gRPC peer.
- **Boundary.** `BidiCall.open`, `BidiCall.closeSend`, `BidiCall.receiveNext`, and `BidiCall.terminal`
  on `/BidiEcho` with no sends.
- **Outcome.** `receiveNext` returns `.ok none` and `terminal` returns OK with `trailersOnly = false`.
- **Row behavior.** `PASS ST7` when the stream ends with no message and an OK terminal status;
  `FAIL ST7: <detail>` otherwise.
- **Why.** A zero-message bidirectional half-close completes cleanly.

### ST8 — Concurrent streaming traffic and `.wantRead` trace capture

- **Actor.** A Lean caller holding one `GrpcLeanin.Channel` with `maxConnections = 1` running
  concurrent server-streaming, client-streaming, and bidirectional calls against the loopback gRPC
  peer.
- **Boundary.** Concurrent `ServerStream`, `ClientStream`, and `BidiCall` calls on distinct payloads
  on one channel.
- **Outcome.** Every stream returns its own exact payloads and OK status with no cross-stream mixing:
  the server stream yields its exact payload and OK terminal; the client stream's single reply equals
  the concatenation of its sent payloads; the bidirectional call echoes each sent payload in order and
  terminates OK. Any transport error detail containing `wantRead` (case-insensitive) is recorded with
  peer output; otherwise an explicit `none observed` line is recorded.
- **Row behavior.** `PASS ST8` when all three calls complete with their own exact payloads and
  statuses; `FAIL ST8: <detail>` otherwise, naming any captured `.wantRead` detail.
- **Why.** Concurrent calls must not interfere, and any transport `.wantRead`-during-write observation
  must be reported.

### ST9 — gRPC trailers-only status in initial headers

- **Actor.** A Lean caller holding a `GrpcLeanin.Channel` for the loopback gRPC peer.
- **Boundary.** `ServerStream.open` on `/ServerStream` with request metadata
  `x-grpc-test-trailers-only: 1`, `x-grpc-test-status: 3`, `x-grpc-test-message: bad`, and
  `x-echo-note: present`.
- **Outcome.** The receive outcome is a typed `Error.status` with `status.code = .invalidArgument`,
  `status.message = "bad"`, `trailersOnly = true`, and `trailers` empty. The response headers carry
  the echoed non-reserved metadata `x-echo-note: present` and do not contain a reserved `grpc-status`
  framing header entry. No message is delivered.
- **Row behavior.** `PASS ST9` when the typed error carries the trailers-only status, the echoed
  non-reserved header, and no reserved `grpc-status` header metadata; `FAIL ST9: <detail>` otherwise.
- **Why.** Trailers-only status lives in the initial headers and must classify without a missing-status
  or body error; reserved `grpc-*` framing headers are represented by the status fields rather than
  response metadata.

### ST10 — Per-stream cancel isolation and late-offer refusal

- **Actor.** A Lean caller holding one `GrpcLeanin.Channel` for the loopback gRPC peer.
- **Boundary.** Two concurrent calls on one channel: a target bidirectional call with
  `x-grpc-test-delay-ms: 5000` on `/BidiEcho`, and a sibling `ServerStream` call on `/ServerStream`.
- **Outcome.** Cancelling the target returns `.ok ()`; the target's `receiveNext` and `terminal`
  return a typed `Error.status` with code `.cancelled` and cause `.cancelled`; a late
  `BidiCall.send` returns a typed refusal; the sibling server stream completes with its own exact
  payload and OK terminal status.
- **Row behavior.** `PASS ST10` when cancellation is typed, the late send is refused, and the sibling
  completes; `FAIL ST10: <detail>` otherwise.
- **Why.** Cancellation must be typed, scoped to one stream, and drop late offers without poisoning
  siblings.

### ST11 — Per-stream deadline isolation using injected time

- **Actor.** A Lean caller holding one `GrpcLeanin.Channel` for the loopback gRPC peer.
- **Boundary.** Two calls on one channel: a target bidirectional call with a short `timeout?`, a manual
  `CallTime` whose sleeper returns immediately, and `x-grpc-test-delay-ms: 5000` on `/BidiEcho`; and a
  sibling `ServerStream` call on `/ServerStream`.
- **Outcome.** The target's `receiveNext` returns a typed `Error.status` with code
  `.deadlineExceeded` and cause `.deadline`; the sibling completes with its exact payload and OK
  terminal status. No assertion reads elapsed wall-clock time.
- **Row behavior.** `PASS ST11` when the deadline is delivered by the injected clock and the sibling
  succeeds; `FAIL ST11: <detail>` otherwise.
- **Why.** Deadline expiry must be driven by the injectable call clock and scoped to one stream.

### ST12 — Streaming projection owner-lane rule

- **Actor.** Two Lean callers sharing a two-worker executor: worker 0 opens the streaming handles and
  worker 1, a foreign executor's lane, and an unbound context act on them.
- **Boundary.** `ServerStream`, `BidiCall`, and `ClientStream` operations on handles opened on worker 0,
  including foreign-lane `ServerStream.receiveNext`, `BidiCall.receiveNext`, `BidiCall.terminal`,
  `BidiCall.cancel`, `BidiCall.deadline`, and `ClientStream.reply`; foreign-executor and unbound
  controls; and queue-only `send`/`closeSend` called from a foreign lane.
- **Outcome.** Each foreign owner-bound operation returns typed `Error.ownerLane` with the exact
  refusal (`wrongWorker`, `wrongExecutor`, or `unboundContext`). A foreign `ClientStream.reply` may
  perform its documented idempotent queue half-close but consumes no response message or terminal
  state and causes no reset or cancel of the owner's call; the owner's later operation completes with
  the peer's response and OK terminal status. A foreign `send`/`closeSend` on a separate open handle
  still enqueues and the owner completes it with the exact echoed payload and OK status.
- **Row behavior.** `PASS ST12` when every refusal is exact, the owner operations complete, and the
  foreign queue operations are accepted; `FAIL ST12: <detail>` otherwise.
- **Why.** Streaming projections must preserve the owner-lane boundary without silent retry; `reply`'s
  owner check is its owner-bound receive/terminal step.

### RT1 — Raw TLS early response and transport event order

- **Actor.** A Lean caller holding a `GrpcLeanin.Channel` and a `GrpcLeanin.BodyQueue` request body
  source against the loopback raw HTTP/2 TLS peer.
- **Boundary.** `Channel.openStream` with kind `.streaming`, `BodyQueue.toHttpSource` as
  `request.bodySource`, `retainBody := false`, and `followRedirects := false` on `/script/early`;
  `TransportLeanin.Client.StreamHandle.next?`.
- **Outcome.** With the request body send side still open, the first `next?` returns `.head` with
  status 200 and exact response headers, and the second returns `.data` with the exact payload
  `"early"` before request END_STREAM is sent. After `BodyQueue.closeSend`, `next?` returns
  `.trailers` with `x-script: early`, then `.end`, then `.ok none`. The teardown frame log shows the
  response HEADERS and DATA before the client request's END_STREAM frame and the response trailers
  HEADERS with END_STREAM after it.
- **Row behavior.** `PASS RT1` when both the event sequence and frame order match; `FAIL RT1: <detail>`
  otherwise.
- **Why.** The HTTPS non-retaining streaming route must deliver an early response before the request
  body ends.

### RT2 — Raw TLS trailers-only head-to-end shape

- **Actor.** A Lean caller holding a `GrpcLeanin.Channel` and a `GrpcLeanin.BodyQueue` request body
  source against the loopback raw HTTP/2 TLS peer.
- **Boundary.** The same `.streaming` non-retaining transport setup on `/script/trailers-only`;
  `StreamHandle.next?`.
- **Outcome.** The first `next?` returns `.head` with status 200 and header `x-script: trailers-only`;
  the second returns `.end` (no `.trailers` event); the third returns `.ok none`. The teardown frame
  log shows exactly one response HEADERS frame with END_STREAM and no response DATA or separate
  trailers HEADERS.
- **Row behavior.** `PASS RT2` when the event sequence and frame log match; `FAIL RT2: <detail>`
  otherwise.
- **Why.** A trailers-only response must not synthesize a trailers event.

### RT3 — Response stream credit withheld until consumption; sibling and connection credit usable

- **Actor.** A Lean caller holding one `GrpcLeanin.Channel` with `maxConnections = 1` and
  `GrpcLeanin.BodyQueue` request body sources against the loopback raw HTTP/2 TLS peer on
  `/script/echo`.
- **Boundary.** Two simultaneous `.streaming` non-retaining streams on one connection plus a consumed
  control stream; `StreamHandle.next?`, `StreamHandle.cancel`, and the peer's recorded frame log.
- **Outcome.** Stream A sends its request chunks and consumes `.head` plus exactly one `.data` piece
  while further response DATA stays unread; sibling B opens on the same channel, completes with its
  exact echoed payload and `x-script: echo` trailers, and its request stream ID is distinct from A
  and the control. The consumed control stream's recorded client WINDOW_UPDATE frames acknowledge
  exactly its consumed DATA octets. Stream A's recorded client WINDOW_UPDATE credit is only for its
  consumed DATA piece, with no stream WINDOW_UPDATE for unconsumed DATA; connection-level credit
  stays restored so B completes while A's stream credit is withheld.
- **Row behavior.** `PASS RT3` when the consumed events, exact control increment, stream A withheld
  credit, sibling completion, and distinct stream IDs match; `FAIL RT3: <detail>` otherwise.
- **Why.** Non-retaining streaming must acknowledge per consumed piece and must not starve siblings
  or the connection when one stream withholds credit.

### RT4 — Cancel and deadline reset scope, body gate, late offers, parked next

- **Actor.** Two Lean callers on one `GrpcLeanin.Channel` with `GrpcLeanin.BodyQueue` request body
  sources against the loopback raw HTTP/2 TLS peer on `/script/echo`: a target stream whose body
  reader is parked on an empty queue and a sibling stream.
- **Boundary.** `StreamHandle.cancel` on one target stream and `StreamHandle.deadline` on a fresh
  target stream; `BodyQueue.parkedCount`, `BodyQueue.stop`, `BodyQueue.send`, and the peer's ordered
  frame log.
- **Outcome.** Before each action, `BodyQueue.parkedCount` for the target queue is at least 1. After
  `StreamHandle.cancel` and, separately, `StreamHandle.deadline`, the teardown frame log shows
  RST_STREAM frames only for the two target stream IDs and none for the sibling streams, with no late
  request DATA on either target. Sibling streams complete with their exact echoed payloads and
  `x-script: echo` trailers on the same connection. Caller `BodyQueue.stop (.error ...)` wakes the
  cancel target's parked reader with `.error`, and `BodyQueue.stop .close` wakes the deadline target's
  parked reader with `.end`; each leaves `parkedCount = 0`. A late `BodyQueue.send` after each stop
  returns the typed refusal (`.stopped` or `.closed` respectively).
- **Row behavior.** `PASS RT4` when the reset scope, no-late-DATA, sibling completion, parked wake
  outcomes, and late-send refusals match; `FAIL RT4: <detail>` otherwise.
- **Why.** Cancel and deadline must reset only the target stream, finish body admission, drop late
  offers, and never leak a parked body read.

### RT5 — Concurrent raw TLS request-body streaming and `.wantRead` trace

- **Actor.** A Lean caller holding one `GrpcLeanin.Channel` with `maxConnections = 1` and concurrent
  `GrpcLeanin.BodyQueue` request body sources against the loopback raw HTTP/2 TLS peer on
  `/script/echo`.
- **Boundary.** Three concurrent `.streaming` non-retaining streams on one connection, each sending
  request chunks and reading its response events concurrently; the peer's recorded frame log.
- **Outcome.** All three streams complete with exact echoed data byte-equal to the bytes sent and
  `x-script: echo` trailers, with no frame corruption and distinct request stream IDs. Any transport
  error detail containing `wantRead` (case-insensitive) is captured and printed with the peer frame
  trace, or an explicit `none observed` line is recorded; the row fails if a stream fails because of
  `.wantRead` during write.
- **Row behavior.** `PASS RT5` when every stream echoes its exact data and trailers and the `.wantRead`
  observation is recorded; `FAIL RT5: <detail>` otherwise.
- **Why.** Concurrent HTTPS request-body streaming must be exercised and any TLS `.wantRead` behavior
  reported with the wire trace.
