# Loopback cleartext Go gRPC peer behavior rows

The Go test file `tests/peers/cleartextpeer_contract_test.go` (package `peers_test`) runs the rows
below under the focused command:

```bash
cd "$PWD/tests/peers" && \
  GOPROXY=off GOSUMDB=off GOWORK=off GOTOOLCHAIN=local go test -run "^TestCleartext" -v ./...
```

Each row is an independent subtest (`G1` through `G6`) with its own cleartext peer and Go client.
Every row binds and connects only to loopback `127.0.0.1`. No row reaches an external network,
model, certificate, or third-party dependency; the client and framing helpers use the Go standard
library only.

## Fixtures

- **In-process loopback cleartext peer.** Each row starts
  `peers.StartGRPCPeer(peers.GRPCPeerOptions{Cleartext: true})`, listening on `127.0.0.1:0` and
  serving HTTP/2 prior knowledge with no TLS. The peer requires HTTP/2 (non-HTTP/2 requests are
  refused), supports the existing status/message/details/trailers-only/delay/echo metadata
  triggers, the OTLP unary path `/opentelemetry.proto.collector.traces.v1.TraceService/Export`,
  the `x-grpc-test-empty-response: 1` trigger (one zero-length gRPC frame followed by OK
  trailers), and connection observation through `peer.Connections()` and an optional JSONL
  connection log. The peer is closed in `t.Cleanup`.
- **Standard-library Go h2c client.** A `net/http` client whose `http.Transport` has `Proxy: nil`
  and an `http.Protocols` value with `SetUnencryptedHTTP2(true)` and `SetHTTP1(false)`, with no TLS
  configuration (`TLSClientConfig` is unset). Requests POST to `http://` + `peer.Addr()` + path
  with `Content-Type: application/grpc` and raw gRPC frames (`flag 0` + big-endian length +
  payload). Idle connections are closed in `t.Cleanup`. Rows asserting HTTP response state check
  `resp.ProtoMajor == 2` and `resp.TLS == nil`, proving cleartext prior-knowledge HTTP/2 rather
  than TLS or HTTP/1.
- **No mocks.** Rows drive the public loopback socket boundary of the real Go peer; no row
  inspects server handler internals or mocks an internal call.

## Base observation at `d83f0e6`

The nominated base revision is `d83f0e6ced7276dd03cbb712536adc38a6052da8`.

### Shared absence evidence (`new surface` rows)

At `d83f0e6` the loopback cleartext h2c peer boundary is absent under any name. The following
commands were run against the repository at the nominated base revision and against an isolated
throwaway extraction outside the repository (`git archive d83f0e6... | tar -x -C <tmp>`):

- `git grep -n -E 'Cleartext|SetUnencryptedHTTP2|UnencryptedHTTP2|GRPCMethodOTLPExport|x-grpc-test-empty-response|ConnLog' d83f0e6 -- tests/peers`
  returned no matches, exit status 1.
- `git show d83f0e6:tests/peers/grpcpeer.go` shows `GRPCPeerOptions` with only
  `Certificates *Certificates` (lines 42-44), `GRPCPeer` documented as a TLS HTTP/2 gRPC peer
  (line 46), and `StartGRPCPeer` serving with `p.srv.ServeTLS(ln, "", "")` (line 122). There is no
  `Cleartext` option, no `http.Protocols.SetUnencryptedHTTP2`, no connection counter or log, no
  OTLP path constant, and no `x-grpc-test-empty-response` trigger.
- `git show d83f0e6:tests/peers/helpers_test.go` shows the loopback Go HTTP client helper always
  setting `TLSClientConfig: certs.ClientTLSConfig()` (line 18) and building `https://` request URLs
  (line 58); no stdlib h2c client helper exists.
- `git show d83f0e6:tests/peers/cmd/grpcpeer/main.go` exposes only the `-cert-dir` flag and always
  creates and writes certificate files; there is no `-cleartext` or `-conn-log` flag.

No scenario in this contract can produce a pre-change assertion failure at base, because the
cleartext peer creation mode (`GRPCPeerOptions.Cleartext`), the stdlib h2c boundary, and the new
triggers/path constant do not exist to invoke. No reconstructed cut or waiver is staged.

### Detector-validity control (separate role, same detector)

On the same base tree, the same search detector finds existing peer symbols, establishing that the
search is effective rather than vacuous:

- `git grep -n 'StartGRPCPeer' d83f0e6 -- tests/peers/grpcpeer.go` matched exit status 0:
  `d83f0e6ced7276dd03cbb712536adc38a6052da8:tests/peers/grpcpeer.go:95:// StartGRPCPeer starts a gRPC interop peer on 127.0.0.1:0 using TLS ALPN h2.`
  and line 96 `func StartGRPCPeer(opts GRPCPeerOptions) (*GRPCPeer, error) {`.
- `git grep -n 'GRPCPeerOptions' d83f0e6 -- tests/peers/grpcpeer.go` matched exit status 0 at
  lines 40, 42 and 96.
- `git grep -n 'GRPCMethodUnary' d83f0e6 -- tests/peers/grpcpeer.go` matched exit status 0 at
  lines 20 and 354.

The Go test/build detector was shown green on an existing TLS peer test in the isolated base
extraction's `tests/peers` directory:

```bash
nix develop "path:$PWD" -c bash -c \
  "cd /tmp/cleartext-go-base-Uu0hHR/tests/peers && \
   GOPROXY=off GOSUMDB=off GOWORK=off GOTOOLCHAIN=local \
   go test -run '^TestGRPCUnaryAndMetadataEcho$' -v ./..."
```

Exit status 0, with `--- PASS: TestGRPCUnaryAndMetadataEcho (0.00s)` and
`ok  	leanin-grpc/tests/peers	0.006s`. This affirmative control is separate from the absence
evidence above.

### Equivalent-exposure check

Base `tests/peers` exposes only TLS loopback peers: `GRPCPeer` uses `ServeTLS`, the other loopback
fixtures (`rawpeer`, `statuspeer`, `resetpeer`) are TLS-only, and the Go client helpers configure
`TLSClientConfig` and `https://` URLs. A search of the base tree across `tests/peers`, `packages`
and `Grpc` for `SetUnencryptedHTTP2`, `UnencryptedHTTP2`, `Cleartext` and `SetHTTP1` returned no
matches (exit status 1). No cleartext HTTP/2 prior-knowledge server or client, no cleartext option
on `GRPCPeerOptions`, and no equivalent exposure under another name were found. Existing TLS peer
tests exercise a different transport boundary (TLS ALPN `h2`) and cannot serve the cleartext
loopback boundary.

All rows G1-G6 are therefore `new surface` at `d83f0e6` with this shared base observation; the
approved contract is pinned and green on the final worktree bytes.

## Rows

### G1 — Unary OK with empty response over cleartext h2c

- **Actor.** A standard-library Go h2c gRPC client using a fresh cleartext peer and an `http.Client`
  whose transport has `http.Protocols.SetUnencryptedHTTP2(true)` and `SetHTTP1(false)`, with no
  TLS.
- **Boundary.** POST `http://127.0.0.1:<port>/opentelemetry.proto.collector.traces.v1.TraceService/Export`
  with `Content-Type: application/grpc`, one framed non-empty request message, and metadata
  `x-grpc-test-empty-response: 1` against
  `peers.StartGRPCPeer(peers.GRPCPeerOptions{Cleartext: true})`.
- **Outcome.** HTTP status 200; `resp.ProtoMajor == 2`; `resp.TLS == nil`; after reading and
  closing the body, the body decodes to exactly one gRPC message with frame flag 0 and declared
  payload length 0 (5-byte frame with length 0), and `resp.Trailer.Get("Grpc-Status") == "0"`.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** In-process cleartext `GRPCPeer` on loopback with the empty-response trigger; no
  mocks of internals.
- **Row behavior.** Pass when HTTP status, cleartext HTTP/2 state, exactly one empty response
  frame, and OK trailer match; fail naming the first mismatch or response error.
- **Why.** The cleartext peer must serve a gRPC unary OK response whose single response message is
  zero bytes without TLS.

### G2 — Non-OK status over cleartext h2c

- **Actor.** A standard-library Go h2c gRPC client.
- **Boundary.** POST `http://127.0.0.1:<port>/leanin.grpc.test.Interop/Unary` with one framed
  request message and metadata `x-grpc-test-status: 5`, `x-grpc-test-message: not%20found`,
  `x-grpc-test-status-details-bin: Cg5ub3QgZm91bmQ=`, and `x-echo-k: v` against a fresh cleartext
  peer.
- **Outcome.** HTTP status 200; `resp.ProtoMajor == 2`; `resp.TLS == nil`; response body is empty
  (0 bytes); initial response header `x-echo-k` is `v`; after reading the body, trailing headers
  carry `grpc-status = 5`, `grpc-message = not%20found` (verbatim),
  `grpc-status-details-bin = Cg5ub3QgZm91bmQ=`, and `x-echo-k = v`.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** In-process cleartext `GRPCPeer` on loopback with the existing status/message/
  details/echo triggers; no mocks of internals.
- **Row behavior.** Pass when HTTP status, cleartext HTTP/2 state, empty body, initial echo header,
  and all four trailer fields match; fail naming the first mismatch.
- **Why.** Non-OK gRPC status and metadata must travel correctly over cleartext h2c in the Go
  stdlib peer representation.

### G3 — Trailers-only response over cleartext h2c

- **Actor.** A standard-library Go h2c gRPC client.
- **Boundary.** POST `http://127.0.0.1:<port>/leanin.grpc.test.Interop/Unary` with metadata
  `x-grpc-test-trailers-only: 1`, `x-grpc-test-status: 7`, `x-grpc-test-message: denied`,
  `x-grpc-test-status-details-bin: ZGV0YWls`, and `x-echo-t: yes` against a fresh cleartext peer.
- **Outcome.** HTTP status 200; `resp.ProtoMajor == 2`; `resp.TLS == nil`; empty response body
  (0 bytes); initial response headers carry content-type `application/grpc`, `grpc-status = 7`,
  `grpc-message = denied`, `grpc-status-details-bin = ZGV0YWls`, and `x-echo-t = yes`; no trailing
  headers (`len(resp.Trailer) == 0`).
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** In-process cleartext `GRPCPeer` on loopback with the trailers-only trigger,
  emitting a single initial HEADERS block with END_STREAM and no body; no mocks of internals.
- **Row behavior.** Pass when HTTP status, cleartext HTTP/2 state, empty body, initial headers,
  and empty trailer map match; fail naming the first mismatch.
- **Why.** Trailers-only status must be carried in the initial response head with END_STREAM and no
  trailing block over cleartext h2c.

### G4 — Deadline expiry over cleartext h2c

- **Actor.** A standard-library Go h2c gRPC client issuing a request with a short context
  deadline.
- **Boundary.** POST `http://127.0.0.1:<port>/leanin.grpc.test.Interop/Unary` with one framed
  request message and metadata `x-grpc-test-delay-ms: 5000` using `context.WithTimeout` (150 ms);
  then a follow-up unary request on the same client with no delay and a fresh context.
- **Outcome.** The delayed request's `client.Do` returns a non-nil error and the deadline is
  observable (`errors.Is(err, context.DeadlineExceeded)` or
  `errors.Is(ctx.Err(), context.DeadlineExceeded)`); no successful response is accepted. The
  follow-up request succeeds with HTTP 200, `resp.ProtoMajor == 2`, `resp.TLS == nil`, exactly one
  echoed message byte-equal to its payload, and `grpc-status = 0`. No elapsed wall-clock duration
  is asserted; bounded test waits only prevent hangs.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** In-process cleartext `GRPCPeer` on loopback with the delay trigger; per-row peer
  and client.
- **Row behavior.** Pass when the deadline request returns the context-deadline error and the
  follow-up echoes exactly with OK status; fail naming the observed error or follow-up mismatch.
- **Why.** An expiry deadline must terminate the delayed cleartext h2c request without poisoning
  the loopback peer or client for later calls.

### G5 — Cancellation over cleartext h2c

- **Actor.** A standard-library Go h2c gRPC client cancelling an in-flight request.
- **Boundary.** POST `http://127.0.0.1:<port>/leanin.grpc.test.Interop/Unary` with one framed
  request message and metadata `x-grpc-test-delay-ms: 5000` using `context.WithCancel`; the request
  is issued in a goroutine, the row waits briefly for it to be in flight without asserting elapsed
  time, then calls `cancel()`; then a follow-up unary request on the same client with no delay and
  a fresh context.
- **Outcome.** The cancelled request's `client.Do` returns a non-nil error and cancellation is
  observable (`errors.Is(err, context.Canceled)` or `errors.Is(ctx.Err(), context.Canceled)`); no
  successful response is accepted. The follow-up request succeeds with HTTP 200,
  `resp.ProtoMajor == 2`, `resp.TLS == nil`, exactly one echoed message byte-equal to its payload,
  and `grpc-status = 0`.
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** In-process cleartext `GRPCPeer` on loopback with the delay trigger; per-row peer
  and client.
- **Row behavior.** Pass when the cancelled request returns the cancellation error and the
  follow-up echoes exactly with OK status; fail naming the observed error or follow-up mismatch.
- **Why.** Cancellation must stop an in-flight cleartext h2c call without leaving the peer or
  client unusable.

### G6 — Connection reuse on `127.0.0.1` over cleartext h2c

- **Actor.** A standard-library Go h2c gRPC client sharing one `http.Client`/`http.Transport`
  across calls.
- **Boundary.** Three sequential POSTs to
  `http://127.0.0.1:<port>/opentelemetry.proto.collector.traces.v1.TraceService/Export` with
  distinct framed non-empty payloads, against one cleartext peer created with
  `peers.GRPCPeerOptions{Cleartext: true, ConnLogPath: <temp>/conn.jsonl}`; each request is a
  normal unary echo.
- **Outcome.** All three requests return HTTP 200 with `resp.ProtoMajor == 2` and `resp.TLS == nil`;
  each response body decodes to exactly one message byte-equal to its request payload and
  `grpc-status = 0`; `peer.Connections() == 1`; and the connection log contains exactly one
  non-empty JSONL line recording a loopback `127.0.0.1` peer (one accepted TCP connection).
- **Reachability.** `new surface`.
- **Base observation.** Shared absence evidence above; no pre-change observation.
- **Mock shape.** In-process cleartext `GRPCPeer` on loopback with `ConnLogPath` in `t.TempDir()`;
  per-row peer and client; the log is read while the peer is still open.
- **Row behavior.** Pass when all three echoes and OK statuses match and both connection
  observations report exactly one connection; fail naming the request mismatch or connection
  count.
- **Why.** A reused cleartext h2c channel must multiplex sequential unary calls over one loopback
  TCP connection.
