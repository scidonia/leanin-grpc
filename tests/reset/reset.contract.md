# Reset-code and GOAWAY-unprocessed behavior rows

The executable `reset-check` (`tests/reset/ResetCheck.lean`) runs rows R1–R7 against the loopback
fixture and prints one line per row:

```
PASS <id>
FAIL <id>: <detail>
```

The pure file `tests/reset/TypedCheck.lean` runs rows T1–T4 without sockets and prints the same
`PASS`/`FAIL` format, exiting nonzero when any row fails. Every row asserts behavior through the
public `GrpcLeanin.Error` surface; no check parses prose.

## Fixture

- **Reset peer.** `tests/reset/resetpeer` is started with `-cert-dir <per-run temp dir>` under the
  offline Go environment (`GOPROXY=off`, `GOSUMDB=off`, `GOWORK=off`, `GOTOOLCHAIN=local`) and a
  repository-root working directory. It listens on `127.0.0.1:0` over TLS ALPN `h2` using
  `peers.StartRawPeer`, generates fresh per-run certificates, and prints one JSON ready line
  `{addr, ca, cert, key}`. Its scripts are `/reset/cancel` (`RST_STREAM` 0x8), `/reset/refused`
  (`0x7`), `/reset/calm` (`0xb`), `/reset/security` (`0xc`), `/reset/default` (`0x2`), and
  `/goaway/unprocessed` (GOAWAY with last-stream identifier 0 and no reset or response).
- **Loopback only.** Every socket binds or connects to `127.0.0.1`. No external network, public
  clock, or model is reached. Synchronization uses the ready line and ordered teardown; watchdogs
  bound setup hangs only.

## Rows R1–R7 (`reset-check`)

The actor for R1–R6 is a Lean caller holding a `GrpcLeanin.Channel` on one executor worker against
the reset peer. The boundary is the public `GrpcLeanin.unary` call surface over
`TransportLeanin.Client`; the caller observes the returned `GrpcLeanin.Error` through
`Error.code` and the existing `ErrorCause` shape.

- **R1 — CANCEL reset maps to `.cancelled`.**
  Boundary: `GrpcLeanin.unary` to `/reset/cancel` (`RST_STREAM` 0x8).
  Outcome: `Error.code == .cancelled`, and the cause is not the coarse
  `.transport .streamReset _`.
- **R2 — REFUSED_STREAM reset maps to `.unavailable`.**
  Boundary: `GrpcLeanin.unary` to `/reset/refused` (`RST_STREAM` 0x7).
  Outcome: `Error.code == .unavailable`, and the cause is not the coarse
  `.transport .streamReset _`.
- **R3 — ENHANCE_YOUR_CALM reset maps to `.resourceExhausted`.**
  Boundary: `GrpcLeanin.unary` to `/reset/calm` (`RST_STREAM` 0xb).
  Outcome: `Error.code == .resourceExhausted`, and the cause is not the coarse
  `.transport .streamReset _`.
- **R4 — INADEQUATE_SECURITY reset maps to `.permissionDenied`.**
  Boundary: `GrpcLeanin.unary` to `/reset/security` (`RST_STREAM` 0xc).
  Outcome: `Error.code == .permissionDenied`, and the cause is not the coarse
  `.transport .streamReset _`.
- **R5 — other reset codes map to `.internal`.**
  Boundary: `GrpcLeanin.unary` to `/reset/default` (`RST_STREAM` 0x2).
  Outcome: `Error.code == .internal`, and the cause is not the coarse
  `.transport .streamReset _`.
- **R6 — GOAWAY below the request stream identifier.**
  Boundary: `GrpcLeanin.unary` to `/goaway/unprocessed`; the peer sends GOAWAY with last-stream 0
  while the request occupies stream 1, with no reset or response.
  Outcome: the call fails with `Error.code == .unavailable` and cause
  `.transport .goAway _`.
- **R7 — transport `receiveFailed` prose mapping.**
  Boundary: pure construction of `TransportLeanin.Error.receiveFailed "reset prose"` through
  `Error.mapTransportError` and `Error.mapClientError .transport`.
  Outcome: `mapTransportError` returns `.streamReset` with detail `"reset prose"`;
  `Grpc.mapTransportFailure .streamReset == .unavailable`; `mapClientError` yields code
  `.unavailable` with cause `.transport .streamReset "reset prose"`.

## Rows T1–T4 (`TypedCheck`)

The actor for T1–T4 is a Lean caller constructing typed `Http.H2.ProtocolError` and
`TransportLeanin.Client.Error` values and invoking the public pure `GrpcLeanin.Error` API. No
socket, clock, or external service is used.

- **T1 — typed reset-code table.** For `RST_STREAM` codes 0x8 (`.cancelled`), 0x7
  (`.unavailable`), 0xb (`.resourceExhausted`), 0xc (`.permissionDenied`), 0x2 (`.internal`), and
  unknown 0x99 (`.internal`), `mapClientError (.streamProtocol (.reset code))` and
  `mapStreamPolicyFailure (.stream (.transport (.streamProtocol (.reset code))))` both yield a
  status error with the expected code, the constructed detail (`HTTP/2 stream reset: CANCEL (0x8)`,
  `HTTP/2 stream reset: REFUSED_STREAM (0x7)`,
  `HTTP/2 stream reset: ENHANCE_YOUR_CALM (0xB)`,
  `HTTP/2 stream reset: INADEQUATE_SECURITY (0xC)`, or `HTTP/2 stream reset: error code <n>`),
  and cause `some (.streamProtocol (.reset code))` preserving the exact typed code;
  `mapProtocolError` matches the same code and detail.
- **T2 — ordinary protocol errors are not prose-parsed.** `.flowControl "reset 0x8 CANCEL"`,
  `.invalidStatus "8"`, and `.missingStatus` map to `.internal` with detail
  `HTTP/2 protocol refusal: {reprStr error}` and cause `some (.streamProtocol error)`, through both
  `mapClientError` and `mapStreamPolicyFailure`; prose naming a reset code does not select a reset
  mapping.
- **T3 — GOAWAY and unprocessed truth table.** `.streamProtocol (.goAway 11 5)` maps to
  `.unavailable` with detail `HTTP/2 GOAWAY: error code 11, last stream 5` and cause
  `some (.streamProtocol (.goAway 11 5))`; `.goAwayUnprocessed 5` still maps to `.unavailable`
  with cause `some (.transport .goAway _)` and message
  `the peer reported GOAWAY leaving stream 5 unprocessed`. `clientUnprocessedFor?` delegates to
  `TransportLeanin.Client.Error.unprocessedFor?`: true for `.goAwayUnprocessed 5` above stream 5,
  false at/below; true for `.streamProtocol (.reset 0x7)`; false for `.streamProtocol (.reset
  0x8)`, `goAwayUnprocessed`, `.streamProtocol (.goAway 11 5)` at/below 5, transport
  `receiveFailed`, and `.closed`. `Error.unprocessedFor?` classifies only mapped `.streamProtocol`
  causes: reset 0x7 true; reset 0x8 false; `.streamProtocol (.goAway 11 5)` true above 5 and false
  at/below 5; mapped `.goAwayUnprocessed 5`, non-status errors, and causeless status errors false.
- **T4 — loopback-observed shapes.** The R6 observation (stream 1, GOAWAY last-stream 0) is
  reconstructed purely as `.goAwayUnprocessed 0`: `clientUnprocessedFor? 1` is true and `0` is
  false; `mapClientError` yields `.unavailable` with cause `.transport .goAway _`. The typed
  `.streamProtocol (.goAway 0 0)` shape classifies unprocessed above 0 and false at 0. The R2
  refused-stream shape (`.streamProtocol (.reset 0x7)` on stream 1) is unprocessed through both
  predicates, while the R1 cancel shape (`.streamProtocol (.reset 0x8)`) is not.

## Upstream #259 HTTPS bidi cross-check

- **Upstream contract:** `transport-leanin-https-h2-streaming-contract`
  (`packages/transport-leanin/check/HttpsH2StreamingContract.lean` in sc-http-lean).
- **Pin checked:** sc-http-lean `v0.34.0`, commit
  `cff057467fd38cd71c49d1e35ba64775f06e69f1`, annotated tag object
  `36a95c352a0d5c19518328e58532bf207a6c1f06`.
- **Command run:**
  `nix develop "path:$PWD" -c bash -c 'lake build client-streaming-check && lake exe client-streaming-check'`
  in this repository on the `v0.34.0` pin.
- **Observed result:** exit status 0; every row printed `PASS`:
  `ST1`, `ST2`, `ST3`, `ST4`, `ST5`, `ST6`, `ST7`, `ST8`, `ST9`, `ST10`, `ST11`, `ST12`,
  `RT1`, `RT2`, `RT3`, `RT4`, `RT5`. The HTTPS bidi rows printed `ST8 wantRead: none observed`
  and `RT5 wantRead: none observed`; no `.wantRead`-during-write failure was observed. This is the
  local project check over loopback TLS ALPN `h2`; the upstream C-peer contract executable itself
  was not invoked for this cross-check.
