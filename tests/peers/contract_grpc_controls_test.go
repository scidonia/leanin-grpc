package peers_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"testing"
	"time"

	"leanin-grpc/tests/peers"
)

type t0gcMessage struct {
	flag     byte
	declared uint32
	payload  []byte
}

func t0gcFrameMessage(payload []byte) []byte {
	out := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(out[1:5], uint32(len(payload)))
	copy(out[5:], payload)
	return out
}

func t0gcDecodeGRPC(data []byte) ([]t0gcMessage, error) {
	var out []t0gcMessage
	for len(data) > 0 {
		if len(data) < 5 {
			return nil, fmt.Errorf("truncated gRPC header: %d bytes", len(data))
		}
		flag := data[0]
		declared := binary.BigEndian.Uint32(data[1:5])
		data = data[5:]
		if uint64(len(data)) < uint64(declared) {
			return nil, fmt.Errorf("truncated gRPC payload: declared %d, have %d", declared, len(data))
		}
		payload := append([]byte(nil), data[:declared]...)
		data = data[declared:]
		out = append(out, t0gcMessage{flag: flag, declared: declared, payload: payload})
	}
	return out, nil
}

func t0gcClient(t *testing.T, certs *peers.Certificates) *http.Client {
	t.Helper()
	tr := &http.Transport{
		TLSClientConfig:   certs.ClientTLSConfig(),
		ForceAttemptHTTP2: true,
	}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr}
}

func t0gcPost(t *testing.T, ctx context.Context, client *http.Client, addr, path string, body io.Reader, headers map[string]string) (*http.Response, []byte, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+path, body)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/grpc")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return resp, nil, err
	}
	return resp, data, nil
}

func t0gcAssertUnaryEcho(t *testing.T, client *http.Client, addr string, payload []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, body, err := t0gcPost(t, ctx, client, addr, "/leanin.grpc.test.Interop/Unary", bytes.NewReader(t0gcFrameMessage(payload)), nil)
	if err != nil {
		t.Fatalf("follow-up unary request failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("follow-up HTTP status = %d, want 200", resp.StatusCode)
	}
	msgs, err := t0gcDecodeGRPC(body)
	if err != nil {
		t.Fatalf("decode follow-up response: %v", err)
	}
	if len(msgs) != 1 || !bytes.Equal(msgs[0].payload, payload) {
		t.Errorf("follow-up response messages = %+v, want exactly one echo of %q", msgs, payload)
	}
	if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
		t.Errorf("follow-up terminal trailer grpc-status = %q, want 0", got)
	}
}

func TestT0G5MetadataEchoHeadersAndTrailers(t *testing.T) {
	peer, err := peers.StartGRPCPeer(peers.GRPCPeerOptions{})
	if err != nil {
		t.Fatalf("StartGRPCPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	client := t0gcClient(t, peer.Certificates())
	requestPayload := []byte("metadata-echo-payload")
	echoHeaders := map[string]string{
		"x-echo-foo":       "bar",
		"x-echo-trace-bin": "AAECAw==",
	}
	resp, body, err := t0gcPost(t, context.Background(), client, peer.Addr(), "/leanin.grpc.test.Interop/Unary", bytes.NewReader(t0gcFrameMessage(requestPayload)), echoHeaders)
	if err != nil {
		t.Fatalf("unary metadata request: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("HTTP status = %d, want 200", resp.StatusCode)
	}
	for name, want := range echoHeaders {
		if got := resp.Header.Get(name); got != want {
			t.Errorf("initial header %s = %q, want %q", name, got, want)
		}
		if got := resp.Trailer.Get(name); got != want {
			t.Errorf("trailer %s = %q, want %q", name, got, want)
		}
	}
	if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
		t.Errorf("terminal trailer grpc-status = %q, want 0", got)
	}
	msgs, err := t0gcDecodeGRPC(body)
	if err != nil {
		t.Fatalf("decode response body: %v", err)
	}
	if len(msgs) != 1 || !bytes.Equal(msgs[0].payload, requestPayload) {
		t.Errorf("response messages = %+v, want exactly one echo of %q", msgs, requestPayload)
	}
}

func TestT0G6NonOKStatusAndDetails(t *testing.T) {
	peer, err := peers.StartGRPCPeer(peers.GRPCPeerOptions{})
	if err != nil {
		t.Fatalf("StartGRPCPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	client := t0gcClient(t, peer.Certificates())
	triggers := map[string]string{
		"x-grpc-test-status":             "5",
		"x-grpc-test-message":            "not%20found",
		"x-grpc-test-status-details-bin": "Cg5ub3QgZm91bmQ=",
		"x-echo-k":                       "v",
	}
	resp, body, err := t0gcPost(t, context.Background(), client, peer.Addr(), "/leanin.grpc.test.Interop/Unary", bytes.NewReader(t0gcFrameMessage([]byte("ignored"))), triggers)
	if err != nil {
		t.Fatalf("non-OK unary request: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("HTTP status = %d, want 200", resp.StatusCode)
	}
	if mt, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type")); err != nil || mt != "application/grpc" {
		t.Errorf("initial content-type = %q (media type %q, err %v), want application/grpc", resp.Header.Get("Content-Type"), mt, err)
	}
	if len(body) != 0 {
		t.Errorf("response body = %d bytes, want 0", len(body))
	}
	if got := resp.Trailer.Get("Grpc-Status"); got != "5" {
		t.Errorf("terminal trailer grpc-status = %q, want %q", got, "5")
	}
	if got := resp.Trailer.Get("Grpc-Message"); got != "not%20found" {
		t.Errorf("terminal trailer grpc-message = %q, want verbatim %q", got, "not%20found")
	}
	if got := resp.Trailer.Get("Grpc-Status-Details-Bin"); got != "Cg5ub3QgZm91bmQ=" {
		t.Errorf("terminal trailer grpc-status-details-bin = %q, want verbatim %q", got, "Cg5ub3QgZm91bmQ=")
	}
	if got := resp.Header.Get("X-Echo-K"); got != "v" {
		t.Errorf("initial header x-echo-k = %q, want v", got)
	}
	if got := resp.Trailer.Get("X-Echo-K"); got != "v" {
		t.Errorf("trailer x-echo-k = %q, want v", got)
	}
}

const (
	t0g7FrameData     uint8 = 0x0
	t0g7FrameHeaders  uint8 = 0x1
	t0g7FrameSettings uint8 = 0x4
	t0g7FramePing     uint8 = 0x6
	t0g7FrameGoAway   uint8 = 0x7

	t0g7FlagEndStream  uint8 = 0x1
	t0g7FlagEndHeaders uint8 = 0x4
	t0g7FlagAck        uint8 = 0x1
)

type t0g7Frame struct {
	typ      uint8
	flags    uint8
	streamID uint32
	payload  []byte
}

func t0g7AppendString(dst []byte, s string) []byte {
	l := len(s)
	if l < 127 {
		dst = append(dst, byte(l))
	} else {
		dst = append(dst, 127)
		l -= 127
		for l >= 128 {
			dst = append(dst, byte(l&0x7f)|0x80)
			l >>= 7
		}
		dst = append(dst, byte(l))
	}
	return append(dst, s...)
}

func t0g7EncodeHeaders(fields [][2]string) []byte {
	var out []byte
	for _, f := range fields {
		out = append(out, 0x00) // literal header field without indexing, new name
		out = t0g7AppendString(out, f[0])
		out = t0g7AppendString(out, f[1])
	}
	return out
}

func t0g7WriteFrame(w io.Writer, typ, flags uint8, streamID uint32, payload []byte) error {
	var hdr [9]byte
	n := len(payload)
	hdr[0] = byte(n >> 16)
	hdr[1] = byte(n >> 8)
	hdr[2] = byte(n)
	hdr[3] = typ
	hdr[4] = flags
	binary.BigEndian.PutUint32(hdr[5:9], streamID&0x7fffffff)
	buf := append(hdr[:], payload...)
	for len(buf) > 0 {
		written, err := w.Write(buf)
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		buf = buf[written:]
	}
	return nil
}

func t0g7ReadFrame(r io.Reader) (t0g7Frame, error) {
	var hdr [9]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return t0g7Frame{}, err
	}
	n := int(hdr[0])<<16 | int(hdr[1])<<8 | int(hdr[2])
	var payload []byte
	if n > 0 {
		payload = make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return t0g7Frame{}, err
		}
	}
	return t0g7Frame{
		typ:      hdr[3],
		flags:    hdr[4],
		streamID: binary.BigEndian.Uint32(hdr[5:9]) & 0x7fffffff,
		payload:  payload,
	}, nil
}

type t0g7RawClient struct {
	t    *testing.T
	conn *tls.Conn
}

func t0g7DialRaw(t *testing.T, addr string, certs *peers.Certificates) *t0g7RawClient {
	t.Helper()
	conn, err := tls.Dial("tcp", addr, certs.ClientTLSConfig())
	if err != nil {
		t.Fatalf("dial raw h2 client %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if proto := conn.ConnectionState().NegotiatedProtocol; proto != "h2" {
		t.Fatalf("raw client ALPN = %q, want h2", proto)
	}
	if _, err := conn.Write([]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")); err != nil {
		t.Fatalf("write client preface: %v", err)
	}
	if err := t0g7WriteFrame(conn, t0g7FrameSettings, 0, 0, nil); err != nil {
		t.Fatalf("write client SETTINGS: %v", err)
	}
	return &t0g7RawClient{t: t, conn: conn}
}

func (c *t0g7RawClient) writeFrame(typ, flags uint8, streamID uint32, payload []byte) {
	c.t.Helper()
	if err := t0g7WriteFrame(c.conn, typ, flags, streamID, payload); err != nil {
		c.t.Fatalf("write frame type=0x%x: %v", typ, err)
	}
}

func (c *t0g7RawClient) readStreamOneAndEnd(streamID uint32) []t0g7Frame {
	c.t.Helper()
	if err := c.conn.SetReadDeadline(time.Now().Add(15 * time.Second)); err != nil {
		c.t.Fatalf("set read deadline: %v", err)
	}
	defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()
	var frames []t0g7Frame
	for {
		f, err := t0g7ReadFrame(c.conn)
		if err != nil {
			c.t.Fatalf("read frame: %v", err)
		}
		if f.streamID == 0 {
			if f.typ == t0g7FrameSettings && f.flags&t0g7FlagAck == 0 {
				c.writeFrame(t0g7FrameSettings, t0g7FlagAck, 0, nil)
			}
			if f.typ == t0g7FramePing && f.flags&t0g7FlagAck == 0 {
				c.writeFrame(t0g7FramePing, t0g7FlagAck, 0, append([]byte(nil), f.payload...))
			}
			continue
		}
		if f.streamID != streamID {
			continue
		}
		frames = append(frames, f)
		if f.flags&t0g7FlagEndStream != 0 {
			return frames
		}
	}
}

func (c *t0g7RawClient) assertNoMoreStreamFrames(streamID uint32, window time.Duration) {
	c.t.Helper()
	if err := c.conn.SetReadDeadline(time.Now().Add(window)); err != nil {
		c.t.Fatalf("set read deadline: %v", err)
	}
	defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()
	for {
		f, err := t0g7ReadFrame(c.conn)
		if err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				return
			}
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return
			}
			c.t.Fatalf("read post-END_STREAM frame: %v", err)
		}
		if f.streamID == 0 {
			if f.typ == t0g7FrameSettings && f.flags&t0g7FlagAck == 0 {
				c.writeFrame(t0g7FrameSettings, t0g7FlagAck, 0, nil)
			}
			if f.typ == t0g7FramePing && f.flags&t0g7FlagAck == 0 {
				c.writeFrame(t0g7FramePing, t0g7FlagAck, 0, append([]byte(nil), f.payload...))
			}
			continue
		}
		if f.streamID == streamID {
			c.t.Fatalf("received extra frame on stream %d after END_STREAM: type=0x%x flags=0x%x", streamID, f.typ, f.flags)
		}
	}
}

func TestT0G7TrailersOnlyResponse(t *testing.T) {
	peer, err := peers.StartGRPCPeer(peers.GRPCPeerOptions{})
	if err != nil {
		t.Fatalf("StartGRPCPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	const path = "/leanin.grpc.test.Interop/Unary"
	headers := map[string]string{
		"x-grpc-test-trailers-only":      "1",
		"x-grpc-test-status":             "7",
		"x-grpc-test-message":            "denied",
		"x-grpc-test-status-details-bin": "ZGV0YWls",
		"x-echo-t":                       "yes",
	}

	// Real Go HTTP/2 client view.
	client := t0gcClient(t, peer.Certificates())
	req, err := http.NewRequest(http.MethodPost, "https://"+peer.Addr()+path, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/grpc")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("trailers-only request: %v", err)
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		t.Fatalf("read trailers-only body: %v", readErr)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("HTTP status = %d, want 200", resp.StatusCode)
	}
	if mt, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type")); err != nil || mt != "application/grpc" {
		t.Errorf("content-type = %q (media type %q, err %v), want application/grpc", resp.Header.Get("Content-Type"), mt, err)
	}
	wantInitial := map[string]string{
		"Grpc-Status":             "7",
		"Grpc-Message":            "denied",
		"Grpc-Status-Details-Bin": "ZGV0YWls",
		"X-Echo-T":                "yes",
	}
	for name, want := range wantInitial {
		if got := resp.Header.Get(name); got != want {
			t.Errorf("initial header %s = %q, want %q", name, got, want)
		}
	}
	if len(body) != 0 {
		t.Errorf("response body = %d bytes, want 0", len(body))
	}
	if len(resp.Trailer) != 0 {
		t.Errorf("response trailer map = %v, want empty (no trailing HEADERS block)", resp.Trailer)
	}

	// Minimal independent raw HTTP/2 TLS wire view.
	raw := t0g7DialRaw(t, peer.Addr(), peer.Certificates())
	fields := [][2]string{
		{":method", "POST"},
		{":scheme", "https"},
		{":authority", peer.Addr()},
		{":path", path},
		{"content-type", "application/grpc"},
		{"x-grpc-test-trailers-only", "1"},
		{"x-grpc-test-status", "7"},
		{"x-grpc-test-message", "denied"},
		{"x-grpc-test-status-details-bin", "ZGV0YWls"},
		{"x-echo-t", "yes"},
	}
	raw.writeFrame(t0g7FrameHeaders, t0g7FlagEndHeaders|t0g7FlagEndStream, 1, t0g7EncodeHeaders(fields))

	frames := raw.readStreamOneAndEnd(1)
	if len(frames) != 1 {
		t.Fatalf("stream 1 frame count = %d, want exactly 1 HEADERS END_STREAM frame: %+v", len(frames), frames)
	}
	f := frames[0]
	if f.typ != t0g7FrameHeaders {
		t.Errorf("single stream frame type = 0x%x, want HEADERS (0x1)", f.typ)
	}
	if f.flags&t0g7FlagEndStream == 0 {
		t.Errorf("HEADERS frame flags = 0x%x, want END_STREAM set", f.flags)
	}
	if f.flags&t0g7FlagEndHeaders == 0 {
		t.Errorf("HEADERS frame flags = 0x%x, want END_HEADERS set", f.flags)
	}
	if f.typ == t0g7FrameData {
		t.Errorf("unexpected DATA frame")
	}
	raw.assertNoMoreStreamFrames(1, 150*time.Millisecond)
}

func TestT0G8DelayAndDeadlineIsolation(t *testing.T) {
	peer, err := peers.StartGRPCPeer(peers.GRPCPeerOptions{})
	if err != nil {
		t.Fatalf("StartGRPCPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	client := t0gcClient(t, peer.Certificates())
	const path = "/leanin.grpc.test.Interop/Unary"

	// Delay: server waits at least approximately the requested delay.
	delayedPayload := []byte("delayed-echo")
	delayStart := time.Now()
	resp, body, err := t0gcPost(t, context.Background(), client, peer.Addr(), path, bytes.NewReader(t0gcFrameMessage(delayedPayload)), map[string]string{
		"x-grpc-test-delay-ms": "80",
	})
	delayElapsed := time.Since(delayStart)
	if err != nil {
		t.Fatalf("delayed unary request: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("delayed HTTP status = %d, want 200", resp.StatusCode)
	}
	msgs, err := t0gcDecodeGRPC(body)
	if err != nil {
		t.Fatalf("decode delayed response: %v", err)
	}
	if len(msgs) != 1 || !bytes.Equal(msgs[0].payload, delayedPayload) {
		t.Errorf("delayed response messages = %+v, want echo of %q", msgs, delayedPayload)
	}
	if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
		t.Errorf("delayed trailer grpc-status = %q, want 0", got)
	}
	if delayElapsed < 60*time.Millisecond {
		t.Errorf("delayed request elapsed = %v, want >= 60ms for 80ms delay", delayElapsed)
	}
	if delayElapsed > 3*time.Second {
		t.Errorf("delayed request elapsed = %v, want bounded within a few seconds", delayElapsed)
	}

	// Deadline expiry: client stops promptly instead of awaiting the 5s delay.
	deadlineCtx, cancelDeadline := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancelDeadline()
	deadlineStart := time.Now()
	resp, _, err = t0gcPost(t, deadlineCtx, client, peer.Addr(), path, bytes.NewReader(t0gcFrameMessage([]byte("deadline"))), map[string]string{
		"x-grpc-test-delay-ms": "5000",
	})
	deadlineElapsed := time.Since(deadlineStart)
	if err == nil {
		if resp != nil {
			_ = resp.Body.Close()
		}
		t.Fatal("deadline-expired request unexpectedly succeeded")
	}
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(deadlineCtx.Err(), context.DeadlineExceeded) {
		t.Errorf("deadline request error = %v (ctx err %v), want context.DeadlineExceeded observable", err, deadlineCtx.Err())
	}
	if deadlineElapsed > 3*time.Second {
		t.Errorf("deadline request elapsed = %v, want prompt return within a few seconds", deadlineElapsed)
	}
	t0gcAssertUnaryEcho(t, client, peer.Addr(), []byte("after-deadline"))

	// Explicit cancellation while the delay is pending.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancelStart := time.Now()
	go func() {
		time.Sleep(150 * time.Millisecond)
		cancel()
	}()
	resp, _, err = t0gcPost(t, cancelCtx, client, peer.Addr(), path, bytes.NewReader(t0gcFrameMessage([]byte("cancel"))), map[string]string{
		"x-grpc-test-delay-ms": "5000",
	})
	cancelElapsed := time.Since(cancelStart)
	cancel()
	if err == nil {
		if resp != nil {
			_ = resp.Body.Close()
		}
		t.Fatal("cancelled request unexpectedly succeeded")
	}
	if cancelElapsed > 3*time.Second {
		t.Errorf("cancelled request elapsed = %v, want prompt return within a few seconds", cancelElapsed)
	}
	t0gcAssertUnaryEcho(t, client, peer.Addr(), []byte("after-cancel"))
}
