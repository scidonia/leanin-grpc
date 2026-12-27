package peers_test

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"leanin-grpc/tests/peers"
)

func t0r1HeaderValue(headers []peers.RawHeader, name string) (string, bool) {
	for _, h := range headers {
		if strings.EqualFold(h.Name, name) {
			return h.Value, true
		}
	}
	return "", false
}

func t0r1HTTPClient(t *testing.T, certs *peers.Certificates) *http.Client {
	t.Helper()
	tr := &http.Transport{
		TLSClientConfig:   certs.ClientTLSConfig(),
		ForceAttemptHTTP2: true,
	}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr}
}

func t0r1Request(client *http.Client, method, url string, body io.Reader, headers map[string]string) (*http.Response, []byte, error) {
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		return nil, nil, err
	}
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

func TestT0R1RawHandshakeAndFrameRecording(t *testing.T) {
	peer, err := peers.StartRawPeer(peers.RawPeerOptions{Scripts: peers.DefaultRawScripts()})
	if err != nil {
		t.Fatalf("StartRawPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	certs := peer.Certificates()

	host, portStr, err := net.SplitHostPort(peer.Addr())
	if err != nil {
		t.Fatalf("split peer addr %q: %v", peer.Addr(), err)
	}
	if host != "127.0.0.1" {
		t.Errorf("peer addr host = %q, want 127.0.0.1", host)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		t.Errorf("peer addr port = %q, want ephemeral 1..65535", portStr)
	}

	conn, err := tls.Dial("tcp", peer.Addr(), certs.ClientTLSConfig())
	if err != nil {
		t.Fatalf("TLS dial raw peer: %v", err)
	}
	state := conn.ConnectionState()
	if state.NegotiatedProtocol != "h2" {
		t.Errorf("ALPN negotiated %q, want h2", state.NegotiatedProtocol)
	}
	if len(state.PeerCertificates) == 0 {
		t.Fatal("raw peer presented no TLS certificate")
	}
	leaf := state.PeerCertificates[0]
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(certs.CAPEM) {
		t.Fatal("peer CAPEM not accepted into root pool")
	}
	for _, name := range []string{"127.0.0.1", "localhost"} {
		if err := leaf.VerifyHostname(name); err != nil {
			t.Errorf("presented leaf VerifyHostname(%q): %v", name, err)
		}
		if _, err := leaf.Verify(x509.VerifyOptions{
			DNSName:   name,
			Roots:     roots,
			KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}); err != nil {
			t.Errorf("presented leaf does not verify under peer CA for %q: %v", name, err)
		}
	}
	_ = conn.Close()

	second, err := peers.StartRawPeer(peers.RawPeerOptions{})
	if err != nil {
		t.Fatalf("StartRawPeer second: %v", err)
	}
	t.Cleanup(func() { _ = second.Close() })
	otherCerts := second.Certificates()
	if bytes.Equal(certs.CAPEM, otherCerts.CAPEM) {
		t.Error("second StartRawPeer shared CAPEM bytes")
	}
	if bytes.Equal(certs.ServerCertPEM, otherCerts.ServerCertPEM) {
		t.Error("second StartRawPeer shared ServerCertPEM bytes")
	}
	if bytes.Equal(certs.ServerKeyPEM, otherCerts.ServerKeyPEM) {
		t.Error("second StartRawPeer shared ServerKeyPEM bytes")
	}

	client := t0r1HTTPClient(t, certs)
	payloads := []string{"hello", "again"}
	for _, payload := range payloads {
		resp, body, err := t0r1Request(client, http.MethodPost, "https://"+peer.Addr()+"/script/echo", strings.NewReader(payload), map[string]string{
			"Content-Type": "text/plain",
		})
		if err != nil {
			t.Fatalf("POST /script/echo %q: %v", payload, err)
		}
		if resp.ProtoMajor != 2 {
			t.Errorf("response protocol = %s, want HTTP/2", resp.Proto)
		}
		if resp.StatusCode != http.StatusOK {
			t.Errorf("POST %q HTTP status = %d, want 200", payload, resp.StatusCode)
		}
		if string(body) != payload {
			t.Errorf("POST %q response body = %q, want exact payload", payload, body)
		}
		if got := resp.Trailer.Get("X-Script"); got != "echo" {
			t.Errorf("POST %q trailer x-script = %q, want echo", payload, got)
		}
	}

	frames := peer.Frames()
	if len(frames) == 0 {
		t.Fatal("Frames() is empty after two requests")
	}
	recvEchoHeaders := 0
	sentStatus200 := 0
	sentEchoTrailers := 0
	sentDataPayloads := map[string]int{}
	for i, f := range frames {
		if i > 0 && f.Seq <= frames[i-1].Seq {
			t.Errorf("frame Seq not strictly increasing at index %d: %d after %d", i, f.Seq, frames[i-1].Seq)
		}
		if dir := string(f.Direction); dir != "recv" && dir != "send" {
			t.Errorf("frame %d direction = %q, want recv or send", f.Seq, dir)
		}
		if f.Direction != peers.FrameReceived && f.Direction != peers.FrameSent {
			t.Errorf("frame %d direction = %v, want recorded recv/send constant", f.Seq, f.Direction)
		}
		if f.Type == "DATA" && f.Length != uint32(len(f.Payload)) {
			t.Errorf("frame %d DATA Length = %d, want len(Payload) = %d", f.Seq, f.Length, len(f.Payload))
		}
		if f.Direction == peers.FrameReceived && f.Type == "HEADERS" {
			method, mok := t0r1HeaderValue(f.Headers, ":method")
			path, pok := t0r1HeaderValue(f.Headers, ":path")
			if mok && pok && method == "POST" && path == "/script/echo" {
				recvEchoHeaders++
			}
		}
		if f.Direction == peers.FrameSent && f.Type == "HEADERS" {
			if status, ok := t0r1HeaderValue(f.Headers, ":status"); ok && status == "200" {
				sentStatus200++
			}
			if script, ok := t0r1HeaderValue(f.Headers, "x-script"); ok && script == "echo" {
				sentEchoTrailers++
			}
		}
		if f.Direction == peers.FrameSent && f.Type == "DATA" {
			sentDataPayloads[string(f.Payload)]++
		}
	}
	if recvEchoHeaders < 1 {
		t.Errorf("recorded received HEADERS with :method POST and :path /script/echo = %d, want at least 1", recvEchoHeaders)
	}
	if sentStatus200 < 1 {
		t.Errorf("recorded sent HEADERS with decoded :status 200 = %d, want at least 1", sentStatus200)
	}
	if sentEchoTrailers < 1 {
		t.Errorf("recorded sent trailer HEADERS with decoded x-script echo = %d, want at least 1", sentEchoTrailers)
	}
	for _, payload := range payloads {
		if sentDataPayloads[payload] == 0 {
			t.Errorf("no sent DATA frame payload equals request payload %q; recorded payloads = %v", payload, sentDataPayloads)
		}
	}

	peer.ResetFrames()
	if got := peer.Frames(); len(got) != 0 {
		t.Errorf("after ResetFrames, Frames() has %d frames, want empty slice", len(got))
	}
}

const (
	t0r2FrameData         uint8 = 0x0
	t0r2FrameHeaders      uint8 = 0x1
	t0r2FrameSettings     uint8 = 0x4
	t0r2FramePing         uint8 = 0x6
	t0r2FrameWindowUpdate uint8 = 0x8

	t0r2FlagEndStream  uint8 = 0x1
	t0r2FlagEndHeaders uint8 = 0x4
	t0r2FlagAck        uint8 = 0x1
)

type t0r2Frame struct {
	typ      uint8
	flags    uint8
	streamID uint32
	payload  []byte
}

func t0r2AppendString(dst []byte, s string) []byte {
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

func t0r2EncodeHeaders(fields [][2]string) []byte {
	var out []byte
	for _, f := range fields {
		out = append(out, 0x00) // literal header field without indexing, new name
		out = t0r2AppendString(out, f[0])
		out = t0r2AppendString(out, f[1])
	}
	return out
}

func t0r2WriteFrame(w io.Writer, typ, flags uint8, streamID uint32, payload []byte) error {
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

func t0r2ReadFrame(r io.Reader) (t0r2Frame, error) {
	var hdr [9]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return t0r2Frame{}, err
	}
	n := int(hdr[0])<<16 | int(hdr[1])<<8 | int(hdr[2])
	var payload []byte
	if n > 0 {
		payload = make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return t0r2Frame{}, err
		}
	}
	return t0r2Frame{
		typ:      hdr[3],
		flags:    hdr[4],
		streamID: binary.BigEndian.Uint32(hdr[5:9]) & 0x7fffffff,
		payload:  payload,
	}, nil
}

type t0r2RawClient struct {
	t    *testing.T
	conn *tls.Conn
}

func t0r2DialRaw(t *testing.T, addr string, certs *peers.Certificates) *t0r2RawClient {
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
	if err := t0r2WriteFrame(conn, t0r2FrameSettings, 0, 0, nil); err != nil {
		t.Fatalf("write client SETTINGS: %v", err)
	}
	return &t0r2RawClient{t: t, conn: conn}
}

func (c *t0r2RawClient) writeFrame(typ, flags uint8, streamID uint32, payload []byte) {
	c.t.Helper()
	if err := t0r2WriteFrame(c.conn, typ, flags, streamID, payload); err != nil {
		c.t.Fatalf("write frame type=0x%x: %v", typ, err)
	}
}

func (c *t0r2RawClient) readFrameBounded(timeout time.Duration) t0r2Frame {
	c.t.Helper()
	if err := c.conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		c.t.Fatalf("set read deadline: %v", err)
	}
	f, err := t0r2ReadFrame(c.conn)
	if err != nil {
		c.t.Fatalf("read frame: %v", err)
	}
	_ = c.conn.SetReadDeadline(time.Time{})
	return f
}

func (c *t0r2RawClient) readNext(timeout time.Duration) t0r2Frame {
	c.t.Helper()
	for {
		f := c.readFrameBounded(timeout)
		if f.typ == t0r2FrameSettings && f.streamID == 0 && f.flags&t0r2FlagAck == 0 {
			c.writeFrame(t0r2FrameSettings, t0r2FlagAck, 0, nil)
			continue
		}
		if f.typ == t0r2FramePing && f.flags&t0r2FlagAck == 0 {
			c.writeFrame(t0r2FramePing, t0r2FlagAck, 0, append([]byte(nil), f.payload...))
			continue
		}
		return f
	}
}

func (c *t0r2RawClient) waitServerSettings() {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			c.t.Fatal("timed out waiting for server SETTINGS")
		}
		f := c.readFrameBounded(remaining)
		if f.typ == t0r2FrameSettings && f.streamID == 0 && f.flags&t0r2FlagAck == 0 {
			c.writeFrame(t0r2FrameSettings, t0r2FlagAck, 0, nil)
			return
		}
	}
}

func (c *t0r2RawClient) readUntilStreamFrame(streamID uint32, match func(t0r2Frame) bool, timeout time.Duration) t0r2Frame {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			c.t.Fatalf("timed out waiting for matching frame on stream %d", streamID)
		}
		f := c.readNext(remaining)
		if f.streamID == streamID && match(f) {
			return f
		}
	}
}

func (c *t0r2RawClient) sendHeaders(streamID uint32, fields [][2]string, endStream bool) {
	c.t.Helper()
	flags := t0r2FlagEndHeaders
	if endStream {
		flags |= t0r2FlagEndStream
	}
	c.writeFrame(t0r2FrameHeaders, flags, streamID, t0r2EncodeHeaders(fields))
}

func (c *t0r2RawClient) sendData(streamID uint32, payload []byte, endStream bool) {
	c.t.Helper()
	flags := uint8(0)
	if endStream {
		flags |= t0r2FlagEndStream
	}
	c.writeFrame(t0r2FrameData, flags, streamID, payload)
}

func t0r2StartPeer(t *testing.T, opts peers.RawPeerOptions) *peers.RawPeer {
	t.Helper()
	peer, err := peers.StartRawPeer(opts)
	if err != nil {
		t.Fatalf("StartRawPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	return peer
}

func t0r2FindRequestStream(t *testing.T, frames []peers.Frame, path string) uint32 {
	t.Helper()
	for _, f := range frames {
		if f.Direction != peers.FrameReceived || f.Type != "HEADERS" {
			continue
		}
		if got, ok := t0r1HeaderValue(f.Headers, ":path"); ok && got == path {
			return f.StreamID
		}
	}
	t.Fatalf("no received HEADERS frame with :path %q in %d recorded frames", path, len(frames))
	return 0
}

func t0r2WaitFrame(t *testing.T, peer *peers.RawPeer, timeout time.Duration, match func(peers.Frame) bool) peers.Frame {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		for _, f := range peer.Frames() {
			if match(f) {
				return f
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for recorded frame", timeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func t0r2ReadFullBounded(t *testing.T, r io.Reader, n int, timeout time.Duration) []byte {
	t.Helper()
	buf := make([]byte, n)
	type result struct {
		n   int
		err error
	}
	ch := make(chan result, 1)
	go func() {
		k, err := io.ReadFull(r, buf)
		ch <- result{n: k, err: err}
	}()
	select {
	case out := <-ch:
		if out.err != nil {
			t.Fatalf("read %d response bytes: %v", n, out.err)
		}
		return buf[:out.n]
	case <-time.After(timeout):
		t.Fatalf("timed out after %v reading %d response bytes", timeout, n)
		return nil
	}
}

func t0r2ReadAllBounded(t *testing.T, r io.Reader, timeout time.Duration) []byte {
	t.Helper()
	type result struct {
		data []byte
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		data, err := io.ReadAll(r)
		ch <- result{data: data, err: err}
	}()
	select {
	case out := <-ch:
		if out.err != nil {
			t.Fatalf("read response body: %v", out.err)
		}
		return out.data
	case <-time.After(timeout):
		t.Fatalf("timed out after %v reading response body", timeout)
		return nil
	}
}

func t0r2PipeWrite(t *testing.T, pw *io.PipeWriter, data []byte, timeout time.Duration) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := pw.Write(data)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("write request body: %v", err)
		}
	case <-time.After(timeout):
		t.Fatalf("timed out after %v writing request body", timeout)
	}
}

func TestT0R2RawBuiltinScripts(t *testing.T) {
	paths := []string{
		"/script/early",
		"/script/withhold-credit",
		"/script/trailers-only",
		"/script/reset",
		"/script/echo",
	}
	for _, p := range paths {
		fn, ok := peers.BuiltinRawScript(p)
		if !ok || fn == nil {
			t.Errorf("BuiltinRawScript(%q) = (%v, %v), want present non-nil script", p, fn, ok)
		}
	}

	t.Run("early", func(t *testing.T) {
		peer := t0r2StartPeer(t, peers.RawPeerOptions{Scripts: peers.DefaultRawScripts()})
		client := t0r1HTTPClient(t, peer.Certificates())
		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })

		req, err := http.NewRequest(http.MethodPost, "https://"+peer.Addr()+"/script/early", pr)
		if err != nil {
			t.Fatalf("build early request: %v", err)
		}
		req.ContentLength = -1
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set("x-early-data", "early-bytes")

		type responseResult struct {
			resp *http.Response
			err  error
		}
		respCh := make(chan responseResult, 1)
		go func() {
			resp, err := client.Do(req)
			respCh <- responseResult{resp: resp, err: err}
		}()
		var res responseResult
		select {
		case res = <-respCh:
			if res.err != nil {
				t.Fatalf("early request: %v", res.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for early response headers")
		}
		resp := res.resp
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("early HTTP status = %d, want 200", resp.StatusCode)
		}
		early := t0r2ReadFullBounded(t, resp.Body, len("early-bytes"), 5*time.Second)
		if string(early) != "early-bytes" {
			t.Errorf("early response DATA = %q, want %q", early, "early-bytes")
		}
		// Request body is still open here, before END_STREAM.
		t0r2PipeWrite(t, pw, []byte("request-body"), 5*time.Second)
		if err := pw.Close(); err != nil {
			t.Fatalf("close request body: %v", err)
		}
		rest := t0r2ReadAllBounded(t, resp.Body, 5*time.Second)
		if len(rest) != 0 {
			t.Errorf("remaining early response body = %q, want empty", rest)
		}
		if got := resp.Trailer.Get("X-Script"); got != "early" {
			t.Errorf("early trailer x-script = %q, want early", got)
		}

		frames := peer.Frames()
		streamID := t0r2FindRequestStream(t, frames, "/script/early")
		var earlySeq, endSeq uint64
		for _, f := range frames {
			if f.StreamID != streamID {
				continue
			}
			if f.Direction == peers.FrameSent && f.Type == "DATA" && string(f.Payload) == "early-bytes" {
				earlySeq = f.Seq
			}
			if f.Direction == peers.FrameReceived && f.Flags&t0r2FlagEndStream != 0 {
				endSeq = f.Seq
			}
		}
		if earlySeq == 0 {
			t.Errorf("no sent DATA frame carrying early-bytes recorded on stream %d", streamID)
		}
		if endSeq == 0 {
			t.Errorf("no received END_STREAM frame recorded on stream %d", streamID)
		}
		if earlySeq != 0 && endSeq != 0 && earlySeq >= endSeq {
			t.Errorf("early DATA seq %d is not lower than received END_STREAM seq %d", earlySeq, endSeq)
		}
	})

	t.Run("withhold-credit", func(t *testing.T) {
		const (
			window = 1024
			total  = 4096
		)
		peer := t0r2StartPeer(t, peers.RawPeerOptions{
			InitialStreamWindow: window,
			ManualCredit:        true,
			Scripts:             peers.DefaultRawScripts(),
		})
		raw := t0r2DialRaw(t, peer.Addr(), peer.Certificates())
		raw.waitServerSettings()
		raw.sendHeaders(1, [][2]string{
			{":method", "POST"},
			{":scheme", "https"},
			{":authority", peer.Addr()},
			{":path", "/script/withhold-credit"},
			{"x-credit-release-ms", "300"},
		}, false)
		raw.sendData(1, bytes.Repeat([]byte("a"), window), false)

		// Wait only until the peer records that first DATA chunk, then check
		// immediately that no stream WINDOW_UPDATE was sent yet.
		deadline := time.Now().Add(2 * time.Second)
		recorded := false
		for time.Now().Before(deadline) {
			var recv uint32
			for _, f := range peer.Frames() {
				if f.Direction == peers.FrameReceived && f.Type == "DATA" && f.StreamID == 1 {
					recv += uint32(len(f.Payload))
				}
			}
			if recv >= window {
				recorded = true
				break
			}
			time.Sleep(time.Millisecond)
		}
		if !recorded {
			t.Fatal("peer did not record first 1024-byte request DATA chunk")
		}
		for _, f := range peer.Frames() {
			if f.Direction == peers.FrameSent && f.Type == "WINDOW_UPDATE" && f.StreamID == 1 {
				t.Fatalf("sent stream WINDOW_UPDATE while credit withheld: %+v", f)
			}
		}

		wu := raw.readUntilStreamFrame(1, func(f t0r2Frame) bool {
			return f.typ == t0r2FrameWindowUpdate
		}, 5*time.Second)
		if len(wu.payload) != 4 {
			t.Fatalf("stream WINDOW_UPDATE payload length = %d, want 4", len(wu.payload))
		}
		if inc := binary.BigEndian.Uint32(wu.payload) & 0x7fffffff; inc != window {
			t.Errorf("first stream WINDOW_UPDATE increment = %d, want %d", inc, window)
		}

		remaining := total - window
		for remaining > 0 {
			chunk := window
			if remaining < chunk {
				chunk = remaining
			}
			last := remaining == chunk
			raw.sendData(1, bytes.Repeat([]byte("b"), chunk), last)
			remaining -= chunk
			if !last {
				wu = raw.readUntilStreamFrame(1, func(f t0r2Frame) bool {
					return f.typ == t0r2FrameWindowUpdate
				}, 5*time.Second)
				if len(wu.payload) != 4 {
					t.Fatalf("stream WINDOW_UPDATE payload length = %d, want 4", len(wu.payload))
				}
				if inc := binary.BigEndian.Uint32(wu.payload) & 0x7fffffff; inc != uint32(chunk) {
					t.Errorf("stream WINDOW_UPDATE increment = %d, want withheld chunk %d", inc, chunk)
				}
			}
		}
		_ = raw.readUntilStreamFrame(1, func(f t0r2Frame) bool {
			return f.typ == t0r2FrameHeaders && f.flags&t0r2FlagEndStream != 0
		}, 5*time.Second)

		frames := peer.Frames()
		var streamCredit uint32
		trailerFound := false
		trailerValue := ""
		for _, f := range frames {
			if f.Direction == peers.FrameSent && f.Type == "WINDOW_UPDATE" && f.StreamID == 1 && len(f.Payload) == 4 {
				streamCredit += binary.BigEndian.Uint32(f.Payload) & 0x7fffffff
			}
			if f.Direction == peers.FrameSent && f.Type == "HEADERS" && f.StreamID == 1 && f.Flags&t0r2FlagEndStream != 0 {
				if v, ok := t0r1HeaderValue(f.Headers, "x-script"); ok {
					trailerFound = true
					trailerValue = v
				}
			}
		}
		if !trailerFound {
			t.Error("no sent trailer HEADERS with decoded x-script recorded")
		} else if trailerValue != "withhold-credit" {
			t.Errorf("withhold-credit trailer x-script = %q, want %q", trailerValue, "withhold-credit")
		}
		if streamCredit != total {
			t.Errorf("total sent stream WINDOW_UPDATE credit = %d, want %d request bytes", streamCredit, total)
		}
	})

	t.Run("trailers-only", func(t *testing.T) {
		peer := t0r2StartPeer(t, peers.RawPeerOptions{Scripts: peers.DefaultRawScripts()})
		client := t0r1HTTPClient(t, peer.Certificates())
		resp, body, err := t0r1Request(client, http.MethodGet, "https://"+peer.Addr()+"/script/trailers-only", nil, nil)
		if err != nil {
			t.Fatalf("GET /script/trailers-only: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Errorf("trailers-only HTTP status = %d, want 200", resp.StatusCode)
		}
		if len(body) != 0 {
			t.Errorf("trailers-only body = %q, want empty", body)
		}
		if got := resp.Header.Get("X-Script"); got != "trailers-only" {
			t.Errorf("trailers-only x-script header = %q, want trailers-only", got)
		}
		frames := peer.Frames()
		streamID := t0r2FindRequestStream(t, frames, "/script/trailers-only")
		headersEndStream := false
		dataFrames := 0
		for _, f := range frames {
			if f.Direction != peers.FrameSent || f.StreamID != streamID {
				continue
			}
			if f.Type == "HEADERS" && f.Flags&t0r2FlagEndStream != 0 {
				headersEndStream = true
			}
			if f.Type == "DATA" {
				dataFrames++
			}
		}
		if !headersEndStream {
			t.Errorf("no sent HEADERS with END_STREAM recorded for stream %d", streamID)
		}
		if dataFrames != 0 {
			t.Errorf("sent DATA frame count on stream %d = %d, want 0", streamID, dataFrames)
		}
	})

	t.Run("reset-code-8", func(t *testing.T) {
		peer := t0r2StartPeer(t, peers.RawPeerOptions{Scripts: peers.DefaultRawScripts()})
		client := t0r1HTTPClient(t, peer.Certificates())
		resp, _, err := t0r1Request(client, http.MethodGet, "https://"+peer.Addr()+"/script/reset", nil, map[string]string{
			"x-reset-code": "8",
		})
		if err == nil {
			if resp != nil {
				_ = resp.Body.Close()
			}
			t.Fatal("GET /script/reset with x-reset-code 8 unexpectedly succeeded")
		}
		rst := t0r2WaitFrame(t, peer, 2*time.Second, func(f peers.Frame) bool {
			return f.Direction == peers.FrameSent && f.Type == "RST_STREAM" && len(f.Payload) == 4 && binary.BigEndian.Uint32(f.Payload) == 8
		})
		streamID := t0r2FindRequestStream(t, peer.Frames(), "/script/reset")
		if rst.StreamID != streamID {
			t.Errorf("sent RST_STREAM stream = %d, want request stream %d", rst.StreamID, streamID)
		}
	})

	t.Run("reset-with-goaway", func(t *testing.T) {
		peer := t0r2StartPeer(t, peers.RawPeerOptions{Scripts: peers.DefaultRawScripts()})
		client := t0r1HTTPClient(t, peer.Certificates())
		resp, _, err := t0r1Request(client, http.MethodGet, "https://"+peer.Addr()+"/script/reset", nil, map[string]string{
			"x-reset-code":  "2",
			"x-goaway-code": "1",
		})
		if err == nil {
			if resp != nil {
				_ = resp.Body.Close()
			}
			t.Fatal("GET /script/reset with reset+goaway unexpectedly succeeded")
		}
		rst := t0r2WaitFrame(t, peer, 2*time.Second, func(f peers.Frame) bool {
			return f.Direction == peers.FrameSent && f.Type == "RST_STREAM" && len(f.Payload) == 4 && binary.BigEndian.Uint32(f.Payload) == 2
		})
		goaway := t0r2WaitFrame(t, peer, 2*time.Second, func(f peers.Frame) bool {
			return f.Direction == peers.FrameSent && f.Type == "GOAWAY" && len(f.Payload) == 8 && binary.BigEndian.Uint32(f.Payload[4:8]) == 1
		})
		streamID := t0r2FindRequestStream(t, peer.Frames(), "/script/reset")
		if rst.StreamID != streamID {
			t.Errorf("sent RST_STREAM stream = %d, want request stream %d", rst.StreamID, streamID)
		}
		if goaway.StreamID != 0 {
			t.Errorf("sent GOAWAY stream = %d, want 0", goaway.StreamID)
		}
	})

	t.Run("echo", func(t *testing.T) {
		peer := t0r2StartPeer(t, peers.RawPeerOptions{Scripts: peers.DefaultRawScripts()})
		client := t0r1HTTPClient(t, peer.Certificates())
		payload := []byte("raw-script-echo")
		resp, body, err := t0r1Request(client, http.MethodPost, "https://"+peer.Addr()+"/script/echo", bytes.NewReader(payload), map[string]string{
			"Content-Type": "text/plain",
		})
		if err != nil {
			t.Fatalf("POST /script/echo: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Errorf("echo HTTP status = %d, want 200", resp.StatusCode)
		}
		if !bytes.Equal(body, payload) {
			t.Errorf("echo body = %q, want %q", body, payload)
		}
		if got := resp.Trailer.Get("X-Script"); got != "echo" {
			t.Errorf("echo trailer x-script = %q, want echo", got)
		}
	})
}
