package peers

import (
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"leanin-grpc/tests/peers/internal/h2"
)

func startRawTestPeer(t *testing.T, opts RawPeerOptions) (*RawPeer, *http.Client) {
	t.Helper()
	peer, err := StartRawPeer(opts)
	if err != nil {
		t.Fatalf("StartRawPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	if !strings.HasPrefix(peer.Addr(), "127.0.0.1:") {
		t.Fatalf("peer address %q is not loopback", peer.Addr())
	}
	return peer, newLoopbackHTTPClient(t, peer.Certificates())
}

func TestRawPeerHandshakeAndEcho(t *testing.T) {
	peer, client := startRawTestPeer(t, RawPeerOptions{Scripts: DefaultRawScripts()})
	certs := peer.Certificates()

	// Real TLS handshake with ALPN h2 using the per-run certificate.
	conn, err := tls.Dial("tcp", peer.Addr(), certs.ClientTLSConfig())
	if err != nil {
		t.Fatalf("TLS dial raw peer: %v", err)
	}
	state := conn.ConnectionState()
	if state.NegotiatedProtocol != "h2" {
		t.Errorf("ALPN = %q, want h2", state.NegotiatedProtocol)
	}
	if len(state.PeerCertificates) == 0 {
		t.Fatal("no peer certificate presented")
	}
	if err := state.PeerCertificates[0].VerifyHostname("127.0.0.1"); err != nil {
		t.Errorf("peer certificate does not cover 127.0.0.1: %v", err)
	}
	_ = conn.Close()

	// Fresh per-run certificates differ between peers.
	other, err := StartRawPeer(RawPeerOptions{Scripts: DefaultRawScripts()})
	if err != nil {
		t.Fatalf("StartRawPeer second: %v", err)
	}
	defer other.Close()
	if bytes.Equal(certs.CAPEM, other.Certificates().CAPEM) {
		t.Error("two raw peers shared a CA certificate")
	}

	// Two GO-client requests over the same HTTP/2 connection: the second
	// exercises dynamic-table and Huffman decoding of a real client.
	for _, payload := range []string{"hello", "again"} {
		resp, body, err := rawPost(client, "https://"+peer.Addr()+"/script/echo", payload)
		if err != nil {
			t.Fatalf("POST /script/echo: %v", err)
		}
		if resp.ProtoMajor != 2 {
			t.Fatalf("response protocol = %s, want HTTP/2", resp.Proto)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP status = %d", resp.StatusCode)
		}
		if string(body) != payload {
			t.Fatalf("echo body = %q, want %q", body, payload)
		}
		if got := resp.Trailer.Get("X-Script"); got != "echo" {
			t.Errorf("trailer x-script = %q, want echo", got)
		}
	}

	frames := peer.Frames()
	var recvHeaderFrames, responseHeaderFrames, sentTrailerFrames, sentDataFrames int
	for _, f := range frames {
		switch {
		case f.Direction == FrameReceived && f.Type == "HEADERS":
			recvHeaderFrames++
			m := fieldsMap(f.Headers)
			if m[":path"] != "/script/echo" {
				t.Errorf("decoded request :path = %q, want /script/echo", m[":path"])
			}
			if m[":method"] != "POST" {
				t.Errorf("decoded request :method = %q, want POST", m[":method"])
			}
			if m["user-agent"] == "" {
				t.Error("decoded request headers lack :user-agent")
			}
		case f.Direction == FrameSent && f.Type == "HEADERS":
			m := fieldsMap(f.Headers)
			if status, ok := m[":status"]; ok {
				responseHeaderFrames++
				if status != "200" {
					t.Errorf("sent response :status = %q, want 200", status)
				}
			} else {
				sentTrailerFrames++
				if m["x-script"] != "echo" {
					t.Errorf("sent trailer x-script = %q, want echo", m["x-script"])
				}
			}
		case f.Direction == FrameSent && f.Type == "DATA":
			sentDataFrames++
			if f.Length != uint32(len(f.Payload)) {
				t.Errorf("recorded DATA length %d != payload length %d", f.Length, len(f.Payload))
			}
		}
	}
	if recvHeaderFrames < 2 {
		t.Errorf("recorded received HEADERS frames = %d, want at least 2", recvHeaderFrames)
	}
	if responseHeaderFrames != 2 {
		t.Errorf("recorded response HEADERS frames = %d, want 2", responseHeaderFrames)
	}
	if sentTrailerFrames != 2 {
		t.Errorf("recorded trailer HEADERS frames = %d, want 2", sentTrailerFrames)
	}
	if sentDataFrames < 2 {
		t.Errorf("recorded sent DATA frames = %d, want at least 2", sentDataFrames)
	}
	assertFrameSeq(t, frames)

	peer.ResetFrames()
	if got := len(peer.Frames()); got != 0 {
		t.Errorf("after ResetFrames, frame count = %d, want 0", got)
	}
}

func rawPost(client *http.Client, url, body string) (*http.Response, []byte, error) {
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Content-Type", "text/plain")
	resp, err := client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp, data, err
}

func assertFrameSeq(t *testing.T, frames []Frame) {
	t.Helper()
	for i := 1; i < len(frames); i++ {
		if frames[i].Seq <= frames[i-1].Seq {
			t.Errorf("frame sequence not increasing at index %d: %d after %d", i, frames[i].Seq, frames[i-1].Seq)
			return
		}
	}
}

func TestRawPeerRealClientLongHeaderValue(t *testing.T) {
	peer, client := startRawTestPeer(t, RawPeerOptions{Scripts: DefaultRawScripts()})
	longValue := strings.Repeat("~", 200)
	req, err := http.NewRequest(http.MethodPost, "https://"+peer.Addr()+"/script/echo", strings.NewReader("ok"))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("x-long-value", longValue)
	resp, body, err := func() (*http.Response, []byte, error) {
		resp, err := client.Do(req)
		if err != nil {
			return nil, nil, err
		}
		data, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, data, readErr
	}()
	if err != nil {
		t.Fatalf("POST /script/echo with 200-byte header: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP status = %d, want 200", resp.StatusCode)
	}
	if string(body) != "ok" {
		t.Errorf("echo body = %q, want ok", body)
	}
	var gotLong string
	for _, f := range peer.Frames() {
		if f.Direction == FrameReceived && f.Type == "HEADERS" {
			if m := fieldsMap(f.Headers); m["x-long-value"] != "" {
				gotLong = m["x-long-value"]
			}
		}
	}
	if gotLong != longValue {
		t.Errorf("decoded request x-long-value length = %d, want %d", len(gotLong), len(longValue))
	}
	if errs := peer.Errors(); len(errs) != 0 {
		t.Errorf("peer errors: %v", errs)
	}
}

func TestRawPeerEarlyResponseBeforeRequestEnd(t *testing.T) {
	peer, client := startRawTestPeer(t, RawPeerOptions{Scripts: DefaultRawScripts()})

	pr, pw := io.Pipe()
	defer pw.Close()
	req, err := http.NewRequest(http.MethodPost, "https://"+peer.Addr()+"/script/early", pr)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.ContentLength = -1
	req.Header.Set("Content-Type", "text/plain")

	type result struct {
		resp *http.Response
		err  error
	}
	respCh := make(chan result, 1)
	go func() {
		resp, err := client.Do(req)
		respCh <- result{resp: resp, err: err}
	}()

	var resp *http.Response
	select {
	case res := <-respCh:
		if res.err != nil {
			t.Fatalf("early request: %v", res.err)
		}
		resp = res.resp
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for early response headers")
	}
	defer resp.Body.Close()

	early := make([]byte, 5)
	if _, err := io.ReadFull(resp.Body, early); err != nil {
		t.Fatalf("read early response DATA before request END_STREAM: %v", err)
	}
	if string(early) != "early" {
		t.Fatalf("early response data = %q, want early", early)
	}

	// Request body is still open at this point.
	if _, err := pw.Write([]byte("request-body")); err != nil {
		t.Fatalf("write request body: %v", err)
	}
	if err := pw.Close(); err != nil {
		t.Fatalf("close request body: %v", err)
	}
	if rest, err := io.ReadAll(resp.Body); err != nil {
		t.Fatalf("read remaining response: %v", err)
	} else if len(rest) != 0 {
		t.Errorf("remaining response body = %q, want empty", rest)
	}
	if got := resp.Trailer.Get("X-Script"); got != "early" {
		t.Errorf("trailer x-script = %q, want early", got)
	}

	frames := peer.Frames()
	var earlySeq uint64
	var endSeq uint64
	for _, f := range frames {
		if f.Direction == FrameSent && f.Type == "DATA" && string(f.Payload) == "early" {
			earlySeq = f.Seq
		}
		if f.Direction == FrameReceived && f.Flags&h2.FlagEndStream != 0 && f.Type != "SETTINGS" {
			endSeq = f.Seq
		}
	}
	if earlySeq == 0 {
		t.Fatalf("no sent DATA 'early' frame recorded in %d frames", len(frames))
	}
	if endSeq == 0 {
		t.Fatalf("no received END_STREAM frame recorded in %d frames", len(frames))
	}
	if earlySeq >= endSeq {
		t.Errorf("early response DATA seq %d was not sent before request END_STREAM seq %d", earlySeq, endSeq)
	}
}

func TestRawPeerWithholdCredit(t *testing.T) {
	gotData := make(chan struct{}, 1)
	release := make(chan struct{})

	handler := func(s *RawStream) error {
		if err := s.SendHeaders([]h2.Field{{Name: ":status", Value: "200"}}); err != nil {
			return err
		}
		released := false
		var withheld uint32
		for {
			ev, err := s.NextEvent(s.Context())
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			switch ev.Type {
			case RawEventData:
				withheld += uint32(len(ev.Data))
				if !released {
					select {
					case gotData <- struct{}{}:
					default:
					}
					select {
					case <-release:
					case <-s.Context().Done():
						return nil
					}
					released = true
				}
				if withheld > 0 {
					if err := s.SendWindowUpdate(withheld); err != nil {
						return err
					}
					if err := s.SendConnectionWindowUpdate(withheld); err != nil {
						return err
					}
					withheld = 0
				}
			case RawEventEndStream:
				return s.SendTrailers([]h2.Field{{Name: "x-script", Value: "withhold"}})
			case RawEventReset:
				return nil
			}
		}
		return s.SendTrailers([]h2.Field{{Name: "x-script", Value: "withhold"}})
	}

	const window = 1024
	const total = 4096
	peer, _ := startRawTestPeer(t, RawPeerOptions{
		InitialStreamWindow: window,
		ManualCredit:        true,
		Scripts:             map[string]RawScriptFunc{"/script/withhold-credit": handler},
	})

	raw := dialRawH2Client(t, peer.Addr(), peer.Certificates())
	raw.waitServerSettings()
	raw.sendHeaders(1, []h2.Field{
		{Name: ":method", Value: "POST"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/script/withhold-credit"},
		{Name: ":authority", Value: peer.Addr()},
	}, false)

	first := bytes.Repeat([]byte("a"), window)
	raw.sendData(1, first, false)
	select {
	case <-gotData:
	case <-time.After(3 * time.Second):
		t.Fatal("handler did not receive first request DATA chunk")
	}

	frames := peer.Frames()
	var recvBytes uint32
	for _, f := range frames {
		if f.Direction == FrameReceived && f.Type == "DATA" && f.StreamID == 1 {
			recvBytes += uint32(len(f.Payload))
		}
		if f.Direction == FrameSent && f.Type == "WINDOW_UPDATE" {
			t.Fatalf("WINDOW_UPDATE sent while credit was withheld: %+v", f)
		}
	}
	if recvBytes != window {
		t.Errorf("received request DATA bytes = %d, want %d", recvBytes, window)
	}

	close(release)
	// The script releases credit with WINDOW_UPDATE frames for the first window.
	wu := raw.nextFrame(func(f h2.Frame) bool {
		return f.Type == h2.FrameWindowUpdate && f.StreamID == 1
	})
	if wu.StreamID != 1 || len(wu.Payload) != 4 {
		t.Fatalf("unexpected WINDOW_UPDATE frame: %+v", wu)
	}
	if inc := binary.BigEndian.Uint32(wu.Payload); inc != window {
		t.Errorf("first stream WINDOW_UPDATE increment = %d, want %d", inc, window)
	}

	rest := bytes.Repeat([]byte("b"), total-window)
	raw.sendData(1, rest, true)
	headerFrames := raw.collectUntil(func(f h2.Frame) bool {
		return f.Type == h2.FrameHeaders && f.Flags&h2.FlagEndStream != 0
	})
	var trailers map[string]string
	for _, f := range headerFrames {
		if f.Type == h2.FrameHeaders && f.Flags&h2.FlagEndStream != 0 {
			fields, err := h2.NewDecoder().DecodeBlock(f.Payload)
			if err != nil {
				t.Fatalf("decode trailers: %v", err)
			}
			trailers = fieldsMap(fields)
		}
	}
	if trailers["x-script"] != "withhold" {
		t.Errorf("trailers = %v, want x-script=withhold", trailers)
	}

	frames = peer.Frames()
	var totalRecv uint32
	var streamWU uint32
	for _, f := range frames {
		if f.Direction == FrameReceived && f.Type == "DATA" && f.StreamID == 1 {
			totalRecv += uint32(len(f.Payload))
		}
		if f.Direction == FrameSent && f.Type == "WINDOW_UPDATE" && f.StreamID == 1 {
			if len(f.Payload) == 4 {
				streamWU += binary.BigEndian.Uint32(f.Payload)
			}
		}
	}
	if totalRecv != total {
		t.Errorf("total received request DATA bytes = %d, want %d", totalRecv, total)
	}
	if streamWU != total {
		t.Errorf("total stream WINDOW_UPDATE credit = %d, want %d", streamWU, total)
	}
}

func TestRawPeerBuiltinScripts(t *testing.T) {
	t.Run("trailers-only", func(t *testing.T) {
		peer, client := startRawTestPeer(t, RawPeerOptions{Scripts: DefaultRawScripts()})
		resp, body, err := rawGet(client, "https://"+peer.Addr()+"/script/trailers-only")
		if err != nil {
			t.Fatalf("GET /script/trailers-only: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP status = %d", resp.StatusCode)
		}
		if len(body) != 0 {
			t.Errorf("body = %q, want empty", body)
		}
		if got := resp.Header.Get("X-Script"); got != "trailers-only" {
			t.Errorf("x-script = %q, want trailers-only", got)
		}
		frames := peer.Frames()
		var streamID uint32
		for _, f := range frames {
			if f.Direction == FrameSent && f.Type == "HEADERS" && f.Flags&h2.FlagEndStream != 0 {
				streamID = f.StreamID
				break
			}
		}
		if streamID == 0 {
			t.Fatal("no sent HEADERS END_STREAM frame recorded")
		}
		for _, f := range frames {
			if f.Direction == FrameSent && f.Type == "DATA" && f.StreamID == streamID {
				t.Errorf("trailers-only response sent DATA: %+v", f)
			}
		}
	})

	t.Run("reset", func(t *testing.T) {
		peer, client := startRawTestPeer(t, RawPeerOptions{Scripts: DefaultRawScripts()})
		req, err := http.NewRequest(http.MethodGet, "https://"+peer.Addr()+"/script/reset", nil)
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		req.Header.Set("x-reset-code", "8")
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			t.Fatal("request unexpectedly succeeded despite RST_STREAM")
		}
		frames := peer.Frames()
		found := false
		for _, f := range frames {
			if f.Direction == FrameSent && f.Type == "RST_STREAM" && len(f.Payload) == 4 {
				if code := binary.BigEndian.Uint32(f.Payload); code == 8 {
					found = true
				}
			}
		}
		if !found {
			t.Errorf("no sent RST_STREAM with code 8 recorded in %d frames", len(frames))
		}
	})

	t.Run("reset with goaway", func(t *testing.T) {
		peer, client := startRawTestPeer(t, RawPeerOptions{Scripts: DefaultRawScripts()})
		req, err := http.NewRequest(http.MethodGet, "https://"+peer.Addr()+"/script/reset", nil)
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		req.Header.Set("x-reset-code", "2")
		req.Header.Set("x-goaway-code", "1")
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			t.Fatal("request unexpectedly succeeded despite RST_STREAM")
		}
		frames := peer.Frames()
		foundGoAway := false
		for _, f := range frames {
			if f.Direction == FrameSent && f.Type == "GOAWAY" && len(f.Payload) == 8 {
				code := binary.BigEndian.Uint32(f.Payload[4:8])
				if code == 1 {
					foundGoAway = true
				}
			}
		}
		if !foundGoAway {
			t.Errorf("no sent GOAWAY with code 1 recorded in %d frames", len(frames))
		}
	})

	t.Run("builtin withhold-credit completes", func(t *testing.T) {
		const window = 512
		const total = 2048
		peer, _ := startRawTestPeer(t, RawPeerOptions{
			InitialStreamWindow: window,
			ManualCredit:        true,
			Scripts:             DefaultRawScripts(),
		})
		raw := dialRawH2Client(t, peer.Addr(), peer.Certificates())
		raw.waitServerSettings()
		raw.sendHeaders(1, []h2.Field{
			{Name: ":method", Value: "POST"},
			{Name: ":scheme", Value: "https"},
			{Name: ":path", Value: "/script/withhold-credit"},
			{Name: ":authority", Value: peer.Addr()},
			{Name: "x-credit-release-ms", Value: "5"},
		}, false)
		raw.sendData(1, bytes.Repeat([]byte("c"), window), false)
		// Wait for the script to release credit, then send the remainder.
		raw.nextFrame(func(f h2.Frame) bool {
			return f.Type == h2.FrameWindowUpdate && f.StreamID == 1
		})
		remaining := bytes.Repeat([]byte("d"), total-window)
		// The client must remain within the 512-byte window until updated;
		// release credit arrives in 512-byte chunks as data is read.
		sent := 0
		for sent < len(remaining) {
			raw.sendData(1, remaining[sent:sent+window], sent+window >= len(remaining))
			sent += window
			if sent < len(remaining) {
				raw.nextFrame(func(f h2.Frame) bool {
					return f.Type == h2.FrameWindowUpdate && f.StreamID == 1
				})
			}
		}
		headers := raw.collectUntil(func(f h2.Frame) bool {
			return f.Type == h2.FrameHeaders && f.Flags&h2.FlagEndStream != 0
		})
		if len(headers) == 0 {
			t.Fatal("no response trailers received")
		}
	})
}

func rawGet(client *http.Client, url string) (*http.Response, []byte, error) {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp, data, err
}

func TestRawPeerCloseUnblocksHandler(t *testing.T) {
	peer, err := StartRawPeer(RawPeerOptions{
		Handler: func(s *RawStream) error {
			// Wait for a request event that never arrives.
			_, err := s.NextEvent(s.Context())
			if err != nil {
				return nil
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("StartRawPeer: %v", err)
	}
	raw := dialRawH2Client(t, peer.Addr(), peer.Certificates())
	raw.waitServerSettings()
	raw.sendHeaders(1, []h2.Field{
		{Name: ":method", Value: "POST"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/hang"},
		{Name: ":authority", Value: peer.Addr()},
	}, false)

	deadline := time.Now().Add(3 * time.Second)
	for {
		seen := false
		for _, f := range peer.Frames() {
			if f.Direction == FrameReceived && f.Type == "HEADERS" && f.StreamID == 1 {
				seen = true
			}
		}
		if seen {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("handler stream never received request HEADERS")
		}
		time.Sleep(10 * time.Millisecond)
	}

	done := make(chan error, 1)
	go func() { done <- peer.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not unblock handler and return")
	}
}

func (c *rawH2Client) waitServerSettings() {
	c.t.Helper()
	if err := c.conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		c.t.Fatalf("set read deadline: %v", err)
	}
	defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()
	for {
		f, err := h2.ReadFrame(c.conn, 1<<24)
		if err != nil {
			c.t.Fatalf("read server SETTINGS: %v", err)
		}
		if f.Type == h2.FrameSettings && f.Flags&h2.FlagAck == 0 {
			if err := h2.WriteFrame(c.conn, h2.Frame{Type: h2.FrameSettings, Flags: h2.FlagAck}); err != nil {
				c.t.Fatalf("write SETTINGS ACK: %v", err)
			}
			return
		}
	}
}

func (c *rawH2Client) nextFrame(match func(h2.Frame) bool) h2.Frame {
	c.t.Helper()
	frames := c.collectUntil(match)
	for _, f := range frames {
		if match(f) {
			return f
		}
	}
	c.t.Fatal("frame not found")
	return h2.Frame{}
}

func (c *rawH2Client) collectUntil(match func(h2.Frame) bool) []h2.Frame {
	c.t.Helper()
	if err := c.conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		c.t.Fatalf("set read deadline: %v", err)
	}
	defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()
	var frames []h2.Frame
	for {
		f, err := h2.ReadFrame(c.conn, 1<<24)
		if err != nil {
			c.t.Fatalf("read frame: %v", err)
		}
		frames = append(frames, f)
		if match(f) {
			return frames
		}
	}
}
