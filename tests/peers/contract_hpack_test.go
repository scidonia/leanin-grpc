package peers_test

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"testing"

	"leanin-grpc/tests/peers"
)

func t0r3HeaderValue(headers []peers.RawHeader, name string) (string, bool) {
	for _, h := range headers {
		if strings.EqualFold(h.Name, name) {
			return h.Value, true
		}
	}
	return "", false
}

func TestT0R3RealClientLongHPACKHeader(t *testing.T) {
	peer, err := peers.StartRawPeer(peers.RawPeerOptions{Scripts: peers.DefaultRawScripts()})
	if err != nil {
		t.Fatalf("StartRawPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	tr := &http.Transport{
		TLSClientConfig:   peer.Certificates().ClientTLSConfig(),
		ForceAttemptHTTP2: true,
	}
	t.Cleanup(tr.CloseIdleConnections)
	client := &http.Client{Transport: tr}

	long127 := strings.Repeat("~", 127)
	long300 := strings.Repeat("~", 300)
	requests := []struct {
		name       string
		headerVal  string
		bodyMarker string
		wantLen    int
	}{
		{name: "127-byte", headerVal: long127, bodyMarker: "body-for-127-byte-header", wantLen: 127},
		{name: "300-byte", headerVal: long300, bodyMarker: "body-for-300-byte-header", wantLen: 300},
	}

	for _, tc := range requests {
		req, err := http.NewRequest(http.MethodPost, "https://"+peer.Addr()+"/script/echo", strings.NewReader(tc.bodyMarker))
		if err != nil {
			t.Fatalf("%s: build request: %v", tc.name, err)
		}
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set("x-long-value", tc.headerVal)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s: POST /script/echo: %v", tc.name, err)
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			t.Fatalf("%s: read echo response: %v", tc.name, readErr)
		}
		if resp.StatusCode != http.StatusOK {
			t.Errorf("%s: HTTP status = %d, want 200", tc.name, resp.StatusCode)
		}
		if string(body) != tc.bodyMarker {
			t.Errorf("%s: response body = %q, want %q", tc.name, body, tc.bodyMarker)
		}
		if got := resp.Trailer.Get("X-Script"); got != "echo" {
			t.Errorf("%s: trailer x-script = %q, want echo", tc.name, got)
		}
	}

	frames := peer.Frames()
	type decodedRequestHeaders struct {
		streamID uint32
		value    string
	}
	var decoded []decodedRequestHeaders
	for _, f := range frames {
		if f.Direction != peers.FrameReceived || f.Type != "HEADERS" {
			continue
		}
		method, mok := t0r3HeaderValue(f.Headers, ":method")
		path, pok := t0r3HeaderValue(f.Headers, ":path")
		if !mok || !pok || method != "POST" || path != "/script/echo" {
			continue
		}
		value, vok := t0r3HeaderValue(f.Headers, "x-long-value")
		if !vok {
			t.Errorf("received HEADERS frame on stream %d lacks decoded x-long-value header", f.StreamID)
			continue
		}
		decoded = append(decoded, decodedRequestHeaders{streamID: f.StreamID, value: value})
	}
	if len(decoded) != len(requests) {
		t.Fatalf("decoded request HEADERS frames for POST /script/echo = %d, want %d (one per request)", len(decoded), len(requests))
	}

	seenValues := map[string]int{}
	seenStreams := map[uint32]bool{}
	for _, item := range decoded {
		if seenStreams[item.streamID] {
			t.Errorf("duplicate request HEADERS frame on stream %d", item.streamID)
		}
		seenStreams[item.streamID] = true
		matched := false
		for _, tc := range requests {
			if item.value == tc.headerVal {
				matched = true
				if len(item.value) != tc.wantLen {
					t.Errorf("decoded x-long-value length = %d, want %d", len(item.value), tc.wantLen)
				}
				if !bytes.Equal([]byte(item.value), []byte(strings.Repeat("~", tc.wantLen))) {
					t.Errorf("decoded x-long-value bytes are not %d '~' bytes", tc.wantLen)
				}
				seenValues[tc.name]++
			}
		}
		if !matched {
			t.Errorf("decoded x-long-value = %q (len %d), want exact 127- or 300-byte request value", item.value, len(item.value))
		}
	}
	for _, tc := range requests {
		if seenValues[tc.name] != 1 {
			t.Errorf("decoded x-long-value matching %s appeared %d times, want 1", tc.name, seenValues[tc.name])
		}
	}
	if errs := peer.Errors(); len(errs) != 0 {
		t.Errorf("RawPeer.Errors() = %v, want empty after both requests", errs)
	}
}
