package peers

import (
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net/http"
	"testing"
	"time"

	"leanin-grpc/tests/peers/internal/h2"
)

func newLoopbackHTTPClient(t *testing.T, certs *Certificates) *http.Client {
	t.Helper()
	tr := &http.Transport{
		TLSClientConfig:   certs.ClientTLSConfig(),
		ForceAttemptHTTP2: true,
	}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr}
}

func frameGRPCMessage(payload []byte) []byte {
	out := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(out[1:5], uint32(len(payload)))
	copy(out[5:], payload)
	return out
}

func frameGRPCMessages(payloads ...[]byte) []byte {
	var out []byte
	for _, p := range payloads {
		out = append(out, frameGRPCMessage(p)...)
	}
	return out
}

func decodeGRPCMessages(t *testing.T, data []byte) [][]byte {
	t.Helper()
	var out [][]byte
	r := bytes.NewReader(data)
	for {
		msg, err := readGRPCMessage(r)
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("decode gRPC response: %v (raw %d bytes)", err, len(data))
		}
		out = append(out, msg)
	}
}

func doGRPC(t *testing.T, client *http.Client, addr, path string, body []byte, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "https://"+addr+path, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/grpc")
	for k, v := range headers {
		req.Header.Add(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body for %s: %v", path, err)
	}
	return resp, data
}

type rawH2Client struct {
	t    *testing.T
	conn *tls.Conn
	dec  *h2.Decoder
}

func dialRawH2Client(t *testing.T, addr string, certs *Certificates) *rawH2Client {
	t.Helper()
	conn, err := tls.Dial("tcp", addr, certs.ClientTLSConfig())
	if err != nil {
		t.Fatalf("dial raw h2 peer %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	state := conn.ConnectionState()
	if state.NegotiatedProtocol != "h2" {
		t.Fatalf("ALPN negotiated %q, want h2", state.NegotiatedProtocol)
	}
	if _, err := conn.Write([]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")); err != nil {
		t.Fatalf("write client preface: %v", err)
	}
	if err := h2.WriteFrame(conn, h2.Frame{Type: h2.FrameSettings}); err != nil {
		t.Fatalf("write client SETTINGS: %v", err)
	}
	return &rawH2Client{t: t, conn: conn, dec: h2.NewDecoder()}
}

func (c *rawH2Client) sendHeaders(streamID uint32, fields []h2.Field, endStream bool) {
	c.t.Helper()
	flags := h2.FlagEndHeaders
	if endStream {
		flags |= h2.FlagEndStream
	}
	if err := h2.WriteFrame(c.conn, h2.Frame{
		Type:     h2.FrameHeaders,
		Flags:    flags,
		StreamID: streamID,
		Payload:  h2.EncodeHeaderBlock(fields),
	}); err != nil {
		c.t.Fatalf("write request HEADERS: %v", err)
	}
}

func (c *rawH2Client) sendData(streamID uint32, data []byte, endStream bool) {
	c.t.Helper()
	flags := uint8(0)
	if endStream {
		flags |= h2.FlagEndStream
	}
	if err := h2.WriteFrame(c.conn, h2.Frame{
		Type:     h2.FrameData,
		Flags:    flags,
		StreamID: streamID,
		Payload:  data,
	}); err != nil {
		c.t.Fatalf("write request DATA: %v", err)
	}
}

// readStream reads frames for streamID until it ends. It returns the stream's
// frames and the decoded header fields keyed by the index of the HEADERS frame
// that started each block.
func (c *rawH2Client) readStream(streamID uint32) ([]h2.Frame, map[int][]h2.Field) {
	c.t.Helper()
	if err := c.conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		c.t.Fatalf("set read deadline: %v", err)
	}
	defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()

	var frames []h2.Frame
	decoded := make(map[int][]h2.Field)
	var pending []byte
	pendingIdx := -1
	for {
		f, err := h2.ReadFrame(c.conn, 1<<24)
		if err != nil {
			c.t.Fatalf("read frame: %v", err)
		}
		if f.Type == h2.FrameSettings && f.Flags&h2.FlagAck == 0 {
			_ = h2.WriteFrame(c.conn, h2.Frame{Type: h2.FrameSettings, Flags: h2.FlagAck})
			continue
		}
		if f.Type == h2.FramePing && f.Flags&h2.FlagAck == 0 {
			_ = h2.WriteFrame(c.conn, h2.Frame{Type: h2.FramePing, Flags: h2.FlagAck, StreamID: 0, Payload: append([]byte(nil), f.Payload...)})
			continue
		}
		if f.StreamID != streamID {
			continue
		}
		idx := len(frames)
		frames = append(frames, f)
		switch f.Type {
		case h2.FrameHeaders:
			if pendingIdx >= 0 {
				c.t.Fatalf("new HEADERS while a header block was incomplete")
			}
			if f.Flags&h2.FlagEndHeaders != 0 {
				fields, err := c.dec.DecodeBlock(f.Payload)
				if err != nil {
					c.t.Fatalf("decode response HEADERS: %v", err)
				}
				decoded[idx] = fields
			} else {
				pending = append([]byte(nil), f.Payload...)
				pendingIdx = idx
			}
		case h2.FrameContinuation:
			if pendingIdx < 0 {
				c.t.Fatalf("unexpected CONTINUATION frame")
			}
			pending = append(pending, f.Payload...)
			if f.Flags&h2.FlagEndHeaders != 0 {
				fields, err := c.dec.DecodeBlock(pending)
				if err != nil {
					c.t.Fatalf("decode response HEADERS continuation: %v", err)
				}
				decoded[pendingIdx] = fields
				pending = nil
				pendingIdx = -1
			}
		}
		if f.Flags&h2.FlagEndStream != 0 && (f.Type == h2.FrameHeaders || f.Type == h2.FrameData) {
			return frames, decoded
		}
		if f.Type == h2.FrameRSTStream || f.Type == h2.FrameGoAway {
			return frames, decoded
		}
	}
}

func fieldsMap(fields []h2.Field) map[string]string {
	m := make(map[string]string, len(fields))
	for _, f := range fields {
		if _, exists := m[f.Name]; !exists {
			m[f.Name] = f.Value
		}
	}
	return m
}
