package peers_test

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"mime"
	"net/http"
	"testing"
	"time"

	"leanin-grpc/tests/peers"
)

type t0gsMessage struct {
	flag     byte
	declared uint32
	payload  []byte
}

func t0gsFrameMessage(payload []byte) []byte {
	out := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(out[1:5], uint32(len(payload)))
	copy(out[5:], payload)
	return out
}

func t0gsDecodeGRPC(data []byte) ([]t0gsMessage, error) {
	var out []t0gsMessage
	for len(data) > 0 {
		if len(data) < 5 {
			return nil, fmt.Errorf("truncated gRPC message header: %d trailing bytes", len(data))
		}
		flag := data[0]
		declared := binary.BigEndian.Uint32(data[1:5])
		data = data[5:]
		if uint64(len(data)) < uint64(declared) {
			return nil, fmt.Errorf("truncated gRPC message payload: declared %d, have %d", declared, len(data))
		}
		payload := append([]byte(nil), data[:declared]...)
		data = data[declared:]
		out = append(out, t0gsMessage{flag: flag, declared: declared, payload: payload})
	}
	return out, nil
}

func t0gsClient(t *testing.T, certs *peers.Certificates) *http.Client {
	t.Helper()
	tr := &http.Transport{
		TLSClientConfig:   certs.ClientTLSConfig(),
		ForceAttemptHTTP2: true,
	}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr}
}

func t0gsDoGRPC(t *testing.T, client *http.Client, addr, path string, framedBody []byte, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "https://"+addr+path, bytes.NewReader(framedBody))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/grpc")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read response body for %s: %v", path, err)
	}
	return resp, data
}

func t0gsReadAllBounded(t *testing.T, r io.Reader, timeout time.Duration) []byte {
	t.Helper()
	type result struct {
		data []byte
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		b, err := io.ReadAll(r)
		ch <- result{data: b, err: err}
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

func t0gsReadOneMessage(t *testing.T, br *bufio.Reader, timeout time.Duration) t0gsMessage {
	t.Helper()
	type result struct {
		msg t0gsMessage
		err error
	}
	ch := make(chan result, 1)
	go func() {
		var hdr [5]byte
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			ch <- result{err: err}
			return
		}
		length := binary.BigEndian.Uint32(hdr[1:5])
		payload := make([]byte, length)
		if _, err := io.ReadFull(br, payload); err != nil {
			ch <- result{err: err}
			return
		}
		ch <- result{msg: t0gsMessage{flag: hdr[0], declared: length, payload: payload}}
	}()
	select {
	case out := <-ch:
		if out.err != nil {
			t.Fatalf("read response message: %v", out.err)
		}
		return out.msg
	case <-time.After(timeout):
		t.Fatalf("timed out after %v waiting for response message", timeout)
		return t0gsMessage{}
	}
}

func t0gsPipeWrite(t *testing.T, pw *io.PipeWriter, data []byte, timeout time.Duration) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := pw.Write(data)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("write request message: %v", err)
		}
	case <-time.After(timeout):
		t.Fatalf("timed out after %v writing request message", timeout)
	}
}

func TestT0G1UnaryRoundTrip(t *testing.T) {
	peer, err := peers.StartGRPCPeer(peers.GRPCPeerOptions{})
	if err != nil {
		t.Fatalf("StartGRPCPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	requestPayload := []byte("unary-request-payload")
	framed := t0gsFrameMessage(requestPayload)
	client := t0gsClient(t, peer.Certificates())
	resp, body := t0gsDoGRPC(t, client, peer.Addr(), "/leanin.grpc.test.Interop/Unary", framed, nil)

	if resp.StatusCode != http.StatusOK {
		t.Errorf("HTTP status = %d, want 200", resp.StatusCode)
	}
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/grpc" {
		t.Errorf("response content-type = %q (media type %q, err %v), want application/grpc", resp.Header.Get("Content-Type"), mediaType, err)
	}
	msgs, err := t0gsDecodeGRPC(body)
	if err != nil {
		t.Fatalf("decode response body: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("response message count = %d, want 1", len(msgs))
	}
	if msgs[0].flag != 0 {
		t.Errorf("compression flag = %d, want 0", msgs[0].flag)
	}
	if msgs[0].declared != uint32(len(requestPayload)) {
		t.Errorf("declared message length = %d, want payload length %d", msgs[0].declared, len(requestPayload))
	}
	if !bytes.Equal(msgs[0].payload, requestPayload) {
		t.Errorf("response payload = %q, want request payload %q", msgs[0].payload, requestPayload)
	}
	if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
		t.Errorf("terminal trailer grpc-status = %q, want 0", got)
	}
}

func TestT0G2ServerStreamingShape(t *testing.T) {
	peer, err := peers.StartGRPCPeer(peers.GRPCPeerOptions{})
	if err != nil {
		t.Fatalf("StartGRPCPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	requestPayload := []byte("tick")
	client := t0gsClient(t, peer.Certificates())

	countFour := "4"
	countZero := "0"
	cases := []struct {
		name        string
		countHeader *string
		wantCount   int
	}{
		{name: "count-4", countHeader: &countFour, wantCount: 4},
		{name: "count-0", countHeader: &countZero, wantCount: 0},
		{name: "default-3", countHeader: nil, wantCount: 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			headers := map[string]string{}
			if tc.countHeader != nil {
				headers["x-grpc-test-count"] = *tc.countHeader
			}
			resp, body := t0gsDoGRPC(t, client, peer.Addr(), "/leanin.grpc.test.Interop/ServerStream", t0gsFrameMessage(requestPayload), headers)
			if resp.StatusCode != http.StatusOK {
				t.Errorf("HTTP status = %d, want 200", resp.StatusCode)
			}
			if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
				t.Errorf("terminal trailer grpc-status = %q, want 0", got)
			}
			msgs, err := t0gsDecodeGRPC(body)
			if err != nil {
				t.Fatalf("decode response body: %v", err)
			}
			if len(msgs) != tc.wantCount {
				t.Fatalf("response message count = %d, want %d", len(msgs), tc.wantCount)
			}
			for i, msg := range msgs {
				if msg.flag != 0 {
					t.Errorf("message %d compression flag = %d, want 0", i, msg.flag)
				}
				if !bytes.Equal(msg.payload, requestPayload) {
					t.Errorf("message %d payload = %q, want %q", i, msg.payload, requestPayload)
				}
			}
		})
	}
}

func TestT0G3ClientStreamingShape(t *testing.T) {
	peer, err := peers.StartGRPCPeer(peers.GRPCPeerOptions{})
	if err != nil {
		t.Fatalf("StartGRPCPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	client := t0gsClient(t, peer.Certificates())
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })

	req, err := http.NewRequest(http.MethodPost, "https://"+peer.Addr()+"/leanin.grpc.test.Interop/ClientStream", pr)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.ContentLength = -1
	req.Header.Set("Content-Type", "application/grpc")

	type responseResult struct {
		resp *http.Response
		err  error
	}
	respCh := make(chan responseResult, 1)
	go func() {
		resp, err := client.Do(req)
		respCh <- responseResult{resp: resp, err: err}
	}()

	writeErr := make(chan error, 1)
	go func() {
		for _, payload := range []string{"a", "b", "c"} {
			if _, err := pw.Write(t0gsFrameMessage([]byte(payload))); err != nil {
				writeErr <- err
				return
			}
		}
		writeErr <- nil
	}()
	select {
	case err := <-writeErr:
		if err != nil {
			t.Fatalf("write three request messages: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out writing three request messages")
	}

	// The request body remains open: no response message may be observable.
	select {
	case res := <-respCh:
		if res.resp != nil {
			_ = res.resp.Body.Close()
		}
		t.Fatalf("response became observable before request body close: err=%v", res.err)
	case <-time.After(200 * time.Millisecond):
	}

	if err := pw.Close(); err != nil {
		t.Fatalf("close request body: %v", err)
	}
	var res responseResult
	select {
	case res = <-respCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for response after request END_STREAM")
	}
	if res.err != nil {
		t.Fatalf("client-stream request: %v", res.err)
	}
	defer res.resp.Body.Close()
	if res.resp.StatusCode != http.StatusOK {
		t.Errorf("HTTP status = %d, want 200", res.resp.StatusCode)
	}
	body := t0gsReadAllBounded(t, res.resp.Body, 5*time.Second)
	msgs, err := t0gsDecodeGRPC(body)
	if err != nil {
		t.Fatalf("decode response body: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("response message count = %d, want 1", len(msgs))
	}
	if string(msgs[0].payload) != "abc" {
		t.Errorf("response payload = %q, want concatenation %q", msgs[0].payload, "abc")
	}
	if got := res.resp.Trailer.Get("Grpc-Status"); got != "0" {
		t.Errorf("terminal trailer grpc-status = %q, want 0", got)
	}
}

func TestT0G4BidiEchoBeforeEndStream(t *testing.T) {
	peer, err := peers.StartGRPCPeer(peers.GRPCPeerOptions{})
	if err != nil {
		t.Fatalf("StartGRPCPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	client := t0gsClient(t, peer.Certificates())
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })

	req, err := http.NewRequest(http.MethodPost, "https://"+peer.Addr()+"/leanin.grpc.test.Interop/BidiEcho", pr)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.ContentLength = -1
	req.Header.Set("Content-Type", "application/grpc")

	type responseResult struct {
		resp *http.Response
		err  error
	}
	respCh := make(chan responseResult, 1)
	go func() {
		resp, err := client.Do(req)
		respCh <- responseResult{resp: resp, err: err}
	}()

	t0gsPipeWrite(t, pw, t0gsFrameMessage([]byte("one")), 5*time.Second)

	var res responseResult
	select {
	case res = <-respCh:
		if res.err != nil {
			t.Fatalf("bidi request response headers: %v", res.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for bidi response after first message")
	}
	defer res.resp.Body.Close()
	br := bufio.NewReader(res.resp.Body)

	first := t0gsReadOneMessage(t, br, 5*time.Second)
	if string(first.payload) != "one" {
		t.Errorf("first response payload = %q, want %q", first.payload, "one")
	}

	t0gsPipeWrite(t, pw, t0gsFrameMessage([]byte("two")), 5*time.Second)
	second := t0gsReadOneMessage(t, br, 5*time.Second)
	if string(second.payload) != "two" {
		t.Errorf("second response payload = %q, want %q", second.payload, "two")
	}

	if err := pw.Close(); err != nil {
		t.Fatalf("close request body: %v", err)
	}
	rest := t0gsReadAllBounded(t, br, 5*time.Second)
	if len(rest) != 0 {
		t.Errorf("response carried %d extra bytes after request half-close, want 0", len(rest))
	}
	if got := res.resp.Trailer.Get("Grpc-Status"); got != "0" {
		t.Errorf("terminal trailer grpc-status = %q, want 0", got)
	}
}
