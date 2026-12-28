package peers_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"leanin-grpc/tests/peers"
)

type ctMessage struct {
	flag     byte
	declared uint32
	payload  []byte
}

func ctFrameMessage(payload []byte) []byte {
	out := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(out[1:5], uint32(len(payload)))
	copy(out[5:], payload)
	return out
}

func ctDecodeGRPC(data []byte) ([]ctMessage, error) {
	var out []ctMessage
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
		out = append(out, ctMessage{flag: flag, declared: declared, payload: payload})
	}
	return out, nil
}

func ctStartPeer(t *testing.T, opts peers.GRPCPeerOptions) *peers.GRPCPeer {
	t.Helper()
	peer, err := peers.StartGRPCPeer(opts)
	if err != nil {
		t.Fatalf("StartGRPCPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	return peer
}

func ctClient(t *testing.T) *http.Client {
	t.Helper()
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	protocols.SetHTTP1(false)
	tr := &http.Transport{
		Proxy:     nil,
		Protocols: protocols,
	}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr}
}

func ctPost(ctx context.Context, client *http.Client, addr, path string, body io.Reader, headers map[string]string) (*http.Response, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+path, body)
	if err != nil {
		return nil, nil, fmt.Errorf("build request: %w", err)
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

func ctCheckCleartextHTTP2(t *testing.T, label string, resp *http.Response) {
	t.Helper()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("%s: HTTP status = %d, want 200", label, resp.StatusCode)
	}
	if resp.ProtoMajor != 2 {
		t.Errorf("%s: response HTTP major = %d, want 2", label, resp.ProtoMajor)
	}
	if resp.TLS != nil {
		t.Errorf("%s: response TLS state = %+v, want nil (cleartext)", label, resp.TLS)
	}
}

func ctAssertFollowUpEcho(t *testing.T, client *http.Client, addr, label string, payload []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, body, err := ctPost(ctx, client, addr, peers.GRPCMethodUnary, bytes.NewReader(ctFrameMessage(payload)), nil)
	if err != nil {
		t.Fatalf("%s follow-up unary request failed: %v", label, err)
	}
	ctCheckCleartextHTTP2(t, label+" follow-up", resp)
	msgs, err := ctDecodeGRPC(body)
	if err != nil {
		t.Fatalf("%s decode follow-up response: %v", label, err)
	}
	if len(msgs) != 1 || !bytes.Equal(msgs[0].payload, payload) {
		t.Errorf("%s follow-up response messages = %+v, want exactly one echo of %q", label, msgs, payload)
	}
	if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
		t.Errorf("%s follow-up terminal trailer grpc-status = %q, want 0", label, got)
	}
}

func TestCleartextPeerContract(t *testing.T) {
	t.Run("G1", func(t *testing.T) {
		peer := ctStartPeer(t, peers.GRPCPeerOptions{Cleartext: true})
		client := ctClient(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		payload := []byte("otlp-empty-response-request")
		resp, body, err := ctPost(ctx, client, peer.Addr(), peers.GRPCMethodOTLPExport,
			bytes.NewReader(ctFrameMessage(payload)),
			map[string]string{"x-grpc-test-empty-response": "1"})
		if err != nil {
			t.Fatalf("G1 empty-response request failed: %v", err)
		}
		ctCheckCleartextHTTP2(t, "G1", resp)

		msgs, err := ctDecodeGRPC(body)
		if err != nil {
			t.Fatalf("G1 decode response body: %v", err)
		}
		if len(msgs) != 1 {
			t.Errorf("G1 response message count = %d, want 1 (body %d bytes)", len(msgs), len(body))
		} else {
			if msgs[0].flag != 0 {
				t.Errorf("G1 response message flag = %d, want 0", msgs[0].flag)
			}
			if msgs[0].declared != 0 || len(msgs[0].payload) != 0 {
				t.Errorf("G1 response message declared length = %d (payload %d bytes), want 0", msgs[0].declared, len(msgs[0].payload))
			}
		}
		if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
			t.Errorf("G1 terminal trailer grpc-status = %q, want 0", got)
		}
	})

	t.Run("G2", func(t *testing.T) {
		peer := ctStartPeer(t, peers.GRPCPeerOptions{Cleartext: true})
		client := ctClient(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		triggers := map[string]string{
			"x-grpc-test-status":             "5",
			"x-grpc-test-message":            "not%20found",
			"x-grpc-test-status-details-bin": "Cg5ub3QgZm91bmQ=",
			"x-echo-k":                       "v",
		}
		resp, body, err := ctPost(ctx, client, peer.Addr(), peers.GRPCMethodUnary,
			bytes.NewReader(ctFrameMessage([]byte("ignored"))), triggers)
		if err != nil {
			t.Fatalf("G2 non-OK request failed: %v", err)
		}
		ctCheckCleartextHTTP2(t, "G2", resp)
		if len(body) != 0 {
			t.Errorf("G2 response body = %d bytes, want 0", len(body))
		}
		if got := resp.Header.Get("x-echo-k"); got != "v" {
			t.Errorf("G2 initial header x-echo-k = %q, want v", got)
		}
		wantTrailers := map[string]string{
			"Grpc-Status":             "5",
			"Grpc-Message":            "not%20found",
			"Grpc-Status-Details-Bin": "Cg5ub3QgZm91bmQ=",
			"X-Echo-K":                "v",
		}
		for name, want := range wantTrailers {
			if got := resp.Trailer.Get(name); got != want {
				t.Errorf("G2 trailer %s = %q, want %q", name, got, want)
			}
		}
	})

	t.Run("G3", func(t *testing.T) {
		peer := ctStartPeer(t, peers.GRPCPeerOptions{Cleartext: true})
		client := ctClient(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		triggers := map[string]string{
			"x-grpc-test-trailers-only":      "1",
			"x-grpc-test-status":             "7",
			"x-grpc-test-message":            "denied",
			"x-grpc-test-status-details-bin": "ZGV0YWls",
			"x-echo-t":                       "yes",
		}
		resp, body, err := ctPost(ctx, client, peer.Addr(), peers.GRPCMethodUnary, nil, triggers)
		if err != nil {
			t.Fatalf("G3 trailers-only request failed: %v", err)
		}
		ctCheckCleartextHTTP2(t, "G3", resp)
		if len(body) != 0 {
			t.Errorf("G3 response body = %d bytes, want 0", len(body))
		}
		if mt, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type")); err != nil || mt != "application/grpc" {
			t.Errorf("G3 content-type = %q (media type %q, err %v), want application/grpc", resp.Header.Get("Content-Type"), mt, err)
		}
		wantInitial := map[string]string{
			"Grpc-Status":             "7",
			"Grpc-Message":            "denied",
			"Grpc-Status-Details-Bin": "ZGV0YWls",
			"X-Echo-T":                "yes",
		}
		for name, want := range wantInitial {
			if got := resp.Header.Get(name); got != want {
				t.Errorf("G3 initial header %s = %q, want %q", name, got, want)
			}
		}
		if len(resp.Trailer) != 0 {
			t.Errorf("G3 response trailer map = %v, want empty (no trailing HEADERS block)", resp.Trailer)
		}
	})

	t.Run("G4", func(t *testing.T) {
		peer := ctStartPeer(t, peers.GRPCPeerOptions{Cleartext: true})
		client := ctClient(t)

		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		resp, _, err := ctPost(ctx, client, peer.Addr(), peers.GRPCMethodUnary,
			bytes.NewReader(ctFrameMessage([]byte("deadline"))),
			map[string]string{"x-grpc-test-delay-ms": "5000"})
		if resp != nil {
			_ = resp.Body.Close()
		}
		if err == nil {
			cancel()
			t.Fatal("G4 delayed request unexpectedly succeeded")
		}
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			cancel()
			t.Errorf("G4 deadline request error = %v (ctx err %v), want context.DeadlineExceeded observable", err, ctx.Err())
		}
		cancel()

		ctAssertFollowUpEcho(t, client, peer.Addr(), "G4", []byte("after-deadline"))
	})

	t.Run("G5", func(t *testing.T) {
		peer := ctStartPeer(t, peers.GRPCPeerOptions{Cleartext: true})
		client := ctClient(t)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		type result struct {
			resp *http.Response
			body []byte
			err  error
		}
		started := make(chan struct{})
		resultCh := make(chan result, 1)
		go func() {
			close(started)
			resp, body, err := ctPost(ctx, client, peer.Addr(), peers.GRPCMethodUnary,
				bytes.NewReader(ctFrameMessage([]byte("cancel"))),
				map[string]string{"x-grpc-test-delay-ms": "5000"})
			resultCh <- result{resp: resp, body: body, err: err}
		}()
		<-started
		// Bounded wait for the request to be in flight; no elapsed-time assertion.
		time.Sleep(150 * time.Millisecond)
		cancel()

		var res result
		select {
		case res = <-resultCh:
		case <-time.After(5 * time.Second):
			t.Fatal("G5 cancelled request did not return within the watchdog bound")
		}
		if res.resp != nil {
			_ = res.resp.Body.Close()
		}
		if res.err == nil {
			t.Fatal("G5 cancelled request unexpectedly succeeded")
		}
		if !errors.Is(res.err, context.Canceled) && !errors.Is(ctx.Err(), context.Canceled) {
			t.Errorf("G5 cancelled request error = %v (ctx err %v), want context.Canceled observable", res.err, ctx.Err())
		}

		ctAssertFollowUpEcho(t, client, peer.Addr(), "G5", []byte("after-cancel"))
	})

	t.Run("G6", func(t *testing.T) {
		logPath := filepath.Join(t.TempDir(), "conn.jsonl")
		peer := ctStartPeer(t, peers.GRPCPeerOptions{Cleartext: true, ConnLogPath: logPath})
		client := ctClient(t)

		payloads := [][]byte{
			[]byte("reuse-payload-1"),
			[]byte("reuse-payload-2"),
			[]byte("reuse-payload-3"),
		}
		for i, payload := range payloads {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			resp, body, err := ctPost(ctx, client, peer.Addr(), peers.GRPCMethodOTLPExport,
				bytes.NewReader(ctFrameMessage(payload)), nil)
			cancel()
			label := fmt.Sprintf("G6 request %d", i+1)
			if err != nil {
				t.Fatalf("%s failed: %v", label, err)
			}
			ctCheckCleartextHTTP2(t, label, resp)
			msgs, err := ctDecodeGRPC(body)
			if err != nil {
				t.Fatalf("%s decode response: %v", label, err)
			}
			if len(msgs) != 1 || !bytes.Equal(msgs[0].payload, payload) {
				t.Errorf("%s response messages = %+v, want exactly one echo of %q", label, msgs, payload)
			}
			if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
				t.Errorf("%s terminal trailer grpc-status = %q, want 0", label, got)
			}
		}

		if got := peer.Connections(); got != 1 {
			t.Errorf("G6 peer accepted connections = %d, want 1", got)
		}
		logData, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatalf("G6 read connection log: %v", err)
		}
		var lines []string
		for _, line := range strings.Split(string(logData), "\n") {
			if strings.TrimSpace(line) != "" {
				lines = append(lines, line)
			}
		}
		if len(lines) != 1 {
			t.Errorf("G6 connection log non-empty lines = %d, want 1 (log=%q)", len(lines), string(logData))
		}
		if len(lines) == 1 {
			var rec struct {
				Remote string `json:"remote"`
			}
			if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
				t.Errorf("G6 connection log line is not valid JSON: %v (line=%q)", err, lines[0])
			} else if !strings.HasPrefix(rec.Remote, "127.0.0.1:") {
				t.Errorf("G6 connection log remote = %q, want 127.0.0.1:<port>", rec.Remote)
			}
		}
	})
}
