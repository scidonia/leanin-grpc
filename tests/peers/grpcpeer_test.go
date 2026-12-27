package peers

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"leanin-grpc/tests/peers/internal/h2"
)

func startTestGRPCPeer(t *testing.T) (*GRPCPeer, *http.Client) {
	t.Helper()
	peer, err := StartGRPCPeer(GRPCPeerOptions{})
	if err != nil {
		t.Fatalf("StartGRPCPeer: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	if !strings.HasPrefix(peer.Addr(), "127.0.0.1:") {
		t.Fatalf("peer address %q is not loopback", peer.Addr())
	}
	return peer, newLoopbackHTTPClient(t, peer.Certificates())
}

func TestGRPCUnaryAndMetadataEcho(t *testing.T) {
	peer, client := startTestGRPCPeer(t)
	resp, body := doGRPC(t, client, peer.Addr(), GRPCMethodUnary, frameGRPCMessage([]byte("hello")), map[string]string{
		"x-echo-foo":       "bar",
		"x-echo-trace-bin": "AAECAw==",
	})

	if resp.ProtoMajor != 2 {
		t.Fatalf("response protocol = %s, want HTTP/2", resp.Proto)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != grpcContentType {
		t.Errorf("content-type = %q, want %q", ct, grpcContentType)
	}
	if got := resp.Header.Get("X-Echo-Foo"); got != "bar" {
		t.Errorf("initial x-echo-foo = %q, want bar", got)
	}
	if got := resp.Header.Get("X-Echo-Trace-Bin"); got != "AAECAw==" {
		t.Errorf("initial x-echo-trace-bin = %q, want AAECAw==", got)
	}
	msgs := decodeGRPCMessages(t, body)
	if len(msgs) != 1 || string(msgs[0]) != "hello" {
		t.Fatalf("unary response messages = %q, want [hello]", msgs)
	}
	if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
		t.Errorf("trailer grpc-status = %q, want 0", got)
	}
	if got := resp.Trailer.Get("X-Echo-Foo"); got != "bar" {
		t.Errorf("trailer x-echo-foo = %q, want bar", got)
	}
	if got := resp.Trailer.Get("X-Echo-Trace-Bin"); got != "AAECAw==" {
		t.Errorf("trailer x-echo-trace-bin = %q, want AAECAw==", got)
	}
}

func TestGRPCServerStream(t *testing.T) {
	peer, client := startTestGRPCPeer(t)

	t.Run("count", func(t *testing.T) {
		resp, body := doGRPC(t, client, peer.Addr(), GRPCMethodServerStream, frameGRPCMessage([]byte("tick")), map[string]string{
			"x-grpc-test-count": "4",
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP status = %d", resp.StatusCode)
		}
		msgs := decodeGRPCMessages(t, body)
		if len(msgs) != 4 {
			t.Fatalf("message count = %d, want 4", len(msgs))
		}
		for i, m := range msgs {
			if string(m) != "tick" {
				t.Errorf("message %d = %q, want tick", i, m)
			}
		}
		if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
			t.Errorf("grpc-status = %q, want 0", got)
		}
	})

	t.Run("count zero", func(t *testing.T) {
		resp, body := doGRPC(t, client, peer.Addr(), GRPCMethodServerStream, frameGRPCMessage([]byte("tick")), map[string]string{
			"x-grpc-test-count": "0",
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP status = %d", resp.StatusCode)
		}
		if len(body) != 0 {
			t.Errorf("zero-count body = %d bytes, want empty", len(body))
		}
		if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
			t.Errorf("grpc-status = %q, want 0", got)
		}
	})

	t.Run("default count", func(t *testing.T) {
		_, body := doGRPC(t, client, peer.Addr(), GRPCMethodServerStream, frameGRPCMessage([]byte("d")), nil)
		msgs := decodeGRPCMessages(t, body)
		if len(msgs) != 3 {
			t.Fatalf("default count = %d, want 3", len(msgs))
		}
	})
}

func TestGRPCClientStream(t *testing.T) {
	peer, client := startTestGRPCPeer(t)

	t.Run("concatenates after end stream", func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pw.Close()
		req, err := http.NewRequest(http.MethodPost, "https://"+peer.Addr()+GRPCMethodClientStream, pr)
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		req.ContentLength = -1
		req.Header.Set("Content-Type", "application/grpc")

		type result struct {
			resp *http.Response
			body []byte
			err  error
		}
		resCh := make(chan result, 1)
		go func() {
			resp, err := client.Do(req)
			if err != nil {
				resCh <- result{err: err}
				return
			}
			data, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			resCh <- result{resp: resp, body: data, err: err}
		}()

		if _, err := pw.Write(frameGRPCMessage([]byte("abc"))); err != nil {
			t.Fatalf("write first request message: %v", err)
		}
		select {
		case res := <-resCh:
			t.Fatalf("server responded before request END_STREAM: resp=%v err=%v", res.resp, res.err)
		case <-time.After(150 * time.Millisecond):
		}
		if _, err := pw.Write(frameGRPCMessage([]byte("def"))); err != nil {
			t.Fatalf("write second request message: %v", err)
		}
		if err := pw.Close(); err != nil {
			t.Fatalf("close request pipe: %v", err)
		}

		res := <-resCh
		if res.err != nil {
			t.Fatalf("client-stream call: %v", res.err)
		}
		if res.resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP status = %d", res.resp.StatusCode)
		}
		msgs := decodeGRPCMessages(t, res.body)
		if len(msgs) != 1 || string(msgs[0]) != "abcdef" {
			t.Fatalf("client-stream response = %q, want [abcdef]", msgs)
		}
		if got := res.resp.Trailer.Get("Grpc-Status"); got != "0" {
			t.Errorf("grpc-status = %q, want 0", got)
		}
	})

	t.Run("empty request yields one empty message", func(t *testing.T) {
		resp, body := doGRPC(t, client, peer.Addr(), GRPCMethodClientStream, nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP status = %d", resp.StatusCode)
		}
		msgs := decodeGRPCMessages(t, body)
		if len(msgs) != 1 || len(msgs[0]) != 0 {
			t.Fatalf("empty client stream response = %q, want one empty message", msgs)
		}
		if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
			t.Errorf("grpc-status = %q, want 0", got)
		}
	})
}

func TestGRPCBidiEchoBeforeEndStream(t *testing.T) {
	peer, client := startTestGRPCPeer(t)
	pr, pw := io.Pipe()
	defer pw.Close()

	req, err := http.NewRequest(http.MethodPost, "https://"+peer.Addr()+GRPCMethodBidiEcho, pr)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.ContentLength = -1
	req.Header.Set("Content-Type", "application/grpc")

	type result struct {
		resp *http.Response
		err  error
	}
	respCh := make(chan result, 1)
	go func() {
		resp, err := client.Do(req)
		respCh <- result{resp: resp, err: err}
	}()

	if _, err := pw.Write(frameGRPCMessage([]byte("one"))); err != nil {
		t.Fatalf("write first bidi message: %v", err)
	}
	var resp *http.Response
	select {
	case res := <-respCh:
		if res.err != nil {
			t.Fatalf("bidi start: %v", res.err)
		}
		resp = res.resp
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for bidi response headers after first message")
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP status = %d", resp.StatusCode)
	}

	readMsg := func() []byte {
		t.Helper()
		done := make(chan struct{})
		var msg []byte
		var err error
		go func() {
			msg, err = readGRPCMessage(resp.Body)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out reading bidi echoed message")
		}
		if err != nil {
			t.Fatalf("read bidi echoed message: %v", err)
		}
		return msg
	}

	// First echo must arrive while the request body is still open.
	if got := readMsg(); string(got) != "one" {
		t.Fatalf("first echo = %q, want one", got)
	}
	if _, err := pw.Write(frameGRPCMessage([]byte("two"))); err != nil {
		t.Fatalf("write second bidi message: %v", err)
	}
	if got := readMsg(); string(got) != "two" {
		t.Fatalf("second echo = %q, want two", got)
	}
	if err := pw.Close(); err != nil {
		t.Fatalf("half-close bidi request: %v", err)
	}
	if _, err := readGRPCMessage(resp.Body); err != io.EOF {
		t.Fatalf("bidi response after half-close: err = %v, want io.EOF", err)
	}
	if got := resp.Trailer.Get("Grpc-Status"); got != "0" {
		t.Errorf("grpc-status = %q, want 0", got)
	}
}

func TestGRPCNonOKStatusAndTrailers(t *testing.T) {
	peer, client := startTestGRPCPeer(t)
	resp, body := doGRPC(t, client, peer.Addr(), GRPCMethodUnary, frameGRPCMessage([]byte("x")), map[string]string{
		"x-grpc-test-status":             "5",
		"x-grpc-test-message":            "not%20found",
		"x-grpc-test-status-details-bin": "Cg5ub3QgZm91bmQ=",
		"x-echo-k":                       "v",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP status = %d, want 200", resp.StatusCode)
	}
	if len(body) != 0 {
		t.Errorf("non-OK response body = %d bytes, want empty", len(body))
	}
	if got := resp.Header.Get("X-Echo-K"); got != "v" {
		t.Errorf("initial x-echo-k = %q, want v", got)
	}
	if got := resp.Trailer.Get("Grpc-Status"); got != "5" {
		t.Errorf("trailer grpc-status = %q, want 5", got)
	}
	if got := resp.Trailer.Get("Grpc-Message"); got != "not%20found" {
		t.Errorf("trailer grpc-message = %q, want verbatim not%%20found", got)
	}
	if got := resp.Trailer.Get("Grpc-Status-Details-Bin"); got != "Cg5ub3QgZm91bmQ=" {
		t.Errorf("trailer grpc-status-details-bin = %q", got)
	}
	if got := resp.Trailer.Get("X-Echo-K"); got != "v" {
		t.Errorf("trailer x-echo-k = %q, want v", got)
	}
}

func TestGRPCTrailersOnly(t *testing.T) {
	peer, client := startTestGRPCPeer(t)

	t.Run("client view", func(t *testing.T) {
		resp, body := doGRPC(t, client, peer.Addr(), GRPCMethodUnary, nil, map[string]string{
			"x-grpc-test-trailers-only":      "1",
			"x-grpc-test-status":             "7",
			"x-grpc-test-message":            "denied",
			"x-grpc-test-status-details-bin": "ZGV0YWls",
			"x-echo-t":                       "yes",
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP status = %d", resp.StatusCode)
		}
		if len(body) != 0 {
			t.Errorf("trailers-only body = %d bytes, want empty", len(body))
		}
		if got := resp.Header.Get("Content-Type"); got != grpcContentType {
			t.Errorf("content-type = %q", got)
		}
		if got := resp.Header.Get("Grpc-Status"); got != "7" {
			t.Errorf("grpc-status header = %q, want 7", got)
		}
		if got := resp.Header.Get("Grpc-Message"); got != "denied" {
			t.Errorf("grpc-message header = %q, want denied", got)
		}
		if got := resp.Header.Get("Grpc-Status-Details-Bin"); got != "ZGV0YWls" {
			t.Errorf("grpc-status-details-bin header = %q", got)
		}
		if got := resp.Header.Get("X-Echo-T"); got != "yes" {
			t.Errorf("x-echo-t header = %q, want yes", got)
		}
		if len(resp.Trailer) != 0 {
			t.Errorf("trailers-only response carried trailers: %v", resp.Trailer)
		}
	})

	t.Run("single HEADERS frame with END_STREAM and no DATA", func(t *testing.T) {
		raw := dialRawH2Client(t, peer.Addr(), peer.Certificates())
		raw.sendHeaders(1, []h2.Field{
			{Name: ":method", Value: "POST"},
			{Name: ":scheme", Value: "https"},
			{Name: ":path", Value: GRPCMethodUnary},
			{Name: ":authority", Value: peer.Addr()},
			{Name: "content-type", Value: "application/grpc"},
			{Name: "x-grpc-test-trailers-only", Value: "1"},
			{Name: "x-grpc-test-status", Value: "7"},
			{Name: "x-grpc-test-message", Value: "denied"},
			{Name: "x-echo-wire", Value: "hi"},
		}, true)
		frames, decoded := raw.readStream(1)
		if len(frames) != 1 {
			t.Fatalf("stream frames = %d (%v), want exactly one HEADERS frame", len(frames), frameTypes(frames))
		}
		f := frames[0]
		if f.Type != h2.FrameHeaders {
			t.Fatalf("frame type = %s, want HEADERS", f.Type)
		}
		if f.Flags&h2.FlagEndStream == 0 || f.Flags&h2.FlagEndHeaders == 0 {
			t.Fatalf("HEADERS flags = %v, want END_STREAM|END_HEADERS", h2.FlagNames(f.Type, f.Flags))
		}
		fields, ok := decoded[0]
		if !ok {
			t.Fatal("response HEADERS were not decoded")
		}
		m := fieldsMap(fields)
		if m["grpc-status"] != "7" {
			t.Errorf("grpc-status = %q, want 7", m["grpc-status"])
		}
		if m["grpc-message"] != "denied" {
			t.Errorf("grpc-message = %q, want denied", m["grpc-message"])
		}
		if m["content-type"] != grpcContentType {
			t.Errorf("content-type = %q", m["content-type"])
		}
		if m["x-echo-wire"] != "hi" {
			t.Errorf("x-echo-wire = %q, want hi", m["x-echo-wire"])
		}
	})
}

func TestGRPCNonOKWireTrailers(t *testing.T) {
	peer, _ := startTestGRPCPeer(t)
	raw := dialRawH2Client(t, peer.Addr(), peer.Certificates())
	raw.sendHeaders(1, []h2.Field{
		{Name: ":method", Value: "POST"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: GRPCMethodUnary},
		{Name: ":authority", Value: peer.Addr()},
		{Name: "content-type", Value: "application/grpc"},
		{Name: "x-grpc-test-status", Value: "5"},
		{Name: "x-grpc-test-message", Value: "failure"},
		{Name: "x-echo-wire", Value: "hi"},
	}, true)
	frames, decoded := raw.readStream(1)
	if len(frames) != 2 {
		t.Fatalf("stream frames = %v, want initial HEADERS then trailing HEADERS", frameTypes(frames))
	}
	if frames[0].Type != h2.FrameHeaders || frames[0].Flags&h2.FlagEndStream != 0 {
		t.Fatalf("first frame = %s flags %v, want HEADERS without END_STREAM", frames[0].Type, h2.FlagNames(frames[0].Type, frames[0].Flags))
	}
	if frames[1].Type != h2.FrameHeaders || frames[1].Flags&h2.FlagEndStream == 0 {
		t.Fatalf("second frame = %s flags %v, want HEADERS with END_STREAM", frames[1].Type, h2.FlagNames(frames[1].Type, frames[1].Flags))
	}
	first := fieldsMap(decoded[0])
	if first["content-type"] != grpcContentType {
		t.Errorf("initial content-type = %q", first["content-type"])
	}
	if first["x-echo-wire"] != "hi" {
		t.Errorf("initial x-echo-wire = %q, want hi", first["x-echo-wire"])
	}
	trailers := fieldsMap(decoded[1])
	if trailers["grpc-status"] != "5" {
		t.Errorf("trailer grpc-status = %q, want 5", trailers["grpc-status"])
	}
	if trailers["grpc-message"] != "failure" {
		t.Errorf("trailer grpc-message = %q, want failure", trailers["grpc-message"])
	}
	if trailers["x-echo-wire"] != "hi" {
		t.Errorf("trailer x-echo-wire = %q, want hi", trailers["x-echo-wire"])
	}
}

func TestGRPCDelayAndDeadline(t *testing.T) {
	peer, client := startTestGRPCPeer(t)

	t.Run("delay applies before response", func(t *testing.T) {
		start := time.Now()
		resp, body := doGRPC(t, client, peer.Addr(), GRPCMethodUnary, frameGRPCMessage([]byte("slow")), map[string]string{
			"x-grpc-test-delay-ms": "80",
		})
		elapsed := time.Since(start)
		if elapsed < 60*time.Millisecond {
			t.Errorf("response after %v, expected delay of about 80ms", elapsed)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP status = %d", resp.StatusCode)
		}
		msgs := decodeGRPCMessages(t, body)
		if len(msgs) != 1 || string(msgs[0]) != "slow" {
			t.Fatalf("delayed response = %q, want [slow]", msgs)
		}
	})

	t.Run("deadline expiry does not kill peer", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+peer.Addr()+GRPCMethodUnary, bytes.NewReader(frameGRPCMessage([]byte("late"))))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		req.Header.Set("Content-Type", "application/grpc")
		req.Header.Set("x-grpc-test-delay-ms", "5000")

		start := time.Now()
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			t.Fatal("request unexpectedly succeeded despite deadline and delay")
		}
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Logf("deadline call error: %v", err)
		}
		if elapsed := time.Since(start); elapsed > 3*time.Second {
			t.Fatalf("deadline call took %v, should stop promptly", elapsed)
		}

		// The peer must still serve later calls.
		resp, body := doGRPC(t, client, peer.Addr(), GRPCMethodUnary, frameGRPCMessage([]byte("after")), nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("follow-up HTTP status = %d", resp.StatusCode)
		}
		msgs := decodeGRPCMessages(t, body)
		if len(msgs) != 1 || string(msgs[0]) != "after" {
			t.Fatalf("follow-up response = %q, want [after]", msgs)
		}
	})

	t.Run("cancellation during delay stops promptly", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+peer.Addr()+GRPCMethodUnary, bytes.NewReader(frameGRPCMessage([]byte("cancel"))))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		req.Header.Set("Content-Type", "application/grpc")
		req.Header.Set("x-grpc-test-delay-ms", "5000")
		errCh := make(chan error, 1)
		go func() {
			resp, err := client.Do(req)
			if err == nil {
				_ = resp.Body.Close()
			}
			errCh <- err
		}()
		time.Sleep(80 * time.Millisecond)
		cancel()
		select {
		case err := <-errCh:
			if err == nil {
				t.Fatal("cancelled call unexpectedly succeeded")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("cancelled call did not stop promptly")
		}
		resp, body := doGRPC(t, client, peer.Addr(), GRPCMethodUnary, frameGRPCMessage([]byte("ok")), nil)
		if resp.StatusCode != http.StatusOK || len(decodeGRPCMessages(t, body)) != 1 {
			t.Fatal("peer unusable after request cancellation")
		}
	})
}

func TestGRPCFramingErrorsAndUnknownMethod(t *testing.T) {
	peer, client := startTestGRPCPeer(t)

	t.Run("unknown method", func(t *testing.T) {
		resp, body := doGRPC(t, client, peer.Addr(), "/leanin.grpc.test.Interop/Missing", frameGRPCMessage([]byte("x")), nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP status = %d, want 200 for gRPC-level status", resp.StatusCode)
		}
		if ct := resp.Header.Get("Content-Type"); ct != grpcContentType {
			t.Errorf("content-type = %q", ct)
		}
		if len(body) != 0 {
			t.Errorf("unknown method body = %d bytes, want empty", len(body))
		}
		if got := resp.Trailer.Get("Grpc-Status"); got != "12" {
			t.Errorf("grpc-status = %q, want 12 (UNIMPLEMENTED)", got)
		}
	})

	t.Run("compressed flag", func(t *testing.T) {
		resp, body := doGRPC(t, client, peer.Addr(), GRPCMethodUnary, []byte{1, 0, 0, 0, 0}, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP status = %d, want 200", resp.StatusCode)
		}
		if len(body) != 0 {
			t.Errorf("compressed error body = %d bytes, want empty", len(body))
		}
		if got := resp.Trailer.Get("Grpc-Status"); got != "12" {
			t.Errorf("grpc-status = %q, want 12 (UNIMPLEMENTED)", got)
		}
	})

	t.Run("truncated framing", func(t *testing.T) {
		resp, body := doGRPC(t, client, peer.Addr(), GRPCMethodUnary, []byte{0, 0, 0, 0, 5, 1, 2}, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP status = %d, want 200", resp.StatusCode)
		}
		if len(body) != 0 {
			t.Errorf("truncated error body = %d bytes, want empty", len(body))
		}
		if got := resp.Trailer.Get("Grpc-Status"); got != "3" {
			t.Errorf("grpc-status = %q, want 3 (INVALID_ARGUMENT)", got)
		}
	})

	t.Run("invalid status trigger", func(t *testing.T) {
		resp, _ := doGRPC(t, client, peer.Addr(), GRPCMethodUnary, frameGRPCMessage([]byte("x")), map[string]string{
			"x-grpc-test-status": "99",
		})
		if got := resp.Trailer.Get("Grpc-Status"); got != "3" {
			t.Errorf("grpc-status = %q, want 3", got)
		}
	})
}

func TestGRPCPeerClose(t *testing.T) {
	peer, client := startTestGRPCPeer(t)
	_, body := doGRPC(t, client, peer.Addr(), GRPCMethodUnary, frameGRPCMessage([]byte("bye")), nil)
	if len(decodeGRPCMessages(t, body)) != 1 {
		t.Fatal("pre-close call failed")
	}
	addr := peer.Addr()
	if err := peer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := peer.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, "https://"+addr+GRPCMethodUnary, bytes.NewReader(frameGRPCMessage([]byte("x"))))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if resp, err := client.Do(req); err == nil {
		_ = resp.Body.Close()
		t.Fatal("request succeeded after peer Close")
	}
}

func frameTypes(frames []h2.Frame) []string {
	out := make([]string, len(frames))
	for i, f := range frames {
		out[i] = f.Type.String()
	}
	return out
}
