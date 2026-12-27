package peers

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// gRPC test service paths served by GRPCPeer.
const (
	GRPCServicePath        = "/leanin.grpc.test.Interop"
	GRPCMethodUnary        = GRPCServicePath + "/Unary"
	GRPCMethodServerStream = GRPCServicePath + "/ServerStream"
	GRPCMethodClientStream = GRPCServicePath + "/ClientStream"
	GRPCMethodBidiEcho     = GRPCServicePath + "/BidiEcho"
)

const (
	grpcContentType      = "application/grpc"
	maxGRPCMessageLength = 64 << 20
)

// gRPC status codes used by the peer.
const (
	grpcCodeOK                = 0
	grpcCodeInvalidArgument   = 3
	grpcCodeResourceExhausted = 8
	grpcCodeUnimplemented     = 12
	grpcCodeInternal          = 13
)

// GRPCPeerOptions configures a gRPC interop peer. Zero values generate fresh
// per-run certificates.
type GRPCPeerOptions struct {
	Certificates *Certificates
}

// GRPCPeer is a loopback TLS HTTP/2 gRPC interop server.
type GRPCPeer struct {
	certs *Certificates
	ln    net.Listener
	srv   *http.Server
	addr  string

	tracker handlerTracker
	wg      sync.WaitGroup
}

type handlerTracker struct {
	mu      sync.Mutex
	cond    *sync.Cond
	n       int
	closing bool
}

func (t *handlerTracker) begin() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closing {
		return false
	}
	t.n++
	return true
}

func (t *handlerTracker) end() {
	t.mu.Lock()
	t.n--
	if t.n == 0 {
		t.cond.Broadcast()
	}
	t.mu.Unlock()
}

func (t *handlerTracker) closeAndWait(closeFn func()) {
	t.mu.Lock()
	t.closing = true
	t.mu.Unlock()
	closeFn()
	t.mu.Lock()
	for t.n > 0 {
		t.cond.Wait()
	}
	t.mu.Unlock()
}

// StartGRPCPeer starts a gRPC interop peer on 127.0.0.1:0 using TLS ALPN h2.
func StartGRPCPeer(opts GRPCPeerOptions) (*GRPCPeer, error) {
	certs := opts.Certificates
	if certs == nil {
		var err error
		certs, err = GenerateCertificates()
		if err != nil {
			return nil, fmt.Errorf("grpc peer certificates: %w", err)
		}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("grpc peer listen: %w", err)
	}
	p := &GRPCPeer{
		certs: certs,
		ln:    ln,
		addr:  ln.Addr().String(),
	}
	p.tracker.cond = sync.NewCond(&p.tracker.mu)
	p.srv = &http.Server{
		TLSConfig: certs.ServerTLSConfig(),
		Handler:   http.HandlerFunc(p.serveHTTP),
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		_ = p.srv.ServeTLS(ln, "", "")
	}()
	return p, nil
}

func (p *GRPCPeer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if !p.tracker.begin() {
		http.Error(w, "peer closing", http.StatusServiceUnavailable)
		return
	}
	defer p.tracker.end()
	handleGRPCRequest(w, r)
}

// Addr returns the "127.0.0.1:<port>" address the peer listens on.
func (p *GRPCPeer) Addr() string { return p.addr }

// Certificates returns the per-run certificates used by the peer.
func (p *GRPCPeer) Certificates() *Certificates { return p.certs }

// Close stops the listener, closes active connections, waits for handlers to
// finish and returns.
func (p *GRPCPeer) Close() error {
	var closeErr error
	p.tracker.closeAndWait(func() {
		closeErr = p.srv.Close()
	})
	p.wg.Wait()
	if errors.Is(closeErr, http.ErrServerClosed) {
		return nil
	}
	return closeErr
}

type grpcStatusError struct {
	code    int
	message string
}

func (e *grpcStatusError) Error() string {
	return fmt.Sprintf("grpc status %d: %s", e.code, e.message)
}

type echoHeader struct {
	name   string
	values []string
}

type grpcCall struct {
	w http.ResponseWriter
	r *http.Request

	status     int
	message    string
	messageSet bool
	details    string
	detailsSet bool
	echo       []echoHeader
	delay      int64

	trailersOnly bool
	wroteHeaders bool
}

func headerFirst(h http.Header, name string) (string, bool) {
	vals, ok := h[http.CanonicalHeaderKey(name)]
	if !ok || len(vals) == 0 {
		return "", false
	}
	return vals[0], true
}

func collectEchoHeaders(h http.Header) []echoHeader {
	keys := make([]string, 0, len(h))
	for k := range h {
		if strings.HasPrefix(strings.ToLower(k), "x-echo-") {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	echo := make([]echoHeader, 0, len(keys))
	for _, k := range keys {
		vals := h[k]
		if len(vals) == 0 {
			continue
		}
		echo = append(echo, echoHeader{
			name:   strings.ToLower(k),
			values: append([]string(nil), vals...),
		})
	}
	return echo
}

func newGRPCCall(w http.ResponseWriter, r *http.Request) *grpcCall {
	c := &grpcCall{
		w:    w,
		r:    r,
		echo: collectEchoHeaders(r.Header),
	}
	c.message, c.messageSet = headerFirst(r.Header, "x-grpc-test-message")
	c.details, c.detailsSet = headerFirst(r.Header, "x-grpc-test-status-details-bin")

	rawStatus, hasStatus := headerFirst(r.Header, "x-grpc-test-status")
	if hasStatus {
		v, err := strconv.Atoi(strings.TrimSpace(rawStatus))
		if err != nil || v < 0 || v > 16 {
			c.setError(grpcCodeInvalidArgument, "invalid x-grpc-test-status")
		} else {
			c.status = v
		}
	}

	if rawTrailersOnly, ok := headerFirst(r.Header, "x-grpc-test-trailers-only"); ok {
		c.trailersOnly = strings.TrimSpace(rawTrailersOnly) == "1"
	}

	if rawDelay, ok := headerFirst(r.Header, "x-grpc-test-delay-ms"); ok {
		v, err := strconv.ParseInt(strings.TrimSpace(rawDelay), 10, 64)
		if err != nil || v < 0 {
			c.setError(grpcCodeInvalidArgument, "invalid x-grpc-test-delay-ms")
		} else {
			c.delay = v
		}
	}
	return c
}

func (c *grpcCall) setError(code int, message string) {
	c.status = code
	c.message = message
	c.messageSet = true
	c.details = ""
	c.detailsSet = false
}

func flushResponse(w http.ResponseWriter) {
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

func (c *grpcCall) beginResponse() {
	if c.wroteHeaders {
		return
	}
	c.wroteHeaders = true
	h := c.w.Header()
	h.Set("Content-Type", grpcContentType)
	for _, ep := range c.echo {
		h[ep.name] = append([]string(nil), ep.values...)
	}
	c.w.WriteHeader(http.StatusOK)
	flushResponse(c.w)
}

func (c *grpcCall) writeMessage(payload []byte) error {
	c.beginResponse()
	frame := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(payload)))
	copy(frame[5:], payload)
	if _, err := c.w.Write(frame); err != nil {
		return err
	}
	flushResponse(c.w)
	return nil
}

func (c *grpcCall) writeTerminal() {
	c.beginResponse()
	h := c.w.Header()
	h[http.TrailerPrefix+"grpc-status"] = []string{strconv.Itoa(c.status)}
	if c.messageSet {
		h[http.TrailerPrefix+"grpc-message"] = []string{c.message}
	}
	if c.detailsSet {
		h[http.TrailerPrefix+"grpc-status-details-bin"] = []string{c.details}
	}
	for _, ep := range c.echo {
		h[http.TrailerPrefix+ep.name] = append([]string(nil), ep.values...)
	}
}

func (c *grpcCall) writeTrailersOnly() {
	c.wroteHeaders = true
	h := c.w.Header()
	h.Set("Content-Type", grpcContentType)
	h.Set("Grpc-Status", strconv.Itoa(c.status))
	if c.messageSet {
		h.Set("Grpc-Message", c.message)
	}
	if c.detailsSet {
		h.Set("Grpc-Status-Details-Bin", c.details)
	}
	for _, ep := range c.echo {
		h[ep.name] = append([]string(nil), ep.values...)
	}
	c.w.WriteHeader(http.StatusOK)
	// No body and no flush: the server emits a single HEADERS frame with
	// END_STREAM.
}

func handleGRPCRequest(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor != 2 {
		http.Error(w, "gRPC peer requires HTTP/2", http.StatusHTTPVersionNotSupported)
		return
	}
	c := newGRPCCall(w, r)

	if c.delay > 0 {
		timer := time.NewTimer(time.Duration(c.delay) * time.Millisecond)
		select {
		case <-timer.C:
		case <-r.Context().Done():
			timer.Stop()
			return
		}
	}
	if r.Context().Err() != nil {
		return
	}

	if c.trailersOnly {
		c.writeTrailersOnly()
		return
	}
	if c.status != grpcCodeOK {
		c.writeTerminal()
		return
	}

	switch r.URL.Path {
	case GRPCMethodUnary:
		handleUnary(c)
	case GRPCMethodServerStream:
		handleServerStream(c)
	case GRPCMethodClientStream:
		handleClientStream(c)
	case GRPCMethodBidiEcho:
		handleBidiEcho(c)
	default:
		c.setError(grpcCodeUnimplemented, fmt.Sprintf("unknown method %q", r.URL.Path))
		c.writeTerminal()
	}
}

func (c *grpcCall) handleReadError(err error) {
	if err == nil {
		return
	}
	if c.r.Context().Err() != nil {
		return
	}
	var se *grpcStatusError
	if errors.As(err, &se) {
		c.setError(se.code, se.message)
		c.writeTerminal()
		return
	}
	c.setError(grpcCodeInternal, "request read failed")
	c.writeTerminal()
}

func readGRPCMessage(r io.Reader) ([]byte, error) {
	var hdr [5]byte
	n, err := io.ReadFull(r, hdr[:])
	if err != nil {
		if err == io.EOF && n == 0 {
			return nil, io.EOF
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil, &grpcStatusError{code: grpcCodeInvalidArgument, message: "truncated gRPC message header"}
		}
		return nil, err
	}
	if hdr[0] != 0 {
		return nil, &grpcStatusError{code: grpcCodeUnimplemented, message: "compressed gRPC messages are not supported"}
	}
	length := binary.BigEndian.Uint32(hdr[1:5])
	if uint64(length) > maxGRPCMessageLength {
		return nil, &grpcStatusError{code: grpcCodeResourceExhausted, message: "gRPC message exceeds maximum length"}
	}
	payload := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil, &grpcStatusError{code: grpcCodeInvalidArgument, message: "truncated gRPC message payload"}
			}
			return nil, err
		}
	}
	return payload, nil
}

func handleUnary(c *grpcCall) {
	msg, err := readGRPCMessage(c.r.Body)
	if err != nil {
		if err == io.EOF {
			c.setError(grpcCodeInvalidArgument, "unary request has no message")
			c.writeTerminal()
			return
		}
		c.handleReadError(err)
		return
	}
	if _, err := readGRPCMessage(c.r.Body); err != io.EOF {
		if err == nil {
			c.setError(grpcCodeInvalidArgument, "unary request has more than one message")
			c.writeTerminal()
			return
		}
		c.handleReadError(err)
		return
	}
	if c.r.Context().Err() != nil {
		return
	}
	if err := c.writeMessage(msg); err != nil {
		return
	}
	c.writeTerminal()
}

func handleServerStream(c *grpcCall) {
	count := 3
	if raw, ok := headerFirst(c.r.Header, "x-grpc-test-count"); ok {
		v, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || v < 0 {
			c.setError(grpcCodeInvalidArgument, "invalid x-grpc-test-count")
			c.writeTerminal()
			return
		}
		count = v
	}
	msg, err := readGRPCMessage(c.r.Body)
	if err != nil {
		if err == io.EOF {
			c.setError(grpcCodeInvalidArgument, "server-stream request has no message")
			c.writeTerminal()
			return
		}
		c.handleReadError(err)
		return
	}
	if c.r.Context().Err() != nil {
		return
	}
	c.beginResponse()
	for range count {
		if err := c.writeMessage(msg); err != nil {
			return
		}
		if c.r.Context().Err() != nil {
			return
		}
	}
	c.writeTerminal()
}

func handleClientStream(c *grpcCall) {
	var payload []byte
	for {
		msg, err := readGRPCMessage(c.r.Body)
		if err == io.EOF {
			break
		}
		if err != nil {
			c.handleReadError(err)
			return
		}
		payload = append(payload, msg...)
	}
	if c.r.Context().Err() != nil {
		return
	}
	if err := c.writeMessage(payload); err != nil {
		return
	}
	c.writeTerminal()
}

func handleBidiEcho(c *grpcCall) {
	for {
		msg, err := readGRPCMessage(c.r.Body)
		if err == io.EOF {
			break
		}
		if err != nil {
			c.handleReadError(err)
			return
		}
		if c.r.Context().Err() != nil {
			return
		}
		if err := c.writeMessage(msg); err != nil {
			return
		}
	}
	if c.r.Context().Err() != nil {
		return
	}
	c.beginResponse()
	c.writeTerminal()
}
