package h2

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

const (
	clientPreface        = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
	defaultWindowSize    = 65535
	defaultMaxFrameSize  = 16384
	maxReceiveFrameBytes = 1 << 24
)

// Direction is the side a recorded frame belongs to.
type Direction string

const (
	DirectionRecv Direction = "recv"
	DirectionSend Direction = "send"
)

// RecordedFrame is a wire frame captured by the raw HTTP/2 peer.
type RecordedFrame struct {
	Direction   Direction `json:"direction"`
	Seq         uint64    `json:"seq"`
	Type        string    `json:"type"`
	Flags       uint8     `json:"flags"`
	FlagNames   []string  `json:"flag_names,omitempty"`
	StreamID    uint32    `json:"stream_id"`
	Length      uint32    `json:"length"`
	Payload     []byte    `json:"payload,omitempty"`
	HeaderBlock []byte    `json:"header_block,omitempty"`
	Headers     []Field   `json:"headers,omitempty"`
}

// EventType names a stream event delivered to a script handler.
type EventType string

const (
	EventHeaders   EventType = "headers"
	EventData      EventType = "data"
	EventEndStream EventType = "end_stream"
	EventReset     EventType = "reset"
)

// Event is one incremental stream event.
type Event struct {
	Type    EventType `json:"type"`
	Data    []byte    `json:"data,omitempty"`
	Headers []Field   `json:"headers,omitempty"`
	ErrCode uint32    `json:"err_code,omitempty"`
}

// StreamHandler runs for one request stream. Returning an error is reported to
// the server's ErrorLog.
type StreamHandler func(*Stream) error

// ServerOptions configures a raw HTTP/2 TLS server.
type ServerOptions struct {
	TLSConfig           *tls.Config
	InitialStreamWindow uint32
	InitialConnWindow   uint32
	ManualCredit        bool
	Handler             StreamHandler
	Scripts             map[string]StreamHandler
	DefaultHandler      StreamHandler
	ErrorLog            io.Writer
}

// Server is a raw HTTP/2 TLS peer over a loopback listener.
type Server struct {
	opts ServerOptions

	ln net.Listener

	mu     sync.Mutex
	conns  map[*serverConn]struct{}
	closed bool

	acceptDone chan struct{}
	wg         sync.WaitGroup

	framesMu sync.Mutex
	frames   []RecordedFrame
	seq      uint64

	errMu sync.Mutex
	errs  []error
}

// StartServer starts a raw HTTP/2 TLS server on addr (typically "127.0.0.1:0").
func StartServer(addr string, opts ServerOptions) (*Server, error) {
	if opts.TLSConfig == nil {
		return nil, errors.New("h2: TLSConfig is required")
	}
	if opts.InitialConnWindow != 0 && opts.InitialConnWindow < defaultWindowSize {
		return nil, fmt.Errorf("h2: InitialConnWindow %d is below the HTTP/2 default %d", opts.InitialConnWindow, defaultWindowSize)
	}
	if opts.InitialStreamWindow > 0x7fffffff {
		return nil, fmt.Errorf("h2: InitialStreamWindow %d exceeds 2^31-1", opts.InitialStreamWindow)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("h2: listen %q: %w", addr, err)
	}
	s := &Server{
		opts:       opts,
		ln:         ln,
		conns:      make(map[*serverConn]struct{}),
		acceptDone: make(chan struct{}),
	}
	go s.acceptLoop()
	return s, nil
}

// Addr returns the listener's bound address.
func (s *Server) Addr() string {
	return s.ln.Addr().String()
}

// Frames returns a snapshot of recorded frames.
func (s *Server) Frames() []RecordedFrame {
	s.framesMu.Lock()
	defer s.framesMu.Unlock()
	out := make([]RecordedFrame, len(s.frames))
	for i, f := range s.frames {
		nf := f
		nf.FlagNames = append([]string(nil), f.FlagNames...)
		nf.Payload = append([]byte(nil), f.Payload...)
		nf.HeaderBlock = append([]byte(nil), f.HeaderBlock...)
		nf.Headers = append([]Field(nil), f.Headers...)
		out[i] = nf
	}
	return out
}

// ResetFrames clears recorded frames and restarts the sequence counter.
func (s *Server) ResetFrames() {
	s.framesMu.Lock()
	s.frames = nil
	s.seq = 0
	s.framesMu.Unlock()
}

// Errors returns handler errors reported so far.
func (s *Server) Errors() []error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return append([]error(nil), s.errs...)
}

func (s *Server) recordError(err error) {
	if err == nil {
		return
	}
	s.errMu.Lock()
	s.errs = append(s.errs, err)
	s.errMu.Unlock()
	if s.opts.ErrorLog != nil {
		fmt.Fprintf(s.opts.ErrorLog, "h2: handler error: %v\n", err)
	}
}

func (s *Server) recordFrame(dir Direction, f Frame, headers []Field, headerBlock []byte) int {
	s.framesMu.Lock()
	defer s.framesMu.Unlock()
	s.seq++
	idx := len(s.frames)
	s.frames = append(s.frames, RecordedFrame{
		Direction:   dir,
		Seq:         s.seq,
		Type:        f.Type.String(),
		Flags:       f.Flags,
		FlagNames:   FlagNames(f.Type, f.Flags),
		StreamID:    f.StreamID,
		Length:      uint32(len(f.Payload)),
		Payload:     append([]byte(nil), f.Payload...),
		HeaderBlock: append([]byte(nil), headerBlock...),
		Headers:     append([]Field(nil), headers...),
	})
	return idx
}

func (s *Server) updateRecordHeaders(idx int, headerBlock []byte, headers []Field) {
	s.framesMu.Lock()
	defer s.framesMu.Unlock()
	if idx < 0 || idx >= len(s.frames) {
		return
	}
	s.frames[idx].HeaderBlock = append([]byte(nil), headerBlock...)
	s.frames[idx].Headers = append([]Field(nil), headers...)
}

func (s *Server) acceptLoop() {
	defer close(s.acceptDone)
	for {
		rawConn, err := s.ln.Accept()
		if err != nil {
			return
		}
		tlsConn := tls.Server(rawConn, s.opts.TLSConfig)
		sc := &serverConn{
			srv:              s,
			conn:             tlsConn,
			dec:              NewDecoder(),
			streams:          make(map[uint32]*Stream),
			sendConnWindow:   defaultWindowSize,
			peerInitWin:      defaultWindowSize,
			peerMaxFrameSize: defaultMaxFrameSize,
		}
		sc.ctx, sc.cancel = context.WithCancel(context.Background())
		sc.winCond = sync.NewCond(&sc.mu)

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			rawConn.Close()
			return
		}
		s.conns[sc] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()

		go func() {
			defer s.wg.Done()
			defer s.removeConn(sc)
			sc.serve()
		}()
	}
}

func (s *Server) removeConn(sc *serverConn) {
	s.mu.Lock()
	delete(s.conns, sc)
	s.mu.Unlock()
}

// Close stops the listener, closes active connections, interrupts handlers and
// waits for all server goroutines to finish.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		<-s.acceptDone
		s.wg.Wait()
		return nil
	}
	s.closed = true
	conns := make([]*serverConn, 0, len(s.conns))
	for sc := range s.conns {
		conns = append(conns, sc)
	}
	s.mu.Unlock()

	err := s.ln.Close()
	<-s.acceptDone
	for _, sc := range conns {
		sc.closeConn()
	}
	s.wg.Wait()
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

type connError struct {
	code uint32
	err  error
}

func (e *connError) Error() string { return e.err.Error() }
func (e *connError) Unwrap() error { return e.err }

type pendingHeaders struct {
	streamID   uint32
	block      []byte
	endStream  bool
	frameIndex int
}

type serverConn struct {
	srv  *Server
	conn *tls.Conn
	br   *bufio.Reader

	ctx    context.Context
	cancel context.CancelFunc

	dec *Decoder

	mu               sync.Mutex
	winCond          *sync.Cond
	closed           bool
	streams          map[uint32]*Stream
	lastID           uint32
	peerInitWin      int64
	peerMaxFrameSize uint32

	sendConnWindow int64

	recvStreamWindow uint32
	recvConnWindow   uint32
	streamUnacked    map[uint32]uint32
	connUnacked      uint32

	writeMu  sync.Mutex
	handlers sync.WaitGroup

	pending *pendingHeaders
}

func (c *serverConn) serve() {
	defer c.cleanup()

	_ = c.conn.SetDeadline(time.Now().Add(10 * time.Second))
	if err := c.conn.Handshake(); err != nil {
		return
	}
	if c.conn.ConnectionState().NegotiatedProtocol != "h2" {
		return
	}
	_ = c.conn.SetDeadline(time.Time{})

	c.br = bufio.NewReader(c.conn)
	preface := make([]byte, len(clientPreface))
	if _, err := io.ReadFull(c.br, preface); err != nil {
		return
	}
	if string(preface) != clientPreface {
		return
	}

	c.sendInitialSettings()

	for {
		f, err := ReadFrame(c.br, maxReceiveFrameBytes)
		if err != nil {
			return
		}
		if err := c.handleFrame(f); err != nil {
			code := uint32(1) // PROTOCOL_ERROR
			var ce *connError
			if errors.As(err, &ce) {
				code = ce.code
			}
			_ = c.sendGoAway(0, code)
			return
		}
	}
}

func (c *serverConn) cleanup() {
	c.mu.Lock()
	c.closed = true
	for _, s := range c.streams {
		s.cancel()
	}
	c.mu.Unlock()
	c.cancel()
	c.winCond.Broadcast()
	_ = c.conn.Close()
	c.handlers.Wait()
}

func (c *serverConn) closeConn() {
	c.mu.Lock()
	c.closed = true
	for _, s := range c.streams {
		s.cancel()
	}
	c.mu.Unlock()
	c.cancel()
	c.winCond.Broadcast()
	_ = c.conn.Close()
}

func (c *serverConn) sendInitialSettings() {
	streamWin := c.srv.opts.InitialStreamWindow
	if streamWin == 0 {
		streamWin = defaultWindowSize
	}
	connWin := c.srv.opts.InitialConnWindow
	if connWin == 0 {
		connWin = defaultWindowSize
	}
	c.mu.Lock()
	c.recvStreamWindow = streamWin
	c.recvConnWindow = connWin
	c.streamUnacked = make(map[uint32]uint32)
	c.mu.Unlock()

	var payload []byte
	if streamWin != defaultWindowSize {
		payload = appendSetting(payload, 4, streamWin) // SETTINGS_INITIAL_WINDOW_SIZE
	}
	_ = c.writeFrame(Frame{Type: FrameSettings, StreamID: 0, Payload: payload})
	if connWin > defaultWindowSize {
		var inc [4]byte
		binary.BigEndian.PutUint32(inc[:], connWin-defaultWindowSize)
		_ = c.writeFrame(Frame{Type: FrameWindowUpdate, StreamID: 0, Payload: inc[:]})
	}
}

func appendSetting(dst []byte, id uint16, v uint32) []byte {
	var b [6]byte
	binary.BigEndian.PutUint16(b[0:2], id)
	binary.BigEndian.PutUint32(b[2:6], v)
	return append(dst, b[:]...)
}

func (c *serverConn) writeFrame(f Frame) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	var hb []byte
	if f.Type == FrameHeaders || f.Type == FrameContinuation {
		hb = f.Payload
	}
	c.srv.recordFrame(DirectionSend, f, nil, hb)
	return WriteFrame(c.conn, f)
}

func (c *serverConn) writeHeaderFrames(streamID uint32, fields []Field, endStream bool) error {
	block := EncodeHeaderBlock(fields)
	c.mu.Lock()
	maxFrame := int(c.peerMaxFrameSize)
	c.mu.Unlock()
	if maxFrame <= 0 {
		maxFrame = defaultMaxFrameSize
	}
	first := true
	sentAny := false
	for {
		var chunk []byte
		if len(block) == 0 {
			if sentAny {
				return nil
			}
			chunk = nil
		} else {
			n := len(block)
			if n > maxFrame {
				n = maxFrame
			}
			chunk = block[:n]
			block = block[n:]
		}
		last := len(block) == 0
		flags := uint8(0)
		if last {
			flags |= FlagEndHeaders
		}
		if first && endStream {
			flags |= FlagEndStream
		}
		ft := FrameContinuation
		if first {
			ft = FrameHeaders
		}
		recHeaders := []Field(nil)
		if first {
			recHeaders = fields
		}
		f := Frame{Type: ft, Flags: flags, StreamID: streamID, Payload: chunk}
		c.writeMu.Lock()
		c.srv.recordFrame(DirectionSend, f, recHeaders, chunk)
		err := WriteFrame(c.conn, f)
		c.writeMu.Unlock()
		if err != nil {
			return err
		}
		first = false
		sentAny = true
		if last {
			return nil
		}
	}
}

func (c *serverConn) sendGoAway(lastStreamID, code uint32) error {
	var payload [8]byte
	binary.BigEndian.PutUint32(payload[0:4], lastStreamID&0x7fffffff)
	binary.BigEndian.PutUint32(payload[4:8], code)
	return c.writeFrame(Frame{Type: FrameGoAway, StreamID: 0, Payload: payload[:]})
}

func (c *serverConn) handleFrame(f Frame) error {
	switch f.Type {
	case FrameSettings:
		c.srv.recordFrame(DirectionRecv, f, nil, nil)
		return c.handleSettings(f)
	case FrameHeaders:
		frag, err := headerFragment(f)
		if err != nil {
			return err
		}
		idx := c.srv.recordFrame(DirectionRecv, f, nil, frag)
		endStream := f.Flags&FlagEndStream != 0
		if f.Flags&FlagEndHeaders != 0 {
			return c.finishHeaders(f.StreamID, frag, endStream, idx)
		}
		c.pending = &pendingHeaders{
			streamID:   f.StreamID,
			block:      append([]byte(nil), frag...),
			endStream:  endStream,
			frameIndex: idx,
		}
		return nil
	case FrameContinuation:
		c.srv.recordFrame(DirectionRecv, f, nil, f.Payload)
		if c.pending == nil || c.pending.streamID != f.StreamID {
			return errors.New("h2: unexpected CONTINUATION frame")
		}
		c.pending.block = append(c.pending.block, f.Payload...)
		if f.Flags&FlagEndHeaders != 0 {
			p := c.pending
			c.pending = nil
			return c.finishHeaders(p.streamID, p.block, p.endStream, p.frameIndex)
		}
		return nil
	case FrameData:
		c.srv.recordFrame(DirectionRecv, f, nil, nil)
		return c.handleData(f)
	case FrameWindowUpdate:
		c.srv.recordFrame(DirectionRecv, f, nil, nil)
		if len(f.Payload) != 4 {
			return errors.New("h2: WINDOW_UPDATE wrong length")
		}
		inc := binary.BigEndian.Uint32(f.Payload) & 0x7fffffff
		if inc == 0 {
			return errors.New("h2: WINDOW_UPDATE zero increment")
		}
		c.mu.Lock()
		if f.StreamID == 0 {
			c.sendConnWindow += int64(inc)
		} else if s, ok := c.streams[f.StreamID]; ok {
			s.sendWindow += int64(inc)
		}
		c.mu.Unlock()
		c.winCond.Broadcast()
		return nil
	case FrameRSTStream:
		c.srv.recordFrame(DirectionRecv, f, nil, nil)
		if len(f.Payload) != 4 {
			return errors.New("h2: RST_STREAM wrong length")
		}
		code := binary.BigEndian.Uint32(f.Payload)
		c.mu.Lock()
		s, ok := c.streams[f.StreamID]
		if ok {
			s.reset = true
			s.sendEnded = true
			s.cancel()
		}
		c.mu.Unlock()
		if ok {
			s.pushEvent(Event{Type: EventReset, ErrCode: code})
		}
		c.winCond.Broadcast()
		return nil
	case FramePing:
		c.srv.recordFrame(DirectionRecv, f, nil, nil)
		if f.Flags&FlagAck != 0 {
			return nil
		}
		if len(f.Payload) != 8 {
			return errors.New("h2: PING wrong length")
		}
		payload := append([]byte(nil), f.Payload...)
		return c.writeFrame(Frame{Type: FramePing, Flags: FlagAck, StreamID: 0, Payload: payload})
	case FrameGoAway:
		c.srv.recordFrame(DirectionRecv, f, nil, nil)
		return nil
	case FramePriority:
		c.srv.recordFrame(DirectionRecv, f, nil, nil)
		return nil
	default:
		c.srv.recordFrame(DirectionRecv, f, nil, nil)
		return nil
	}
}

func headerFragment(f Frame) ([]byte, error) {
	p := f.Payload
	start := 0
	pad := 0
	if f.Flags&FlagPadded != 0 {
		if len(p) < 1 {
			return nil, errors.New("h2: padded HEADERS without pad length")
		}
		pad = int(p[0])
		start++
	}
	if f.Flags&FlagPriority != 0 {
		if len(p) < start+5 {
			return nil, errors.New("h2: prioritized HEADERS too short")
		}
		start += 5
	}
	if pad > len(p)-start {
		return nil, errors.New("h2: HEADERS padding exceeds payload")
	}
	return append([]byte(nil), p[start:len(p)-pad]...), nil
}

func (c *serverConn) handleSettings(f Frame) error {
	if f.Flags&FlagAck != 0 {
		if len(f.Payload) != 0 {
			return errors.New("h2: SETTINGS ACK with payload")
		}
		return nil
	}
	if len(f.Payload)%6 != 0 {
		return errors.New("h2: SETTINGS payload not a multiple of 6")
	}
	c.mu.Lock()
	for i := 0; i < len(f.Payload); i += 6 {
		id := binary.BigEndian.Uint16(f.Payload[i : i+2])
		v := binary.BigEndian.Uint32(f.Payload[i+2 : i+6])
		switch id {
		case 4: // SETTINGS_INITIAL_WINDOW_SIZE
			if v > 0x7fffffff {
				c.mu.Unlock()
				return errors.New("h2: SETTINGS_INITIAL_WINDOW_SIZE above 2^31-1")
			}
			delta := int64(v) - c.peerInitWin
			c.peerInitWin = int64(v)
			for _, s := range c.streams {
				s.sendWindow += delta
			}
		case 5: // SETTINGS_MAX_FRAME_SIZE
			if v < 16384 || v > 0xffffff {
				c.mu.Unlock()
				return errors.New("h2: SETTINGS_MAX_FRAME_SIZE out of range")
			}
			c.peerMaxFrameSize = v
		}
	}
	c.mu.Unlock()
	c.winCond.Broadcast()
	return c.writeFrame(Frame{Type: FrameSettings, Flags: FlagAck, StreamID: 0})
}

func (c *serverConn) finishHeaders(streamID uint32, block []byte, endStream bool, frameIndex int) error {
	fields, err := c.dec.DecodeBlock(block)
	if err != nil {
		return &connError{code: 9, err: fmt.Errorf("h2: decode HEADERS on stream %d: %w", streamID, err)}
	}
	c.srv.updateRecordHeaders(frameIndex, block, fields)

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	if existing, ok := c.streams[streamID]; ok {
		// Client trailers or duplicate headers: treat END_STREAM as half-close.
		if endStream {
			existing.remoteEnded = true
		}
		c.mu.Unlock()
		if endStream {
			existing.pushEvent(Event{Type: EventEndStream})
		}
		return nil
	}
	if streamID > c.lastID {
		c.lastID = streamID
	}
	path := ""
	for _, f := range fields {
		if f.Name == ":path" {
			path = f.Value
			break
		}
	}
	streamCtx, cancel := context.WithCancel(c.ctx)
	s := &Stream{
		conn:       c,
		id:         streamID,
		fields:     fields,
		path:       path,
		ctx:        streamCtx,
		cancel:     cancel,
		sendWindow: c.peerInitWin,
		notify:     make(chan struct{}, 1),
	}
	if endStream {
		s.remoteEnded = true
	}
	c.streams[streamID] = s
	c.mu.Unlock()

	if endStream {
		s.pushEvent(Event{Type: EventEndStream})
	}

	handler := c.handlerFor(path)
	c.handlers.Add(1)
	go func() {
		defer c.handlers.Done()
		defer s.cancel()
		var herr error
		if handler == nil {
			herr = s.SendTrailers([]Field{{Name: ":status", Value: "404"}})
		} else {
			herr = handler(s)
		}
		if herr != nil {
			c.srv.recordError(fmt.Errorf("stream %d (%s): %w", streamID, path, herr))
		}
	}()
	return nil
}

func (c *serverConn) handlerFor(path string) StreamHandler {
	if h, ok := c.srv.opts.Scripts[path]; ok {
		return h
	}
	if c.srv.opts.Handler != nil {
		return c.srv.opts.Handler
	}
	return c.srv.opts.DefaultHandler
}

func (c *serverConn) handleData(f Frame) error {
	wireLen := uint32(len(f.Payload))
	content := f.Payload
	if f.Flags&FlagPadded != 0 {
		if len(content) < 1 {
			return errors.New("h2: padded DATA without pad length")
		}
		pad := int(content[0])
		if pad > len(content)-1 {
			return errors.New("h2: DATA padding exceeds payload")
		}
		content = content[1 : len(content)-pad]
	}
	c.mu.Lock()
	s, ok := c.streams[f.StreamID]
	if !ok {
		c.mu.Unlock()
		return nil
	}
	shouldAutoAck := !c.srv.opts.ManualCredit
	var streamWU, connWU uint32
	if shouldAutoAck && wireLen > 0 {
		c.connUnacked += wireLen
		if c.connUnacked*2 >= c.recvConnWindow {
			connWU = c.connUnacked
			c.connUnacked = 0
		}
		c.streamUnacked[f.StreamID] += wireLen
		if c.streamUnacked[f.StreamID]*2 >= c.recvStreamWindow {
			streamWU = c.streamUnacked[f.StreamID]
			c.streamUnacked[f.StreamID] = 0
		}
	}
	if f.Flags&FlagEndStream != 0 {
		s.remoteEnded = true
	}
	c.mu.Unlock()

	if streamWU > 0 {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], streamWU)
		_ = c.writeFrame(Frame{Type: FrameWindowUpdate, StreamID: f.StreamID, Payload: b[:]})
	}
	if connWU > 0 {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], connWU)
		_ = c.writeFrame(Frame{Type: FrameWindowUpdate, StreamID: 0, Payload: b[:]})
	}

	if len(content) > 0 {
		s.pushEvent(Event{Type: EventData, Data: append([]byte(nil), content...)})
	}
	if f.Flags&FlagEndStream != 0 {
		s.pushEvent(Event{Type: EventEndStream})
	}
	return nil
}

// Stream is one HTTP/2 request stream exposed to script handlers.
type Stream struct {
	conn   *serverConn
	id     uint32
	fields []Field
	path   string
	ctx    context.Context
	cancel context.CancelFunc

	// Guarded by conn.mu.
	sendWindow      int64
	sendHeadersDone bool
	sendEnded       bool
	remoteEnded     bool
	reset           bool

	evMu   sync.Mutex
	events []Event
	notify chan struct{}
}

func (s *Stream) pushEvent(ev Event) {
	s.evMu.Lock()
	s.events = append(s.events, ev)
	s.evMu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

// ID returns the HTTP/2 stream identifier.
func (s *Stream) ID() uint32 { return s.id }

// Path returns the request :path value.
func (s *Stream) Path() string { return s.path }

// Headers returns a copy of the request header fields.
func (s *Stream) Headers() []Field {
	return append([]Field(nil), s.fields...)
}

// Context is cancelled when the stream or its connection ends.
func (s *Stream) Context() context.Context { return s.ctx }

// NextEvent returns the next request event. It returns io.EOF once the remote
// side has half-closed or reset the stream and all queued events are drained.
func (s *Stream) NextEvent(ctx context.Context) (Event, error) {
	if ctx == nil {
		ctx = s.ctx
	}
	for {
		s.evMu.Lock()
		if len(s.events) > 0 {
			ev := s.events[0]
			s.events = s.events[1:]
			s.evMu.Unlock()
			return ev, nil
		}
		s.evMu.Unlock()

		s.conn.mu.Lock()
		ended := s.remoteEnded || s.reset || s.conn.closed
		s.conn.mu.Unlock()
		if ended {
			return Event{}, io.EOF
		}

		select {
		case <-s.notify:
		case <-ctx.Done():
			return Event{}, ctx.Err()
		case <-s.conn.ctx.Done():
			return Event{}, io.EOF
		}
	}
}

// SendHeaders sends a response HEADERS block without END_STREAM.
func (s *Stream) SendHeaders(headers []Field) error {
	c := s.conn
	c.mu.Lock()
	if c.closed || s.reset {
		c.mu.Unlock()
		return errors.New("h2: stream closed")
	}
	if s.sendHeadersDone || s.sendEnded {
		c.mu.Unlock()
		return errors.New("h2: response headers already sent")
	}
	s.sendHeadersDone = true
	c.mu.Unlock()
	return c.writeHeaderFrames(s.id, headers, false)
}

// SendTrailers sends a response HEADERS block with END_STREAM. It can be the
// first response block for a trailers-only response.
func (s *Stream) SendTrailers(trailers []Field) error {
	c := s.conn
	c.mu.Lock()
	if c.closed || s.reset {
		c.mu.Unlock()
		return errors.New("h2: stream closed")
	}
	if s.sendEnded {
		c.mu.Unlock()
		return errors.New("h2: stream already ended")
	}
	s.sendHeadersDone = true
	s.sendEnded = true
	c.mu.Unlock()
	return c.writeHeaderFrames(s.id, trailers, true)
}

// SendData sends a DATA frame, respecting connection and stream flow-control
// windows and waiting for WINDOW_UPDATE credit when necessary.
func (s *Stream) SendData(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	c := s.conn
	remaining := data
	for len(remaining) > 0 {
		c.mu.Lock()
		for {
			if c.closed || s.reset {
				c.mu.Unlock()
				return errors.New("h2: stream closed")
			}
			if !s.sendHeadersDone || s.sendEnded {
				c.mu.Unlock()
				return errors.New("h2: cannot send DATA before headers or after trailers")
			}
			if c.sendConnWindow > 0 && s.sendWindow > 0 {
				break
			}
			c.winCond.Wait()
		}
		maxFrame := int64(c.peerMaxFrameSize)
		if maxFrame <= 0 {
			maxFrame = defaultMaxFrameSize
		}
		n := int64(len(remaining))
		if n > maxFrame {
			n = maxFrame
		}
		if n > c.sendConnWindow {
			n = c.sendConnWindow
		}
		if n > s.sendWindow {
			n = s.sendWindow
		}
		c.sendConnWindow -= n
		s.sendWindow -= n
		c.mu.Unlock()

		chunk := remaining[:n]
		remaining = remaining[n:]
		if err := c.writeFrame(Frame{Type: FrameData, StreamID: s.id, Payload: chunk}); err != nil {
			return err
		}
	}
	return nil
}

// SendWindowUpdate sends a stream WINDOW_UPDATE granting receive credit.
func (s *Stream) SendWindowUpdate(increment uint32) error {
	if increment == 0 {
		return errors.New("h2: WINDOW_UPDATE increment must be nonzero")
	}
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], increment&0x7fffffff)
	return s.conn.writeFrame(Frame{Type: FrameWindowUpdate, StreamID: s.id, Payload: b[:]})
}

// SendConnectionWindowUpdate sends a connection WINDOW_UPDATE granting receive
// credit.
func (s *Stream) SendConnectionWindowUpdate(increment uint32) error {
	if increment == 0 {
		return errors.New("h2: WINDOW_UPDATE increment must be nonzero")
	}
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], increment&0x7fffffff)
	return s.conn.writeFrame(Frame{Type: FrameWindowUpdate, StreamID: 0, Payload: b[:]})
}

// ResetStream sends RST_STREAM for this stream.
func (s *Stream) ResetStream(code uint32) error {
	c := s.conn
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("h2: connection closed")
	}
	s.reset = true
	s.sendEnded = true
	s.cancel()
	c.mu.Unlock()
	c.winCond.Broadcast()
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], code)
	return c.writeFrame(Frame{Type: FrameRSTStream, StreamID: s.id, Payload: b[:]})
}

// SendGoAway sends a connection GOAWAY frame.
func (s *Stream) SendGoAway(lastStreamID uint32, code uint32) error {
	c := s.conn
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("h2: connection closed")
	}
	c.mu.Unlock()
	return c.sendGoAway(lastStreamID, code)
}
