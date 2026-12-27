package peers

import (
	"fmt"
	"io"

	"leanin-grpc/tests/peers/internal/h2"
)

// RawHeader is an HTTP/2 header field.
type RawHeader = h2.Field

// RawEvent is a stream event delivered to a raw peer script.
type RawEvent = h2.Event

// RawEventType names a kind of stream event.
type RawEventType = h2.EventType

// Stream event types.
const (
	RawEventHeaders   = h2.EventHeaders
	RawEventData      = h2.EventData
	RawEventEndStream = h2.EventEndStream
	RawEventReset     = h2.EventReset
)

// Frame is one recorded HTTP/2 frame with direction, sequence, flags,
// payload/header-block bytes and decoded headers where available.
type Frame = h2.RecordedFrame

// FrameDirection is the direction of a recorded frame ("recv" or "send").
type FrameDirection = h2.Direction

// Recorded frame directions.
const (
	FrameReceived = h2.DirectionRecv
	FrameSent     = h2.DirectionSend
)

// RawStream is one request stream as seen by a raw peer script.
type RawStream = h2.Stream

// RawScriptFunc handles one stream on a raw HTTP/2 peer.
type RawScriptFunc = h2.StreamHandler

// RawPeerOptions configures a raw HTTP/2 TLS peer. Zero values choose
// defaults; certificates are generated on every StartRawPeer call unless
// provided.
type RawPeerOptions struct {
	Certificates *Certificates

	// InitialStreamWindow is advertised in SETTINGS_INITIAL_WINDOW_SIZE.
	// Zero uses the HTTP/2 protocol default.
	InitialStreamWindow uint32

	// InitialConnWindow is the connection receive window. Zero uses the
	// HTTP/2 protocol default; values below it are rejected.
	InitialConnWindow uint32

	// ManualCredit disables automatic WINDOW_UPDATE frames for received DATA
	// so scripts can withhold and release credit explicitly.
	ManualCredit bool

	// Handler serves every stream without a matching Scripts entry.
	Handler RawScriptFunc

	// Scripts selects a handler by request :path.
	Scripts map[string]RawScriptFunc

	// DefaultHandler serves streams matching neither Scripts nor Handler. When
	// all are nil the peer replies with status 404 and END_STREAM.
	DefaultHandler RawScriptFunc

	// ErrorLog receives handler errors. Nil discards them.
	ErrorLog io.Writer
}

// RawPeer is a loopback raw HTTP/2 TLS peer with frame recording and scripted
// stream behavior.
type RawPeer struct {
	certs *Certificates
	srv   *h2.Server
}

// StartRawPeer starts a raw HTTP/2 TLS peer on 127.0.0.1:0.
func StartRawPeer(opts RawPeerOptions) (*RawPeer, error) {
	certs := opts.Certificates
	if certs == nil {
		var err error
		certs, err = GenerateCertificates()
		if err != nil {
			return nil, fmt.Errorf("raw peer certificates: %w", err)
		}
	}
	srv, err := h2.StartServer("127.0.0.1:0", h2.ServerOptions{
		TLSConfig:           certs.ServerTLSConfig(),
		InitialStreamWindow: opts.InitialStreamWindow,
		InitialConnWindow:   opts.InitialConnWindow,
		ManualCredit:        opts.ManualCredit,
		Handler:             opts.Handler,
		Scripts:             opts.Scripts,
		DefaultHandler:      opts.DefaultHandler,
		ErrorLog:            opts.ErrorLog,
	})
	if err != nil {
		return nil, err
	}
	return &RawPeer{certs: certs, srv: srv}, nil
}

// Addr returns the "127.0.0.1:<port>" address the peer listens on.
func (p *RawPeer) Addr() string { return p.srv.Addr() }

// Certificates returns the per-run certificates used by the peer.
func (p *RawPeer) Certificates() *Certificates { return p.certs }

// Frames returns a concurrency-safe snapshot of recorded frames.
func (p *RawPeer) Frames() []Frame { return p.srv.Frames() }

// ResetFrames clears the recorded frame list.
func (p *RawPeer) ResetFrames() { p.srv.ResetFrames() }

// Errors returns handler errors observed so far.
func (p *RawPeer) Errors() []error { return p.srv.Errors() }

// Close stops the listener, closes active connections, interrupts handlers and
// waits for all server goroutines to finish.
func (p *RawPeer) Close() error { return p.srv.Close() }
