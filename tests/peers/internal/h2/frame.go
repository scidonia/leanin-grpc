package h2

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// FrameType is an HTTP/2 frame type.
type FrameType uint8

const (
	FrameData         FrameType = 0x0
	FrameHeaders      FrameType = 0x1
	FramePriority     FrameType = 0x2
	FrameRSTStream    FrameType = 0x3
	FrameSettings     FrameType = 0x4
	FramePushPromise  FrameType = 0x5
	FramePing         FrameType = 0x6
	FrameGoAway       FrameType = 0x7
	FrameWindowUpdate FrameType = 0x8
	FrameContinuation FrameType = 0x9
)

// HTTP/2 frame flags.
const (
	FlagEndStream  uint8 = 0x1
	FlagAck        uint8 = 0x1
	FlagEndHeaders uint8 = 0x4
	FlagPadded     uint8 = 0x8
	FlagPriority   uint8 = 0x20
)

// String returns the conventional HTTP/2 frame type name.
func (t FrameType) String() string {
	switch t {
	case FrameData:
		return "DATA"
	case FrameHeaders:
		return "HEADERS"
	case FramePriority:
		return "PRIORITY"
	case FrameRSTStream:
		return "RST_STREAM"
	case FrameSettings:
		return "SETTINGS"
	case FramePushPromise:
		return "PUSH_PROMISE"
	case FramePing:
		return "PING"
	case FrameGoAway:
		return "GOAWAY"
	case FrameWindowUpdate:
		return "WINDOW_UPDATE"
	case FrameContinuation:
		return "CONTINUATION"
	default:
		return fmt.Sprintf("UNKNOWN_0x%x", uint8(t))
	}
}

// FlagNames returns the names of the flags meaningful for frame type t.
func FlagNames(t FrameType, flags uint8) []string {
	var names []string
	add := func(mask uint8, name string) {
		if flags&mask != 0 {
			names = append(names, name)
		}
	}
	switch t {
	case FrameData:
		add(FlagEndStream, "END_STREAM")
		add(FlagPadded, "PADDED")
	case FrameHeaders:
		add(FlagEndStream, "END_STREAM")
		add(FlagEndHeaders, "END_HEADERS")
		add(FlagPadded, "PADDED")
		add(FlagPriority, "PRIORITY")
	case FrameSettings, FramePing:
		add(FlagAck, "ACK")
	case FramePushPromise:
		add(FlagEndHeaders, "END_HEADERS")
		add(FlagPadded, "PADDED")
	case FrameContinuation:
		add(FlagEndHeaders, "END_HEADERS")
	}
	return names
}

// Frame is one HTTP/2 frame.
type Frame struct {
	Type     FrameType
	Flags    uint8
	StreamID uint32
	Payload  []byte
}

// ReadFrame reads a single HTTP/2 frame. A clean EOF is returned as io.EOF.
func ReadFrame(r io.Reader, maxLen uint32) (Frame, error) {
	var hdr [9]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Frame{}, err
	}
	length := uint32(hdr[0])<<16 | uint32(hdr[1])<<8 | uint32(hdr[2])
	if maxLen > 0 && length > maxLen {
		return Frame{}, fmt.Errorf("h2: frame length %d exceeds limit %d", length, maxLen)
	}
	streamID := binary.BigEndian.Uint32(hdr[5:9]) & 0x7fffffff
	var payload []byte
	if length > 0 {
		payload = make([]byte, length)
		if _, err := io.ReadFull(r, payload); err != nil {
			if errors.Is(err, io.EOF) {
				return Frame{}, io.ErrUnexpectedEOF
			}
			return Frame{}, err
		}
	}
	return Frame{
		Type:     FrameType(hdr[3]),
		Flags:    hdr[4],
		StreamID: streamID,
		Payload:  payload,
	}, nil
}

// WriteFrame writes one HTTP/2 frame.
func WriteFrame(w io.Writer, f Frame) error {
	if len(f.Payload) > 0xffffff {
		return fmt.Errorf("h2: payload length %d exceeds 24-bit frame limit", len(f.Payload))
	}
	buf := make([]byte, 9+len(f.Payload))
	n := len(f.Payload)
	buf[0] = byte(n >> 16)
	buf[1] = byte(n >> 8)
	buf[2] = byte(n)
	buf[3] = byte(f.Type)
	buf[4] = f.Flags
	binary.BigEndian.PutUint32(buf[5:9], f.StreamID&0x7fffffff)
	copy(buf[9:], f.Payload)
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
