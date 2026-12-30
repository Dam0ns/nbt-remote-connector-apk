package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"
)

const (
	Version byte = 0x01

	HeaderSize = 10 // version (1) + type (1) + streamID (4) + payloadLen (4)

	// DefaultInitialWindow is the per-stream flow-control credit (64 KiB).
	// At Bluetooth speeds (~30-100 KB/s) this is ~0.6-2 s of buffering,
	// avoiding RAM blowups and scp timeouts.
	DefaultInitialWindow uint32 = 64 * 1024

	// MaxDataPayload caps each DATA frame so control frames and parallel
	// short ssh commands are not starved by large scp transfers.
	MaxDataPayload = 16 * 1024

	// MaxFramePayload rejects oversized/corrupted frames before allocation.
	MaxFramePayload = 64 * 1024

	DefaultPingInterval = 25 * time.Second
	DefaultPongTimeout  = 70 * time.Second
)

// Frame types.
const (
	TypeOpen         byte = 0x01 // PC -> Phone: open TCP to phone's configured 127.0.0.1:<port>
	TypeOpenOK       byte = 0x02 // Phone -> PC: loopback TCP connected (optional 4B initial window)
	TypeData         byte = 0x03 // Both: raw SSH bytes for streamID
	TypeWindowUpdate byte = 0x04 // Both: 4B uint32 BE delta credit for streamID
	TypeClose        byte = 0x05 // Both: full close for streamID (optional 1B reason)
	TypePing         byte = 0x06 // Both: keepalive (streamID = 0)
	TypePong         byte = 0x07 // Both: keepalive reply (streamID = 0)
	TypeEOF          byte = 0x08 // Both: half-close write side for streamID (empty payload)
	TypeLogRequest   byte = 0x09 // PC -> Phone: request gzipped logs on streamID (payload: "aa" | "full" | "app")
)

// Close reasons (optional 1-byte payload of TypeClose).
const (
	CloseReasonNormal          byte = 0x00
	CloseReasonLoopbackRefused byte = 0x01
	CloseReasonIOError         byte = 0x02
	CloseReasonLimitReached    byte = 0x03
	CloseReasonProtocolError   byte = 0x04
)

var (
	ErrFrameTooShort   = errors.New("frame shorter than header")
	ErrBadVersion      = errors.New("unsupported protocol version")
	ErrPayloadTooLarge = errors.New("frame payload exceeds maximum")
	ErrLengthMismatch  = errors.New("frame payload length mismatch")
)

// Frame represents a single binary protocol message carried inside one
// WebSocket binary message.
type Frame struct {
	Version  byte
	Type     byte
	StreamID uint32
	Payload  []byte
}

// Encode serializes f into a freshly allocated byte slice.
func (f Frame) Encode() ([]byte, error) {
	if len(f.Payload) > MaxFramePayload {
		return nil, ErrPayloadTooLarge
	}
	v := f.Version
	if v == 0 {
		v = Version
	}
	buf := make([]byte, HeaderSize+len(f.Payload))
	buf[0] = v
	buf[1] = f.Type
	binary.BigEndian.PutUint32(buf[2:6], f.StreamID)
	binary.BigEndian.PutUint32(buf[6:10], uint32(len(f.Payload)))
	copy(buf[HeaderSize:], f.Payload)
	return buf, nil
}

// Decode parses a binary WebSocket message into a Frame.
// The returned Payload aliases raw.
func Decode(raw []byte) (Frame, error) {
	if len(raw) < HeaderSize {
		return Frame{}, ErrFrameTooShort
	}
	if raw[0] != Version {
		return Frame{}, fmt.Errorf("%w: got 0x%02x", ErrBadVersion, raw[0])
	}
	payloadLen := binary.BigEndian.Uint32(raw[6:10])
	if payloadLen > MaxFramePayload {
		return Frame{}, fmt.Errorf("%w: %d", ErrPayloadTooLarge, payloadLen)
	}
	if len(raw)-HeaderSize != int(payloadLen) {
		return Frame{}, fmt.Errorf("%w: header=%d actual=%d", ErrLengthMismatch, payloadLen, len(raw)-HeaderSize)
	}
	return Frame{
		Version:  raw[0],
		Type:     raw[1],
		StreamID: binary.BigEndian.Uint32(raw[2:6]),
		Payload:  raw[HeaderSize:],
	}, nil
}

// EncodeWindowUpdate builds a WINDOW_UPDATE payload for delta bytes.
func EncodeWindowUpdate(delta uint32) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, delta)
	return b
}

// DecodeWindowUpdate extracts the delta from a WINDOW_UPDATE payload.
func DecodeWindowUpdate(payload []byte) (uint32, error) {
	if len(payload) != 4 {
		return 0, fmt.Errorf("invalid WINDOW_UPDATE payload length: %d", len(payload))
	}
	return binary.BigEndian.Uint32(payload), nil
}

// EncodeOpenOK builds an OPEN_OK payload carrying the initial send window.
func EncodeOpenOK(initialWindow uint32) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, initialWindow)
	return b
}

// DecodeOpenOK reads the initial window from an OPEN_OK payload, falling back
// to DefaultInitialWindow when empty.
func DecodeOpenOK(payload []byte) uint32 {
	if len(payload) >= 4 {
		w := binary.BigEndian.Uint32(payload[:4])
		if w > 0 {
			return w
		}
	}
	return DefaultInitialWindow
}

// CloseReason returns the close reason byte from a CLOSE payload.
func CloseReason(payload []byte) byte {
	if len(payload) >= 1 {
		return payload[0]
	}
	return CloseReasonNormal
}

// NewCloseFrame creates a CLOSE frame with the given reason.
func NewCloseFrame(streamID uint32, reason byte) Frame {
	return Frame{
		Version:  Version,
		Type:     TypeClose,
		StreamID: streamID,
		Payload:  []byte{reason},
	}
}
