package protocol

import (
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// SafeConn serializes writes to a gorilla/websocket.Conn, which allows only one
// concurrent writer.
type SafeConn struct {
	conn *websocket.Conn
	mu   sync.Mutex
}

func NewSafeConn(conn *websocket.Conn) *SafeConn {
	return &SafeConn{conn: conn}
}

func (s *SafeConn) Raw() *websocket.Conn {
	return s.conn
}

func (s *SafeConn) WriteFrame(f Frame, timeout time.Duration) error {
	raw, err := f.Encode()
	if err != nil {
		return err
	}
	return s.WriteBinary(raw, timeout)
}

func (s *SafeConn) WriteBinary(data []byte, timeout time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if timeout > 0 {
		_ = s.conn.SetWriteDeadline(time.Now().Add(timeout))
	}
	return s.conn.WriteMessage(websocket.BinaryMessage, data)
}

func (s *SafeConn) WriteJSON(v any, timeout time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if timeout > 0 {
		_ = s.conn.SetWriteDeadline(time.Now().Add(timeout))
	}
	return s.conn.WriteJSON(v)
}

func (s *SafeConn) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conn.Close()
}
