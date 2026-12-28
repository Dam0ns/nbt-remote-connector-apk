package mockphone

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nbt-remote-connector/relay/internal/protocol"
	"github.com/nbt-remote-connector/relay/internal/server"
)

const wsWriteTimeout = 15 * time.Second

type Config struct {
	ServerURL    string
	Token        string
	TargetPort   int // strictly connects to 127.0.0.1:<TargetPort>
	ThrottleKBps int // optional write throttle to simulate slow Bluetooth (0 = unlimited)
	Insecure     bool
	Logger       *log.Logger
	OnCode       func(code string) // called once relay issues the 6-digit session code
}

type stream struct {
	id         uint32
	conn       net.Conn
	ctx        context.Context
	cancel     context.CancelFunc
	sendWindow *protocol.SendWindow
	localEOF   atomic.Bool
	remoteEOF  atomic.Bool
	closeOnce  sync.Once
}

type MockPhone struct {
	cfg     Config
	log     *log.Logger
	ws      *protocol.SafeConn
	mu      sync.Mutex
	streams map[uint32]*stream
	ctx     context.Context
	cancel  context.CancelFunc
}

func New(cfg Config) *MockPhone {
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}
	return &MockPhone{
		cfg:     cfg,
		log:     logger,
		streams: make(map[uint32]*stream),
	}
}

func (m *MockPhone) Run(ctx context.Context) error {
	if m.cfg.TargetPort < 1 || m.cfg.TargetPort > 65535 {
		return fmt.Errorf("invalid loopback target port: %d", m.cfg.TargetPort)
	}
	wsURL, err := buildPhoneWSURL(m.cfg.ServerURL)
	if err != nil {
		return err
	}

	dialer := websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
		ReadBufferSize:   32 * 1024,
		WriteBufferSize:  32 * 1024,
	}
	if m.cfg.Insecure {
		dialer.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec
	}

	header := http.Header{}
	header.Set("Authorization", "Bearer "+m.cfg.Token)

	rawConn, resp, err := dialer.DialContext(ctx, wsURL, header)
	if err != nil {
		if resp != nil {
			return fmt.Errorf("relay handshake failed (%s): %w", resp.Status, err)
		}
		return fmt.Errorf("relay dial failed: %w", err)
	}
	m.ws = protocol.NewSafeConn(rawConn)
	defer m.ws.Close()

	rawConn.SetReadLimit(protocol.HeaderSize + protocol.MaxFramePayload + 1024)
	_ = rawConn.SetReadDeadline(time.Now().Add(protocol.DefaultPongTimeout))
	rawConn.SetPongHandler(func(string) error {
		return rawConn.SetReadDeadline(time.Now().Add(protocol.DefaultPongTimeout))
	})

	// Wait for session code message.
	_, msg, err := rawConn.ReadMessage()
	if err != nil {
		return err
	}
	var ctrl server.ControlMessage
	if err := json.Unmarshal(msg, &ctrl); err != nil {
		return fmt.Errorf("invalid session message: %w", err)
	}
	if ctrl.Type != "session" {
		return fmt.Errorf("expected session message, got %q (%s)", ctrl.Type, ctrl.Message)
	}
	m.log.Printf("SESSION CODE: %s (target 127.0.0.1:%d, throttle=%d KB/s)", server.FormatCode(ctrl.Code), m.cfg.TargetPort, m.cfg.ThrottleKBps)
	if m.cfg.OnCode != nil {
		m.cfg.OnCode(ctrl.Code)
	}

	// Wait for paired confirmation.
	_, msg, err = rawConn.ReadMessage()
	if err != nil {
		return err
	}
	if err := json.Unmarshal(msg, &ctrl); err != nil {
		return fmt.Errorf("invalid paired message: %w", err)
	}
	if ctrl.Type != "paired" {
		return fmt.Errorf("expected paired message, got %q (%s)", ctrl.Type, ctrl.Message)
	}
	m.log.Printf("paired with PC client!")

	m.ctx, m.cancel = context.WithCancel(ctx)
	defer m.cancel()
	defer m.shutdownAllStreams()

	errCh := make(chan error, 2)
	go func() {
		errCh <- m.readLoop(rawConn)
	}()
	go func() {
		ticker := time.NewTicker(protocol.DefaultPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-m.ctx.Done():
				return
			case <-ticker.C:
				if err := m.ws.WriteFrame(protocol.Frame{Type: protocol.TypePing}, wsWriteTimeout); err != nil {
					errCh <- err
					return
				}
			}
		}
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errCh:
		return err
	}
}

func (m *MockPhone) readLoop(rawConn *websocket.Conn) error {
	for {
		msgType, data, err := rawConn.ReadMessage()
		if err != nil {
			return err
		}
		_ = rawConn.SetReadDeadline(time.Now().Add(protocol.DefaultPongTimeout))
		if msgType != websocket.BinaryMessage {
			continue
		}

		f, err := protocol.Decode(data)
		if err != nil {
			return err
		}

		switch f.Type {
		case protocol.TypePing:
			_ = m.ws.WriteFrame(protocol.Frame{Type: protocol.TypePong}, wsWriteTimeout)
		case protocol.TypePong:
		case protocol.TypeOpen:
			go m.openStream(f.StreamID)
		case protocol.TypeWindowUpdate:
			delta, err := protocol.DecodeWindowUpdate(f.Payload)
			if err != nil {
				return err
			}
			if s := m.getStream(f.StreamID); s != nil {
				s.sendWindow.Add(delta)
			}
		case protocol.TypeData:
			s := m.getStream(f.StreamID)
			if s == nil {
				continue
			}
			if len(f.Payload) > 0 {
				if m.cfg.ThrottleKBps > 0 {
					sleepDur := time.Duration(float64(len(f.Payload)) / float64(m.cfg.ThrottleKBps*1024) * float64(time.Second))
					select {
					case <-time.After(sleepDur):
					case <-s.ctx.Done():
						continue
					}
				}
				if _, err := s.conn.Write(f.Payload); err != nil {
					_ = m.ws.WriteFrame(protocol.NewCloseFrame(f.StreamID, protocol.CloseReasonIOError), wsWriteTimeout)
					m.closeStream(s)
					continue
				}
				_ = m.ws.WriteFrame(protocol.Frame{
					Type:     protocol.TypeWindowUpdate,
					StreamID: f.StreamID,
					Payload:  protocol.EncodeWindowUpdate(uint32(len(f.Payload))),
				}, wsWriteTimeout)
			}
		case protocol.TypeEOF:
			if s := m.getStream(f.StreamID); s != nil {
				if tc, ok := s.conn.(*net.TCPConn); ok {
					_ = tc.CloseWrite()
				}
				s.remoteEOF.Store(true)
				if s.localEOF.Load() {
					_ = m.ws.WriteFrame(protocol.NewCloseFrame(f.StreamID, protocol.CloseReasonNormal), wsWriteTimeout)
					m.closeStream(s)
				}
			}
		case protocol.TypeClose:
			if s := m.getStream(f.StreamID); s != nil {
				m.closeStream(s)
			}
		}
	}
}

func (m *MockPhone) openStream(id uint32) {
	// HARD SECURITY INVARIANT: only ever dial loopback 127.0.0.1:<TargetPort>.
	addr := fmt.Sprintf("127.0.0.1:%d", m.cfg.TargetPort)
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		m.log.Printf("stream #%d loopback dial %s failed: %v", id, addr, err)
		_ = m.ws.WriteFrame(protocol.NewCloseFrame(id, protocol.CloseReasonLoopbackRefused), wsWriteTimeout)
		return
	}

	sctx, scancel := context.WithCancel(m.ctx)
	s := &stream{
		id:         id,
		conn:       conn,
		ctx:        sctx,
		cancel:     scancel,
		sendWindow: protocol.NewSendWindow(protocol.DefaultInitialWindow),
	}

	m.mu.Lock()
	m.streams[id] = s
	m.mu.Unlock()

	defer func() {
		m.removeStream(id)
		m.closeStream(s)
	}()

	if err := m.ws.WriteFrame(protocol.Frame{
		Type:     protocol.TypeOpenOK,
		StreamID: id,
		Payload:  protocol.EncodeOpenOK(protocol.DefaultInitialWindow),
	}, wsWriteTimeout); err != nil {
		return
	}

	buf := make([]byte, protocol.MaxDataPayload)
	for {
		n, err := s.sendWindow.Acquire(s.ctx, len(buf))
		if err != nil {
			break
		}
		nr, rerr := conn.Read(buf[:n])
		if nr > 0 {
			if nr < n {
				s.sendWindow.Add(uint32(n - nr))
			}
			payload := make([]byte, nr)
			copy(payload, buf[:nr])
			if werr := m.ws.WriteFrame(protocol.Frame{
				Type:     protocol.TypeData,
				StreamID: id,
				Payload:  payload,
			}, wsWriteTimeout); werr != nil {
				m.cancel()
				return
			}
		} else {
			s.sendWindow.Add(uint32(n))
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				_ = m.ws.WriteFrame(protocol.Frame{Type: protocol.TypeEOF, StreamID: id}, wsWriteTimeout)
				s.localEOF.Store(true)
				if s.remoteEOF.Load() {
					_ = m.ws.WriteFrame(protocol.NewCloseFrame(id, protocol.CloseReasonNormal), wsWriteTimeout)
					m.closeStream(s)
				} else {
					<-s.ctx.Done()
				}
			} else if s.ctx.Err() == nil {
				_ = m.ws.WriteFrame(protocol.NewCloseFrame(id, protocol.CloseReasonIOError), wsWriteTimeout)
			}
			break
		}
	}
}

func (m *MockPhone) getStream(id uint32) *stream {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.streams[id]
}

func (m *MockPhone) removeStream(id uint32) {
	m.mu.Lock()
	delete(m.streams, id)
	m.mu.Unlock()
}

func (m *MockPhone) closeStream(s *stream) {
	s.closeOnce.Do(func() {
		s.sendWindow.Close()
		s.cancel()
		_ = s.conn.Close()
	})
}

func (m *MockPhone) shutdownAllStreams() {
	m.mu.Lock()
	list := make([]*stream, 0, len(m.streams))
	for _, s := range m.streams {
		list = append(list, s)
	}
	m.streams = make(map[uint32]*stream)
	m.mu.Unlock()
	for _, s := range list {
		m.closeStream(s)
	}
}

func buildPhoneWSURL(serverURL string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(serverURL))
	if err != nil {
		return "", fmt.Errorf("invalid server URL: %w", err)
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	case "ws", "wss":
	default:
		return "", fmt.Errorf("unsupported URL scheme %q", u.Scheme)
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/ws/phone"
	return u.String(), nil
}
