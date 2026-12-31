package client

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

const (
	wsWriteTimeout = 15 * time.Second
	openTimeout    = 15 * time.Second
)

type Config struct {
	ServerURL   string // e.g. wss://relay.example.duckdns.org
	Token       string
	Code        string // 6 digits, dashes/spaces allowed
	ListenAddr  string // e.g. 127.0.0.1:2223
	ControlAddr string // optional localhost HTTP endpoint for /logs and /status (e.g. 127.0.0.1:2224)
	Insecure    bool   // skip TLS verification (dev only)
	Logger      *log.Logger
}

type stream struct {
	id         uint32
	conn       net.Conn
	ctx        context.Context
	cancel     context.CancelFunc
	sendWindow *protocol.SendWindow
	openOK     chan uint32
	openErr    chan error
	onData     func([]byte) error
	onDone     func(error)
	localEOF   atomic.Bool
	remoteEOF  atomic.Bool
	closeOnce  sync.Once
}

type Client struct {
	cfg        Config
	log        *log.Logger
	ws         *protocol.SafeConn
	listener   net.Listener
	nextID     atomic.Uint32
	bytesUp    atomic.Int64
	bytesDown  atomic.Int64
	mu         sync.Mutex
	streams    map[uint32]*stream
	ctx        context.Context
	cancel     context.CancelFunc
}

func New(cfg Config) *Client {
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:2223"
	}
	return &Client{
		cfg:     cfg,
		log:     logger,
		streams: make(map[uint32]*stream),
	}
}

// Run connects to the relay, pairs with the phone code, exposes the local TCP
// listener, and blocks until ctx is cancelled or the WebSocket closes.
func (c *Client) Run(ctx context.Context) error {
	code := server.NormalizeCode(c.cfg.Code)
	if len(code) != 6 {
		return fmt.Errorf("invalid session code %q: expected 6 digits", c.cfg.Code)
	}
	if c.cfg.Token == "" {
		return errors.New("missing server token")
	}

	wsURL, err := buildClientWSURL(c.cfg.ServerURL, code)
	if err != nil {
		return err
	}

	dialer := websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
		ReadBufferSize:   32 * 1024,
		WriteBufferSize:  32 * 1024,
	}
	if c.cfg.Insecure {
		dialer.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec
	}

	header := http.Header{}
	header.Set("Authorization", "Bearer "+c.cfg.Token)

	c.log.Printf("connecting to %s with code %s...", stripQuery(wsURL), server.FormatCode(code))
	rawConn, resp, err := dialer.DialContext(ctx, wsURL, header)
	if err != nil {
		if resp != nil {
			return fmt.Errorf("relay handshake failed (%s): %w", resp.Status, err)
		}
		return fmt.Errorf("relay dial failed: %w", err)
	}
	c.ws = protocol.NewSafeConn(rawConn)
	defer c.ws.Close()

	rawConn.SetReadLimit(protocol.HeaderSize + protocol.MaxFramePayload + 1024)
	_ = rawConn.SetReadDeadline(time.Now().Add(openTimeout))
	msgType, msg, err := rawConn.ReadMessage()
	if err != nil {
		return fmt.Errorf("failed waiting for pair confirmation: %w", err)
	}
	if msgType != websocket.TextMessage {
		return errors.New("unexpected binary frame before pairing")
	}
	var ctrl server.ControlMessage
	if err := json.Unmarshal(msg, &ctrl); err != nil {
		return fmt.Errorf("invalid pairing message: %w", err)
	}
	if ctrl.Type != "paired" {
		if ctrl.Message != "" {
			return fmt.Errorf("pairing rejected: %s", ctrl.Message)
		}
		return fmt.Errorf("unexpected pairing response: %s", ctrl.Type)
	}

	_ = rawConn.SetReadDeadline(time.Now().Add(protocol.DefaultPongTimeout))
	rawConn.SetPongHandler(func(string) error {
		return rawConn.SetReadDeadline(time.Now().Add(protocol.DefaultPongTimeout))
	})

	ln, err := net.Listen("tcp", c.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", c.cfg.ListenAddr, err)
	}
	c.listener = ln
	defer ln.Close()

	c.ctx, c.cancel = context.WithCancel(ctx)
	defer c.cancel()

	c.log.Printf("paired! forwarding %s -> phone NBTApps", ln.Addr().String())
	c.log.Printf("connect with: ssh -p %d ... or point car-link to %s", ln.Addr().(*net.TCPAddr).Port, ln.Addr().String())

	errCh := make(chan error, 4)

	// Optional local HTTP control endpoint for pulling Android Auto / app logs.
	if c.cfg.ControlAddr != "" {
		ctrlSrv := c.startControlServer(c.cfg.ControlAddr)
		if ctrlSrv != nil {
			defer func() {
				shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_ = ctrlSrv.Shutdown(shutdownCtx)
			}()
		}
	}

	// Accept loop.
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				if errors.Is(err, net.ErrClosed) || c.ctx.Err() != nil {
					return
				}
				errCh <- fmt.Errorf("accept error: %w", err)
				return
			}
			go c.handleTCPConn(conn)
		}
	}()

	// WebSocket read loop.
	go func() {
		errCh <- c.readLoop(rawConn)
	}()

	// Keepalive ping loop.
	go func() {
		ticker := time.NewTicker(protocol.DefaultPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-c.ctx.Done():
				return
			case <-ticker.C:
				if err := c.ws.WriteFrame(protocol.Frame{Type: protocol.TypePing}, wsWriteTimeout); err != nil {
					errCh <- err
					return
				}
			}
		}
	}()

	select {
	case <-ctx.Done():
		c.shutdownAllStreams()
		return ctx.Err()
	case err := <-errCh:
		c.cancel()
		c.shutdownAllStreams()
		return err
	}
}

func (c *Client) Stats() (upBytes, downBytes int64) {
	return c.bytesUp.Load(), c.bytesDown.Load()
}

func (c *Client) handleTCPConn(conn net.Conn) {
	id := c.nextID.Add(1)
	sctx, scancel := context.WithCancel(c.ctx)
	s := &stream{
		id:      id,
		conn:    conn,
		ctx:     sctx,
		cancel:  scancel,
		openOK:  make(chan uint32, 1),
		openErr: make(chan error, 1),
	}

	c.mu.Lock()
	c.streams[id] = s
	c.mu.Unlock()

	defer func() {
		c.removeStream(id)
		scancel()
		_ = conn.Close()
	}()

	if err := c.ws.WriteFrame(protocol.Frame{Type: protocol.TypeOpen, StreamID: id}, wsWriteTimeout); err != nil {
		return
	}

	timer := time.NewTimer(openTimeout)
	defer timer.Stop()

	select {
	case initWin := <-s.openOK:
		s.sendWindow = protocol.NewSendWindow(initWin)
	case err := <-s.openErr:
		c.log.Printf("stream #%d open failed: %v", id, err)
		return
	case <-timer.C:
		c.log.Printf("stream #%d open timed out", id)
		_ = c.ws.WriteFrame(protocol.NewCloseFrame(id, protocol.CloseReasonIOError), wsWriteTimeout)
		return
	case <-s.ctx.Done():
		return
	}
	defer s.sendWindow.Close()

	c.log.Printf("stream #%d opened (%s)", id, conn.RemoteAddr())

	buf := make([]byte, protocol.MaxDataPayload)
	for {
		n, err := s.sendWindow.Acquire(s.ctx, len(buf))
		if err != nil {
			break
		}
		nr, rerr := conn.Read(buf[:n])
		if nr > 0 {
			if nr < n {
				// Return unused credit back to the window.
				s.sendWindow.Add(uint32(n - nr))
			}
			payload := make([]byte, nr)
			copy(payload, buf[:nr])
			if werr := c.ws.WriteFrame(protocol.Frame{
				Type:     protocol.TypeData,
				StreamID: id,
				Payload:  payload,
			}, wsWriteTimeout); werr != nil {
				c.cancel()
				return
			}
			c.bytesUp.Add(int64(nr))
		} else {
			s.sendWindow.Add(uint32(n))
		}

		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				_ = c.ws.WriteFrame(protocol.Frame{Type: protocol.TypeEOF, StreamID: id}, wsWriteTimeout)
				s.localEOF.Store(true)
				if s.remoteEOF.Load() {
					_ = c.ws.WriteFrame(protocol.NewCloseFrame(id, protocol.CloseReasonNormal), wsWriteTimeout)
					c.closeStream(s)
				} else {
					<-s.ctx.Done()
				}
			} else if s.ctx.Err() == nil {
				_ = c.ws.WriteFrame(protocol.NewCloseFrame(id, protocol.CloseReasonIOError), wsWriteTimeout)
			}
			break
		}
	}
	c.log.Printf("stream #%d closed", id)
}

func (c *Client) readLoop(rawConn *websocket.Conn) error {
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
			return fmt.Errorf("protocol error: %w", err)
		}

		switch f.Type {
		case protocol.TypePing:
			_ = c.ws.WriteFrame(protocol.Frame{Type: protocol.TypePong}, wsWriteTimeout)
		case protocol.TypePong:
			// Keepalive acknowledged.
		case protocol.TypeOpenOK:
			if s := c.getStream(f.StreamID); s != nil {
				select {
				case s.openOK <- protocol.DecodeOpenOK(f.Payload):
				default:
				}
			}
		case protocol.TypeWindowUpdate:
			delta, err := protocol.DecodeWindowUpdate(f.Payload)
			if err != nil {
				return err
			}
			if s := c.getStream(f.StreamID); s != nil && s.sendWindow != nil {
				s.sendWindow.Add(delta)
			}
		case protocol.TypeData:
			s := c.getStream(f.StreamID)
			if s == nil {
				continue
			}
			if len(f.Payload) > 0 {
				if s.onData != nil {
					if err := s.onData(f.Payload); err != nil {
						_ = c.ws.WriteFrame(protocol.NewCloseFrame(f.StreamID, protocol.CloseReasonIOError), wsWriteTimeout)
						c.closeStreamWithErr(s, err)
						continue
					}
				} else if _, err := s.conn.Write(f.Payload); err != nil {
					_ = c.ws.WriteFrame(protocol.NewCloseFrame(f.StreamID, protocol.CloseReasonIOError), wsWriteTimeout)
					c.closeStream(s)
					continue
				}
				c.bytesDown.Add(int64(len(f.Payload)))
				_ = c.ws.WriteFrame(protocol.Frame{
					Type:     protocol.TypeWindowUpdate,
					StreamID: f.StreamID,
					Payload:  protocol.EncodeWindowUpdate(uint32(len(f.Payload))),
				}, wsWriteTimeout)
			}
		case protocol.TypeEOF:
			if s := c.getStream(f.StreamID); s != nil {
				if s.onData != nil {
					s.remoteEOF.Store(true)
					_ = c.ws.WriteFrame(protocol.NewCloseFrame(f.StreamID, protocol.CloseReasonNormal), wsWriteTimeout)
					c.closeStreamWithErr(s, nil)
					continue
				}
				if tc, ok := s.conn.(*net.TCPConn); ok {
					_ = tc.CloseWrite()
				}
				s.remoteEOF.Store(true)
				if s.localEOF.Load() {
					_ = c.ws.WriteFrame(protocol.NewCloseFrame(f.StreamID, protocol.CloseReasonNormal), wsWriteTimeout)
					c.closeStream(s)
				}
			}
		case protocol.TypeClose:
			s := c.getStream(f.StreamID)
			if s == nil {
				continue
			}
			reason := protocol.CloseReason(f.Payload)
			var closeErr error
			if reason != protocol.CloseReasonNormal {
				closeErr = fmt.Errorf("remote closed stream (reason=%d)", reason)
				select {
				case s.openErr <- closeErr:
				default:
				}
			}
			c.closeStreamWithErr(s, closeErr)
		}
	}
}

func (c *Client) getStream(id uint32) *stream {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.streams[id]
}

func (c *Client) removeStream(id uint32) {
	c.mu.Lock()
	delete(c.streams, id)
	c.mu.Unlock()
}

func (c *Client) closeStream(s *stream) {
	c.closeStreamWithErr(s, nil)
}

func (c *Client) closeStreamWithErr(s *stream, err error) {
	s.closeOnce.Do(func() {
		if s.sendWindow != nil {
			s.sendWindow.Close()
		}
		if s.onDone != nil {
			s.onDone(err)
		}
		s.cancel()
		if s.conn != nil {
			_ = s.conn.Close()
		}
	})
}

func (c *Client) startControlServer(addr string) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		up, down := c.Stats()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"paired":     true,
			"listen":     c.listener.Addr().String(),
			"bytes_up":   up,
			"bytes_down": down,
		})
	})
	mux.HandleFunc("/logs", c.handlePullLogs)

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		c.log.Printf("warning: control endpoint %s unavailable: %v", addr, err)
		return nil
	}
	srv := &http.Server{Handler: mux}
	c.log.Printf("control endpoint ready: http://%s/logs?mode=full (modes: full, history, snapshots, aa, app)", ln.Addr().String())
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			c.log.Printf("control server error: %v", err)
		}
	}()
	return srv
}

func (c *Client) handlePullLogs(w http.ResponseWriter, r *http.Request) {
	mode := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("mode")))
	switch mode {
	case "aa", "app", "history", "snapshots", "full":
	default:
		mode = "full"
	}

	id := c.nextID.Add(1)
	sctx, scancel := context.WithTimeout(r.Context(), 60*time.Second)
	doneCh := make(chan error, 1)
	flusher, canFlush := w.(http.Flusher)
	headerSent := false

	filename := fmt.Sprintf("nbt-logs-%s-%s.txt.gz", mode, time.Now().Format("20060102-150405"))
	s := &stream{
		id:      id,
		ctx:     sctx,
		cancel:  scancel,
		openOK:  make(chan uint32, 1),
		openErr: make(chan error, 1),
		onData: func(b []byte) error {
			if !headerSent {
				w.Header().Set("Content-Type", "application/gzip")
				w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filename))
				headerSent = true
			}
			if _, err := w.Write(b); err != nil {
				return err
			}
			if canFlush {
				flusher.Flush()
			}
			return nil
		},
		onDone: func(err error) {
			select {
			case doneCh <- err:
			default:
			}
		},
	}

	c.mu.Lock()
	c.streams[id] = s
	c.mu.Unlock()
	defer func() {
		c.removeStream(id)
		c.closeStream(s)
	}()

	c.log.Printf("requesting logs from phone (stream #%d, mode=%s)...", id, mode)
	if err := c.ws.WriteFrame(protocol.Frame{
		Type:     protocol.TypeLogRequest,
		StreamID: id,
		Payload:  []byte(mode),
	}, wsWriteTimeout); err != nil {
		http.Error(w, "failed to send log request: "+err.Error(), http.StatusBadGateway)
		return
	}

	select {
	case err := <-doneCh:
		if err != nil && !headerSent {
			http.Error(w, "phone failed to collect logs: "+err.Error(), http.StatusBadGateway)
			return
		}
		if err != nil {
			c.log.Printf("log stream #%d ended with error: %v", id, err)
			return
		}
		if !headerSent {
			w.Header().Set("Content-Type", "application/gzip")
			w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filename))
		}
		c.log.Printf("log stream #%d completed (%s)", id, filename)
	case <-sctx.Done():
		_ = c.ws.WriteFrame(protocol.NewCloseFrame(id, protocol.CloseReasonIOError), wsWriteTimeout)
		if !headerSent {
			http.Error(w, "timed out waiting for logs from phone", http.StatusGatewayTimeout)
		}
	}
}

func (c *Client) shutdownAllStreams() {
	c.mu.Lock()
	list := make([]*stream, 0, len(c.streams))
	for _, s := range c.streams {
		list = append(list, s)
	}
	c.streams = make(map[uint32]*stream)
	c.mu.Unlock()

	for _, s := range list {
		c.closeStream(s)
	}
}

func buildClientWSURL(serverURL, code string) (string, error) {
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
		return "", fmt.Errorf("unsupported URL scheme %q (use wss:// or ws://)", u.Scheme)
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/ws/client"
	q := u.Query()
	q.Set("code", code)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func stripQuery(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	u.RawQuery = ""
	return u.String()
}
