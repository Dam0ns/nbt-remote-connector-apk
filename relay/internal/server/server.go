package server

import (
	"crypto/subtle"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nbt-remote-connector/relay/internal/protocol"
)

const (
	writeTimeout = 15 * time.Second
	maxWSMessage = protocol.HeaderSize + protocol.MaxFramePayload + 1024
)

type Config struct {
	Token       string
	CodeTTL     time.Duration
	MaxSessions int
	TrustProxy  bool
	Logger      *log.Logger
}

type Server struct {
	cfg      Config
	store    *PairingStore
	limiter  *RateLimiter
	upgrader websocket.Upgrader
	mux      *http.ServeMux
	log      *log.Logger
}

type ControlMessage struct {
	Type      string `json:"type"`
	Code      string `json:"code,omitempty"`
	ExpiresIn int    `json:"expires_in,omitempty"`
	Message   string `json:"message,omitempty"`
}

func New(cfg Config) *Server {
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}
	if cfg.CodeTTL <= 0 {
		cfg.CodeTTL = 5 * time.Minute
	}
	if cfg.MaxSessions <= 0 {
		cfg.MaxSessions = 10
	}

	s := &Server{
		cfg:     cfg,
		store:   NewPairingStore(cfg.CodeTTL, cfg.MaxSessions),
		limiter: NewRateLimiter(10, 5*time.Minute),
		upgrader: websocket.Upgrader{
			ReadBufferSize:  32 * 1024,
			WriteBufferSize: 32 * 1024,
			// Auth is enforced via Bearer token header; allow non-browser WS clients.
			CheckOrigin: func(r *http.Request) bool { return true },
		},
		mux: http.NewServeMux(),
		log: logger,
	}

	s.mux.HandleFunc("/healthz", s.handleHealthz)
	s.mux.HandleFunc("/ws/phone", s.handlePhone)
	s.mux.HandleFunc("/ws/client", s.handleClient)
	return s
}

func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (s *Server) authorize(r *http.Request) bool {
	if s.cfg.Token == "" {
		return false
	}
	auth := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(auth, prefix) {
		return false
	}
	got := strings.TrimPrefix(auth, prefix)
	return subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.Token)) == 1
}

func (s *Server) clientIP(r *http.Request) string {
	if s.cfg.TrustProxy {
		if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
			return xri
		}
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			parts := strings.Split(xff, ",")
			if ip := strings.TrimSpace(parts[0]); ip != "" {
				return ip
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func (s *Server) handlePhone(w http.ResponseWriter, r *http.Request) {
	if !s.authorize(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	rawConn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.log.Printf("phone upgrade error from %s: %v", s.clientIP(r), err)
		return
	}
	phone := protocol.NewSafeConn(rawConn)
	defer phone.Close()

	rawConn.SetReadLimit(maxWSMessage)
	_ = rawConn.SetReadDeadline(time.Now().Add(protocol.DefaultPongTimeout))
	rawConn.SetPongHandler(func(string) error {
		return rawConn.SetReadDeadline(time.Now().Add(protocol.DefaultPongTimeout))
	})

	session, err := s.store.Create(phone)
	if err != nil {
		_ = phone.WriteJSON(ControlMessage{Type: "error", Message: err.Error()}, writeTimeout)
		return
	}
	defer s.store.Remove(session.Code)

	s.log.Printf("phone connected from %s, issued code %s (ttl %s)", s.clientIP(r), FormatCode(session.Code), s.cfg.CodeTTL)
	if err := phone.WriteJSON(ControlMessage{
		Type:      "session",
		Code:      session.Code,
		ExpiresIn: int(s.cfg.CodeTTL.Seconds()),
	}, writeTimeout); err != nil {
		return
	}

	// Single reader goroutine for the entire lifetime of the phone socket.
	// Before pairing, peer is nil and any stray frames are ignored.
	var peer atomic.Pointer[protocol.SafeConn]
	phoneDone := make(chan struct{})
	go func() {
		defer close(phoneDone)
		for {
			msgType, data, err := rawConn.ReadMessage()
			if err != nil {
				return
			}
			_ = rawConn.SetReadDeadline(time.Now().Add(protocol.DefaultPongTimeout))
			if msgType != websocket.BinaryMessage {
				continue
			}
			if c := peer.Load(); c != nil {
				if err := c.WriteBinary(data, writeTimeout); err != nil {
					return
				}
			}
		}
	}()

	pingTicker := time.NewTicker(protocol.DefaultPingInterval)
	defer pingTicker.Stop()

	ttlTimer := time.NewTimer(time.Until(session.ExpiresAt))
	defer ttlTimer.Stop()

	var client *protocol.SafeConn
waiting:
	for {
		select {
		case client = <-session.Paired:
			break waiting
		case <-phoneDone:
			s.log.Printf("phone disconnected before pairing (code %s)", FormatCode(session.Code))
			return
		case <-session.Done:
			_ = phone.WriteJSON(ControlMessage{Type: "expired", Message: "session code expired"}, writeTimeout)
			return
		case <-ttlTimer.C:
			s.store.Remove(session.Code)
			_ = phone.WriteJSON(ControlMessage{Type: "expired", Message: "session code expired"}, writeTimeout)
			return
		case <-pingTicker.C:
			if err := rawConn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)); err != nil {
				return
			}
		}
	}

	defer client.Close()

	// Notify both sides that the tunnel is active before forwarding binary frames.
	if err := phone.WriteJSON(ControlMessage{Type: "paired"}, writeTimeout); err != nil {
		return
	}
	if err := client.WriteJSON(ControlMessage{Type: "paired"}, writeTimeout); err != nil {
		return
	}

	peer.Store(client)
	s.log.Printf("session paired (code %s)", FormatCode(session.Code))

	clientRaw := client.Raw()
	clientRaw.SetReadLimit(maxWSMessage)
	_ = clientRaw.SetReadDeadline(time.Now().Add(protocol.DefaultPongTimeout))
	clientRaw.SetPongHandler(func(string) error {
		return clientRaw.SetReadDeadline(time.Now().Add(protocol.DefaultPongTimeout))
	})

	clientDone := make(chan struct{})
	var closeOnce sync.Once
	shutdown := func() {
		closeOnce.Do(func() {
			_ = phone.Close()
			_ = client.Close()
		})
	}

	go func() {
		defer close(clientDone)
		defer shutdown()
		for {
			msgType, data, err := clientRaw.ReadMessage()
			if err != nil {
				return
			}
			_ = clientRaw.SetReadDeadline(time.Now().Add(protocol.DefaultPongTimeout))
			if msgType != websocket.BinaryMessage {
				continue
			}
			if err := phone.WriteBinary(data, writeTimeout); err != nil {
				return
			}
		}
	}()

	for {
		select {
		case <-phoneDone:
			shutdown()
			<-clientDone
			s.log.Printf("session closed by phone (code %s)", FormatCode(session.Code))
			return
		case <-clientDone:
			shutdown()
			<-phoneDone
			s.log.Printf("session closed by client (code %s)", FormatCode(session.Code))
			return
		case <-pingTicker.C:
			if err := rawConn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)); err != nil {
				shutdown()
				<-clientDone
				return
			}
			if err := clientRaw.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)); err != nil {
				shutdown()
				<-phoneDone
				return
			}
		}
	}
}

func (s *Server) handleClient(w http.ResponseWriter, r *http.Request) {
	ip := s.clientIP(r)
	if !s.authorize(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if !s.limiter.Allow(ip) {
		s.log.Printf("rate limited pairing attempt from %s", ip)
		http.Error(w, "too many failed attempts", http.StatusTooManyRequests)
		return
	}

	code := r.URL.Query().Get("code")
	rawConn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.log.Printf("client upgrade error from %s: %v", ip, err)
		return
	}
	client := protocol.NewSafeConn(rawConn)

	session, err := s.store.Claim(code, client)
	if err != nil {
		s.limiter.RecordFailure(ip)
		s.log.Printf("failed pairing from %s (code=%q): %v", ip, NormalizeCode(code), err)
		_ = client.WriteJSON(ControlMessage{Type: "error", Message: err.Error()}, writeTimeout)
		_ = client.Close()
		return
	}

	s.limiter.RecordSuccess(ip)
	s.log.Printf("client from %s claimed code %s", ip, FormatCode(session.Code))
	// Ownership of client connection now belongs to handlePhone.
}
