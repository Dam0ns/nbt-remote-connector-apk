package server

import (
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/nbt-remote-connector/relay/internal/protocol"
)

var (
	ErrTooManySessions = errors.New("maximum pending sessions reached")
	ErrCodeNotFound    = errors.New("invalid or expired session code")
)

type PendingSession struct {
	Code      string
	ExpiresAt time.Time
	Phone     *protocol.SafeConn
	Paired    chan *protocol.SafeConn
	Done      chan struct{}
}

// PairingStore holds pending phone sessions waiting for a PC client.
type PairingStore struct {
	mu          sync.Mutex
	codeTTL     time.Duration
	maxSessions int
	sessions    map[string]*PendingSession
	now         func() time.Time
}

func NewPairingStore(codeTTL time.Duration, maxSessions int) *PairingStore {
	if codeTTL <= 0 {
		codeTTL = 5 * time.Minute
	}
	if maxSessions <= 0 {
		maxSessions = 10
	}
	return &PairingStore{
		codeTTL:     codeTTL,
		maxSessions: maxSessions,
		sessions:    make(map[string]*PendingSession),
		now:         time.Now,
	}
}

// Create generates a unique 6-digit code and stores the pending session.
func (p *PairingStore) Create(phone *protocol.SafeConn) (*PendingSession, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.purgeExpiredLocked(p.now())
	if len(p.sessions) >= p.maxSessions {
		return nil, ErrTooManySessions
	}

	var code string
	for i := 0; i < 64; i++ {
		c, err := randomSixDigitCode()
		if err != nil {
			return nil, err
		}
		if _, exists := p.sessions[c]; !exists {
			code = c
			break
		}
	}
	if code == "" {
		return nil, errors.New("failed to allocate unique session code")
	}

	s := &PendingSession{
		Code:      code,
		ExpiresAt: p.now().Add(p.codeTTL),
		Phone:     phone,
		Paired:    make(chan *protocol.SafeConn, 1),
		Done:      make(chan struct{}),
	}
	p.sessions[code] = s
	return s, nil
}

// Claim atomically consumes a pending session for the given code and pairs the
// PC client socket with it.
func (p *PairingStore) Claim(rawCode string, client *protocol.SafeConn) (*PendingSession, error) {
	code := NormalizeCode(rawCode)
	if len(code) != 6 {
		return nil, ErrCodeNotFound
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	now := p.now()
	p.purgeExpiredLocked(now)

	s, ok := p.sessions[code]
	if !ok {
		return nil, ErrCodeNotFound
	}
	delete(p.sessions, code)

	select {
	case s.Paired <- client:
		return s, nil
	default:
		return nil, ErrCodeNotFound
	}
}

// Remove deletes a pending session if it is still waiting.
func (p *PairingStore) Remove(code string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.sessions, code)
}

func (p *PairingStore) purgeExpiredLocked(now time.Time) {
	for code, s := range p.sessions {
		if now.After(s.ExpiresAt) {
			delete(p.sessions, code)
			close(s.Done)
		}
	}
}

// NormalizeCode keeps only ASCII digits (e.g. "482-917" -> "482917").
func NormalizeCode(raw string) string {
	var b strings.Builder
	for _, r := range raw {
		if unicode.IsDigit(r) && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func FormatCode(code string) string {
	if len(code) == 6 {
		return code[:3] + "-" + code[3:]
	}
	return code
}

func randomSixDigitCode() (string, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(1_000_000))
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%06d", n.Int64()), nil
}

// RateLimiter tracks failed pairing attempts per client IP.
type RateLimiter struct {
	mu          sync.Mutex
	maxFailures int
	window      time.Duration
	failures    map[string][]time.Time
	now         func() time.Time
}

func NewRateLimiter(maxFailures int, window time.Duration) *RateLimiter {
	if maxFailures <= 0 {
		maxFailures = 10
	}
	if window <= 0 {
		window = 5 * time.Minute
	}
	return &RateLimiter{
		maxFailures: maxFailures,
		window:      window,
		failures:    make(map[string][]time.Time),
		now:         time.Now,
	}
}

func (r *RateLimiter) Allow(ip string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	cutoff := r.now().Add(-r.window)
	kept := r.prune(r.failures[ip], cutoff)
	if len(kept) == 0 {
		delete(r.failures, ip)
		return true
	}
	r.failures[ip] = kept
	return len(kept) < r.maxFailures
}

func (r *RateLimiter) RecordFailure(ip string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.now()
	cutoff := now.Add(-r.window)
	kept := r.prune(r.failures[ip], cutoff)
	r.failures[ip] = append(kept, now)
}

func (r *RateLimiter) RecordSuccess(ip string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.failures, ip)
}

func (r *RateLimiter) prune(ts []time.Time, cutoff time.Time) []time.Time {
	var out []time.Time
	for _, t := range ts {
		if t.After(cutoff) {
			out = append(out, t)
		}
	}
	return out
}
