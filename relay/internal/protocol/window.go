package protocol

import (
	"context"
	"errors"
	"sync"
)

var ErrWindowClosed = errors.New("flow control window closed")

// SendWindow tracks available send credit for one stream in one direction.
// Callers block in Acquire until credit > 0, the window is closed, or ctx ends.
type SendWindow struct {
	mu     sync.Mutex
	cond   *sync.Cond
	avail  int64
	closed bool
}

func NewSendWindow(initial uint32) *SendWindow {
	w := &SendWindow{avail: int64(initial)}
	w.cond = sync.NewCond(&w.mu)
	return w
}

// Acquire reserves up to maxN bytes (at least 1) from the window.
func (w *SendWindow) Acquire(ctx context.Context, maxN int) (int, error) {
	if maxN <= 0 {
		return 0, nil
	}

	// Ensure context cancellation wakes any waiter blocked on cond.Wait().
	stop := context.AfterFunc(ctx, func() {
		w.mu.Lock()
		w.cond.Broadcast()
		w.mu.Unlock()
	})
	defer stop()

	w.mu.Lock()
	defer w.mu.Unlock()

	for w.avail <= 0 && !w.closed {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		w.cond.Wait()
	}
	if w.closed {
		return 0, ErrWindowClosed
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	n := int64(maxN)
	if n > w.avail {
		n = w.avail
	}
	w.avail -= n
	return int(n), nil
}

// Add grants additional credit bytes (received via WINDOW_UPDATE).
func (w *SendWindow) Add(delta uint32) {
	if delta == 0 {
		return
	}
	w.mu.Lock()
	w.avail += int64(delta)
	w.cond.Broadcast()
	w.mu.Unlock()
}

// Close unblocks all pending Acquire calls with ErrWindowClosed.
func (w *SendWindow) Close() {
	w.mu.Lock()
	w.closed = true
	w.cond.Broadcast()
	w.mu.Unlock()
}
