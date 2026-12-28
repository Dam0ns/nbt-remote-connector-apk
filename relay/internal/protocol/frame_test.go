package protocol

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestFrameEncodeDecode(t *testing.T) {
	payload := []byte("hello-nbt-evo")
	orig := Frame{
		Version:  Version,
		Type:     TypeData,
		StreamID: 42,
		Payload:  payload,
	}
	raw, err := orig.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	got, err := Decode(raw)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got.Version != Version || got.Type != TypeData || got.StreamID != 42 || !bytes.Equal(got.Payload, payload) {
		t.Fatalf("roundtrip mismatch: got %+v", got)
	}
}

func TestSendWindowBackpressure(t *testing.T) {
	w := NewSendWindow(100)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	n, err := w.Acquire(ctx, 1024)
	if err != nil || n != 100 {
		t.Fatalf("expected (100, nil), got (%d, %v)", n, err)
	}

	acquired := make(chan int, 1)
	go func() {
		m, err := w.Acquire(ctx, 64)
		if err == nil {
			acquired <- m
		}
	}()

	select {
	case m := <-acquired:
		t.Fatalf("expected Acquire to block when window empty, got %d", m)
	case <-time.After(40 * time.Millisecond):
	}

	w.Add(32)
	select {
	case m := <-acquired:
		if m != 32 {
			t.Fatalf("expected 32 after Add(32), got %d", m)
		}
	case <-time.After(time.Second):
		t.Fatal("Acquire did not unblock after Add")
	}
}
