package server

import (
	"testing"
	"time"
)

func TestNormalizeAndFormatCode(t *testing.T) {
	if got := NormalizeCode("482-917"); got != "482917" {
		t.Fatalf("NormalizeCode got %q", got)
	}
	if got := NormalizeCode(" 482 917 "); got != "482917" {
		t.Fatalf("NormalizeCode got %q", got)
	}
	if got := FormatCode("482917"); got != "482-917" {
		t.Fatalf("FormatCode got %q", got)
	}
}

func TestRateLimiter(t *testing.T) {
	rl := NewRateLimiter(3, time.Minute)
	ip := "1.2.3.4"
	for i := 0; i < 3; i++ {
		if !rl.Allow(ip) {
			t.Fatalf("expected Allow=true at failure %d", i)
		}
		rl.RecordFailure(ip)
	}
	if rl.Allow(ip) {
		t.Fatal("expected Allow=false after 3 failures")
	}
	rl.RecordSuccess(ip)
	if !rl.Allow(ip) {
		t.Fatal("expected Allow=true after RecordSuccess")
	}
}
