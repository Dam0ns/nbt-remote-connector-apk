package server_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nbt-remote-connector/relay/internal/client"
	"github.com/nbt-remote-connector/relay/internal/mockphone"
	"github.com/nbt-remote-connector/relay/internal/server"
)

func TestEndToEndSequentialConcurrentAndThrottled(t *testing.T) {
	const token = "test-secret-token"

	// 1. Local echo TCP server pretending to be NBTApps on 127.0.0.1:<port>.
	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("echo listen: %v", err)
	}
	defer echoLn.Close()
	echoPort := echoLn.Addr().(*net.TCPAddr).Port

	go func() {
		for {
			conn, err := echoLn.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()

	// 2. Relay server via httptest.
	srv := server.New(server.Config{
		Token:       token,
		CodeTTL:     time.Minute,
		MaxSessions: 4,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	wsBase := strings.Replace(ts.URL, "http://", "ws://", 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 3. Mock phone with throttle=256 KB/s to verify flow control stays smooth.
	codeCh := make(chan string, 1)
	mp := mockphone.New(mockphone.Config{
		ServerURL:    wsBase,
		Token:        token,
		TargetPort:   echoPort,
		ThrottleKBps: 256,
		OnCode: func(code string) {
			codeCh <- code
		},
	})
	go func() {
		_ = mp.Run(ctx)
	}()

	var code string
	select {
	case code = <-codeCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for session code")
	}

	// Pick a free local port for relay-client.
	tmpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("free port: %v", err)
	}
	clientAddr := tmpLn.Addr().String()
	_ = tmpLn.Close()

	cl := client.New(client.Config{
		ServerURL:  wsBase,
		Token:      token,
		Code:       server.FormatCode(code),
		ListenAddr: clientAddr,
	})
	go func() {
		_ = cl.Run(ctx)
	}()

	// Wait for local listener to come up.
	var ready bool
	for i := 0; i < 50; i++ {
		c, err := net.DialTimeout("tcp", clientAddr, 100*time.Millisecond)
		if err == nil {
			_ = c.Close()
			ready = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("relay client listener %s did not start", clientAddr)
	}

	// 4. Sequential small connections (simulating repeated ssh calls).
	for i := 0; i < 5; i++ {
		payload := []byte("ssh-command-ping")
		got := roundTrip(t, clientAddr, payload)
		if !bytes.Equal(got, payload) {
			t.Fatalf("seq #%d mismatch: got %q", i, got)
		}
	}

	// 5. Concurrent connections + larger 256 KiB transfer (exceeds 64 KiB window 4x!).
	var wg sync.WaitGroup
	bigPayload := make([]byte, 256*1024)
	if _, err := rand.Read(bigPayload); err != nil {
		t.Fatalf("rand: %v", err)
	}
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			got := roundTrip(t, clientAddr, bigPayload)
			if !bytes.Equal(got, bigPayload) {
				t.Errorf("concurrent #%d payload mismatch (len got=%d want=%d)", idx, len(got), len(bigPayload))
			}
		}(i)
	}
	wg.Wait()
}

func roundTrip(t *testing.T, addr string, payload []byte) []byte {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	errCh := make(chan error, 1)
	go func() {
		_, werr := conn.Write(payload)
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
		errCh <- werr
	}()

	got, rerr := io.ReadAll(conn)
	if rerr != nil {
		t.Fatalf("readAll: %v", rerr)
	}
	if werr := <-errCh; werr != nil {
		t.Fatalf("write: %v", werr)
	}
	return got
}
