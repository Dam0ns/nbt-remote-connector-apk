package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nbt-remote-connector/relay/internal/server"
)

func main() {
	listen := flag.String("listen", envOr("NBT_RELAY_LISTEN", "127.0.0.1:8080"), "HTTP listen address")
	token := flag.String("token", os.Getenv("NBT_RELAY_TOKEN"), "Shared secret Bearer token (required)")
	tlsCert := flag.String("tls-cert", os.Getenv("NBT_RELAY_TLS_CERT"), "Optional TLS certificate path (leave empty behind Nginx)")
	tlsKey := flag.String("tls-key", os.Getenv("NBT_RELAY_TLS_KEY"), "Optional TLS private key path")
	codeTTL := flag.Duration("code-ttl", 5*time.Minute, "Session pairing code lifetime")
	maxSessions := flag.Int("max-sessions", 10, "Maximum concurrent pending phone sessions")
	trustProxy := flag.Bool("trust-proxy", true, "Trust X-Real-IP / X-Forwarded-For headers from reverse proxy")
	flag.Parse()

	if *token == "" {
		log.Fatal("missing server token: pass --token or set NBT_RELAY_TOKEN")
	}

	srv := server.New(server.Config{
		Token:       *token,
		CodeTTL:     *codeTTL,
		MaxSessions: *maxSessions,
		TrustProxy:  *trustProxy,
	})

	httpSrv := &http.Server{
		Addr:              *listen,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		log.Println("shutting down relay server...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
	}()

	var err error
	if *tlsCert != "" && *tlsKey != "" {
		log.Printf("nbt-relay-server listening with TLS on https://%s", *listen)
		err = httpSrv.ListenAndServeTLS(*tlsCert, *tlsKey)
	} else {
		log.Printf("nbt-relay-server listening on http://%s (behind reverse proxy)", *listen)
		err = httpSrv.ListenAndServe()
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server error: %v", err)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
