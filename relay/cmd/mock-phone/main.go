package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/nbt-remote-connector/relay/internal/mockphone"
)

func main() {
	serverURL := flag.String("server", "ws://127.0.0.1:8080", "Relay base URL")
	token := flag.String("token", os.Getenv("NBT_RELAY_TOKEN"), "Shared secret Bearer token")
	port := flag.Int("port", 2222, "Local loopback port on 127.0.0.1 to forward to")
	throttle := flag.Int("throttle-kbps", 0, "Simulate slow Bluetooth link in KB/s (0 = unlimited)")
	insecure := flag.Bool("insecure", false, "Skip TLS verification (dev only)")
	flag.Parse()

	if *token == "" {
		log.Fatal("missing --token or NBT_RELAY_TOKEN")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	m := mockphone.New(mockphone.Config{
		ServerURL:    *serverURL,
		Token:        *token,
		TargetPort:   *port,
		ThrottleKBps: *throttle,
		Insecure:     *insecure,
	})
	if err := m.Run(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("mock phone error: %v", err)
	}
}
