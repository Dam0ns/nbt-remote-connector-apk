package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/nbt-remote-connector/relay/internal/client"
)

func main() {
	serverURL := flag.String("server", os.Getenv("NBT_RELAY_URL"), "Relay base URL (e.g. wss://relay.example.duckdns.org)")
	token := flag.String("token", os.Getenv("NBT_RELAY_TOKEN"), "Shared secret Bearer token")
	code := flag.String("code", "", "6-digit session code shown on the phone (e.g. 482-917)")
	listen := flag.String("listen", "127.0.0.1:2223", "Local TCP listen address")
	control := flag.String("control", "127.0.0.1:2224", "Local HTTP control address for /logs and /status (empty to disable)")
	insecure := flag.Bool("insecure", false, "Skip TLS certificate verification (dev only)")
	flag.Parse()

	if *serverURL == "" || *token == "" {
		log.Fatal("missing --server or --token (or NBT_RELAY_URL / NBT_RELAY_TOKEN env vars)")
	}
	if *code == "" {
		fmt.Print("Enter 6-digit session code from phone: ")
		if _, err := fmt.Scanln(code); err != nil {
			log.Fatalf("failed to read code: %v", err)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c := client.New(client.Config{
		ServerURL:   *serverURL,
		Token:       *token,
		Code:        *code,
		ListenAddr:  *listen,
		ControlAddr: *control,
		Insecure:    *insecure,
	})

	if err := c.Run(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("relay client error: %v", err)
	}
	up, down := c.Stats()
	log.Printf("session ended (sent %d B, received %d B)", up, down)
}
