// Package main boots up the vertex anonymous Gemini API reverse-proxy gateway.
// Reconstructed from the stripped Go binary (main.main, main.main.func1).
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/bsfdsagfadg/vertex/internal/api"
	"github.com/bsfdsagfadg/vertex/internal/config"
	"github.com/bsfdsagfadg/vertex/internal/transport"
)

func main() {
	log.Printf("[main] Starting Vertex AI Anonymous Proxy Gateway (Go Edition)...")

	// Trigger config initialization and ensure we have an admin password.
	cfg := config.Load()
	pw := config.EnsureAdminPassword()
	log.Printf("[main] Administration password loaded.")

	// Check if this is the first boot (start.sh logs details if generating a new pw).
	if cfg.AdminPassword == "" {
		log.Printf("============================================================")
		log.Printf("🔐 Generated administrative password: %s", pw)
		log.Printf("   Dashboard link: http://<host>:%d/admin", cfg.PortAPI)
		log.Printf("============================================================")
	}

	// Instantiate the core proxy/admin server handlers
	srv := api.NewServer()
	httpServer := &http.Server{
		Addr:    ":" + strconv.Itoa(cfg.PortAPI),
		Handler: srv.Handler(),
	}

	// Channel to catch termination signals
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Boot up HTTP listener
	go func() {
		log.Printf("[main] HTTP Server listening on http://0.0.0.0:%d/", cfg.PortAPI)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[main] Listener crashed: %v", err)
		}
	}()

	// Block until SIGINT/SIGTERM
	sig := <-sigCh
	log.Printf("[main] Received signal %v; beginning graceful shutdown...", sig)

	// Gracefully shutdown Server
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(ctx); err != nil {
		log.Printf("[main] Server shutdown error: %v", err)
	}

	// Stop all active forward-proxy transport dialers
	stopped := transport.StopAllProxies()
	log.Printf("[main] Successfully stopped %d active forward-proxy dialers.", stopped)

	log.Printf("[main] Graceful shutdown completed. Exiting.")
}
