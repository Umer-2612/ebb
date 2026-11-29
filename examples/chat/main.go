// Command chat is a small WebSocket chat server that uses the ebb SDK.
// Messages fan out across pods through Redis pub/sub when REDIS_ADDR is set.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	ebb "github.com/Umer-2612/ebb/sdk/go"
)

const (
	shutdownGrace = 10 * time.Second
	busRetryDelay = 2 * time.Second
)

// runBus keeps the cross-pod subscription alive, retrying if Redis is not
// reachable yet (for example while it is still starting).
func runBus(ctx context.Context, bus Bus, hub *Hub, log *slog.Logger) {
	for ctx.Err() == nil {
		if err := bus.Run(ctx, hub.Deliver); err != nil {
			log.Warn("bus stopped, retrying", "error", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(busRetryDelay):
		}
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("chat exited", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	host, _ := os.Hostname()
	pod := env("POD_NAME", host)
	waitTimeout, err := time.ParseDuration(env("EBB_WAIT_TIMEOUT", "5m"))
	if err != nil {
		return err
	}

	var bus Bus = NewLocalBus()
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		bus = NewRedisBus(addr, env("REDIS_CHANNEL", "chat"))
	}

	hub := NewHub()
	drainer := ebb.New(ebb.WithWaitTimeout(waitTimeout))
	srv := &Server{Pod: pod, Hub: hub, Bus: bus, Drainer: drainer, Log: log}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	go runBus(ctx, bus, hub, log)

	public := &http.Server{Addr: env("LISTEN_ADDR", ":8080"), Handler: srv.Routes(), ReadHeaderTimeout: 5 * time.Second}
	admin := &http.Server{Addr: env("ADMIN_ADDR", ":9901"), Handler: drainer.Handler(ebb.DefaultPath), ReadHeaderTimeout: 5 * time.Second}

	errs := make(chan error, 2)
	for _, s := range []*http.Server{public, admin} {
		go func() {
			if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errs <- err
			}
		}()
	}
	log.Info("chat listening", "pod", pod, "public", public.Addr, "admin", admin.Addr)

	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
	}

	// Without ebb this is where every session drops at once. With ebb the
	// preStop hook has already waited for the pod to empty, so this is a no-op.
	closed := drainer.CloseAll()
	log.Info("shutting down", "closedOnExit", closed)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	for hub.Len() > 0 && shutdownCtx.Err() == nil {
		time.Sleep(50 * time.Millisecond)
	}
	_ = public.Shutdown(shutdownCtx)
	_ = admin.Shutdown(shutdownCtx)
	return nil
}
