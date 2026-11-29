package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	ebb "github.com/Umer-2612/ebb/sdk/go"
)

func startServer(t *testing.T) (*httptest.Server, *ebb.Drainer) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	hub, bus, drainer := NewHub(), NewLocalBus(), ebb.New()
	go func() { _ = bus.Run(ctx, hub.Deliver) }()
	srv := &Server{Pod: "pod-1", Hub: hub, Bus: bus, Drainer: drainer, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	return ts, drainer
}

func dial(t *testing.T, ts *httptest.Server) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	url := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
	c, resp, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Body != nil {
		_ = resp.Body.Close()
	}
	t.Cleanup(func() { _ = c.CloseNow() })
	return c
}

func read(t *testing.T, c *websocket.Conn) envelope {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, data, err := c.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var e envelope
	if err := json.Unmarshal(data, &e); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestBroadcastReachesEveryClient(t *testing.T) {
	ts, _ := startServer(t)
	a, b := dial(t, ts), dial(t, ts)
	if got := read(t, a); got.Type != "hello" || got.Pod != "pod-1" {
		t.Fatalf("hello = %+v", got)
	}
	read(t, b)

	if err := a.Write(context.Background(), websocket.MessageText, []byte(`{"text":"hi"}`)); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*websocket.Conn{a, b} {
		got := read(t, c)
		if got.Type != "message" || string(got.Body) != `{"text":"hi"}` {
			t.Fatalf("message = %+v", got)
		}
	}
}

func TestPlainTextIsWrappedAsJSONString(t *testing.T) {
	ts, _ := startServer(t)
	a := dial(t, ts)
	read(t, a)
	if err := a.Write(context.Background(), websocket.MessageText, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if got := read(t, a); string(got.Body) != `"hello"` {
		t.Fatalf("body = %s", got.Body)
	}
}

func TestDrainClosesWithGoingAway(t *testing.T) {
	ts, drainer := startServer(t)
	c := dial(t, ts)
	read(t, c)

	deadline := time.Now().Add(2 * time.Second)
	for drainer.Connections() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := drainer.Drain(1); n != 1 {
		t.Fatalf("Drain(1) = %d", n)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _, err := c.Read(ctx)
	if got := websocket.CloseStatus(err); got != websocket.StatusGoingAway {
		t.Fatalf("close status = %v (err %v), want 1001", got, err)
	}
}

func TestEnvFallback(t *testing.T) {
	t.Setenv("EBB_TEST_SET", "x")
	if env("EBB_TEST_SET", "y") != "x" || env("EBB_TEST_UNSET", "y") != "y" {
		t.Fatal("env() fallback broken")
	}
}
