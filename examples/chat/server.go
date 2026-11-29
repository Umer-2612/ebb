package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/coder/websocket"

	ebb "github.com/Umer-2612/ebb/sdk/go"
)

const (
	maxMessageBytes = 4 << 10
	writeTimeout    = 5 * time.Second
)

// Server is the chat WebSocket endpoint.
type Server struct {
	Pod     string
	Hub     *Hub
	Bus     Bus
	Drainer *ebb.Drainer
	Log     *slog.Logger
}

type envelope struct {
	Type string          `json:"type"`
	Pod  string          `json:"pod,omitempty"`
	Body json.RawMessage `json:"body,omitempty"`
}

// Routes returns the public handler.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws", s.handleWS)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		// Demo app: accept any origin. A real app should set OriginPatterns.
		InsecureSkipVerify: true,
	})
	if err != nil {
		s.Log.Debug("accept failed", "error", err)
		return
	}
	conn.SetReadLimit(maxMessageBytes)

	c := s.Hub.add()
	defer s.Hub.remove(c)
	release := s.Drainer.Track(func() {
		_ = conn.Close(websocket.StatusGoingAway, "server draining")
	})
	defer release()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	hello, _ := json.Marshal(envelope{Type: "hello", Pod: s.Pod})
	c.send <- hello
	go s.writeLoop(ctx, conn, c)

	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		if !json.Valid(data) {
			data, _ = json.Marshal(string(data))
		}
		msg, _ := json.Marshal(envelope{Type: "message", Pod: s.Pod, Body: data})
		if err := s.Bus.Publish(ctx, msg); err != nil {
			s.Log.Warn("publish failed", "error", err)
		}
	}
}

func (s *Server) writeLoop(ctx context.Context, conn *websocket.Conn, c *client) {
	for {
		select {
		case msg := <-c.send:
			wctx, cancel := context.WithTimeout(ctx, writeTimeout)
			err := conn.Write(wctx, websocket.MessageText, msg)
			cancel()
			if err != nil {
				return
			}
		case <-ctx.Done():
			return
		}
	}
}
