package main

import (
	"context"
	"fmt"
	"sync"

	"github.com/redis/go-redis/v9"
)

const sendBuffer = 64

// Bus carries chat messages between pods.
type Bus interface {
	Publish(ctx context.Context, msg []byte) error
	// Run delivers every published message to deliver until ctx ends.
	Run(ctx context.Context, deliver func([]byte)) error
}

// LocalBus keeps messages inside one process. Used when REDIS_ADDR is unset.
type LocalBus struct{ ch chan []byte }

// NewLocalBus returns an in-process bus.
func NewLocalBus() *LocalBus { return &LocalBus{ch: make(chan []byte, 256)} }

// Publish implements Bus.
func (b *LocalBus) Publish(ctx context.Context, msg []byte) error {
	select {
	case b.ch <- msg:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Run implements Bus.
func (b *LocalBus) Run(ctx context.Context, deliver func([]byte)) error {
	for {
		select {
		case msg := <-b.ch:
			deliver(msg)
		case <-ctx.Done():
			return nil
		}
	}
}

// RedisBus fans messages out to every pod through Redis pub/sub.
type RedisBus struct {
	rdb     *redis.Client
	channel string
}

// NewRedisBus connects to Redis at addr.
func NewRedisBus(addr, channel string) *RedisBus {
	return &RedisBus{rdb: redis.NewClient(&redis.Options{Addr: addr}), channel: channel}
}

// Publish implements Bus.
func (b *RedisBus) Publish(ctx context.Context, msg []byte) error {
	if err := b.rdb.Publish(ctx, b.channel, msg).Err(); err != nil {
		return fmt.Errorf("redis publish: %w", err)
	}
	return nil
}

// Run implements Bus.
func (b *RedisBus) Run(ctx context.Context, deliver func([]byte)) error {
	sub := b.rdb.Subscribe(ctx, b.channel)
	defer func() { _ = sub.Close() }()
	if _, err := sub.Receive(ctx); err != nil {
		return fmt.Errorf("redis subscribe: %w", err)
	}
	ch := sub.Channel()
	for {
		select {
		case m, ok := <-ch:
			if !ok {
				return nil
			}
			deliver([]byte(m.Payload))
		case <-ctx.Done():
			return nil
		}
	}
}

// Hub tracks the clients connected to this pod.
type Hub struct {
	mu      sync.Mutex
	clients map[*client]struct{}
}

type client struct {
	send chan []byte
}

// NewHub returns an empty hub.
func NewHub() *Hub { return &Hub{clients: map[*client]struct{}{}} }

func (h *Hub) add() *client {
	c := &client{send: make(chan []byte, sendBuffer)}
	h.mu.Lock()
	h.clients[c] = struct{}{}
	h.mu.Unlock()
	return c
}

func (h *Hub) remove(c *client) {
	h.mu.Lock()
	delete(h.clients, c)
	h.mu.Unlock()
}

// Deliver queues msg for every local client. Slow clients miss messages
// rather than holding up everyone else.
func (h *Hub) Deliver(msg []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.clients {
		select {
		case c.send <- msg:
		default:
		}
	}
}

// Len returns the number of connected clients.
func (h *Hub) Len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}
