// Package ebb lets a Go WebSocket server take part in an ebb drain.
//
// Register each connection with Track, mount Handler on an internal port,
// and point the pod's preStop hook at the wait endpoint. The ebb controller
// then calls the drain endpoint to close sessions at a steady pace during a
// rollout, instead of every client reconnecting at once.
//
// The package has no dependency on a WebSocket library. Track takes a
// function that closes one connection; for most libraries that is a close
// with status 1001 (going away).
package ebb

import (
	"container/list"
	"context"
	"sync"
	"time"
)

// CloseGoingAway is the WebSocket close code ebb expects apps to send.
const CloseGoingAway = 1001

// DefaultWaitTimeout bounds how long the wait endpoint blocks. Keep it below
// the pod's terminationGracePeriodSeconds.
const DefaultWaitTimeout = 5 * time.Minute

// Option configures a Drainer.
type Option func(*Drainer)

// WithWaitTimeout sets how long Wait blocks before closing what is left.
func WithWaitTimeout(d time.Duration) Option {
	return func(dr *Drainer) {
		if d > 0 {
			dr.waitTimeout = d
		}
	}
}

type entry struct {
	close   func()
	closing bool
}

// Drainer tracks open connections and closes them on request.
// The zero value is not usable; call New.
type Drainer struct {
	mu          sync.Mutex
	conns       *list.List // of *entry, oldest first
	open        int        // entries not yet asked to close
	draining    bool
	waitTimeout time.Duration
	changed     chan struct{} // closed and replaced whenever open changes
}

// New returns an empty Drainer.
func New(opts ...Option) *Drainer {
	d := &Drainer{
		conns:       list.New(),
		waitTimeout: DefaultWaitTimeout,
		changed:     make(chan struct{}),
	}
	for _, opt := range opts {
		opt(d)
	}
	return d
}

// Track registers a connection. closeFn should close it with code 1001 and
// may block; it runs on its own goroutine. Call the returned release func
// when the connection ends for any reason. Release is safe to call twice.
func (d *Drainer) Track(closeFn func()) (release func()) {
	e := &entry{close: closeFn}

	d.mu.Lock()
	el := d.conns.PushBack(e)
	d.open++
	d.notifyLocked()
	d.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			d.mu.Lock()
			defer d.mu.Unlock()
			d.conns.Remove(el)
			if !e.closing {
				d.open--
			}
			d.notifyLocked()
		})
	}
}

// Connections returns how many tracked connections have not been asked to close.
func (d *Drainer) Connections() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.open
}

// Draining reports whether the controller has started draining this pod.
func (d *Drainer) Draining() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.draining
}

// Drain asks up to n of the oldest connections to close and returns how
// many it picked. It also marks the Drainer as draining.
func (d *Drainer) Drain(n int) int {
	d.mu.Lock()
	d.draining = true
	var picked []func() // n comes from an HTTP query, so do not size by it
	for el := d.conns.Front(); el != nil && len(picked) < n; el = el.Next() {
		e := el.Value.(*entry)
		if e.closing {
			continue
		}
		e.closing = true
		d.open--
		picked = append(picked, e.close)
	}
	if len(picked) > 0 {
		d.notifyLocked()
	}
	d.mu.Unlock()

	for _, fn := range picked {
		go fn()
	}
	return len(picked)
}

// CloseAll asks every remaining connection to close.
func (d *Drainer) CloseAll() int {
	return d.Drain(int(^uint(0) >> 1))
}

// Wait blocks until no connections remain open, ctx ends, or the wait
// timeout passes. Whatever is still open at that point is closed with
// CloseAll so the process can exit cleanly. It returns the number closed
// that way.
func (d *Drainer) Wait(ctx context.Context) int {
	ctx, cancel := context.WithTimeout(ctx, d.waitTimeout)
	defer cancel()

	for {
		d.mu.Lock()
		open, changed := d.open, d.changed
		d.mu.Unlock()
		if open == 0 {
			return 0
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return d.CloseAll()
		}
	}
}

func (d *Drainer) notifyLocked() {
	close(d.changed)
	d.changed = make(chan struct{})
}
