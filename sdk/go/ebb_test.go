package ebb

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeConn records whether it was closed and releases itself when closed,
// like a real handler whose read loop exits after the close frame.
type fakeConn struct {
	closed  atomic.Bool
	release func()
	done    chan struct{}
}

func track(d *Drainer) *fakeConn {
	c := &fakeConn{done: make(chan struct{})}
	c.release = d.Track(func() {
		c.closed.Store(true)
		c.release()
		close(c.done)
	})
	return c
}

func TestDrainClosesOldestFirst(t *testing.T) {
	d := New()
	conns := []*fakeConn{track(d), track(d), track(d)}

	if got := d.Drain(2); got != 2 {
		t.Fatalf("Drain(2) = %d, want 2", got)
	}
	<-conns[0].done
	<-conns[1].done
	if conns[2].closed.Load() {
		t.Fatal("newest connection should still be open")
	}
	if got := d.Connections(); got != 1 {
		t.Fatalf("Connections() = %d, want 1", got)
	}
	if !d.Draining() {
		t.Fatal("Draining() should be true after Drain")
	}
}

func TestDrainDoesNotPickTheSameConnectionTwice(t *testing.T) {
	d := New()
	block := make(chan struct{})
	var calls atomic.Int32
	release := d.Track(func() { calls.Add(1); <-block })
	defer release()

	if got := d.Drain(5); got != 1 {
		t.Fatalf("first Drain = %d, want 1", got)
	}
	if got := d.Drain(5); got != 0 {
		t.Fatalf("second Drain = %d, want 0 while first close is in flight", got)
	}
	close(block)
	if d.Connections() != 0 {
		t.Fatal("closing connection should not count as open")
	}
}

func TestReleaseIsIdempotent(t *testing.T) {
	d := New()
	release := d.Track(func() {})
	other := d.Track(func() {})
	defer other()
	release()
	release()
	if got := d.Connections(); got != 1 {
		t.Fatalf("Connections() = %d, want 1", got)
	}
}

func TestWaitReturnsWhenEmpty(t *testing.T) {
	d := New()
	c := track(d)

	result := make(chan int, 1)
	go func() { result <- d.Wait(context.Background()) }()

	d.Drain(1)
	<-c.done
	select {
	case forced := <-result:
		if forced != 0 {
			t.Fatalf("Wait forced %d, want 0", forced)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Wait did not return after the last connection closed")
	}
}

func TestWaitClosesRemainderOnTimeout(t *testing.T) {
	d := New(WithWaitTimeout(20 * time.Millisecond))
	a, b := track(d), track(d)

	if forced := d.Wait(context.Background()); forced != 2 {
		t.Fatalf("Wait forced %d, want 2", forced)
	}
	<-a.done
	<-b.done
}

func TestWaitOnEmptyDrainer(t *testing.T) {
	if got := New().Wait(context.Background()); got != 0 {
		t.Fatalf("Wait = %d, want 0", got)
	}
}

func TestWithWaitTimeoutIgnoresNonPositive(t *testing.T) {
	if d := New(WithWaitTimeout(0)); d.waitTimeout != DefaultWaitTimeout {
		t.Fatalf("waitTimeout = %v, want default", d.waitTimeout)
	}
}

func TestConcurrentTrackAndDrain(t *testing.T) {
	d := New()
	var wg sync.WaitGroup
	for range 200 {
		wg.Go(func() { track(d) })
	}
	wg.Wait()

	closed := 0
	for closed < 200 {
		closed += d.Drain(7)
	}
	if d.Connections() != 0 {
		t.Fatalf("Connections() = %d, want 0", d.Connections())
	}
}

func TestHandler(t *testing.T) {
	d := New(WithWaitTimeout(50 * time.Millisecond))
	track(d)
	track(d)
	srv := httptest.NewServer(d.Handler("/ebb/"))
	defer srv.Close()

	tests := []struct {
		name     string
		method   string
		path     string
		wantCode int
		check    func(t *testing.T, body []byte)
	}{
		{"status", http.MethodGet, "/ebb/status", http.StatusOK, func(t *testing.T, body []byte) {
			var s Status
			mustDecode(t, body, &s)
			if s.Connections != 2 || s.Draining {
				t.Fatalf("status = %+v", s)
			}
		}},
		{"drain bad count", http.MethodPost, "/ebb/drain?count=x", http.StatusBadRequest, nil},
		{"drain negative count", http.MethodPost, "/ebb/drain?count=-1", http.StatusBadRequest, nil},
		{"drain wrong method", http.MethodGet, "/ebb/drain?count=1", http.StatusMethodNotAllowed, nil},
		{"drain one", http.MethodPost, "/ebb/drain?count=1", http.StatusOK, func(t *testing.T, body []byte) {
			var r DrainResult
			mustDecode(t, body, &r)
			if r.Closed != 1 {
				t.Fatalf("closed = %d, want 1", r.Closed)
			}
		}},
		{"wait forces the rest", http.MethodGet, "/ebb/wait", http.StatusOK, func(t *testing.T, body []byte) {
			var r map[string]int
			mustDecode(t, body, &r)
			if r["forcedClose"] != 1 {
				t.Fatalf("forcedClose = %d, want 1", r["forcedClose"])
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequest(tt.method, srv.URL+tt.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tt.wantCode {
				t.Fatalf("status code = %d, want %d", resp.StatusCode, tt.wantCode)
			}
			if tt.check != nil {
				var buf [512]byte
				n, _ := resp.Body.Read(buf[:])
				tt.check(t, buf[:n])
			}
		})
	}
}

func mustDecode(t *testing.T, body []byte, v any) {
	t.Helper()
	if err := json.Unmarshal(body, v); err != nil {
		t.Fatalf("decode %q: %v", body, err)
	}
}
