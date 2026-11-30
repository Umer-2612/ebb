// Package drain holds the pacing and batching rules ebb uses to close
// connections. It has no Kubernetes dependencies so it can be tested with a
// fake clock and a fixed random source.
package drain

import (
	"math"
	"sync"
	"time"

	"k8s.io/utils/clock"
)

// maxCatchUp caps how much budget can build up between two calls to Take.
// Without it, a controller that stalls for a minute would close a minute's
// worth of connections in one go, which is the storm ebb exists to prevent.
const maxCatchUp = time.Second

// RandFunc returns a float in [0, 1). math/rand's Float64 fits.
type RandFunc func() float64

// Pacer hands out a close budget at a fixed rate with optional jitter.
// It is safe for concurrent use.
type Pacer struct {
	mu     sync.Mutex
	rate   float64
	jitter float64
	clock  clock.PassiveClock
	rand   RandFunc
	last   time.Time
	carry  float64
}

// NewPacer returns a pacer that allows ratePerSecond closes per second.
// jitterPercent (0-100) widens each refill by up to that percentage in either
// direction so that many controllers or ticks do not line up exactly.
func NewPacer(ratePerSecond, jitterPercent int32, clk clock.PassiveClock, rnd RandFunc) *Pacer {
	now := clk.Now()
	return &Pacer{
		rate:   float64(max(ratePerSecond, 0)),
		jitter: float64(min(max(jitterPercent, 0), 100)) / 100,
		clock:  clk,
		rand:   rnd,
		// Start one window back so the first call returns a full second of budget.
		last: now.Add(-maxCatchUp),
	}
}

// Take returns how many connections may be closed right now and consumes
// that budget. Fractional budget carries over to the next call.
func (p *Pacer) Take() int {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := p.clock.Now()
	elapsed := min(now.Sub(p.last), maxCatchUp)
	if elapsed < 0 {
		elapsed = 0
	}
	p.last = now

	factor := 1.0
	if p.jitter > 0 && p.rand != nil {
		factor += p.jitter * (2*p.rand() - 1)
	}

	tokens := p.carry + p.rate*elapsed.Seconds()*factor
	whole := math.Floor(tokens)
	p.carry = tokens - whole
	return int(whole)
}

// SetRate changes the refill rate from the next call to Take on. Budget
// already earned at the old rate is kept. Negative rates count as zero.
func (p *Pacer) SetRate(perSecond float64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rate = math.Max(perSecond, 0)
}

// Rate returns the current refill rate in closes per second.
func (p *Pacer) Rate() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.rate
}
