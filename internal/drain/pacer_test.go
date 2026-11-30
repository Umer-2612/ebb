package drain

import (
	"testing"
	"time"

	clocktesting "k8s.io/utils/clock/testing"
)

func fixedRand(v float64) RandFunc { return func() float64 { return v } }

func TestPacerTake(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name    string
		rate    int32
		jitter  int32
		rnd     RandFunc
		steps   []time.Duration // clock advance before each Take
		want    []int
		wantSum int
	}{
		{
			name:  "first call returns one second of budget",
			rate:  10,
			steps: []time.Duration{0},
			want:  []int{10},
		},
		{
			name:  "fractional budget carries over",
			rate:  3,
			steps: []time.Duration{0, 250 * time.Millisecond, 250 * time.Millisecond, 250 * time.Millisecond, 250 * time.Millisecond},
			// 3, then 0.75 -> 0, 1.5 -> 1 (carry .5), 1.25 -> 1 (carry .25), 1.0 -> 1
			want: []int{3, 0, 1, 1, 1},
		},
		{
			name:  "long stall is capped at one second",
			rate:  5,
			steps: []time.Duration{0, time.Minute},
			want:  []int{5, 5},
		},
		{
			name:   "jitter at the top of the range adds the full percentage",
			rate:   100,
			jitter: 20,
			rnd:    fixedRand(0.9999999),
			steps:  []time.Duration{0},
			want:   []int{119},
		},
		{
			name:   "jitter at the bottom of the range removes the full percentage",
			rate:   100,
			jitter: 20,
			rnd:    fixedRand(0),
			steps:  []time.Duration{0},
			want:   []int{80},
		},
		{
			name:   "jitter above 100 is clamped",
			rate:   10,
			jitter: 500,
			rnd:    fixedRand(0),
			steps:  []time.Duration{0},
			want:   []int{0},
		},
		{
			name:  "zero rate never closes",
			rate:  0,
			steps: []time.Duration{0, time.Second},
			want:  []int{0, 0},
		},
		{
			name:  "clock going backwards gives nothing",
			rate:  10,
			steps: []time.Duration{0, -time.Second},
			want:  []int{10, 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clk := clocktesting.NewFakePassiveClock(start)
			p := NewPacer(tt.rate, tt.jitter, clk, tt.rnd)
			for i, step := range tt.steps {
				clk.SetTime(clk.Now().Add(step))
				if got := p.Take(); got != tt.want[i] {
					t.Fatalf("step %d: Take() = %d, want %d", i, got, tt.want[i])
				}
			}
		})
	}
}

func TestPacerHoldsRateOverTime(t *testing.T) {
	clk := clocktesting.NewFakePassiveClock(time.Unix(0, 0))
	p := NewPacer(7, 0, clk, nil)
	p.Take() // initial window

	total := 0
	for range 100 {
		clk.SetTime(clk.Now().Add(100 * time.Millisecond))
		total += p.Take()
	}
	// 10 seconds at 7/s.
	if total != 70 {
		t.Fatalf("closed %d over 10s, want 70", total)
	}
}

func TestPacerSetRate(t *testing.T) {
	clk := clocktesting.NewFakePassiveClock(time.Unix(0, 0))
	p := NewPacer(4, 0, clk, nil)
	p.Take() // initial window

	clk.SetTime(clk.Now().Add(500 * time.Millisecond))
	p.SetRate(30)
	if got := p.Take(); got != 15 {
		t.Fatalf("Take() after SetRate(30) = %d, want 15", got)
	}
	if got := p.Rate(); got != 30 {
		t.Fatalf("Rate() = %v, want 30", got)
	}
	p.SetRate(-1)
	clk.SetTime(clk.Now().Add(time.Second))
	if got := p.Take(); got != 0 {
		t.Fatalf("Take() after negative rate = %d, want 0", got)
	}
}
