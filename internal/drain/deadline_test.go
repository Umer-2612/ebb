package drain

import (
	"math"
	"testing"
	"time"

	clocktesting "k8s.io/utils/clock/testing"
)

func TestScheduleNotice(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	// cut returns a cut-off whose pacing window (after paceAhead) is d.
	cut := func(d time.Duration) time.Time { return now.Add(d + paceAhead) }

	tests := []struct {
		name          string
		base, ceiling float64
		headroom      int
		dues          []Due
		wantRate      float64
		wantRequired  float64
		wantEscalated bool
		wantShort     int
		wantCapShort  int
		wantFinish    time.Duration
		wantFeasible  bool
	}{
		{
			name: "no dues keeps the base rate", base: 10, ceiling: 100, headroom: Unlimited,
			wantRate: 10, wantFeasible: true,
		},
		{
			name: "base rate already meets the cut-off", base: 10, ceiling: 100, headroom: Unlimited,
			dues:     []Due{{Sessions: 600, CutOff: cut(105 * time.Second)}},
			wantRate: 10, wantRequired: 600.0 / 105, wantFinish: 60 * time.Second, wantFeasible: true,
		},
		{
			name: "escalates to the rate the cut-off needs", base: 10, ceiling: 100, headroom: Unlimited,
			dues:     []Due{{Sessions: 1400, CutOff: cut(100 * time.Second)}},
			wantRate: 14, wantRequired: 14, wantEscalated: true, wantFinish: 100 * time.Second, wantFeasible: true,
		},
		{
			name: "two nodes: the tighter nested cut-off sets the rate", base: 5, ceiling: 100, headroom: Unlimited,
			// 200 by 10s needs 20/s; 300 by 60s needs only 5/s.
			dues: []Due{
				{Sessions: 100, CutOff: cut(60 * time.Second)},
				{Sessions: 200, CutOff: cut(10 * time.Second)},
			},
			wantRate: 20, wantRequired: 20, wantEscalated: true, wantFinish: 15 * time.Second, wantFeasible: true,
		},
		{
			name: "cap hit: shortfall is what the ceiling cannot reach", base: 10, ceiling: 20, headroom: Unlimited,
			dues:     []Due{{Sessions: 3000, CutOff: cut(100 * time.Second)}},
			wantRate: 20, wantRequired: 30, wantEscalated: true, wantShort: 960, wantFinish: 150 * time.Second,
		},
		{
			name: "flushed sessions do not eat later pacing time", base: 10, ceiling: 10, headroom: Unlimited,
			// First node: 7s to its cut-off at 10/s, 70 paced, 30 flushed.
			// Second node: 220 - 70 = 150 of room left, all 100 paced.
			dues: []Due{
				{Sessions: 100, CutOff: cut(5 * time.Second)},
				{Sessions: 100, CutOff: cut(20 * time.Second)},
			},
			wantRate: 10, wantRequired: 20, wantShort: 30, wantFinish: 20 * time.Second,
		},
		{
			name: "ceiling at or below base turns escalation off", base: 10, ceiling: 0, headroom: Unlimited,
			dues:     []Due{{Sessions: 2000, CutOff: cut(100 * time.Second)}},
			wantRate: 10, wantRequired: 20, wantShort: 980, wantFinish: 200 * time.Second,
		},
		{
			name: "passed cut-off needs an infinite rate", base: 10, ceiling: 50, headroom: Unlimited,
			dues:     []Due{{Sessions: 40, CutOff: now.Add(-time.Second)}},
			wantRate: 50, wantRequired: math.Inf(1), wantEscalated: true, wantShort: 40, wantFinish: 800 * time.Millisecond,
		},
		{
			name: "remaining pods without room are reported", base: 10, ceiling: 100, headroom: 250,
			dues:     []Due{{Sessions: 400, CutOff: cut(100 * time.Second)}},
			wantRate: 10, wantRequired: 4, wantCapShort: 150, wantFinish: 40 * time.Second,
		},
		{
			name: "empty dues are ignored", base: 10, ceiling: 100, headroom: 0,
			dues:     []Due{{Sessions: 0, CutOff: now.Add(-time.Minute)}},
			wantRate: 10, wantFeasible: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ScheduleNotice(now, tt.base, tt.ceiling, tt.headroom, tt.dues)
			if !approx(got.Rate, tt.wantRate) {
				t.Errorf("Rate = %v, want %v", got.Rate, tt.wantRate)
			}
			if !approx(got.Required, tt.wantRequired) {
				t.Errorf("Required = %v, want %v", got.Required, tt.wantRequired)
			}
			if got.Escalated != tt.wantEscalated {
				t.Errorf("Escalated = %v, want %v", got.Escalated, tt.wantEscalated)
			}
			if got.Shortfall != tt.wantShort {
				t.Errorf("Shortfall = %d, want %d", got.Shortfall, tt.wantShort)
			}
			if got.CapacityShortfall != tt.wantCapShort {
				t.Errorf("CapacityShortfall = %d, want %d", got.CapacityShortfall, tt.wantCapShort)
			}
			if d := got.Finish.Sub(now); d != tt.wantFinish {
				t.Errorf("Finish = now+%v, want now+%v", d, tt.wantFinish)
			}
			if got.Feasible() != tt.wantFeasible {
				t.Errorf("Feasible() = %v, want %v", got.Feasible(), tt.wantFeasible)
			}
		})
	}
}

// TestScheduleNoticeWithPacer drives the schedule and the pacer together on
// a fake clock, re-planning every second the way the controller does, and
// checks that a two-node wave empties before the cut-off.
func TestScheduleNoticeWithPacer(t *testing.T) {
	clk := clocktesting.NewFakeClock(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC))
	start := clk.Now()
	cutOff := start.Add(105 * time.Second)
	left := map[string]int{"node-a": 700, "node-b": 650}
	pacer := NewPacer(5, 0, clk, nil)

	closedAt := time.Time{}
	for tick := 0; tick < 200; tick++ {
		total := left["node-a"] + left["node-b"]
		if total == 0 {
			closedAt = clk.Now()
			break
		}
		s := ScheduleNotice(clk.Now(), 5, 100, Unlimited, []Due{
			{Sessions: left["node-a"], CutOff: cutOff},
			{Sessions: left["node-b"], CutOff: cutOff},
		})
		pacer.SetRate(s.Rate)
		budget := pacer.Take()
		for _, b := range Plan(clk.Now(), budget, Unlimited, []Pod{
			{Name: "node-a", Connections: left["node-a"], Noticed: true, Deadline: cutOff},
			{Name: "node-b", Connections: left["node-b"], Noticed: true, Deadline: cutOff},
		}) {
			left[b.Pod] -= b.Close
		}
		clk.Step(time.Second)
	}
	if closedAt.IsZero() {
		t.Fatalf("sessions left after 200 ticks: %v", left)
	}
	if !closedAt.Before(cutOff) {
		t.Fatalf("finished at +%v, cut-off was +%v", closedAt.Sub(start), cutOff.Sub(start))
	}
	// 1350 sessions over 105 s needs about 12.9/s, far above the 5/s base,
	// so finishing well inside the window would mean the rate overshot.
	if closedAt.Sub(start) < 90*time.Second {
		t.Fatalf("finished at +%v, faster than the deadline needs", closedAt.Sub(start))
	}
}

func approx(a, b float64) bool {
	if math.IsInf(a, 1) || math.IsInf(b, 1) {
		return math.IsInf(a, 1) && math.IsInf(b, 1)
	}
	return math.Abs(a-b) < 1e-9
}
