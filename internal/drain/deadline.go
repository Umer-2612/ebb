package drain

import (
	"math"
	"sort"
	"time"
)

// paceAhead is how far before each cut-off the schedule aims to finish.
// The controller re-plans every tick against the time left, which on its own
// converges onto the cut-off itself, and the last few sessions would then be
// flushed instead of paced. Aiming a couple of ticks early avoids that.
const paceAhead = 2 * time.Second

// Due is a group of sessions that must be closed by CutOff. ebb makes one
// Due per node that has an interruption or termination notice, with CutOff
// set to the node's deadline minus the policy's safety margin.
type Due struct {
	Sessions int
	CutOff   time.Time
}

// NoticeSchedule is the close rate ebb uses while nodes have notices, and
// what that rate is expected to achieve.
type NoticeSchedule struct {
	// Rate is the close rate to use now, in sessions per second.
	Rate float64
	// Required is the rate needed to close every due session by its cut-off.
	// It is +Inf when a cut-off has already passed with sessions left.
	Required float64
	// Escalated is true when Rate is above the policy's normal rate.
	Escalated bool
	// Shortfall is how many sessions are projected to still be open at
	// their cut-off at Rate. ebb closes those all at once at the cut-off.
	Shortfall int
	// CapacityShortfall is how many due sessions the remaining pods have no
	// room for under MaxSessionsPerNewPod.
	CapacityShortfall int
	// Finish is when the last due session is projected to close at Rate.
	Finish time.Time
}

// Feasible reports whether every due session is expected to move before its
// cut-off, both in time and in capacity.
func (s NoticeSchedule) Feasible() bool {
	return s.Shortfall == 0 && s.CapacityShortfall == 0
}

// ScheduleNotice picks the close rate for nodes with notices.
//
// It orders the dues by cut-off (earliest first, the order Plan closes them
// in) and finds the smallest rate that meets every cut-off: the largest
// value of (sessions due by cut-off k) / (time until cut-off k), aiming
// paceAhead early. The rate never drops below baseRate, so a notice never
// slows a rollout down, and never goes above maxRate. A maxRate at or below
// baseRate turns escalation off. headroom is the free session capacity on
// the pods that stay, or Unlimited.
func ScheduleNotice(now time.Time, baseRate, maxRate float64, headroom int, dues []Due) NoticeSchedule {
	ordered := make([]Due, 0, len(dues))
	total := 0
	for _, d := range dues {
		if d.Sessions <= 0 {
			continue
		}
		ordered = append(ordered, d)
		total += d.Sessions
	}
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].CutOff.Before(ordered[j].CutOff) })

	baseRate = math.Max(baseRate, 0)
	ceiling := math.Max(maxRate, baseRate)
	required := requiredRate(now, ordered)
	rate := math.Min(math.Max(baseRate, required), ceiling)

	s := NoticeSchedule{
		Rate:      rate,
		Required:  required,
		Escalated: rate > baseRate,
		Shortfall: shortfall(now, rate, ordered),
		Finish:    now,
	}
	if headroom != Unlimited && total > headroom {
		s.CapacityShortfall = total - max(headroom, 0)
	}
	if total > 0 && rate > 0 {
		s.Finish = now.Add(time.Duration(float64(total) / rate * float64(time.Second)))
	}
	return s
}

// requiredRate returns the smallest rate that meets every cut-off when
// sessions close in cut-off order. dues must be sorted by cut-off.
func requiredRate(now time.Time, dues []Due) float64 {
	need, cumulative := 0.0, 0
	for _, d := range dues {
		cumulative += d.Sessions
		window := d.CutOff.Sub(now).Seconds() - paceAhead.Seconds()
		if window <= 0 {
			return math.Inf(1)
		}
		need = math.Max(need, float64(cumulative)/window)
	}
	return need
}

// shortfall simulates closing dues in cut-off order at rate and counts the
// sessions still open when their own cut-off arrives. Those are flushed at
// the cut-off, so they do not use up pacing time for later dues.
func shortfall(now time.Time, rate float64, dues []Due) int {
	paced, left := 0.0, 0
	for _, d := range dues {
		window := math.Max(d.CutOff.Sub(now).Seconds(), 0)
		room := math.Max(rate*window-paced, 0)
		closed := math.Min(float64(d.Sessions), math.Floor(room))
		paced += closed
		left += d.Sessions - int(closed)
	}
	return left
}
