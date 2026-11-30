package drain

import (
	"math"
	"sort"
	"time"
)

// Unlimited means new pods have no session cap.
const Unlimited = -1

// Pod is the drain-relevant view of an old pod.
type Pod struct {
	Name        string
	Connections int
	// Terminating is true once the pod has a deletion timestamp. These pods
	// are holding up the rollout in their preStop hook, so they go first.
	Terminating bool
	// Noticed is true when the pod's node has an interruption or
	// termination notice. Like terminating pods, these go first.
	Noticed bool
	// Deadline is when ebb stops pacing this pod and closes whatever is left.
	Deadline time.Time
}

// urgent pods are on their way out regardless of the rollout.
func (p Pod) urgent() bool { return p.Terminating || p.Noticed }

// Batch is how many connections to close on one pod in this tick.
type Batch struct {
	Pod   string
	Close int
}

// Headroom returns how many more sessions the new pods can take before any
// of them passes maxPerPod. It returns Unlimited when maxPerPod is zero or
// negative.
func Headroom(maxPerPod int, newPodConnections []int) int {
	if maxPerPod <= 0 {
		return Unlimited
	}
	total := 0
	for _, c := range newPodConnections {
		total += max(maxPerPod-c, 0)
	}
	return total
}

// Plan spreads budget across the old pods. Pods past their deadline are
// closed in full regardless of budget. The remaining budget is capped by
// headroom (unless Unlimited) and goes to terminating and noticed pods
// first, earliest deadline first, then to the pods with the fewest connections so they empty
// and can be removed sooner.
func Plan(now time.Time, budget, headroom int, pods []Pod) []Batch {
	ordered := make([]Pod, 0, len(pods))
	batches := make([]Batch, 0, len(pods))

	for _, p := range pods {
		if p.Connections <= 0 {
			continue
		}
		if !p.Deadline.IsZero() && !now.Before(p.Deadline) {
			batches = append(batches, Batch{Pod: p.Name, Close: p.Connections})
			continue
		}
		ordered = append(ordered, p)
	}

	if headroom != Unlimited {
		budget = min(budget, headroom)
	}
	if budget <= 0 {
		return batches
	}

	sort.SliceStable(ordered, func(i, j int) bool {
		a, b := ordered[i], ordered[j]
		if a.urgent() != b.urgent() {
			return a.urgent()
		}
		if a.urgent() && !a.Deadline.Equal(b.Deadline) {
			return a.Deadline.Before(b.Deadline)
		}
		if a.Connections != b.Connections {
			return a.Connections < b.Connections
		}
		return a.Name < b.Name
	})

	for _, p := range ordered {
		if budget == 0 {
			break
		}
		n := min(p.Connections, budget)
		batches = append(batches, Batch{Pod: p.Name, Close: n})
		budget -= n
	}
	return batches
}

// DeletionCost maps a pod's open connections to a value for the
// controller.kubernetes.io/pod-deletion-cost annotation. The ReplicaSet
// controller removes lower-cost pods first, so pods holding fewer sessions
// leave first and fewer clients are moved early in the rollout.
func DeletionCost(connections int) int32 {
	if connections <= 0 {
		return 0
	}
	if connections > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(connections)
}
