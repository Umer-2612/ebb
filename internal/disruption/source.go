// Package disruption turns Node objects into interruption and termination
// notices. Each Source understands one tool's signals (taints, annotations
// or the cordon flag), so support for another tool is one more Source.
package disruption

import (
	"time"

	corev1 "k8s.io/api/core/v1"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
)

// Signal is what a Source found on a node.
type Signal struct {
	// Reason names the signal, for example SpotInterruption.
	Reason string
	// Deadline is when the node goes away, if the signal says. Zero means
	// the caller should assume its notice period.
	Deadline time.Time
}

// Source detects one kind of disruption signal on a Node.
type Source interface {
	// Name is the value users put in spec.nodeDisruption.sources.
	Name() string
	// Detect reports whether the node carries this source's signal.
	Detect(node *corev1.Node) (Signal, bool)
}

// Notice is a node that is going away and when.
type Notice struct {
	Node     string
	Source   string
	Reason   string
	Deadline time.Time
}

// Known returns every built-in source by name.
func Known() map[string]Source {
	return map[string]Source{
		ebbv1alpha1.SourceNodeTerminationHandler: NodeTerminationHandler{},
		ebbv1alpha1.SourceKarpenter:              Karpenter{},
		ebbv1alpha1.SourceCordon:                 Cordon{},
	}
}

// Select returns the built-in sources with the given names, in the order
// given. Unknown names are skipped; the CRD's enum rejects them anyway.
func Select(names []string) []Source {
	known := Known()
	out := make([]Source, 0, len(names))
	for _, n := range names {
		if s, ok := known[n]; ok {
			out = append(out, s)
		}
	}
	return out
}

// Detect runs every source against the node and returns the notice with the
// earliest deadline. Signals without a deadline get seen + noticePeriod,
// where seen is when ebb first noticed the node.
func Detect(node *corev1.Node, sources []Source, seen time.Time, noticePeriod time.Duration) (Notice, bool) {
	var best Notice
	found := false
	for _, src := range sources {
		sig, ok := src.Detect(node)
		if !ok {
			continue
		}
		deadline := sig.Deadline
		if deadline.IsZero() {
			deadline = seen.Add(noticePeriod)
		}
		if !found || deadline.Before(best.Deadline) {
			best = Notice{Node: node.Name, Source: src.Name(), Reason: sig.Reason, Deadline: deadline}
			found = true
		}
	}
	return best, found
}

func findTaint(node *corev1.Node, key string) (corev1.Taint, bool) {
	for _, t := range node.Spec.Taints {
		if t.Key == key {
			return t, true
		}
	}
	return corev1.Taint{}, false
}
