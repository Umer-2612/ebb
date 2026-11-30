package disruption

import (
	"time"

	corev1 "k8s.io/api/core/v1"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
)

// Taint keys from aws-node-termination-handler (pkg/node/node.go). NTH adds
// them when it runs with taintNode enabled, with the event ID as the value.
// The rebalance-recommendation taint is left out on purpose: it says the
// instance is at higher risk, not that it is going away.
const (
	NTHSpotInterruptionTaint     = "aws-node-termination-handler/spot-itn"
	NTHScheduledMaintenanceTaint = "aws-node-termination-handler/scheduled-maintenance"
	NTHASGLifecycleTaint         = "aws-node-termination-handler/asg-lifecycle-termination"
)

// Karpenter v1 keys (pkg/apis/v1). The termination controller adds the
// disrupted taint before it evicts pods. The termination timestamp is the
// RFC3339 time by which the node must finish draining, derived from the
// NodeClaim's terminationGracePeriod.
const (
	KarpenterDisruptedTaint        = "karpenter.sh/disrupted"
	KarpenterTerminationAnnotation = "karpenter.sh/nodeclaim-termination-timestamp"
)

// NodeTerminationHandler reads the taints aws-node-termination-handler adds.
// None of them carry a deadline, so the policy's notice period applies.
type NodeTerminationHandler struct{}

// Name implements Source.
func (NodeTerminationHandler) Name() string { return ebbv1alpha1.SourceNodeTerminationHandler }

// Detect implements Source.
func (NodeTerminationHandler) Detect(node *corev1.Node) (Signal, bool) {
	for _, t := range []struct{ key, reason string }{
		{NTHSpotInterruptionTaint, "SpotInterruption"},
		{NTHASGLifecycleTaint, "ASGLifecycle"},
		{NTHScheduledMaintenanceTaint, "ScheduledEvent"},
	} {
		if _, ok := findTaint(node, t.key); ok {
			return Signal{Reason: t.reason}, true
		}
	}
	return Signal{}, false
}

// Karpenter reads Karpenter's disrupted taint. When the node also carries
// the termination timestamp annotation, that is the deadline.
type Karpenter struct{}

// Name implements Source.
func (Karpenter) Name() string { return ebbv1alpha1.SourceKarpenter }

// Detect implements Source.
func (Karpenter) Detect(node *corev1.Node) (Signal, bool) {
	if _, ok := findTaint(node, KarpenterDisruptedTaint); !ok {
		return Signal{}, false
	}
	sig := Signal{Reason: "KarpenterDisrupted"}
	if raw, ok := node.Annotations[KarpenterTerminationAnnotation]; ok {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			sig.Deadline = t
		}
	}
	return sig, true
}

// Cordon treats any cordoned node as going away. kubectl drain, NTH and
// Karpenter all cordon first, so this also covers tools ebb does not know.
type Cordon struct{}

// Name implements Source.
func (Cordon) Name() string { return ebbv1alpha1.SourceCordon }

// Detect implements Source.
func (Cordon) Detect(node *corev1.Node) (Signal, bool) {
	if node.Spec.Unschedulable {
		return Signal{Reason: "Cordoned"}, true
	}
	return Signal{}, false
}
