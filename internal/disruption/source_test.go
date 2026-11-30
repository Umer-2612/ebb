package disruption

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
)

func node(name string, unschedulable bool, annotations map[string]string, taints ...string) *corev1.Node {
	n := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: annotations},
		Spec:       corev1.NodeSpec{Unschedulable: unschedulable},
	}
	for _, k := range taints {
		n.Spec.Taints = append(n.Spec.Taints, corev1.Taint{Key: k, Value: "evt-1", Effect: corev1.TaintEffectNoSchedule})
	}
	return n
}

func TestDetect(t *testing.T) {
	seen := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	period := 2 * time.Minute
	all := Select([]string{ebbv1alpha1.SourceNodeTerminationHandler, ebbv1alpha1.SourceKarpenter, ebbv1alpha1.SourceCordon})
	noCordon := Select([]string{ebbv1alpha1.SourceNodeTerminationHandler, ebbv1alpha1.SourceKarpenter})

	tests := []struct {
		name    string
		node    *corev1.Node
		sources []Source
		want    Notice
		found   bool
	}{
		{
			name: "healthy node", node: node("a", false, nil), sources: all,
		},
		{
			name: "NTH spot interruption uses the notice period", sources: all,
			node: node("a", true, nil, NTHSpotInterruptionTaint),
			// Cordon has the same deadline; the first source in order wins a tie.
			want:  Notice{Node: "a", Source: ebbv1alpha1.SourceNodeTerminationHandler, Reason: "SpotInterruption", Deadline: seen.Add(period)},
			found: true,
		},
		{
			name: "NTH scheduled maintenance", sources: noCordon,
			node:  node("a", false, nil, NTHScheduledMaintenanceTaint),
			want:  Notice{Node: "a", Source: ebbv1alpha1.SourceNodeTerminationHandler, Reason: "ScheduledEvent", Deadline: seen.Add(period)},
			found: true,
		},
		{
			name: "NTH ASG lifecycle", sources: noCordon,
			node:  node("a", false, nil, NTHASGLifecycleTaint),
			want:  Notice{Node: "a", Source: ebbv1alpha1.SourceNodeTerminationHandler, Reason: "ASGLifecycle", Deadline: seen.Add(period)},
			found: true,
		},
		{
			name: "rebalance recommendation is not a notice", sources: noCordon,
			node: node("a", false, nil, "aws-node-termination-handler/rebalance-recommendation"),
		},
		{
			name: "Karpenter termination timestamp sets the deadline", sources: all,
			node: node("a", true, map[string]string{KarpenterTerminationAnnotation: "2026-01-01T12:00:45Z"}, KarpenterDisruptedTaint),
			// Earlier than the cordon's seen+2m, so Karpenter wins.
			want:  Notice{Node: "a", Source: ebbv1alpha1.SourceKarpenter, Reason: "KarpenterDisrupted", Deadline: seen.Add(45 * time.Second)},
			found: true,
		},
		{
			name: "Karpenter with a bad timestamp falls back to the notice period", sources: noCordon,
			node:  node("a", false, map[string]string{KarpenterTerminationAnnotation: "soon"}, KarpenterDisruptedTaint),
			want:  Notice{Node: "a", Source: ebbv1alpha1.SourceKarpenter, Reason: "KarpenterDisrupted", Deadline: seen.Add(period)},
			found: true,
		},
		{
			name: "cordon ignored unless selected", sources: noCordon,
			node: node("a", true, nil),
		},
		{
			name: "cordon when selected", sources: all,
			node:  node("a", true, nil),
			want:  Notice{Node: "a", Source: ebbv1alpha1.SourceCordon, Reason: "Cordoned", Deadline: seen.Add(period)},
			found: true,
		},
		{
			name: "no sources", sources: nil,
			node: node("a", true, nil, NTHSpotInterruptionTaint),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, found := Detect(tt.node, tt.sources, seen, period)
			if found != tt.found {
				t.Fatalf("found = %v, want %v", found, tt.found)
			}
			if got != tt.want {
				t.Fatalf("Detect() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestSelectSkipsUnknownNames(t *testing.T) {
	got := Select([]string{"karpenter", "made-up", "cordon"})
	if len(got) != 2 || got[0].Name() != "karpenter" || got[1].Name() != "cordon" {
		t.Fatalf("Select() = %v", got)
	}
}
