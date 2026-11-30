package controller

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
	"github.com/Umer-2612/ebb/internal/disruption"
	"github.com/Umer-2612/ebb/internal/slo"
)

// node creates a cluster-scoped node named after the test namespace so
// tests sharing the envtest API server do not see each other's nodes.
func (h *harness) node(suffix string, annotations map[string]string, taints ...string) string {
	h.t.Helper()
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: h.ns + "-" + suffix, Annotations: annotations}}
	for _, k := range taints {
		n.Spec.Taints = append(n.Spec.Taints, corev1.Taint{Key: k, Value: "evt-1", Effect: corev1.TaintEffectNoSchedule})
	}
	if err := k8sClient.Create(h.ctx, n); err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), n) })
	return n.Name
}

func (h *harness) getNode(name string) *corev1.Node {
	h.t.Helper()
	var n corev1.Node
	if err := k8sClient.Get(h.ctx, client.ObjectKey{Name: name}, &n); err != nil {
		h.t.Fatal(err)
	}
	return &n
}

// spotHarness has one pod on a node with an NTH spot interruption taint and
// one on a healthy node, both from the current revision.
func spotHarness(t *testing.T, spotConns int, mutate func(*ebbv1alpha1.NodeDisruption)) (*harness, string, string) {
	h := newHarness(t, map[string]int{"on-spot": spotConns, "on-ok": 10})
	spot := h.node("spot", nil, disruption.NTHSpotInterruptionTaint)
	ok := h.node("ok", nil)
	h.replicaSet("v1", 1)
	h.podOn("on-spot", "v1", spot, true, nil)
	h.podOn("on-ok", "v1", ok, true, nil)
	nd := &ebbv1alpha1.NodeDisruption{
		Enabled:             true,
		Sources:             []string{ebbv1alpha1.SourceNodeTerminationHandler, ebbv1alpha1.SourceKarpenter},
		SafetyMargin:        &metav1.Duration{Duration: 15 * time.Second},
		MaxRateDuringNotice: ptr.To[int32](100),
	}
	if mutate != nil {
		mutate(nd)
	}
	h.policy(func(s *ebbv1alpha1.DrainPolicySpec) {
		s.NodeDisruption = nd
		s.DrainDeadline = &metav1.Duration{Duration: 5 * time.Minute}
	})
	return h, spot, ok
}

func TestSpotTaintDrainsPodsOnThatNode(t *testing.T) {
	h, spot, ok := spotHarness(t, 100, nil)
	start := h.clock.Now()

	if res := h.reconcile(); res.RequeueAfter != DefaultTick {
		t.Fatalf("RequeueAfter = %v, want %v while a notice is active", res.RequeueAfter, DefaultTick)
	}
	assertGate(t, h.getPod("on-spot"), corev1.ConditionFalse)
	assertGate(t, h.getPod("on-ok"), corev1.ConditionTrue)
	if got := h.getNode(spot).Annotations[ebbv1alpha1.NoticeSeenAnnotation]; got != start.Format(time.RFC3339) {
		t.Fatalf("notice-seen on spot node = %q", got)
	}
	if _, stamped := h.getNode(ok).Annotations[ebbv1alpha1.NoticeSeenAnnotation]; stamped {
		t.Fatal("healthy node should not be stamped")
	}

	p := h.getPolicy()
	assertCondition(t, p, ebbv1alpha1.ConditionNodeDisruption, metav1.ConditionTrue, ReasonOnSchedule)
	nd := p.Status.NodeDisruption
	if nd == nil || len(nd.Active) != 1 {
		t.Fatalf("NodeDisruption status = %+v", nd)
	}
	got := nd.Active[0]
	if got.Node != spot || got.Reason != "SpotInterruption" || got.Source != ebbv1alpha1.SourceNodeTerminationHandler {
		t.Fatalf("active notice = %+v", got)
	}
	if !got.Deadline.Time.Equal(start.Add(2*time.Minute)) || !got.CutOff.Time.Equal(start.Add(105*time.Second)) {
		t.Fatalf("deadline %v cut-off %v", got.Deadline, got.CutOff)
	}
	// 100 sessions over ~103 s is under the 5/s policy rate.
	if nd.NoticesHandled != 1 || nd.SessionsClosed != 5 || nd.CurrentRate != "5.0" {
		t.Fatalf("counters = handled %d closed %d rate %s", nd.NoticesHandled, nd.SessionsClosed, nd.CurrentRate)
	}
	if h.pods.get("on-ok") != 10 {
		t.Fatal("pod on the healthy node should not be drained")
	}

	// A second step does not count the same node twice.
	h.clock.Step(time.Second)
	h.reconcile()
	if nd := h.getPolicy().Status.NodeDisruption; nd.NoticesHandled != 1 || nd.SessionsClosed != 10 {
		t.Fatalf("after second step: handled %d closed %d", nd.NoticesHandled, nd.SessionsClosed)
	}
}

func TestNoticeEscalatesRateToMeetCutOff(t *testing.T) {
	h, _, _ := spotHarness(t, 1030, nil)
	h.reconcile()

	p := h.getPolicy()
	assertCondition(t, p, ebbv1alpha1.ConditionNodeDisruption, metav1.ConditionTrue, ReasonEscalated)
	// 1030 sessions, 105 s cut-off, aiming 2 s early: 10/s.
	if p.Status.NodeDisruption.CurrentRate != "10.0" || h.pods.get("on-spot") != 1020 {
		t.Fatalf("rate %s, left %d", p.Status.NodeDisruption.CurrentRate, h.pods.get("on-spot"))
	}
}

func TestMissedCutOffFlushesAndIsRecordedOnce(t *testing.T) {
	h, _, _ := spotHarness(t, 1000, func(nd *ebbv1alpha1.NodeDisruption) { nd.MaxRateDuringNotice = ptr.To[int32](0) })
	h.reconcile()
	assertCondition(t, h.getPolicy(), ebbv1alpha1.ConditionNodeDisruption, metav1.ConditionTrue, ReasonDeadlineAtRisk)

	h.clock.Step(105 * time.Second)
	h.reconcile()
	if left := h.pods.get("on-spot"); left != 0 {
		t.Fatalf("%d sessions left after the cut-off", left)
	}
	nd := h.getPolicy().Status.NodeDisruption
	if nd.DeadlinesMissed != 1 || !nd.Active[0].Missed {
		t.Fatalf("missed = %d (%+v)", nd.DeadlinesMissed, nd.Active)
	}

	h.clock.Step(time.Second)
	h.reconcile()
	if got := h.getPolicy().Status.NodeDisruption.DeadlinesMissed; got != 1 {
		t.Fatalf("DeadlinesMissed = %d after another step, want 1", got)
	}
}

func TestKarpenterTimestampSetsDeadline(t *testing.T) {
	h := newHarness(t, map[string]int{"p": 50, "q": 0})
	deadline := h.clock.Now().Add(45 * time.Second)
	n := h.node("k", map[string]string{disruption.KarpenterTerminationAnnotation: deadline.Format(time.RFC3339)}, disruption.KarpenterDisruptedTaint)
	h.replicaSet("v1", 1)
	h.podOn("p", "v1", n, true, nil)
	h.podOn("q", "v1", h.node("ok", nil), true, nil)
	h.policy(func(s *ebbv1alpha1.DrainPolicySpec) {
		s.NodeDisruption = &ebbv1alpha1.NodeDisruption{Enabled: true, SafetyMargin: &metav1.Duration{Duration: 5 * time.Second}}
	})
	h.reconcile()

	got := h.getPolicy().Status.NodeDisruption.Active[0]
	if got.Source != ebbv1alpha1.SourceKarpenter || !got.Deadline.Time.Equal(deadline) {
		t.Fatalf("active notice = %+v", got)
	}
}

func TestNoticeIgnoredWhenDisabled(t *testing.T) {
	h := newHarness(t, map[string]int{"p": 50})
	n := h.node("spot", nil, disruption.NTHSpotInterruptionTaint)
	h.replicaSet("v1", 1)
	h.podOn("p", "v1", n, true, nil)
	h.policy(nil)

	if res := h.reconcile(); res.RequeueAfter != 0 {
		t.Fatalf("RequeueAfter = %v, want 0", res.RequeueAfter)
	}
	assertGate(t, h.getPod("p"), corev1.ConditionTrue)
	p := h.getPolicy()
	if p.Status.NodeDisruption != nil || meta.FindStatusCondition(p.Status.Conditions, ebbv1alpha1.ConditionNodeDisruption) != nil {
		t.Fatalf("disabled policy reported node disruption: %+v", p.Status)
	}
	if _, stamped := h.getNode(n).Annotations[ebbv1alpha1.NoticeSeenAnnotation]; stamped {
		t.Fatal("disabled policy should not annotate nodes")
	}
}

func TestClearedNoticeReturnsPodToService(t *testing.T) {
	h, spot, _ := spotHarness(t, 100, nil)
	h.reconcile()
	assertGate(t, h.getPod("on-spot"), corev1.ConditionFalse)

	node := h.getNode(spot)
	cleared := node.DeepCopy()
	cleared.Spec.Taints = nil
	if err := k8sClient.Patch(h.ctx, cleared, client.MergeFrom(node)); err != nil {
		t.Fatal(err)
	}
	h.clock.Step(time.Second)
	if res := h.reconcile(); res.RequeueAfter != 0 {
		t.Fatalf("RequeueAfter = %v after the notice cleared, want 0", res.RequeueAfter)
	}
	pod := h.getPod("on-spot")
	assertGate(t, pod, corev1.ConditionTrue)
	if _, ok := drainStarted(pod); ok {
		t.Fatal("drain-started should be cleared once the notice is gone")
	}
	if _, stamped := h.getNode(spot).Annotations[ebbv1alpha1.NoticeSeenAnnotation]; stamped {
		t.Fatal("notice-seen should be cleared once the taint is gone")
	}
	p := h.getPolicy()
	assertCondition(t, p, ebbv1alpha1.ConditionNodeDisruption, metav1.ConditionFalse, ReasonNoNotices)
	if len(p.Status.NodeDisruption.Active) != 0 || p.Status.NodeDisruption.NoticesHandled != 1 {
		t.Fatalf("status = %+v", p.Status.NodeDisruption)
	}
}

func TestSLOPauseDoesNotHoldNoticedNodes(t *testing.T) {
	h, _, _ := spotHarness(t, 100, nil)
	h.r.NewChecker = func(*ebbv1alpha1.SLOGuard) (slo.Checker, error) {
		return fakeChecker{result: slo.Result{Breached: true, Value: 1, Threshold: 0.5}}, nil
	}
	p := h.getPolicy()
	p.Spec.SLO = &ebbv1alpha1.SLOGuard{PrometheusURL: "http://prom", Query: "up", Threshold: "0.5"}
	if err := k8sClient.Update(h.ctx, p); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	assertCondition(t, h.getPolicy(), ebbv1alpha1.ConditionPaused, metav1.ConditionTrue, ReasonSLOBreached)
	if h.pods.get("on-spot") != 95 {
		t.Fatalf("noticed pod has %d sessions, want 95 after one paced batch", h.pods.get("on-spot"))
	}
}

func TestPoliciesForNodeOnlyEnqueuesEnabledPolicies(t *testing.T) {
	h, _, _ := spotHarness(t, 1, nil)
	other := &ebbv1alpha1.DrainPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "off", Namespace: h.ns},
		Spec:       ebbv1alpha1.DrainPolicySpec{Selector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}}},
	}
	if err := k8sClient.Create(h.ctx, other); err != nil {
		t.Fatal(err)
	}
	reqs := h.r.policiesForNode(h.ctx, &corev1.Node{})
	found := false
	for _, r := range reqs {
		if r.Namespace == h.ns && r.Name == "off" {
			t.Fatal("disabled policy enqueued")
		}
		if r.Namespace == h.ns && r.Name == "chat" {
			found = true
		}
	}
	if !found {
		t.Fatalf("enabled policy not enqueued: %v", reqs)
	}
}

func TestNodeSignalChangedIgnoresHeartbeats(t *testing.T) {
	base := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n"}}
	heartbeat := base.DeepCopy()
	heartbeat.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	tainted := base.DeepCopy()
	tainted.Spec.Taints = []corev1.Taint{{Key: disruption.NTHSpotInterruptionTaint, Effect: corev1.TaintEffectNoSchedule}}
	cordoned := base.DeepCopy()
	cordoned.Spec.Unschedulable = true
	annotated := base.DeepCopy()
	annotated.Annotations = map[string]string{disruption.KarpenterTerminationAnnotation: "x"}

	for name, tc := range map[string]struct {
		next *corev1.Node
		want bool
	}{
		"heartbeat": {heartbeat, false}, "taint": {tainted, true}, "cordon": {cordoned, true}, "annotation": {annotated, true},
	} {
		if got := nodeSignalChanged.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: tc.next}); got != tc.want {
			t.Errorf("%s: Update() = %v, want %v", name, got, tc.want)
		}
	}
}
