package controller

import (
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
	"github.com/Umer-2612/ebb/internal/slo"
)

func assertGate(t *testing.T, pod *corev1.Pod, want corev1.ConditionStatus) {
	t.Helper()
	got, ok := gateStatus(pod)
	if !ok || got != want {
		t.Fatalf("pod %s gate = %q (present %v), want %q", pod.Name, got, ok, want)
	}
}

func assertCondition(t *testing.T, p *ebbv1alpha1.DrainPolicy, typ string, status metav1.ConditionStatus, reason string) {
	t.Helper()
	c := meta.FindStatusCondition(p.Status.Conditions, typ)
	if c == nil {
		t.Fatalf("condition %s missing", typ)
	}
	if c.Status != status || c.Reason != reason {
		t.Fatalf("condition %s = %s/%s, want %s/%s (%s)", typ, c.Status, c.Reason, status, reason, c.Message)
	}
}

func rolloutHarness(t *testing.T, newReady bool, conns map[string]int) *harness {
	h := newHarness(t, conns)
	h.replicaSet("old", 1)
	h.replicaSet("new", 2)
	h.pod("old-a", "old", true, nil)
	h.pod("old-b", "old", true, nil)
	h.pod("new-a", "new", newReady, nil)
	return h
}

func TestIdlePolicyOpensGateOnCurrentPods(t *testing.T) {
	h := newHarness(t, map[string]int{"p": 4})
	h.replicaSet("v1", 1)
	h.pod("p", "v1", true, nil)
	h.policy(nil)

	if res := h.reconcile(); res.RequeueAfter != 0 {
		t.Fatalf("idle policy should not requeue, got %v", res.RequeueAfter)
	}
	assertGate(t, h.getPod("p"), corev1.ConditionTrue)
	p := h.getPolicy()
	assertCondition(t, p, ebbv1alpha1.ConditionReady, metav1.ConditionTrue, ReasonReconciled)
	assertCondition(t, p, ebbv1alpha1.ConditionDraining, metav1.ConditionFalse, ReasonIdle)
	assertCondition(t, p, ebbv1alpha1.ConditionPaused, metav1.ConditionFalse, ReasonNotPaused)
}

func TestOldPodsKeepServingUntilANewPodIsReady(t *testing.T) {
	h := rolloutHarness(t, false, map[string]int{"old-a": 3, "old-b": 3})
	h.policy(nil)

	if res := h.reconcile(); res.RequeueAfter != DefaultTick {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, DefaultTick)
	}
	for _, name := range []string{"old-a", "old-b"} {
		if _, ok := gateStatus(h.getPod(name)); ok {
			t.Fatalf("%s gate should be untouched while no new pod is ready", name)
		}
	}
	assertGate(t, h.getPod("new-a"), corev1.ConditionTrue)
	assertCondition(t, h.getPolicy(), ebbv1alpha1.ConditionDraining, metav1.ConditionFalse, ReasonWaitingForNewPods)
	if len(h.pods.drains) != 0 {
		t.Fatalf("nothing should be drained yet, got %v", h.pods.drains)
	}
}

func TestRolloutFlipsGateAndOrdersDeletion(t *testing.T) {
	h := rolloutHarness(t, true, map[string]int{"old-a": 10, "old-b": 3, "new-a": 0})
	h.policy(nil)
	h.reconcile()

	a, b := h.getPod("old-a"), h.getPod("old-b")
	assertGate(t, a, corev1.ConditionFalse)
	assertGate(t, b, corev1.ConditionFalse)
	if _, ok := drainStarted(a); !ok {
		t.Fatal("old-a missing drain-started annotation")
	}
	// Costs are read before this tick's batch, so they reflect 10 and 3.
	if got := a.Annotations[ebbv1alpha1.PodDeletionCostAnnotation]; got != "10" {
		t.Fatalf("old-a deletion cost = %q, want 10", got)
	}
	if got := b.Annotations[ebbv1alpha1.PodDeletionCostAnnotation]; got != "3" {
		t.Fatalf("old-b deletion cost = %q, want 3", got)
	}
	// Budget of 5: the smaller pod is emptied first, then 2 from the other.
	if h.pods.get("old-b") != 0 || h.pods.get("old-a") != 8 {
		t.Fatalf("after one tick old-a=%d old-b=%d, want 8 and 0", h.pods.get("old-a"), h.pods.get("old-b"))
	}

	p := h.getPolicy()
	assertCondition(t, p, ebbv1alpha1.ConditionDraining, metav1.ConditionTrue, ReasonDraining)
	if p.Status.ClosedConnections != 5 || p.Status.DrainingPods != 2 || p.Status.RemainingConnections != 13 {
		t.Fatalf("status = %+v", p.Status)
	}
	if p.Status.LastBatchTime == nil {
		t.Fatal("LastBatchTime not set")
	}
}

func TestDrainIsPacedByTheClock(t *testing.T) {
	h := rolloutHarness(t, true, map[string]int{"old-a": 20, "old-b": 20})
	h.policy(nil)

	h.reconcile() // first window: 5
	h.reconcile() // no time passed: 0
	h.clock.Step(time.Second)
	h.reconcile() // 5 more
	h.clock.Step(500 * time.Millisecond)
	h.reconcile() // 2.5 -> 2

	if got := h.getPolicy().Status.ClosedConnections; got != 12 {
		t.Fatalf("closed %d, want 12", got)
	}
}

func TestSLOBreachPausesDraining(t *testing.T) {
	tests := []struct {
		name    string
		checker fakeChecker
		factErr error
		reason  string
	}{
		{"breach", fakeChecker{result: slo.Result{Value: 0.2, Threshold: 0.05, Breached: true}}, nil, ReasonSLOBreached},
		{"query error", fakeChecker{err: errors.New("prometheus down")}, nil, ReasonSLOQueryFailed},
		{"bad guard", fakeChecker{}, errors.New("bad threshold"), ReasonSLOQueryFailed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := rolloutHarness(t, true, map[string]int{"old-a": 10, "old-b": 10})
			h.r.NewChecker = func(*ebbv1alpha1.SLOGuard) (slo.Checker, error) { return tt.checker, tt.factErr }
			h.policy(func(s *ebbv1alpha1.DrainPolicySpec) {
				s.SLO = &ebbv1alpha1.SLOGuard{PrometheusURL: "http://prom:9090", Query: "x", Threshold: "0.05"}
			})
			h.reconcile()

			assertCondition(t, h.getPolicy(), ebbv1alpha1.ConditionPaused, metav1.ConditionTrue, tt.reason)
			if h.pods.get("old-a")+h.pods.get("old-b") != 20 {
				t.Fatalf("sessions closed while paused: %v", h.pods.drains)
			}
		})
	}
}

func TestTerminatingPodsGoFirstAndDeadlineForcesClose(t *testing.T) {
	h := rolloutHarness(t, true, map[string]int{"old-a": 4, "old-b": 50})
	h.policy(nil)

	// old-b has more sessions but is already being deleted.
	if err := k8sClient.Delete(h.ctx, h.getPod("old-b")); err != nil {
		t.Fatal(err)
	}
	if h.getPod("old-b").DeletionTimestamp == nil {
		t.Fatal("expected old-b to stay in Terminating")
	}
	h.reconcile()
	if h.pods.drains[0] != "old-b:5" {
		t.Fatalf("first batch = %v, want old-b:5", h.pods.drains)
	}

	h.clock.Step(2 * time.Minute) // past the one-minute deadline
	h.reconcile()
	if h.pods.get("old-b") != 0 || h.pods.get("old-a") != 0 {
		t.Fatalf("deadline should close everything, left old-a=%d old-b=%d", h.pods.get("old-a"), h.pods.get("old-b"))
	}
}

func TestMaxSessionsPerNewPodCapsBatches(t *testing.T) {
	h := rolloutHarness(t, true, map[string]int{"old-a": 10, "old-b": 10, "new-a": 8})
	h.policy(func(s *ebbv1alpha1.DrainPolicySpec) { s.MaxSessionsPerNewPod = 10 })
	h.reconcile()

	if got := h.getPolicy().Status.ClosedConnections; got != 2 {
		t.Fatalf("closed %d, want 2 (new pod has room for 2)", got)
	}
}

func TestUnreachablePodIsSkipped(t *testing.T) {
	h := rolloutHarness(t, true, map[string]int{"old-a": 10, "old-b": 10})
	h.pods.fail["old-a"] = true
	h.policy(nil)
	h.reconcile()

	if h.pods.get("old-b") != 5 {
		t.Fatalf("old-b = %d, want 5", h.pods.get("old-b"))
	}
	if got := h.getPolicy().Status.DrainingPods; got != 1 {
		t.Fatalf("DrainingPods = %d, want 1", got)
	}
}

func TestRollbackReopensGate(t *testing.T) {
	h := newHarness(t, map[string]int{"p": 1})
	h.replicaSet("v1", 3)
	h.pod("p", "v1", true, map[string]string{ebbv1alpha1.DrainStartedAnnotation: "2026-01-01T11:00:00Z"})
	pod := h.getPod("p")
	if err := k8sClient.Status().Patch(h.ctx, withGate(pod, corev1.ConditionFalse, "Draining", h.clock.Now()), client.StrategicMergeFrom(pod)); err != nil {
		t.Fatal(err)
	}
	h.policy(nil)
	h.reconcile()

	pod = h.getPod("p")
	assertGate(t, pod, corev1.ConditionTrue)
	if _, ok := pod.Annotations[ebbv1alpha1.DrainStartedAnnotation]; ok {
		t.Fatal("drain-started annotation should be cleared on a current pod")
	}
}

func TestEmptySelectorIsRejected(t *testing.T) {
	h := newHarness(t, nil)
	h.policy(func(s *ebbv1alpha1.DrainPolicySpec) { s.Selector = metav1.LabelSelector{} })
	h.reconcile()
	assertCondition(t, h.getPolicy(), ebbv1alpha1.ConditionReady, metav1.ConditionFalse, ReasonInvalidSelector)
}

func TestMissingPolicyIsIgnored(t *testing.T) {
	h := newHarness(t, nil)
	h.reconcile() // no policy created; must not error
}

func TestPoliciesForPodMatchesSelector(t *testing.T) {
	h := newHarness(t, nil)
	h.policy(nil)
	match := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: h.ns, Labels: map[string]string{"app": "chat"}}}
	other := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: h.ns, Labels: map[string]string{"app": "web"}}}

	if got := h.r.policiesForPod(h.ctx, match); len(got) != 1 || got[0].Name != "chat" {
		t.Fatalf("policiesForPod(match) = %v", got)
	}
	if got := h.r.policiesForPod(h.ctx, other); len(got) != 0 {
		t.Fatalf("policiesForPod(other) = %v", got)
	}
}

func TestCRDDefaultsAreApplied(t *testing.T) {
	h := newHarness(t, nil)
	p := &ebbv1alpha1.DrainPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "defaults", Namespace: h.ns},
		Spec: ebbv1alpha1.DrainPolicySpec{
			Selector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}},
		},
	}
	if err := k8sClient.Create(h.ctx, p); err != nil {
		t.Fatal(err)
	}
	s := p.Spec
	if s.ConnectionsPerSecond != 50 || s.JitterPercent != 20 || s.DrainDeadline == nil || s.DrainDeadline.Duration != 5*time.Minute ||
		s.Endpoint.Port != 9901 || s.Endpoint.Path != "/ebb" {
		t.Fatalf("defaults not applied: %+v", s)
	}
}

func TestCRDValidationRejectsBadThreshold(t *testing.T) {
	h := newHarness(t, nil)
	p := &ebbv1alpha1.DrainPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "bad", Namespace: h.ns},
		Spec: ebbv1alpha1.DrainPolicySpec{
			Selector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}},
			SLO:      &ebbv1alpha1.SLOGuard{PrometheusURL: "http://p", Query: "up", Threshold: "lots"},
		},
	}
	if err := k8sClient.Create(h.ctx, p); err == nil {
		t.Fatal("expected validation error for non-numeric threshold")
	}
}

func TestClosedCountSurvivesStaleReads(t *testing.T) {
	h := rolloutHarness(t, true, map[string]int{"old-a": 20, "old-b": 20})
	h.policy(nil)
	stale := h.getPolicy() // read before the first batch is recorded

	h.reconcile() // closes 5 and records them
	if err := h.r.writeStatus(h.ctx, stale, stepResult{drainingPods: 2, closed: 3}); err != nil {
		t.Fatal(err)
	}
	if got := h.getPolicy().Status.ClosedConnections; got != 8 {
		t.Fatalf("ClosedConnections = %d, want 8 (5 + 3); a stale read dropped an increment", got)
	}
}
