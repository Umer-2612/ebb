package controller

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
	"github.com/Umer-2612/ebb/internal/slo"
)

var k8sClient client.Client

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		fmt.Println("KUBEBUILDER_ASSETS not set, skipping envtest suite (run `make test`)")
		os.Exit(0)
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		fmt.Println("start envtest:", err)
		os.Exit(1)
	}

	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = ebbv1alpha1.AddToScheme(scheme)
	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		fmt.Println("create client:", err)
		_ = env.Stop()
		os.Exit(1)
	}

	code := m.Run()
	_ = env.Stop()
	os.Exit(code)
}

// fakePods stands in for the SDK endpoints on each pod.
type fakePods struct {
	mu     sync.Mutex
	conns  map[string]int
	drains []string // pod names in call order
	fail   map[string]bool
}

func newFakePods(conns map[string]int) *fakePods {
	return &fakePods{conns: conns, fail: map[string]bool{}}
}

func (f *fakePods) Connections(_ context.Context, pod *corev1.Pod, _ ebbv1alpha1.DrainEndpoint) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail[pod.Name] {
		return 0, fmt.Errorf("pod %s unreachable", pod.Name)
	}
	return f.conns[pod.Name], nil
}

func (f *fakePods) Drain(_ context.Context, pod *corev1.Pod, _ ebbv1alpha1.DrainEndpoint, n int) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	closed := min(n, f.conns[pod.Name])
	f.conns[pod.Name] -= closed
	f.drains = append(f.drains, fmt.Sprintf("%s:%d", pod.Name, closed))
	return closed, nil
}

func (f *fakePods) get(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.conns[name]
}

type fakeChecker struct {
	result slo.Result
	err    error
}

func (c fakeChecker) Check(context.Context) (slo.Result, error) { return c.result, c.err }

// harness wires a reconciler with a fake clock and fake pods into a fresh
// namespace on the envtest API server.
type harness struct {
	t     *testing.T
	ctx   context.Context
	ns    string
	clock *clocktesting.FakeClock
	pods  *fakePods
	r     *DrainPolicyReconciler
}

var nsCounter int

func newHarness(t *testing.T, conns map[string]int) *harness {
	t.Helper()
	ctx := context.Background()
	nsCounter++
	ns := fmt.Sprintf("ebb-test-%d", nsCounter)
	if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	clk := clocktesting.NewFakeClock(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC))
	pods := newFakePods(conns)
	return &harness{
		t: t, ctx: ctx, ns: ns, clock: clk, pods: pods,
		r: &DrainPolicyReconciler{
			Client:     k8sClient,
			Pods:       pods,
			Clock:      clk,
			Rand:       func() float64 { return 0.5 },
			NewChecker: func(*ebbv1alpha1.SLOGuard) (slo.Checker, error) { return fakeChecker{}, nil },
		},
	}
}

func (h *harness) replicaSet(hash string, revision int) {
	h.t.Helper()
	labels := map[string]string{"app": "chat", podTemplateHashKey: hash}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "chat-" + hash, Namespace: h.ns, Labels: labels,
			Annotations: map[string]string{revisionAnnotation: fmt.Sprint(revision)},
		},
		Spec: appsv1.ReplicaSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "chat"}}},
			},
		},
	}
	if err := k8sClient.Create(h.ctx, rs); err != nil {
		h.t.Fatal(err)
	}
}

// pod creates a pod bound to a fake node (so deletes are graceful) and sets
// its PodReady condition.
func (h *harness) pod(name, hash string, ready bool, annotations map[string]string) {
	h.t.Helper()
	h.podOn(name, hash, "node-1", ready, annotations)
}

// podOn is pod with a chosen node name.
func (h *harness) podOn(name, hash, node string, ready bool, annotations map[string]string) {
	h.t.Helper()
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: h.ns, Annotations: annotations,
			Labels: map[string]string{"app": "chat", podTemplateHashKey: hash},
		},
		Spec: corev1.PodSpec{
			NodeName:       node,
			Containers:     []corev1.Container{{Name: "app", Image: "chat"}},
			ReadinessGates: []corev1.PodReadinessGate{{ConditionType: ebbv1alpha1.ReadinessGate}},
		},
	}
	if err := k8sClient.Create(h.ctx, p); err != nil {
		h.t.Fatal(err)
	}
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	p.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		PodIP: "10.0.0.1",
		Conditions: []corev1.PodCondition{{
			Type: corev1.PodReady, Status: status, LastTransitionTime: metav1.Now(),
		}},
	}
	if err := k8sClient.Status().Update(h.ctx, p); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) policy(mutate func(*ebbv1alpha1.DrainPolicySpec)) {
	h.t.Helper()
	spec := ebbv1alpha1.DrainPolicySpec{
		Selector:             metav1.LabelSelector{MatchLabels: map[string]string{"app": "chat"}},
		ConnectionsPerSecond: 5,
		JitterPercent:        0,
		DrainDeadline:        &metav1.Duration{Duration: time.Minute},
	}
	if mutate != nil {
		mutate(&spec)
	}
	p := &ebbv1alpha1.DrainPolicy{ObjectMeta: metav1.ObjectMeta{Name: "chat", Namespace: h.ns}, Spec: spec}
	if err := k8sClient.Create(h.ctx, p); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) reconcile() ctrl.Result {
	h.t.Helper()
	res, err := h.r.Reconcile(h.ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: h.ns, Name: "chat"}})
	if err != nil {
		h.t.Fatalf("Reconcile: %v", err)
	}
	return res
}

func (h *harness) getPod(name string) *corev1.Pod {
	h.t.Helper()
	var p corev1.Pod
	if err := k8sClient.Get(h.ctx, types.NamespacedName{Namespace: h.ns, Name: name}, &p); err != nil {
		h.t.Fatal(err)
	}
	return &p
}

func (h *harness) getPolicy() *ebbv1alpha1.DrainPolicy {
	h.t.Helper()
	var p ebbv1alpha1.DrainPolicy
	if err := k8sClient.Get(h.ctx, types.NamespacedName{Namespace: h.ns, Name: "chat"}, &p); err != nil {
		h.t.Fatal(err)
	}
	return &p
}
