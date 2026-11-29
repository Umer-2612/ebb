package controller

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
)

func podAt(t *testing.T, rawURL string) (*corev1.Pod, ebbv1alpha1.DrainEndpoint) {
	t.Helper()
	host, port, err := net.SplitHostPort(rawURL[len("http://"):])
	if err != nil {
		t.Fatal(err)
	}
	p, _ := strconv.Atoi(port)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p"}, Status: corev1.PodStatus{PodIP: host}}
	return pod, ebbv1alpha1.DrainEndpoint{Port: int32(p), Path: "/ebb/"}
}

func TestHTTPPodClient(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ebb/status", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"connections":7,"draining":false}`))
	})
	mux.HandleFunc("POST /ebb/drain", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"closed":` + r.URL.Query().Get("count") + `}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	pod, ep := podAt(t, srv.URL)
	c := NewHTTPPodClient()
	ctx := context.Background()

	n, err := c.Connections(ctx, pod, ep)
	if err != nil || n != 7 {
		t.Fatalf("Connections() = %d, %v", n, err)
	}
	closed, err := c.Drain(ctx, pod, ep, 3)
	if err != nil || closed != 3 {
		t.Fatalf("Drain() = %d, %v", closed, err)
	}
}

func TestHTTPPodClientErrors(t *testing.T) {
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ebb/status" {
			_, _ = w.Write([]byte(`not json`))
			return
		}
		http.Error(w, "nope", http.StatusInternalServerError)
	}))
	defer bad.Close()
	pod, ep := podAt(t, bad.URL)
	c := NewHTTPPodClient()
	ctx := context.Background()

	if _, err := c.Connections(ctx, pod, ep); err == nil {
		t.Fatal("expected decode error")
	}
	if _, err := c.Drain(ctx, pod, ep, 1); err == nil {
		t.Fatal("expected status error")
	}
	if _, err := c.Connections(ctx, &corev1.Pod{}, ep); err == nil {
		t.Fatal("expected error for pod without IP")
	}

	closedPod, closedEp := podAt(t, bad.URL)
	bad.Close()
	if _, err := c.Connections(ctx, closedPod, closedEp); err == nil {
		t.Fatal("expected connection error")
	}
}

func TestEndpointURLDefaults(t *testing.T) {
	pod := &corev1.Pod{Status: corev1.PodStatus{PodIP: "fd00::1"}}
	got, err := endpointURL(pod, ebbv1alpha1.DrainEndpoint{})
	if err != nil || got != "http://[fd00::1]:9901/ebb" {
		t.Fatalf("endpointURL() = %q, %v", got, err)
	}
}

func TestCurrentHash(t *testing.T) {
	rs := func(hash, rev string) appsv1.ReplicaSet {
		return appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
			Labels:      map[string]string{podTemplateHashKey: hash},
			Annotations: map[string]string{revisionAnnotation: rev},
		}}
	}
	tests := []struct {
		name string
		in   []appsv1.ReplicaSet
		want string
	}{
		{"none", nil, ""},
		{"highest revision wins", []appsv1.ReplicaSet{rs("a", "2"), rs("b", "10"), rs("c", "3")}, "b"},
		{"bad revision ignored", []appsv1.ReplicaSet{rs("a", "x"), rs("b", "1")}, "b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := currentHash(tt.in); got != tt.want {
				t.Fatalf("currentHash() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSplitPods(t *testing.T) {
	pod := func(name, hash string, phase corev1.PodPhase) corev1.Pod {
		return corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{podTemplateHashKey: hash}},
			Status:     corev1.PodStatus{Phase: phase},
		}
	}
	pods := []corev1.Pod{
		pod("cur", "new", corev1.PodRunning),
		pod("old", "old", corev1.PodRunning),
		pod("done", "old", corev1.PodSucceeded),
		pod("failed", "new", corev1.PodFailed),
	}
	set := splitPods(pods, "new")
	if len(set.current) != 1 || set.current[0].Name != "cur" || len(set.old) != 1 || set.old[0].Name != "old" {
		t.Fatalf("splitPods() = %+v", set)
	}
	if all := splitPods(pods, ""); len(all.current) != 2 || len(all.old) != 0 {
		t.Fatalf("unknown hash should treat every live pod as current, got %+v", all)
	}
}

func TestDrainStartedRejectsGarbage(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{ebbv1alpha1.DrainStartedAnnotation: "yesterday"}}}
	if _, ok := drainStarted(pod); ok {
		t.Fatal("unparsable annotation should be treated as missing")
	}
}

func TestPrometheusCheckerFactory(t *testing.T) {
	if _, err := PrometheusCheckerFactory(&ebbv1alpha1.SLOGuard{PrometheusURL: "http://p:9090", Query: "up", Threshold: "x"}); err == nil {
		t.Fatal("expected threshold parse error")
	}
	if _, err := PrometheusCheckerFactory(&ebbv1alpha1.SLOGuard{PrometheusURL: "http://p:9090", Query: "up", Threshold: "0.5"}); err != nil {
		t.Fatal(err)
	}
}
