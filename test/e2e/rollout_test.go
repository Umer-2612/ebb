//go:build e2e

package e2e

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/klient/wait/conditions"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
)

const (
	chatURL     = "ws://localhost:30080/ws"
	clientCount = 200
	namespace   = "default"
)

// fleet keeps clientCount sessions open and reconnects each one when it closes.
type fleet struct {
	mu        sync.Mutex
	codes     map[websocket.StatusCode]int
	open      int
	reconnect int
	wg        sync.WaitGroup
}

func (f *fleet) run(ctx context.Context) {
	for range clientCount {
		f.wg.Go(func() { f.client(ctx) })
	}
}

func (f *fleet) client(ctx context.Context) {
	first := true
	for ctx.Err() == nil {
		dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		c, _, err := websocket.Dial(dialCtx, chatURL, nil)
		cancel()
		if err != nil {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		f.mu.Lock()
		f.open++
		if !first {
			f.reconnect++
		}
		f.mu.Unlock()
		first = false

		var readErr error
		for readErr == nil {
			_, _, readErr = c.Read(ctx)
		}
		f.mu.Lock()
		f.open--
		if ctx.Err() == nil {
			f.codes[websocket.CloseStatus(readErr)]++
		}
		f.mu.Unlock()
		_ = c.CloseNow()
	}
}

func (f *fleet) snapshot() (open, reconnects int, codes map[websocket.StatusCode]int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[websocket.StatusCode]int, len(f.codes))
	for k, v := range f.codes {
		out[k] = v
	}
	return f.open, f.reconnect, out
}

func TestRolloutDrainsWithoutAbruptCloses(t *testing.T) {
	feature := features.New("paced drain during a rollout").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if err := runKubectl(cfg, "apply", "-k", filepath.Join(repoRoot, "examples", "chat", "deploy", "ebb")); err != nil {
				t.Fatal(err)
			}
			waitDeploymentReady(ctx, t, cfg, "redis")
			waitDeploymentReady(ctx, t, cfg, "chat")
			return ctx
		}).
		Assess("every session closes with 1001 and reconnects", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			runCtx, stop := context.WithCancel(ctx)
			f := &fleet{codes: map[websocket.StatusCode]int{}}
			f.run(runCtx)
			defer func() { stop(); f.wg.Wait() }()

			waitFor(t, 2*time.Minute, "all clients connected", func() bool {
				open, _, _ := f.snapshot()
				return open == clientCount
			})

			if err := runKubectl(cfg, "rollout", "restart", "deploy/chat"); err != nil {
				t.Fatal(err)
			}
			if err := runKubectl(cfg, "rollout", "status", "deploy/chat", "--timeout=5m"); err != nil {
				t.Fatal(err)
			}
			waitFor(t, 5*time.Minute, "old pods gone", func() bool { return chatPodCount(ctx, t, cfg) == 3 })
			waitFor(t, time.Minute, "clients reconnected", func() bool {
				open, _, _ := f.snapshot()
				return open == clientCount
			})

			_, reconnects, codes := f.snapshot()
			t.Logf("reconnects=%d close codes=%v", reconnects, codes)
			for code, n := range codes {
				if code != websocket.StatusGoingAway {
					t.Errorf("%d sessions closed with %v, want only 1001", n, code)
				}
			}
			if codes[websocket.StatusGoingAway] < clientCount {
				t.Errorf("only %d sessions were drained, want at least %d", codes[websocket.StatusGoingAway], clientCount)
			}
			return ctx
		}).
		Assess("policy status reports the drain and returns to idle", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			var policy ebbv1alpha1.DrainPolicy
			waitFor(t, time.Minute, "policy idle", func() bool {
				if err := policyClient(t, cfg).Get(ctx, "chat", namespace, &policy); err != nil {
					return false
				}
				c := meta.FindStatusCondition(policy.Status.Conditions, ebbv1alpha1.ConditionDraining)
				return c != nil && c.Status == metav1.ConditionFalse
			})
			if policy.Status.ClosedConnections < clientCount {
				t.Errorf("ClosedConnections = %d, want >= %d", policy.Status.ClosedConnections, clientCount)
			}
			return ctx
		}).
		Feature()

	testenv.Test(t, feature)
}

func policyClient(t *testing.T, cfg *envconf.Config) *resources.Resources {
	t.Helper()
	r, err := resources.New(cfg.Client().RESTConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := ebbv1alpha1.AddToScheme(r.GetScheme()); err != nil {
		t.Fatal(err)
	}
	return r
}

func waitDeploymentReady(ctx context.Context, t *testing.T, cfg *envconf.Config, name string) {
	t.Helper()
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}}
	err := wait.For(conditions.New(cfg.Client().Resources()).DeploymentConditionMatch(dep, appsv1.DeploymentAvailable, corev1.ConditionTrue),
		wait.WithTimeout(3*time.Minute), wait.WithContext(ctx))
	if err != nil {
		t.Fatalf("deployment %s not ready: %v", name, err)
	}
}

func chatPodCount(ctx context.Context, t *testing.T, cfg *envconf.Config) int {
	t.Helper()
	var pods corev1.PodList
	if err := cfg.Client().Resources(namespace).List(ctx, &pods, resources.WithLabelSelector("app=chat")); err != nil {
		return -1
	}
	return len(pods.Items)
}

func waitFor(t *testing.T, timeout time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Second)
	}
}
