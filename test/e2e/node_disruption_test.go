//go:build e2e

package e2e

import (
	"context"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/coder/websocket"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
)

const (
	spotTaint = "aws-node-termination-handler/spot-itn"
	// A short notice keeps the test quick: the cut-off is 45 s after ebb
	// sees the taint.
	spotPolicyPatch = `{"spec":{"connectionsPerSecond":2,"nodeDisruption":{` +
		`"enabled":true,"noticePeriod":"60s","safetyMargin":"15s","maxRateDuringNotice":50}}}`
)

type nodeKey struct{}

func TestSpotNoticeDrainsNodeBeforeCutOff(t *testing.T) {
	overlay := filepath.Join(repoRoot, "examples", "chat", "deploy", "ebb")
	feature := features.New("node disruption: a spot notice empties the node before its cut-off").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if err := runKubectl(cfg, "apply", "-k", overlay); err != nil {
				t.Fatal(err)
			}
			if err := runKubectl(cfg, "patch", "drainpolicy", "chat", "--type", "merge", "-p", spotPolicyPatch); err != nil {
				t.Fatal(err)
			}
			waitDeploymentReady(ctx, t, cfg, "redis")
			waitDeploymentReady(ctx, t, cfg, "chat")
			return ctx
		}).
		Assess("sessions leave the noticed node with 1001 before the cut-off", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			runCtx, stop := context.WithCancel(ctx)
			f := &fleet{codes: map[websocket.StatusCode]int{}}
			f.run(runCtx)
			defer func() { stop(); f.wg.Wait() }()
			waitFor(t, 2*time.Minute, "all clients connected", func() bool {
				open, _, _ := f.snapshot()
				return open == clientCount
			})

			node := busiestChatNode(ctx, t, cfg)
			ctx = context.WithValue(ctx, nodeKey{}, node)
			t.Logf("interrupting %s", node)
			if err := runKubectl(cfg, "taint", "node", node, spotTaint+"=e2e:NoSchedule"); err != nil {
				t.Fatal(err)
			}
			if err := runKubectl(cfg, "cordon", node); err != nil {
				t.Fatal(err)
			}

			var policy ebbv1alpha1.DrainPolicy
			maxRate := 0.0
			waitFor(t, 90*time.Second, "noticed node empty", func() bool {
				if err := policyClient(t, cfg).Get(ctx, "chat", namespace, &policy); err != nil {
					return false
				}
				nd := policy.Status.NodeDisruption
				if nd == nil || len(nd.Active) != 1 {
					return false
				}
				if r, err := strconv.ParseFloat(nd.CurrentRate, 64); err == nil && r > maxRate {
					maxRate = r
				}
				return nd.Active[0].Sessions == 0 && nd.SessionsClosed > 0
			})
			nd := policy.Status.NodeDisruption
			t.Logf("closed %d sessions on %s, highest rate seen %.1f/s, cut-off %s",
				nd.SessionsClosed, node, maxRate, nd.Active[0].CutOff.Time.Format(time.RFC3339))
			if now := time.Now(); !now.Before(nd.Active[0].CutOff.Time) {
				t.Errorf("node emptied at %s, after its cut-off %s", now, nd.Active[0].CutOff.Time)
			}
			if nd.NoticesHandled != 1 || nd.DeadlinesMissed != 0 {
				t.Errorf("noticesHandled = %d, deadlinesMissed = %d", nd.NoticesHandled, nd.DeadlinesMissed)
			}

			waitFor(t, time.Minute, "clients reconnected", func() bool {
				open, _, _ := f.snapshot()
				return open == clientCount
			})
			_, _, codes := f.snapshot()
			t.Logf("close codes=%v", codes)
			for code, n := range codes {
				if code != websocket.StatusGoingAway {
					t.Errorf("%d sessions closed with %v, want only 1001", n, code)
				}
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if node, ok := ctx.Value(nodeKey{}).(string); ok {
				_ = runKubectl(cfg, "taint", "node", node, spotTaint+"-")
				_ = runKubectl(cfg, "uncordon", node)
			}
			if err := runKubectl(cfg, "delete", "-k", overlay, "--wait=true"); err != nil {
				t.Errorf("delete chat app: %v", err)
			}
			waitFor(t, 3*time.Minute, "chat pods gone", func() bool { return chatPodCount(ctx, t, cfg) == 0 })
			return ctx
		}).
		Feature()

	testenv.Test(t, feature)
}

// busiestChatNode returns the node running the most chat pods.
func busiestChatNode(ctx context.Context, t *testing.T, cfg *envconf.Config) string {
	t.Helper()
	var pods corev1.PodList
	if err := cfg.Client().Resources(namespace).List(ctx, &pods, resources.WithLabelSelector("app=chat")); err != nil {
		t.Fatal(err)
	}
	count := map[string]int{}
	best := ""
	for _, p := range pods.Items {
		count[p.Spec.NodeName]++
		if best == "" || count[p.Spec.NodeName] > count[best] {
			best = p.Spec.NodeName
		}
	}
	if best == "" {
		t.Fatal("no chat pods scheduled")
	}
	return best
}
