package controller

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
	"github.com/Umer-2612/ebb/internal/disruption"
	"github.com/Umer-2612/ebb/internal/drain"
)

// Reasons used on the NodeDisruption condition.
const (
	ReasonNoNotices      = "NoNotices"
	ReasonOnSchedule     = "OnSchedule"
	ReasonEscalated      = "Escalated"
	ReasonDeadlineAtRisk = "DeadlineAtRisk"
)

// noticeResult is what one step saw and did on noticed nodes.
type noticeResult struct {
	enabled bool
	pods    int
	nodes   []ebbv1alpha1.NodeNotice
	closed  int
	sched   drain.NoticeSchedule
}

// splitNoticed takes pods on noticed nodes out of the current and old sets.
// Those pods drain on the node's deadline whatever their revision.
func splitNoticed(set podSet, notices map[string]disruption.Notice) (podSet, []corev1.Pod) {
	if len(notices) == 0 {
		return set, nil
	}
	var out podSet
	var noticed []corev1.Pod
	for _, group := range []struct {
		in  []corev1.Pod
		dst *[]corev1.Pod
	}{{set.current, &out.current}, {set.old, &out.old}} {
		for _, p := range group.in {
			if _, ok := notices[p.Spec.NodeName]; ok {
				noticed = append(noticed, p)
				continue
			}
			*group.dst = append(*group.dst, p)
		}
	}
	return out, noticed
}

// collectNoticed takes pods on noticed nodes out of rotation and returns
// them as drain targets due at the node's cut-off (deadline minus the safety
// margin), plus one NodeNotice per node.
func (r *DrainPolicyReconciler) collectNoticed(
	ctx context.Context, policy *ebbv1alpha1.DrainPolicy, pods []corev1.Pod,
	notices map[string]disruption.Notice, settings noticeSettings, now time.Time,
) ([]drain.Pod, []ebbv1alpha1.NodeNotice, error) {
	drainDeadline := policyDrainDeadline(policy)
	byNode := map[string]*ebbv1alpha1.NodeNotice{}
	targets := make([]drain.Pod, 0, len(pods))
	for i := range pods {
		pod := &pods[i]
		n := notices[pod.Spec.NodeName]
		cutOff := n.Deadline.Add(-settings.safetyMargin)
		nn, ok := byNode[n.Node]
		if !ok {
			nn = &ebbv1alpha1.NodeNotice{
				Node: n.Node, Source: n.Source, Reason: n.Reason,
				Deadline: metaTime(n.Deadline), CutOff: metaTime(cutOff),
			}
			byNode[n.Node] = nn
		}

		marked, err := r.markDraining(ctx, pod, now)
		if err != nil {
			return nil, nil, err
		}
		conns, err := r.Pods.Connections(ctx, marked, policy.Spec.Endpoint)
		if err != nil {
			logf.FromContext(ctx).Info("skipping noticed pod this tick, cannot read sessions", "pod", pod.Name, "error", err.Error())
			continue
		}
		nn.Sessions += int64(conns)
		deadline := cutOff
		if started, ok := drainStarted(marked); ok && started.Add(drainDeadline).Before(deadline) {
			deadline = started.Add(drainDeadline)
		}
		targets = append(targets, drain.Pod{
			Name: pod.Name, Connections: conns, Terminating: isTerminating(pod), Noticed: true, Deadline: deadline,
		})
	}

	nodes := make([]ebbv1alpha1.NodeNotice, 0, len(byNode))
	for _, nn := range byNode {
		nodes = append(nodes, *nn)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Node < nodes[j].Node })
	return targets, nodes, nil
}

// noticeDues turns per-node notices into the dues ScheduleNotice works on.
func noticeDues(nodes []ebbv1alpha1.NodeNotice) []drain.Due {
	dues := make([]drain.Due, 0, len(nodes))
	for _, n := range nodes {
		dues = append(dues, drain.Due{Sessions: int(min(n.Sessions, math.MaxInt32)), CutOff: n.CutOff.Time})
	}
	return dues
}

// applyNodeDisruption folds one step's notices into the policy status. It
// works from the status it is given, so a re-read after a conflict still
// counts each node and each missed cut-off once.
func applyNodeDisruption(policy *ebbv1alpha1.DrainPolicy, res noticeResult, now time.Time) {
	st := &policy.Status
	gen := policy.Generation
	if !res.enabled {
		st.NodeDisruption = nil
		meta.RemoveStatusCondition(&st.Conditions, ebbv1alpha1.ConditionNodeDisruption)
		return
	}
	if st.NodeDisruption == nil {
		st.NodeDisruption = &ebbv1alpha1.NodeDisruptionStatus{}
	}
	nd := st.NodeDisruption
	prev := map[string]ebbv1alpha1.NodeNotice{}
	for _, n := range nd.Active {
		prev[n.Node] = n
	}

	active := make([]ebbv1alpha1.NodeNotice, 0, len(res.nodes))
	for _, n := range res.nodes {
		old, seen := prev[n.Node]
		if !seen {
			nd.NoticesHandled++
		}
		n.Missed = seen && old.Missed
		if !n.Missed && n.Sessions > 0 && !now.Before(n.CutOff.Time) {
			nd.DeadlinesMissed++
			n.Missed = true
		}
		active = append(active, n)
	}
	nd.Active = active
	nd.SessionsClosed += int64(res.closed)

	if len(active) == 0 {
		nd.CurrentRate = ""
		setCondition(&st.Conditions, gen, ebbv1alpha1.ConditionNodeDisruption, metav1.ConditionFalse, ReasonNoNotices, "no selected pods on nodes with a notice")
		return
	}
	nd.CurrentRate = strconv.FormatFloat(res.sched.Rate, 'f', 1, 64)
	reason, msg := ReasonOnSchedule, fmt.Sprintf("%d nodes with a notice, closing at %.1f/s", len(active), res.sched.Rate)
	switch {
	case !res.sched.Feasible():
		reason = ReasonDeadlineAtRisk
		msg = fmt.Sprintf("%d sessions projected past their cut-off at %.1f/s, %d without room on remaining pods",
			res.sched.Shortfall, res.sched.Rate, res.sched.CapacityShortfall)
	case res.sched.Escalated:
		reason = ReasonEscalated
	}
	setCondition(&st.Conditions, gen, ebbv1alpha1.ConditionNodeDisruption, metav1.ConditionTrue, reason, msg)
}
