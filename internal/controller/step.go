package controller

import (
	"context"
	"fmt"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
	"github.com/Umer-2612/ebb/internal/disruption"
	"github.com/Umer-2612/ebb/internal/drain"
)

const defaultDrainDeadline = 5 * time.Minute

// Reasons used on DrainPolicy conditions.
const (
	ReasonReconciled        = "Reconciled"
	ReasonInvalidSelector   = "InvalidSelector"
	ReasonDraining          = "Draining"
	ReasonIdle              = "Idle"
	ReasonWaitingForNewPods = "WaitingForNewPods"
	ReasonSLOBreached       = "SLOBreached"
	ReasonSLOQueryFailed    = "SLOQueryFailed"
	ReasonNotPaused         = "NotPaused"
)

type stepResult struct {
	invalid           string
	drainingPods      int
	remaining         int64
	closed            int
	waitingForNewPods bool
	pausedReason      string
	pausedMessage     string
	notice            noticeResult
}

// step runs one pass: keep current pods open for traffic, take old pods and
// pods on noticed nodes out of rotation, order old pods for deletion, then
// close one paced batch.
func (r *DrainPolicyReconciler) step(ctx context.Context, policy *ebbv1alpha1.DrainPolicy, set podSet, notices map[string]disruption.Notice) (stepResult, error) {
	now := r.Clock.Now()
	settings, enabled := nodeDisruptionSettings(policy)
	set, noticed := splitNoticed(set, notices)
	res := stepResult{notice: noticeResult{enabled: enabled, pods: len(noticed)}}

	for i := range set.current {
		if err := r.keepServing(ctx, &set.current[i], now); err != nil {
			return stepResult{}, err
		}
	}
	if len(set.old) == 0 && len(noticed) == 0 {
		return res, nil
	}

	targets, err := r.collectTargets(ctx, policy, set, now, &res)
	if err != nil {
		return stepResult{}, err
	}
	noticeTargets, nodes, err := r.collectNoticed(ctx, policy, noticed, notices, settings, now)
	if err != nil {
		return stepResult{}, err
	}
	res.notice.nodes = nodes
	all := make([]drain.Pod, 0, len(targets)+len(noticeTargets))
	all = append(append(all, targets...), noticeTargets...)
	res.drainingPods = len(all)
	for _, t := range all {
		res.remaining += int64(t.Connections)
	}

	headroom := r.headroom(ctx, policy, set.current)
	pacer := r.pacerFor(policy)
	base := float64(policy.Spec.ConnectionsPerSecond)
	if len(nodes) > 0 {
		res.notice.sched = drain.ScheduleNotice(now, base, settings.maxRate, headroom, noticeDues(nodes))
		pacer.SetRate(res.notice.sched.Rate)
	} else {
		pacer.SetRate(base)
	}

	r.checkSLO(ctx, policy, &res)
	var batches []drain.Batch
	if res.pausedReason == "" {
		batches = drain.Plan(now, pacer.Take(), headroom, all)
	} else {
		// An SLO breach holds the rollout (pods past their deadline are
		// still flushed), but a noticed node goes away either way, so its
		// sessions keep moving at the notice rate.
		batches = append(drain.Plan(now, 0, headroom, targets), drain.Plan(now, pacer.Take(), headroom, noticeTargets)...)
	}
	pods := make([]corev1.Pod, 0, len(set.old)+len(noticed))
	pods = append(append(pods, set.old...), noticed...)
	res.closed, res.notice.closed = r.closeBatches(ctx, policy, pods, batches, noticeTargets)
	return res, nil
}

func policyDrainDeadline(policy *ebbv1alpha1.DrainPolicy) time.Duration {
	if d := policy.Spec.DrainDeadline; d != nil && d.Duration > 0 {
		return d.Duration
	}
	return defaultDrainDeadline
}

// collectTargets marks old pods as draining and reads their session counts.
// Live old pods are only taken out of rotation once a new pod is ready, so a
// broken new revision never leaves the Service with no endpoints.
func (r *DrainPolicyReconciler) collectTargets(ctx context.Context, policy *ebbv1alpha1.DrainPolicy, set podSet, now time.Time, res *stepResult) ([]drain.Pod, error) {
	log := logf.FromContext(ctx)
	newReady := 0
	for i := range set.current {
		if isReady(&set.current[i]) {
			newReady++
		}
	}

	deadline := policyDrainDeadline(policy)

	targets := make([]drain.Pod, 0, len(set.old))
	for i := range set.old {
		pod := &set.old[i]
		terminating := isTerminating(pod)
		if !terminating && newReady == 0 {
			res.waitingForNewPods = true
			continue
		}
		marked, err := r.markDraining(ctx, pod, now)
		if err != nil {
			return nil, err
		}
		conns, err := r.Pods.Connections(ctx, marked, policy.Spec.Endpoint)
		if err != nil {
			log.Info("skipping pod this tick, cannot read sessions", "pod", pod.Name, "error", err.Error())
			continue
		}
		if !terminating {
			if err := r.setDeletionCost(ctx, marked, conns); err != nil {
				return nil, err
			}
		}
		started, _ := drainStarted(marked)
		targets = append(targets, drain.Pod{
			Name: pod.Name, Connections: conns, Terminating: terminating, Deadline: started.Add(deadline),
		})
	}
	return targets, nil
}

func (r *DrainPolicyReconciler) checkSLO(ctx context.Context, policy *ebbv1alpha1.DrainPolicy, res *stepResult) {
	if policy.Spec.SLO == nil {
		return
	}
	checker, err := r.NewChecker(policy.Spec.SLO)
	if err != nil {
		res.pausedReason, res.pausedMessage = ReasonSLOQueryFailed, err.Error()
		return
	}
	got, err := checker.Check(ctx)
	switch {
	case err != nil:
		// Fail safe: if we cannot see the SLO, do not keep moving clients.
		res.pausedReason, res.pausedMessage = ReasonSLOQueryFailed, err.Error()
	case got.Breached:
		res.pausedReason = ReasonSLOBreached
		res.pausedMessage = fmt.Sprintf("query returned %g, threshold %g", got.Value, got.Threshold)
	}
}

func (r *DrainPolicyReconciler) headroom(ctx context.Context, policy *ebbv1alpha1.DrainPolicy, current []corev1.Pod) int {
	limit := int(policy.Spec.MaxSessionsPerNewPod)
	if limit <= 0 {
		return drain.Unlimited
	}
	counts := make([]int, 0, len(current))
	for i := range current {
		if !isReady(&current[i]) {
			continue
		}
		n, err := r.Pods.Connections(ctx, &current[i], policy.Spec.Endpoint)
		if err != nil {
			// Unknown load: assume the pod is full rather than overfilling it.
			n = limit
		}
		counts = append(counts, n)
	}
	return drain.Headroom(limit, counts)
}

// closeBatches calls the drain endpoint for each batch and returns how many
// sessions closed in total and how many of those were on noticed pods.
func (r *DrainPolicyReconciler) closeBatches(ctx context.Context, policy *ebbv1alpha1.DrainPolicy, pods []corev1.Pod, batches []drain.Batch, noticed []drain.Pod) (closed, closedNoticed int) {
	byName := make(map[string]*corev1.Pod, len(pods))
	for i := range pods {
		byName[pods[i].Name] = &pods[i]
	}
	isNoticed := make(map[string]bool, len(noticed))
	for _, p := range noticed {
		isNoticed[p.Name] = true
	}
	for _, b := range batches {
		n, err := r.Pods.Drain(ctx, byName[b.Pod], policy.Spec.Endpoint, b.Close)
		if err != nil {
			logf.FromContext(ctx).Info("drain call failed", "pod", b.Pod, "error", err.Error())
			continue
		}
		closed += n
		if isNoticed[b.Pod] {
			closedNoticed += n
		}
	}
	return closed, closedNoticed
}

// keepServing sets the readiness gate to True on a current-revision pod and
// clears any leftover drain marker (for example after a rollback).
func (r *DrainPolicyReconciler) keepServing(ctx context.Context, pod *corev1.Pod, now time.Time) error {
	if status, _ := gateStatus(pod); status != corev1.ConditionTrue {
		if err := r.patchStatus(ctx, pod, withGate(pod, corev1.ConditionTrue, "CurrentRevision", now)); err != nil {
			return err
		}
	}
	if _, ok := pod.Annotations[ebbv1alpha1.DrainStartedAnnotation]; ok {
		return r.patchMeta(ctx, pod, withAnnotations(pod, map[string]string{ebbv1alpha1.DrainStartedAnnotation: ""}))
	}
	return nil
}

// markDraining flips the gate to False and stamps the drain start time.
// It returns the pod as it looks after the patches.
func (r *DrainPolicyReconciler) markDraining(ctx context.Context, pod *corev1.Pod, now time.Time) (*corev1.Pod, error) {
	cur := pod
	if status, _ := gateStatus(cur); status != corev1.ConditionFalse {
		next := withGate(cur, corev1.ConditionFalse, "Draining", now)
		if err := r.patchStatus(ctx, cur, next); err != nil {
			return nil, err
		}
		cur = next
	}
	if _, ok := drainStarted(cur); !ok {
		next := withAnnotations(cur, map[string]string{ebbv1alpha1.DrainStartedAnnotation: now.UTC().Format(time.RFC3339)})
		if err := r.patchMeta(ctx, cur, next); err != nil {
			return nil, err
		}
		cur = next
	}
	return cur, nil
}

func (r *DrainPolicyReconciler) setDeletionCost(ctx context.Context, pod *corev1.Pod, conns int) error {
	want := strconv.Itoa(int(drain.DeletionCost(conns)))
	if pod.Annotations[ebbv1alpha1.PodDeletionCostAnnotation] == want {
		return nil
	}
	return r.patchMeta(ctx, pod, withAnnotations(pod, map[string]string{ebbv1alpha1.PodDeletionCostAnnotation: want}))
}

func (r *DrainPolicyReconciler) patchStatus(ctx context.Context, orig, next *corev1.Pod) error {
	if err := client.IgnoreNotFound(r.Status().Patch(ctx, next, client.StrategicMergeFrom(orig))); err != nil {
		return fmt.Errorf("patch status of pod %s: %w", orig.Name, err)
	}
	return nil
}

func (r *DrainPolicyReconciler) patchMeta(ctx context.Context, orig, next *corev1.Pod) error {
	if err := client.IgnoreNotFound(r.Patch(ctx, next, client.MergeFrom(orig))); err != nil {
		return fmt.Errorf("patch pod %s: %w", orig.Name, err)
	}
	return nil
}

// writeStatus records one step on the policy. ClosedConnections is a
// running total, so the update carries the resourceVersion it was based on.
// On a conflict (for example a stale cache read) it re-reads the policy and
// adds this step's count to the fresh total instead of losing it.
func (r *DrainPolicyReconciler) writeStatus(ctx context.Context, policy *ebbv1alpha1.DrainPolicy, res stepResult) error {
	now := r.Clock.Now()
	current := policy
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if current == nil {
			fresh := &ebbv1alpha1.DrainPolicy{}
			if err := r.reader().Get(ctx, client.ObjectKeyFromObject(policy), fresh); err != nil {
				return err
			}
			current = fresh
		}
		next := current.DeepCopy()
		applyStatus(next, res, now)
		err := r.Status().Update(ctx, next)
		current = nil
		return err
	})
	if err := client.IgnoreNotFound(err); err != nil {
		return fmt.Errorf("update drainpolicy status: %w", err)
	}
	return nil
}

func (r *DrainPolicyReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func applyStatus(policy *ebbv1alpha1.DrainPolicy, res stepResult, now time.Time) {
	st := &policy.Status
	gen := policy.Generation
	st.ObservedGeneration = gen

	if res.invalid != "" {
		setCondition(&st.Conditions, gen, ebbv1alpha1.ConditionReady, metav1.ConditionFalse, ReasonInvalidSelector, res.invalid)
	} else {
		setCondition(&st.Conditions, gen, ebbv1alpha1.ConditionReady, metav1.ConditionTrue, ReasonReconciled, "selector is valid")
	}

	switch {
	case res.drainingPods > 0:
		setCondition(&st.Conditions, gen, ebbv1alpha1.ConditionDraining, metav1.ConditionTrue, ReasonDraining,
			fmt.Sprintf("%d pods draining, %d sessions left", res.drainingPods, res.remaining))
	case res.waitingForNewPods:
		setCondition(&st.Conditions, gen, ebbv1alpha1.ConditionDraining, metav1.ConditionFalse, ReasonWaitingForNewPods,
			"old pods found but no new pod is ready yet")
	default:
		setCondition(&st.Conditions, gen, ebbv1alpha1.ConditionDraining, metav1.ConditionFalse, ReasonIdle, "no old pods")
	}

	if res.pausedReason != "" {
		setCondition(&st.Conditions, gen, ebbv1alpha1.ConditionPaused, metav1.ConditionTrue, res.pausedReason, res.pausedMessage)
	} else {
		setCondition(&st.Conditions, gen, ebbv1alpha1.ConditionPaused, metav1.ConditionFalse, ReasonNotPaused, "")
	}

	st.DrainingPods = int32(min(res.drainingPods, int(^uint32(0)>>1)))
	st.RemainingConnections = res.remaining
	st.ClosedConnections += int64(res.closed)
	if res.closed > 0 {
		t := metaTime(now)
		st.LastBatchTime = &t
	}
	applyNodeDisruption(policy, res.notice, now)
}
