// Package controller reconciles DrainPolicy objects.
package controller

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
	"github.com/Umer-2612/ebb/internal/drain"
	"github.com/Umer-2612/ebb/internal/slo"
)

// DefaultTick is how often the controller runs a drain step while a
// rollout is in progress.
const DefaultTick = time.Second

// CheckerFactory builds an SLO checker for a policy's guard.
type CheckerFactory func(guard *ebbv1alpha1.SLOGuard) (slo.Checker, error)

// PrometheusCheckerFactory is the production CheckerFactory.
func PrometheusCheckerFactory(guard *ebbv1alpha1.SLOGuard) (slo.Checker, error) {
	threshold, err := strconv.ParseFloat(guard.Threshold, 64)
	if err != nil {
		return nil, fmt.Errorf("parse threshold %q: %w", guard.Threshold, err)
	}
	return slo.NewPrometheus(guard.PrometheusURL, guard.Query, threshold)
}

// DrainPolicyReconciler drains old pods of a Deployment at a steady pace,
// and pods on nodes with an interruption notice before the node's deadline.
type DrainPolicyReconciler struct {
	client.Client
	// APIReader reads straight from the API server. It is used to re-read a
	// policy after a status conflict. Falls back to Client when nil.
	APIReader  client.Reader
	Pods       PodClient
	Clock      clock.PassiveClock
	Rand       drain.RandFunc
	NewChecker CheckerFactory
	Tick       time.Duration

	pacers sync.Map // types.NamespacedName -> *pacerEntry
}

type pacerEntry struct {
	generation int64
	pacer      *drain.Pacer
}

// +kubebuilder:rbac:groups=ebb.umer.dev,resources=drainpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=ebb.umer.dev,resources=drainpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=pods/status,verbs=get;patch
// +kubebuilder:rbac:groups=apps,resources=replicasets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch;patch

// Reconcile runs one drain step for a DrainPolicy.
func (r *DrainPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var policy ebbv1alpha1.DrainPolicy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil {
		if apierrors.IsNotFound(err) {
			r.pacers.Delete(req.NamespacedName)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("get drainpolicy: %w", err)
	}

	sel, err := metav1.LabelSelectorAsSelector(&policy.Spec.Selector)
	if err != nil || sel.Empty() {
		msg := "selector must match at least one label"
		if err != nil {
			msg = err.Error()
		}
		return ctrl.Result{}, r.writeStatus(ctx, &policy, stepResult{invalid: msg})
	}

	notices, err := r.nodeNotices(ctx, &policy, r.Clock.Now())
	if err != nil {
		return ctrl.Result{}, err
	}
	set, err := r.loadPods(ctx, policy.Namespace, sel)
	if err != nil {
		return ctrl.Result{}, err
	}

	result, err := r.step(ctx, &policy, set, notices)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.writeStatus(ctx, &policy, result); err != nil {
		return ctrl.Result{}, err
	}
	if len(set.old) == 0 && result.notice.pods == 0 {
		r.pacers.Delete(req.NamespacedName)
		return ctrl.Result{}, nil
	}
	return ctrl.Result{RequeueAfter: r.tick()}, nil
}

func (r *DrainPolicyReconciler) loadPods(ctx context.Context, ns string, sel labels.Selector) (podSet, error) {
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err != nil {
		return podSet{}, fmt.Errorf("list pods: %w", err)
	}
	var rsList appsv1.ReplicaSetList
	if err := r.List(ctx, &rsList, client.InNamespace(ns), client.MatchingLabelsSelector{Selector: sel}); err != nil {
		return podSet{}, fmt.Errorf("list replicasets: %w", err)
	}
	return splitPods(pods.Items, currentHash(rsList.Items)), nil
}

func (r *DrainPolicyReconciler) tick() time.Duration {
	if r.Tick > 0 {
		return r.Tick
	}
	return DefaultTick
}

func (r *DrainPolicyReconciler) pacerFor(policy *ebbv1alpha1.DrainPolicy) *drain.Pacer {
	key := types.NamespacedName{Namespace: policy.Namespace, Name: policy.Name}
	if v, ok := r.pacers.Load(key); ok {
		if e := v.(*pacerEntry); e.generation == policy.Generation {
			return e.pacer
		}
	}
	rnd := r.Rand
	if rnd == nil {
		rnd = rand.Float64
	}
	p := drain.NewPacer(policy.Spec.ConnectionsPerSecond, policy.Spec.JitterPercent, r.Clock, rnd)
	r.pacers.Store(key, &pacerEntry{generation: policy.Generation, pacer: p})
	return p
}

// SetupWithManager registers the controller. Pod events are mapped back to
// every DrainPolicy in the namespace whose selector matches the pod.
func (r *DrainPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Clock == nil {
		r.Clock = clock.RealClock{}
	}
	if r.NewChecker == nil {
		r.NewChecker = PrometheusCheckerFactory
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&ebbv1alpha1.DrainPolicy{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.policiesForPod)).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.policiesForNode), builder.WithPredicates(nodeSignalChanged)).
		Named("drainpolicy").
		Complete(r)
}

func (r *DrainPolicyReconciler) policiesForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	var list ebbv1alpha1.DrainPolicyList
	if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {
		logf.FromContext(ctx).Error(err, "list drainpolicies for pod event")
		return nil
	}
	var out []reconcile.Request
	for _, p := range list.Items {
		sel, err := metav1.LabelSelectorAsSelector(&p.Spec.Selector)
		if err != nil || sel.Empty() || !sel.Matches(labels.Set(obj.GetLabels())) {
			continue
		}
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: p.Namespace, Name: p.Name}})
	}
	return out
}

func metaTime(t time.Time) metav1.Time { return metav1.NewTime(t) }

// setCondition is a small wrapper so callers read as one line.
func setCondition(conds *[]metav1.Condition, gen int64, typ string, status metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(conds, metav1.Condition{
		Type: typ, Status: status, Reason: reason, Message: msg, ObservedGeneration: gen,
	})
}
