package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
	"github.com/Umer-2612/ebb/internal/disruption"
)

const (
	defaultNoticePeriod = 2 * time.Minute
	defaultSafetyMargin = 15 * time.Second
	defaultMaxRate      = 200
)

// noticeSettings is spec.nodeDisruption with defaults filled in.
type noticeSettings struct {
	sources      []disruption.Source
	noticePeriod time.Duration
	safetyMargin time.Duration
	maxRate      float64
}

// nodeDisruptionSettings returns the policy's node disruption settings, or
// false when the feature is off.
func nodeDisruptionSettings(policy *ebbv1alpha1.DrainPolicy) (noticeSettings, bool) {
	nd := policy.Spec.NodeDisruption
	if nd == nil || !nd.Enabled {
		return noticeSettings{}, false
	}
	names := nd.Sources
	if len(names) == 0 {
		names = []string{ebbv1alpha1.SourceNodeTerminationHandler, ebbv1alpha1.SourceKarpenter}
	}
	s := noticeSettings{
		sources:      disruption.Select(names),
		noticePeriod: defaultNoticePeriod,
		safetyMargin: defaultSafetyMargin,
		maxRate:      defaultMaxRate,
	}
	if nd.MaxRateDuringNotice != nil {
		s.maxRate = float64(*nd.MaxRateDuringNotice)
	}
	if nd.NoticePeriod != nil && nd.NoticePeriod.Duration > 0 {
		s.noticePeriod = nd.NoticePeriod.Duration
	}
	if nd.SafetyMargin != nil && nd.SafetyMargin.Duration >= 0 {
		s.safetyMargin = nd.SafetyMargin.Duration
	}
	return s, true
}

// nodeNotices returns the nodes with a notice under the policy's sources,
// keyed by node name. It stamps the notice-seen annotation on nodes that
// carry any known signal and clears it from nodes that carry none, so a
// deadline counted from first sight survives a controller restart.
func (r *DrainPolicyReconciler) nodeNotices(ctx context.Context, policy *ebbv1alpha1.DrainPolicy, now time.Time) (map[string]disruption.Notice, error) {
	settings, ok := nodeDisruptionSettings(policy)
	if !ok {
		return nil, nil
	}
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	every := allSources()
	out := map[string]disruption.Notice{}
	for i := range nodes.Items {
		node := &nodes.Items[i]
		seen, stamped := noticeSeen(node)
		// Clearing only when no source at all fires keeps two policies with
		// different sources from resetting each other's stamp.
		if _, any := disruption.Detect(node, every, now, settings.noticePeriod); !any {
			if stamped {
				if err := r.setNodeAnnotation(ctx, node, ""); err != nil {
					return nil, err
				}
			}
			continue
		}
		if !stamped {
			seen = now
			if err := r.setNodeAnnotation(ctx, node, now.UTC().Format(time.RFC3339)); err != nil {
				return nil, err
			}
		}
		if n, found := disruption.Detect(node, settings.sources, seen, settings.noticePeriod); found {
			out[node.Name] = n
		}
	}
	return out, nil
}

func allSources() []disruption.Source {
	return disruption.Select(slices.Sorted(maps.Keys(disruption.Known())))
}

func noticeSeen(node *corev1.Node) (time.Time, bool) {
	raw, ok := node.Annotations[ebbv1alpha1.NoticeSeenAnnotation]
	if !ok {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// setNodeAnnotation sets or, with an empty value, removes the notice-seen
// annotation.
func (r *DrainPolicyReconciler) setNodeAnnotation(ctx context.Context, node *corev1.Node, value string) error {
	next := node.DeepCopy()
	if next.Annotations == nil {
		next.Annotations = map[string]string{}
	}
	if value == "" {
		delete(next.Annotations, ebbv1alpha1.NoticeSeenAnnotation)
	} else {
		next.Annotations[ebbv1alpha1.NoticeSeenAnnotation] = value
	}
	if err := client.IgnoreNotFound(r.Patch(ctx, next, client.MergeFrom(node))); err != nil {
		return fmt.Errorf("annotate node %s: %w", node.Name, err)
	}
	return nil
}

// policiesForNode enqueues every policy with node disruption turned on.
// Policies are few, so this is cheaper than tracking which pods sit where.
func (r *DrainPolicyReconciler) policiesForNode(ctx context.Context, _ client.Object) []reconcile.Request {
	var list ebbv1alpha1.DrainPolicyList
	if err := r.List(ctx, &list); err != nil {
		logf.FromContext(ctx).Error(err, "list drainpolicies for node event")
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		if _, ok := nodeDisruptionSettings(&list.Items[i]); ok {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
		}
	}
	return out
}

// nodeSignalChanged drops node updates that cannot change a notice, which
// filters out the steady stream of status heartbeats.
var nodeSignalChanged = predicate.Funcs{
	UpdateFunc: func(e event.UpdateEvent) bool {
		oldNode, okOld := e.ObjectOld.(*corev1.Node)
		newNode, okNew := e.ObjectNew.(*corev1.Node)
		if !okOld || !okNew {
			return true
		}
		return oldNode.Spec.Unschedulable != newNode.Spec.Unschedulable ||
			!equalTaints(oldNode.Spec.Taints, newNode.Spec.Taints) ||
			!maps.Equal(oldNode.Annotations, newNode.Annotations)
	},
}

func equalTaints(a, b []corev1.Taint) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Key != b[i].Key || a[i].Value != b[i].Value || a[i].Effect != b[i].Effect {
			return false
		}
	}
	return true
}
