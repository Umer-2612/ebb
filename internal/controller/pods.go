package controller

import (
	"strconv"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	ebbv1alpha1 "github.com/Umer-2612/ebb/api/v1alpha1"
)

const (
	revisionAnnotation = "deployment.kubernetes.io/revision"
	podTemplateHashKey = "pod-template-hash"
)

// podSet splits a Deployment's pods into the current revision and the rest.
type podSet struct {
	current []corev1.Pod
	old     []corev1.Pod
}

// currentHash returns the pod-template-hash of the ReplicaSet with the
// highest Deployment revision, or "" if none of them carry one.
func currentHash(replicaSets []appsv1.ReplicaSet) string {
	best, bestRev := "", int64(-1)
	for _, rs := range replicaSets {
		rev, err := strconv.ParseInt(rs.Annotations[revisionAnnotation], 10, 64)
		if err != nil {
			continue
		}
		if rev > bestRev {
			best, bestRev = rs.Labels[podTemplateHashKey], rev
		}
	}
	return best
}

// splitPods sorts pods into current and old by template hash. Pods that
// have finished are dropped. When the current hash is unknown, everything
// counts as current so ebb never drains by mistake.
func splitPods(pods []corev1.Pod, hash string) podSet {
	var set podSet
	for _, p := range pods {
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if hash == "" || p.Labels[podTemplateHashKey] == hash {
			set.current = append(set.current, p)
			continue
		}
		set.old = append(set.old, p)
	}
	return set
}

func isTerminating(p *corev1.Pod) bool {
	return p.DeletionTimestamp != nil
}

func isReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func gateStatus(p *corev1.Pod) (corev1.ConditionStatus, bool) {
	for _, c := range p.Status.Conditions {
		if c.Type == ebbv1alpha1.ReadinessGate {
			return c.Status, true
		}
	}
	return "", false
}

// drainStarted reads the drain-started annotation. ok is false if missing
// or unparsable.
func drainStarted(p *corev1.Pod) (time.Time, bool) {
	raw, found := p.Annotations[ebbv1alpha1.DrainStartedAnnotation]
	if !found {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// withGate returns a copy of p with the ebb readiness gate condition set.
func withGate(p *corev1.Pod, status corev1.ConditionStatus, reason string, now time.Time) *corev1.Pod {
	out := p.DeepCopy()
	cond := corev1.PodCondition{
		Type:               ebbv1alpha1.ReadinessGate,
		Status:             status,
		Reason:             reason,
		LastTransitionTime: metaTime(now),
	}
	for i, c := range out.Status.Conditions {
		if c.Type == ebbv1alpha1.ReadinessGate {
			out.Status.Conditions[i] = cond
			return out
		}
	}
	out.Status.Conditions = append(out.Status.Conditions, cond)
	return out
}

// withAnnotations returns a copy of p with the given annotations applied.
// An empty value removes the key.
func withAnnotations(p *corev1.Pod, changes map[string]string) *corev1.Pod {
	out := p.DeepCopy()
	if out.Annotations == nil {
		out.Annotations = map[string]string{}
	}
	for k, v := range changes {
		if v == "" {
			delete(out.Annotations, k)
			continue
		}
		out.Annotations[k] = v
	}
	return out
}
