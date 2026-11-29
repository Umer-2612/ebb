package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Well-known names shared by the controller, the SDK docs and the e2e tests.
const (
	// ReadinessGate is the pod condition ebb owns. Add it to the target
	// Deployment's pod template under spec.readinessGates.
	ReadinessGate = "ebb.umer.dev/accepting-connections"

	// DrainStartedAnnotation records when ebb began draining a pod.
	DrainStartedAnnotation = "ebb.umer.dev/drain-started"

	// PodDeletionCostAnnotation is the upstream annotation the ReplicaSet
	// controller reads when picking which pod to remove.
	PodDeletionCostAnnotation = "controller.kubernetes.io/pod-deletion-cost"
)

// Condition types on DrainPolicy.
const (
	ConditionReady    = "Ready"
	ConditionDraining = "Draining"
	ConditionPaused   = "Paused"
)

// DrainEndpoint says where the SDK endpoints listen on each pod.
type DrainEndpoint struct {
	// Port on the pod IP that serves the ebb endpoints.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +kubebuilder:default=9901
	// +optional
	Port int32 `json:"port,omitempty"`

	// Path prefix of the endpoints.
	// +kubebuilder:validation:Pattern=`^/[A-Za-z0-9/_.-]*$`
	// +kubebuilder:default="/ebb"
	// +optional
	Path string `json:"path,omitempty"`
}

// SLOGuard pauses draining while a Prometheus query is above a threshold.
type SLOGuard struct {
	// PrometheusURL is the base URL of the Prometheus HTTP API.
	// +kubebuilder:validation:Pattern=`^https?://`
	PrometheusURL string `json:"prometheusURL"`

	// Query is an instant PromQL query returning a scalar or vector.
	// The largest sample is compared against Threshold.
	// +kubebuilder:validation:MinLength=1
	Query string `json:"query"`

	// Threshold as a decimal string, for example "0.05". Draining pauses
	// while the query result is strictly greater than this value.
	// +kubebuilder:validation:Pattern=`^-?[0-9]+(\.[0-9]+)?$`
	Threshold string `json:"threshold"`
}

// DrainPolicySpec describes how to drain the pods a selector matches.
type DrainPolicySpec struct {
	// Selector matches the pods of the target Deployment. It must not match
	// pods from more than one Deployment.
	Selector metav1.LabelSelector `json:"selector"`

	// ConnectionsPerSecond is the total close rate across all old pods.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=50
	// +optional
	ConnectionsPerSecond int32 `json:"connectionsPerSecond,omitempty"`

	// JitterPercent randomly widens or narrows each batch by up to this
	// percentage.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +kubebuilder:default=20
	// +optional
	JitterPercent int32 `json:"jitterPercent,omitempty"`

	// MaxSessionsPerNewPod stops closing old sessions once every new pod
	// holds this many. Zero means no cap.
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxSessionsPerNewPod int32 `json:"maxSessionsPerNewPod,omitempty"`

	// DrainDeadline is how long a pod may drain before ebb closes whatever
	// is left in one go. Keep terminationGracePeriodSeconds above this.
	// +kubebuilder:default="5m"
	// +optional
	DrainDeadline *metav1.Duration `json:"drainDeadline,omitempty"`

	// Endpoint is where the SDK endpoints listen on each pod.
	// +kubebuilder:default={}
	// +optional
	Endpoint DrainEndpoint `json:"endpoint,omitempty"`

	// SLO optionally pauses draining while a query breaches a threshold.
	// +optional
	SLO *SLOGuard `json:"slo,omitempty"`
}

// DrainPolicyStatus is the observed state of a DrainPolicy.
type DrainPolicyStatus struct {
	// ObservedGeneration is the generation the status was computed from.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// DrainingPods is the number of old pods ebb is currently draining.
	// +optional
	DrainingPods int32 `json:"drainingPods,omitempty"`

	// RemainingConnections is the sum of open sessions on draining pods.
	// +optional
	RemainingConnections int64 `json:"remainingConnections,omitempty"`

	// ClosedConnections counts sessions ebb has asked pods to close.
	// +optional
	ClosedConnections int64 `json:"closedConnections,omitempty"`

	// LastBatchTime is when ebb last closed at least one session.
	// +optional
	LastBatchTime *metav1.Time `json:"lastBatchTime,omitempty"`

	// Conditions: Ready, Draining and Paused.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// DrainPolicy paces how WebSocket sessions leave old pods during a rollout.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=dp
// +kubebuilder:printcolumn:name="Rate",type=integer,JSONPath=`.spec.connectionsPerSecond`
// +kubebuilder:printcolumn:name="Draining",type=integer,JSONPath=`.status.drainingPods`
// +kubebuilder:printcolumn:name="Remaining",type=integer,JSONPath=`.status.remainingConnections`
// +kubebuilder:printcolumn:name="Paused",type=string,JSONPath=`.status.conditions[?(@.type=="Paused")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type DrainPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   DrainPolicySpec   `json:"spec,omitempty"`
	Status DrainPolicyStatus `json:"status,omitempty"`
}

// DrainPolicyList is a list of DrainPolicy.
// +kubebuilder:object:root=true
type DrainPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []DrainPolicy `json:"items"`
}
