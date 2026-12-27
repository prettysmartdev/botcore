package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
)

// The types of the conditions. Every resource has Ready.
const (
	// Ready says whether the resource does what it is there for.
	Ready = "Ready"
	// Progressing says that the operator is changing something, or waits for something
	// that it began.
	Progressing = "Progressing"
	// Degraded says that something is wrong which doesn't go away by waiting, or that
	// what was tried has failed and is tried again. Its message says what.
	Degraded = "Degraded"
	// Migrated is for a Botcore: whether the tables are the ones that its image needs.
	Migrated = "Migrated"
	// Scaling is for a RunnerPool: whether the operator has the numbers to scale by.
	Scaling = "Scaling"
)

// ForceDelete is an annotation. With the value "true", a BotcoreToken goes away
// although its token couldn't be revoked.
const ForceDelete = "botcore.prettysmart.dev/force-delete"

// KeyRef names one key of a Secret in the same namespace.
type KeyRef struct {
	// Name of the Secret.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
	// Key in the Secret. What it is by default is said where the reference is.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Key string `json:"key,omitempty"`
}

// LocalRef names a resource in the same namespace.
type LocalRef struct {
	// Name of the resource.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
}

// PodSettings are what the pods of a workload may have besides what the operator
// gives them. The security settings aren't here: the pods always meet the restricted
// Pod Security Standard.
type PodSettings struct {
	// Annotations for the pods.
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
	// Labels for the pods, besides those of the operator, which win.
	// +optional
	Labels map[string]string `json:"labels,omitempty"`
	// NodeSelector says which nodes the pods may run on.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// Tolerations of the pods.
	// +optional
	// +listType=atomic
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// Affinity of the pods.
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
	// TopologySpreadConstraints replace the default, which spreads the pods over nodes
	// and zones where that is possible. An empty list turns the default off.
	// +optional
	// +listType=atomic
	TopologySpreadConstraints *[]corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
	// PriorityClassName of the pods.
	// +optional
	PriorityClassName string `json:"priorityClassName,omitempty"`
}

// ServiceAccount says which account the pods run as. They get no token for the
// Kubernetes API either way.
type ServiceAccount struct {
	// Name of an account that is there already. Without it the operator makes one with
	// the name of the workload.
	// +optional
	Name string `json:"name,omitempty"`
	// Annotations for the account that the operator makes, such as one that gives it a
	// role of the cloud.
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
}

// Peers are ends of connections, as in a NetworkPolicy.
type Peers []networkingv1.NetworkPolicyPeer
