package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ScalingMode says who chooses the number of a pool's pods.
type ScalingMode string

const (
	// ScaleByOperator has the operator do it, by what is queued in botcore.
	ScaleByOperator ScalingMode = "Operator"
	// ScaleByKEDA makes a ScaledObject, for a cluster that has KEDA.
	ScaleByKEDA ScalingMode = "KEDA"
	// ScaleByHPA makes a HorizontalPodAutoscaler on external metrics, for a cluster that
	// has an adapter for them.
	ScaleByHPA ScalingMode = "HPA"
	// ScaleByNobody keeps the pool at the fewest pods.
	ScaleByNobody ScalingMode = "None"
)

// RunnerPool is a number of runners with the same image. The operator makes their
// token, tells them where botcore is, and scales them.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=rp
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Botcore",type=string,JSONPath=`.spec.botcore.name`
// +kubebuilder:printcolumn:name="Runtimes",type=string,JSONPath=`.spec.runtimes`
// +kubebuilder:printcolumn:name="Pods",type=string,JSONPath=`.status.pods`,description="Ready pods of those wanted"
// +kubebuilder:printcolumn:name="Queued",type=integer,JSONPath=`.status.queuedTurns`,description="Turns of the runtimes that wait for a runner"
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:printcolumn:name="Oldest",type=string,JSONPath=`.status.oldestQueued`,priority=1,description="How long the oldest of them waits"
// +kubebuilder:printcolumn:name="Scaling",type=string,JSONPath=`.spec.scaling.mode`,priority=1
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=`.spec.image`,priority=1
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z]([-a-z0-9]{0,41}[a-z0-9])?$')",message="the name must be at most 43 lower-case letters, digits and hyphens, and begin with a letter, because other names are made from it"
type RunnerPool struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec RunnerPoolSpec `json:"spec"`
	// +optional
	Status RunnerPoolStatus `json:"status,omitempty"`
}

// RunnerPoolList is a list of RunnerPool.
//
// +kubebuilder:object:root=true
type RunnerPoolList struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RunnerPool `json:"items"`
}

// RunnerPoolSpec says what the runners are.
type RunnerPoolSpec struct {
	// Botcore is the installation that they work for, in the same namespace.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="botcore can't be changed; make another RunnerPool"
	Botcore LocalRef `json:"botcore"`
	// Image of the runner. It gets BOTCORE_URL, BOTCORE_TOKEN, BOTCORE_RUNNER_SLOTS and
	// BOTCORE_RUNNER_GRACE_SECONDS in its environment, and has to use them.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image"`
	// ImagePullPolicy of the image.
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	// +kubebuilder:default=IfNotPresent
	// +optional
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`
	// ImagePullSecrets for the image.
	// +optional
	// +listType=map
	// +listMapKey=name
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
	// Command replaces the entry point of the image.
	// +optional
	// +listType=atomic
	Command []string `json:"command,omitempty"`
	// Args for it.
	// +optional
	// +listType=atomic
	Args []string `json:"args,omitempty"`

	// Runtimes that the runners serve. Their token allows these and no others, and the
	// pool is scaled by what is queued for them.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:items:MinLength=1
	// +listType=set
	Runtimes []string `json:"runtimes"`
	// Tenants whose threads the runners may have.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:items:MinLength=1
	// +listType=set
	Tenants []string `json:"tenants"`
	// Spawns are more runtimes on which their turns may start children.
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:items:MinLength=1
	// +optional
	// +listType=set
	Spawns []string `json:"spawns,omitempty"`
	// Slots is how many threads one pod holds at once at most.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10000
	// +kubebuilder:default=10
	// +optional
	Slots int32 `json:"slots,omitempty"`

	// Env has more variables, such as keys of models from a Secret.
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:XValidation:rule="self.all(e, !(e.name in ['BOTCORE_URL', 'BOTCORE_TOKEN', 'BOTCORE_RUNNER_SLOTS', 'BOTCORE_RUNNER_GRACE_SECONDS']))",message="BOTCORE_URL, BOTCORE_TOKEN, BOTCORE_RUNNER_SLOTS and BOTCORE_RUNNER_GRACE_SECONDS come from other fields"
	// +optional
	// +listType=map
	// +listMapKey=name
	Env []EnvVar `json:"env,omitempty"`
	// ReadinessProbe says when a pod works. Without it, a pod is ready as soon as it runs.
	// A new pod has to be ready before an old one is stopped.
	// +optional
	ReadinessProbe *corev1.Probe `json:"readinessProbe,omitempty"`
	// LivenessProbe says when a pod has to be started again. It shouldn't go by whether
	// the runner reaches botcore: a restart doesn't bring that back, and breaks its turns
	// off.
	// +optional
	LivenessProbe *corev1.Probe `json:"livenessProbe,omitempty"`
	// MinReadySeconds is how long a new pod has to be ready before an old one is stopped,
	// so that an image that ends right after its start doesn't replace one that works.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=300
	// +kubebuilder:default=10
	// +optional
	MinReadySeconds *int32 `json:"minReadySeconds,omitempty"`
	// RunAsUser is the user id of the pods, which must not be 0. It is needed if the image
	// names no user, or one by name.
	// +kubebuilder:validation:Minimum=1
	// +optional
	RunAsUser *int64 `json:"runAsUser,omitempty"`
	// Resources of a pod.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
	// Pods has what else the pods get.
	// +optional
	Pods PodSettings `json:"pods,omitempty"`
	// ServiceAccount of the pods.
	// +optional
	ServiceAccount ServiceAccount `json:"serviceAccount,omitempty"`
	// GracePeriodSeconds is how long a pod has to finish or give back its turns after it
	// was told to stop, and before it is killed. The operator can't see the runner's own
	// limits, which are in its code: this must be at least FinishTimeout (0 by default)
	// and PauseTimeout (30 by default) together, and 5 more.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=60
	// +optional
	GracePeriodSeconds int32 `json:"gracePeriodSeconds,omitempty"`

	// NetworkPolicy limits what the pods may connect to. Nobody may connect to them.
	// +kubebuilder:default={}
	// +optional
	NetworkPolicy PoolNetworkPolicy `json:"networkPolicy,omitempty"`

	// Scaling says how many pods there are.
	// +kubebuilder:default={mode: "Operator", min: 1, max: 10}
	// +optional
	Scaling PoolScaling `json:"scaling,omitempty"`
}

// PoolNetworkPolicy is the NetworkPolicy of a pool. Its rules need a network of the
// cluster that knows policies.
type PoolNetworkPolicy struct {
	// Enabled says whether there is one.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// Egress is what the pods may connect to besides botcore and DNS, such as the models
	// that they call. One empty rule, {}, allows everything.
	// +optional
	// +listType=atomic
	Egress []networkingv1.NetworkPolicyEgressRule `json:"egress,omitempty"`
}

// PoolScaling are the bounds for the number of pods and who chooses it.
//
// +kubebuilder:validation:XValidation:rule="self.min <= self.max",message="min must not be greater than max"
// +kubebuilder:validation:XValidation:rule="self.mode != 'HPA' || self.min >= 1",message="a HorizontalPodAutoscaler can't scale to zero; set min to 1 or more, or use another mode"
// +kubebuilder:validation:XValidation:rule="(self.mode == 'KEDA') == has(self.keda)",message="mode KEDA needs keda, and no other mode has it"
type PoolScaling struct {
	// Mode says who chooses the number: Operator, KEDA, HPA or None.
	// +kubebuilder:validation:Enum=Operator;KEDA;HPA;None
	// +kubebuilder:default=Operator
	// +optional
	Mode ScalingMode `json:"mode,omitempty"`
	// Min is the fewest pods. With 0, there is none while nothing is queued.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=1
	// +optional
	Min *int32 `json:"min,omitempty"`
	// Max is the most pods.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=10
	// +optional
	Max int32 `json:"max,omitempty"`
	// ScaleDownAfterSeconds is how long fewer pods have to be enough before there are
	// fewer. For the modes Operator, KEDA and HPA.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	// +kubebuilder:default=300
	// +optional
	ScaleDownAfterSeconds *int32 `json:"scaleDownAfterSeconds,omitempty"`
	// MaxWaitSeconds is for turns that wait although there should be enough pods: there is
	// one pod more for each time that the oldest has waited this long, up to twice as many
	// as the number of turns needs. 0 turns that off. For the mode Operator.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=60
	// +optional
	MaxWaitSeconds *int32 `json:"maxWaitSeconds,omitempty"`
	// KEDA has what a ScaledObject needs.
	// +optional
	KEDA *KEDA `json:"keda,omitempty"`
}

// KEDA is where KEDA reads botcore's metrics.
type KEDA struct {
	// PrometheusURL is the address of the Prometheus that has botcore's metrics.
	// +kubebuilder:validation:Pattern=`^https?://.+`
	PrometheusURL string `json:"prometheusURL"`
	// AuthenticationRef names a TriggerAuthentication for it.
	// +optional
	AuthenticationRef *LocalRef `json:"authenticationRef,omitempty"`
}

// RunnerPoolStatus is what the operator knows of a pool.
type RunnerPoolStatus struct {
	// ObservedGeneration is the generation of the resource that this is about.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Replicas is how many pods there are.
	// +optional
	Replicas int32 `json:"replicas,omitempty"`
	// ReadyReplicas is how many of them are ready.
	// +optional
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`
	// Pods is the ready ones of those that are wanted, such as 2/3.
	// +optional
	Pods string `json:"pods,omitempty"`
	// QueuedTurns is how many turns of the runtimes waited for a runner when the operator
	// last asked. Pools that share a runtime all have the same turns here.
	// +optional
	QueuedTurns *int64 `json:"queuedTurns,omitempty"`
	// OldestQueued is how long the oldest of them had waited, such as 12s.
	// +optional
	OldestQueued string `json:"oldestQueued,omitempty"`
	// ScaleDownSince is since when fewer pods would have been enough.
	// +optional
	ScaleDownSince *metav1.Time `json:"scaleDownSince,omitempty"`
	// ScaleDownTo is the most pods that were needed at any moment since then.
	// +optional
	ScaleDownTo *int32 `json:"scaleDownTo,omitempty"`
	// TokenID is the id of the token that new pods get.
	// +optional
	TokenID string `json:"tokenID,omitempty"`
	// Conditions are Ready, Scaling, Progressing and Degraded.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}
