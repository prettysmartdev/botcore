package v1alpha1

import (
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// Botcore is one installation of botcore: its instances, how to reach them, and
// the tables that they work on.
//
// Before instances of another image start, the operator asks the database what it
// has. If the tables are right, the instances are replaced one after the other. If
// they have to change, all instances stop, the migration runs, and the new ones
// start. An image that is older than the tables is refused, and nothing changes.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=bc
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Instances",type=string,JSONPath=`.status.instances`,description="Ready instances of those wanted"
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.status.version`,description="The version of botcore that runs"
// +kubebuilder:printcolumn:name="Schema",type=integer,JSONPath=`.status.schemaVersion`,description="The version of the tables"
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:printcolumn:name="Generation",type=string,JSONPath=`.status.storeGeneration`,priority=1
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=`.status.image`,priority=1
// +kubebuilder:printcolumn:name="Error",type=string,JSONPath=`.status.lastError`,priority=1
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z]([-a-z0-9]{0,41}[a-z0-9])?$')",message="the name must be at most 43 lower-case letters, digits and hyphens, and begin with a letter, because the names of the Service and the Jobs are made from it"
type Botcore struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec BotcoreSpec `json:"spec"`
	// +optional
	Status BotcoreStatus `json:"status,omitempty"`
}

// BotcoreList is a list of Botcore.
//
// +kubebuilder:object:root=true
type BotcoreList struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Botcore `json:"items"`
}

// BotcoreSpec says what an installation should be.
//
// +kubebuilder:validation:XValidation:rule="!(has(self.replicas) && has(self.autoscaling))",message="set replicas or autoscaling, not both"
// +kubebuilder:validation:XValidation:rule="!has(self.env) || !self.env.exists(e, has(self.telemetry) && e.name == 'OTEL_EXPORTER_OTLP_ENDPOINT' || has(self.telemetry) && has(self.telemetry.headersSecret) && e.name == 'OTEL_EXPORTER_OTLP_HEADERS' || has(self.database.caSecret) && e.name == 'PGSSLROOTCERT')",message="a variable that another field sets can't be in env: telemetry sets OTEL_EXPORTER_OTLP_ENDPOINT, its headersSecret OTEL_EXPORTER_OTLP_HEADERS, and database.caSecret PGSSLROOTCERT"
type BotcoreSpec struct {
	// Image of botcore, with a tag or a digest. A new one is an upgrade.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image"`
	// ImagePullPolicy of the instances and of the operator's Jobs.
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	// +kubebuilder:default=IfNotPresent
	// +optional
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`
	// ImagePullSecrets for the image.
	// +optional
	// +listType=map
	// +listMapKey=name
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// Suspend stops all instances and keeps the operator away from the database, for
	// work on it such as a restore. When it is false again, the operator looks at the
	// tables as if the image were new, and starts the instances.
	// +optional
	Suspend bool `json:"suspend,omitempty"`

	// InstallationKeySecret names the key of a Secret that has the installation key, which
	// "botcore init" makes. The key is key by default. Every instance gets it as a file, and
	// none starts without it. The operator never makes one. If another one is there, the
	// instances are replaced one after the other, and those with a key that isn't the
	// database's don't start.
	InstallationKeySecret KeyRef `json:"installationKeySecret"`
	// Database says where the threads are.
	Database Database `json:"database"`
	// Migration bounds the Job that changes the tables.
	// +kubebuilder:default={}
	// +optional
	Migration Migration `json:"migration,omitempty"`
	// Bus is how the instances tell each other of news. With nats they connect to each
	// other at port 6222. Only that brings live text from another instance at once, and
	// with postgres and poll it comes about a second later. postgres takes two connections
	// more for each instance and can't work behind a pooler in transaction mode.
	// +kubebuilder:validation:Enum=nats;postgres;poll
	// +kubebuilder:default=nats
	// +optional
	Bus string `json:"bus,omitempty"`

	// Replicas is how many instances there are, 2 by default. Not with autoscaling.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`
	// Autoscaling has a HorizontalPodAutoscaler choose the number of instances.
	// +optional
	Autoscaling *Autoscaling `json:"autoscaling,omitempty"`

	// Env has more settings, such as BOTCORE_LEASE_TTL. Those that the operator sets
	// from other fields are refused. A secret belongs into a Secret, with valueFrom.
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:XValidation:rule="self.all(e, !(e.name in ['BOTCORE_DATABASE_URL', 'BOTCORE_BUS', 'BOTCORE_BUS_ADVERTISE', 'BOTCORE_BUS_LISTEN', 'BOTCORE_INSTALLATION_KEY', 'BOTCORE_INSTALLATION_KEY_FILE', 'BOTCORE_LISTEN', 'BOTCORE_OPS_LISTEN', 'BOTCORE_TLS_CERT', 'BOTCORE_TLS_KEY', 'BOTCORE_DB_POOL_SIZE', 'BOTCORE_CATCH_UPS', 'BOTCORE_DRAIN_DELAY', 'BOTCORE_STOP_TIMEOUT', 'PGOPTIONS', 'POD_IP']))",message="a variable that another field sets can't be in env: the database, its pool, the installation key, the bus, the addresses, TLS and the stop"
	// +optional
	// +listType=map
	// +listMapKey=name
	Env []EnvVar `json:"env,omitempty"`
	// Telemetry says where traces and metrics are sent.
	// +optional
	Telemetry *Telemetry `json:"telemetry,omitempty"`

	// TLS has botcore itself serve TLS.
	// +optional
	TLS *TLS `json:"tls,omitempty"`
	// Service is how others in the cluster reach the instances.
	// +kubebuilder:default={}
	// +optional
	Service Service `json:"service,omitempty"`

	// Resources of an instance. The default is to ask for 250m of CPU and 256Mi of
	// memory, with a limit of 512Mi.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
	// Pods has what else the pods of the instances get.
	// +optional
	Pods PodSettings `json:"pods,omitempty"`
	// ServiceAccount of the instances and the operator's Jobs.
	// +optional
	ServiceAccount ServiceAccount `json:"serviceAccount,omitempty"`
	// Stop says how an instance ends.
	// +kubebuilder:default={}
	// +optional
	Stop Stop `json:"stop,omitempty"`
	// PodDisruptionBudget keeps a drain of nodes from stopping too many instances.
	// +kubebuilder:default={}
	// +optional
	PodDisruptionBudget DisruptionBudget `json:"podDisruptionBudget,omitempty"`
	// NetworkPolicy limits who may connect to the instances.
	// +kubebuilder:default={}
	// +optional
	NetworkPolicy NetworkPolicy `json:"networkPolicy,omitempty"`
}

// EnvVar is a variable with a value, or one from a Secret or a ConfigMap.
//
// +kubebuilder:validation:XValidation:rule="!(has(self.value) && has(self.valueFrom))",message="set value or valueFrom, not both"
type EnvVar struct {
	// Name of the variable.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Name string `json:"name"`
	// Value of the variable.
	// +kubebuilder:validation:MaxLength=32768
	// +optional
	Value string `json:"value,omitempty"`
	// ValueFrom takes the value from somewhere else.
	// +optional
	ValueFrom *EnvSource `json:"valueFrom,omitempty"`
}

// EnvSource is where the value of a variable comes from. A change there takes effect
// when a pod starts the next time.
//
// +kubebuilder:validation:XValidation:rule="has(self.secretKeyRef) != has(self.configMapKeyRef)",message="set secretKeyRef or configMapKeyRef"
type EnvSource struct {
	// SecretKeyRef is a key of a Secret in the same namespace.
	// +optional
	SecretKeyRef *corev1.SecretKeySelector `json:"secretKeyRef,omitempty"`
	// ConfigMapKeyRef is a key of a ConfigMap in the same namespace.
	// +optional
	ConfigMapKeyRef *corev1.ConfigMapKeySelector `json:"configMapKeyRef,omitempty"`
}

// Database is the Postgres of an installation. Two installations can share one, if
// each has a Postgres schema of its own.
//
// +kubebuilder:validation:XValidation:rule="!(has(self.schema) && has(self.directURLSecret))",message="a pooler doesn't pass schema on; set the search_path of the role in Postgres"
type Database struct {
	// URLSecret names the key of a Secret that has the URL, such as
	// postgres://user:password@host/botcore. The key is url by default. When the URL
	// changes, even by a password only, all instances stop before those with the new one
	// start.
	URLSecret KeyRef `json:"urlSecret"`
	// DirectURLSecret says that the URL in urlSecret goes through a pooler, and names the
	// key with one that doesn't, for the migrations and the tokens.
	// +optional
	DirectURLSecret *KeyRef `json:"directURLSecret,omitempty"`
	// CASecret names the key of a Secret with the certificate of an authority of your own,
	// for a URL with sslmode=verify-full or verify-ca. The key is ca.crt by default.
	// +optional
	CASecret *KeyRef `json:"caSecret,omitempty"`
	// Schema of Postgres that has the tables, if the URL has no search_path. It has to be
	// there.
	// +kubebuilder:validation:Pattern=`^[A-Za-z_][A-Za-z0-9_]*$`
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Schema string `json:"schema,omitempty"`
	// PoolSize is how many connections an instance has for calls.
	// +kubebuilder:validation:Minimum=2
	// +kubebuilder:validation:Maximum=1000
	// +kubebuilder:default=8
	// +optional
	PoolSize int32 `json:"poolSize,omitempty"`
	// CatchUps is how many live readers that are behind may read the database at once at
	// an instance. The default is half of poolSize, and at least 2.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1000
	// +optional
	CatchUps *int32 `json:"catchUps,omitempty"`
	// MaxConnections is how many connections Postgres allows. The operator makes no more
	// instances than fit, those that come and go during a rolling update included. 0 means
	// that nothing is checked, which is for a pooler with a bound of its own.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=100
	// +optional
	MaxConnections *int32 `json:"maxConnections,omitempty"`
	// ReservedConnections are those of maxConnections that others need.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=5
	// +optional
	ReservedConnections *int32 `json:"reservedConnections,omitempty"`
}

// Migration bounds the Job that changes the tables.
type Migration struct {
	// ActiveDeadlineSeconds is how long the Job may take before it is stopped and tried
	// again. No instance runs meanwhile. The versions of the tables that it has finished
	// stay, and of the one that it was at, only the transaction that was going on is
	// undone. So one transaction alone must take less.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=1800
	// +optional
	ActiveDeadlineSeconds int64 `json:"activeDeadlineSeconds,omitempty"`
}

// Autoscaling are the bounds for the number of instances and what it goes by.
//
// +kubebuilder:validation:XValidation:rule="self.minReplicas <= self.maxReplicas",message="minReplicas must not be greater than maxReplicas"
// +kubebuilder:validation:XValidation:rule="self.targetCPUUtilizationPercentage > 0 || (has(self.metrics) && size(self.metrics) > 0)",message="there is nothing to scale by: set targetCPUUtilizationPercentage or metrics"
type Autoscaling struct {
	// MinReplicas is the fewest instances.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=2
	// +optional
	MinReplicas int32 `json:"minReplicas,omitempty"`
	// MaxReplicas is the most instances.
	// +kubebuilder:validation:Minimum=1
	MaxReplicas int32 `json:"maxReplicas"`
	// TargetCPUUtilizationPercentage of what the instances request. 0 turns it off,
	// and then Metrics must have something.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=70
	// +optional
	TargetCPUUtilizationPercentage *int32 `json:"targetCPUUtilizationPercentage,omitempty"`
	// Metrics are more to go by, as in a HorizontalPodAutoscaler. Those of botcore need
	// an adapter in the cluster.
	// +optional
	// +listType=atomic
	Metrics []autoscalingv2.MetricSpec `json:"metrics,omitempty"`
	// Behavior is that of the HorizontalPodAutoscaler.
	// +optional
	Behavior *autoscalingv2.HorizontalPodAutoscalerBehavior `json:"behavior,omitempty"`
}

// Telemetry says where OpenTelemetry's spans and metrics go. For the other
// variables of OpenTelemetry, use env.
type Telemetry struct {
	// Endpoint is the collector's address for OTLP over HTTP, such as
	// http://collector.monitoring:4318.
	// +kubebuilder:validation:Pattern=`^https?://.+`
	Endpoint string `json:"endpoint"`
	// HeadersSecret names the key of a Secret with the value of
	// OTEL_EXPORTER_OTLP_HEADERS, such as "authorization=Bearer ...".
	// +optional
	HeadersSecret *KeyRef `json:"headersSecret,omitempty"`
}

// TLS names the certificate.
type TLS struct {
	// SecretName is a Secret of the type kubernetes.io/tls, such as cert-manager makes.
	// A renewed certificate is used without a restart.
	// +kubebuilder:validation:MinLength=1
	SecretName string `json:"secretName"`
	// CASecret names the key of a Secret with the certificate that the runners of a
	// RunnerPool check botcore's with. Without it they use the key ca.crt
	// of SecretName if it is there, and what the system trusts if not.
	// +optional
	CASecret *KeyRef `json:"caSecret,omitempty"`
}

// Service is the Kubernetes Service of the instances.
type Service struct {
	// Type of the Service.
	// +kubebuilder:validation:Enum=ClusterIP;NodePort;LoadBalancer
	// +kubebuilder:default=ClusterIP
	// +optional
	Type corev1.ServiceType `json:"type,omitempty"`
	// Port of the Service for clients and runners.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +kubebuilder:default=8080
	// +optional
	Port int32 `json:"port,omitempty"`
	// Annotations for the Service.
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
}

// Stop bounds the end of an instance. A pod is killed 5 seconds after both have passed.
type Stop struct {
	// DrainDelaySeconds is how long an instance goes on answering after it was told to
	// stop, while it says that it isn't ready, so that everybody who sends it calls finds
	// out.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=600
	// +kubebuilder:default=10
	// +optional
	DrainDelaySeconds *int32 `json:"drainDelaySeconds,omitempty"`
	// TimeoutSeconds is how long the stop may take after that.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=600
	// +kubebuilder:default=15
	// +optional
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
}

// DisruptionBudget is the PodDisruptionBudget of the instances.
type DisruptionBudget struct {
	// Enabled says whether there is one.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// MaxUnavailable is how many instances may be down at once for a reason that can
	// wait, as a number or in percent. The default is 1.
	// +kubebuilder:validation:XIntOrString
	// +optional
	MaxUnavailable *intstr.IntOrString `json:"maxUnavailable,omitempty"`
}

// NetworkPolicy says who may connect to the instances. It takes a network of the
// cluster that knows policies. What the instances connect to isn't limited by it.
type NetworkPolicy struct {
	// Enabled says whether there is one.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// ClientsFrom is who may reach the port of the API. An empty list means everybody,
	// because each call needs a token anyway. The runners of a RunnerPool and the operator
	// always may.
	// +optional
	// +listType=atomic
	ClientsFrom Peers `json:"clientsFrom,omitempty"`
	// OpsFrom is who may reach the port with the health and the metrics, which needs no
	// token. An empty list means everybody. The operator and the kubelet always may.
	// +optional
	// +listType=atomic
	OpsFrom Peers `json:"opsFrom,omitempty"`
}

// BotcoreStatus is what the operator knows of an installation.
type BotcoreStatus struct {
	// ObservedGeneration is the generation of the resource that this is about.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Phase is the step that the operator is at: Checking, Stopping, Migrating, Rolling,
	// Running, Refused, Suspended or Failed.
	// +optional
	Phase string `json:"phase,omitempty"`
	// Image that the instances have, or had when they were stopped.
	// +optional
	Image string `json:"image,omitempty"`
	// Version of botcore in that image.
	// +optional
	Version string `json:"version,omitempty"`
	// SchemaVersion is the version of the tables when the operator last asked.
	// +optional
	SchemaVersion int64 `json:"schemaVersion,omitempty"`
	// StoreGeneration is another number after each time that the database was restored or
	// failed over. It is a text because it is larger than the numbers of JSON can be. The
	// last digits can be rounded.
	// +optional
	StoreGeneration string `json:"storeGeneration,omitempty"`
	// Replicas is how many instances there are.
	// +optional
	Replicas int32 `json:"replicas,omitempty"`
	// ReadyReplicas is how many of them are ready.
	// +optional
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`
	// Instances is the ready ones of those that are wanted, such as 2/3.
	// +optional
	Instances string `json:"instances,omitempty"`
	// Outdated are pods of an earlier image that should have ended. Either the tables have
	// to change and can't while these are there, or they have changed, and botcore keeps
	// these unready.
	// +optional
	// +listType=atomic
	Outdated []string `json:"outdated,omitempty"`
	// URL of botcore in the cluster.
	// +optional
	URL string `json:"url,omitempty"`
	// LastError is the last thing that went wrong. It stays until something else does, or
	// until the step that it was about has worked.
	// +optional
	LastError string `json:"lastError,omitempty"`
	// Conditions are Ready, Migrated, Progressing and Degraded.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}
