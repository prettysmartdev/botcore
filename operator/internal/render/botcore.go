package render

import (
	"cmp"
	"encoding/json"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
)

const (
	tlsDir        = "/etc/botcore/tls"
	databaseCADir = "/etc/botcore/database-ca"
	// keyDir has the installation key, in the file keyFile. Only the instances get it.
	keyDir  = "/etc/botcore/installation-key"
	keyFile = "key"
	// user is the one that botcore's image runs as.
	user = 65532
	// surge is how many instances more there are during a rolling update.
	surge = 1
	// others are the connections of the operator's Jobs and of people with the CLI.
	others = 2
)

// ConnectionsPerInstance is how many connections to Postgres one instance has at most:
// its pool, those of live readers and one more for them, and two for the bus postgres. It is
// the same as in aspec/devops/operations.md and in the chart.
func ConnectionsPerInstance(b *v1alpha1.Botcore) int32 {
	pool := cmp.Or(b.Spec.Database.PoolSize, 8)
	out := pool + ptr.Deref(b.Spec.Database.CatchUps, max(pool/2, 2)) + 1
	if bus(b) == "postgres" {
		out += 2
	}
	return out
}

func bus(b *v1alpha1.Botcore) string { return cmp.Or(b.Spec.Bus, "nats") }

// Bound is how many instances fit into the connections of the database, and false if
// there is no bound. An update has one more, and one that is still stopping.
func Bound(b *v1alpha1.Botcore) (int32, bool) {
	most := ptr.Deref(b.Spec.Database.MaxConnections, 100)
	if most == 0 {
		return 0, false
	}
	free := most - ptr.Deref(b.Spec.Database.ReservedConnections, 5) - others
	return max(free/ConnectionsPerInstance(b)-2*surge, 0), true
}

// Wanted is the fewest and the most instances that the resource asks for.
func Wanted(b *v1alpha1.Botcore) (least, most int32) {
	if a := b.Spec.Autoscaling; a != nil {
		return cmp.Or(a.MinReplicas, 2), a.MaxReplicas
	}
	n := ptr.Deref(b.Spec.Replicas, 2)
	return n, n
}

// URL is where the instances are, for programs in the cluster.
func URL(b *v1alpha1.Botcore) string {
	scheme := "http"
	if b.Spec.TLS != nil {
		scheme = "https"
	}
	return fmt.Sprintf("%s://%s.%s.svc:%d", scheme, b.Name, b.Namespace, cmp.Or(b.Spec.Service.Port, apiPort))
}

// address is what AddressAnnotation has: all that the runners of a pool and the Secret of a
// token go by.
type address struct {
	Port int32         `json:"port,omitempty"`
	TLS  *v1alpha1.TLS `json:"tls,omitempty"`
}

// Served is b with the address that its instances were given last, which are those of d.
// While a change of b is refused or waits, that isn't the one in its spec. Without
// instances it is b.
func Served(b *v1alpha1.Botcore, d *appsv1.Deployment) *v1alpha1.Botcore {
	var a address
	if d == nil || json.Unmarshal([]byte(d.Annotations[AddressAnnotation]), &a) != nil {
		return b
	}
	b = b.DeepCopy()
	b.Spec.Service.Port, b.Spec.TLS = a.Port, a.TLS
	return b
}

// AccountName is the ServiceAccount of the instances and the Jobs.
func AccountName(b *v1alpha1.Botcore) string { return cmp.Or(b.Spec.ServiceAccount.Name, b.Name) }

func account(m metav1.ObjectMeta, a v1alpha1.ServiceAccount) *corev1.ServiceAccount {
	m.Annotations = a.Annotations
	return &corev1.ServiceAccount{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"}, ObjectMeta: m,
		AutomountServiceAccountToken: ptr.To(false)}
}

// ServiceAccount is the account of the instances, or nil if there is one already.
func ServiceAccount(b *v1alpha1.Botcore) client.Object {
	if b.Spec.ServiceAccount.Name != "" {
		return nil
	}
	return account(meta(b.Namespace, b.Name, b.Name, server), b.Spec.ServiceAccount)
}

// Fingerprint is the Secret with the key that the operator makes the checksums of an
// installation's database with, still without that key.
func Fingerprint(b *v1alpha1.Botcore) *corev1.Secret {
	return &corev1.Secret{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"}, ObjectMeta: meta(b.Namespace, FingerprintSecret(b.Name), b.Name, server),
		Type: corev1.SecretTypeOpaque}
}

// Instances is the Deployment, with that many replicas. database is what
// DatabaseAnnotation gets, and state StateAnnotation.
func Instances(b *v1alpha1.Botcore, replicas int32, database, state string) *appsv1.Deployment {
	labels := ServerSelector(b.Name)
	drain, timeout := ptr.Deref(b.Spec.Stop.DrainDelaySeconds, 10), cmp.Or(b.Spec.Stop.TimeoutSeconds, 15)

	vars := databaseEnv(b.Spec.Database.URLSecret, b.Spec.Database.CASecret, b.Spec.Database.Schema)
	add := func(name, value string) { vars = append(vars, corev1.EnvVar{Name: name, Value: value}) }
	// The file and never the value: the variables of a pod are easier to come by.
	add("BOTCORE_INSTALLATION_KEY_FILE", keyDir+"/"+keyFile)
	add("BOTCORE_DB_POOL_SIZE", fmt.Sprint(cmp.Or(b.Spec.Database.PoolSize, 8)))
	if n := b.Spec.Database.CatchUps; n != nil {
		add("BOTCORE_CATCH_UPS", fmt.Sprint(*n))
	}
	ports := []corev1.ContainerPort{{Name: "api", ContainerPort: apiPort, Protocol: corev1.ProtocolTCP},
		{Name: "ops", ContainerPort: OpsPort, Protocol: corev1.ProtocolTCP}}
	add("BOTCORE_BUS", bus(b))
	if bus(b) == "nats" {
		add("BOTCORE_BUS_LISTEN", fmt.Sprintf(":%d", busPort))
		vars = append(vars, corev1.EnvVar{Name: "POD_IP", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"}}})
		add("BOTCORE_BUS_ADVERTISE", fmt.Sprintf("$(POD_IP):%d", busPort))
		ports = append(ports, corev1.ContainerPort{Name: "bus", ContainerPort: busPort, Protocol: corev1.ProtocolTCP})
	}
	add("BOTCORE_LISTEN", fmt.Sprintf(":%d", apiPort))
	add("BOTCORE_OPS_LISTEN", fmt.Sprintf(":%d", OpsPort))
	key := file("installation-key", b.Spec.InstallationKeySecret, "key", keyFile, false)
	key.Secret.DefaultMode = ptr.To[int32](0o440) // for the group of the pod, which botcore runs with
	volumes := []corev1.Volume{key}
	mounts := []corev1.VolumeMount{{Name: "installation-key", MountPath: keyDir, ReadOnly: true}}
	if t := b.Spec.TLS; t != nil {
		add("BOTCORE_TLS_CERT", tlsDir+"/tls.crt")
		add("BOTCORE_TLS_KEY", tlsDir+"/tls.key")
		volumes = append(volumes, corev1.Volume{Name: "tls", VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: t.SecretName}}})
		mounts = append(mounts, corev1.VolumeMount{Name: "tls", MountPath: tlsDir, ReadOnly: true})
	}
	if ref := b.Spec.Database.CASecret; ref != nil {
		volumes = append(volumes, file("database-ca", *ref, "ca.crt", "ca.crt", false))
		mounts = append(mounts, corev1.VolumeMount{Name: "database-ca", MountPath: databaseCADir, ReadOnly: true})
	}
	add("BOTCORE_DRAIN_DELAY", fmt.Sprintf("%ds", drain))
	add("BOTCORE_STOP_TIMEOUT", fmt.Sprintf("%ds", timeout))
	if t := b.Spec.Telemetry; t != nil {
		add("OTEL_EXPORTER_OTLP_ENDPOINT", t.Endpoint)
		if t.HeadersSecret != nil {
			vars = append(vars, fromSecret("OTEL_EXPORTER_OTLP_HEADERS", *t.HeadersSecret, "headers"))
		}
	}
	vars = append(vars, env(b.Spec.Env)...)

	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m"), corev1.ResourceMemory: resource.MustParse("256Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("512Mi")},
	}
	if b.Spec.Resources != nil {
		resources = *b.Spec.Resources
	}
	probe := func(path string, period, timeout, failures int32) *corev1.Probe {
		return &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: path, Port: intstr.FromString("ops")}},
			PeriodSeconds: period, TimeoutSeconds: timeout, FailureThreshold: failures}
	}

	m := meta(b.Namespace, b.Name, b.Name, server)
	at, _ := json.Marshal(address{b.Spec.Service.Port, b.Spec.TLS}) // it never fails
	m.Annotations = map[string]string{StateAnnotation: state, AddressAnnotation: string(at)}
	d := &appsv1.Deployment{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}, ObjectMeta: m,
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(replicas),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType, RollingUpdate: &appsv1.RollingUpdateDeployment{
				MaxSurge: ptr.To(intstr.FromInt32(surge)), MaxUnavailable: ptr.To(intstr.FromInt32(0))}},
			// The next old instance is stopped only after the one before it is gone, so that
			// the connections of Bound are all there ever are.
			MinReadySeconds: drain + timeout,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels(b.Spec.Pods, labels),
					Annotations: with(b.Spec.Pods.Annotations, map[string]string{DatabaseAnnotation: database})},
				Spec: corev1.PodSpec{
					ServiceAccountName:           AccountName(b),
					AutomountServiceAccountToken: ptr.To(false),
					// Its variables could look like settings of botcore.
					EnableServiceLinks:            ptr.To(false),
					TerminationGracePeriodSeconds: ptr.To(int64(drain + timeout + 5)),
					ImagePullSecrets:              b.Spec.ImagePullSecrets,
					SecurityContext:               podSecurity(ptr.To(int64(user))),
					Containers: []corev1.Container{{
						Name: "botcore", Image: b.Spec.Image, ImagePullPolicy: cmp.Or(b.Spec.ImagePullPolicy, corev1.PullIfNotPresent),
						Args: []string{"serve", "--wait", wait}, Env: vars, Resources: resources, VolumeMounts: mounts,
						Ports: ports,
						// botcore opens its ports once it has reached the database. Liveness never goes
						// by /readyz, because a restart doesn't bring a database back.
						StartupProbe: probe("/livez", 2, 3, 30), LivenessProbe: probe("/livez", 10, 5, 6), ReadinessProbe: probe("/readyz", 5, 3, 2),
						SecurityContext: containerSecurity(true), TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
					}},
					Volumes: volumes,
				},
			},
		}}
	place(&d.Spec.Template.Spec, b.Spec.Pods, labels)
	return d
}

func place(s *corev1.PodSpec, p v1alpha1.PodSettings, labels map[string]string) {
	s.NodeSelector, s.Tolerations, s.Affinity, s.PriorityClassName = p.NodeSelector, p.Tolerations, p.Affinity, p.PriorityClassName
	s.TopologySpreadConstraints = spread(p, labels)
}

// Service is how others reach the instances.
func Service(b *v1alpha1.Botcore) client.Object {
	m := meta(b.Namespace, b.Name, b.Name, server)
	m.Annotations = b.Spec.Service.Annotations
	protocol := "kubernetes.io/h2c"
	if b.Spec.TLS != nil {
		protocol = "https"
	}
	return &corev1.Service{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"}, ObjectMeta: m,
		Spec: corev1.ServiceSpec{Type: cmp.Or(b.Spec.Service.Type, corev1.ServiceTypeClusterIP), Selector: ServerSelector(b.Name),
			Ports: []corev1.ServicePort{{Name: "api", Port: cmp.Or(b.Spec.Service.Port, apiPort), TargetPort: intstr.FromString("api"),
				Protocol: corev1.ProtocolTCP, AppProtocol: &protocol}}}}
}

// DisruptionBudget is nil if it is turned off.
func DisruptionBudget(b *v1alpha1.Botcore) client.Object {
	if !ptr.Deref(b.Spec.PodDisruptionBudget.Enabled, true) {
		return nil
	}
	return &policyv1.PodDisruptionBudget{TypeMeta: metav1.TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"},
		ObjectMeta: meta(b.Namespace, b.Name, b.Name, server),
		Spec: policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{MatchLabels: ServerSelector(b.Name)},
			// An instance that isn't ready does no work, so it doesn't hold up a drain.
			UnhealthyPodEvictionPolicy: ptr.To(policyv1.AlwaysAllow),
			MaxUnavailable:             ptr.To(ptr.Deref(b.Spec.PodDisruptionBudget.MaxUnavailable, intstr.FromInt32(1)))}}
}

// Autoscaler is nil without autoscaling. It goes no further than Bound.
func Autoscaler(b *v1alpha1.Botcore) client.Object {
	a := b.Spec.Autoscaling
	if a == nil {
		return nil
	}
	least, most := Wanted(b)
	if bound, ok := Bound(b); ok {
		least, most = min(least, bound), min(most, bound)
	}
	var metrics []autoscalingv2.MetricSpec
	if cpu := ptr.Deref(a.TargetCPUUtilizationPercentage, 70); cpu > 0 {
		metrics = append(metrics, autoscalingv2.MetricSpec{Type: autoscalingv2.ResourceMetricSourceType, Resource: &autoscalingv2.ResourceMetricSource{
			Name: corev1.ResourceCPU, Target: autoscalingv2.MetricTarget{Type: autoscalingv2.UtilizationMetricType, AverageUtilization: &cpu}}})
	}
	return &autoscalingv2.HorizontalPodAutoscaler{TypeMeta: metav1.TypeMeta{APIVersion: "autoscaling/v2", Kind: "HorizontalPodAutoscaler"},
		ObjectMeta: meta(b.Namespace, b.Name, b.Name, server),
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{ScaleTargetRef: deployment(b.Name), MinReplicas: ptr.To(max(least, 1)), MaxReplicas: max(most, 1),
			Metrics: append(metrics, a.Metrics...), Behavior: a.Behavior}}
}

func deployment(name string) autoscalingv2.CrossVersionObjectReference {
	return autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: name}
}

// NetworkPolicy limits who may connect to the instances, or is nil. The operator
// itself, in its namespace, always may at the API and the metrics. At the bus only the
// instances may connect to each other.
func NetworkPolicy(b *v1alpha1.Botcore, operatorNamespace string) client.Object {
	n := b.Spec.NetworkPolicy
	if !ptr.Deref(n.Enabled, true) {
		return nil
	}
	ourselves := networkingv1.NetworkPolicyPeer{
		NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": operatorNamespace}},
		PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{nameLabel: "botcore", componentLabel: operator}}}
	runners := networkingv1.NetworkPolicyPeer{PodSelector: &metav1.LabelSelector{
		MatchLabels: map[string]string{componentLabel: runner, BotcoreLabel: b.Name}}}

	rule := func(name string, from ...networkingv1.NetworkPolicyPeer) networkingv1.NetworkPolicyIngressRule {
		return networkingv1.NetworkPolicyIngressRule{Ports: []networkingv1.NetworkPolicyPort{{Port: port(name), Protocol: ptr.To(corev1.ProtocolTCP)}}, From: from}
	}
	api, ops := rule("api"), rule("ops")
	if len(n.ClientsFrom) > 0 {
		api = rule("api", append([]networkingv1.NetworkPolicyPeer{runners, ourselves}, n.ClientsFrom...)...)
	}
	if len(n.OpsFrom) > 0 {
		ops = rule("ops", append([]networkingv1.NetworkPolicyPeer{ourselves}, n.OpsFrom...)...)
	}
	rules := []networkingv1.NetworkPolicyIngressRule{api, ops}
	if bus(b) == "nats" {
		rules = append(rules, rule("bus", networkingv1.NetworkPolicyPeer{PodSelector: &metav1.LabelSelector{MatchLabels: ServerSelector(b.Name)}}))
	}
	return &networkingv1.NetworkPolicy{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"},
		ObjectMeta: meta(b.Namespace, b.Name, b.Name, server),
		Spec: networkingv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{MatchLabels: ServerSelector(b.Name)},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress:     rules}}
}

func databaseEnv(url v1alpha1.KeyRef, ca *v1alpha1.KeyRef, schema string) []corev1.EnvVar {
	vars := []corev1.EnvVar{fromSecret("BOTCORE_DATABASE_URL", url, "url")}
	if schema != "" {
		vars = append(vars, corev1.EnvVar{Name: "PGOPTIONS", Value: "-c search_path=" + schema})
	}
	if ca != nil {
		vars = append(vars, corev1.EnvVar{Name: "PGSSLROOTCERT", Value: databaseCADir + "/ca.crt"})
	}
	return vars
}
