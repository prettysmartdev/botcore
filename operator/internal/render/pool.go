package render

import (
	"cmp"
	"fmt"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
)

const caDir = "/etc/botcore/ca"

func poolMeta(p *v1alpha1.RunnerPool, name string) metav1.ObjectMeta {
	m := meta(p.Namespace, name, p.Name, runner)
	m.Labels[BotcoreLabel] = p.Spec.Botcore.Name
	return m
}

// PoolSelector is the labels of the runner pods of one pool.
func PoolSelector(pool string) map[string]string { return selector(pool, runner) }

// PoolToken is the token of a pool's runners. The old one goes on working for as long
// as pods with it can take to end, and some time for new ones to start.
func PoolToken(p *v1alpha1.RunnerPool) *v1alpha1.BotcoreToken {
	overlap := 2*time.Duration(grace(p))*time.Second + 10*time.Minute
	return &v1alpha1.BotcoreToken{TypeMeta: metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "BotcoreToken"},
		ObjectMeta: poolMeta(p, PoolWorkload(p.Name)),
		Spec: v1alpha1.BotcoreTokenSpec{Botcore: p.Spec.Botcore, Kind: v1alpha1.RunnerToken, Runtimes: p.Spec.Runtimes, Tenants: p.Spec.Tenants,
			Spawns: p.Spec.Spawns, SecretName: PoolSecret(p.Name), Overlap: &metav1.Duration{Duration: overlap}}}
}

func grace(p *v1alpha1.RunnerPool) int32 { return cmp.Or(p.Spec.GracePeriodSeconds, 60) }

// PoolAccount is the account of the runners, or nil if there is one already.
func PoolAccount(p *v1alpha1.RunnerPool) client.Object {
	if p.Spec.ServiceAccount.Name != "" {
		return nil
	}
	return account(poolMeta(p, PoolWorkload(p.Name)), p.Spec.ServiceAccount)
}

// Runners is the Deployment of a pool, whose pods use the token with that id.
func Runners(p *v1alpha1.RunnerPool, b *v1alpha1.Botcore, tokenID string, replicas int32) *appsv1.Deployment {
	labels := PoolSelector(p.Name)
	vars := []corev1.EnvVar{
		{Name: "BOTCORE_URL", Value: URL(b)},
		fromSecret("BOTCORE_TOKEN", v1alpha1.KeyRef{Name: PoolSecret(p.Name)}, "token"),
		{Name: "BOTCORE_RUNNER_SLOTS", Value: fmt.Sprint(Slots(p))},
		{Name: "BOTCORE_RUNNER_GRACE_SECONDS", Value: fmt.Sprint(grace(p))},
	}
	var mounts []corev1.VolumeMount
	var volumes []corev1.Volume
	if t := b.Spec.TLS; t != nil {
		// Only the certificate is in the pod, never the key that lies beside it. Go looks
		// at SSL_CERT_DIR besides the file of the system, and Node at its own variable, so
		// a runner still trusts everybody else that it did.
		ref, optional := v1alpha1.KeyRef{Name: t.SecretName}, true
		if t.CASecret != nil {
			ref, optional = *t.CASecret, false
		}
		volumes = append(volumes, file("botcore-ca", ref, "ca.crt", "ca.crt", optional))
		mounts = append(mounts, corev1.VolumeMount{Name: "botcore-ca", MountPath: caDir, ReadOnly: true})
		vars = append(vars, corev1.EnvVar{Name: "SSL_CERT_DIR", Value: caDir + ":/etc/ssl/certs"},
			corev1.EnvVar{Name: "NODE_EXTRA_CA_CERTS", Value: caDir + "/ca.crt"})
	}
	ours := map[string]bool{}
	for _, v := range vars {
		ours[v.Name] = true
	}
	for _, v := range env(p.Spec.Env) {
		if ours[v.Name] { // one of the two for certificates, which the pool knows better
			for i := range vars {
				if vars[i].Name == v.Name {
					vars[i] = v
				}
			}
			continue
		}
		vars = append(vars, v)
	}
	var resources corev1.ResourceRequirements
	if p.Spec.Resources != nil {
		resources = *p.Spec.Resources
	} else {
		resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")}
	}
	podLabels := podLabels(p.Spec.Pods, labels)
	podLabels[BotcoreLabel] = p.Spec.Botcore.Name
	d := &appsv1.Deployment{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}, ObjectMeta: poolMeta(p, PoolWorkload(p.Name)),
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(replicas),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType, RollingUpdate: &appsv1.RollingUpdateDeployment{
				MaxSurge: ptr.To(intstr.FromString("25%")), MaxUnavailable: ptr.To(intstr.FromInt32(0))}},
			MinReadySeconds: ptr.Deref(p.Spec.MinReadySeconds, 10),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels, Annotations: with(p.Spec.Pods.Annotations, map[string]string{TokenAnnotation: tokenID})},
				Spec: corev1.PodSpec{
					ServiceAccountName:            cmp.Or(p.Spec.ServiceAccount.Name, PoolWorkload(p.Name)),
					AutomountServiceAccountToken:  ptr.To(false),
					EnableServiceLinks:            ptr.To(false),
					TerminationGracePeriodSeconds: ptr.To(int64(grace(p))),
					ImagePullSecrets:              p.Spec.ImagePullSecrets,
					SecurityContext:               podSecurity(p.Spec.RunAsUser),
					Containers: []corev1.Container{{
						Name: "runner", Image: p.Spec.Image, ImagePullPolicy: cmp.Or(p.Spec.ImagePullPolicy, corev1.PullIfNotPresent),
						Command: p.Spec.Command, Args: p.Spec.Args, Env: vars, Resources: resources, VolumeMounts: mounts,
						ReadinessProbe: p.Spec.ReadinessProbe, LivenessProbe: p.Spec.LivenessProbe,
						// The root file system can be written, because agents often need a home.
						SecurityContext: containerSecurity(false), TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
					}},
					Volumes: volumes,
				},
			},
		}}
	place(&d.Spec.Template.Spec, p.Spec.Pods, labels)
	return d
}

// Slots is how many threads a pod of the pool holds.
func Slots(p *v1alpha1.RunnerPool) int32 { return cmp.Or(p.Spec.Slots, 10) }

// PoolNetworkPolicy lets nobody connect to the runners, and them only to botcore, DNS
// and what the pool says. It is nil if it is turned off.
func PoolNetworkPolicy(p *v1alpha1.RunnerPool) client.Object {
	if !ptr.Deref(p.Spec.NetworkPolicy.Enabled, true) {
		return nil
	}
	egress := []networkingv1.NetworkPolicyEgressRule{
		{Ports: []networkingv1.NetworkPolicyPort{{Port: ptr.To(intstr.FromInt32(53)), Protocol: ptr.To(corev1.ProtocolUDP)},
			{Port: ptr.To(intstr.FromInt32(53)), Protocol: ptr.To(corev1.ProtocolTCP)}}},
		{Ports: []networkingv1.NetworkPolicyPort{{Port: port("api"), Protocol: ptr.To(corev1.ProtocolTCP)}},
			To: []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: ServerSelector(p.Spec.Botcore.Name)}}}},
	}
	return &networkingv1.NetworkPolicy{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"},
		ObjectMeta: poolMeta(p, PoolWorkload(p.Name)),
		Spec: networkingv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{MatchLabels: PoolSelector(p.Name)},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Egress:      append(egress, p.Spec.NetworkPolicy.Egress...)}}
}

// WantedMetric is what an adapter for external metrics has to have for the mode HPA,
// with the label runtime_id: the turns of a runtime that wait or run.
const WantedMetric = "botcore_runtime_turns_wanted"

// PoolAutoscaler is for the mode HPA. ids are the runtime_id of the pool's runtimes.
func PoolAutoscaler(p *v1alpha1.RunnerPool, ids []string) client.Object {
	s := p.Spec.Scaling
	window := ptr.Deref(s.ScaleDownAfterSeconds, 300)
	slots := *resource.NewQuantity(int64(Slots(p)), resource.DecimalSI)
	return &autoscalingv2.HorizontalPodAutoscaler{TypeMeta: metav1.TypeMeta{APIVersion: "autoscaling/v2", Kind: "HorizontalPodAutoscaler"},
		ObjectMeta: poolMeta(p, PoolWorkload(p.Name)),
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{ScaleTargetRef: deployment(PoolWorkload(p.Name)),
			MinReplicas: ptr.To(max(ptr.Deref(s.Min, 1), 1)), MaxReplicas: cmp.Or(s.Max, 10),
			Metrics: []autoscalingv2.MetricSpec{{Type: autoscalingv2.ExternalMetricSourceType, External: &autoscalingv2.ExternalMetricSource{
				// The values of all series that fit are added up.
				Metric: autoscalingv2.MetricIdentifier{Name: WantedMetric, Selector: &metav1.LabelSelector{
					MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "runtime_id", Operator: metav1.LabelSelectorOpIn, Values: ids}}}},
				Target: autoscalingv2.MetricTarget{Type: autoscalingv2.AverageValueMetricType, AverageValue: &slots}}}},
			Behavior: &autoscalingv2.HorizontalPodAutoscalerBehavior{ScaleDown: &autoscalingv2.HPAScalingRules{StabilizationWindowSeconds: &window}}}}
}

// ScaledObject is for the mode KEDA. It is no type of KEDA's, whose module needs far
// more than this one object.
func ScaledObject(p *v1alpha1.RunnerPool, ids []string) *unstructured.Unstructured {
	s := p.Spec.Scaling
	window := int64(ptr.Deref(s.ScaleDownAfterSeconds, 300))
	of := fmt.Sprintf(`{namespace=%q,runtime_id=~%q}`, p.Namespace, strings.Join(ids, "|"))
	// Every instance has the same numbers, so the largest of each is the number.
	query := "sum(max by (runtime_id) (botcore_runtime_turns_ready" + of + ")) + sum(max by (runtime_id) (botcore_runtime_turns_running" + of + "))"
	trigger := map[string]any{"type": "prometheus", "metadata": map[string]any{
		"serverAddress": s.KEDA.PrometheusURL, "query": query, "threshold": fmt.Sprint(Slots(p)),
		// Without an answer KEDA keeps the pods that there are.
		"ignoreNullValues": "false"}}
	if s.KEDA.AuthenticationRef != nil {
		trigger["authenticationRef"] = map[string]any{"name": s.KEDA.AuthenticationRef.Name}
	}
	m := poolMeta(p, PoolWorkload(p.Name))
	labels := map[string]any{}
	for k, v := range m.Labels {
		labels[k] = v
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "keda.sh/v1alpha1", "kind": "ScaledObject",
		"metadata": map[string]any{"name": m.Name, "namespace": m.Namespace, "labels": labels},
		"spec": map[string]any{
			"scaleTargetRef":  map[string]any{"name": PoolWorkload(p.Name)},
			"minReplicaCount": int64(ptr.Deref(s.Min, 1)), "maxReplicaCount": int64(cmp.Or(s.Max, 10)),
			"pollingInterval": int64(15), "cooldownPeriod": window,
			"advanced": map[string]any{"horizontalPodAutoscalerConfig": map[string]any{
				"behavior": map[string]any{"scaleDown": map[string]any{"stabilizationWindowSeconds": window}}}},
			"triggers": []any{trigger},
		}}}
}
