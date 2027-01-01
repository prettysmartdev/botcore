// Package render says what the operator makes in a cluster: every object, from the
// resource that it is for. It talks to nobody.
package render

import (
	"maps"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
)

// The labels and the annotations that the operator sets.
const (
	nameLabel      = "app.kubernetes.io/name"
	instanceLabel  = "app.kubernetes.io/instance"
	componentLabel = "app.kubernetes.io/component"
	partOfLabel    = "app.kubernetes.io/part-of"
	managedByLabel = "app.kubernetes.io/managed-by"

	// BotcoreLabel names the Botcore that a runner pod or a Job belongs to.
	BotcoreLabel = "botcore.prettysmart.dev/botcore"

	// TokenJobLabel is on the Jobs that work on tokens.
	TokenJobLabel = "botcore.prettysmart.dev/token"

	// StateAnnotation is on the Deployment of a Botcore. See the state machine in
	// internal/controller/botcore.go.
	StateAnnotation = "botcore.prettysmart.dev/state"
	// DatabaseAnnotation is on the instances. It says by keyed checksums which database,
	// which certificate and which installation key they were started for. See internal/controller/identity.go.
	DatabaseAnnotation = "botcore.prettysmart.dev/database"
	// AddressAnnotation is on the Deployment of a Botcore. It says how the instances are
	// reached. See Served.
	AddressAnnotation = "botcore.prettysmart.dev/address"
	// TokenAnnotation has the id of a token: on a Secret, that of the token in it, and on
	// runner pods, that of the one that they started with.
	TokenAnnotation = "botcore.prettysmart.dev/token-id"
	// JobAnnotation says what a Job is for.
	JobAnnotation = "botcore.prettysmart.dev/for"
)

// Made is the label of everything that the operator makes.
var Made = map[string]string{managedByLabel: "botcore-operator"}

// The components, as the label has them.
const (
	server   = "server"
	runner   = "runner"
	migrate  = "migrate" // every Job on the database, those for tokens too
	operator = "operator"
)

// The ports of an instance.
const (
	apiPort = 8080
	OpsPort = 9090
	busPort = 6222 // only with the bus nats
)

// The names of what is made for a resource.
func CheckJob(botcore string) string          { return botcore + "-check" }
func MigrateJob(botcore string) string        { return botcore + "-migrate" }
func FingerprintSecret(botcore string) string { return botcore + "-fingerprint" }
func PoolWorkload(pool string) string         { return pool + "-runner" }
func PoolSecret(pool string) string           { return pool + "-runner-token" }
func TokenJob(token string) string            { return token + "-token" }

// TokenSecret is the name of the Secret of a token.
func TokenSecret(t *v1alpha1.BotcoreToken) string {
	if t.Spec.SecretName != "" {
		return t.Spec.SecretName
	}
	return t.Name
}

func selector(instance, component string) map[string]string {
	return map[string]string{nameLabel: "botcore", instanceLabel: instance, componentLabel: component}
}

// ServerSelector is the labels of the instances of a Botcore.
func ServerSelector(botcore string) map[string]string { return selector(botcore, server) }

func meta(namespace, name, instance, component string) metav1.ObjectMeta {
	l := selector(instance, component)
	l[partOfLabel] = "botcore"
	maps.Copy(l, Made)
	return metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: l}
}

// with returns more with the labels of ours over it.
func with(more, ours map[string]string) map[string]string {
	out := make(map[string]string, len(more)+len(ours))
	maps.Copy(out, more)
	maps.Copy(out, ours)
	return out
}

func podLabels(p v1alpha1.PodSettings, ours map[string]string) map[string]string {
	out := with(p.Labels, ours)
	out[partOfLabel] = "botcore"
	return out
}

func podSecurity(user *int64) *corev1.PodSecurityContext {
	return &corev1.PodSecurityContext{RunAsNonRoot: ptr.To(true), RunAsUser: user, RunAsGroup: user, FSGroup: user,
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}}
}

func containerSecurity(readOnly bool) *corev1.SecurityContext {
	out := &corev1.SecurityContext{AllowPrivilegeEscalation: ptr.To(false),
		Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}}
	if readOnly {
		out.ReadOnlyRootFilesystem = ptr.To(true)
	}
	return out
}

func spread(p v1alpha1.PodSettings, labels map[string]string) []corev1.TopologySpreadConstraint {
	if p.TopologySpreadConstraints != nil {
		return *p.TopologySpreadConstraints
	}
	var out []corev1.TopologySpreadConstraint
	for _, key := range []string{"kubernetes.io/hostname", "topology.kubernetes.io/zone"} {
		out = append(out, corev1.TopologySpreadConstraint{MaxSkew: 1, TopologyKey: key, WhenUnsatisfiable: corev1.ScheduleAnyway,
			LabelSelector: &metav1.LabelSelector{MatchLabels: labels}, MatchLabelKeys: []string{"pod-template-hash"}})
	}
	return out
}

func env(all []v1alpha1.EnvVar) []corev1.EnvVar {
	var out []corev1.EnvVar
	for _, e := range all {
		v := corev1.EnvVar{Name: e.Name, Value: e.Value}
		if e.ValueFrom != nil {
			v.ValueFrom = &corev1.EnvVarSource{SecretKeyRef: e.ValueFrom.SecretKeyRef, ConfigMapKeyRef: e.ValueFrom.ConfigMapKeyRef}
		}
		out = append(out, v)
	}
	return out
}

func fromSecret(name string, ref v1alpha1.KeyRef, key string) corev1.EnvVar {
	if ref.Key != "" {
		key = ref.Key
	}
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: ref.Name}, Key: key}}}
}

// file has one key of a Secret as a file with the name path.
func file(name string, ref v1alpha1.KeyRef, key, path string, optional bool) corev1.Volume {
	if ref.Key != "" {
		key = ref.Key
	}
	src := &corev1.SecretVolumeSource{SecretName: ref.Name, Items: []corev1.KeyToPath{{Key: key, Path: path}}}
	if optional {
		src.Optional = ptr.To(true)
	}
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{Secret: src}}
}

func port(name string) *intstr.IntOrString { return ptr.To(intstr.FromString(name)) }
