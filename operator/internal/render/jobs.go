package render

import (
	"cmp"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
)

// The codes that the commands of a Job end with. contract: "botcore migrate" and
// "botcore token" in aspec/uxui/cli.md.
const (
	ExitDone        = 0
	ExitFailed      = 1
	ExitMisused     = 2
	ExitNeeded      = 3 // a migration is needed, or a token's id is there with something else
	ExitNewer       = 4 // the tables are newer, or the token was revoked
	ExitUnreachable = 5
	ExitOldLayout   = 6
)

// A Command is one that a Job runs, once it has ended well or for good.
type Command struct {
	// For identifies what it does. A Job for something else has another one.
	For  string
	Args []string
	// Final are the codes that running it again wouldn't change.
	Final []int32
	// Tries is how often it is run before the Job has failed.
	Tries int32
	// Seconds is how long all of that may take. Then the Job is stopped, so that a command
	// that hangs or a pod that can't start doesn't hold up everything.
	Seconds int64
}

// short is Command.Seconds for a command that only takes a moment. It has room for all of
// its tries, each with wait, and for the image.
const short = 600

const (
	output = "/dev/termination-log"
	// wait is how long a command goes on trying to reach the database before it ends with
	// ExitUnreachable. Where network policies are enforced, the first connections of a
	// new pod can be refused, because the policy doesn't know its address yet. It is
	// short enough that a database that is really away is soon in the status.
	wait = "30s"
)

// Check asks what the tables are and what the image needs.
func Check(key string) Command {
	return Command{For: "check:" + key, Args: []string{"migrate", "--check", "--wait", wait, "--output", output}, Final: []int32{ExitMisused, ExitNeeded, ExitNewer, ExitOldLayout}, Tries: 4, Seconds: short}
}

// Migrate changes the tables to what the image needs.
func Migrate(b *v1alpha1.Botcore, key string) Command {
	return Command{For: "migrate:" + key, Args: []string{"migrate", "--wait", wait, "--output", output}, Final: []int32{ExitMisused, ExitNewer, ExitOldLayout}, Tries: 7, Seconds: MigrationSeconds(b)}
}

// MigrationSeconds is how long the Job that changes the tables may take.
func MigrationSeconds(b *v1alpha1.Botcore) int64 {
	return cmp.Or(b.Spec.Migration.ActiveDeadlineSeconds, 1800)
}

// AddToken stores the id and the SHA-256 of a token. Neither is a secret.
func AddToken(t *v1alpha1.BotcoreToken, id, sha256 string) Command {
	s := t.Spec
	args := []string{"token", "add", string(s.Kind), "--id", id, "--sha256", sha256, "--name", t.Namespace + "/" + t.Name, "--wait", wait, "--output", output}
	switch s.Kind {
	case v1alpha1.ServiceToken:
		args = append(args, "--scope", s.Scope, "--verbs", strings.Join(s.Verbs, ","))
	case v1alpha1.RunnerToken:
		for _, r := range s.Runtimes {
			args = append(args, "--runtime", r)
		}
		for _, n := range s.Tenants {
			args = append(args, "--tenant", n)
		}
		for _, r := range s.Spawns {
			args = append(args, "--spawn", r)
		}
	}
	return Command{For: "add:" + id, Args: args, Final: []int32{ExitMisused, ExitNeeded, ExitNewer}, Tries: 4, Seconds: short}
}

// RevokeToken revokes a token, whether botcore has it or not.
func RevokeToken(id string) Command {
	return Command{For: "revoke:" + id, Args: []string{"token", "revoke", id, "--if-exists", "--wait", wait, "--output", output}, Final: []int32{ExitMisused}, Tries: 4, Seconds: short}
}

// Installation is what the Jobs for a Botcore run with. image is the one of the
// instances for tokens, and the one that is to come for a check.
func Installation(b *v1alpha1.Botcore, image string) v1alpha1.Installation {
	url := b.Spec.Database.URLSecret
	if direct := b.Spec.Database.DirectURLSecret; direct != nil {
		url = *direct
	}
	return v1alpha1.Installation{Image: image, ImagePullPolicy: b.Spec.ImagePullPolicy, ImagePullSecrets: b.Spec.ImagePullSecrets,
		ServiceAccountName: AccountName(b), URLSecret: url, CASecret: b.Spec.Database.CASecret, Schema: b.Spec.Database.Schema}
}

// SchemaJob is a Job for Check or Migrate.
func SchemaJob(b *v1alpha1.Botcore, name string, c Command) *batchv1.Job {
	j := job(meta(b.Namespace, name, b.Name, migrate), b.Name, Installation(b, b.Spec.Image), c)
	j.Spec.Template.Labels = with(b.Spec.Pods.Labels, j.Spec.Template.Labels)
	j.Spec.Template.Annotations = b.Spec.Pods.Annotations
	place(&j.Spec.Template.Spec, b.Spec.Pods, nil)
	j.Spec.Template.Spec.TopologySpreadConstraints = nil
	return j
}

// TokenJobFor is a Job for AddToken or RevokeToken.
func TokenJobFor(t *v1alpha1.BotcoreToken, in v1alpha1.Installation, c Command) *batchv1.Job {
	m := meta(t.Namespace, TokenJob(t.Name), t.Spec.Botcore.Name, migrate)
	m.Labels[TokenJobLabel] = t.Name
	return job(m, t.Spec.Botcore.Name, in, c)
}

func job(m metav1.ObjectMeta, botcore string, in v1alpha1.Installation, c Command) *batchv1.Job {
	m.Labels[BotcoreLabel] = botcore
	m.Annotations = map[string]string{JobAnnotation: c.For}
	labels := with(nil, m.Labels)
	vars := databaseEnv(in.URLSecret, in.CASecret, in.Schema)
	var mounts []corev1.VolumeMount
	var volumes []corev1.Volume
	if in.CASecret != nil {
		volumes = append(volumes, file("database-ca", *in.CASecret, "ca.crt", "ca.crt", false))
		mounts = append(mounts, corev1.VolumeMount{Name: "database-ca", MountPath: databaseCADir, ReadOnly: true})
	}
	return &batchv1.Job{TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"}, ObjectMeta: m,
		Spec: batchv1.JobSpec{
			BackoffLimit:          ptr.To(c.Tries - 1),
			ActiveDeadlineSeconds: ptr.To(c.Seconds),
			// The next pod comes only after the one before it has ended, so that there is
			// one at a time.
			PodReplacementPolicy: ptr.To(batchv1.Failed),
			PodFailurePolicy: &batchv1.PodFailurePolicy{Rules: []batchv1.PodFailurePolicyRule{
				{Action: batchv1.PodFailurePolicyActionFailJob, OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
					ContainerName: ptr.To("botcore"), Operator: batchv1.PodFailurePolicyOnExitCodesOpIn, Values: c.Final}},
				// A node that is drained isn't the command's fault.
				{Action: batchv1.PodFailurePolicyActionIgnore, OnPodConditions: []batchv1.PodFailurePolicyOnPodConditionsPattern{
					{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue}}},
			}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{
				RestartPolicy:                corev1.RestartPolicyNever,
				ServiceAccountName:           in.ServiceAccountName,
				AutomountServiceAccountToken: ptr.To(false),
				EnableServiceLinks:           ptr.To(false),
				ImagePullSecrets:             in.ImagePullSecrets,
				SecurityContext:              podSecurity(ptr.To(int64(user))),
				Containers: []corev1.Container{{
					Name: "botcore", Image: in.Image, ImagePullPolicy: cmp.Or(in.ImagePullPolicy, corev1.PullIfNotPresent),
					Args: c.Args, Env: vars, VolumeMounts: mounts, SecurityContext: containerSecurity(true),
					TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("64Mi")},
						Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("256Mi")}},
				}},
				Volumes: volumes,
			}},
		}}
}
