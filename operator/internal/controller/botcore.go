package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
	"github.com/prettysmartdev/botcore/operator/internal/render"
)

// BotcoreReconciler brings installations to what their resource says.
//
// # The order of an upgrade
//
// Instances only work on the tables that they were built for, and old and new ones may
// run together only on the same tables. So what is about to run is identified by a key:
// a checksum of the image and of what the Secrets of the installation say. The
// Deployment has an annotation with the state, which is written in one request
// together with its pods and their number:
//
//	checked:KEY   the pods are of KEY, and the tables were right for it
//	stopped:N     there must be no pods. N is how many there were
//	(no object)   like stopped, for an installation that is new
//
// The pods have an annotation that says which database they were started for: see
// identity.go. If the resource or its Secrets name another one, all instances are stopped
// before anything else happens. A container that starts again reads its Secret again, so
// waiting for a check first could leave instances of two databases beside each other. Even
// a new password counts: that it leads to the same database can't be seen from here.
//
// The same annotation changes with the installation key, but another one stops nothing. The
// instances are replaced one after the other, as for a new certificate. A new instance
// compares its key with what the database has before it serves or joins the others, and
// ends if it is another one. So a wrong key in the Secret stops the update at its first
// pod, and the instances that run go on. To replace the key for good, people have to stop
// all instances anyway, with suspend.
//
// While the state is checked:KEY and KEY is what the resource says, the operator just
// keeps everything as it should be. Otherwise it goes through these steps. At each, all
// it looks at is the Deployment, the pods and the two Jobs, whose names are fixed. So it
// can stop anywhere, and the next one goes on at the same step:
//
//  1. The cluster is asked, as a dry run, whether it would take everything that the
//     instances need. If not, nothing changes. An upgrade that ends in an object that is
//     refused would have no instances, and no way back to the old tables. This is asked at
//     each look until the migration begins.
//  2. The Job NAME-check asks the database, with the new image, what tables it has. Until
//     it has answered, and if it fails, nothing changes. Nor does it if the tables are newer
//     than the image, or too old to be migrated.
//  3. The tables are right, and pods run: the Deployment gets the new pods and
//     checked:KEY, and Kubernetes replaces one after the other.
//  4. Otherwise the cluster is also asked whether it would take the Job for the migration.
//  5. The Deployment gets stopped:N and no replicas, and the operator waits
//     until the API has no pod and no active ReplicaSet of it any more. If somebody
//     starts pods meanwhile, it stops them again.
//  6. The Job NAME-migrate runs, also if the tables were right, because an earlier
//     migration may have ended before its last steps. If it fails, it is tried again for as
//     long as it takes, and there are no pods until it is done.
//  7. The Deployment gets the new pods, their number and checked:KEY. Then the Jobs go.
//
// Two migrations never run at once: there is one name for the Job, it has one pod at a
// time, and its next pod comes only after the one before has ended. A Job for another
// key is deleted only if it hasn't started, else it may end first, and its successor is
// made only once it is gone with its pods. (If all of that failed, for example because
// a node lost its connection, botcore's own lock in Postgres would still have the
// second wait for the first.)
//
// Answers can be old, because the database can change between two steps. That never
// does harm: if the tables were right when a check asked and aren't any more, the new
// instances refuse to start and the old ones stay. If a migration was needed and isn't
// any more, it has nothing to do. So an old answer costs time at most. Nor can one be
// from another upgrade: the Jobs are deleted at the end of each, and before a check is
// made, there must be no Job for a migration.
//
// Correctness comes before availability here: while a migration fails, there are no
// instances, although the old ones could perhaps have gone on.
type BotcoreReconciler struct {
	Base
	// applied has a checksum of what was applied last for each installation, by its uid.
	// Something else is rehearsed first. If this is lost, there is one more rehearsal.
	applied sync.Map // types.UID -> string
}

const (
	// askAtOnce is how many instances of an installation are asked for their metrics at
	// once, and askAll how long that may take for all of them.
	askAtOnce = 8
	askAll    = 5 * time.Second
)

const (
	checkedState = "checked:"
	stoppedState = "stopped:"
)

// The phases, for people. Nothing is decided by them.
const (
	phaseChecking  = "Checking"
	phaseStopping  = "Stopping"
	phaseMigrating = "Migrating"
	phaseRolling   = "Rolling"
	phaseRunning   = "Running"
	phaseRefused   = "Refused"
	phaseSuspended = "Suspended"
	phaseFailed    = "Failed"
)

// outcome is what one look at an installation led to.
type outcome struct {
	phase string
	// reason and message are for the conditions.
	reason, message string
	// degraded says that something is wrong, and progressing that something goes on.
	degraded, progressing bool
	// again is when to look the next time.
	again time.Duration

	// The rest is for tokens. ready says that the Secret has the active token.
	ready bool
	// minted is a token that was made for the status that is about to be stored.
	minted *madeToken
	// events are told once the status is stored.
	events []event
}

type event struct{ kind, reason, action, note string }

// keepTrouble has something that went wrong stay in the conditions while it is tried
// again, until it is known to have worked. Otherwise every try would look like news.
func (o *outcome) keepTrouble(generation int64, before []metav1.Condition) {
	kept, ok := retried[o.reason]
	if !ok || o.degraded {
		return
	}
	for _, c := range before {
		if c.Type == v1alpha1.Degraded && c.Status == metav1.ConditionTrue && c.ObservedGeneration == generation && slices.Contains(kept, c.Reason) {
			o.degraded, o.reason, o.message = true, c.Reason, c.Message
			if o.phase != "" {
				o.phase = phaseFailed
				if c.Reason == "DowngradeRefused" || c.Reason == "OldLayout" {
					o.phase = phaseRefused
				}
			}
		}
	}
}

// retried has, for what is going on, the troubles that it may be the next try of.
var retried = map[string][]string{
	"CheckingTables": {"DowngradeRefused", "OldLayout", "CheckFailed"},
	"Migrating":      {"MigrationFailed", "DowngradeRefused"},
	// WaitingForMigration comes in both.
	"WaitingForMigration": {"DowngradeRefused", "OldLayout", "CheckFailed", "MigrationFailed"},
	"StoringToken":        {"TokenNotStored", "NotRevoked"},
	"Revoking":            {"NotRevoked", "RevokeFailed"},
}

func (r *Base) tell(o client.Object, all []event) {
	for _, e := range all {
		r.Events.Eventf(o, nil, e.kind, e.reason, e.action, "%s", e.note)
	}
}

// +kubebuilder:rbac:groups=botcore.prettysmart.dev,resources=botcores,verbs=get;list;watch
// +kubebuilder:rbac:groups=botcore.prettysmart.dev,resources=botcores/status,verbs=get;patch
// +kubebuilder:rbac:groups=botcore.prettysmart.dev,resources=botcores/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=apps,resources=replicasets,verbs=get;list
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list
// +kubebuilder:rbac:groups="",resources=services;serviceaccounts,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=autoscaling,resources=horizontalpodautoscalers,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// SetupWithManager has the manager run it.
func (r *BotcoreReconciler) SetupWithManager(m ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(m).Named("botcore").WithOptions(controller.Options{MaxConcurrentReconciles: workers}).
		// Its own changes of the status are no news.
		For(&v1alpha1.Botcore{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&appsv1.Deployment{}).Owns(&batchv1.Job{}).Owns(&corev1.Service{}).Owns(&corev1.ServiceAccount{}).
		Owns(&policyv1.PodDisruptionBudget{}).Owns(&autoscalingv2.HorizontalPodAutoscaler{}).Owns(&networkingv1.NetworkPolicy{}).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.usersOfSecret)).
		Complete(r)
}

// usersOfSecret finds the installations that read something from a Secret at their start.
func (r *BotcoreReconciler) usersOfSecret(ctx context.Context, o client.Object) []reconcile.Request {
	all := &v1alpha1.BotcoreList{}
	if err := r.Client.List(ctx, all, client.InNamespace(o.GetNamespace())); err != nil {
		log.FromContext(ctx).Error(err, "can't list installations")
		return nil
	}
	var out []reconcile.Request
	for _, b := range all.Items {
		if slices.ContainsFunc(secretsOf(&b), func(ref v1alpha1.KeyRef) bool { return ref.Name == o.GetName() }) {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&b)})
		}
	}
	return out
}

func secretsOf(b *v1alpha1.Botcore) []v1alpha1.KeyRef {
	d := b.Spec.Database
	out := []v1alpha1.KeyRef{b.Spec.InstallationKeySecret, d.URLSecret}
	for _, ref := range []*v1alpha1.KeyRef{d.DirectURLSecret, d.CASecret} {
		if ref != nil {
			out = append(out, *ref)
		}
	}
	return out
}

// Reconcile looks at one installation.
func (r *BotcoreReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	b := &v1alpha1.Botcore{}
	if err := r.Client.Get(ctx, req.NamespacedName, b); err != nil {
		if apierrors.IsNotFound(err) {
			r.applied.Clear()
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !b.DeletionTimestamp.IsZero() {
		// Everything that the operator made belongs to b and goes with it.
		return ctrl.Result{}, nil
	}
	before := b.DeepCopy()
	out, err := r.step(ctx, b)
	var taken *takenError
	switch {
	case errors.As(err, &taken):
		out, err = outcome{phase: phaseFailed, reason: "NameTaken", message: taken.Error(), degraded: true, again: calm}, nil
	case refused(err):
		d, derr := r.deployment(ctx, b, b.Name)
		if derr != nil {
			return ctrl.Result{}, derr
		}
		out, err = outcome{phase: phaseFailed, reason: "ObjectRefused", message: refusal(err) + ". " + leftAlone(d), degraded: true, again: calm}, nil
	case apierrors.IsConflict(err):
		// Something changed meanwhile. The next look sees it.
		return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, nil
	case err != nil:
		return ctrl.Result{}, err
	}
	out.keepTrouble(b.Generation, before.Status.Conditions)
	r.report(b, out)
	if err := r.patchStatus(ctx, before, b); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, nil
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	r.announce(before, b)
	return ctrl.Result{RequeueAfter: out.again}, nil
}

func checksum(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		fmt.Fprintf(h, "%d:%s", len(p), p)
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}

// step does the next thing that there is to do.
func (r *BotcoreReconciler) step(ctx context.Context, b *v1alpha1.Botcore) (outcome, error) {
	d, err := r.deployment(ctx, b, b.Name)
	if err != nil {
		return outcome{}, err
	}
	r.countReplicas(b, d)
	if b.Spec.Suspend {
		return r.suspend(ctx, b, d)
	}
	installationKey, trouble, err := r.installationKey(ctx, b)
	if err != nil {
		return outcome{}, err
	}
	db, err := r.identify(ctx, b, trouble == nil)
	if err != nil {
		return outcome{}, err
	}
	// This doesn't wait for a Secret that is missing: a pod that starts reads the others.
	if d != nil && db.differs(d) {
		if gone, err := r.stop(ctx, b, d, "the URL or the schema of the database has changed"); err != nil || gone != nil {
			return ptr.Deref(gone, outcome{}), err
		}
	}
	if trouble != nil {
		return outcome{phase: phaseFailed, reason: trouble.reason, degraded: true, again: calm, message: trouble.message + ". " + leftAlone(d)}, nil
	}
	if db.missing != "" {
		return outcome{phase: phaseFailed, reason: "SecretMissing", degraded: true, again: calm,
			message: db.missing + ", which the database is reached with. " + leftAlone(d)}, nil
	}
	// Never the key itself, nor a checksum that anybody could compare with that of a key.
	db.key = db.sum("installation key", installationKey.Reveal())
	database, key := db.annotation(), checksum(b.Spec.Image, db.annotation())
	if bound, ok := render.Bound(b); ok {
		if _, most := render.Wanted(b); bound < 1 && most > 0 {
			return outcome{phase: phaseFailed, reason: "TooFewConnections", degraded: true, again: calm, message: fmt.Sprintf(
				"not one instance fits: each needs %d connections, there are up to two more during an update, and maxConnections is %d. Lower poolSize, raise maxConnections or use a pooler. %s",
				render.ConnectionsPerInstance(b), ptr.Deref(b.Spec.Database.MaxConnections, 100), leftAlone(d))}, nil
		}
	}
	if d != nil && d.Annotations[render.StateAnnotation] == checkedState+key {
		return r.keep(ctx, b, d, database, key)
	}
	return r.upgrade(ctx, b, d, database, key)
}

// leftAlone says what becomes of the instances while the operator can't go on.
func leftAlone(d *appsv1.Deployment) string {
	if _, stopped := stoppedReplicas(d); stopped {
		return "No instance runs until then"
	}
	return "What runs is left alone"
}

func (r *BotcoreReconciler) countReplicas(b *v1alpha1.Botcore, d *appsv1.Deployment) {
	b.Status.URL = render.URL(render.Served(b, d))
	b.Status.Replicas, b.Status.ReadyReplicas, b.Status.Instances = 0, 0, "0/0"
	if d != nil {
		b.Status.Replicas, b.Status.ReadyReplicas = d.Status.Replicas, d.Status.ReadyReplicas
		b.Status.Instances = fmt.Sprintf("%d/%d", d.Status.ReadyReplicas, ptr.Deref(d.Spec.Replicas, 1))
	}
}

// upgrade is what comes between two keys. See BotcoreReconciler.
func (r *BotcoreReconciler) upgrade(ctx context.Context, b *v1alpha1.Botcore, d *appsv1.Deployment, database, key string) (outcome, error) {
	if err := r.rehearse(ctx, b, d, database, key); err != nil {
		return outcome{}, err
	}
	// The Jobs run as this account.
	if a := render.ServiceAccount(b); a != nil {
		if err := r.apply(ctx, b, a); err != nil {
			return outcome{}, err
		}
	}
	check, wait, err := r.check(ctx, b, d, key)
	if err != nil || wait != nil {
		return ptr.Deref(wait, outcome{}), err
	}
	if check.Has != nil {
		b.Status.SchemaVersion = *check.Has
	}
	if _, stopped := stoppedReplicas(d); check.Code == render.ExitDone && !stopped {
		// step has seen that they are of the same database.
		out, err := r.start(ctx, b, d, database, key, check)
		if err == nil {
			r.Events.Eventf(b, nil, corev1.EventTypeNormal, "RollingUpdate", "Upgrade", "The tables are right for %s, so the instances are replaced one after the other", b.Spec.Image)
		}
		return out, err
	}
	if err := r.rehearseMigration(ctx, b, key); err != nil {
		return outcome{}, err
	}
	if held, err := r.held(ctx, b, d); err != nil || held != nil {
		return ptr.Deref(held, outcome{}), err
	}
	if gone, err := r.stop(ctx, b, d, "the tables change"); err != nil || gone != nil {
		return ptr.Deref(gone, outcome{}), err
	}
	return r.migrate(ctx, b, d, database, key)
}

// check asks the database what it has. It returns an answer or what to wait for.
func (r *BotcoreReconciler) check(ctx context.Context, b *v1alpha1.Botcore, d *appsv1.Deployment, key string) (answer, *outcome, error) {
	name := render.CheckJob(b.Name)
	job := &batchv1.Job{}
	if err := r.Live.Get(ctx, client.ObjectKey{Namespace: b.Namespace, Name: name}, job); apierrors.IsNotFound(err) {
		// A Job for a migration that is there now is from before this check. It must not be
		// taken for the one that comes after it.
		if gone, err := r.endMigration(ctx, b); err != nil || !gone {
			return answer{}, &outcome{phase: phaseChecking, reason: "WaitingForMigration", progressing: true, again: soon,
				message: "an earlier migration has to end first"}, err
		}
	} else if err != nil {
		return answer{}, nil, err
	}
	s, err := r.run(ctx, b, render.SchemaJob(b, name, render.Check(key)))
	if errors.Is(err, errOtherJob) {
		// It only reads, so it can go at any time.
		_, err := r.clear(ctx, b, name)
		return answer{}, &outcome{phase: phaseChecking, reason: "CheckingTables", progressing: true, again: soon, message: "an earlier check has to go first"}, err
	}
	if err != nil {
		return answer{}, nil, err
	}
	if !s.done {
		return answer{}, &outcome{phase: phaseChecking, reason: "CheckingTables", progressing: true, degraded: s.trouble != "", again: calm,
			message: "asking the database what tables it has, for " + b.Spec.Image + trouble(s)}, nil
	}
	if s.answer != nil && s.answer.Code == render.ExitDone && s.answer.Result == "" {
		// Its pod went away before anybody has read what it said.
		_, err := r.clear(ctx, b, name)
		return answer{}, &outcome{phase: phaseChecking, reason: "CheckingTables", progressing: true, again: soon, message: "the answer of a check was lost, so it is made again"}, err
	}
	if a := s.answer; a != nil {
		switch a.Code {
		case render.ExitDone, render.ExitNeeded:
			return *a, nil, nil
		case render.ExitNewer, render.ExitOldLayout:
			if a.Has != nil {
				b.Status.SchemaVersion = *a.Has
			}
			out := outcome{phase: phaseRefused, reason: "DowngradeRefused", degraded: true,
				message: fmt.Sprintf("%s needs schema version %d, and the database has %s, which is newer. %s. Use an image that is at least as new as the tables", b.Spec.Image, a.Needs, version(a.Has), leftAlone(d))}
			if a.Code == render.ExitOldLayout {
				out.reason, out.message = "OldLayout", a.text()+". "+leftAlone(d)
			}
			out.again, err = r.again(ctx, b, name, s, retryRefused)
			return answer{}, &out, err
		}
	}
	// What runs goes on, because the database is still the same.
	out := outcome{phase: phaseFailed, reason: "CheckFailed", degraded: true, message: "the database can't be asked what tables it has: " + s.trouble + ". " + leftAlone(d)}
	out.again, err = r.again(ctx, b, name, s, retryJob)
	return answer{}, &out, err
}

func version(v *int64) string {
	if v == nil {
		return "another one"
	}
	return strconv.FormatInt(*v, 10)
}

func trouble(s jobState) string {
	if s.trouble == "" {
		return ""
	}
	return notGettingOn + s.trouble
}

// again deletes a Job that has failed, once it has been there for long enough, so that
// it is made again. It returns when to look the next time.
func (r *BotcoreReconciler) again(ctx context.Context, b *v1alpha1.Botcore, name string, s jobState, pause time.Duration) (time.Duration, error) {
	if left := pause - r.Clock.Since(s.ended); left > 0 {
		return left, nil
	}
	_, err := r.clear(ctx, b, name)
	return soon, err
}

// endMigration sees to it that there is no Job for a migration. One that has begun may
// end first, because nothing is gained by breaking it off.
func (r *BotcoreReconciler) endMigration(ctx context.Context, b *v1alpha1.Botcore) (bool, error) {
	j := &batchv1.Job{}
	if err := r.Live.Get(ctx, client.ObjectKey{Namespace: b.Namespace, Name: render.MigrateJob(b.Name)}, j); err != nil {
		return apierrors.IsNotFound(err), client.IgnoreNotFound(err)
	}
	if metav1.IsControlledBy(j, b) && !jobEnded(j) {
		if begun, err := r.started(ctx, j); err != nil || begun {
			return false, err
		}
	}
	return r.clear(ctx, b, j.Name)
}

// stoppedReplicas is how many replicas a Deployment had before it was stopped, and
// whether it is.
func stoppedReplicas(d *appsv1.Deployment) (int32, bool) {
	if d == nil {
		return 0, true
	}
	n, ok := strings.CutPrefix(d.Annotations[render.StateAnnotation], stoppedState)
	v, _ := strconv.ParseInt(n, 10, 32)
	return int32(v), ok
}

// stop takes all instances away, and says why. It returns nil once none is left.
func (r *BotcoreReconciler) stop(ctx context.Context, b *v1alpha1.Botcore, d *appsv1.Deployment, why string) (*outcome, error) {
	wait := func(format string, args ...any) *outcome {
		return &outcome{phase: phaseStopping, reason: "StoppingInstances", progressing: true, again: soon, message: fmt.Sprintf(format, args...)}
	}
	if d != nil {
		n, stopped := stoppedReplicas(d)
		if now := ptr.Deref(d.Spec.Replicas, 1); !stopped || now != 0 {
			after := d.DeepCopy()
			if !stopped {
				n = now
			}
			if after.Annotations == nil {
				after.Annotations = map[string]string{}
			}
			after.Annotations[render.StateAnnotation] = stoppedState + strconv.Itoa(int(n))
			after.Spec.Replicas = ptr.To(int32(0))
			if err := r.Client.Patch(ctx, after, client.MergeFromWithOptions(d, client.MergeFromWithOptimisticLock{}), fieldOwner); err != nil {
				return nil, err
			}
			r.Events.Eventf(b, nil, corev1.EventTypeNormal, "Stopping", "Upgrade", "All instances stop, because %s", why)
			return wait("all instances stop, because %s", why), nil
		}
		// Kubernetes has to have seen it, or it could still be about to make pods.
		if d.Status.ObservedGeneration < d.Generation {
			return wait("all instances stop, because %s", why), nil
		}
		sets := &appsv1.ReplicaSetList{}
		if err := r.Live.List(ctx, sets, client.InNamespace(b.Namespace), client.MatchingLabels(render.ServerSelector(b.Name))); err != nil {
			return nil, err
		}
		for _, s := range sets.Items {
			if metav1.IsControlledBy(&s, d) && (ptr.Deref(s.Spec.Replicas, 1) != 0 || s.Status.ObservedGeneration < s.Generation || s.Status.Replicas != 0) {
				return wait("all instances stop, because %s", why), nil
			}
		}
	}
	pods, err := r.pods(ctx, b)
	if err != nil {
		return nil, err
	}
	if len(pods) == 0 {
		if len(b.Status.Outdated) > 0 { // they have ended after all
			b.Status.Outdated, b.Status.LastError = nil, ""
		}
		return nil, nil
	}
	var names []string
	late := false
	for _, p := range pods {
		names = append(names, p.Name)
		late = late || r.late(p)
	}
	out := wait("waiting for %s to end, because %s", strings.Join(names, ", "), why)
	if late {
		b.Status.Outdated = names
		out.reason, out.degraded = "InstanceSurvives", true
		out.message += ". That takes longer than it may: look at their nodes. Nothing else happens before they are gone"
	}
	return out, nil
}

// held says what to wait for before the instances are stopped for a migration: one that was
// told to end long ago and hasn't, as on a node that was lost. The migration couldn't begin
// beside it, so the others would stop for nothing.
func (r *BotcoreReconciler) held(ctx context.Context, b *v1alpha1.Botcore, d *appsv1.Deployment) (*outcome, error) {
	if _, stopped := stoppedReplicas(d); stopped {
		return nil, nil
	}
	pods, err := r.pods(ctx, b)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, p := range pods {
		if r.late(p) {
			names = append(names, p.Name)
		}
	}
	if len(names) == 0 {
		return nil, nil
	}
	b.Status.Outdated = names
	return &outcome{phase: phaseFailed, reason: "InstanceSurvives", degraded: true, again: calm, message: fmt.Sprintf(
		"the tables have to change for %s, and that can't begin while %s is there, which should have ended: look at its node. %s",
		b.Spec.Image, strings.Join(names, ", "), leftAlone(d))}, nil
}

// late reports whether a pod should have ended by now.
func (r *BotcoreReconciler) late(p corev1.Pod) bool {
	return p.DeletionTimestamp != nil && r.Clock.Now().After(p.DeletionTimestamp.Add(calm))
}

// pods are those of the instances that haven't ended, straight from the API.
func (r *BotcoreReconciler) pods(ctx context.Context, b *v1alpha1.Botcore) ([]corev1.Pod, error) {
	list := &corev1.PodList{}
	if err := r.Live.List(ctx, list, client.InNamespace(b.Namespace), client.MatchingLabels(render.ServerSelector(b.Name))); err != nil {
		return nil, err
	}
	return slices.DeleteFunc(list.Items, func(p corev1.Pod) bool {
		return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
	}), nil
}

// migrate changes the tables, and then starts the instances. No pod is there.
func (r *BotcoreReconciler) migrate(ctx context.Context, b *v1alpha1.Botcore, d *appsv1.Deployment, database, key string) (outcome, error) {
	name := render.MigrateJob(b.Name)
	s, err := r.run(ctx, b, render.SchemaJob(b, name, render.Migrate(b, key)))
	if errors.Is(err, errOtherJob) {
		_, err := r.endMigration(ctx, b)
		return outcome{phase: phaseMigrating, reason: "WaitingForMigration", progressing: true, again: soon, message: "an earlier migration has to end first"}, err
	}
	if err != nil {
		return outcome{}, err
	}
	if s.created {
		r.Events.Eventf(b, nil, corev1.EventTypeNormal, "MigrationStarted", "Migrate", "The tables are being migrated for %s", b.Spec.Image)
	}
	if !s.done {
		return outcome{phase: phaseMigrating, reason: "Migrating", progressing: true, degraded: s.trouble != "", again: calm,
			message: "the tables are being migrated for " + b.Spec.Image + trouble(s)}, nil
	}
	if s.answer != nil && s.answer.Code == render.ExitDone {
		if s.answer.Needs != 0 {
			b.Status.SchemaVersion = s.answer.Needs
		}
		if s.answer.Version == "" { // its pod is gone, and nobody has read it
			s.answer.Version = b.Status.Version
		}
		out, err := r.start(ctx, b, d, database, key, *s.answer)
		if err == nil { // else it would be news again at every try
			r.Events.Eventf(b, nil, corev1.EventTypeNormal, "Migrated", "Migrate", "The tables are at schema version %d", b.Status.SchemaVersion)
		}
		return out, err
	}
	if s.late {
		s.trouble = fmt.Sprintf("it took longer than the %d seconds of spec.migration.activeDeadlineSeconds. What it had finished stays, and the next try goes on from there. Look at what holds it up in the database, or raise the number",
			render.MigrationSeconds(b))
	}
	out := outcome{phase: phaseFailed, reason: "MigrationFailed", degraded: true, progressing: true,
		message: "the migration has failed and is tried again: " + s.trouble + ". No instance runs until it has worked"}
	pause := retryJob
	if s.answer != nil && (s.answer.Code == render.ExitNewer || s.answer.Code == render.ExitOldLayout) {
		out.phase, out.reason, out.progressing, pause = phaseRefused, "DowngradeRefused", false, retryRefused
		out.message = "the tables can't be used with " + b.Spec.Image + ": " + s.trouble
	}
	out.again, err = r.again(ctx, b, name, s, pause)
	return out, err
}

// start gives the Deployment the pods of key.
func (r *BotcoreReconciler) start(ctx context.Context, b *v1alpha1.Botcore, d *appsv1.Deployment, database, key string, a answer) (outcome, error) {
	if err := r.applyAll(ctx, b, d, wanted(b, d, r.Namespace, database, key)); err != nil {
		return outcome{}, err
	}
	if err := r.removeRest(ctx, b); err != nil {
		return outcome{}, err
	}
	b.Status.Image, b.Status.Version = b.Spec.Image, a.Version
	if a.Generation != "" {
		b.Status.StoreGeneration = a.Generation
	}
	b.Status.LastError = ""
	return outcome{phase: phaseRolling, reason: "StartingInstances", progressing: true, again: soon, message: "the instances of " + b.Spec.Image + " start"}, nil
}

// replicas is how many instances the Deployment should have now.
func replicas(b *v1alpha1.Botcore, d *appsv1.Deployment) int32 {
	least, most := render.Wanted(b)
	n := least
	if b.Spec.Autoscaling != nil && d != nil {
		// The autoscaler has decided it, or had before the instances were stopped.
		before, stopped := stoppedReplicas(d)
		if !stopped {
			before = ptr.Deref(d.Spec.Replicas, 1)
		}
		n = max(least, min(before, most))
	}
	if bound, ok := render.Bound(b); ok {
		n = min(n, bound)
	}
	return n
}

// wanted is everything that the instances need, and the instances.
func wanted(b *v1alpha1.Botcore, d *appsv1.Deployment, operatorNamespace, database, key string) []client.Object {
	all := []client.Object{render.ServiceAccount(b), render.NetworkPolicy(b, operatorNamespace), render.Service(b),
		render.Instances(b, replicas(b, d), database, checkedState+key), render.DisruptionBudget(b), render.Autoscaler(b)}
	return slices.DeleteFunc(all, func(o client.Object) bool { return o == nil })
}

// applyAll makes what is wanted. With client.DryRunAll it only asks whether the cluster
// would take all of it.
func (r *BotcoreReconciler) applyAll(ctx context.Context, b *v1alpha1.Botcore, d *appsv1.Deployment, all []client.Object, opts ...client.ApplyOption) error {
	for _, o := range all {
		if _, ok := o.(*appsv1.Deployment); ok && d != nil {
			// If somebody else has changed it since, for example its replicas, this fails and
			// the next look sees that.
			o.SetResourceVersion(d.ResourceVersion)
		}
		if err := r.apply(ctx, b, o, opts...); err != nil {
			return err
		}
	}
	return nil
}

// rehearse asks whether the cluster would take what the instances need, for as long as the
// migration for key hasn't begun.
func (r *BotcoreReconciler) rehearse(ctx context.Context, b *v1alpha1.Botcore, d *appsv1.Deployment, database, key string) error {
	j := &batchv1.Job{}
	if err := r.Live.Get(ctx, client.ObjectKey{Namespace: b.Namespace, Name: render.MigrateJob(b.Name)}, j); client.IgnoreNotFound(err) != nil {
		return err
	} else if err == nil && j.Annotations[render.JobAnnotation] == render.Migrate(b, key).For {
		return nil
	}
	return r.applyAll(ctx, b, d, wanted(b, d, r.Namespace, database, key), client.DryRunAll)
}

// rehearseMigration asks whether the cluster would take the Job for the migration, unless
// there is one.
func (r *BotcoreReconciler) rehearseMigration(ctx context.Context, b *v1alpha1.Botcore, key string) error {
	j := render.SchemaJob(b, render.MigrateJob(b.Name), render.Migrate(b, key))
	if err := r.Live.Get(ctx, client.ObjectKeyFromObject(j), &batchv1.Job{}); !apierrors.IsNotFound(err) {
		return err
	}
	if err := controllerutil.SetControllerReference(b, j, r.Scheme); err != nil {
		return err
	}
	return r.Client.Create(ctx, j, client.DryRunAll, fieldOwner)
}

// removeRest takes away what the resource doesn't ask for any more.
func (r *BotcoreReconciler) removeRest(ctx context.Context, b *v1alpha1.Botcore) error {
	name := metav1.ObjectMeta{Namespace: b.Namespace, Name: b.Name}
	for _, o := range []struct{ want, none client.Object }{
		{render.DisruptionBudget(b), &policyv1.PodDisruptionBudget{TypeMeta: metav1.TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"}, ObjectMeta: name}},
		{render.Autoscaler(b), &autoscalingv2.HorizontalPodAutoscaler{TypeMeta: metav1.TypeMeta{APIVersion: "autoscaling/v2", Kind: "HorizontalPodAutoscaler"}, ObjectMeta: name}},
		{render.NetworkPolicy(b, r.Namespace), &networkingv1.NetworkPolicy{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"}, ObjectMeta: name}},
		{render.ServiceAccount(b), &corev1.ServiceAccount{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"}, ObjectMeta: name}},
	} {
		if o.want == nil {
			if err := r.remove(ctx, b, o.none); err != nil {
				return err
			}
		}
	}
	return nil
}

// keep is for an installation whose pods are the right ones.
func (r *BotcoreReconciler) keep(ctx context.Context, b *v1alpha1.Botcore, d *appsv1.Deployment, database, key string) (outcome, error) {
	all := wanted(b, d, r.Namespace, database, key)
	raw, err := json.Marshal(all)
	if err != nil {
		return outcome{}, err
	}
	what := checksum(string(raw))
	if v, _ := r.applied.Load(b.UID); v != what {
		// If one of them is refused, the others stay as they are too.
		if err := r.applyAll(ctx, b, d, all, client.DryRunAll); err != nil {
			return outcome{}, err
		}
	}
	if err := r.applyAll(ctx, b, d, all); err != nil {
		return outcome{}, err
	}
	r.applied.Store(b.UID, what)
	if err := r.removeRest(ctx, b); err != nil {
		return outcome{}, err
	}
	checkGone, migrationGone := false, false
	if p := b.Status.Phase; (p == phaseRunning || p == phaseRolling) && b.Status.Image == b.Spec.Image {
		// The next upgrade must not find the answers of this one.
		var err error
		if checkGone, err = r.clear(ctx, b, render.CheckJob(b.Name)); err != nil {
			return outcome{}, err
		}
		if migrationGone, err = r.endMigration(ctx, b); err != nil {
			return outcome{}, err
		}
	} else if err := r.learn(ctx, b, key); err != nil {
		// The operator ended between the start and its report. The Jobs still have what
		// belongs into the status, and are there until it has been written.
		return outcome{}, err
	}
	b.Status.Image = b.Spec.Image
	if err := r.ask(ctx, b); err != nil {
		return outcome{}, err
	}

	out := outcome{phase: phaseRunning, reason: "Running", message: "all instances run", again: calm}
	if !checkGone || !migrationGone {
		out.again = soon
	}
	wanted := ptr.Deref(d.Spec.Replicas, 1)
	switch {
	case d.Status.ObservedGeneration < d.Generation || d.Status.UpdatedReplicas < wanted || d.Status.Replicas > wanted:
		out.phase, out.reason, out.progressing = phaseRolling, "RollingUpdate", true
		out.message = fmt.Sprintf("%d of %d instances are of %s", d.Status.UpdatedReplicas, wanted, b.Spec.Image)
	case d.Status.ReadyReplicas < wanted:
		out.reason, out.progressing = "WaitingForInstances", true
		out.message = fmt.Sprintf("%d of %d instances are ready", d.Status.ReadyReplicas, wanted)
	}
	if out.progressing {
		// Kubernetes itself only says after 10 minutes that a Deployment isn't getting on.
		if err := r.gettingOn(ctx, &out, b.Namespace, render.ServerSelector(b.Name), true); err != nil {
			return outcome{}, err
		}
	}
	for _, c := range d.Status.Conditions {
		if c.Type == appsv1.DeploymentProgressing && c.Status == corev1.ConditionFalse || c.Type == appsv1.DeploymentReplicaFailure && c.Status == corev1.ConditionTrue {
			out.degraded = true
			out.message += ". Kubernetes says: " + c.Message
		}
	}
	bound, bounded := render.Bound(b)
	if _, most := render.Wanted(b); bounded && most > bound {
		out.reason, out.degraded = "ConnectionBound", true
		out.message = fmt.Sprintf("up to %d instances are wanted, but only %d fit: each needs %d connections, there are up to two more during an update, and of maxConnections %d there are %d reserved and 2 for the operator. Lower poolSize, raise maxConnections or use a pooler",
			most, bound, render.ConnectionsPerInstance(b), ptr.Deref(b.Spec.Database.MaxConnections, 100), ptr.Deref(b.Spec.Database.ReservedConnections, 5))
	}
	if len(b.Status.Outdated) > 0 {
		out.reason, out.degraded = "TablesNewer", true
		out.message = fmt.Sprintf("the tables were migrated past %s, which are older and refuse all work. Set an image that knows these tables", strings.Join(b.Status.Outdated, ", "))
	}
	return out, nil
}

// learn puts into the status what the Jobs for key have found and done.
func (r *BotcoreReconciler) learn(ctx context.Context, b *v1alpha1.Botcore, key string) error {
	b.Status.LastError = ""
	for _, want := range []*batchv1.Job{
		render.SchemaJob(b, render.CheckJob(b.Name), render.Check(key)),
		render.SchemaJob(b, render.MigrateJob(b.Name), render.Migrate(b, key)), // its answer is the later one
	} {
		j := &batchv1.Job{}
		if err := r.Live.Get(ctx, client.ObjectKeyFromObject(want), j); apierrors.IsNotFound(err) {
			continue
		} else if err != nil {
			return err
		}
		if !metav1.IsControlledBy(j, b) || j.Annotations[render.JobAnnotation] != want.Annotations[render.JobAnnotation] {
			continue
		}
		s, err := r.jobState(ctx, j)
		if err != nil {
			return err
		}
		if a := s.answer; a != nil && a.Code == render.ExitDone && a.Version != "" {
			b.Status.Version, b.Status.SchemaVersion = a.Version, a.Needs
		}
	}
	return nil
}

// ask reads what the instances know: the generation of the store, and whether they are
// older than the tables. One that doesn't answer tells nothing.
func (r *BotcoreReconciler) ask(ctx context.Context, b *v1alpha1.Botcore) error {
	pods, err := r.pods(ctx, b)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, askAll)
	defer cancel()
	var mu sync.Mutex
	var outdated []string
	generation := 0.0
	var group sync.WaitGroup
	free := make(chan struct{}, askAtOnce)
	for _, p := range pods {
		if p.Status.PodIP == "" || !running(p) {
			continue
		}
		free <- struct{}{}
		group.Go(func() {
			defer func() { <-free }()
			got, err := r.Reader.Read(ctx, metricsURL(p))
			if err != nil {
				log.FromContext(ctx).V(1).Info("an instance doesn't answer", "pod", p.Name, "err", err.Error())
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if got.Outdated {
				outdated = append(outdated, p.Name)
			}
			generation = max(generation, got.Generation)
		})
	}
	group.Wait()
	slices.Sort(outdated)
	b.Status.Outdated = outdated
	if generation != 0 && !sameGeneration(b.Status.StoreGeneration, strconv.FormatFloat(generation, 'f', 0, 64)) {
		b.Status.StoreGeneration = strconv.FormatFloat(generation, 'f', 0, 64)
	}
	return nil
}

func running(p corev1.Pod) bool {
	return slices.ContainsFunc(p.Status.ContainerStatuses, func(c corev1.ContainerStatus) bool { return c.State.Running != nil })
}

func metricsURL(p corev1.Pod) string {
	host := p.Status.PodIP
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	return fmt.Sprintf("http://%s:%d/metrics", host, render.OpsPort)
}

// sameGeneration compares two generations of the store, of which one may be rounded.
func sameGeneration(a, b string) bool {
	if a == b {
		return true
	}
	x, err := strconv.ParseFloat(a, 64)
	y, err2 := strconv.ParseFloat(b, 64)
	return err == nil && err2 == nil && x == y
}

// suspend stops the instances and touches the database no more.
func (r *BotcoreReconciler) suspend(ctx context.Context, b *v1alpha1.Botcore, d *appsv1.Deployment) (outcome, error) {
	if gone, err := r.stop(ctx, b, d, "suspend is set"); err != nil || gone != nil {
		return ptr.Deref(gone, outcome{}), err
	}
	checkGone, err := r.clear(ctx, b, render.CheckJob(b.Name))
	if err != nil {
		return outcome{}, err
	}
	migrationGone, err := r.endMigration(ctx, b)
	if err != nil {
		return outcome{}, err
	}
	if !checkGone || !migrationGone {
		return outcome{phase: phaseStopping, reason: "WaitingForMigration", progressing: true, again: soon, message: "a Job on the database has to end first"}, nil
	}
	return outcome{phase: phaseSuspended, reason: "Suspended", message: "suspend is set, so no instance runs and the operator leaves the database alone", again: 0}, nil
}

// report puts an outcome into the status.
func (r *BotcoreReconciler) report(b *v1alpha1.Botcore, o outcome) {
	s := &b.Status
	s.ObservedGeneration, s.Phase = b.Generation, o.phase
	set := func(kind string, status bool, reason, message string) {
		condition(&s.Conditions, b.Generation, kind, status, reason, message)
	}
	set(v1alpha1.Ready, s.ReadyReplicas > 0, o.reason, o.message)
	if o.progressing {
		set(v1alpha1.Progressing, true, o.reason, o.message)
	} else {
		set(v1alpha1.Progressing, false, "Settled", "")
	}
	if o.degraded {
		set(v1alpha1.Degraded, true, o.reason, o.message)
		s.LastError = o.message
	} else {
		set(v1alpha1.Degraded, false, "Fine", "")
	}
	switch o.phase {
	case phaseRunning, phaseRolling:
		if len(s.Outdated) > 0 {
			set(v1alpha1.Migrated, false, o.reason, o.message)
		} else {
			set(v1alpha1.Migrated, true, "UpToDate", fmt.Sprintf("the tables are at schema version %d", s.SchemaVersion))
		}
	default:
		set(v1alpha1.Migrated, false, o.reason, o.message)
	}
}

// announce makes Events of what is news in the status.
func (r *BotcoreReconciler) announce(before, after *v1alpha1.Botcore) {
	if was, is := before.Status.StoreGeneration, after.Status.StoreGeneration; was != "" && is != "" && !sameGeneration(was, is) {
		r.Events.Eventf(after, nil, corev1.EventTypeNormal, "GenerationRaised", "Observe",
			"The store generation was raised from %s to %s, because the database was restored, failed over or is another one. Live readers load their threads again", was, is)
	}
	r.warn(after, before.Status.Conditions, after.Status.Conditions)
}

// warn makes an Event when something is wrong that wasn't before.
func (r *Base) warn(o client.Object, before, after []metav1.Condition) {
	find := func(all []metav1.Condition) (reason, message string) {
		for _, c := range all {
			if c.Type == v1alpha1.Degraded && c.Status == metav1.ConditionTrue {
				return c.Reason, c.Message
			}
		}
		return "", ""
	}
	was, _ := find(before)
	if is, message := find(after); is != "" && is != was {
		if is == "DowngradeRefused" || is == "OldLayout" {
			is = "UpgradeRefused"
		}
		if len(message) > 1000 { // what an Event can have
			message = strings.ToValidUTF8(message[:1000], "")
		}
		r.Events.Eventf(o, nil, corev1.EventTypeWarning, is, "Reconcile", "%s", message)
	}
}
