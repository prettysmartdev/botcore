package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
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
	"github.com/prettysmartdev/botcore/server/token"
)

// TokenReconciler makes tokens, rotates and revokes them.
//
// # What must hold
//
// A Secret must not have a token that the database doesn't know, and the database must
// not keep a token valid that nobody has. The token itself is in two places only: in
// this process, from the moment it is made, and in the Secret. Everybody else gets its
// id and its SHA-256, which are no secrets. A new token takes these steps, and each
// begins only once the one before it is stored:
//
//  1. Make a token, and store its id and hash in status.pending.
//  2. The Job stores them in the database.
//  3. Write the token into the Secret.
//  4. In one request, make it status.active, and put the one before it into
//     status.retiring, with the time after which it is revoked.
//  5. When that has come, and no runner pod is left that may have the old one, the Job
//     revokes it, and it leaves status.retiring.
//
// So whatever may be in the database is in the status before it gets there, and stays
// in the status until it is revoked. That is what makes every crash harmless:
//
//   - After 1 or 2, the token is lost with the process. The next one sees a pending id
//     that it has no token for and that isn't in the Secret. It moves the id to
//     status.retiring, to be revoked whether or not the Job had stored it, and starts over
//     with a new token. The Secret still has the old one, which is still valid.
//   - After 3, the Secret has the token that status.pending names. Its hash proves that,
//     so step 4 is all there is left to do. The old token is valid until then.
//   - After 4 or 5, nothing is lost. Revoking twice is the same as once.
//
// Adding a token after it was revoked would bring it back to life if botcore had never
// heard of it before. So both use one name for their Job: a Job to revoke can only be
// made once the one to add is gone with its pods. A Job that adds an id which the
// status doesn't have can only come from an operator that didn't know that it had lost
// its lease. Its id goes to status.retiring before the Job is deleted.
//
// Two operators at once, for a moment, are kept apart by the status: it can only be
// written by who has read its newest version. One of them wins step 1, and the other
// sees a pending id that it has no token for. It then starts over, and the winner
// finds its id gone when it looks before step 3. If it had just looked, the Secret gets
// a token that is about to be revoked. The hash shows that at the next look, and the
// token that is made then replaces it.
//
// # What people do to the Secret
//
// If it is deleted, or its token is changed, the operator makes a new token. It can't
// bring back the old one, which it never kept. The old one is revoked after the
// overlap, because pods that read it at their start still use it. A URL that was
// changed is just put right.
type TokenReconciler struct {
	Base
	// made has the tokens that aren't in a Secret yet, by the uid of their resource.
	made sync.Map // types.UID -> madeToken
	// jobs is held from the count of the Jobs until there is one more, so that there are
	// never more than tokenJobs.
	jobs sync.Mutex
}

type madeToken struct{ id, token string }

// String keeps a token out of a log that somebody may write one day.
func (madeToken) String() string { return "(a token)" }

const (
	finalizer = "botcore.prettysmart.dev/revoke"
	// tokenJobs is how many Jobs for tokens may run at once for an installation. Each has
	// a connection to its database.
	tokenJobs = 2
	// repairPause is the least time between two new tokens that nobody has asked for, so
	// that the operator and somebody who writes the Secret again and again don't make
	// thousands.
	repairPause = time.Minute
	// revokeFor is how long a deleted resource waits for its token to be revoked before
	// it says that it needs help.
	revokeFor = 10 * time.Minute
)

// The keys of the Secret.
const (
	tokenKey = "token"
	urlKey   = "url"
)

// +kubebuilder:rbac:groups=botcore.prettysmart.dev,resources=botcoretokens,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=botcore.prettysmart.dev,resources=botcoretokens/status,verbs=get;patch
// +kubebuilder:rbac:groups=botcore.prettysmart.dev,resources=botcoretokens/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;update

// SetupWithManager has the manager run it.
func (r *TokenReconciler) SetupWithManager(m ctrl.Manager) error {
	changed := predicate.Or[client.Object](predicate.GenerationChangedPredicate{}, predicate.AnnotationChangedPredicate{})
	return ctrl.NewControllerManagedBy(m).Named("botcoretoken").WithOptions(controller.Options{MaxConcurrentReconciles: workers}).
		For(&v1alpha1.BotcoreToken{}, builder.WithPredicates(changed)).
		Owns(&batchv1.Job{}).
		Owns(&corev1.Secret{}, builder.OnlyMetadata).
		Watches(&v1alpha1.Botcore{}, handler.EnqueueRequestsFromMapFunc(r.tokensOf)).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.usersOfKey)).
		Complete(r)
}

func (r *TokenReconciler) tokensOf(ctx context.Context, o client.Object) []reconcile.Request {
	all := &v1alpha1.BotcoreTokenList{}
	if err := r.Client.List(ctx, all, client.InNamespace(o.GetNamespace())); err != nil {
		log.FromContext(ctx).Error(err, "can't list tokens")
		return nil
	}
	var out []reconcile.Request
	for _, t := range all.Items {
		if t.Spec.Botcore.Name == o.GetName() {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&t)})
		}
	}
	return out
}

// usersOfKey finds the tokens of the installations whose key is in a Secret.
func (r *TokenReconciler) usersOfKey(ctx context.Context, o client.Object) []reconcile.Request {
	all := &v1alpha1.BotcoreList{}
	if err := r.Client.List(ctx, all, client.InNamespace(o.GetNamespace())); err != nil {
		log.FromContext(ctx).Error(err, "can't list installations")
		return nil
	}
	var out []reconcile.Request
	for _, b := range all.Items {
		if b.Spec.InstallationKeySecret.Name == o.GetName() {
			out = append(out, r.tokensOf(ctx, &b)...)
		}
	}
	return out
}

// Reconcile looks at one token.
func (r *TokenReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	t := &v1alpha1.BotcoreToken{}
	if err := r.Client.Get(ctx, req.NamespacedName, t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	before := t.DeepCopy()
	var out outcome
	var err error
	if t.DeletionTimestamp.IsZero() {
		if controllerutil.AddFinalizer(t, finalizer) {
			// Before there is any token that would have to be revoked.
			return ctrl.Result{RequeueAfter: time.Millisecond}, r.quiet(r.Client.Patch(ctx, t, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}), fieldOwner))
		}
		out, err = r.step(ctx, t)
	} else {
		if !controllerutil.ContainsFinalizer(t, finalizer) {
			return ctrl.Result{}, nil
		}
		var done bool
		if done, out, err = r.end(ctx, t); err == nil && done {
			r.made.Delete(t.UID)
			controllerutil.RemoveFinalizer(t, finalizer)
			t.Status = before.Status
			err := r.Client.Patch(ctx, t, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}), fieldOwner)
			if err == nil {
				r.tell(t, out.events)
			}
			return ctrl.Result{}, r.quiet(err)
		}
	}
	var taken *takenError
	switch {
	case errors.As(err, &taken):
		out = outcome{reason: "NameTaken", message: taken.Error(), degraded: true, again: calm}
	case refused(err):
		out = outcome{reason: "ObjectRefused", message: refusal(err), degraded: true, again: calm, ready: out.ready}
		if !t.DeletionTimestamp.IsZero() {
			out = r.stuck(t, "ObjectRefused", refusal(err), retiringIDs(t))
		}
	case apierrors.IsConflict(err):
		return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, nil
	case err != nil:
		return ctrl.Result{}, err
	}
	out.keepTrouble(t.Generation, before.Status.Conditions)
	r.report(t, out)
	earlier, had := r.made.Load(t.UID)
	if out.minted != nil {
		// Before the request: if its answer is lost, the token still belongs to what the
		// status has.
		r.made.Store(t.UID, *out.minted)
	}
	if err := r.patchStatus(ctx, before, t); err != nil {
		if apierrors.IsConflict(err) {
			if out.minted != nil {
				// It isn't in the status, but the one before it may be.
				r.made.Delete(t.UID)
				if had {
					r.made.Store(t.UID, earlier)
				}
			}
			return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, nil
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	r.tell(t, out.events)
	r.warn(t, before.Status.Conditions, t.Status.Conditions)
	return ctrl.Result{RequeueAfter: out.again}, nil
}

// quiet drops an error that says that the resource is gone. After a conflict there is
// another look, which the error asks for.
func (r *Base) quiet(err error) error { return client.IgnoreNotFound(err) }

func (r *TokenReconciler) report(t *v1alpha1.BotcoreToken, o outcome) {
	s := &t.Status
	s.ObservedGeneration = t.Generation
	set := func(kind string, status bool, reason, message string) {
		condition(&s.Conditions, t.Generation, kind, status, reason, message)
	}
	set(v1alpha1.Ready, o.ready, o.reason, o.message)
	if o.progressing {
		set(v1alpha1.Progressing, true, o.reason, o.message)
	} else {
		set(v1alpha1.Progressing, false, "Settled", "")
	}
	if o.degraded {
		set(v1alpha1.Degraded, true, o.reason, o.message)
	} else {
		set(v1alpha1.Degraded, false, "Fine", "")
	}
}

// installation is what Jobs for tokens of b run with: the image of the instances that
// run, because the tables fit that one. It is nil while they may be changing, and while
// the instances are of another database than the one that a Job would reach now.
func (r *Base) installation(ctx context.Context, b *v1alpha1.Botcore) (*v1alpha1.Installation, error) {
	d, err := r.deployment(ctx, b, b.Name)
	if err != nil || d == nil || b.Spec.Suspend || !strings.HasPrefix(d.Annotations[render.StateAnnotation], checkedState) {
		return nil, err
	}
	if now, err := r.identify(ctx, b, false); err != nil || now.missing != "" || now.differs(d) {
		return nil, err
	}
	in := render.Installation(b, d.Spec.Template.Spec.Containers[0].Image)
	return &in, nil
}

// grantOf is a checksum of what a token may do. Another one takes another token.
func grantOf(t *v1alpha1.BotcoreToken) string {
	s := t.Spec
	list := func(all []string) string {
		all = slices.Clone(all)
		slices.Sort(all)
		return checksum(all...)
	}
	return checksum(string(s.Kind), s.Scope, list(s.Verbs), list(s.Runtimes), list(s.Tenants), list(s.Spawns))
}

func (r *TokenReconciler) step(ctx context.Context, t *v1alpha1.BotcoreToken) (outcome, error) {
	t.Status.SecretName = render.TokenSecret(t)
	secret, held, err := r.secret(ctx, t)
	if err != nil {
		return outcome{}, err
	}
	out, err := r.next(ctx, t, secret, held)
	out.ready = out.ready || t.Status.Active != nil && t.Status.Active.SHA256 == held
	if err != nil {
		return out, err
	}
	return out, r.nameRuntimes(ctx, t, &out)
}

// nameRuntimes puts into the status what botcore's metrics call the runtimes of the active
// token. The names and the installation key are all that it takes. It is done at each look,
// and there is one when the Secret of the key changes, so the status follows that key.
// Without a key there is nothing in the status, rather than what an earlier key has made.
func (r *TokenReconciler) nameRuntimes(ctx context.Context, t *v1alpha1.BotcoreToken, out *outcome) error {
	a := t.Status.Active
	if t.Spec.Kind != v1alpha1.RunnerToken || a == nil || a.Grant != grantOf(t) {
		return nil // the spec has the runtimes of a token that is still to come
	}
	b := &v1alpha1.Botcore{}
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: t.Spec.Botcore.Name}, b); err != nil {
		return client.IgnoreNotFound(err)
	}
	key, trouble, err := r.installationKey(ctx, b)
	if err != nil {
		return err
	}
	a.RuntimeIDs = nil
	if trouble != nil {
		if out.reason == "Active" {
			out.message += ". It isn't known what botcore's metrics call the runtimes, so no pool can be scaled by them: " + trouble.message
		}
		return nil
	}
	for _, name := range t.Spec.Runtimes {
		a.RuntimeIDs = append(a.RuntimeIDs, key.RuntimeID(name))
	}
	return nil
}

// next does the next thing that there is to do. held is the SHA-256 of what is in the
// Secret.
func (r *TokenReconciler) next(ctx context.Context, t *v1alpha1.BotcoreToken, secret *corev1.Secret, held string) (outcome, error) {
	st := &t.Status
	b := &v1alpha1.Botcore{}
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: t.Spec.Botcore.Name}, b); err != nil {
		if apierrors.IsNotFound(err) {
			return outcome{reason: "BotcoreMissing", degraded: true, message: fmt.Sprintf("there is no Botcore %s", t.Spec.Botcore.Name)}, nil
		}
		return outcome{}, err
	}
	in, err := r.installation(ctx, b)
	if err != nil {
		return outcome{}, err
	}
	if b, err = r.served(ctx, b); err != nil {
		return outcome{}, err
	}
	if in == nil {
		return outcome{reason: "WaitingForBotcore", progressing: true, again: calm,
			message: fmt.Sprintf("the Botcore %s is not there yet, or changes its tables or its database, or is suspended", b.Name)}, nil
	}
	st.Installation = in

	if stray, err := r.adoptStray(ctx, t); err != nil || stray {
		return outcome{reason: "Repairing", progressing: true, again: soon, message: "a token of another operator is revoked"}, err
	}
	if p := st.Pending; p != nil {
		return r.issue(ctx, t, b, *in, secret, held)
	}

	why, repair := "", false
	switch a := st.Active; {
	case a == nil:
		why = "it is new"
	case secret == nil:
		why, repair = fmt.Sprintf("the Secret %s is gone, and nobody else has the token", st.SecretName), true
	case held != a.SHA256:
		why, repair = fmt.Sprintf("the token in the Secret %s was changed", st.SecretName), true
	case a.Grant != grantOf(t):
		why = "what it may do has changed"
	case a.Rotation != t.Spec.Rotation:
		why = "a rotation was asked for"
	}
	if why != "" {
		if a := st.Active; repair && a != nil {
			if left := repairPause - r.Clock.Since(a.Since.Time); left > 0 {
				return outcome{reason: "Repairing", degraded: true, progressing: true, again: left, message: why + ". There will be a new token soon"}, nil
			}
		}
		return r.begin(t, why, repair), nil
	}

	if string(secret.Data[urlKey]) != render.URL(b) {
		secret.Data[urlKey] = []byte(render.URL(b))
		if err := r.Client.Update(ctx, secret, fieldOwner); err != nil {
			return outcome{}, err
		}
	}
	fine := outcome{reason: "Active", message: fmt.Sprintf("the token %s is in the Secret %s", st.Active.ID, st.SecretName)}
	used, err := r.used(ctx, t)
	if err != nil {
		return outcome{}, err
	}
	for _, old := range st.Retiring {
		if pods := used[old.ID]; len(pods) > 0 && !old.RevokeAt.After(r.Clock.Now()) {
			fine.message += fmt.Sprintf(". An earlier one, %s, works until these pods have ended, which may have it: %s", old.ID, some(pods))
		}
	}
	if again, out, err := r.retire(ctx, t, *in, used); err != nil || out != nil {
		return ptr.Deref(out, outcome{}), err
	} else if again > 0 {
		fine.again = again
	}
	if g := b.Status.StoreGeneration; g != "" && !sameGeneration(g, st.Active.StoreGeneration) {
		return r.assure(ctx, t, *in, g, fine)
	}
	gone, err := r.clear(ctx, t, render.TokenJob(t.Name))
	if !gone {
		fine.again = soon
	}
	return fine, err
}

// secret returns the Secret of a token and the SHA-256 of what is in it, or nil.
func (r *TokenReconciler) secret(ctx context.Context, t *v1alpha1.BotcoreToken) (*corev1.Secret, string, error) {
	s := &corev1.Secret{}
	err := r.Live.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: render.TokenSecret(t)}, s)
	switch {
	case apierrors.IsNotFound(err):
		return nil, "", nil
	case err != nil:
		return nil, "", err
	case !metav1.IsControlledBy(s, t):
		return nil, "", &takenError{"Secret", s.Name}
	case !s.DeletionTimestamp.IsZero():
		return nil, "", nil
	}
	if s.Data == nil {
		s.Data = map[string][]byte{}
	}
	return s, token.Hash(string(s.Data[tokenKey])), nil
}

// begin is step 1. The caller writes the status, and only then is anything else done
// with the token.
func (r *TokenReconciler) begin(t *v1alpha1.BotcoreToken, why string, repair bool) outcome {
	id, secret := token.New()
	t.Status.Pending = &v1alpha1.IssuedToken{ID: id, SHA256: token.Hash(secret), Rotation: t.Spec.Rotation, Grant: grantOf(t), Since: metav1.NewTime(r.Clock.Now())}
	out := outcome{reason: "StoringToken", progressing: true, again: time.Millisecond, minted: &madeToken{id, secret},
		message: "the new token " + id + " is being stored: " + why}
	if old := t.Status.Active; old != nil {
		e := event{corev1.EventTypeNormal, "Rotating", "Rotate", fmt.Sprintf("The token %s is replaced by %s: %s", old.ID, id, why)}
		if repair {
			e.kind = corev1.EventTypeWarning
		}
		out.events = append(out.events, e)
	}
	return out
}

// drop gives a pending token up. It may be in the database, so it is to be revoked.
func (r *TokenReconciler) drop(t *v1alpha1.BotcoreToken, why string) outcome {
	id := t.Status.Pending.ID
	t.Status.Retiring = append(t.Status.Retiring, v1alpha1.RetiringToken{ID: id, RevokeAt: metav1.NewTime(r.Clock.Now())})
	t.Status.Pending = nil
	r.made.Delete(t.UID)
	return outcome{reason: "StoringToken", progressing: true, again: time.Millisecond, message: fmt.Sprintf("the token %s is given up, and there will be another one: %s", id, why)}
}

// issue goes on with a token that is pending: steps 2 to 4.
func (r *TokenReconciler) issue(ctx context.Context, t *v1alpha1.BotcoreToken, b *v1alpha1.Botcore, in v1alpha1.Installation, secret *corev1.Secret, held string) (outcome, error) {
	p := *t.Status.Pending
	if held == p.SHA256 {
		return r.activate(t, b), nil
	}
	v, _ := r.made.Load(t.UID)
	mine, ok := v.(madeToken)
	if !ok || mine.id != p.ID {
		return r.drop(t, "the operator that had it is gone"), nil
	}
	if p.Grant != grantOf(t) || p.Rotation != t.Spec.Rotation {
		return r.drop(t, "the resource has changed meanwhile"), nil
	}
	s, wait, err := r.runToken(ctx, t, in, render.AddToken(t, p.ID, p.SHA256))
	if err != nil || wait != nil {
		return ptr.Deref(wait, outcome{}), err
	}
	if s.answer == nil || s.answer.Code != render.ExitDone {
		if s.answer != nil && (s.answer.Code == render.ExitNeeded || s.answer.Code == render.ExitNewer) {
			return r.drop(t, "botcore has the id already"), nil
		}
		return r.jobFailed(ctx, t, "TokenNotStored", "the token can't be stored and is tried again: ", s)
	}

	// Step 3. Another operator could have given this token up in the meantime.
	now := &v1alpha1.BotcoreToken{}
	if err := r.Live.Get(ctx, client.ObjectKeyFromObject(t), now); err != nil {
		return outcome{}, err
	}
	if now.Status.Pending == nil || now.Status.Pending.ID != p.ID {
		return outcome{reason: "StoringToken", progressing: true, again: soon, message: "the status has changed meanwhile"}, nil
	}
	data := map[string][]byte{tokenKey: []byte(mine.token), urlKey: []byte(render.URL(b))}
	if secret == nil {
		secret = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: t.Namespace, Name: render.TokenSecret(t),
			Labels:      map[string]string{"app.kubernetes.io/part-of": "botcore", "app.kubernetes.io/managed-by": "botcore-operator", render.BotcoreLabel: b.Name},
			Annotations: map[string]string{render.TokenAnnotation: p.ID}}, Type: corev1.SecretTypeOpaque, Data: data}
		if err := controllerutil.SetControllerReference(t, secret, r.Scheme); err != nil {
			return outcome{}, err
		}
		err = r.Client.Create(ctx, secret, fieldOwner)
	} else {
		if secret.Annotations == nil {
			secret.Annotations = map[string]string{}
		}
		secret.Annotations[render.TokenAnnotation], secret.Data = p.ID, data
		// It fails if somebody has changed the Secret since it was read.
		err = r.Client.Update(ctx, secret, fieldOwner)
	}
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			return outcome{reason: "StoringToken", progressing: true, again: soon, message: "the Secret has just been made by somebody"}, nil
		}
		return outcome{}, err
	}
	return r.activate(t, b), nil
}

// activate is step 4. The caller writes the status.
func (r *TokenReconciler) activate(t *v1alpha1.BotcoreToken, b *v1alpha1.Botcore) outcome {
	st := &t.Status
	now := r.Clock.Now()
	e := event{corev1.EventTypeNormal, "Issued", "Issue", fmt.Sprintf("The token %s is in the Secret %s", st.Pending.ID, st.SecretName)}
	if old := st.Active; old != nil {
		overlap := 10 * time.Minute
		if t.Spec.Overlap != nil {
			overlap = t.Spec.Overlap.Duration
		}
		st.Retiring = append(st.Retiring, v1alpha1.RetiringToken{ID: old.ID, Since: &old.Since, RevokeAt: metav1.NewTime(now.Add(overlap))})
		e.reason, e.action = "Rotated", "Rotate"
		e.note = fmt.Sprintf("The Secret %s has the token %s. The old one, %s, works for %s more", st.SecretName, st.Pending.ID, old.ID, overlap)
	}
	st.Active, st.Pending = st.Pending, nil
	st.Active.Since, st.Active.StoreGeneration = metav1.NewTime(now), b.Status.StoreGeneration
	r.made.Delete(t.UID)
	return outcome{reason: "Active", again: time.Millisecond, ready: true, events: []event{e},
		message: fmt.Sprintf("the token %s is in the Secret %s", st.Active.ID, st.SecretName)}
}

// some names pods, but not hundreds of them.
func some(pods []corev1.Pod) string {
	var names []string
	for _, p := range pods {
		names = append(names, p.Name)
	}
	slices.Sort(names)
	if n := len(names) - 5; n > 0 {
		return fmt.Sprintf("%s and %d more", strings.Join(names[:5], ", "), n)
	}
	return strings.Join(names, ", ")
}

// used finds, for each retiring token of a pool, the runner pods that may have it and
// haven't ended. It asks only if one is about to be revoked. A pod that ends still needs
// its token, to finish its turns or to hand them back.
//
// A pod names the token that was active when its template was made, but its container reads
// the Secret when it starts, which can be much later. So it may have that token or any that
// came into the Secret after it. One that names a token that nobody knows any more may have
// each of them.
func (r *TokenReconciler) used(ctx context.Context, t *v1alpha1.BotcoreToken) (map[string][]corev1.Pod, error) {
	due := func(o v1alpha1.RetiringToken) bool { return !o.RevokeAt.After(r.Clock.Now()) }
	pool := metav1.GetControllerOf(t)
	if t.Spec.Kind != v1alpha1.RunnerToken || pool == nil || pool.Kind != "RunnerPool" || !slices.ContainsFunc(t.Status.Retiring, due) {
		return nil, nil
	}
	list := &corev1.PodList{}
	if err := r.Live.List(ctx, list, client.InNamespace(t.Namespace), client.MatchingLabels(render.PoolSelector(pool.Name))); err != nil {
		return nil, err
	}
	out := map[string][]corev1.Pod{}
	for _, p := range list.Items {
		id := p.Annotations[render.TokenAnnotation]
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || t.Status.Active != nil && t.Status.Active.ID == id {
			continue
		}
		first := slices.IndexFunc(t.Status.Retiring, func(o v1alpha1.RetiringToken) bool { return o.ID == id })
		for _, o := range t.Status.Retiring[max(first, 0):] {
			if o.ID == id || o.Since != nil {
				out[o.ID] = append(out[o.ID], p)
			}
		}
	}
	return out, nil
}

// retire is step 5, for the first token whose time has come and that no pod uses. If there
// is nothing to do now, it returns when there will be.
func (r *TokenReconciler) retire(ctx context.Context, t *v1alpha1.BotcoreToken, in v1alpha1.Installation, used map[string][]corev1.Pod) (time.Duration, *outcome, error) {
	st := &t.Status
	next := time.Duration(0)
	for i, old := range st.Retiring {
		left := old.RevokeAt.Sub(r.Clock.Now())
		if len(used[old.ID]) > 0 {
			left = max(left, calm)
		}
		if left > 0 {
			if next == 0 || left < next {
				next = left
			}
			continue
		}
		s, wait, err := r.runToken(ctx, t, in, render.RevokeToken(old.ID))
		if err != nil || wait != nil {
			return 0, wait, err
		}
		if s.answer == nil || s.answer.Code != render.ExitDone {
			out, err := r.jobFailed(ctx, t, "NotRevoked", fmt.Sprintf("the token %s can't be revoked and is still valid. It is tried again: ", old.ID), s)
			return 0, &out, err
		}
		st.Retiring = slices.Delete(st.Retiring, i, i+1)
		return 0, &outcome{reason: "Active", again: time.Millisecond, message: "the token " + old.ID + " is revoked",
			events: []event{{corev1.EventTypeNormal, "Revoked", "Revoke", "The token " + old.ID + " is revoked"}}}, nil
	}
	return next, nil, nil
}

// assure stores the active token again after the store generation has changed. A database
// that was restored may be from before the token. If it knows it, nothing happens there.
func (r *TokenReconciler) assure(ctx context.Context, t *v1alpha1.BotcoreToken, in v1alpha1.Installation, generation string, fine outcome) (outcome, error) {
	const why = "the database was restored or failed over"
	a := t.Status.Active
	c := render.AddToken(t, a.ID, a.SHA256)
	s, wait, err := r.runToken(ctx, t, in, c)
	if err != nil {
		return outcome{}, err
	}
	if wait != nil {
		wait.message = why + ", so the database is asked whether it has the token " + a.ID + ". " + wait.message
		return *wait, nil
	}
	switch {
	case s.answer != nil && s.answer.Code == render.ExitDone:
		a.StoreGeneration = generation
		fine.again = soon
		return fine, nil
	case s.answer != nil && (s.answer.Code == render.ExitNewer || s.answer.Code == render.ExitNeeded):
		// It doesn't work, so it isn't active, and the next look makes another one.
		st := &t.Status
		st.Retiring = append(st.Retiring, v1alpha1.RetiringToken{ID: a.ID, Since: &a.Since, RevokeAt: metav1.NewTime(r.Clock.Now())})
		st.Active = nil
		return outcome{reason: "StoringToken", progressing: true, again: time.Millisecond, message: "the token " + a.ID + " is replaced, because the database that was restored has it as revoked",
			events: []event{{corev1.EventTypeWarning, "Rotating", "Rotate", "The token " + a.ID + " is replaced: the database that was restored has it as revoked"}}}, nil
	}
	return r.jobFailed(ctx, t, "TokenNotStored", why+", and the database can't be asked whether it has the token: ", s)
}

// runToken has a Job run a command. It returns how the Job ended, or what to wait for.
func (r *TokenReconciler) runToken(ctx context.Context, t *v1alpha1.BotcoreToken, in v1alpha1.Installation, c render.Command) (jobState, *outcome, error) {
	wait := func(message string) *outcome {
		return &outcome{reason: "StoringToken", progressing: true, again: soon, message: message}
	}
	job := render.TokenJobFor(t, in, c)
	if err := r.Live.Get(ctx, client.ObjectKeyFromObject(job), &batchv1.Job{}); apierrors.IsNotFound(err) {
		r.jobs.Lock()
		defer r.jobs.Unlock()
		all := &batchv1.JobList{}
		if err := r.Live.List(ctx, all, client.InNamespace(t.Namespace), client.HasLabels{render.TokenJobLabel}, client.MatchingLabels{render.BotcoreLabel: t.Spec.Botcore.Name}); err != nil {
			return jobState{}, nil, err
		}
		if n := len(slices.DeleteFunc(all.Items, func(j batchv1.Job) bool { return jobEnded(&j) })); n >= tokenJobs {
			return jobState{}, wait(fmt.Sprintf("%d other tokens of this installation come first", n)), nil
		}
	}
	s, err := r.run(ctx, t, job)
	if errors.Is(err, errOtherJob) {
		// One that adds something may be needed no longer, but it has to be gone with its pod
		// before anything else happens to its token.
		_, err := r.clear(ctx, t, job.Name)
		return jobState{}, wait("an earlier Job has to end first"), err
	}
	if err != nil {
		return jobState{}, nil, err
	}
	if !s.done {
		out := wait("a Job works on the database" + trouble(s))
		out.degraded, out.again = s.trouble != "", calm
		return jobState{}, out, nil
	}
	return s, nil, nil
}

// jobFailed says what went wrong, and has the Job made again after a while.
func (r *TokenReconciler) jobFailed(ctx context.Context, t *v1alpha1.BotcoreToken, reason, what string, s jobState) (outcome, error) {
	out := outcome{reason: reason, degraded: true, progressing: true, message: what + s.trouble}
	if left := retryJob - r.Clock.Since(s.ended); left > 0 {
		out.again = left
		return out, nil
	}
	out.again = soon
	_, err := r.clear(ctx, t, render.TokenJob(t.Name))
	return out, err
}

// adoptStray looks for a Job that adds a token which the status doesn't have, and has
// that token revoked.
func (r *TokenReconciler) adoptStray(ctx context.Context, t *v1alpha1.BotcoreToken) (bool, error) {
	j := &batchv1.Job{}
	if err := r.Live.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: render.TokenJob(t.Name)}, j); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	id, adds := strings.CutPrefix(j.Annotations[render.JobAnnotation], "add:")
	if !adds || !metav1.IsControlledBy(j, t) || token.CheckID(id) != nil {
		return false, nil
	}
	st := &t.Status
	if st.Active != nil && st.Active.ID == id || st.Pending != nil && st.Pending.ID == id ||
		slices.ContainsFunc(st.Retiring, func(o v1alpha1.RetiringToken) bool { return o.ID == id }) {
		return false, nil
	}
	// The cache may be behind, and the id is one of our own. The status is only written if
	// nobody has changed it since.
	st.Retiring = append(st.Retiring, v1alpha1.RetiringToken{ID: id, RevokeAt: metav1.NewTime(r.Clock.Now())})
	return true, nil
}

func retiringIDs(t *v1alpha1.BotcoreToken) string {
	var ids []string
	for _, o := range t.Status.Retiring {
		ids = append(ids, o.ID)
	}
	return strings.Join(ids, ", ")
}

// end revokes all tokens of a resource that is deleted. done says that it may go.
func (r *TokenReconciler) end(ctx context.Context, t *v1alpha1.BotcoreToken) (done bool, _ outcome, _ error) {
	st := &t.Status
	left := func() string { return retiringIDs(t) }
	if stray, err := r.adoptStray(ctx, t); err != nil {
		return false, outcome{}, err
	} else if !stray {
		now := metav1.NewTime(r.Clock.Now())
		for _, p := range []*v1alpha1.IssuedToken{st.Active, st.Pending} {
			if p != nil {
				st.Retiring = append(st.Retiring, v1alpha1.RetiringToken{ID: p.ID, Since: &p.Since, RevokeAt: now})
			}
		}
		st.Active, st.Pending = nil, nil
		for i := range st.Retiring {
			if st.Retiring[i].RevokeAt.After(now.Time) {
				st.Retiring[i].RevokeAt = now
			}
		}
	}
	if len(st.Retiring) == 0 && st.Active == nil && st.Pending == nil {
		return true, outcome{}, nil
	}
	if t.Annotations[v1alpha1.ForceDelete] == "true" {
		log.FromContext(ctx).Info("a resource goes although its tokens weren't revoked, because its annotation says so", "tokens", left())
		r.Events.Eventf(t, nil, corev1.EventTypeWarning, "NotRevoked", "Revoke", "These tokens may still be valid, because %s is set: %s", v1alpha1.ForceDelete, left())
		return true, outcome{}, nil
	}
	if ends, err := r.ends(ctx, t.Namespace); err != nil {
		return false, outcome{}, err
	} else if ends {
		// No Job can be made here any more, and the namespace would wait for ever.
		log.FromContext(ctx).Info("the namespace goes, so these tokens can't be revoked from here. Revoke them with the botcore CLI if the database stays", "tokens", left())
		return true, outcome{}, nil
	}

	used, err := r.used(ctx, t)
	if err != nil {
		return false, outcome{}, err
	}
	for _, o := range st.Retiring {
		if len(used[o.ID]) == 0 {
			continue
		}
		if wait, err := r.poolGoes(ctx, t); err != nil {
			return false, outcome{}, err
		} else if wait {
			return false, r.waitForPods(t, o.ID, used[o.ID]), nil
		}
		used = nil
		break
	}

	// What runs now knows best how to reach the database. Without it there is what the
	// last Job ran with.
	in := st.Installation
	b := &v1alpha1.Botcore{}
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: t.Spec.Botcore.Name}, b); err == nil {
		now, err := r.installation(ctx, b)
		if err != nil {
			return false, outcome{}, err
		}
		if in != nil && now == nil && b.DeletionTimestamp.IsZero() {
			if out, err := r.unreachable(ctx, t, in, left()); err != nil || out != nil {
				return false, ptr.Deref(out, outcome{}), err
			}
			return false, r.stuck(t, "WaitingForBotcore", "the Botcore changes its tables or its database, or is suspended", left()), nil
		}
		if now != nil {
			in = now
		}
	} else if !apierrors.IsNotFound(err) {
		return false, outcome{}, err
	} else if in != nil {
		in = in.DeepCopy()
		in.ServiceAccountName = "" // it went with the Botcore
	}
	if in == nil {
		// No Job has ever run, so the database can't have a token.
		return true, outcome{}, nil
	}
	if out, err := r.unreachable(ctx, t, in, left()); err != nil || out != nil {
		return false, ptr.Deref(out, outcome{}), err
	}
	_, out, err := r.retire(ctx, t, *in, used)
	if err != nil {
		return false, outcome{}, err
	}
	if out.degraded {
		return false, r.stuck(t, out.reason, out.message, left()), nil
	}
	out.reason, out.message = "Revoking", "the tokens are being revoked: "+left()
	return len(st.Retiring) == 0 && st.Active == nil && st.Pending == nil, *out, nil
}

// poolGoes reports whether the pods of a token that is deleted are about to end, because
// their pool is deleted too. If only the token is deleted, the pool goes on and waits for
// the next one, whose name isn't free before this one is gone. So whoever deletes only
// the token has it revoked at once.
func (r *TokenReconciler) poolGoes(ctx context.Context, t *v1alpha1.BotcoreToken) (bool, error) {
	owner := metav1.GetControllerOf(t)
	if owner == nil || owner.Kind != "RunnerPool" {
		return false, nil
	}
	p := &v1alpha1.RunnerPool{}
	if err := r.Live.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: owner.Name}, p); err != nil {
		return apierrors.IsNotFound(err), client.IgnoreNotFound(err)
	}
	return p.UID != owner.UID || !p.DeletionTimestamp.IsZero(), nil
}

// waitForPods is for a token of a pool that is deleted. Its pods get the time that they
// have to end. After that somebody has to look.
func (r *TokenReconciler) waitForPods(t *v1alpha1.BotcoreToken, id string, pods []corev1.Pod) outcome {
	out := outcome{reason: "WaitingForPods", progressing: true, again: pollEvery,
		message: fmt.Sprintf("the token %s is revoked when these pods have ended, which may have it: %s", id, some(pods))}
	if slices.ContainsFunc(pods, func(p corev1.Pod) bool {
		end := t.DeletionTimestamp // from when on it should have been told to stop
		if p.DeletionTimestamp != nil {
			end = p.DeletionTimestamp // when it should have ended at the latest
		}
		return r.Clock.Since(end.Time) > revokeFor
	}) {
		out.degraded, out.again = true, calm
		out.message += fmt.Sprintf(". That takes longer than it may: look at their nodes. To revoke it now all the same: botcore token revoke %s", id)
	}
	return out
}

// unreachable says that the Secret is gone that a Job would reach the database with.
func (r *TokenReconciler) unreachable(ctx context.Context, t *v1alpha1.BotcoreToken, in *v1alpha1.Installation, ids string) (*outcome, error) {
	m := &metav1.PartialObjectMetadata{}
	m.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	err := r.Live.Get(ctx, client.ObjectKey{Namespace: t.Namespace, Name: in.URLSecret.Name}, m)
	if apierrors.IsNotFound(err) {
		return ptr.To(r.stuck(t, "SecretMissing", "there is no Secret "+in.URLSecret.Name+", which the database is reached with", ids)), nil
	}
	return nil, err
}

// ends reports whether a namespace is being deleted. It asks by trying to make something
// in it, which stores nothing. To read the namespace itself would need a right that an
// operator for some namespaces only can't have.
func (r *TokenReconciler) ends(ctx context.Context, namespace string) (bool, error) {
	err := r.Client.Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, GenerateName: "botcore-operator-"}}, client.DryRunAll, fieldOwner)
	if apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause) || apierrors.IsNotFound(err) {
		return true, nil
	}
	if refused(err) {
		return false, nil // by a quota, for example. That is no sign that it goes
	}
	return false, err
}

// stuck is for a token that can't be revoked. It goes on trying, and says after a while
// how to get rid of it.
func (r *TokenReconciler) stuck(t *v1alpha1.BotcoreToken, reason, message, ids string) outcome {
	out := outcome{reason: reason, message: fmt.Sprintf("the tokens %s can't be revoked: %s", ids, message), degraded: true, progressing: true, again: calm}
	if r.Clock.Since(t.DeletionTimestamp.Time) > revokeFor {
		out.reason, out.again = "RevokeFailed", retryRefused
		out.message += fmt.Sprintf(". If the database is gone for good, let this resource go with the annotation %s=true. If not, revoke them yourself first: botcore token revoke ID", v1alpha1.ForceDelete)
	}
	return out
}
