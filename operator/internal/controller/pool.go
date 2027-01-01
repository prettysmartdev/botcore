package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	ctrlevent "sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
	"github.com/prettysmartdev/botcore/operator/internal/render"
	"github.com/prettysmartdev/botcore/operator/internal/scaling"
)

// PoolReconciler runs pools of runners.
//
// It makes a BotcoreToken for each pool, which TokenReconciler takes care of, and a
// Deployment whose pods have the id of the token in an annotation. So when the token
// is rotated, the pods are replaced, and the old one works until they have ended.
//
// Who sets the number of pods goes by the mode. In the mode Operator, it is this
// reconciler, by what is queued: see package scaling. In the modes KEDA and HPA it
// makes what those need and leaves the number alone. Either way, fewer pods only means a
// lower number of replicas: Kubernetes asks a pod to stop, and its runner finishes its
// turns or gives them back.
type PoolReconciler struct {
	Base
	loads Loads
	// settled has what was applied last for each pool, by its uid. It only saves asking
	// the API every few seconds for what hasn't changed.
	settled sync.Map // types.UID -> applied
}

type applied struct {
	what       string
	generation int64 // of the Deployment after it
	at         time.Time
}

// applyAgain is how often everything is applied although nothing seems to have changed.
const applyAgain = 5 * time.Minute

// +kubebuilder:rbac:groups=botcore.prettysmart.dev,resources=runnerpools,verbs=get;list;watch
// +kubebuilder:rbac:groups=botcore.prettysmart.dev,resources=runnerpools/status,verbs=get;patch
// +kubebuilder:rbac:groups=botcore.prettysmart.dev,resources=runnerpools/finalizers,verbs=update
// +kubebuilder:rbac:groups=keda.sh,resources=scaledobjects,verbs=get;create;patch;delete

// SetupWithManager has the manager run it.
func (r *PoolReconciler) SetupWithManager(m ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(m).Named("runnerpool").WithOptions(controller.Options{MaxConcurrentReconciles: workers}).
		For(&v1alpha1.RunnerPool{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&v1alpha1.BotcoreToken{}).Owns(&appsv1.Deployment{}).Owns(&corev1.ServiceAccount{}).
		Owns(&autoscalingv2.HorizontalPodAutoscaler{}).Owns(&networkingv1.NetworkPolicy{}).
		Watches(&v1alpha1.Botcore{}, handler.EnqueueRequestsFromMapFunc(r.poolsOf), builder.WithPredicates(predicate.Funcs{UpdateFunc: func(e ctrlevent.UpdateEvent) bool {
			was, is := e.ObjectOld.(*v1alpha1.Botcore), e.ObjectNew.(*v1alpha1.Botcore)
			return was.Generation != is.Generation || was.Status.URL != is.Status.URL
		}})).
		Complete(r)
}

func (r *PoolReconciler) poolsOf(ctx context.Context, o client.Object) []reconcile.Request {
	all := &v1alpha1.RunnerPoolList{}
	if err := r.Client.List(ctx, all, client.InNamespace(o.GetNamespace())); err != nil {
		log.FromContext(ctx).Error(err, "can't list pools")
		return nil
	}
	var out []reconcile.Request
	for _, p := range all.Items {
		if p.Spec.Botcore.Name == o.GetName() {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&p)})
		}
	}
	return out
}

// Reconcile looks at one pool.
func (r *PoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	p := &v1alpha1.RunnerPool{}
	if err := r.Client.Get(ctx, req.NamespacedName, p); err != nil {
		if apierrors.IsNotFound(err) {
			r.settled.Clear() // it only costs applying the others once more
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !p.DeletionTimestamp.IsZero() {
		// The token goes with the pool and is revoked then. See TokenReconciler.
		return ctrl.Result{}, nil
	}
	before := p.DeepCopy()
	out, err := r.step(ctx, p)
	var taken *takenError
	switch {
	case errors.As(err, &taken):
		out, err = outcome{reason: "NameTaken", message: taken.Error(), degraded: true, again: calm}, nil
	case refused(err):
		p.Status.Pods = fmt.Sprintf("%d/%d", p.Status.ReadyReplicas, p.Status.Replicas)
		out, err = outcome{reason: "ObjectRefused", message: refusal(err) + ". What runs is left alone, and scaled as before", degraded: true, again: calm, ready: p.Status.ReadyReplicas > 0}, nil
	case errors.Is(err, errAsked):
		return ctrl.Result{RequeueAfter: time.Second}, nil
	case apierrors.IsConflict(err):
		return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, nil
	case err != nil:
		return ctrl.Result{}, err
	}
	p.Status.ObservedGeneration = p.Generation
	set := func(kind string, status bool, reason, message string) {
		condition(&p.Status.Conditions, p.Generation, kind, status, reason, message)
	}
	set(v1alpha1.Ready, out.ready, out.reason, out.message)
	if out.progressing {
		set(v1alpha1.Progressing, true, out.reason, out.message)
	} else {
		set(v1alpha1.Progressing, false, "Settled", "")
	}
	if out.degraded {
		set(v1alpha1.Degraded, true, out.reason, out.message)
	} else {
		set(v1alpha1.Degraded, false, "Fine", "")
	}
	if err := r.patchStatus(ctx, before, p); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, nil
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	r.tell(p, out.events)
	r.warn(p, before.Status.Conditions, p.Status.Conditions)
	return ctrl.Result{RequeueAfter: out.again}, nil
}

func (r *PoolReconciler) step(ctx context.Context, p *v1alpha1.RunnerPool) (outcome, error) {
	name := render.PoolWorkload(p.Name)
	d := &appsv1.Deployment{}
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, d); apierrors.IsNotFound(err) {
		d = nil
	} else if err != nil {
		return outcome{}, err
	} else if !metav1.IsControlledBy(d, p) {
		return outcome{}, &takenError{"Deployment", name}
	}
	p.Status.Replicas, p.Status.ReadyReplicas, p.Status.Pods = 0, 0, "0/0"
	if d != nil {
		p.Status.Replicas, p.Status.ReadyReplicas = d.Status.Replicas, d.Status.ReadyReplicas
	}
	b := &v1alpha1.Botcore{}
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: p.Spec.Botcore.Name}, b); err != nil {
		if apierrors.IsNotFound(err) {
			return outcome{reason: "BotcoreMissing", degraded: true, message: fmt.Sprintf("there is no Botcore %s. What runs is left alone", p.Spec.Botcore.Name)}, nil
		}
		return outcome{}, err
	}
	b, err := r.served(ctx, b)
	if err != nil {
		return outcome{}, err
	}

	wantToken := render.PoolToken(p)
	t := &v1alpha1.BotcoreToken{}
	if err := r.Client.Get(ctx, client.ObjectKeyFromObject(wantToken), t); client.IgnoreNotFound(err) != nil {
		return outcome{}, err
	}
	// Pods of a changed pool start only with the token that is made for it. What is read
	// here can be old, so it is compared with what the pool wants and not with itself.
	settled := t.Status.Active != nil && t.Status.Pending == nil && t.Status.Active.Grant == grantOf(wantToken) &&
		t.Status.Active.Rotation == t.Spec.Rotation && isTrue(t.Status.Conditions, v1alpha1.Ready) && t.DeletionTimestamp.IsZero()

	replicas, load, err := r.scale(ctx, p, b, d, t)
	if err != nil {
		return outcome{}, err
	}
	resize := func() error {
		if d == nil || ptr.Deref(d.Spec.Replicas, 1) == replicas {
			return nil
		}
		after := d.DeepCopy()
		after.Spec.Replicas = &replicas
		return r.Client.Patch(ctx, after, client.MergeFromWithOptions(d, client.MergeFromWithOptimisticLock{}), fieldOwner)
	}
	if settled {
		err = r.applyAll(ctx, p, b, d, t, replicas)
	} else {
		err = r.apply(ctx, p, wantToken)
	}
	if err != nil && !refused(err) {
		return outcome{}, err
	}
	if err != nil || !settled {
		// The pods that run have turns that wait for them all the same.
		if rerr := resize(); rerr != nil {
			return outcome{}, rerr
		}
		if err != nil {
			return outcome{}, err
		}
	}
	if settled {
		p.Status.TokenID = t.Status.Active.ID
	}
	out := r.judge(p, d, replicas, settled)
	if d != nil && ptr.Deref(d.Spec.Replicas, 1) != replicas {
		out.events = append(out.events, event{corev1.EventTypeNormal, "Scaled", "Scale",
			fmt.Sprintf("%d pods in place of %d: %s", replicas, ptr.Deref(d.Spec.Replicas, 1), load)})
	}
	out.again = calm
	if out.progressing && settled {
		if err := r.gettingOn(ctx, &out, p.Namespace, render.PoolSelector(p.Name), false); err != nil {
			return outcome{}, err
		}
	}
	switch p.Spec.Scaling.Mode {
	case v1alpha1.ScaleByOperator, "":
		out.again = pollEvery
	case v1alpha1.ScaleByKEDA, v1alpha1.ScaleByHPA:
		if err := r.delegate(ctx, p, b, t, &out); err != nil {
			return outcome{}, err
		}
	case v1alpha1.ScaleByNobody:
		condition(&p.Status.Conditions, p.Generation, v1alpha1.Scaling, false, "Off", "the mode is None, so there are always scaling.min pods")
	}
	return out, nil
}

// judge says how the pool is.
func (r *PoolReconciler) judge(p *v1alpha1.RunnerPool, d *appsv1.Deployment, replicas int32, settled bool) outcome {
	p.Status.Pods = fmt.Sprintf("%d/%d", p.Status.ReadyReplicas, replicas)
	if !settled {
		return outcome{reason: "WaitingForToken", progressing: true, ready: p.Status.ReadyReplicas > 0, message: "the token of the runners isn't there yet. The BotcoreToken " + render.PoolWorkload(p.Name) + " says why"}
	}
	out := outcome{reason: "Running", ready: true, message: "all pods run"}
	switch {
	case d == nil:
		return outcome{reason: "Starting", progressing: true, ready: replicas == 0, message: "the runners start"}
	case replicas == 0:
		out.reason, out.message = "Idle", "nothing is queued, so there is no pod"
	case d.Status.ObservedGeneration < d.Generation || d.Status.UpdatedReplicas < replicas || d.Status.Replicas > d.Status.UpdatedReplicas:
		out.reason, out.progressing, out.ready = "Rolling", true, p.Status.ReadyReplicas > 0
		out.message = fmt.Sprintf("%d of %d pods are up to date", d.Status.UpdatedReplicas, replicas)
	case p.Status.ReadyReplicas < replicas:
		out.reason, out.progressing, out.ready = "Starting", true, p.Status.ReadyReplicas > 0
		out.message = fmt.Sprintf("%d of %d pods are ready", p.Status.ReadyReplicas, replicas)
	}
	for _, c := range d.Status.Conditions {
		if c.Type == appsv1.DeploymentProgressing && c.Status == corev1.ConditionFalse || c.Type == appsv1.DeploymentReplicaFailure && c.Status == corev1.ConditionTrue {
			out.degraded = true
			out.message += ". Kubernetes says: " + c.Message
		}
	}
	return out
}

// scale returns how many pods the Deployment should be given now, and why.
func (r *PoolReconciler) scale(ctx context.Context, p *v1alpha1.RunnerPool, b *v1alpha1.Botcore, d *appsv1.Deployment, t *v1alpha1.BotcoreToken) (int32, string, error) {
	s, st := p.Spec.Scaling, &p.Status
	least, most := ptr.Deref(s.Min, 1), cmp.Or(s.Max, 10)
	current := least
	if d != nil {
		current = ptr.Deref(d.Spec.Replicas, 1)
	}
	if s.Mode != v1alpha1.ScaleByOperator && s.Mode != "" {
		st.QueuedTurns, st.OldestQueued, st.ScaleDownSince, st.ScaleDownTo = nil, "", nil, nil
		if s.Mode == v1alpha1.ScaleByNobody {
			return least, "the mode is None", nil
		}
		return current, "", nil // somebody else decides
	}

	policy := scaling.Policy{Min: least, Max: most, Slots: render.Slots(p),
		MaxWait: time.Duration(ptr.Deref(s.MaxWaitSeconds, 60)) * time.Second, Down: time.Duration(ptr.Deref(s.ScaleDownAfterSeconds, 300)) * time.Second}
	var window scaling.Window
	if st.ScaleDownSince != nil {
		window = scaling.Window{Since: st.ScaleDownSince.Time, To: ptr.Deref(st.ScaleDownTo, 0)}
	}
	ids, err := runtimeIDs(p, b, t)
	var load scaling.Load
	if err == nil {
		load, err = r.queued(ctx, b, ids)
	}
	if errors.Is(err, errAsked) {
		return 0, "", err
	} else if err != nil {
		if ctx.Err() != nil {
			return 0, "", ctx.Err()
		}
		condition(&st.Conditions, p.Generation, v1alpha1.Scaling, false, "NumbersMissing",
			"nobody knows what is queued, so the number of pods stays: "+err.Error())
		st.QueuedTurns, st.OldestQueued = nil, ""
		n, _ := policy.Decide(r.Clock.Now(), current, nil, window)
		st.ScaleDownSince, st.ScaleDownTo = nil, nil
		return n, "scaling.min or scaling.max has changed", nil
	}
	condition(&st.Conditions, p.Generation, v1alpha1.Scaling, true, "Known", "the pool is scaled by what is queued")
	st.QueuedTurns, st.OldestQueued = ptr.To(load.Ready), ""
	if load.Ready > 0 {
		st.OldestQueued = load.Oldest.Round(time.Second).String()
	}
	n, window := policy.Decide(r.Clock.Now(), current, &load, window)
	st.ScaleDownSince, st.ScaleDownTo = nil, nil
	if !window.Since.IsZero() {
		st.ScaleDownSince, st.ScaleDownTo = ptr.To(metav1.NewTime(window.Since)), ptr.To(window.To)
	}
	return n, fmt.Sprintf("%d turns wait, the oldest for %s, and %d run", load.Ready, load.Oldest.Round(time.Second), load.Running), nil
}

func (r *PoolReconciler) applyAll(ctx context.Context, p *v1alpha1.RunnerPool, b *v1alpha1.Botcore, d *appsv1.Deployment, t *v1alpha1.BotcoreToken, replicas int32) error {
	want := render.Runners(p, b, t.Status.Active.ID, replicas)
	raw, err := json.Marshal([]any{want, render.PoolNetworkPolicy(p), render.PoolAccount(p), render.PoolToken(p), p.Spec.Scaling.Mode, t.Generation})
	if err != nil {
		return err
	}
	now := applied{what: checksum(string(raw)), at: r.Clock.Now()}
	if d != nil && ptr.Deref(d.Spec.Replicas, 1) == replicas {
		if v, ok := r.settled.Load(p.UID); ok && v.(applied).what == now.what && v.(applied).generation == d.Generation && now.at.Sub(v.(applied).at) < applyAgain {
			return nil
		}
	}
	if err := r.apply(ctx, p, render.PoolToken(p)); err != nil {
		return err
	}
	// Two autoscalers would fight over the number.
	mode := p.Spec.Scaling.Mode
	if err := r.stopScaling(ctx, p, mode != v1alpha1.ScaleByKEDA, mode != v1alpha1.ScaleByHPA); err != nil {
		return err
	}
	name := metav1.ObjectMeta{Namespace: p.Namespace, Name: render.PoolWorkload(p.Name)}
	for _, o := range []struct{ want, none client.Object }{
		{render.PoolAccount(p), &corev1.ServiceAccount{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"}, ObjectMeta: name}},
		{render.PoolNetworkPolicy(p), &networkingv1.NetworkPolicy{TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"}, ObjectMeta: name}},
	} {
		var err error
		if o.want != nil {
			err = r.apply(ctx, p, o.want)
		} else {
			err = r.remove(ctx, p, o.none)
		}
		if err != nil {
			return err
		}
	}
	if d != nil {
		want.ResourceVersion = d.ResourceVersion
	}
	generation, err := r.applyGeneration(ctx, p, want)
	if err != nil {
		return err
	}
	now.generation = generation
	r.settled.Store(p.UID, now)
	return nil
}

// delegate makes what an autoscaler needs that isn't the operator.
func (r *PoolReconciler) delegate(ctx context.Context, p *v1alpha1.RunnerPool, b *v1alpha1.Botcore, t *v1alpha1.BotcoreToken, out *outcome) error {
	keda := p.Spec.Scaling.Mode == v1alpha1.ScaleByKEDA
	set := func(ok bool, reason, message string) {
		condition(&p.Status.Conditions, p.Generation, v1alpha1.Scaling, ok, reason, message)
	}
	// What is there stays until something better is known.
	ids, err := runtimeIDs(p, b, t)
	if err != nil {
		set(false, "NumbersMissing", err.Error())
		out.again = pollEvery
		return nil
	}
	var want client.Object = render.PoolAutoscaler(p, ids)
	if keda {
		want = render.ScaledObject(p, ids)
	}
	if err := r.apply(ctx, p, want); err != nil {
		if apimeta.IsNoMatchError(err) || apierrors.IsNotFound(err) && keda {
			set(false, "KEDAMissing", "the cluster has no ScaledObject of KEDA, so nobody scales the pool")
			out.degraded = true
			out.message += ". KEDA isn't installed"
			return nil
		}
		return err
	}
	set(true, "Delegated", fmt.Sprintf("%s scales the pool by the runtimes %s", map[bool]string{true: "KEDA", false: "a HorizontalPodAutoscaler"}[keda], strings.Join(ids, ", ")))
	return nil
}

// stopScaling takes away what another mode has made.
func (r *PoolReconciler) stopScaling(ctx context.Context, p *v1alpha1.RunnerPool, keda, hpa bool) error {
	name := metav1.ObjectMeta{Namespace: p.Namespace, Name: render.PoolWorkload(p.Name)}
	if keda {
		o := &unstructured.Unstructured{}
		o.SetAPIVersion("keda.sh/v1alpha1")
		o.SetKind("ScaledObject")
		o.SetNamespace(name.Namespace)
		o.SetName(name.Name)
		if err := r.remove(ctx, p, o); err != nil {
			return err
		}
	}
	if hpa {
		return r.remove(ctx, p, &autoscalingv2.HorizontalPodAutoscaler{TypeMeta: metav1.TypeMeta{APIVersion: "autoscaling/v2", Kind: "HorizontalPodAutoscaler"}, ObjectMeta: name})
	}
	return nil
}
