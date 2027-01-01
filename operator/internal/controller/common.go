// Package controller brings a cluster to what the resources of the operator say.
//
// Whatever the operator has to know after a restart is in the cluster or in the
// database. The one thing that is only in memory is a token between the moment it is
// made and the moment it is in its Secret, and losing one is part of the plan: see
// token.go.
package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
	"github.com/prettysmartdev/botcore/operator/internal/instances"
	"github.com/prettysmartdev/botcore/operator/internal/render"
)

// Base is what all controllers need.
type Base struct {
	// Client reads what is watched from a cache, and writes.
	Client client.Client
	// Live reads from the API itself. Whatever a step depends on is read with it, because
	// a cache can be behind: it can show no pods although some have just started.
	Live   client.Reader
	Scheme *runtime.Scheme
	Events events.EventRecorder
	Clock  clock.PassiveClock
	// Namespace is where the operator itself runs.
	Namespace string
	Reader    instances.Reader
}

// workers is how many resources of a kind are looked at at once, so that one whose pods
// don't answer doesn't hold up the others. No resource is ever looked at twice at once.
const workers = 8

const (
	fieldOwner = client.FieldOwner("botcore-operator")
	// soon is how long to wait before looking again at something that isn't watched.
	soon = 2 * time.Second
	// calm is how often to look at something that works.
	calm = 30 * time.Second
	// retryJob is how long a Job that has failed for good stays before it is tried
	// again. The Job itself has tried several times by then, more and more slowly.
	retryJob = time.Minute
	// retryRefused is the same for one whose answer won't change by itself.
	retryRefused = 5 * time.Minute
)

// takenError says that something with the name that the operator needs belongs to
// somebody else. The operator never takes over what it hasn't made.
type takenError struct{ kind, name string }

func (e *takenError) Error() string {
	return fmt.Sprintf("there is a %s %s that belongs to somebody else. Delete or rename it, or choose another name", e.kind, e.name)
}

// refused reports whether the API of the cluster has said no to what the operator asked
// for: an object isn't valid, or a quota, a webhook or a policy doesn't let it in. The
// same request gets the same answer, so it is a matter for people and not for a retry.
func refused(err error) bool {
	if err == nil {
		return false
	}
	return apierrors.IsInvalid(err) || apierrors.IsForbidden(err) || apierrors.IsBadRequest(err) || apierrors.IsRequestEntityTooLargeError(err) ||
		// Two entries of a list with the same key. The API answers with 500 and no reason.
		strings.Contains(err.Error(), "failed to create typed patch object")
}

// refusal is what the conditions say about such an error.
func refusal(err error) string {
	return "the cluster refuses what the operator has to make: " + err.Error()
}

// apply makes an object what it should be, and leaves the fields alone that others have
// set and the operator has nothing to say about. If nothing differs, nothing is written.
func (r *Base) apply(ctx context.Context, owner, obj client.Object, opts ...client.ApplyOption) error {
	_, err := r.applyGeneration(ctx, owner, obj, opts...)
	return err
}

// applyGeneration is apply, and returns the generation that the object has after it.
func (r *Base) applyGeneration(ctx context.Context, owner, obj client.Object, opts ...client.ApplyOption) (int64, error) {
	there := &metav1.PartialObjectMetadata{}
	gvk := obj.GetObjectKind().GroupVersionKind()
	there.SetGroupVersionKind(gvk)
	switch err := r.Live.Get(ctx, client.ObjectKeyFromObject(obj), there); {
	case apierrors.IsNotFound(err):
	case err != nil:
		return 0, err
	case !metav1.IsControlledBy(there, owner):
		return 0, &takenError{gvk.Kind, obj.GetName()}
	}
	if err := controllerutil.SetControllerReference(owner, obj, r.Scheme); err != nil {
		return 0, err
	}
	u, err := toUnstructured(obj)
	if err != nil {
		return 0, err
	}
	// The answer is written into u.
	err = r.Client.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), append(opts, fieldOwner, client.ForceOwnership)...)
	return u.GetGeneration(), err
}

// toUnstructured leaves out what a type has besides what was set.
func toUnstructured(obj client.Object) (*unstructured.Unstructured, error) {
	if u, ok := obj.(*unstructured.Unstructured); ok {
		return u, nil
	}
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return nil, err
	}
	delete(m, "status")
	unstructured.RemoveNestedField(m, "metadata", "creationTimestamp")
	unstructured.RemoveNestedField(m, "spec", "template", "metadata", "creationTimestamp")
	return &unstructured.Unstructured{Object: m}, nil
}

// remove deletes what the operator made and doesn't want any more.
func (r *Base) remove(ctx context.Context, owner, obj client.Object) error {
	there := &metav1.PartialObjectMetadata{}
	there.SetGroupVersionKind(obj.GetObjectKind().GroupVersionKind())
	if err := r.Live.Get(ctx, client.ObjectKeyFromObject(obj), there); err != nil {
		// Without the CRDs of KEDA there is no ScaledObject either.
		if apimeta.IsNoMatchError(err) {
			return nil
		}
		return client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(there, owner) || !there.DeletionTimestamp.IsZero() {
		return nil
	}
	return client.IgnoreNotFound(r.Client.Delete(ctx, there, client.PropagationPolicy(metav1.DeletePropagationBackground),
		client.Preconditions{UID: ptr.To(there.UID)}))
}

// deployment returns the Deployment with that name, or nil.
func (r *Base) deployment(ctx context.Context, owner client.Object, name string) (*appsv1.Deployment, error) {
	d := &appsv1.Deployment{}
	err := r.Live.Get(ctx, client.ObjectKey{Namespace: owner.GetNamespace(), Name: name}, d)
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, err
	case !metav1.IsControlledBy(d, owner):
		return nil, &takenError{"Deployment", name}
	}
	return d, nil
}

// served is b with the address that its instances have. See render.Served.
func (r *Base) served(ctx context.Context, b *v1alpha1.Botcore) (*v1alpha1.Botcore, error) {
	d := &appsv1.Deployment{}
	if err := r.Client.Get(ctx, client.ObjectKeyFromObject(b), d); client.IgnoreNotFound(err) != nil {
		return nil, err
	} else if err != nil || !metav1.IsControlledBy(d, b) {
		return b, nil
	}
	return render.Served(b, d), nil
}

// answer is what a command of botcore said at its end.
type answer struct {
	// Code is the exit code.
	Code int32
	// Result as the command puts it, such as up_to_date or exists.
	Result     string `json:"result"`
	Needs      int64  `json:"needs"`
	Has        *int64 `json:"has"`
	Generation string `json:"generation"`
	Version    string `json:"version"`
	Message    string `json:"message"`
	Fix        string `json:"fix"`
	// RuntimeIDs are the runtime_id of the runtimes of a token that was stored.
	RuntimeIDs []string `json:"runtime_ids"`
}

// text says why it isn't 0.
func (a answer) text() string {
	out := a.Message
	if out == "" {
		out = fmt.Sprintf("the command ended with code %d", a.Code)
	}
	if a.Fix != "" {
		out += ". " + a.Fix
	}
	return out
}

// jobState is how far a Job is.
type jobState struct {
	// created says that it was made just now.
	created bool
	// done says that it has ended, with answer, or for good without one.
	done   bool
	answer *answer
	// trouble is why it isn't getting on, or what the last try said.
	trouble string
	// late says that it was stopped because it took too long.
	late bool
	// ended is when it failed.
	ended time.Time
}

// errOtherJob says that the Job with the name is another one, which has to end or go
// first.
var errOtherJob = errors.New("another Job has to end first")

// run has a Job do what it is for. While there is one with the same name for something
// else, it returns errOtherJob: the names are what keeps two from running at once.
func (r *Base) run(ctx context.Context, owner client.Object, want *batchv1.Job) (jobState, error) {
	j := &batchv1.Job{}
	err := r.Live.Get(ctx, client.ObjectKeyFromObject(want), j)
	if apierrors.IsNotFound(err) {
		if err := controllerutil.SetControllerReference(owner, want, r.Scheme); err != nil {
			return jobState{}, err
		}
		if err := r.Client.Create(ctx, want, fieldOwner); err != nil {
			if apierrors.IsAlreadyExists(err) {
				return jobState{}, errOtherJob
			}
			return jobState{}, err
		}
		return jobState{created: true}, nil
	}
	if err != nil {
		return jobState{}, err
	}
	if !metav1.IsControlledBy(j, owner) {
		return jobState{}, &takenError{"Job", j.Name}
	}
	if !j.DeletionTimestamp.IsZero() || j.Annotations[render.JobAnnotation] != want.Annotations[render.JobAnnotation] {
		return jobState{}, errOtherJob
	}
	return r.jobState(ctx, j)
}

func (r *Base) jobState(ctx context.Context, j *batchv1.Job) (jobState, error) {
	var s jobState
	good := false
	for _, c := range j.Status.Conditions {
		if c.Status != corev1.ConditionTrue {
			continue
		}
		switch c.Type {
		case batchv1.JobComplete:
			s.done, good = true, true
		case batchv1.JobFailed:
			s.done, s.ended, s.trouble = true, c.LastTransitionTime.Time, c.Message
			s.late = c.Reason == batchv1.JobReasonDeadlineExceeded
		case batchv1.JobFailureTarget:
			// It has failed once its last pod has ended, which can take long on a lost node.
			if s.trouble == "" {
				s.trouble = c.Message
			}
		}
	}
	pods := &corev1.PodList{}
	if err := r.Live.List(ctx, pods, client.InNamespace(j.Namespace), client.MatchingLabels{"batch.kubernetes.io/controller-uid": string(j.UID)}); err != nil {
		return s, err
	}
	var last time.Time
	for _, p := range pods.Items {
		for _, c := range p.Status.ContainerStatuses {
			if t := c.State.Terminated; t != nil && !t.FinishedAt.Time.Before(last) {
				a := answer{}
				if json.Unmarshal([]byte(t.Message), &a) != nil {
					a = answer{}
				}
				a.Code = t.ExitCode
				if (t.ExitCode == 0) != good && s.done {
					continue
				}
				last = t.FinishedAt.Time
				s.answer = &a
				if a.Code != 0 && !s.late {
					s.trouble = a.text()
				}
			}
			if w := c.State.Waiting; w != nil && w.Reason != "" && w.Reason != "ContainerCreating" && w.Reason != "PodInitializing" && !s.done {
				s.trouble = fmt.Sprintf("the pod %s waits: %s %s", p.Name, w.Reason, w.Message)
			}
		}
	}
	if good && s.answer == nil {
		// Its pod is gone. That it ended well is known, but not what it said.
		s.answer = &answer{}
	}
	return s, nil
}

// podsTrouble is why pods with these labels aren't getting ready, or empty if it isn't
// known that something is wrong. It is only about one of them: what stops several is
// mostly the same. With said, it has the last line that a container wrote before it ended.
// That is only for botcore's own, because nobody knows what others write.
func (r *Base) podsTrouble(ctx context.Context, namespace string, labels map[string]string, said bool) (string, error) {
	pods := &corev1.PodList{}
	if err := r.Live.List(ctx, pods, client.InNamespace(namespace), client.MatchingLabels(labels)); err != nil {
		return "", err
	}
	for _, p := range pods.Items {
		if !p.DeletionTimestamp.IsZero() || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable {
				return fmt.Sprintf("no node takes the pod %s: %s", p.Name, c.Message), nil
			}
		}
		for _, c := range p.Status.ContainerStatuses {
			if c.Ready {
				continue
			}
			ended := c.State.Terminated
			if w := c.State.Waiting; w != nil {
				if w.Reason == "" || w.Reason == "ContainerCreating" || w.Reason == "PodInitializing" {
					continue
				}
				if w.Reason != "CrashLoopBackOff" || c.LastTerminationState.Terminated == nil {
					return fmt.Sprintf("the pod %s waits: %s %s", p.Name, w.Reason, w.Message), nil
				}
				ended = c.LastTerminationState.Terminated
			}
			if ended == nil {
				continue
			}
			lines := strings.Split(strings.TrimSpace(ended.Message), "\n")
			if last := lines[len(lines)-1]; said && last != "" {
				return fmt.Sprintf("the pod %s ended: %s", p.Name, last), nil
			}
			return fmt.Sprintf("the pod %s ends again and again, the last time with the exit code %d. \"kubectl logs %s --previous\" says more", p.Name, ended.ExitCode, p.Name), nil
		}
	}
	return "", nil
}

// gettingOn adds to an outcome why the pods with these labels aren't getting ready, if that
// is known, and has the operator look again soon.
func (r *Base) gettingOn(ctx context.Context, out *outcome, namespace string, labels map[string]string, said bool) error {
	what, err := r.podsTrouble(ctx, namespace, labels, said)
	if err != nil {
		return err
	}
	out.again = min(out.again, pollEvery)
	if what != "" {
		out.degraded = true
		out.message += notGettingOn + what
	}
	return nil
}

const notGettingOn = ". It isn't getting on: "

// started reports whether a container of a Job has ever run.
func (r *Base) started(ctx context.Context, j *batchv1.Job) (bool, error) {
	if j.Status.Succeeded+j.Status.Failed > 0 {
		return true, nil
	}
	pods := &corev1.PodList{}
	if err := r.Live.List(ctx, pods, client.InNamespace(j.Namespace), client.MatchingLabels{"batch.kubernetes.io/controller-uid": string(j.UID)}); err != nil {
		return false, err
	}
	for _, p := range pods.Items {
		for _, c := range p.Status.ContainerStatuses {
			if c.State.Running != nil || c.State.Terminated != nil || c.RestartCount > 0 {
				return true, nil
			}
		}
	}
	return false, nil
}

// clear deletes a Job and reports whether it is gone, with its pods. The Job stays
// until the last of them has ended, so once it is gone, nothing of it runs.
func (r *Base) clear(ctx context.Context, owner client.Object, name string) (bool, error) {
	j := &batchv1.Job{}
	if err := r.Live.Get(ctx, client.ObjectKey{Namespace: owner.GetNamespace(), Name: name}, j); err != nil {
		return apierrors.IsNotFound(err), client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(j, owner) {
		return false, &takenError{"Job", name}
	}
	if !j.DeletionTimestamp.IsZero() {
		return false, nil
	}
	err := r.Client.Delete(ctx, j, client.PropagationPolicy(metav1.DeletePropagationForeground), client.Preconditions{UID: ptr.To(j.UID)})
	return false, client.IgnoreNotFound(err)
}

func jobEnded(j *batchv1.Job) bool {
	for _, c := range j.Status.Conditions {
		if (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// patchStatus writes the status of a resource if it is another one than before. It
// fails with a conflict if somebody has changed the resource since it was read.
func (r *Base) patchStatus(ctx context.Context, before, after client.Object) error {
	if reflect.DeepEqual(before, after) {
		return nil
	}
	return r.Client.Status().Patch(ctx, after, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}), fieldOwner)
}

// condition sets a condition. A message is cut to what a condition can have.
func condition(all *[]metav1.Condition, generation int64, kind string, status bool, reason, message string) {
	s := metav1.ConditionFalse
	if status {
		s = metav1.ConditionTrue
	}
	if len(message) > 2000 {
		message = strings.ToValidUTF8(message[:2000], "") + "…"
	}
	apimeta.SetStatusCondition(all, metav1.Condition{Type: kind, Status: s, Reason: reason, Message: message, ObservedGeneration: generation})
}

// isTrue reports whether a condition is there and true.
func isTrue(all []metav1.Condition, kind string) bool {
	return apimeta.IsStatusConditionTrue(all, kind)
}
