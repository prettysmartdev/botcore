package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
	"github.com/prettysmartdev/botcore/operator/internal/instances"
	"github.com/prettysmartdev/botcore/operator/internal/render"
)

// Options has a manager keep only what the operator needs, in these namespaces, or in all
// if there is none. Of the kinds that others make too, that is what the operator has made.
// The rest of a large cluster would take more memory than the operator may have.
func Options(o ctrl.Options, namespaces []string) ctrl.Options {
	made := cache.ByObject{Label: labels.SelectorFromSet(render.Made)}
	o.Cache.ByObject = map[client.Object]cache.ByObject{
		&appsv1.Deployment{}: made, &batchv1.Job{}: made, &corev1.Service{}: made, &corev1.ServiceAccount{}: made,
		&policyv1.PodDisruptionBudget{}: made, &autoscalingv2.HorizontalPodAutoscaler{}: made, &networkingv1.NetworkPolicy{}: made,
	}
	// Who has set which field is of no use here.
	o.Cache.DefaultTransform = cache.TransformStripManagedFields()
	if len(namespaces) > 0 {
		o.Cache.DefaultNamespaces = map[string]cache.Config{}
		for _, n := range namespaces {
			o.Cache.DefaultNamespaces[n] = cache.Config{}
		}
	}
	// These are only ever read from the API itself, and never kept.
	o.Client.Cache = &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}, &corev1.Pod{}}}
	return o
}

// NewBase is what the controllers of a manager share. namespace is the operator's own.
func NewBase(m ctrl.Manager, namespace string) Base {
	return Base{Client: m.GetClient(), Live: m.GetAPIReader(), Scheme: m.GetScheme(), Events: m.GetEventRecorder("botcore-operator"),
		Clock: clock.RealClock{}, Namespace: namespace, Reader: instances.NewHTTP()}
}

// Setup gives a manager all controllers.
func Setup(m ctrl.Manager, base Base) error {
	return errors.Join(
		(&BotcoreReconciler{Base: base}).SetupWithManager(m),
		(&TokenReconciler{Base: base}).SetupWithManager(m),
		(&PoolReconciler{Base: base}).SetupWithManager(m))
}

// Remove deletes an installation with all that refers to it, and returns once it is
// gone. The operator has to run meanwhile, because it revokes the tokens. The Botcore
// goes last: with it goes the best way to the database. It isn't an error if there is
// nothing.
func Remove(ctx context.Context, c client.Client, namespace, name string, log *slog.Logger) error {
	in := client.InNamespace(namespace)
	remains := func() (names []string, err error) {
		pools, tokens := &v1alpha1.RunnerPoolList{}, &v1alpha1.BotcoreTokenList{}
		if err := errors.Join(c.List(ctx, pools, in), c.List(ctx, tokens, in)); err != nil {
			return nil, err
		}
		var all []client.Object
		for i := range pools.Items {
			if pools.Items[i].Spec.Botcore.Name == name {
				all = append(all, &pools.Items[i])
				names = append(names, "RunnerPool "+pools.Items[i].Name)
			}
		}
		for i := range tokens.Items {
			t := &tokens.Items[i]
			if t.Spec.Botcore.Name == name {
				all = append(all, t)
				names = append(names, "BotcoreToken "+t.Name)
			}
		}
		for _, o := range all {
			if o.GetDeletionTimestamp().IsZero() {
				if err := client.IgnoreNotFound(c.Delete(ctx, o, client.PropagationPolicy(metav1.DeletePropagationBackground))); err != nil {
					return nil, err
				}
			}
		}
		return names, nil
	}
	last := func() (names []string, err error) {
		b := &v1alpha1.Botcore{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, b); err == nil {
			names = append(names, "Botcore "+name)
			if b.DeletionTimestamp.IsZero() {
				if err := client.IgnoreNotFound(c.Delete(ctx, b, client.PropagationPolicy(metav1.DeletePropagationBackground))); err != nil {
					return nil, err
				}
			}
		} else if client.IgnoreNotFound(err) != nil {
			return nil, err
		}
		return names, nil
	}
	for _, phase := range []func() ([]string, error){remains, last} {
		var before []string
		for {
			names, err := phase()
			if apimeta.IsNoMatchError(err) {
				return nil // the CRDs are gone, and everything with them
			}
			if ctx.Err() != nil {
				return fmt.Errorf("these are still there: %s. kubectl describe says what they wait for", strings.Join(before, ", "))
			}
			if err != nil {
				return err
			}
			if len(names) == 0 {
				break
			}
			if !slices.Equal(names, before) {
				log.Info("waiting until these are gone", "resources", names)
			}
			before = names
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
	return nil
}
