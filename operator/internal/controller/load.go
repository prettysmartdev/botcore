package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
	"github.com/prettysmartdev/botcore/operator/internal/render"
	"github.com/prettysmartdev/botcore/operator/internal/scaling"
)

// pollEvery is how often the operator asks what is queued. Botcore itself counts every
// 15 seconds, so a turn that arrives while a pool has no pod gets one after 20 seconds
// at most, and the time that the pod takes to start.
const pollEvery = 5 * time.Second

// Loads knows what waits in each installation. Pools of one installation share what
// was asked last. It is a cache: a new one works as well.
type Loads struct {
	mu  sync.Mutex
	all map[types.UID]*load
}

type load struct {
	mu       sync.Mutex
	at       time.Time
	runtimes map[string]scaling.Load
	err      error
}

func (l *Loads) of(b *v1alpha1.Botcore) *load {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.all == nil {
		l.all = map[types.UID]*load{}
	}
	if len(l.all) > 1000 { // most of them must be gone
		clear(l.all)
	}
	one := l.all[b.UID]
	if one == nil {
		one = &load{}
		l.all[b.UID] = one
	}
	return one
}

// errAsked says that another pool asks this installation right now. Whoever waited for
// that would take a worker away from the pools of other installations.
var errAsked = errors.New("the installation is being asked for another pool")

// queued is what waits and runs for some runtimes of an installation. ids are
// their runtime_id.
func (r *PoolReconciler) queued(ctx context.Context, b *v1alpha1.Botcore, ids []string) (scaling.Load, error) {
	l := r.loads.of(b)
	if !l.mu.TryLock() {
		return scaling.Load{}, errAsked
	}
	defer l.mu.Unlock()
	if r.Clock.Since(l.at) >= pollEvery-pollEvery/10 {
		l.runtimes, l.err = r.readLoad(ctx, b)
		l.at = r.Clock.Now()
	}
	if l.err != nil {
		return scaling.Load{}, l.err
	}
	return sumOf(l.runtimes, ids)
}

// sumOf adds what waits and runs for the runtimes with these ids. botcore lists each
// runtime of a token that isn't revoked, also one that has nothing to do. So if one isn't
// there, it isn't known what waits for it: botcore may not have counted since the token was
// stored, or has more runtimes than it tells apart.
func sumOf(all map[string]scaling.Load, ids []string) (scaling.Load, error) {
	var sum scaling.Load
	for _, id := range ids {
		one, ok := all[id]
		if !ok {
			return scaling.Load{}, fmt.Errorf("botcore's metrics don't have the runtime %s", id)
		}
		sum = sum.Add(one)
	}
	return sum, nil
}

// nextAfter is how long to wait for an instance before another one is asked as well.
const nextAfter = time.Second

// readLoad asks up to three instances until one knows. All of them count in the database,
// so all have the same numbers.
func (r *PoolReconciler) readLoad(ctx context.Context, b *v1alpha1.Botcore) (map[string]scaling.Load, error) {
	list := &corev1.PodList{}
	if err := r.Live.List(ctx, list, client.InNamespace(b.Namespace), client.MatchingLabels(render.ServerSelector(b.Name))); err != nil {
		return nil, err
	}
	pods := slices.DeleteFunc(list.Items, func(p corev1.Pod) bool {
		return p.Status.PodIP == "" || !p.DeletionTimestamp.IsZero() || !slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
		})
	})
	pods = pods[:min(len(pods), 3)]
	type answer struct {
		runtimes map[string]scaling.Load
		err      error
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan answer, len(pods))
	ask := func(p corev1.Pod) {
		got, err := r.Reader.Read(ctx, metricsURL(p))
		switch {
		case err != nil:
			err = fmt.Errorf("the instance %s doesn't answer: %w", p.Name, err)
		case got.Runtimes == nil:
			err = fmt.Errorf("the instance %s doesn't know yet what is queued", p.Name)
		}
		answers <- answer{got.Runtimes, err}
	}
	err := errors.New("no instance is ready")
	for asked, back := 0, 0; back < len(pods); {
		var next <-chan time.Time
		if asked < len(pods) {
			if asked == back {
				go ask(pods[asked])
				asked++
			}
			next = time.After(nextAfter)
		}
		select {
		case a := <-answers:
			if a.err == nil {
				return a.runtimes, nil
			}
			err = a.err
			back++
		case <-next:
			if asked < len(pods) {
				go ask(pods[asked])
				asked++
			}
		}
	}
	return nil, err
}

// runtimeIDs are what the metrics call the runtimes of a pool. t is the token of its
// runners, whose status has them: see nameRuntimes. So the operator needs no token of its
// own, and no thread has to be there. botcore lists a runtime once a token for it is
// stored. So until the token is stored, also in a database that was restored, the numbers
// don't have to be there.
func runtimeIDs(p *v1alpha1.RunnerPool, b *v1alpha1.Botcore, t *v1alpha1.BotcoreToken) ([]string, error) {
	a := t.Status.Active
	switch {
	case a == nil || a.Grant != grantOf(render.PoolToken(p)):
		return nil, errors.New("the token of the runners isn't stored yet, and before that the metrics don't list their runtimes")
	case b.Status.StoreGeneration != "" && !sameGeneration(a.StoreGeneration, b.Status.StoreGeneration):
		return nil, errors.New("the database was restored, failed over or is another one, and the token of the runners isn't stored there again yet")
	case len(a.RuntimeIDs) == 0:
		return nil, errors.New("it isn't known what botcore's metrics call the runtimes, which takes the installation key. The BotcoreToken " + t.Name + " says why")
	}
	return slices.Sorted(slices.Values(a.RuntimeIDs)), nil
}
