package controller

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
	"github.com/prettysmartdev/botcore/operator/internal/render"
	"github.com/prettysmartdev/botcore/operator/internal/scaling"
	"github.com/prettysmartdev/botcore/server/installation"
)

// requests counts what is asked of the API, without the watches.
type requests struct {
	next http.RoundTripper
	mu   sync.Mutex
	all  []string
}

func (r *requests) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Query().Get("watch") == "" {
		r.mu.Lock()
		r.all = append(r.all, req.Method+" "+req.URL.Path)
		r.mu.Unlock()
	}
	return r.next.RoundTrip(req)
}

func (r *requests) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.all
	r.all = nil
	return out
}

// manager runs the controllers with their caches and watches, until the test is over. until
// plays the rest of the cluster meanwhile.
func (w *world) manager() (*requests, ctrl.Manager, func(what string, done func() bool)) {
	w.t.Helper()
	cfg := rest.CopyConfig(w.c.Config)
	asked := &requests{}
	cfg.Wrap(func(next http.RoundTripper) http.RoundTripper { asked.next = next; return asked })
	m, err := ctrl.NewManager(cfg, Options(ctrl.Options{Scheme: w.c.Scheme, Logger: w.logger, Metrics: metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)}}, []string{w.ns}))
	w.must(err)
	base := NewBase(m, "botcore-system")
	base.Reader = w
	w.must(Setup(m, base))
	ctx, stop := context.WithCancel(context.WithoutCancel(w.ctx()))
	ended := make(chan error, 1)
	go func() { ended <- m.Start(ctx) }()
	w.t.Cleanup(func() {
		stop()
		if err := <-ended; err != nil {
			w.t.Error(err)
		}
	})
	return asked, m, func(what string, done func() bool) {
		w.t.Helper()
		for deadline := time.Now().Add(2 * time.Minute); !done(); {
			if time.Now().After(deadline) {
				w.t.Fatalf("%s: it never got there. %s", what, w.describe())
			}
			// The clock of Jobs is the real one here.
			w.clock.SetTime(clock.RealClock{}.Now())
			w.play()
			time.Sleep(100 * time.Millisecond)
		}
	}
}

// The controllers as they really run, with their caches and watches: they get there by
// themselves, are quiet then, and take everything away again.
func TestManager(t *testing.T) {
	w := newWorld(t)
	w.runtimes[w.id("support")] = scaling.Load{Running: 3}
	asked, m, until := w.manager()
	w.botcore("b", nil)
	w.pool("p", nil)
	w.token("t", nil)
	until("start", func() bool { return w.running("b", "botcore:1")() && w.poolRuns("p")() && w.active("t")() })
	// What others have made isn't kept.
	theirs := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "theirs"}}
	w.must(w.c.Client.Create(w.ctx(), theirs))
	ours := &corev1.ServiceAccountList{}
	time.Sleep(time.Second)
	w.must(m.GetClient().List(w.ctx(), ours))
	if len(ours.Items) != 2 {
		t.Errorf("%d accounts are kept, and the operator has made 2", len(ours.Items))
	}
	for _, a := range ours.Items {
		if len(a.ManagedFields) != 0 || a.Labels["app.kubernetes.io/managed-by"] != "botcore-operator" {
			t.Errorf("the account %s is kept with %+v", a.Name, a.ObjectMeta)
		}
	}
	w.image("b", "botcore:2")
	until("upgrade", w.running("b", "botcore:2"))
	time.Sleep(5 * time.Second)

	// Quiet: 12 seconds are at most three looks at what is queued and one at everything.
	asked.take()
	time.Sleep(12 * time.Second)
	all := asked.take()
	writes := 0
	for _, a := range all {
		if !strings.HasPrefix(a, "GET ") {
			writes++
		}
	}
	if len(all) > 60 || writes > 20 {
		t.Errorf("%d requests in 12 seconds, %d of which write: %q", len(all), writes, all)
	}

	// Another installation key is noticed at once, and so is the old one when it is back.
	d := &appsv1.Deployment{}
	w.get("b", d)
	before := d.Spec.Template.Annotations[render.DatabaseAnnotation]
	for _, key := range []installation.Key{installation.NewKey(), w.installation} {
		w.giveKey(key)
		given := time.Now()
		until("another key", func() bool {
			w.get("b", d)
			return (d.Spec.Template.Annotations[render.DatabaseAnnotation] == before) == (key == w.installation) &&
				slices.Equal(w.theToken("p-runner").Status.Active.RuntimeIDs, []string{key.RuntimeID("support")})
		})
		if took := time.Since(given); took > 30*time.Second {
			t.Errorf("the key was noticed after %v", took)
		}
	}
	until("the old key again", w.running("b", "botcore:2"))
	w.noSecrets()

	ctx, gone := w.ctx(), make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		gone <- Remove(ctx, w.c.Client, w.ns, "b", slog.New(slog.DiscardHandler))
	}()
	until("removal", func() bool {
		select {
		case err := <-gone:
			w.must(err)
			return true
		default:
			return false
		}
	})
	if w.has("b", &v1alpha1.Botcore{}) || w.has("p", &v1alpha1.RunnerPool{}) || w.has("t", &v1alpha1.BotcoreToken{}) {
		t.Error("something is left")
	}
	if left := w.databases["db"].valid(); len(left) != 0 {
		t.Errorf("%d tokens still work", len(left))
	}
	w.must(Remove(ctx, w.c.Client, w.ns, "b", slog.New(slog.DiscardHandler))) // again
}

// Installations whose instances never answer hold up nobody else.
func TestInstallationsThatDontAnswer(t *testing.T) {
	w := newWorld(t)
	w.runtimes[w.id("support")] = scaling.Load{Ready: 25, Oldest: time.Second}
	w.silent = []string{"s1", "s2", "s3"}
	_, _, until := w.manager()
	for i, name := range w.silent {
		db := "silent" + strconv.Itoa(i)
		w.databases[db] = &database{generation: 1 << 60, tokens: map[string]*stored{}}
		w.secret(db, "postgres://"+db)
		w.botcore(name, func(b *v1alpha1.Botcore) { b.Spec.Database.URLSecret.Name = db })
		for j := range 4 {
			w.pool(fmt.Sprintf("%s-%d", name, j), func(p *v1alpha1.RunnerPool) { p.Spec.Botcore.Name = name })
		}
	}
	until("the silent ones run", func() bool {
		for _, name := range w.silent {
			if !w.running(name, "botcore:1")() {
				return false
			}
		}
		return true
	})
	w.botcore("b", nil)
	w.pool("p", nil)
	until("the other one runs, and its pool is scaled", func() bool {
		return w.running("b", "botcore:1")() && w.poolRuns("p")() && w.replicas("p-runner") == 3
	})
}

// A Deployment that somebody else has made isn't kept, and is still left alone.
func TestDeploymentOfSomebodyElse(t *testing.T) {
	w := newWorld(t)
	_, _, until := w.manager()
	w.botcore("b", nil)
	labels := map[string]string{"app": "theirs"}
	theirs := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "p-runner"},
		Spec: appsv1.DeploymentSpec{Replicas: ptr.To[int32](0), Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "a", Image: "theirs:1"}}}}}}
	w.must(w.c.Client.Create(w.ctx(), theirs))
	w.pool("p", nil)
	until("the pool says it", func() bool {
		p := &v1alpha1.RunnerPool{}
		w.get("p", p)
		return reason(p.Status.Conditions, v1alpha1.Degraded) == "NameTaken"
	})
	d := &appsv1.Deployment{}
	w.get("p-runner", d)
	if d.Spec.Template.Spec.Containers[0].Image != "theirs:1" || len(d.OwnerReferences) != 0 {
		t.Errorf("the Deployment is now %+v", d.Spec.Template.Spec)
	}
}
