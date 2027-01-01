package controller

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
	"github.com/prettysmartdev/botcore/operator/internal/render"
	"github.com/prettysmartdev/botcore/server/token"
)

func (w *world) token(name string, change func(*v1alpha1.BotcoreToken)) {
	w.t.Helper()
	t := &v1alpha1.BotcoreToken{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: name}, Spec: v1alpha1.BotcoreTokenSpec{
		Botcore: v1alpha1.LocalRef{Name: "b"}, Kind: v1alpha1.ServiceToken, Scope: "acme", Verbs: []string{"read", "write"}}}
	if change != nil {
		change(t)
	}
	w.must(w.c.Client.Create(w.ctx(), t))
}

func (w *world) changeToken(name string, change func(*v1alpha1.BotcoreToken)) {
	w.t.Helper()
	t := w.theToken(name)
	change(t)
	w.must(w.c.Client.Update(w.ctx(), t))
}

func (w *world) theToken(name string) *v1alpha1.BotcoreToken {
	w.t.Helper()
	t := &v1alpha1.BotcoreToken{}
	w.get(name, t)
	return t
}

// active reports whether a token is in its Secret and works, and nothing is left to do
// now.
func (w *world) active(name string) func() bool {
	return func() bool {
		t := &v1alpha1.BotcoreToken{}
		if !w.has(name, t) {
			return false
		}
		return t.Status.Active != nil && t.Status.Pending == nil && isTrue(t.Status.Conditions, v1alpha1.Ready) && t.Status.ObservedGeneration == t.Generation &&
			t.Status.Active.Rotation == t.Spec.Rotation && t.Status.Active.Grant == grantOf(t) && !w.has(name+"-token", &batchv1.Job{})
	}
}

// alone reports whether the token of a resource is the only one that works.
func (w *world) alone(name string) func() bool {
	return func() bool {
		t := &v1alpha1.BotcoreToken{}
		return w.active(name)() && w.has(name, t) && len(t.Status.Retiring) == 0 && slices.Equal(w.databases["db"].valid(), []string{t.Status.Active.ID})
	}
}

func (w *world) held(secret string) string {
	w.t.Helper()
	s := &corev1.Secret{}
	w.get(secret, s)
	return string(s.Data["token"])
}

// A token is made and rotated once, and the operator dies at each of its writes. The
// world checks after every step that no Secret has a token that doesn't work, and that
// every token that works is in a status.
func TestTokenAtEveryCrash(t *testing.T) {
	t.Parallel()
	scenario := func(restart bool) func(t *testing.T, w *world) {
		return func(t *testing.T, w *world) {
			w.databases["db"].has = 200
			w.botcore("b", nil)
			w.token("t", nil)
			if !restart {
				w.run(false, w.alone("t"))
			} else {
				// With another operator after each step the token of step 1 is always lost. It
				// must still not leave anything behind.
				o := w.operator()
				for range 25 {
					o.round()
					w.play()
					w.pass(soon)
					o = w.operator()
				}
				w.run(false, w.alone("t"))
			}
			first := w.held("t")
			w.changeToken("t", func(t *v1alpha1.BotcoreToken) { t.Spec.Rotation = "1" })
			w.run(false, w.active("t"))
			second := w.held("t")
			if first == second {
				t.Error("the token wasn't rotated")
			}
			id, _ := token.ID(first)
			if w.databases["db"].tokens[id].revoked {
				t.Error("the old token was revoked before its time")
			}
			w.run(false, w.alone("t"))
			if !w.databases["db"].tokens[id].revoked {
				t.Error("the old token still works")
			}
			w.noSecrets()
		}
	}
	t.Run("restart at every step", func(t *testing.T) { scenario(true)(t, newWorld(t)) })
	everyCrash(t, scenario(false))
}

// A request that the API server gives up on fails no test, because the operator comes back.
// One that never works does.
func TestTimeoutOfTheAPI(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	o, looks := w.operator(), 0
	late := reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
		if looks++; looks <= 2 {
			return reconcile.Result{}, apierrors.NewTimeoutError("request did not complete within requested timeout", 0)
		}
		return o.botcores.Reconcile(ctx, req)
	})
	for range 3 {
		o.reconcile(late, "b")
	}
	if w.timeouts != 2 || reason(w.status("b").Conditions, v1alpha1.Progressing) == "" {
		t.Errorf("after %d timeouts the status is %+v", w.timeouts, w.status("b"))
	}
}

func TestTokenSecret(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.token("t", func(t *v1alpha1.BotcoreToken) { t.Spec.SecretName = "mine" })
	w.run(false, w.alone("t"))
	s := &corev1.Secret{}
	w.get("mine", s)
	id, ok := token.ID(string(s.Data["token"]))
	if !ok || string(s.Data["url"]) != "http://b."+w.ns+".svc:8080" || len(s.Data) != 2 || s.Annotations["botcore.prettysmart.dev/token-id"] != id || !metav1.IsControlledBy(s, w.theToken("t")) {
		t.Errorf("the Secret has the keys %v, annotations %v, owners %v", len(s.Data), s.Annotations, s.OwnerReferences)
	}
	w.pass(time.Hour)

	first := w.held("mine")
	w.must(w.c.Client.Delete(w.ctx(), s))
	w.run(false, func() bool { return w.active("t")() && w.has("mine", &corev1.Secret{}) && w.held("mine") != first })
	if w.events.count("Rotating") != 1 || !strings.Contains(strings.Join(w.events.all, "\n"), "the Secret mine is gone") {
		t.Errorf("the Events are %q", w.events.all)
	}
	w.run(false, w.alone("t"))
	w.pass(time.Hour)

	// Somebody writes something else into it.
	second := w.held("mine")
	w.get("mine", s)
	s.Data["token"], s.Data["url"] = []byte("nonsense"), []byte("nonsense")
	w.must(w.c.Client.Update(w.ctx(), s))
	w.run(false, func() bool { return w.active("t")() && w.held("mine") != "nonsense" })
	if w.held("mine") == second {
		t.Error("the operator had kept the token")
	}
	w.get("mine", s)
	if string(s.Data["url"]) == "nonsense" {
		t.Error("the URL is still wrong")
	}
	// And again at once: the next one has to wait, so that no thousands are made.
	s.Data["token"] = []byte("nonsense")
	w.must(w.c.Client.Update(w.ctx(), s))
	w.operator().round()
	if !isTrue(w.theToken("t").Status.Conditions, v1alpha1.Degraded) || w.theToken("t").Status.Pending != nil {
		t.Error("there was a new token at once")
	}
	w.run(false, func() bool { return w.active("t")() && w.held("mine") != "nonsense" })

	// It may do something else now.
	third := w.held("mine")
	w.changeToken("t", func(t *v1alpha1.BotcoreToken) { t.Spec.Verbs = []string{"read"} })
	w.run(false, func() bool { return w.active("t")() && w.held("mine") != third })
	id, _ = token.ID(w.held("mine"))
	if a := w.databases["db"].tokens[id].args; !strings.Contains(a, "--verbs read --") && !strings.HasSuffix(a, "--verbs read") {
		t.Errorf("the token was stored with %q", a)
	}
	w.noSecrets()
}

func TestTokenSecretOfSomebodyElse(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.secret("t", "theirs")
	w.token("t", nil)
	w.run(false, func() bool { return reason(w.theToken("t").Status.Conditions, v1alpha1.Degraded) == "NameTaken" })
	if len(w.databases["db"].valid()) != 0 {
		t.Error("there is a token that nobody can have")
	}
}

// quota has the namespace refuse every further object like this one, or lifts that.
func (w *world) quota(on bool, count corev1.ResourceName, like client.Object) {
	w.t.Helper()
	q := &corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "none"}}
	if on {
		hard := corev1.ResourceList{count: resource.MustParse("0")}
		q.Spec.Hard = hard
		w.must(w.c.Client.Create(w.ctx(), q))
		q.Status = corev1.ResourceQuotaStatus{Hard: hard, Used: hard}
		w.must(w.c.Client.Status().Update(w.ctx(), q))
	} else {
		w.must(w.c.Client.Delete(w.ctx(), q))
	}
	var err error
	for range 100 {
		if err = w.c.Client.Create(w.ctx(), like.DeepCopyObject().(client.Object), client.DryRunAll); apierrors.IsForbidden(err) == on {
			return
		}
		time.Sleep(100 * time.Millisecond) // the API server learns of it a moment later
	}
	w.t.Fatalf("the quota doesn't take effect: %v", err)
}

func (w *world) noJobs(on bool) {
	w.t.Helper()
	w.quota(on, "count/jobs.batch", render.TokenJobFor(&v1alpha1.BotcoreToken{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "try"}},
		v1alpha1.Installation{Image: "botcore:1", URLSecret: v1alpha1.KeyRef{Name: "db"}}, render.RevokeToken("abc")))
}

// Whether the namespace goes is asked by making an account. That one is refused is no
// answer, and doesn't keep the token.
func TestTokenWhereNoAccountMayBeMade(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.token("t", nil)
	w.run(false, w.alone("t"))
	w.quota(true, "count/serviceaccounts", &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "try"}})
	w.deleteToken("t")
	w.run(false, w.gone("t"))
	if len(w.databases["db"].valid()) != 0 {
		t.Error("the token still works")
	}
}

func TestTokenWhoseJobIsRefused(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.token("t", nil)
	w.run(false, w.alone("t"))
	first := w.held("t")
	refused := func(name string) func() bool {
		return func() bool { return reason(w.theToken(name).Status.Conditions, v1alpha1.Degraded) == "ObjectRefused" }
	}

	w.noJobs(true)
	w.changeToken("t", func(t *v1alpha1.BotcoreToken) { t.Spec.Rotation = "1" })
	w.run(false, refused("t"))
	now := w.theToken("t")
	if now.Status.ObservedGeneration != now.Generation || !isTrue(now.Status.Conditions, v1alpha1.Ready) || w.held("t") != first || w.events.count("ObjectRefused") != 1 {
		t.Errorf("the status is %+v, and the Events are %q", now.Status, w.events.all)
	}
	w.noJobs(false)
	w.run(false, w.alone("t"))

	// And when it is deleted: the token stays until it is revoked, and says why.
	w.noJobs(true)
	w.deleteToken("t")
	w.pass(revokeFor)
	w.run(false, func() bool { return reason(w.theToken("t").Status.Conditions, v1alpha1.Degraded) == "RevokeFailed" })
	if c := w.theToken("t").Status.Conditions; !slices.ContainsFunc(c, func(c metav1.Condition) bool {
		return strings.Contains(c.Message, "exceeded quota") && strings.Contains(c.Message, v1alpha1.ForceDelete)
	}) {
		t.Errorf("nothing says why, and what to do: %+v", c)
	}
	w.noJobs(false)
	w.run(false, w.gone("t"))
	if len(w.databases["db"].valid()) != 0 {
		t.Error("the token still works")
	}
}

func (w *world) deleteToken(name string) {
	w.t.Helper()
	w.must(w.c.Client.Delete(w.ctx(), w.theToken(name)))
}

func (w *world) gone(name string) func() bool {
	return func() bool { return !w.has(name, &v1alpha1.BotcoreToken{}) }
}

func TestTokenIsRevokedWhenItIsDeleted(t *testing.T) {
	t.Parallel()
	everyCrash(t, func(t *testing.T, w *world) {
		w.databases["db"].has = 200
		w.botcore("b", nil)
		w.token("t", nil)
		w.run(false, w.active("t"))
		w.changeToken("t", func(t *v1alpha1.BotcoreToken) { t.Spec.Rotation = "1" })
		w.run(false, w.active("t"))
		w.deleteToken("t")
		w.run(false, w.gone("t"))
		if left := w.databases["db"].valid(); len(left) != 0 {
			t.Errorf("%d tokens still work", len(left))
		}
	})
}

func TestTokenThatCannotBeRevoked(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.token("t", nil)
	w.run(false, w.active("t"))
	w.databases["db"].away = true
	w.deleteToken("t")
	w.run(false, func() bool { return reason(w.theToken("t").Status.Conditions, v1alpha1.Degraded) == "RevokeFailed" })
	c := w.theToken("t").Status.Conditions
	if !slices.ContainsFunc(c, func(c metav1.Condition) bool { return strings.Contains(c.Message, v1alpha1.ForceDelete+"=true") }) {
		t.Errorf("nothing says what to do: %+v", c)
	}
	o, before, began := w.operator(), w.commands, w.clock.Now()
	for w.clock.Now().Sub(began) < time.Hour {
		w.pass(max(o.reconcile(o.tokens, "t"), time.Second))
		w.play()
	}
	if n := w.commands - before; n < 5 || n > 13 {
		t.Errorf("it tried again %d times in an hour", n)
	}
	// It comes back after all.
	w.databases["db"].away = false
	w.run(true, w.gone("t"))
	if len(w.databases["db"].valid()) != 0 {
		t.Error("the token still works")
	}

	w.token("u", nil)
	w.run(false, w.active("u"))
	w.databases["db"].away = true
	w.deleteToken("u")
	w.run(false, func() bool { return isTrue(w.theToken("u").Status.Conditions, v1alpha1.Degraded) })
	w.changeToken("u", func(t *v1alpha1.BotcoreToken) { t.Annotations = map[string]string{v1alpha1.ForceDelete: "true"} })
	w.run(false, w.gone("u"))
	if w.events.count("NotRevoked") == 0 {
		t.Errorf("no Event says that the token may still work: %q", w.events.all)
	}
}

func TestTokenOfABotcoreThatIsGone(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.token("t", nil)
	w.token("never", func(t *v1alpha1.BotcoreToken) { t.Spec.Botcore.Name = "never" })
	w.run(false, w.active("t"))
	b := &v1alpha1.Botcore{}
	w.get("b", b)
	w.must(w.c.Client.Delete(w.ctx(), b))
	w.deleteToken("t")
	w.deleteToken("never")
	w.run(false, func() bool { return w.gone("t")() && w.gone("never")() })
	if len(w.databases["db"].valid()) != 0 {
		t.Error("the token still works")
	}
}

func TestTokenInANamespaceThatGoes(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.token("t", nil)
	w.run(false, w.active("t"))
	ns := &corev1.Namespace{}
	w.get(w.ns, ns)
	w.must(w.c.Client.Delete(w.ctx(), ns))
	w.deleteToken("t")
	w.operator().round()
	if !w.gone("t")() {
		t.Error("the namespace waits for ever")
	}
	if !strings.Contains(w.logs.String(), "can't be revoked from here") {
		t.Error("nothing says that the token still works")
	}
}

func TestTokenAfterARestore(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.token("t", nil)
	w.run(false, w.alone("t"))
	held := w.held("t")
	id, _ := token.ID(held)
	db := w.databases["db"]

	// The backup is from before the token.
	w.restored = true
	delete(db.tokens, id)
	db.generation += 1 << 40
	w.run(false, func() bool { return db.tokens[id] != nil && w.alone("t")() })
	if w.held("t") != held {
		t.Error("the token was replaced without need")
	}
	if w.events.count("GenerationRaised") != 1 {
		t.Errorf("the Events are %q", w.events.all)
	}

	// The database says that it was revoked: it never comes back.
	db.tokens[id].revoked = true
	db.generation += 1 << 40
	w.made = nil
	w.run(false, func() bool { return w.active("t")() && w.held("t") != held })
}

// Tokens are worked on at the same time, and still no more Jobs are there at once than may
// be.
func TestTokensAtOnce(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))
	base := w.operator().tokens.Base
	base.Client, base.Live = w.c.Client, w.c.Client // without the counting, which knows one at a time
	r := &TokenReconciler{Base: base}
	var names []string
	for i := range 8 {
		names = append(names, fmt.Sprintf("t%d", i))
		w.token(names[i], nil)
	}
	at := func() {
		var all sync.WaitGroup
		for _, name := range names {
			all.Go(func() {
				if _, err := r.Reconcile(w.ctx(), ctrl.Request{NamespacedName: w.key(name)}); err != nil {
					t.Error(err)
				}
			})
		}
		all.Wait()
		jobs := &batchv1.JobList{}
		w.must(w.c.Client.List(w.ctx(), jobs, client.InNamespace(w.ns), client.HasLabels{render.TokenJobLabel}))
		if n := len(slices.DeleteFunc(jobs.Items, func(j batchv1.Job) bool { return jobEnded(&j) })); n > tokenJobs {
			t.Errorf("%d Jobs work on tokens at once", n)
		}
	}
	for range 60 {
		at()
		w.play()
		if len(w.databases["db"].valid()) == len(names) {
			return
		}
	}
	t.Errorf("only %d tokens were made", len(w.databases["db"].valid()))
}

// Two operators work at once, because one doesn't know yet that it has lost its lease.
func TestTwoOperators(t *testing.T) {
	t.Parallel()
	for seed := range uint64(12) {
		r := rand.New(rand.NewPCG(seed, 1))
		w := newWorld(t)
		w.databases["db"].has = 200
		w.botcore("b", nil)
		w.run(false, w.running("b", "botcore:1"))
		w.token("t", nil)
		both := []*operator{w.operator(), w.operator()}
		for i := range 60 {
			if i == 30 {
				w.changeToken("t", func(t *v1alpha1.BotcoreToken) { t.Spec.Rotation = "1" })
			}
			o := both[r.IntN(2)]
			o.reconcile(o.tokens, "t")
			if r.IntN(3) == 0 {
				w.play()
			}
			w.pass(soon)
		}
		w.run(false, w.alone("t"))
		if t.Failed() {
			t.Fatalf("seed %d", seed)
		}
	}
}
