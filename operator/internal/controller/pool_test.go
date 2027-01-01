package controller

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
	"github.com/prettysmartdev/botcore/operator/internal/render"
	"github.com/prettysmartdev/botcore/operator/internal/scaling"
	"github.com/prettysmartdev/botcore/server/installation"
)

func (w *world) pool(name string, change func(*v1alpha1.RunnerPool)) {
	w.t.Helper()
	p := &v1alpha1.RunnerPool{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: name}, Spec: v1alpha1.RunnerPoolSpec{
		Botcore: v1alpha1.LocalRef{Name: "b"}, Image: "runner:1", Runtimes: []string{"support"}, Tenants: []string{"acme"}}}
	if change != nil {
		change(p)
	}
	w.must(w.c.Client.Create(w.ctx(), p))
}

func (w *world) thePool(name string) *v1alpha1.RunnerPool {
	w.t.Helper()
	p := &v1alpha1.RunnerPool{}
	w.get(name, p)
	return p
}

func (w *world) changePool(name string, change func(*v1alpha1.RunnerPool)) {
	w.t.Helper()
	p := w.thePool(name)
	change(p)
	w.must(w.c.Client.Update(w.ctx(), p))
}

func (w *world) poolRuns(name string) func() bool {
	return func() bool {
		p := w.thePool(name)
		return isTrue(p.Status.Conditions, v1alpha1.Ready) && !isTrue(p.Status.Conditions, v1alpha1.Progressing) && p.Status.ObservedGeneration == p.Generation && w.active(name+"-runner")()
	}
}

func TestPool(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.pool("p", nil)
	w.run(false, w.poolRuns("p"))
	d := &appsv1.Deployment{}
	w.get("p-runner", d)
	c := d.Spec.Template.Spec.Containers[0]
	env := func(name string) corev1.EnvVar {
		for _, e := range c.Env {
			if e.Name == name {
				return e
			}
		}
		return corev1.EnvVar{}
	}
	if env("BOTCORE_URL").Value != "http://b."+w.ns+".svc:8080" || env("BOTCORE_TOKEN").ValueFrom.SecretKeyRef.Name != "p-runner-token" || len(c.Ports) != 0 {
		t.Errorf("the runners have %+v", c)
	}
	first := w.theToken("p-runner").Status.Active.ID
	if got := d.Spec.Template.Annotations["botcore.prettysmart.dev/token-id"]; got != first || w.thePool("p").Status.TokenID != first {
		t.Errorf("the pods have the token %q", got)
	}
	if d.Spec.MinReadySeconds != 10 || c.ReadinessProbe != nil || c.LivenessProbe != nil {
		t.Errorf("a pod counts after %d seconds, with the probes %v and %v", d.Spec.MinReadySeconds, c.ReadinessProbe, c.LivenessProbe)
	}
	n := &networkingv1.NetworkPolicy{}
	w.get("p-runner", n)
	if len(n.Spec.Ingress) != 0 || len(n.Spec.PolicyTypes) != 2 || len(n.Spec.Egress) != 2 {
		t.Errorf("the policy is %+v", n.Spec)
	}

	// Its own token is rotated by hand, and by a pool that serves something else.
	w.changeToken("p-runner", func(t *v1alpha1.BotcoreToken) { t.Spec.Rotation = "now" })
	w.run(false, func() bool {
		now := w.theToken("p-runner").Status.Active.ID
		w.get("p-runner", d)
		return now != first && w.poolRuns("p")() && d.Spec.Template.Annotations["botcore.prettysmart.dev/token-id"] == now
	})
	if w.theToken("p-runner").Spec.Rotation != "now" {
		t.Error("the pool took back what somebody else asked for")
	}
	second := w.theToken("p-runner").Status.Active.ID
	w.changePool("p", func(p *v1alpha1.RunnerPool) {
		p.Spec.Runtimes, p.Spec.Image = []string{"support", "sales"}, "runner:2"
		p.Spec.MinReadySeconds = ptr.To[int32](0)
		p.Spec.ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/ready", Port: intstr.FromInt32(8000)}}}
		p.Spec.LivenessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"alive"}}}}
	})
	w.run(false, func() bool {
		w.get("p-runner", d)
		now := w.theToken("p-runner").Status.Active.ID
		if d.Spec.Template.Spec.Containers[0].Image == "runner:2" && d.Spec.Template.Annotations["botcore.prettysmart.dev/token-id"] == second {
			t.Fatal("pods of the new pool start with the old token")
		}
		return now != second && w.poolRuns("p")() && d.Spec.Template.Spec.Containers[0].Image == "runner:2"
	})
	c = d.Spec.Template.Spec.Containers[0]
	if d.Spec.MinReadySeconds != 0 || c.ReadinessProbe == nil || c.ReadinessProbe.HTTPGet.Path != "/ready" || c.LivenessProbe == nil || c.LivenessProbe.Exec.Command[0] != "alive" {
		t.Errorf("a pod counts after %d seconds, with the probes %v and %v", d.Spec.MinReadySeconds, c.ReadinessProbe, c.LivenessProbe)
	}
	w.noSecrets()
}

func TestPoolIsScaled(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.pool("p", func(p *v1alpha1.RunnerPool) { p.Spec.Scaling = v1alpha1.PoolScaling{Min: ptr.To[int32](0), Max: 4} })
	w.run(false, w.poolRuns("p"))
	size := func(n int32) func() bool { return func() bool { return w.replicas("p-runner") == n } }
	w.run(false, size(0))

	// Up at once: one look is enough.
	o := w.operator()
	w.runtimes = map[string]scaling.Load{w.id("support"): {Ready: 25, Oldest: time.Second}, w.id("other"): {Ready: 1000}}
	o.round()
	if n := w.replicas("p-runner"); n != 3 {
		t.Errorf("%d pods for 25 turns", n)
	}
	if p := w.thePool("p"); p.Status.QueuedTurns == nil || *p.Status.QueuedTurns != 25 || p.Status.OldestQueued != "1s" {
		t.Errorf("the status is %+v", p.Status)
	}
	w.play()

	// The turns run now, and less and less of them. The pods go only after the window.
	w.runtimes = map[string]scaling.Load{w.id("support"): {Running: 2}}
	began := w.clock.Now()
	w.run(true, size(1))
	if took := w.clock.Now().Sub(began); took < 290*time.Second || took > 330*time.Second {
		t.Errorf("fewer pods after %s", took)
	}

	// Nobody knows: they stay.
	w.loadErr = errors.New("no route to host")
	for range 100 {
		w.pass(o.round())
		w.play()
	}
	p := w.thePool("p")
	if w.replicas("p-runner") != 1 || isTrue(p.Status.Conditions, v1alpha1.Scaling) || reason(p.Status.Conditions, v1alpha1.Scaling) != "NumbersMissing" {
		t.Errorf("%d pods, %+v", w.replicas("p-runner"), p.Status)
	}
	w.loadErr = nil

	// A runtime that has nothing to do.
	w.runtimes = map[string]scaling.Load{w.id("other"): {Ready: 5}}
	w.run(false, size(0))
}

// The installation is given another key, and the instances go on with the one that they have:
// their metrics call the runtimes something else than that key does. And a database that was
// restored may not have the token. Until the operator knows what waits, the pool keeps its size.
func TestPoolWhoseRuntimesAreUnknown(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.runtimes = map[string]scaling.Load{w.id("support"): {Ready: 25}}
	w.botcore("b", nil)
	w.pool("p", func(p *v1alpha1.RunnerPool) {
		p.Spec.Scaling = v1alpha1.PoolScaling{Min: ptr.To[int32](0), Max: 9, ScaleDownAfterSeconds: ptr.To[int32](60)}
	})
	w.run(false, func() bool {
		return w.has("p-runner", &appsv1.Deployment{}) && w.replicas("p-runner") == 3 && w.poolRuns("p")()
	})
	stays := func(why string) {
		t.Helper()
		o := w.operator()
		for range 40 {
			o.round()
			w.play()
			w.pass(5 * time.Second)
		}
		c := meta.FindStatusCondition(w.thePool("p").Status.Conditions, v1alpha1.Scaling)
		if n := w.replicas("p-runner"); n != 3 || c.Reason != "NumbersMissing" || !strings.Contains(c.Message, why) {
			t.Errorf("%d pods, and the condition is %+v", n, c)
		}
	}

	other := installation.NewKey()
	w.giveKey(other)
	w.run(false, func() bool {
		return slices.Equal(w.theToken("p-runner").Status.Active.RuntimeIDs, []string{other.RuntimeID("support")})
	})
	w.runtimes = map[string]scaling.Load{w.id("support"): {Ready: 35}}
	stays("don't have the runtime " + other.RuntimeID("support"))
	w.giveKey(w.installation)
	w.run(false, func() bool { return w.replicas("p-runner") == 4 && w.running("b", "botcore:1")() })
	w.runtimes = map[string]scaling.Load{w.id("support"): {Ready: 25}}
	w.run(false, func() bool { return w.replicas("p-runner") == 3 })

	w.runtimes = map[string]scaling.Load{w.id("support"): {}}
	w.databases["db"].generation *= 2
	w.hold["p-runner-token"] = "Pending"
	stays("isn't stored there again yet")

	w.runtimes = map[string]scaling.Load{w.id("support"): {Ready: 35}}
	clear(w.hold)
	w.must(w.c.Client.Delete(w.ctx(), &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "p-runner-token"}}, client.PropagationPolicy(metav1.DeletePropagationBackground)))
	w.run(false, func() bool { return w.replicas("p-runner") == 4 })
}

// The pod of the Job that stores the token is gone before anybody has read what it said. That
// it ended well is enough: the pool starts and is scaled, and no Job runs again.
func TestPoolWhoseTokenJobLostItsAnswer(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.runtimes = map[string]scaling.Load{w.id("support"): {Ready: 25}}
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))
	commands := w.commands
	w.pool("p", func(p *v1alpha1.RunnerPool) { p.Spec.Scaling = v1alpha1.PoolScaling{Min: ptr.To[int32](0), Max: 9} })
	lost := false
	// All of it with one operator, because another one would begin with a new token.
	w.run(false, func() bool {
		if j := (&batchv1.Job{}); !lost && w.has("p-runner-token", j) && jobEnded(j) {
			for _, p := range w.pods(map[string]string{"batch.kubernetes.io/controller-uid": string(j.UID)}) {
				w.kill(&p)
			}
			lost = true
		}
		return lost && w.has("p-runner", &appsv1.Deployment{}) && w.replicas("p-runner") == 3
	})
	if a := w.theToken("p-runner").Status.Active; !slices.Equal(a.RuntimeIDs, []string{w.id("support")}) || w.commands != commands+1 {
		t.Errorf("%d Jobs, and the token is %+v", w.commands-commands, a)
	}
}

// The operator works out what the metrics call the runtimes, from their names and the
// installation key. Without the key it doesn't know. With another key they are others, and
// the token stays.
func TestRuntimesFollowTheInstallationKey(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.runtimes = map[string]scaling.Load{w.id("support"): {Ready: 25}}
	w.botcore("b", nil)
	w.pool("p", func(p *v1alpha1.RunnerPool) {
		p.Spec.Runtimes = []string{"support", "sales"}
		p.Spec.Scaling = v1alpha1.PoolScaling{Min: ptr.To[int32](0), Max: 9}
	})
	size := func(n int32) func() bool {
		return func() bool { return w.has("p-runner", &appsv1.Deployment{}) && w.replicas("p-runner") == n }
	}
	w.run(false, size(3))
	w.run(false, w.running("b", "botcore:1"))
	first := w.theToken("p-runner").Status.Active
	if !slices.Equal(first.RuntimeIDs, []string{w.id("support"), w.id("sales")}) { // in the order of the spec
		t.Errorf("the token is %+v", first)
	}
	commands := w.commands

	// No key: the pool keeps its size, and both say why.
	w.must(w.c.Client.Delete(w.ctx(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "installation-key"}}))
	w.run(false, func() bool {
		return reason(w.thePool("p").Status.Conditions, v1alpha1.Scaling) == "NumbersMissing"
	})
	w.runtimes[w.id("support")] = scaling.Load{Ready: 85}
	o := w.operator()
	for range 10 {
		o.round()
		w.play()
		w.pass(time.Minute)
	}
	now := w.theToken("p-runner")
	if c := meta.FindStatusCondition(now.Status.Conditions, v1alpha1.Ready); len(now.Status.Active.RuntimeIDs) != 0 || c.Status != metav1.ConditionTrue ||
		!strings.Contains(c.Message, "no pool can be scaled by them: there is no Secret installation-key") {
		t.Errorf("the token is %+v, and the condition %+v", now.Status.Active, c)
	}
	if c := meta.FindStatusCondition(w.thePool("p").Status.Conditions, v1alpha1.Scaling); !strings.Contains(c.Message, "BotcoreToken p-runner says why") {
		t.Errorf("the condition of the pool is %+v", c)
	}
	if !size(3)() {
		t.Errorf("%d pods", w.replicas("p-runner"))
	}

	// The key is replaced, as "botcore key replace" does it while nothing runs.
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Suspend = true })
	w.run(true, func() bool { return w.status("b").Phase == phaseSuspended })
	w.installation = installation.NewKey()
	w.databases["db"].key = w.installation.Reveal()
	w.giveKey(w.installation)
	w.runtimes = map[string]scaling.Load{w.id("sales"): {Ready: 45}}
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Suspend = false })
	w.run(true, func() bool { return size(5)() && w.running("b", "botcore:1")() })
	if a := w.theToken("p-runner").Status.Active; a.ID != first.ID || !slices.Equal(a.RuntimeIDs, []string{w.id("support"), w.id("sales")}) {
		t.Errorf("the token is %+v, and it was %+v", a, first)
	}
	// Only the check of the tables, and none for the token.
	if w.commands > commands+2 {
		t.Errorf("%d Jobs", w.commands-commands)
	}
	w.noSecrets()
}

// A new image that never gets ready keeps the old pods, whose token has to go on working.
func TestTokenOfPodsThatStay(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.pool("p", nil)
	w.run(false, w.poolRuns("p"))
	first := w.theToken("p-runner").Status.Active.ID
	w.unready = true
	w.changePool("p", func(p *v1alpha1.RunnerPool) {
		p.Spec.Runtimes, p.Spec.Image = []string{"support", "sales"}, "runner:typo"
	})
	w.run(false, func() bool { return len(w.pods(render.PoolSelector("p"))) == 2 && w.active("p-runner")() })
	o := w.operator()
	for began := w.clock.Now(); w.clock.Now().Sub(began) < 2*time.Hour; {
		o.round()
		w.play()
		w.pass(time.Minute)
	}
	tok := w.theToken("p-runner")
	if w.databases["db"].tokens[first].revoked || len(tok.Status.Retiring) != 1 || tok.Status.Retiring[0].ID != first {
		t.Fatalf("the old token isn't kept: %+v", tok.Status)
	}
	if c := meta.FindStatusCondition(tok.Status.Conditions, v1alpha1.Ready); c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, first+", works until these pods have ended") {
		t.Errorf("nothing says why it still works: %+v", c)
	}
	w.unready = false
	w.changePool("p", func(p *v1alpha1.RunnerPool) { p.Spec.Image = "runner:2" })
	w.run(true, func() bool { return w.poolRuns("p")() && w.databases["db"].tokens[first].revoked })
	w.run(false, func() bool { return len(w.theToken("p-runner").Status.Retiring) == 0 })
}

// A pod is made from a template that names a token, and starts when the Secret already has a
// later one. That one has to go on working for as long as the pod is there, although no pod
// names it. The world checks that no runner's token is revoked.
func TestTokenOfPodsThatStartLate(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.pool("p", nil)
	w.run(false, w.poolRuns("p"))
	ids := []string{w.theToken("p-runner").Status.Active.ID}
	// The cluster refuses the new template, so the pool stays with the old one.
	rotate := func(runtime string) {
		w.changePool("p", func(p *v1alpha1.RunnerPool) {
			p.Spec.Runtimes = []string{"support", runtime}
			p.Spec.Resources = &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
				Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}}
		})
		w.run(false, func() bool {
			a := w.theToken("p-runner").Status.Active
			return a != nil && a.ID != ids[len(ids)-1] && w.active("p-runner")()
		})
		ids = append(ids, w.theToken("p-runner").Status.Active.ID)
	}
	rotate("x")
	w.runtimes = map[string]scaling.Load{w.id("support"): {Ready: 25}}
	w.run(false, func() bool { return len(w.pods(render.PoolSelector("p"))) == 3 })
	rotate("y")
	o := w.operator()
	for began := w.clock.Now(); w.clock.Now().Sub(began) < time.Hour; {
		o.round()
		w.play()
		w.pass(time.Minute)
	}
	var kept []string
	for _, r := range w.theToken("p-runner").Status.Retiring {
		kept = append(kept, r.ID)
	}
	if !slices.Equal(kept, ids[:2]) || w.databases["db"].tokens[ids[1]].revoked {
		t.Errorf("of the tokens %q, %q are kept", ids, kept)
	}

	w.changePool("p", func(p *v1alpha1.RunnerPool) { p.Spec.Resources = nil })
	w.run(true, func() bool {
		return w.poolRuns("p")() && len(w.theToken("p-runner").Status.Retiring) == 0 && w.databases["db"].tokens[ids[0]].revoked && w.databases["db"].tokens[ids[1]].revoked
	})
}

// The runners of a deleted pool finish or hand back their turns first, for which they need
// their token.
func TestPoolIsDeleted(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.pool("p", nil)
	w.run(false, w.poolRuns("p"))
	id := w.theToken("p-runner").Status.Active.ID
	w.keepPods = true
	w.must(w.c.Client.Delete(w.ctx(), w.thePool("p")))
	waits := func() *metav1.Condition {
		return meta.FindStatusCondition(w.theToken("p-runner").Status.Conditions, v1alpha1.Progressing)
	}
	w.run(true, func() bool { return waits().Reason == "WaitingForPods" })
	if isTrue(w.theToken("p-runner").Status.Conditions, v1alpha1.Degraded) || w.databases["db"].tokens[id].revoked {
		t.Errorf("the status is %+v", w.theToken("p-runner").Status)
	}
	// They have a minute to end. Long after it, somebody has to look.
	w.pass(revokeFor + time.Minute)
	w.run(true, func() bool { return isTrue(w.theToken("p-runner").Status.Conditions, v1alpha1.Degraded) })
	if !strings.Contains(waits().Message, "botcore token revoke "+id) {
		t.Errorf("nothing says what to do: %+v", waits())
	}
	w.keepPods = false
	w.run(true, w.gone("p-runner"))
	if !w.databases["db"].tokens[id].revoked {
		t.Error("the token still works")
	}

	// If only the token is deleted, its pool waits for another one. So it is revoked at
	// once, although pods use it.
	w.pool("q", nil)
	w.run(false, w.poolRuns("q"))
	id = w.theToken("q-runner").Status.Active.ID
	w.byHand = true
	w.deleteToken("q-runner")
	w.run(false, func() bool {
		return w.databases["db"].tokens[id].revoked && w.has("q-runner", &v1alpha1.BotcoreToken{}) && w.poolRuns("q")() && w.theToken("q-runner").Status.Active.ID != id
	})
}

func TestPoolThatIsRefused(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.pool("p", nil)
	w.run(false, w.poolRuns("p"))
	before := &appsv1.Deployment{}
	w.get("p-runner", before)
	w.changePool("p", func(p *v1alpha1.RunnerPool) {
		p.Spec.Image = "runner:2"
		p.Spec.Resources = &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
			Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}}
	})
	refused := func() bool {
		return reason(w.thePool("p").Status.Conditions, v1alpha1.Degraded) == "ObjectRefused"
	}
	w.run(false, refused)
	// The runners that are there are still scaled.
	w.runtimes = map[string]scaling.Load{w.id("support"): {Ready: 25, Oldest: time.Second}}
	w.run(false, func() bool { return w.replicas("p-runner") == 3 })
	o := w.operator()
	for range 5 {
		w.pass(o.round())
		w.play()
	}
	p := w.thePool("p")
	if !refused() || p.Status.ObservedGeneration != p.Generation || !isTrue(p.Status.Conditions, v1alpha1.Ready) || p.Status.Pods != "3/3" || w.events.count("ObjectRefused") != 1 {
		t.Errorf("the status is %+v, and the Events are %q", p.Status, w.events.all)
	}
	now := &appsv1.Deployment{}
	if w.get("p-runner", now); now.Spec.Template.String() != before.Spec.Template.String() {
		t.Error("the pods were changed")
	}
	w.changePool("p", func(p *v1alpha1.RunnerPool) { p.Spec.Resources = nil })
	w.run(false, w.poolRuns("p"))

	// The token is refused.
	w.quota(true, "count/botcoretokens.botcore.prettysmart.dev", &v1alpha1.BotcoreToken{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "try"},
		Spec: v1alpha1.BotcoreTokenSpec{Botcore: v1alpha1.LocalRef{Name: "b"}, Kind: v1alpha1.RunnerToken, Runtimes: []string{"a"}, Tenants: []string{"a"}}})
	w.byHand = true
	w.deleteToken("p-runner")
	w.run(false, func() bool { return !w.has("p-runner", &v1alpha1.BotcoreToken{}) && refused() })
	w.changePool("p", func(p *v1alpha1.RunnerPool) {
		p.Spec.Scaling = v1alpha1.PoolScaling{Mode: v1alpha1.ScaleByNobody, Min: ptr.To[int32](5)}
	})
	w.run(false, func() bool { return refused() && w.replicas("p-runner") == 5 })
}

func TestPoolWhoseBotcoreIsMissing(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.pool("p", nil)
	w.run(false, func() bool { return reason(w.thePool("p").Status.Conditions, v1alpha1.Degraded) == "BotcoreMissing" })
	w.botcore("b", nil)
	w.run(false, w.poolRuns("p"))
}

func TestPoolOfAnotherAutoscaler(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.pool("p", func(p *v1alpha1.RunnerPool) { p.Spec.Scaling = v1alpha1.PoolScaling{Mode: v1alpha1.ScaleByHPA, Max: 7} })
	delegated := func() bool {
		return w.poolRuns("p")() && reason(w.thePool("p").Status.Conditions, v1alpha1.Scaling) == "Delegated"
	}
	w.run(false, delegated)
	hpa := &autoscalingv2.HorizontalPodAutoscaler{}
	w.get("p-runner", hpa)
	if m := hpa.Spec.Metrics[0].External; hpa.Spec.MaxReplicas != 7 || !slices.Equal(m.Metric.Selector.MatchExpressions[0].Values, []string{w.id("support")}) {
		t.Errorf("the autoscaler is %+v", hpa.Spec)
	}
	w.runtimes = map[string]scaling.Load{w.id("support"): {Ready: 1000}}
	d := &appsv1.Deployment{}
	w.get("p-runner", d)
	d.Spec.Replicas = ptr.To[int32](5)
	w.must(w.c.Client.Update(w.ctx(), d))
	w.changePool("p", func(p *v1alpha1.RunnerPool) { p.Spec.Image = "runner:2" })
	w.run(true, func() bool {
		if n := w.replicas("p-runner"); n != 5 {
			t.Fatalf("%d pods, and the autoscaler wanted 5", n)
		}
		return delegated()
	})

	// KEDA, first without it.
	w.changePool("p", func(p *v1alpha1.RunnerPool) {
		p.Spec.Scaling.Mode, p.Spec.Scaling.KEDA = v1alpha1.ScaleByKEDA, &v1alpha1.KEDA{PrometheusURL: "http://prometheus:9090"}
	})
	w.run(false, func() bool { return reason(w.thePool("p").Status.Conditions, v1alpha1.Scaling) == "KEDAMissing" })
	crd := &apiextensionsv1.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: "scaledobjects.keda.sh"}, Spec: apiextensionsv1.CustomResourceDefinitionSpec{
		Group: "keda.sh", Scope: apiextensionsv1.NamespaceScoped, Names: apiextensionsv1.CustomResourceDefinitionNames{Plural: "scaledobjects", Singular: "scaledobject", Kind: "ScaledObject", ListKind: "ScaledObjectList"},
		Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{Name: "v1alpha1", Served: true, Storage: true, Schema: &apiextensionsv1.CustomResourceValidation{
			OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: ptr.To(true)}}}}}}
	_, err := envtest.InstallCRDs(w.c.Config, envtest.CRDInstallOptions{CRDs: []*apiextensionsv1.CustomResourceDefinition{crd}})
	w.must(err)
	w.run(true, delegated)
	so := &unstructured.Unstructured{}
	so.SetAPIVersion("keda.sh/v1alpha1")
	so.SetKind("ScaledObject")
	w.get("p-runner", so)
	query, _, _ := unstructured.NestedSlice(so.Object, "spec", "triggers")
	if q := query[0].(map[string]any)["metadata"].(map[string]any)["query"].(string); !strings.Contains(q, `runtime_id=~"`+w.id("support")+`"`) {
		t.Errorf("the query is %q", q)
	}
	if w.has("p-runner", hpa) {
		t.Error("two autoscalers fight over the pool")
	}

	w.changePool("p", func(p *v1alpha1.RunnerPool) {
		p.Spec.Scaling = v1alpha1.PoolScaling{Mode: v1alpha1.ScaleByNobody, Min: ptr.To[int32](2), Max: 7}
	})
	w.run(false, func() bool { return w.replicas("p-runner") == 2 && !w.has("p-runner", so) })
}

// What stops pods from getting ready is in the status at once, and not only once Kubernetes
// has given the Deployment up. What a container wrote is there only for botcore's own.
func TestPodsThatDontGetOn(t *testing.T) {
	t.Parallel()
	pull := &corev1.ContainerStatus{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: `Back-off pulling image "typo"`}}}
	crash := &corev1.ContainerStatus{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff", Message: "back-off 10s"}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 7, Message: "a line before\nthe reason is here\n"}}}
	for _, c := range []struct {
		name       string
		trouble    *corev1.ContainerStatus
		pool, both string // what the status of the pool and that of the installation have to say
	}{
		{"image", pull, `ImagePullBackOff Back-off pulling image "typo"`, `ImagePullBackOff Back-off pulling image "typo"`},
		{"crash", crash, "exit code 7", "the reason is here"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w := newWorld(t)
			w.botcore("b", nil)
			w.pool("p", nil)
			w.run(false, w.poolRuns("p"))
			w.unready, w.trouble = true, c.trouble
			w.changePool("p", func(p *v1alpha1.RunnerPool) { p.Spec.Image = "runner:typo" })
			w.change("b", func(b *v1alpha1.Botcore) {
				b.Spec.Resources = &corev1.ResourceRequirements{Requests: corev1.ResourceList{"cpu": resource.MustParse("2")}}
			})
			degraded := func(all []metav1.Condition) string {
				if c := meta.FindStatusCondition(all, v1alpha1.Degraded); c != nil && c.Status == metav1.ConditionTrue {
					return c.Message
				}
				return ""
			}
			var pool, both string
			w.run(false, func() bool {
				p, b := &v1alpha1.RunnerPool{}, &v1alpha1.Botcore{}
				w.get("p", p)
				w.get("b", b)
				pool, both = degraded(p.Status.Conditions), degraded(b.Status.Conditions)
				return pool != "" && both != ""
			})
			if !strings.Contains(pool, c.pool) || strings.Contains(pool, "the reason is here") {
				t.Errorf("the pool says %q", pool)
			}
			if !strings.Contains(both, c.both) || strings.Contains(both, "a line before") {
				t.Errorf("the installation says %q", both)
			}
			w.unready = false
			w.changePool("p", func(p *v1alpha1.RunnerPool) { p.Spec.Image = "runner:2" })
			w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Resources = nil })
			w.run(false, func() bool {
				p, b := &v1alpha1.RunnerPool{}, &v1alpha1.Botcore{}
				w.get("p", p)
				w.get("b", b)
				return degraded(p.Status.Conditions) == "" && degraded(b.Status.Conditions) == "" && w.poolRuns("p")()
			})
		})
	}
}
