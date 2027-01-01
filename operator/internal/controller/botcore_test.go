package controller

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
	"github.com/prettysmartdev/botcore/operator/internal/render"
	"github.com/prettysmartdev/botcore/server/installation"
)

func (w *world) image(name, image string) {
	w.change(name, func(b *v1alpha1.Botcore) { b.Spec.Image = image })
}

func (w *world) status(name string) v1alpha1.BotcoreStatus {
	w.t.Helper()
	b := &v1alpha1.Botcore{}
	w.get(name, b)
	return b.Status
}

func (w *world) replicas(name string) int32 {
	w.t.Helper()
	d := &appsv1.Deployment{}
	w.get(name, d)
	return *d.Spec.Replicas
}

func (w *world) says(name, kind, reasonWanted string) func() bool {
	return func() bool {
		b := &v1alpha1.Botcore{}
		w.get(name, b)
		return isTrue(b.Status.Conditions, kind) && reason(b.Status.Conditions, kind) == reasonWanted
	}
}

func TestInstallation(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))
	s := w.status("b")
	if s.SchemaVersion != 200 || s.Instances != "2/2" || s.Version != "1" || s.StoreGeneration == "" || s.URL != "http://b."+w.ns+".svc:8080" || s.LastError != "" {
		t.Errorf("the status is %+v", s)
	}
	for _, o := range []client.Object{&appsv1.Deployment{}, &corev1.Service{}, &corev1.ServiceAccount{}, &policyv1.PodDisruptionBudget{}, &networkingv1.NetworkPolicy{}} {
		w.get("b", o)
		if refs := o.GetOwnerReferences(); len(refs) != 1 || refs[0].Name != "b" || !*refs[0].Controller {
			t.Errorf("%T belongs to %v", o, refs)
		}
	}

	// What is turned off goes away again, and what is turned on comes.
	w.change("b", func(b *v1alpha1.Botcore) {
		b.Spec.PodDisruptionBudget.Enabled, b.Spec.NetworkPolicy.Enabled = ptr.To(false), ptr.To(false)
		b.Spec.Replicas, b.Spec.Autoscaling = nil, &v1alpha1.Autoscaling{MaxReplicas: 3}
	})
	w.run(false, func() bool {
		return w.running("b", "botcore:1")() && !w.has("b", &policyv1.PodDisruptionBudget{}) && !w.has("b", &networkingv1.NetworkPolicy{}) && w.has("b", &autoscalingv2.HorizontalPodAutoscaler{})
	})
	// The autoscaler decides, and the operator doesn't take it back.
	d := &appsv1.Deployment{}
	w.get("b", d)
	d.Spec.Replicas = ptr.To[int32](3)
	w.must(w.c.Client.Update(w.ctx(), d))
	w.run(true, func() bool { return w.status("b").Instances == "3/3" })
	w.operator().round()
	if n := w.replicas("b"); n != 3 {
		t.Errorf("%d replicas, and the autoscaler wanted 3", n)
	}
}

// Every transition of the state machine, with the operator dying at each of its writes
// and with another operator at every step. The world checks that no instance starts on
// tables that aren't its own, and that no migration runs beside an instance.
func TestUpgrades(t *testing.T) {
	t.Parallel()
	scenario := func(restart bool) func(t *testing.T, w *world) {
		return func(t *testing.T, w *world) {
			w.botcore("b", nil)
			w.run(restart, w.running("b", "botcore:1"))

			// The same tables: never without instances.
			w.image("b", "botcore:1.1")
			w.run(restart, func() bool {
				if w.replicas("b") != 2 {
					t.Error("the instances were stopped, although the tables stay")
				}
				return w.running("b", "botcore:1.1")()
			})

			// Others: all stop, and the first migration fails.
			w.databases["db"].failures = 1
			w.image("b", "botcore:2")
			w.run(restart, w.running("b", "botcore:2"))
			if s := w.status("b"); s.SchemaVersion != 201 || s.Instances != "2/2" || s.LastError != "" {
				t.Errorf("the status is %+v", s)
			}
		}
	}
	t.Run("restart at every step", func(t *testing.T) { scenario(true)(t, newWorld(t)) })
	everyCrash(t, scenario(false))
}

func TestMigrationThatFails(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))
	w.databases["db"].failures = 3
	w.image("b", "botcore:2")
	w.run(false, w.says("b", v1alpha1.Degraded, "MigrationFailed"))
	if n := len(w.pods(render.ServerSelector("b"))); n != 0 {
		t.Errorf("%d instances run, although the migration has failed", n)
	}
	if s := w.status("b"); !strings.Contains(s.LastError, "a lock couldn't be had") {
		t.Errorf("the last error is %q", s.LastError)
	}
	if w.events.count("MigrationFailed") != 1 {
		t.Errorf("the Events are %q", w.events.all)
	}
	w.run(true, w.running("b", "botcore:2"))
	if w.databases["db"].failures != 0 {
		t.Error("it wasn't tried again")
	}

	// The way back, before anything was migrated: the old image comes back.
	w.databases["db"].failures = 1000
	w.image("b", "botcore:3")
	w.run(false, w.says("b", v1alpha1.Degraded, "MigrationFailed"))
	w.image("b", "botcore:2")
	w.databases["db"].failures = 0
	w.run(false, w.running("b", "botcore:2"))
	if w.databases["db"].has != 201 {
		t.Error("the tables were changed")
	}
}

// A migration that hangs is stopped and tried again, and the status says so, also while its
// pod still ends.
func TestMigrationThatHangs(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", func(b *v1alpha1.Botcore) { b.Spec.Migration.ActiveDeadlineSeconds = 60 })
	w.token("t", nil)
	w.hold["t-token"] = "Running"
	seconds := func(name string) int64 {
		j := &batchv1.Job{}
		w.get(name, j)
		return ptr.Deref(j.Spec.ActiveDeadlineSeconds, 0)
	}
	w.run(false, func() bool { return w.running("b", "botcore:1")() && w.has("t-token", &batchv1.Job{}) })
	if n := seconds("t-token"); n != 600 {
		t.Errorf("the Job for a token may take %d seconds", n)
	}
	clear(w.hold)
	w.hold["b-migrate"], w.hold["b-check"] = "Stopping", "Running"
	w.image("b", "botcore:2")
	w.run(false, func() bool { return w.has("b-check", &batchv1.Job{}) })
	if n := seconds("b-check"); n != 600 {
		t.Errorf("the check may take %d seconds", n)
	}
	delete(w.hold, "b-check")
	w.run(false, w.says("b", v1alpha1.Degraded, "Migrating"))
	if s := w.status("b"); !strings.Contains(s.LastError, "longer than specified deadline") {
		t.Errorf("the last error is %q", s.LastError)
	}
	if n := seconds("b-migrate"); n != 60 {
		t.Errorf("the migration may take %d seconds", n)
	}
	w.hold["b-migrate"] = "Stopped"
	w.run(false, w.says("b", v1alpha1.Degraded, "MigrationFailed"))
	if s := w.status("b"); !strings.Contains(s.LastError, "60 seconds of spec.migration.activeDeadlineSeconds") || w.replicas("b") != 0 {
		t.Errorf("the last error is %q", s.LastError)
	}
	clear(w.hold)
	w.run(false, w.running("b", "botcore:2"))
}

func TestDowngradeIsRefused(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", func(b *v1alpha1.Botcore) { b.Spec.Image = "botcore:2" })
	w.run(false, w.running("b", "botcore:2"))
	before := &appsv1.Deployment{}
	w.get("b", before)
	w.image("b", "botcore:1")
	w.run(false, w.says("b", v1alpha1.Degraded, "DowngradeRefused"))
	o := w.operator()
	for range 20 {
		w.pass(o.round())
		w.play()
	}
	after := &appsv1.Deployment{}
	w.get("b", after)
	if before.Generation != after.Generation || w.databases["db"].has != 201 {
		t.Error("something was changed")
	}
	s := w.status("b")
	if w.events.count("UpgradeRefused") != 1 || s.Phase != phaseRefused || !strings.Contains(s.LastError, "201") || !strings.Contains(s.LastError, "200") {
		t.Errorf("Events %q, status %+v", w.events.all, s)
	}
	if !isTrue(s.Conditions, v1alpha1.Ready) {
		t.Error("the old instances still work, so it is ready")
	}
	w.image("b", "botcore:2")
	w.run(false, w.running("b", "botcore:2"))
}

// A database with tables from before the first release is left as it is, and no instance
// runs on it. With an empty one in its place it goes on.
func TestOldLayoutIsRefused(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.databases["db"].has = 107
	w.botcore("b", nil)
	w.run(false, w.says("b", v1alpha1.Degraded, "OldLayout"))
	s := w.status("b")
	if s.Phase != phaseRefused || s.SchemaVersion != 107 || !strings.Contains(s.LastError, "the database has layout 107") || w.databases["db"].has != 107 ||
		w.has("b-migrate", &batchv1.Job{}) || len(w.pods(render.ServerSelector("b"))) != 0 {
		t.Errorf("tables of version %d, and the status %+v", w.databases["db"].has, s)
	}
	w.databases["db"].has = 0
	w.run(false, w.running("b", "botcore:1"))
}

// The image changes again while a migration is on its way.
func TestChangeDuringMigration(t *testing.T) {
	t.Parallel()
	for _, hold := range []string{"Pending", "Running"} {
		t.Run(hold, func(t *testing.T) {
			w := newWorld(t)
			w.botcore("b", nil)
			w.run(false, w.running("b", "botcore:1"))
			w.hold["b-migrate"] = hold
			w.image("b", "botcore:2")
			w.run(false, func() bool { return len(w.pods(map[string]string{"batch.kubernetes.io/job-name": "b-migrate"})) == 1 })
			job := &batchv1.Job{}
			w.get("b-migrate", job)
			w.image("b", "botcore:3")
			o := w.operator()
			for range 10 {
				w.pass(o.round())
				w.play()
			}
			now := &batchv1.Job{}
			same := w.has("b-migrate", now) && now.UID == job.UID
			if hold == "Running" && !same {
				t.Error("a migration that ran was broken off")
			}
			if hold == "Pending" && same {
				t.Error("a migration that can't start holds up everything")
			}
			w.hold = map[string]string{}
			w.run(true, w.running("b", "botcore:3"))
		})
	}
}

// A pod that is on a node that nobody hears of any more may still run.
func TestNothingIsMigratedBesideAnOldInstance(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))
	w.keepPods = true
	w.image("b", "botcore:2")
	w.run(true, w.says("b", v1alpha1.Degraded, "InstanceSurvives"))
	if w.has("b-migrate", &batchv1.Job{}) || w.databases["db"].has != 200 {
		t.Error("the migration has begun")
	}
	if s := w.status("b"); len(s.Outdated) != 2 {
		t.Errorf("the instances that are left are %q", s.Outdated)
	}
	// Somebody starts more of them.
	w.keepPods = false
	d := &appsv1.Deployment{}
	w.get("b", d)
	d.Spec.Replicas = ptr.To[int32](5)
	w.must(w.c.Client.Update(w.ctx(), d))
	w.run(true, func() bool {
		if s := w.status("b"); w.has("b-migrate", &batchv1.Job{}) && s.Phase == phaseMigrating && s.LastError != "" {
			t.Errorf("all instances are gone, and the last error is %q", s.LastError)
		}
		return w.running("b", "botcore:2")()
	})
	if n := w.replicas("b"); n != 2 {
		t.Errorf("%d replicas", n)
	}
}

// A node was lost before the upgrade, and its pod is still there. The migration can't begin
// beside it, so nothing is stopped for it, and the old image comes back without a downtime.
func TestNothingStopsWhileALostInstanceIsThere(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))
	server := func(gone bool) (out []corev1.Pod) {
		for _, p := range w.pods(render.ServerSelector("b")) {
			if p.DeletionTimestamp.IsZero() != gone {
				out = append(out, p)
			}
		}
		return out
	}
	w.keepPods = true
	lost := server(false)[0]
	w.must(w.c.Client.Delete(w.ctx(), &lost))
	w.play()
	w.pass(10 * time.Minute)

	w.image("b", "botcore:2")
	w.run(true, w.says("b", v1alpha1.Degraded, "InstanceSurvives"))
	for range 5 {
		w.pass(w.operator().round())
		w.play()
	}
	if n := w.replicas("b"); n != 2 || len(server(false)) != 2 {
		t.Errorf("%d replicas and %d pods are left of 2", n, len(server(false)))
	}
	if s := w.status("b"); !slices.Equal(s.Outdated, []string{lost.Name}) || w.has("b-migrate", &batchv1.Job{}) {
		t.Errorf("the instances that are in the way are %q", s.Outdated)
	}
	w.image("b", "botcore:1")
	w.run(true, w.running("b", "botcore:1"))
	if s := w.status("b"); len(s.Outdated) != 0 || s.LastError != "" {
		t.Errorf("the old image is back, with %q in the way and the error %q", s.Outdated, s.LastError)
	}

	w.image("b", "botcore:2")
	w.run(true, w.says("b", v1alpha1.Degraded, "InstanceSurvives"))
	w.keepPods = false
	w.run(true, w.running("b", "botcore:2"))
}

func TestInstanceThatIsOlderThanTheTables(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))
	w.outdated = true
	w.run(false, w.says("b", v1alpha1.Degraded, "TablesNewer"))
	if s := w.status("b"); len(s.Outdated) != 2 || isTrue(s.Conditions, v1alpha1.Migrated) {
		t.Errorf("the status is %+v", s)
	}
}

func TestSuspend(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", func(b *v1alpha1.Botcore) { b.Spec.Replicas = ptr.To[int32](3) })
	w.run(false, w.running("b", "botcore:1"))
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Suspend = true })
	w.run(true, func() bool { return w.status("b").Phase == phaseSuspended })
	if n := len(w.pods(render.ServerSelector("b"))); n != 0 {
		t.Errorf("%d instances run", n)
	}
	// The database can be anything now, so it is looked at again.
	w.databases["db"].has = 0
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Suspend = false })
	w.run(true, w.running("b", "botcore:1"))
	if n := w.replicas("b"); n != 3 {
		t.Errorf("%d replicas", n)
	}
}

func TestSecretOfTheDatabase(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.must(w.c.Client.Delete(w.ctx(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "db"}}))
	w.botcore("b", nil)
	w.run(false, w.says("b", v1alpha1.Degraded, "SecretMissing"))
	w.secret("db", "postgres://one")
	w.run(false, w.running("b", "botcore:1"))
	stops := func() bool {
		t.Helper()
		stopped := false
		w.run(true, func() bool {
			stopped = stopped || w.replicas("b") == 0
			return w.running("b", "botcore:1")()
		})
		return stopped
	}

	// Another password. That it is the same database can't be seen from here, so all stop.
	w.secret("db", "postgres://two")
	w.run(true, func() bool { return w.replicas("b") == 0 })
	stops()
	for _, p := range w.pods(render.ServerSelector("b")) {
		if p.Annotations[urlAnnotation] != "postgres://two" {
			t.Errorf("%s still has %s", p.Name, p.Annotations[urlAnnotation])
		}
	}

	// Another database: no old instance may be left beside a new one.
	w.databases["other"] = &database{has: 200, generation: 1 << 61, tokens: map[string]*stored{}}
	w.secret("other", "postgres://other")
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Database.URLSecret.Name = "other" })
	if !stops() {
		t.Error("instances of two databases ran beside each other")
	}

	// Without the Secret, or without its key, what runs goes on.
	w.must(w.c.Client.Update(w.ctx(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "other"}, StringData: map[string]string{"uri": "postgres://other"}}))
	w.run(false, w.says("b", v1alpha1.Degraded, "SecretMissing"))
	if s := w.status("b"); !strings.Contains(s.LastError, "nothing under the key url") {
		t.Errorf("the last error is %q", s.LastError)
	}
	w.must(w.c.Client.Delete(w.ctx(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "other"}}))
	w.run(false, w.says("b", v1alpha1.Degraded, "SecretMissing"))
	if n := w.replicas("b"); n != 2 {
		t.Errorf("%d replicas", n)
	}
}

// The same Secret names another database now, a copy of the first one with the same tables
// and the same store generation. Nothing but the URL tells them apart. The world checks that
// instances with two URLs are never there at once.
func TestSecretThatNamesAnotherDatabase(t *testing.T) {
	t.Parallel()
	everyCrash(t, func(t *testing.T, w *world) {
		w.databases["db"].has = 200
		w.botcore("b", nil)
		w.token("t", nil)
		w.run(false, func() bool { return w.running("b", "botcore:1")() && w.active("t")() })
		w.copied()
		w.secret("db", "postgres://copy")
		// A token asked for right now must not go to the copy while the instances are of the
		// first one: its Job would.
		w.changeToken("t", func(t *v1alpha1.BotcoreToken) { t.Spec.Rotation = "1" })
		o := w.operator()
		o.reconcile(o.tokens, "t")
		w.play()
		o.reconcile(o.tokens, "t")
		if !w.died {
			if w.has("t-token", &batchv1.Job{}) {
				t.Error("a Job for a token works on a database that no instance uses")
			}
			// Everything stops before the new database is even asked.
			o.reconcile(o.botcores, "b")
			if !w.died && (w.replicas("b") != 0 || w.has("b-check", &batchv1.Job{})) {
				t.Error("the instances weren't stopped at once")
			}
		}
		w.run(false, func() bool { return w.replicas("b") == 2 && w.running("b", "botcore:1")() && w.active("t")() })
		for _, p := range w.pods(render.ServerSelector("b")) {
			if p.Annotations[urlAnnotation] != "postgres://copy" {
				t.Errorf("%s still has %s", p.Name, p.Annotations[urlAnnotation])
			}
		}
	})
}

// The URL changes while another Secret of the database isn't there. That one can't be
// compared, but the URL can, so the instances stop all the same, and before anything is said
// about the other. What can't be read stops nothing.
func TestURLChangesWhileAnotherSecretIsMissing(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))
	w.copied()
	w.change("b", func(b *v1alpha1.Botcore) {
		b.Spec.Database.CASecret, b.Spec.Database.DirectURLSecret = &v1alpha1.KeyRef{Name: "not-yet"}, &v1alpha1.KeyRef{Name: "nor-this"}
	})
	w.run(false, w.says("b", v1alpha1.Degraded, "SecretMissing"))
	if s := w.status("b"); w.replicas("b") != 2 || !strings.Contains(s.LastError, "What runs is left alone") {
		t.Errorf("%d replicas, and the last error is %q", w.replicas("b"), s.LastError)
	}
	w.secret("db", "postgres://copy")
	w.run(true, func() bool { return w.says("b", v1alpha1.Degraded, "SecretMissing")() && w.replicas("b") == 0 })
	if s := w.status("b"); !strings.Contains(s.LastError, "No instance runs until then") {
		t.Errorf("the last error is %q", s.LastError)
	}
	w.secretWith("not-yet", map[string]string{"ca.crt": "one"})
	w.secret("nor-this", "postgres://copy")
	w.run(true, func() bool { return w.replicas("b") == 2 && w.running("b", "botcore:1")() })
}

// Without the installation key, or with something else in its place, nothing is started and
// what runs goes on. The operator never makes a key, and doesn't repeat what it has read.
func TestSecretOfTheInstallationKey(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	const password = "hunter2-hunter2"
	remove := func() {
		w.must(w.c.Client.Delete(w.ctx(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "installation-key"}}))
	}
	remove()
	w.botcore("b", nil)
	w.token("t", nil)
	w.run(false, w.says("b", v1alpha1.Degraded, "SecretMissing"))
	if s := w.status("b"); !strings.Contains(s.LastError, "there is no Secret installation-key") || !strings.Contains(s.LastError, "botcore init") {
		t.Errorf("the last error is %q", s.LastError)
	}
	w.secretWith("installation-key", map[string]string{"another": w.installation.Reveal()})
	w.run(true, func() bool { return strings.Contains(w.status("b").LastError, "nothing under the key key") })
	w.secretWith("installation-key", map[string]string{"key": password})
	w.run(true, w.says("b", v1alpha1.Degraded, "InstallationKeyInvalid"))
	if w.has("b", &appsv1.Deployment{}) || w.commands != 0 || w.has("b-fingerprint", &corev1.Secret{}) {
		t.Errorf("something was begun without a key: %d Jobs", w.commands)
	}
	w.giveKey(w.installation)
	w.run(true, w.running("b", "botcore:1"))
	w.run(false, w.active("t"))

	// It is gone or wrong while instances run. The Jobs for tokens don't need it.
	d := &appsv1.Deployment{}
	w.get("b", d)
	remove()
	w.run(false, w.says("b", v1alpha1.Degraded, "SecretMissing"))
	first := w.theToken("t").Status.Active.ID
	w.changeToken("t", func(t *v1alpha1.BotcoreToken) { t.Spec.Rotation = "1" })
	w.run(false, func() bool { return w.active("t")() && w.theToken("t").Status.Active.ID != first })
	whole := w.installation.Reveal()
	w.secretWith("installation-key", map[string]string{"key": whole[:len(whole)-3]})
	w.run(false, w.says("b", v1alpha1.Degraded, "InstallationKeyInvalid"))
	if s := w.status("b"); !strings.Contains(s.LastError, "What runs is left alone") {
		t.Errorf("the last error is %q", s.LastError)
	}
	now := &appsv1.Deployment{}
	if w.get("b", now); now.Generation != d.Generation || w.replicas("b") != 2 {
		t.Errorf("the instances were changed, and there are %d", w.replicas("b"))
	}
	w.giveKey(w.installation)
	w.run(false, w.running("b", "botcore:1"))
	if w.get("b", now); now.Generation != d.Generation {
		t.Error("the same key replaced the instances")
	}
	w.noSecrets()
	if raw := w.describe() + w.logs.String(); strings.Contains(raw, password) {
		t.Error("what was in the Secret is in a status, an Event or a log")
	}
}

// The Secret has the key of another installation. The first new instance ends, because the
// database has the other one's check value, and the old ones go on. With suspend the key is
// replaced for good.
func TestAnotherInstallationKey(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))
	d := &appsv1.Deployment{}
	w.get("b", d)
	before := d.Spec.Template.Annotations[render.DatabaseAnnotation]
	other := installation.NewKey()
	w.giveKey(other)
	o := w.operator()
	for range 20 {
		w.pass(o.round())
		w.play()
		serving := 0
		for _, p := range w.pods(render.ServerSelector("b")) {
			if ready(p) && p.DeletionTimestamp.IsZero() {
				serving++
			}
		}
		if serving != 2 || w.replicas("b") != 2 {
			t.Fatalf("%d of %d instances serve", serving, w.replicas("b"))
		}
	}
	w.get("b", d)
	if after := d.Spec.Template.Annotations[render.DatabaseAnnotation]; after == before || w.running("b", "botcore:1")() {
		t.Errorf("no instance was started with the other key: %s and %s", before, after)
	}

	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Suspend = true })
	w.run(true, func() bool {
		return w.status("b").Phase == phaseSuspended && len(w.pods(render.ServerSelector("b"))) == 0
	})
	w.databases["db"].key = other.Reveal() // "botcore key replace"
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Suspend = false })
	w.run(true, w.running("b", "botcore:1"))
}

// copied makes a copy of the database, which postgres://copy leads to.
func (w *world) copied() {
	first := w.databases["db"]
	second := *first
	second.tokens = map[string]*stored{}
	for id, s := range first.tokens {
		one := *s
		second.tokens[id] = &one
	}
	w.urls["postgres://one"], w.urls["postgres://copy"] = first, &second
	w.databases["db"] = &second
}

// What else changes in the Secrets doesn't touch the instances, and a new certificate
// replaces them one after the other. If its URL is wrong, nothing runs, and that is said.
func TestSecretWithTheSameURL(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.secretWith("db", map[string]string{"url": "postgres://one", "ca": "first", "comment": "a"})
	w.botcore("b", func(b *v1alpha1.Botcore) {
		b.Spec.Database.CASecret = &v1alpha1.KeyRef{Name: "db", Key: "ca"}
	})
	w.run(false, w.running("b", "botcore:1"))
	names := func() (out []string) {
		for _, p := range w.pods(render.ServerSelector("b")) {
			out = append(out, p.Name)
		}
		slices.Sort(out)
		return
	}
	before, d := names(), &appsv1.Deployment{}
	w.get("b", d)
	s := &corev1.Secret{}
	w.get("db", s)
	s.Annotations, s.Data["comment"] = map[string]string{"looked-at": "today"}, []byte("b")
	w.must(w.c.Client.Update(w.ctx(), s))
	o := w.operator()
	for range 10 {
		w.pass(o.round())
		w.play()
	}
	now := &appsv1.Deployment{}
	if w.get("b", now); now.Generation != d.Generation || !slices.Equal(before, names()) {
		t.Error("instances were replaced for something that they don't read")
	}

	w.secretWith("db", map[string]string{"url": "postgres://one", "ca": "second"})
	w.run(true, func() bool {
		if w.replicas("b") == 0 {
			t.Error("everything was stopped for a new certificate")
		}
		return w.running("b", "botcore:1")() && !slices.ContainsFunc(names(), func(n string) bool { return slices.Contains(before, n) })
	})

	w.databases["db"].away = true
	w.secretWith("db", map[string]string{"url": "postgres://typo", "ca": "second"})
	w.run(true, w.says("b", v1alpha1.Degraded, "CheckFailed"))
	if s := w.status("b"); w.replicas("b") != 0 || !strings.Contains(s.LastError, "No instance runs until then") {
		t.Errorf("%d replicas, and the last error is %q", w.replicas("b"), s.LastError)
	}
	w.databases["db"].away = false
	w.secretWith("db", map[string]string{"url": "postgres://one", "ca": "second"})
	w.run(true, func() bool { return w.replicas("b") == 2 && w.running("b", "botcore:1")() })

	// The checksums say nothing about the URL without the key, which is lost here. That
	// counts as another database.
	w.must(w.c.Client.Delete(w.ctx(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "b-fingerprint"}}))
	w.run(true, func() bool { return w.replicas("b") == 0 })
	w.run(true, w.running("b", "botcore:1"))
}

// The Secret leads to a database with newer tables now. The instances are stopped before the
// operator can know that, and it doesn't say that nothing has changed.
func TestURLOfADatabaseWithNewerTables(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))
	w.copied()
	w.databases["db"].has = 202
	w.secret("db", "postgres://copy")
	w.run(true, w.says("b", v1alpha1.Degraded, "DowngradeRefused"))
	if s := w.status("b"); w.replicas("b") != 0 || !strings.Contains(s.LastError, "No instance runs until then") || strings.Contains(s.LastError, "Nothing was changed") {
		t.Errorf("%d replicas, and the last error is %q", w.replicas("b"), s.LastError)
	}
}

// noInstance asks for pods that no cluster takes.
func noInstance(b *v1alpha1.Botcore) {
	b.Spec.Resources = &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
		Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}}
}

// untouched checks that the operator says what the cluster refuses, once, and has changed
// nothing.
func (w *world) untouched(what string, tables int64) {
	w.t.Helper()
	w.run(false, w.says("b", v1alpha1.Degraded, "ObjectRefused"))
	o, stops, events := w.operator(), w.events.count("Stopping"), w.events.count("ObjectRefused")
	for range 10 {
		w.pass(o.round())
		w.play()
	}
	b := &v1alpha1.Botcore{}
	w.get("b", b)
	if s := b.Status; s.ObservedGeneration != b.Generation || !strings.Contains(s.LastError, what) || !strings.Contains(s.LastError, "What runs is left alone") {
		w.t.Errorf("generation %d, and the status is %+v", b.Generation, s)
	}
	if !isTrue(b.Status.Conditions, v1alpha1.Ready) || w.events.count("ObjectRefused") != events || events == 0 {
		w.t.Errorf("the conditions are %+v, the Events %q", b.Status.Conditions, w.events.all)
	}
	if n := len(w.pods(render.ServerSelector("b"))); n != 2 || w.replicas("b") != 2 || w.databases["db"].has != tables || w.events.count("Stopping") != stops {
		w.t.Errorf("%d pods, %d replicas, tables of version %d, %d stops", n, w.replicas("b"), w.databases["db"].has, w.events.count("Stopping"))
	}
}

func TestObjectThatIsRefused(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))

	// With the same tables.
	w.change("b", noInstance)
	w.untouched("memory", 200)

	// With others: everything is known to be right before the first instance stops. That
	// goes for the last thing that is made, too.
	w.image("b", "botcore:2")
	w.untouched("memory", 200)
	w.change("b", func(b *v1alpha1.Botcore) {
		b.Spec.Resources, b.Spec.PodDisruptionBudget.MaxUnavailable = nil, ptr.To(intstr.FromString("some"))
	})
	w.run(false, func() bool { return strings.Contains(w.status("b").LastError, "PodDisruptionBudget") })
	w.untouched("PodDisruptionBudget", 200)
	w.change("b", func(b *v1alpha1.Botcore) {
		one := corev1.TopologySpreadConstraint{MaxSkew: 1, TopologyKey: "zone", WhenUnsatisfiable: corev1.ScheduleAnyway}
		b.Spec.PodDisruptionBudget.MaxUnavailable, b.Spec.Pods.TopologySpreadConstraints = nil, &[]corev1.TopologySpreadConstraint{one, one}
	})
	w.run(false, func() bool { return strings.Contains(w.status("b").LastError, "duplicate entries") })
	w.untouched("duplicate entries", 200)

	// It becomes wrong while the instances stop, and while the migration runs.
	w.hold["b-migrate"] = "Running"
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Pods.TopologySpreadConstraints = nil })
	w.run(true, func() bool { return w.replicas("b") == 0 })
	w.change("b", noInstance)
	w.run(true, w.says("b", v1alpha1.Degraded, "ObjectRefused"))
	if s := w.status("b"); !strings.Contains(s.LastError, "No instance runs until then") || w.databases["db"].has != 200 || w.has("b-migrate", &batchv1.Job{}) {
		t.Errorf("tables of version %d, and the last error is %q", w.databases["db"].has, s.LastError)
	}
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Resources = nil })
	w.run(false, func() bool { return w.has("b-migrate", &batchv1.Job{}) })
	w.change("b", noInstance)
	clear(w.hold)
	w.run(false, func() bool {
		return w.databases["db"].has == 201 && w.says("b", v1alpha1.Degraded, "ObjectRefused")()
	})
	o := w.operator()
	for range 5 {
		w.pass(o.round())
		w.play()
	}
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Resources = nil })
	w.run(false, w.running("b", "botcore:2"))
	if n := w.events.count("Migrated"); n != 2 || w.replicas("b") != 2 {
		t.Errorf("%d replicas, and %d Events for two migrations: %q", w.replicas("b"), n, w.events.all)
	}
}

// If one object is refused, the others stay as they are too, whether the instances would be
// replaced one after the other or not at all. The runners and the Secret of a token go by the
// address that the instances really have.
func TestAddressOfARefusedBotcore(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.pool("p", nil)
	w.token("t", nil)
	w.run(false, func() bool { return w.running("b", "botcore:1")() && w.poolRuns("p")() && w.active("t")() })
	of := func(objects ...client.Object) (out []string) {
		for _, o := range objects {
			w.get(o.GetName(), o)
			out = append(out, fmt.Sprintf("%T %s", o, o.GetResourceVersion()))
		}
		return
	}
	named := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Name: name} }
	all := func() []string {
		return append(of(&corev1.Service{ObjectMeta: named("b")}, &networkingv1.NetworkPolicy{ObjectMeta: named("b")},
			&corev1.ServiceAccount{ObjectMeta: named("b")}, &policyv1.PodDisruptionBudget{ObjectMeta: named("b")}, &corev1.Secret{ObjectMeta: named("t")}),
			w.runnerURL("p"))
	}
	address := func(b *v1alpha1.Botcore) {
		b.Spec.TLS, b.Spec.Service.Port = &v1alpha1.TLS{SecretName: "cert"}, 9443
		b.Spec.ServiceAccount.Annotations = map[string]string{"a": "b"}
	}
	before := all()
	for _, image := range []string{"botcore:1", "botcore:1.1", "botcore:2"} {
		w.change("b", func(b *v1alpha1.Botcore) {
			address(b)
			noInstance(b)
			b.Spec.Image = image
		})
		w.untouched("memory", 200)
		if now := all(); !slices.Equal(before, now) || w.status("b").URL != "http://b."+w.ns+".svc:8080" {
			t.Errorf("%s: %q was changed to %q, and the URL is %s", image, before, now, w.status("b").URL)
		}
	}

	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Resources = nil })
	const port = ".svc:9443"
	w.run(true, func() bool {
		s := &corev1.Secret{}
		w.get("t", s)
		return w.running("b", "botcore:2")() && w.runnerURL("p") == "https://b."+w.ns+port && string(s.Data[urlKey]) == "https://b."+w.ns+port && w.status("b").URL == "https://b."+w.ns+port
	})
	d := &appsv1.Deployment{}
	if w.get("p-runner", d); d.Spec.Template.Spec.Volumes[0].Secret.SecretName != "cert" {
		t.Errorf("the runners have the volumes %+v", d.Spec.Template.Spec.Volumes)
	}
}

// runnerURL is where the runners of a pool look for botcore.
func (w *world) runnerURL(pool string) string {
	w.t.Helper()
	d := &appsv1.Deployment{}
	w.get(pool+"-runner", d)
	return d.Spec.Template.Spec.Containers[0].Env[0].Value
}

// The Job for the migration is refused, for example because the one that checks has taken the
// last place. That is known before anything stops.
func TestMigrationThatIsRefused(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))
	w.run(false, func() bool { return !w.has("b-check", &batchv1.Job{}) && !w.has("b-migrate", &batchv1.Job{}) })
	w.image("b", "botcore:2")
	w.run(false, func() bool { j := &batchv1.Job{}; return w.has("b-check", j) && jobEnded(j) })
	w.noJobs(true)
	w.untouched("exceeded quota", 200)
	w.noJobs(false)
	w.run(true, w.running("b", "botcore:2"))
	if w.databases["db"].has != 201 {
		t.Errorf("the tables are of version %d", w.databases["db"].has)
	}
}

func TestDatabaseThatIsAway(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.run(false, w.running("b", "botcore:1"))
	w.databases["db"].away = true
	w.image("b", "botcore:2")
	w.run(false, w.says("b", v1alpha1.Degraded, "CheckFailed"))
	if n := w.replicas("b"); n != 2 {
		t.Errorf("%d replicas: something was touched before anybody knew", n)
	}
	w.databases["db"].away = false
	w.run(true, w.running("b", "botcore:2"))
}

func TestConnectionBound(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	// (100 - 5 - 2) / 13 is 7, and two of them are for updates.
	w.botcore("b", func(b *v1alpha1.Botcore) { b.Spec.Autoscaling = &v1alpha1.Autoscaling{MaxReplicas: 10} })
	w.run(false, w.says("b", v1alpha1.Degraded, "ConnectionBound"))
	hpa := &autoscalingv2.HorizontalPodAutoscaler{}
	w.get("b", hpa)
	if hpa.Spec.MaxReplicas != 5 {
		t.Errorf("up to %d instances", hpa.Spec.MaxReplicas)
	}
	if s := w.status("b"); !strings.Contains(s.LastError, "up to 10") || !strings.Contains(s.LastError, "only 5 fit") || !strings.Contains(s.LastError, "13 connections") {
		t.Errorf("the last error is %q", s.LastError)
	}
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Autoscaling, b.Spec.Replicas = nil, ptr.To[int32](9) })
	w.run(false, func() bool { return w.replicas("b") == 5 })

	// The bus postgres takes two more for each.
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Bus = "postgres" })
	w.run(false, func() bool { return w.replicas("b") == 4 })

	// Not one fits: what runs is left alone.
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Database.MaxConnections = ptr.To[int32](20) })
	w.run(false, w.says("b", v1alpha1.Degraded, "TooFewConnections"))
	if n := w.replicas("b"); n != 4 {
		t.Errorf("%d replicas", n)
	}
	w.change("b", func(b *v1alpha1.Botcore) { b.Spec.Database.MaxConnections = ptr.To[int32](0) })
	w.run(false, func() bool { return w.replicas("b") == 9 })
}

func TestWhatBelongsToSomebodyElse(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	labels := map[string]string{"app": "other"}
	theirs := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "b"}, Spec: appsv1.DeploymentSpec{Replicas: ptr.To[int32](0), Selector: &metav1.LabelSelector{MatchLabels: labels},
		Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "a", Image: "a"}}}}}}
	w.must(w.c.Client.Create(w.ctx(), theirs))
	w.botcore("b", nil)
	w.run(false, w.says("b", v1alpha1.Degraded, "NameTaken"))
	now := &appsv1.Deployment{}
	w.get("b", now)
	if now.Generation != theirs.Generation || len(now.OwnerReferences) != 0 {
		t.Error("the operator took what isn't its own")
	}
	w.must(w.c.Client.Delete(w.ctx(), now))
	w.run(false, w.running("b", "botcore:1"))
}

// Two installations in a namespace, with a database each and with a schema each in one.
func TestTwoInstallations(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.databases["two"] = &database{generation: 1 << 61, tokens: map[string]*stored{}}
	w.secret("two", "postgres://two")
	w.botcore("a", nil)
	w.botcore("b", func(b *v1alpha1.Botcore) {
		b.Spec.Image, b.Spec.Database.URLSecret.Name, b.Spec.Database.Schema = "botcore:2", "two", "second"
	})
	w.run(false, func() bool { return w.running("a", "botcore:1")() && w.running("b", "botcore:2")() })
	d := &appsv1.Deployment{}
	w.get("a", d)
	w.image("b", "botcore:3")
	w.run(true, w.running("b", "botcore:3"))
	now := &appsv1.Deployment{}
	w.get("a", now)
	if now.Generation != d.Generation {
		t.Error("the upgrade of one installation touched the other")
	}
	w.get("b", now)
	if !slices.ContainsFunc(now.Spec.Template.Spec.Containers[0].Env, func(e corev1.EnvVar) bool { return e.Name == "PGOPTIONS" && e.Value == "-c search_path=second" }) {
		t.Error("the instances don't know their schema")
	}
}

// Once everything is right, looking again writes nothing.
func TestNothingIsWrittenWithoutNeed(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.botcore("b", nil)
	w.token("t", nil)
	w.pool("p", nil)
	w.run(false, func() bool { return w.running("b", "botcore:1")() && w.active("t")() && w.poolRuns("p")() })
	for range 5 { // the last cleaning up
		w.pass(w.operator().round())
		w.play()
	}
	versions := func() []string {
		var out []string
		for _, l := range []client.ObjectList{&v1alpha1.BotcoreList{}, &v1alpha1.BotcoreTokenList{}, &v1alpha1.RunnerPoolList{}, &appsv1.DeploymentList{}, &corev1.ServiceList{},
			&corev1.ServiceAccountList{}, &policyv1.PodDisruptionBudgetList{}, &networkingv1.NetworkPolicyList{}, &batchv1.JobList{}, &corev1.SecretList{}} {
			w.must(w.c.Client.List(w.ctx(), l, client.InNamespace(w.ns)))
			w.must(meta.EachListItem(l, func(o runtime.Object) error {
				raw, err := json.Marshal(o)
				if _, ok := o.(*corev1.Secret); ok {
					raw = []byte(o.(*corev1.Secret).ResourceVersion)
				}
				out = append(out, fmt.Sprintf("%T %s", o, raw))
				return err
			}))
		}
		return out
	}
	before, events := versions(), len(w.events.all)
	o := w.operator()
	for range 5 {
		if again := o.round(); again < pollEvery {
			t.Errorf("it wants to look again after %s", again)
		}
		w.pass(time.Minute)
	}
	for i, now := range versions() {
		if i >= len(before) || before[i] != now {
			t.Errorf("this was written, although nothing had changed:\n%s\nbefore:\n%s", now, before[min(i, len(before)-1)])
		}
	}
	if len(w.events.all) != events {
		t.Errorf("Events: %q", w.events.all[events:])
	}
}
