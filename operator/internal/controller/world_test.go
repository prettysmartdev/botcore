package controller

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	testclock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
	"github.com/prettysmartdev/botcore/operator/internal/clustertest"
	"github.com/prettysmartdev/botcore/operator/internal/instances"
	"github.com/prettysmartdev/botcore/operator/internal/render"
	"github.com/prettysmartdev/botcore/operator/internal/scaling"
	"github.com/prettysmartdev/botcore/server/installation"
	"github.com/prettysmartdev/botcore/server/token"
)

func TestMain(m *testing.M) { clustertest.Main(m) }

// database is what a Postgres would have.
type database struct {
	has        int64
	generation int64
	away       bool
	// failures is how many migrations fail before one works.
	failures int
	tokens   map[string]*stored
	// key is the installation key whose check value it has. The first instance stores it.
	key string
}

type stored struct {
	hash    string
	args    string
	revoked bool
}

// valid returns the ids of the tokens that work.
func (d *database) valid() []string {
	var out []string
	for id, s := range d.tokens {
		if !s.revoked {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

// world has a Kubernetes API in which the test plays the controllers of Kubernetes,
// the kubelet and botcore. It checks after each step that nothing is broken: see watch.
type world struct {
	t         testing.TB
	c         *clustertest.Cluster
	ns        string
	clock     *testclock.FakePassiveClock
	databases map[string]*database // by the name of the Secret
	urls      map[string]*database // by the URL in the Secret, for one that names another database now
	needs     map[string]int64     // the schema version of each image
	hold      map[string]string    // Jobs that stay Pending or Running, or that are Stopping or Stopped because they took too long, by name
	keepPods  bool                 // instances that are asked to stop don't
	outdated  bool                 // instances say that the tables are newer
	runtimes  map[string]scaling.Load
	loadErr   error
	// installation is the key that the instances have, and that the Secret has at first.
	installation installation.Key
	names        map[string]string       // what the database calls a runtime, where it isn't r_ and the name. nil: this botcore doesn't say it
	silent       []string                // installations whose instances never answer
	unready      bool                    // new pods don't get ready
	trouble      *corev1.ContainerStatus // what such a pod says about its container
	byHand       bool                    // somebody has a token revoked that pods still use
	restored     bool                    // the database has forgotten tokens, which is not the operator's fault
	events       *recorder
	logs         logs
	logger       logr.Logger

	// crash is the number of the write at which the operator dies, from 1 on. 0 is never.
	crash    int
	after    bool // it dies after the write is done, and not before
	writes   int
	died     bool
	timeouts int // how many requests the API server gave up on
	// changes are the writes after which something was different.
	changes []int

	commands int // how many Jobs have run

	tokens sync.Mutex // for those of the databases, which a manager reads from several goroutines

	made []string           // every token that the operator has written into a Secret
	keys []installation.Key // every installation key that was in the Secret
}

// logs is what the operator has logged. A manager logs from several goroutines.
type logs struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *logs) add(prefix, args string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.text.WriteString(prefix + args + "\n")
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

var errDied = errors.New("the operator has died")

func newWorld(t testing.TB) *world {
	c := clustertest.Get(t)
	w := &world{t: t, c: c, ns: c.Namespace(t), clock: testclock.NewFakePassiveClock(time.Now()), events: &recorder{},
		databases: map[string]*database{"db": {generation: 1 << 60, tokens: map[string]*stored{}}},
		needs:     map[string]int64{"botcore:1": 200, "botcore:1.1": 200, "botcore:2": 201, "botcore:3": 202},
		hold:      map[string]string{}, urls: map[string]*database{}, installation: installation.NewKey(), names: map[string]string{}, runtimes: map[string]scaling.Load{}}
	w.logger = funcr.New(w.logs.add, funcr.Options{Verbosity: 5})
	// What the cluster refuses under the strictest rules, the operator must not make.
	ns := &corev1.Namespace{}
	w.get(w.ns, ns)
	ns.Labels["pod-security.kubernetes.io/enforce"] = "restricted"
	w.must(c.Client.Update(w.ctx(), ns))
	w.secret("db", "postgres://one")
	w.giveKey(w.installation)
	return w
}

// giveKey puts an installation key into the Secret that the Botcores name.
func (w *world) giveKey(k installation.Key) {
	w.t.Helper()
	w.keys = append(w.keys, k)
	w.secretWith("installation-key", map[string]string{"key": k.Reveal() + "\n"}) // as from a file
}

// id is what the metrics call a runtime, which the database has.
func (w *world) id(runtime string) string { return cmp.Or(w.names[runtime], "r_"+runtime) }

func (w *world) ctx() context.Context { return log.IntoContext(w.t.Context(), w.logger) }

func (w *world) must(err error) {
	w.t.Helper()
	if err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) key(name string) client.ObjectKey {
	return client.ObjectKey{Namespace: w.ns, Name: name}
}

func (w *world) get(name string, o client.Object) {
	w.t.Helper()
	key := w.key(name)
	if _, ok := o.(*corev1.Namespace); ok {
		key.Namespace = ""
	}
	w.must(w.c.Client.Get(w.ctx(), key, o))
}

func (w *world) has(name string, o client.Object) bool {
	w.t.Helper()
	err := w.c.Client.Get(w.ctx(), w.key(name), o)
	w.must(client.IgnoreNotFound(err))
	return err == nil
}

func (w *world) secret(name, url string) {
	w.t.Helper()
	w.secretWith(name, map[string]string{"url": url})
}

func (w *world) secretWith(name string, data map[string]string) {
	w.t.Helper()
	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: name}, StringData: data}
	if err := w.c.Client.Create(w.ctx(), s); apierrors.IsAlreadyExists(err) {
		w.must(w.c.Client.Update(w.ctx(), s))
	} else {
		w.must(err)
	}
}

// client is what one operator writes with. It dies at the write that w.crash says, and
// then does nothing more.
func (w *world) client() client.Client {
	dead := false
	write := func(do func() error) error {
		if dead {
			return errDied
		}
		w.writes++
		w.changes = append(w.changes, w.writes)
		if w.writes != w.crash {
			return do()
		}
		dead, w.died = true, true
		if w.after {
			_ = do()
		}
		return errDied
	}
	c, err := client.NewWithWatch(w.c.Config, client.Options{Scheme: w.c.Scheme, HTTPClient: w.c.HTTP, Mapper: w.c.Client.RESTMapper()})
	w.must(err)
	return interceptor.NewClient(c, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			err := write(func() error { return c.Create(ctx, o, opts...) })
			if len((&client.CreateOptions{}).ApplyOptions(opts).DryRun) > 0 {
				w.changes = slices.DeleteFunc(w.changes, func(n int) bool { return n == w.writes })
			}
			return err
		},
		Update: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			return write(func() error { return c.Update(ctx, o, opts...) })
		},
		Patch: func(ctx context.Context, c client.WithWatch, o client.Object, p client.Patch, opts ...client.PatchOption) error {
			return write(func() error { return c.Patch(ctx, o, p, opts...) })
		},
		Delete: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.DeleteOption) error {
			return write(func() error { return c.Delete(ctx, o, opts...) })
		},
		Apply: func(ctx context.Context, c client.WithWatch, o runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			version := func() string {
				u := &unstructured.Unstructured{Object: map[string]any{}}
				raw, _ := json.Marshal(o)
				_ = json.Unmarshal(raw, &u.Object)
				_ = c.Get(ctx, client.ObjectKeyFromObject(u), u)
				return u.GetResourceVersion()
			}
			before := version()
			err := write(func() error { return c.Apply(ctx, o, opts...) })
			if w.crash == 0 && before == version() {
				w.changes = slices.DeleteFunc(w.changes, func(n int) bool { return n == w.writes })
			}
			return err
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
			return write(func() error { return c.SubResource(sub).Patch(ctx, o, p, opts...) })
		},
	})
}

// operator is one process with all controllers.
type operator struct {
	w        *world
	botcores *BotcoreReconciler
	tokens   *TokenReconciler
	pools    *PoolReconciler
}

func (w *world) operator() *operator {
	c := w.client()
	base := Base{Client: c, Live: c, Scheme: w.c.Scheme, Events: w.events, Clock: w.clock, Namespace: "botcore-system", Reader: w}
	return &operator{w, &BotcoreReconciler{Base: base}, &TokenReconciler{Base: base}, &PoolReconciler{Base: base}}
}

// silentIP is the address of an instance that takes a question and never answers.
const silentIP = "10.0.0.2"

func (w *world) Read(ctx context.Context, url string) (instances.Reading, error) {
	if strings.Contains(url, silentIP) {
		<-ctx.Done()
		return instances.Reading{}, ctx.Err()
	}
	if w.loadErr != nil {
		return instances.Reading{}, w.loadErr
	}
	w.tokens.Lock()
	defer w.tokens.Unlock()
	db, runtimes := w.databases["db"], maps.Clone(w.runtimes)
	for _, t := range db.tokens {
		for _, id := range w.runtimeIDs(strings.Fields(t.args)) {
			if _, ok := runtimes[id]; !ok && !t.revoked && runtimes != nil {
				runtimes[id] = scaling.Load{} // botcore lists them all
			}
		}
	}
	return instances.Reading{Generation: float64(db.generation), Outdated: w.outdated, Runtimes: runtimes}, nil
}

// runtimeIDs is what the metrics call the runtimes that a token with these arguments is for.
func (w *world) runtimeIDs(args []string) (ids []string) {
	for i, a := range args {
		if a == "--runtime" {
			ids = append(ids, w.id(args[i+1]))
		}
	}
	return ids
}

// reconcile has an operator look at one resource. It returns when it wants to again.
func (o *operator) reconcile(r reconcile.Reconciler, name string) time.Duration {
	o.w.t.Helper()
	res, err := r.Reconcile(o.w.ctx(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: o.w.ns, Name: name}})
	if apierrors.IsTimeout(err) && o.w.timeouts < 3 {
		// The API server itself gave up on a request, which it does after a minute. It is
		// open whether a write was done, as after a crash, and a manager comes back too.
		o.w.timeouts++
		o.w.t.Logf("%s: %v", name, err)
		o.w.watch()
		return time.Second
	}
	if err != nil && !o.w.died && !apierrors.IsConflict(err) {
		o.w.t.Fatalf("%s: %v", name, err)
	}
	o.w.watch()
	return res.RequeueAfter
}

// round has the operator look at everything once. It returns the shortest time after
// which it wants to look again.
func (o *operator) round() time.Duration {
	o.w.t.Helper()
	least := time.Hour
	next := func(d time.Duration) {
		if d > 0 {
			least = min(least, d)
		}
	}
	bs, ts, ps := &v1alpha1.BotcoreList{}, &v1alpha1.BotcoreTokenList{}, &v1alpha1.RunnerPoolList{}
	in := client.InNamespace(o.w.ns)
	o.w.must(errors.Join(o.w.c.Client.List(o.w.ctx(), ps, in), o.w.c.Client.List(o.w.ctx(), bs, in)))
	for _, p := range ps.Items {
		next(o.reconcile(o.pools, p.Name))
	}
	for _, b := range bs.Items {
		next(o.reconcile(o.botcores, b.Name))
	}
	o.w.must(o.w.c.Client.List(o.w.ctx(), ts, in))
	for _, t := range ts.Items {
		next(o.reconcile(o.tokens, t.Name))
	}
	return least
}

// run goes on until done, with a new operator in each round if restart is set, and
// always after one has died. Time passes as the operator asks for.
func (w *world) run(restart bool, done func() bool) {
	w.t.Helper()
	o := w.operator()
	for range 150 {
		wait := o.round()
		if restart || w.died {
			w.died, w.crash = false, 0
			o = w.operator()
		}
		w.play()
		if done() {
			return
		}
		w.pass(min(wait, time.Minute))
	}
	w.t.Fatalf("it never got there. %s", w.describe())
}

func (w *world) pass(d time.Duration) { w.clock.SetTime(w.clock.Now().Add(d)) }

func (w *world) describe() string {
	var out strings.Builder
	bs, ts, ps := &v1alpha1.BotcoreList{}, &v1alpha1.BotcoreTokenList{}, &v1alpha1.RunnerPoolList{}
	in := client.InNamespace(w.ns)
	_ = errors.Join(w.c.Client.List(w.ctx(), ps, in), w.c.Client.List(w.ctx(), bs, in), w.c.Client.List(w.ctx(), ts, in))
	for _, l := range []client.ObjectList{bs, ts, ps} {
		_ = meta.EachListItem(l, func(o runtime.Object) error { o.(client.Object).SetManagedFields(nil); return nil })
		raw, _ := json.MarshalIndent(l, "", " ")
		out.Write(raw)
	}
	return out.String() + strings.Join(w.events.all, "\n")
}

// play is one step of everybody but the operator.
func (w *world) play() {
	w.t.Helper()
	w.collect()
	w.jobs()
	w.deployments()
	w.watch()
}

// collect deletes the tokens, the Secrets, the Jobs, the Deployments and the pods
// whose owner is gone, as the garbage collector does.
func (w *world) collect() {
	w.t.Helper()
	gone := func(o client.Object) bool {
		owner := metav1.GetControllerOf(o)
		if owner == nil {
			return false
		}
		m := &metav1.PartialObjectMetadata{}
		m.SetGroupVersionKind(schema.FromAPIVersionAndKind(owner.APIVersion, owner.Kind))
		return !w.has(owner.Name, m) || m.UID != owner.UID
	}
	secrets := &corev1.SecretList{}
	w.must(w.c.Client.List(w.ctx(), secrets, client.InNamespace(w.ns)))
	for _, s := range secrets.Items {
		if gone(&s) {
			w.must(client.IgnoreNotFound(w.c.Client.Delete(w.ctx(), &s)))
		}
	}
	jobs := &batchv1.JobList{}
	w.must(w.c.Client.List(w.ctx(), jobs, client.InNamespace(w.ns)))
	for _, j := range jobs.Items {
		if gone(&j) { // its pods go in jobs
			w.must(client.IgnoreNotFound(w.c.Client.Delete(w.ctx(), &j, client.PropagationPolicy(metav1.DeletePropagationForeground))))
		}
	}
	ds := &appsv1.DeploymentList{}
	w.must(w.c.Client.List(w.ctx(), ds, client.InNamespace(w.ns)))
	there := map[string]bool{}
	for _, d := range ds.Items {
		if gone(&d) {
			w.must(client.IgnoreNotFound(w.c.Client.Delete(w.ctx(), &d)))
			continue
		}
		there[d.Name] = true
	}
	for _, p := range w.pods(nil) {
		if p.Labels["pod-template-hash"] == "" || there[strings.TrimSuffix(p.GenerateName, "-")] {
			continue
		}
		if p.DeletionTimestamp.IsZero() {
			w.must(client.IgnoreNotFound(w.c.Client.Delete(w.ctx(), &p)))
		} else if !w.keepPods {
			w.kill(&p)
		}
	}
	l := &v1alpha1.BotcoreTokenList{}
	w.must(w.c.Client.List(w.ctx(), l, client.InNamespace(w.ns)))
	for _, t := range l.Items {
		if t.DeletionTimestamp.IsZero() && gone(&t) {
			w.must(client.IgnoreNotFound(w.c.Client.Delete(w.ctx(), &t)))
		}
	}
}

func (w *world) pods(match map[string]string) []corev1.Pod {
	w.t.Helper()
	l := &corev1.PodList{}
	w.must(w.c.Client.List(w.ctx(), l, client.InNamespace(w.ns), client.MatchingLabels(match)))
	return l.Items
}

// urlAnnotation has the URL that a pod of the test has read.
const urlAnnotation = "test/url"

// tokenAnnotation has the SHA-256 of the token that a pod of the test has read.
const tokenAnnotation = "test/token"

// theKey is the installation key that a pod gets, which has to be a file that it can only
// read.
func (w *world) theKey(p *corev1.Pod) string {
	w.t.Helper()
	c := p.Spec.Containers[0]
	file := ""
	for _, e := range c.Env {
		if e.Name == "BOTCORE_INSTALLATION_KEY_FILE" {
			file = e.Value
		}
		if raw, _ := json.Marshal(e); e.Name == "BOTCORE_INSTALLATION_KEY" || strings.Contains(string(raw), `"installation-key"`) {
			w.t.Errorf("a variable has the installation key: %s", raw)
		}
	}
	for _, v := range p.Spec.Volumes {
		if v.Secret == nil || v.Secret.SecretName != "installation-key" {
			continue
		}
		for _, m := range c.VolumeMounts {
			if m.Name == v.Name && m.ReadOnly && len(v.Secret.Items) == 1 && file == m.MountPath+"/"+v.Secret.Items[0].Path && ptr.Deref(v.Secret.DefaultMode, 0o644) == 0o440 {
				s := &corev1.Secret{}
				w.get(v.Secret.SecretName, s)
				return strings.TrimSpace(string(s.Data[v.Secret.Items[0].Key]))
			}
		}
		w.t.Errorf("the installation key is mounted as %+v at %+v, and botcore reads %q", v, c.VolumeMounts, file)
	}
	return ""
}

func (w *world) pod(name string, t corev1.PodTemplateSpec, more map[string]string) *corev1.Pod {
	w.t.Helper()
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, GenerateName: name + "-", Labels: map[string]string{}, Annotations: t.Annotations}, Spec: *t.Spec.DeepCopy()}
	for _, m := range []map[string]string{t.Labels, more} {
		for k, v := range m {
			p.Labels[k] = v
		}
	}
	// The kubelet reads the Secret when the container starts, and never again.
	for _, e := range p.Spec.Containers[0].Env {
		if e.Name == "BOTCORE_DATABASE_URL" {
			s, a := &corev1.Secret{}, map[string]string{}
			w.get(e.ValueFrom.SecretKeyRef.Name, s)
			maps.Copy(a, p.Annotations)
			a[urlAnnotation] = string(s.Data[e.ValueFrom.SecretKeyRef.Key])
			p.Annotations = a
		}
	}
	for _, e := range p.Spec.Containers[0].Env {
		if s := (&corev1.Secret{}); e.Name == "BOTCORE_TOKEN" && w.has(e.ValueFrom.SecretKeyRef.Name, s) {
			p.Annotations = maps.Clone(p.Annotations)
			p.Annotations[tokenAnnotation] = token.Hash(string(s.Data[e.ValueFrom.SecretKeyRef.Key]))
		}
	}
	p.Spec.NodeName = "node"
	p.Spec.ServiceAccountName, p.Spec.DeprecatedServiceAccount = "default", ""
	w.must(w.accounts())
	w.must(w.c.Client.Create(w.ctx(), p))
	return p
}

// accounts makes the account that pods need, once.
func (w *world) accounts() error {
	if w.has("default", &corev1.ServiceAccount{}) {
		return nil
	}
	return client.IgnoreAlreadyExists(w.c.Client.Create(w.ctx(), &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: "default"}}))
}

func (w *world) kill(p *corev1.Pod) {
	w.t.Helper()
	w.must(client.IgnoreNotFound(w.c.Client.Delete(w.ctx(), p, client.GracePeriodSeconds(0))))
}

func ready(p corev1.Pod) bool {
	return slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

func (w *world) deployments() {
	w.t.Helper()
	l := &appsv1.DeploymentList{}
	w.must(w.c.Client.List(w.ctx(), l, client.InNamespace(w.ns)))
	for _, d := range l.Items {
		hash := checksum(d.Spec.Template.String())
		all := w.pods(d.Spec.Selector.MatchLabels)
		want := int(ptr.Deref(d.Spec.Replicas, 1))
		var old, now []corev1.Pod
		for _, p := range all {
			switch {
			case !p.DeletionTimestamp.IsZero():
				if !w.keepPods {
					w.kill(&p)
				}
			case p.Labels["pod-template-hash"] == hash:
				now = append(now, p)
			default:
				old = append(old, p)
			}
		}
		// One new one at a time, and then one old one goes, as with maxSurge 1.
		stop := func(p corev1.Pod) { w.must(client.IgnoreNotFound(w.c.Client.Delete(w.ctx(), &p))) }
		if want == 0 || len(old)+len(now) == 0 {
			for range want {
				w.instance(&d, hash)
			}
			for _, p := range slices.Concat(old, now) {
				stop(p)
			}
		} else {
			switch {
			case len(now) < want && len(old)+len(now) <= want:
				w.instance(&d, hash)
			case len(old) > 0 && (w.unready || len(now) > 0 && !slices.ContainsFunc(now, ready)): // it is no better than the old one
			case len(old) > 0:
				stop(old[0])
			case len(now) > want:
				stop(now[0])
			}
		}
		all = w.pods(d.Spec.Selector.MatchLabels)
		s := appsv1.DeploymentStatus{ObservedGeneration: d.Generation}
		for _, p := range all {
			if !p.DeletionTimestamp.IsZero() {
				continue
			}
			s.Replicas++
			if p.Labels["pod-template-hash"] == hash {
				s.UpdatedReplicas++
			}
			if ready(p) {
				s.ReadyReplicas++
				s.AvailableReplicas++
			}
		}
		d.Status = s
		if err := w.c.Client.Status().Update(w.ctx(), &d); !apierrors.IsConflict(err) {
			w.must(err) // a manager may have changed it meanwhile, and the next step sees that
		}
	}
}

// instance starts a pod of a Deployment. One of botcore refuses tables that aren't its
// own, which must never happen.
func (w *world) instance(d *appsv1.Deployment, hash string) {
	w.t.Helper()
	p := w.pod(d.Name, d.Spec.Template, map[string]string{"pod-template-hash": hash})
	fits := true
	if p.Labels["app.kubernetes.io/component"] == "server" {
		c := p.Spec.Containers[0]
		key, db := w.theKey(p), w.database(*p)
		if _, err := installation.ParseKey(key); err != nil {
			w.t.Errorf("an instance starts without an installation key: %v", err)
		}
		db.key = cmp.Or(db.key, key)
		fits = db.key == key // else it ends before it serves
		if db := w.database(*p); db.has != w.needs[c.Image] {
			w.t.Errorf("an instance of %s starts on tables of version %d", c.Image, db.has)
		}
	}
	ip := "10.0.0.1"
	if slices.Contains(w.silent, p.Labels["app.kubernetes.io/instance"]) {
		ip = silentIP
	}
	p.Status = corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip, PodIPs: []corev1.PodIP{{IP: ip}},
		ContainerStatuses: []corev1.ContainerStatus{{Name: p.Spec.Containers[0].Name, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}}
	if !w.unready && fits {
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()}}
	}
	if w.trouble != nil && w.unready {
		p.Status.ContainerStatuses[0].State, p.Status.ContainerStatuses[0].LastTerminationState = w.trouble.State, w.trouble.LastTerminationState
	}
	w.must(w.c.Client.Status().Update(w.ctx(), p))
}

func (w *world) database(p corev1.Pod) *database {
	if d := w.urls[p.Annotations[urlAnnotation]]; d != nil {
		return d
	}
	for _, e := range p.Spec.Containers[0].Env {
		if e.Name == "BOTCORE_DATABASE_URL" {
			// The same database can be behind several Secrets.
			if d := w.databases[e.ValueFrom.SecretKeyRef.Name]; d != nil {
				return d
			}
		}
	}
	w.t.Fatal("a pod names no database")
	return nil
}

func (w *world) jobs() {
	w.t.Helper()
	l := &batchv1.JobList{}
	w.must(w.c.Client.List(w.ctx(), l, client.InNamespace(w.ns)))
	for _, j := range l.Items {
		pods := w.pods(map[string]string{"batch.kubernetes.io/controller-uid": string(j.UID)})
		if !j.DeletionTimestamp.IsZero() {
			for _, p := range pods {
				w.kill(&p)
			}
			j.Finalizers = nil
			w.must(client.IgnoreNotFound(w.c.Client.Update(w.ctx(), &j)))
			continue
		}
		if jobEnded(&j) {
			continue
		}
		now := metav1.NewTime(w.clock.Now().Truncate(time.Second))
		if len(pods) == 0 {
			p := w.pod(j.Name, j.Spec.Template, nil)
			p.Status.Phase = corev1.PodPending
			w.must(w.c.Client.Status().Update(w.ctx(), p))
			pods = append(pods, *p)
			j.Status.StartTime, j.Status.Active = &now, 1
			w.must(w.c.Client.Status().Update(w.ctx(), &j))
		}
		p, c := pods[0], pods[0].Spec.Containers[0]
		state := func(phase corev1.PodPhase, s corev1.ContainerState) {
			p.Status.Phase = phase
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: c.Name, State: s}}
			w.must(w.c.Client.Status().Update(w.ctx(), &p))
		}
		switch w.hold[j.Name] {
		case "Pending":
			state(corev1.PodPending, corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "no such image"}})
			continue
		case "Running":
			state(corev1.PodRunning, corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}})
			continue
		case "Stopping", "Stopped":
			kinds := []batchv1.JobConditionType{batchv1.JobFailureTarget}
			if w.hold[j.Name] == "Stopped" {
				w.kill(&p)
				kinds, j.Status.Active = append(kinds, batchv1.JobFailed), 0
			}
			j.Status.Conditions = nil
			for _, k := range kinds {
				j.Status.Conditions = append(j.Status.Conditions, batchv1.JobCondition{Type: k, Status: corev1.ConditionTrue, LastTransitionTime: now,
					Reason: batchv1.JobReasonDeadlineExceeded, Message: "Job was active longer than specified deadline"})
			}
			w.must(w.c.Client.Status().Update(w.ctx(), &j))
			continue
		}
		code, said := w.command(p)
		phase := corev1.PodSucceeded
		if code != 0 {
			phase = corev1.PodFailed
		}
		state(phase, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code, Message: said, StartedAt: now, FinishedAt: now}})
		with := func(kinds ...batchv1.JobConditionType) {
			for _, k := range kinds {
				j.Status.Conditions = append(j.Status.Conditions, batchv1.JobCondition{Type: k, Status: corev1.ConditionTrue, LastTransitionTime: now, Reason: "Test", Message: "the pod has ended"})
			}
		}
		j.Status.Active = 0
		if code == 0 {
			j.Status.Succeeded, j.Status.CompletionTime = 1, &now
			with(batchv1.JobSuccessCriteriaMet, batchv1.JobComplete)
		} else {
			j.Status.Failed = 1
			with(batchv1.JobFailureTarget, batchv1.JobFailed)
		}
		w.must(w.c.Client.Status().Update(w.ctx(), &j))
	}
}

// command is what botcore would do.
func (w *world) command(p corev1.Pod) (int32, string) {
	w.t.Helper()
	w.commands++
	w.tokens.Lock()
	defer w.tokens.Unlock()
	c := p.Spec.Containers[0]
	if raw, _ := json.Marshal(p.Spec); strings.Contains(string(raw), "installation-key") || strings.Contains(string(raw), "INSTALLATION_KEY") {
		w.t.Errorf("a Job gets the installation key: %s", raw)
	}
	db, needs := w.database(p), w.needs[c.Image]
	say := func(code int32, result string, more map[string]any) (int32, string) {
		m := map[string]any{"result": result}
		for k, v := range more {
			m[k] = v
		}
		raw, _ := json.Marshal(m)
		return code, string(raw)
	}
	if db.away {
		return say(5, "unreachable", map[string]any{"message": "the database can't be reached"})
	}
	after := func(flag string) string {
		if i := slices.Index(c.Args, flag); i >= 0 {
			return c.Args[i+1]
		}
		return ""
	}
	if after("--output") != "/dev/termination-log" || after("--wait") == "" {
		w.t.Errorf("a Job runs %q", c.Args)
	}
	about := map[string]any{"needs": needs, "has": db.has, "generation": fmt.Sprint(db.generation), "version": strings.TrimPrefix(c.Image, "botcore:")}
	switch {
	case c.Args[0] == "migrate" && 0 < db.has && db.has < 200:
		about["message"] = fmt.Sprintf("the database has layout %d", db.has)
		return say(6, "old_layout", about)
	case c.Args[0] == "migrate" && db.has > needs:
		return say(4, "newer", about)
	case c.Args[0] == "migrate" && c.Args[1] == "--check":
		if db.has < needs {
			return say(3, "migration_needed", about)
		}
		return say(0, "up_to_date", about)
	case c.Args[0] == "migrate":
		// Whatever uses this database must be gone.
		for _, p := range w.pods(map[string]string{"app.kubernetes.io/component": "server"}) {
			if w.database(p) == db && w.needs[p.Spec.Containers[0].Image] != needs {
				w.t.Errorf("the migration for %s runs while there is the instance %s of %s", c.Image, p.Name, p.Spec.Containers[0].Image)
			}
		}
		if db.failures > 0 {
			db.failures--
			about["message"] = "a lock couldn't be had"
			return say(1, "failed", about)
		}
		db.has = needs
		return say(0, "migrated", about)
	case db.has != needs:
		return say(1, "failed", map[string]any{"message": "the tables are of another version"})
	case c.Args[1] == "add":
		id, hash, grant := after("--id"), after("--sha256"), strings.Join(c.Args, " ")
		if token.CheckID(id) != nil || token.CheckHash(hash) != nil {
			w.t.Errorf("a Job runs %q", c.Args)
		}
		about := map[string]any{}
		if w.names != nil {
			about["runtime_ids"] = w.runtimeIDs(c.Args)
		}
		switch t := db.tokens[id]; {
		case t == nil:
			db.tokens[id] = &stored{hash: hash, args: grant}
			return say(0, "added", about)
		case t.revoked:
			return say(4, "revoked", map[string]any{"message": "that token was revoked"})
		case t.hash != hash:
			return say(3, "conflict", nil)
		}
		return say(0, "exists", about)
	case c.Args[1] == "revoke":
		t := db.tokens[c.Args[2]]
		if t == nil {
			return say(0, "not_found", nil)
		}
		t.revoked = true
		return say(0, "revoked", nil)
	}
	w.t.Fatalf("a Job runs %q", c.Args)
	return 0, ""
}

// watch checks what must hold at every moment.
func (w *world) watch() {
	w.t.Helper()
	// Old and new instances run together only on the same tables.
	versions, urls := map[*database]map[int64]bool{}, map[string]string{}
	for _, p := range w.pods(map[string]string{"app.kubernetes.io/component": "server"}) {
		c := p.Spec.Containers[0]
		db := w.database(p)
		// Those of one installation all have the same URL.
		name, url := p.Labels["app.kubernetes.io/instance"], p.Annotations[urlAnnotation]
		if other, ok := urls[name]; ok && other != url {
			w.t.Errorf("instances of %s with the URLs %s and %s run at once", name, other, url)
		}
		urls[name] = url
		if versions[db] == nil {
			versions[db] = map[int64]bool{}
		}
		versions[db][w.needs[c.Image]] = true
		if len(versions[db]) > 1 {
			w.t.Error("instances with different schema versions run at once")
		}
	}
	jobs := &batchv1.JobList{}
	w.must(w.c.Client.List(w.ctx(), jobs, client.InNamespace(w.ns)))
	migrations := 0
	for _, j := range jobs.Items {
		if a := j.Spec.Template.Spec.Containers[0].Args; a[0] == "migrate" && a[1] != "--check" && !jobEnded(&j) {
			migrations++
		}
	}
	if migrations > len(w.databases) {
		w.t.Error("two migrations run at once")
	}

	// No runner loses its token before it has ended.
	for _, p := range w.pods(map[string]string{"app.kubernetes.io/component": "runner"}) {
		for _, db := range w.databases {
			if s := db.tokens[p.Annotations[render.TokenAnnotation]]; s != nil && s.revoked && !w.byHand && !w.restored {
				w.t.Errorf("the token of the runner %s is revoked", p.Name)
			}
			for id, s := range db.tokens {
				if s.hash == p.Annotations[tokenAnnotation] && s.revoked && !w.byHand && !w.restored {
					w.t.Errorf("the runner %s has read the token %s, which is revoked", p.Name, id)
				}
			}
		}
	}

	// Whatever works in a database is written down in a status.
	tokens := &v1alpha1.BotcoreTokenList{}
	w.must(w.c.Client.List(w.ctx(), tokens, client.InNamespace(w.ns)))
	known := map[string]bool{}
	for _, t := range tokens.Items {
		for _, p := range []*v1alpha1.IssuedToken{t.Status.Active, t.Status.Pending} {
			if p != nil {
				known[p.ID] = true
			}
		}
		for _, r := range t.Status.Retiring {
			known[r.ID] = true
		}
		s := &corev1.Secret{}
		if t.Status.Active != nil && t.DeletionTimestamp.IsZero() && w.has(render.TokenSecret(&t), s) && isTrue(t.Status.Conditions, v1alpha1.Ready) {
			id, _ := token.ID(string(s.Data["token"]))
			if !slices.Contains(w.made, string(s.Data["token"])) {
				w.made = append(w.made, string(s.Data["token"]))
			}
			ok := false
			for _, db := range w.databases {
				ok = ok || db.tokens[id] != nil && !db.tokens[id].revoked && db.tokens[id].hash == token.Hash(string(s.Data["token"]))
			}
			if !ok && id != "" && !w.restored {
				w.t.Errorf("the Secret of %s has a token that doesn't work", t.Name)
			}
		}
	}
	for _, db := range w.databases {
		for _, id := range db.valid() {
			if !known[id] && len(tokens.Items) > 0 {
				w.t.Errorf("the token %s works, and no status has it", id)
			}
		}
	}
}

// noSecrets checks that no token and no installation key is anywhere but in its Secret, and
// no checksum of a key that others could make too.
func (w *world) noSecrets() {
	w.t.Helper()
	if len(w.made) == 0 {
		w.t.Error("no token was ever seen")
	}
	text := []string{w.logs.String(), strings.Join(w.events.all, "\n")}
	in := client.InNamespace(w.ns)
	for _, l := range []client.ObjectList{&v1alpha1.BotcoreList{}, &v1alpha1.BotcoreTokenList{}, &v1alpha1.RunnerPoolList{}, &batchv1.JobList{}, &appsv1.DeploymentList{}, &corev1.PodList{}} {
		w.must(w.c.Client.List(w.ctx(), l, in))
		raw, _ := json.Marshal(l)
		text = append(text, string(raw))
	}
	fingerprints := &corev1.SecretList{}
	w.must(w.c.Client.List(w.ctx(), fingerprints, in))
	for _, s := range fingerprints.Items {
		if s.Name != "installation-key" {
			raw, _ := json.Marshal(s.Data)
			text = append(text, string(raw))
		}
	}
	for _, k := range w.keys {
		sum := sha256.Sum256([]byte(k.Reveal()))
		for _, s := range text {
			if strings.Contains(s, strings.Split(k.Reveal(), "_")[2]) || strings.Contains(s, hex.EncodeToString(sum[:8])) || strings.Contains(s, checksum(k.Reveal())) {
				w.t.Error("the installation key or a checksum of it is in a resource, an Event or a log")
			}
		}
	}
	for _, m := range w.made {
		secret := m[strings.LastIndex(m, "_")+1:]
		for _, s := range text {
			if strings.Contains(s, secret) {
				w.t.Error("a token is in a resource, an Event or a log")
			}
		}
	}
}

type recorder struct {
	mu  sync.Mutex
	all []string
}

func (r *recorder) Eventf(_, _ runtime.Object, kind, reason, _, note string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.all = append(r.all, kind+" "+reason+" "+fmt.Sprintf(note, args...))
}

// count is how many Events have that reason.
func (r *recorder) count(reason string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, e := range r.all {
		if strings.Split(e, " ")[1] == reason {
			n++
		}
	}
	return n
}

// everyCrash runs a scenario again and again. Each time the operator dies at another of
// its writes, once just before and once just after it. With -short it is every 7th.
func everyCrash(t *testing.T, scenario func(t *testing.T, w *world)) {
	w := newWorld(t)
	scenario(t, w)
	if t.Failed() {
		return
	}
	step := 1
	if os.Getenv("BOTCORE_TEST_EVERY_CRASH") != "1" { // make test-operator sets it. All of them take many minutes
		step = 7
	}
	t.Logf("%d writes, %d of which change something", w.writes, len(w.changes))
	for i := 0; i < len(w.changes); i += step {
		n := w.changes[i]
		for _, after := range []bool{false, true} {
			t.Run(fmt.Sprintf("write %d, after %v", n, after), func(t *testing.T) {
				t.Parallel()
				w := newWorld(t)
				w.crash, w.after = n, after
				scenario(t, w)
			})
		}
	}
}

func (w *world) botcore(name string, change func(*v1alpha1.Botcore)) *v1alpha1.Botcore {
	w.t.Helper()
	b := &v1alpha1.Botcore{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: name}, Spec: v1alpha1.BotcoreSpec{Image: "botcore:1",
		InstallationKeySecret: v1alpha1.KeyRef{Name: "installation-key"},
		Database:              v1alpha1.Database{URLSecret: v1alpha1.KeyRef{Name: "db"}}}}
	if change != nil {
		change(b)
	}
	w.must(w.c.Client.Create(w.ctx(), b))
	return b
}

func (w *world) change(name string, change func(*v1alpha1.Botcore)) {
	w.t.Helper()
	b := &v1alpha1.Botcore{}
	w.get(name, b)
	change(b)
	w.must(w.c.Client.Update(w.ctx(), b))
}

// running reports whether an installation runs that image and nothing is left to do.
func (w *world) running(name, image string) func() bool {
	return func() bool {
		b := &v1alpha1.Botcore{}
		if !w.has(name, b) {
			return false
		}
		return b.Status.Phase == phaseRunning && b.Status.Image == image && b.Status.ObservedGeneration == b.Generation && b.Spec.Image == image &&
			isTrue(b.Status.Conditions, v1alpha1.Ready) && !isTrue(b.Status.Conditions, v1alpha1.Progressing) &&
			!w.has(render.CheckJob(name), &batchv1.Job{}) && !w.has(render.MigrateJob(name), &batchv1.Job{})
	}
}

func reason(all []metav1.Condition, kind string) string {
	for _, c := range all {
		if c.Type == kind {
			return c.Reason
		}
	}
	return ""
}
