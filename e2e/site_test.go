package e2e

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/e2e/report"
)

// The two ways to install botcore.
const (
	plain    = "plain"
	operator = "operator"
)

const tenant = "acme"

// site is one installation: botcore from the chart, a Postgres, runners and the load
// generator, in a namespace.
type site struct {
	t    *testing.T
	ns   string
	name string // of the release, which is also that of what it makes
	mode string
	sets []string // the values that differ from the chart's, as --set takes them
	pods *watcher
}

// options is what a scenario needs differently.
type options struct {
	sets    []string // more values
	pool    object   // spec.scaling of the RunnerPool; with a plain installation only min counts
	grace   int      // the grace period of the runners
	slots   int      // how many threads a runner holds
	runners bool     // false leaves them out
	typed   bool     // a runner on the SDK for TypeScript, too; only with the operator
	init    bool     // the key and its Secret come from "botcore init" in a terminal
}

func usual() options {
	return options{pool: object{"mode": "None", "min": 2, "max": 4}, grace: 40, slots: 10, runners: true}
}

// control puts a pod on the node that no test drains: what a cluster has elsewhere, the
// database and those who call botcore.
var control = object{
	"nodeSelector": object{"node-role.kubernetes.io/control-plane": ""},
	"tolerations":  []object{{"key": "node-role.kubernetes.io/control-plane", "operator": "Exists"}},
}

// install makes a namespace with everything and waits until it works.
func install(t *testing.T, mode string, o options) *site {
	t.Helper()
	needCluster(t)
	name := strings.ToLower(regexp.MustCompile(`[^A-Za-z0-9]+`).ReplaceAllString(t.Name(), "-"))
	s := prepare(t, name, mode)
	s.sets = append(s.sets, o.sets...)
	if o.init {
		s.initKey()
	} else {
		s.installationKey(keySecret)
	}
	s.database()
	note(t, "the database is there")
	s.helm("install")
	note(t, "helm install is done")
	want := 2 // what the chart has by default
	if slices.Contains(s.sets, "replicas=1") {
		want = 1
	}
	// The Deployment calls them available only half a minute later.
	until(t, "all pods of botcore are ready", 3*time.Minute, func() (bool, error) { return s.pods.ready("server") == want, nil })
	s.clients()
	if o.runners {
		s.runners(o)
	}
	note(t, "%s mode: installed", mode)
	return s
}

// prepare makes the namespace, which goes with the test.
func prepare(t *testing.T, ns, mode string) *site {
	t.Helper()
	s := &site{t: t, ns: ns, name: "botcore", mode: mode}
	ctx := t.Context()
	if keep { // it can be there from the time before
		s.clear(ctx, true)
	}
	must(t, apply(ctx, ns, namespace(ns)))
	s.pods = watch(t, ns)
	t.Cleanup(func() {
		ctx := context.WithoutCancel(ctx)
		if t.Failed() {
			s.explain(ctx)
			if keep {
				return
			}
		}
		note(t, "the test is over")
		// As the guide says to remove botcore. The namespace alone would take the operator
		// away before it has revoked its tokens.
		if out, err := command(ctx, nil, env("HELM", "helm"), "uninstall", "botcore", "-n", ns, "--ignore-not-found", "--timeout", "3m"); err != nil && !t.Failed() {
			t.Errorf("the installation can't be removed: %s %v", out, err)
			s.explain(ctx)
		}
		note(t, "the installation is removed")
		s.clear(ctx, false)
	})
	return s
}

// clear deletes the namespace, with what may be left in it. The operator can be gone, so
// nothing would let its tokens go. Errors don't matter: a namespace that stays shows in
// the test that needs it.
func (s *site) clear(ctx context.Context, wait bool) {
	tokens, _ := kubectl(ctx, "get", "botcoretoken", "-n", s.ns, "-o", "name")
	for _, token := range strings.Fields(tokens) {
		kubectl(ctx, "patch", "-n", s.ns, token, "--type", "merge", "-p", `{"metadata":{"finalizers":null}}`)
	}
	kubectl(ctx, "delete", "namespace", s.ns, "--ignore-not-found", "--timeout=120s", fmt.Sprintf("--wait=%v", wait))
}

// ledgerRule lets the runners reach the ledger, as runners reach the model that they call.
var ledgerRule = object{
	"ports": []object{{"port": report.Port, "protocol": "TCP"}},
	"to":    []object{{"podSelector": object{"matchLabels": object{"app": "load"}}}},
}

// keySecret is the Secret with the installation key that the values of the chart's examples
// name.
const keySecret = "botcore-installation-key"

var keyForm = regexp.MustCompile(`^bck_1_[A-Z2-7]{52}_[A-Z2-7]{8}$`)

// installationKey makes a key as the guide says for a script, and a Secret with it.
func (s *site) installationKey(secret string) {
	s.t.Helper()
	key, err := command(s.t.Context(), nil, "docker", "run", "--rm", "--network", "none", serverImage+":v1", "key", "create")
	must(s.t, err)
	if !keyForm.MatchString(key) {
		s.t.Fatal("botcore key create printed something else than a key")
	}
	must(s.t, apply(s.t.Context(), s.ns, object{"apiVersion": "v1", "kind": "Secret", "metadata": object{"name": secret}, "stringData": object{"key": key}}))
}

// initKey makes the key and its Secret as a person does: with "botcore init" of the
// image, in a terminal, with the person's kubectl, whose context has the namespace. It
// answers that the key is saved, and yes to the Secret. The key is in no argument, and
// what the terminal showed is thrown away.
func (s *site) initKey() {
	s.t.Helper()
	ctx := s.t.Context()
	dir := s.t.TempDir()
	// The binary of the image runs here too: it has nothing but itself.
	holder, err := command(ctx, nil, "docker", "create", serverImage+":v1")
	must(s.t, err)
	holder = strings.TrimSpace(holder)
	_, err = command(ctx, nil, "docker", "cp", holder+":/botcore", filepath.Join(dir, "botcore"))
	_, _ = command(ctx, nil, "docker", "rm", holder)
	must(s.t, err)
	// A kubeconfig of its own, with the namespace of this test in the context.
	kc, err := os.ReadFile(kubeconfig)
	must(s.t, err)
	own := filepath.Join(dir, "kubeconfig")
	must(s.t, os.WriteFile(own, kc, 0o600))
	path, err := exec.LookPath(env("KUBECTL", "kubectl"))
	must(s.t, err)
	path, err = filepath.Abs(path)
	must(s.t, err)
	must(s.t, os.Symlink(path, filepath.Join(dir, "kubectl")))
	environ := append(os.Environ(), "KUBECONFIG="+own, "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	set := exec.CommandContext(ctx, path, "config", "set-context", "--current", "--namespace", s.ns)
	set.Env = environ
	if out, err := set.CombinedOutput(); err != nil {
		s.t.Fatalf("kubectl config set-context: %v\n%s", err, out)
	}
	// script gives it a terminal. Its input stays open until "botcore init" has ended.
	run, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(run, "script", "--quiet", "--return", "--command", filepath.Join(dir, "botcore")+" init", "/dev/null")
	cmd.Env = environ
	cmd.Dir = dir
	in, err := cmd.StdinPipe()
	must(s.t, err)
	var shown bytes.Buffer
	cmd.Stdout, cmd.Stderr = &shown, &shown
	must(s.t, cmd.Start())
	_, err = io.WriteString(in, "y\ny\n")
	must(s.t, err)
	err = cmd.Wait()
	_ = in.Close()
	// What it showed has the key, so only what follows the Secret is told.
	_, end, made := strings.Cut(shown.String(), "Create this Secret?")
	if err != nil || !made || !strings.Contains(end, "The Secret "+keySecret+" in the namespace "+s.ns+" has the key") {
		if keyForm.MatchString(strings.TrimSpace(end)) || strings.Contains(end, "bck_1_") {
			end = "(not shown: it has a key)"
		}
		s.t.Fatalf("botcore init: %v; asked for the Secret: %v; after that it said:\n%s", err, made, end)
	}
	secret := s.get("secret", keySecret)
	b64, _ := secret.at("data", "key").(string)
	key, err := base64.StdEncoding.DecodeString(b64)
	if err != nil || !keyForm.Match(key) {
		s.t.Fatal("the Secret that botcore init made has something else than a key")
	}
	note(s.t, "botcore init made the Secret %s", keySecret)
}

// database applies the Postgres of the chart's examples.
func (s *site) database() {
	s.t.Helper()
	b, err := os.ReadFile(chart + "/examples/postgres.yaml")
	must(s.t, err)
	objects, err := parse(s.t.Context(), b)
	must(s.t, err)
	for _, o := range objects {
		if o["kind"] == "StatefulSet" {
			spec := o.at("spec", "template", "spec").(map[string]any)
			spec["nodeSelector"], spec["tolerations"] = control["nodeSelector"], control["tolerations"]
			container := spec["containers"].([]any)[0].(map[string]any)
			container["image"], container["imagePullPolicy"] = postgresImage, "Never"
		}
	}
	must(s.t, apply(s.t.Context(), s.ns, objects...))
	s.kubectl("rollout", "status", "statefulset/botcore-postgres", "--timeout=180s")
}

// helm installs or upgrades the chart. It fails the test if Helm fails.
func (s *site) helm(verb string, more ...string) {
	s.t.Helper()
	out, err := s.tryHelm(verb, more...)
	if err != nil {
		s.t.Fatalf("%v\n%s", err, out)
	}
}

// tryHelm runs helm with the values of the site and more. Those of an upgrade that worked
// stay for the next one.
func (s *site) tryHelm(verb string, more ...string) (string, error) {
	values, err := json.Marshal(object{
		"image":         object{"repository": serverImage, "tag": "v1", "pullPolicy": "Never"},
		"operator":      object{"enabled": s.mode == operator, "image": object{"repository": operatorImage, "tag": "v1", "pullPolicy": "Never"}},
		"networkPolicy": object{"runners": object{"extraEgress": []object{ledgerRule}}},
	})
	must(s.t, err)
	args := []string{verb, s.name, chart, "-n", s.ns, "--skip-crds", "-f", chart + "/examples/values-in-cluster.yaml", "-f", "-", "--timeout", "5m"}
	for _, set := range append(slices.Clone(s.sets), more...) {
		args = append(args, "--set", set)
	}
	out, err := command(s.t.Context(), values, env("HELM", "helm"), args...)
	if err == nil {
		s.sets = append(s.sets, more...)
	}
	return out, err
}

// version has Helm install another version of botcore and its operator.
func version(tag string) []string {
	operator := tag
	if operator == newer { // the operator has no tables, so there are two of it
		operator = same
	}
	return []string{"image.tag=" + tag, "operator.image.tag=" + operator}
}

// ready waits until everything that Helm started has settled.
func (s *site) ready() {
	s.t.Helper()
	if s.mode == operator {
		s.settled("botcore/" + s.name)
	}
	s.kubectl("rollout", "status", "deployment/"+s.name, "--timeout=300s")
}

// settled waits until the operator has nothing left to do for a resource.
func (s *site) settled(what string) object {
	s.t.Helper()
	var o object
	until(s.t, what+" is ready", 5*time.Minute, func() (bool, error) {
		var err error
		if o, err = s.tryGet(what); err != nil {
			return false, err
		}
		ready, reason := o.condition("Ready")
		progressing, now := o.condition("Progressing")
		degraded, why := o.condition("Degraded")
		return o.num("status", "observedGeneration") == o.num("metadata", "generation") && ready == "True" && progressing == "False" && degraded == "False",
			fmt.Errorf("Ready is %s (%s), Progressing %s (%s), Degraded %s (%s)", ready, reason, progressing, now, degraded, why)
	})
	return o
}

// connected waits until each of n pods of botcore is connected to all of them on the bus,
// itself included, and knows of no others.
func (s *site) connected(n int) {
	s.t.Helper()
	until(s.t, fmt.Sprintf("%d pods are connected to each other", n), time.Minute, func() (bool, error) {
		pods := slices.DeleteFunc(s.pods.list("server"), func(p object) bool { return !working(p) })
		if len(pods) != n {
			return false, fmt.Errorf("%d pods are ready", len(pods))
		}
		for _, p := range pods {
			name := p.str("metadata", "name")
			metrics, err := s.metrics(name)
			if err != nil {
				return false, err
			}
			for _, gauge := range []string{"botcore_bus_instances_alive", "botcore_bus_instances_connected"} {
				if want := fmt.Sprintf("%s %d", gauge, n); !strings.Contains("\n"+metrics+"\n", "\n"+want+"\n") {
					return false, fmt.Errorf("%s doesn't say %s", name, want)
				}
			}
		}
		return true, nil
	})
}

// metrics are those of a pod. Its kubelet forwards the port, which no NetworkPolicy stops.
func (s *site) metrics(pod string) (string, error) {
	ctx, cancel := context.WithTimeout(s.t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, env("KUBECTL", "kubectl"), "port-forward", "-n", s.ns, "pod/"+pod, ":9090")
	cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig)
	out, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	defer cmd.Wait()
	defer cancel()
	// It says "Forwarding from 127.0.0.1:41234 -> 9090" once it listens.
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		return "", fmt.Errorf("the port of %s isn't forwarded: %w", pod, err)
	}
	address, _, _ := strings.Cut(strings.TrimPrefix(line, "Forwarding from "), " ")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/metrics", nil)
	if err != nil {
		return "", err
	}
	// Past any proxy of this machine, and with no connection left for the next pod.
	res, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	return string(b), err
}

func (s *site) kubectl(args ...string) string {
	s.t.Helper()
	out, err := kubectl(s.t.Context(), append([]string{"-n", s.ns}, args...)...)
	must(s.t, err)
	return out
}

func (s *site) tryGet(args ...string) (object, error) {
	out, err := kubectl(s.t.Context(), append([]string{"get", "-n", s.ns, "-o", "json"}, args...)...)
	if err != nil {
		return nil, err
	}
	var o object
	return o, json.Unmarshal([]byte(out), &o)
}

func (s *site) get(args ...string) object {
	s.t.Helper()
	o, err := s.tryGet(args...)
	must(s.t, err)
	return o
}

func (s *site) patch(what string, spec object) {
	s.t.Helper()
	b, err := json.Marshal(object{"spec": spec})
	must(s.t, err)
	s.kubectl("patch", what, "--type", "merge", "-p", string(b))
}

// sql asks botcore's database, past botcore.
func (s *site) sql(query string) string {
	s.t.Helper()
	out, err := s.trySQL(query)
	must(s.t, err)
	return out
}

func (s *site) trySQL(query string) (string, error) {
	return kubectl(s.t.Context(), "exec", "-n", s.ns, "botcore-postgres-0", "--", "psql", "-h", "127.0.0.1", "-U", "botcore", "-v", "ON_ERROR_STOP=1", "-qAtc", query)
}

func (s *site) count(query string) int {
	s.t.Helper()
	n, err := strconv.Atoi(s.sql(query))
	must(s.t, err)
	return n
}

var tokenForm = regexp.MustCompile(`bct_[a-z0-9]{12}_[A-Z2-7]+`)

// cli makes a token as the guide says for a plain installation, and puts it into a Secret.
func (s *site) cli(secret string, args ...string) {
	s.t.Helper()
	out := s.kubectl(append([]string{"exec", "deploy/botcore", "-c", "botcore", "--", "/botcore", "token", "create"}, args...)...)
	token := tokenForm.FindString(out)
	if token == "" {
		s.t.Fatalf("botcore token create printed no token")
	}
	must(s.t, apply(s.t.Context(), s.ns, object{"apiVersion": "v1", "kind": "Secret", "metadata": object{"name": secret}, "stringData": object{"token": token}}))
}

func resource(kind, name string, spec object) object {
	return object{"apiVersion": "botcore.prettysmart.dev/v1alpha1", "kind": kind, "metadata": object{"name": name}, "spec": spec}
}

var runtimes = []string{report.Steady, report.Fragile, report.Long}

// clients makes a token for the load generator and starts that.
func (s *site) clients() {
	s.t.Helper()
	if s.mode == operator {
		must(s.t, apply(s.t.Context(), s.ns, resource("BotcoreToken", "shop", object{"botcore": object{"name": "botcore"}, "kind": "service",
			"scope": tenant, "verbs": []string{"read", "write"}, "overlap": "60s"})))
		s.settled("botcoretoken/shop")
	} else {
		s.cli("shop", "service", "--scope", tenant, "--verbs", "read,write")
	}
	spec := object{
		"automountServiceAccountToken": false, "securityContext": unprivileged, "terminationGracePeriodSeconds": 1,
		"nodeSelector": control["nodeSelector"], "tolerations": control["tolerations"],
		"containers": []object{{"name": "load", "image": agentsImage, "imagePullPolicy": "Never", "args": []string{"load"}, "securityContext": hardened,
			"env": []object{{"name": "BOTCORE_URL", "value": "http://botcore:8080"}, {"name": "E2E_TENANT", "value": tenant},
				{"name": "E2E_READERS", "value": "3"}, {"name": "E2E_TOKEN_FILE", "value": "/token/token"}},
			"readinessProbe": object{"tcpSocket": object{"port": report.Port}, "periodSeconds": 1},
			"volumeMounts":   []object{{"name": "token", "mountPath": "/token", "readOnly": true}}}},
		"volumes": []object{{"name": "token", "secret": object{"secretName": "shop"}}},
	}
	must(s.t, apply(s.t.Context(), s.ns,
		object{"apiVersion": "v1", "kind": "Pod", "metadata": object{"name": "load", "labels": object{"app": "load"}}, "spec": spec},
		object{"apiVersion": "v1", "kind": "Service", "metadata": object{"name": "load"}, "spec": object{"selector": object{"app": "load"}, "ports": []object{{"port": report.Port}}}}))
	s.kubectl("wait", "--for=condition=Ready", "--timeout=120s", "pod/load")
}

// runners starts them: a RunnerPool with the operator, else the Deployment of the chart's
// examples.
func (s *site) runners(o options) {
	s.t.Helper()
	ledger := object{"name": "E2E_LEDGER", "value": fmt.Sprintf("http://load:%d", report.Port)}
	if s.mode == operator {
		must(s.t, apply(s.t.Context(), s.ns, resource("RunnerPool", "agents", object{"botcore": object{"name": "botcore"}, "image": agentsImage, "imagePullPolicy": "Never",
			"args": []string{"runner"}, "runtimes": runtimes, "tenants": []string{tenant}, "slots": o.slots, "gracePeriodSeconds": o.grace,
			"env": []object{ledger}, "networkPolicy": object{"egress": []object{ledgerRule}}, "scaling": o.pool})))
		if o.typed {
			must(s.t, apply(s.t.Context(), s.ns, resource("RunnerPool", "typed", object{"botcore": object{"name": "botcore"}, "image": typedImage, "imagePullPolicy": "Never",
				"runtimes": []string{report.Typed}, "tenants": []string{tenant}, "slots": o.slots, "gracePeriodSeconds": o.grace,
				"env": []object{ledger}, "networkPolicy": object{"egress": []object{ledgerRule}}, "scaling": object{"mode": "None", "min": 1, "max": 2}})))
			s.settled("runnerpool/typed")
		}
		if o.pool["min"] != 0 {
			s.settled("runnerpool/agents")
		}
		return
	}
	args := []string{"runner", "--tenant", tenant}
	for _, r := range runtimes {
		args = append(args, "--runtime", r)
	}
	s.cli("echo-runner", args...)
	b, err := os.ReadFile(chart + "/examples/runner.yaml")
	must(s.t, err)
	objects, err := parse(s.t.Context(), b)
	must(s.t, err)
	spec := objects[0].at("spec").(map[string]any)
	spec["replicas"] = o.pool["min"]
	pod := objects[0].at("spec", "template", "spec").(map[string]any)
	pod["terminationGracePeriodSeconds"] = o.grace
	container := pod["containers"].([]any)[0].(map[string]any)
	container["image"], container["imagePullPolicy"], container["args"] = agentsImage, "Never", []string{"runner"}
	container["env"] = append(container["env"].([]any), ledger, object{"name": "BOTCORE_RUNNER_SLOTS", "value": strconv.Itoa(o.slots)},
		object{"name": "BOTCORE_RUNNER_GRACE_SECONDS", "value": strconv.Itoa(o.grace)})
	must(s.t, apply(s.t.Context(), s.ns, objects...))
	s.kubectl("rollout", "status", "deployment/echo-runner", "--timeout=120s")
}

// order gives the load generator an order and returns its report.
func (s *site) order(path string) report.Report {
	s.t.Helper()
	out := s.kubectl("exec", "load", "--", "/agents", "ask", path)
	var rep report.Report
	must(s.t, json.Unmarshal([]byte(out), &rep))
	return rep
}

// load starts to submit turns, and waits until some have been answered.
func (s *site) load(query string) {
	s.t.Helper()
	before := s.order("start?" + query).Ended["done"]
	until(s.t, "turns are answered", 3*time.Minute, func() (bool, error) { return s.order("stats").Ended["done"] >= before+10, nil })
}

// steady lets the load run on for a while, so that what comes late is seen.
func (s *site) steady(d time.Duration) {
	select {
	case <-time.After(d):
	case <-s.t.Context().Done():
	}
}

// allowed is what a scenario may do to turns and clients. The zero value is nothing at
// all, which is what every planned operation has to manage.
type allowed struct {
	errors   bool // calls of clients may fail while botcore or its database is away
	lost     bool // turns may fail because their runner was lost at a point that forbids to go on
	attempts bool // turns may lose their runner, which counts as an attempt
	ends     bool // containers may end with an error, and are only counted

	// How long the slowest submit may take, and how long a reader may have no event while
	// turns are submitted. 0 is plannedMost.
	submit, silence time.Duration
	// How often readers may be told to read their threads again. There are three readers.
	reloads int
}

// What suites on one machine with 4 cores have measured, and the bounds that follow. They
// have room for a machine that is busy with something else, because they are there to find
// calls and streams that hang, and not to measure botcore.
const (
	// plannedMost is for what is done without a downtime. With nothing else on the machine
	// a submit took 0.5 seconds at most and a reader waited for 1.0, or 3.3 for the first
	// turn of an installation. With 4 other test suites beside it they were 7.7 and 4.2.
	plannedMost = 10 * time.Second
	// fromZero is the silence of a test that has no runner for a while. It was 14.3 seconds:
	// the operator looks, a pod starts, and a turn runs.
	fromZero = 60 * time.Second
	// downSubmit and downSilence are for a test in which botcore or its database is away.
	// The slowest submit that was accepted took 6.9 seconds, and the longest silence was
	// 18.1 for a migration, and 46.0 for a Postgres that is gone for longer than a lease.
	downSubmit  = 30 * time.Second
	downSilence = 100 * time.Second
)

// beyond says what of a report is over its bounds.
func (a allowed) beyond(rep report.Report) (out []string) {
	if most := cmp.Or(a.submit, plannedMost); rep.SubmitMax > most.Milliseconds() {
		out = append(out, fmt.Sprintf("a submit took %dms, and %v is the most that it may", rep.SubmitMax, most))
	}
	if most := cmp.Or(a.silence, plannedMost); rep.MaxSilence > most.Milliseconds() {
		out = append(out, fmt.Sprintf("a reader had no event for %dms, and %v is the most that it may", rep.MaxSilence, most))
	}
	if rep.Reloads > a.reloads {
		out = append(out, fmt.Sprintf("readers had to read their threads again %d times, and %d is the most that they may", rep.Reloads, a.reloads))
	}
	if rep.Errors > 0 && !a.errors {
		out = append(out, fmt.Sprintf("%d calls of clients failed", rep.Errors))
	}
	for _, f := range rep.Failures {
		if a.errors && !away.MatchString(f.Text) {
			out = append(out, "a call failed for another reason than a downtime: "+f.Text)
		}
	}
	for _, f := range rep.Failed {
		if !a.lost || !forbidden.MatchString(f) {
			out = append(out, "a turn failed that must not: "+f)
		}
	}
	return out
}

// finish ends the load and checks what became of every turn and every stream.
func (s *site) finish(a allowed) report.Report {
	s.t.Helper()
	rep := s.order("stop?wait=240")
	note(s.t, "RESULT %s: %d turns submitted, ended %v, %d errors for clients; turns took p50 %dms p99 %dms max %dms, submits p50 %dms p99 %dms max %dms; events per reader %v, longest silence %dms, reloads %d; %d turns started again, %d steps repeated; load for %.0fs",
		s.t.Name(), rep.Submitted, rep.Ended, rep.Errors, rep.TurnP50, rep.TurnP99, rep.TurnMax, rep.SubmitP50, rep.SubmitP99, rep.SubmitMax,
		rep.Events, rep.MaxSilence, rep.Reloads, rep.Restarted, rep.Repeated, rep.Seconds)
	for _, w := range rep.Wrong {
		s.t.Error("wrong: " + w)
	}
	for i, f := range rep.Failures {
		if i == 20 {
			note(s.t, "and %d more", rep.Errors-i)
			break
		}
		note(s.t, "%s after %dms at %s: %s", f.Call, f.Took, f.At.Format("15:04:05.000"), f.Text)
	}
	for _, f := range rep.Failed {
		note(s.t, "%s", f)
	}
	for _, b := range a.beyond(rep) {
		s.t.Error(b)
	}
	for pod, how := range s.pods.failures() {
		note(s.t, "%s ended badly: %s", pod, how)
		if !a.ends {
			s.t.Errorf("%s didn't stop by itself", pod)
		}
	}
	s.tables(rep, a)
	s.secrecy()
	return rep
}

// away is how a call fails while botcore or its database isn't there. The client can make it
// again. Any other failure is a fault, also in a downtime.
var away = regexp.MustCompile(`can't reach botcore: |botcore can't reach its database right now`)

// forbidden is how a turn ends whose runner was lost and that nobody may go on with: its
// runtime can't replay, or it was in a step that must not be done twice.
var forbidden = regexp.MustCompile(`the turn lost its runner and its runtime can't replay|began earlier and never reported back, so its outcome is unknown`)

// tables compares botcore's own tables with what the clients know.
func (s *site) tables(rep report.Report, a allowed) {
	s.t.Helper()
	where := fmt.Sprintf("tenant = '%s'", tenant)
	if n := s.count("SELECT count(*) FROM turns WHERE " + where); n != rep.Submitted {
		s.t.Errorf("the tables have %d turns, and %d were submitted", n, rep.Submitted)
	}
	if n := s.count("SELECT count(*) FROM turns WHERE status = 'done' AND " + where); n != rep.Ended["done"] {
		s.t.Errorf("the tables have %d turns that are done, and the readers saw %d", n, rep.Ended["done"])
	}
	if n := s.count(`SELECT count(*) FROM (SELECT thread_id FROM events GROUP BY thread_id HAVING min(seq) <> 1 OR max(seq) <> count(*)) broken`); n != 0 {
		s.t.Errorf("%d logs have gaps", n)
	}
	if n := s.count(`SELECT count(*) FROM threads t WHERE last_seq <> (SELECT coalesce(max(seq), 0) FROM events e WHERE e.thread_id = t.id)`); n != 0 {
		s.t.Errorf("%d threads don't end where their log ends", n)
	}
	if n := s.count(`SELECT count(*) FROM turns u WHERE (SELECT count(*) FROM events e WHERE e.thread_id = u.thread_id AND e.turn_id = u.id AND e.type = 'turn.ended') <> 1`); n != 0 {
		s.t.Errorf("%d turns didn't end exactly once", n)
	}
	if n := s.count("SELECT count(*) FROM turns WHERE attempts > 1"); n > 0 && !a.attempts {
		s.t.Errorf("%d turns used up another attempt", n)
	} else if n > 0 {
		note(s.t, "%d turns used up another attempt", n)
	}
	if n := s.count(`SELECT count(*) FROM turns u JOIN threads t ON t.id = u.thread_id WHERE t.runtime = '` + report.Fragile + `' AND u.attempts > 1`); n != 0 {
		s.t.Errorf("%d turns that can't be replayed were started again", n)
	}
}

// secrecy looks for tokens in everything that people read who may not read Secrets.
func (s *site) secrecy() {
	s.t.Helper()
	kinds := "pods,deployments,replicasets,jobs,configmaps,services,events"
	if s.mode == operator {
		kinds += ",botcores,botcoretokens,runnerpools,leases"
	}
	seen := s.kubectl("get", kinds, "-o", "yaml")
	for _, component := range []string{"server", "operator", "migrate"} {
		out, err := kubectl(s.t.Context(), "logs", "-n", s.ns, "-l", "app.kubernetes.io/component="+component, "--tail=-1", "--prefix")
		if err != nil {
			note(s.t, "logs of %s: %v", component, err) // a pod that has just gone
		}
		seen += out
	}
	if tokenForm.MatchString(seen) {
		s.t.Error("a token can be read in a log, an Event or a resource")
	}
}

// explain prints what somebody needs who looks for the cause of a failure.
func (s *site) explain(ctx context.Context) {
	for _, args := range [][]string{
		{"get", "pods,jobs,deployments,poddisruptionbudgets", "-o", "wide"},
		{"get", "botcores,botcoretokens,runnerpools", "-o", "yaml"},
		{"get", "events", "--sort-by=.metadata.creationTimestamp"},
		{"logs", "-l", "app.kubernetes.io/component=operator", "--tail=60", "--prefix"},
		{"logs", "-l", "app.kubernetes.io/component=migrate", "--tail=60", "--prefix"},
		{"logs", "-l", "app.kubernetes.io/component=server", "--tail=150", "--prefix"},
		{"logs", "-l", "app.kubernetes.io/component=server", "--tail=60", "--prefix", "--previous"},
		{"logs", "-l", "app.kubernetes.io/component=runner", "--tail=60", "--prefix"},
		{"logs", "botcore-postgres-0", "--tail=60"},
		{"logs", "load", "--tail=60"},
	} {
		out, err := kubectl(ctx, append([]string{"-n", s.ns}, args...)...)
		if err != nil {
			out += fmt.Sprintf("\n(%v)", err)
		}
		note(s.t, "%s\n%s", strings.Join(args, " "), tokenForm.ReplaceAllString(out, "bct_…"))
	}
}

// watcher follows the pods of a namespace, so that nothing that happens between two looks
// is missed.
type watcher struct {
	mu       sync.Mutex
	pods     map[string]object
	least    int               // the fewest pods of botcore that were ready since the last mark
	together map[string]bool   // images of botcore that ran at the same time since then
	broken   map[string]string // containers of botcore and the runners that ended badly, and how
}

func watch(t *testing.T, ns string) *watcher {
	w := &watcher{pods: map[string]object{}, together: map[string]bool{}, broken: map[string]string{}}
	ctx, cancel := context.WithCancel(context.Background())
	var done sync.WaitGroup
	done.Go(func() {
		for ctx.Err() == nil {
			cmd := exec.CommandContext(ctx, env("KUBECTL", "kubectl"), "get", "pods", "-n", ns, "--watch", "--output-watch-events", "-o", "json")
			cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig)
			out, err := cmd.StdoutPipe()
			if err == nil {
				err = cmd.Start()
			}
			if err != nil {
				return
			}
			for d := json.NewDecoder(out); ; {
				var e struct {
					Type   string
					Object object
				}
				if d.Decode(&e) != nil {
					break
				}
				w.see(e.Type, e.Object)
			}
			cmd.Wait()
			time.Sleep(200 * time.Millisecond)
		}
	})
	t.Cleanup(func() { cancel(); done.Wait() })
	return w
}

func (w *watcher) see(kind string, pod object) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if name := pod.str("metadata", "name"); kind == "DELETED" {
		delete(w.pods, name)
	} else {
		w.pods[name] = pod
	}
	w.ends(pod)
	w.note()
}

// ends notes a container that didn't end by itself with 0, as one does that was told to stop
// and had the time for it.
func (w *watcher) ends(pod object) {
	if component := pod.str("metadata", "labels", "app.kubernetes.io/component"); component != "server" && component != "runner" {
		return
	}
	list, _ := pod.at("status", "containerStatuses").([]any)
	for _, c := range list {
		for _, state := range []string{"state", "lastState"} {
			end, _ := object(c.(map[string]any)).at(state, "terminated").(map[string]any)
			if end != nil && end["exitCode"] != 0.0 {
				w.broken[pod.str("metadata", "name")] = fmt.Sprintf("%v with code %v: %v", end["reason"], end["exitCode"], end["message"])
			}
		}
	}
}

// failures are the containers that ended badly so far.
func (w *watcher) failures() map[string]string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return maps.Clone(w.broken)
}

func (w *watcher) note() {
	ready, images := 0, map[string]bool{}
	for _, p := range w.of("server") {
		if working(p) {
			ready++
		}
		if phase := p.str("status", "phase"); phase == "Running" {
			images[p.at("spec", "containers").([]any)[0].(map[string]any)["image"].(string)] = true
		}
	}
	w.least = min(w.least, ready)
	if len(images) > 1 {
		for i := range images {
			w.together[i] = true
		}
	}
}

// of gives the pods of a component. The caller has the lock.
func (w *watcher) of(component string) []object {
	var out []object
	for _, p := range w.pods {
		labels, _ := p.at("metadata", "labels").(map[string]any)
		if labels["app.kubernetes.io/component"] == component {
			out = append(out, p)
		}
	}
	return out
}

// working says whether a pod is ready and not about to end, which is how a
// PodDisruptionBudget counts.
func working(p object) bool {
	ready, _ := p.condition("Ready")
	return ready == "True" && p.at("metadata", "deletionTimestamp") == nil
}

// mark forgets what was before.
func (w *watcher) mark() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.least, w.together = 1<<30, map[string]bool{}
	w.note()
}

// since gives the fewest pods of botcore that were ready since the last mark, and the
// images of it that ran at the same time.
func (w *watcher) since() (least int, together map[string]bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.least, maps.Clone(w.together)
}

func (w *watcher) list(component string) []object {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.of(component)
}

// ready is how many pods of a component work now.
func (w *watcher) ready(component string) int {
	n := 0
	for _, p := range w.list(component) {
		if working(p) {
			n++
		}
	}
	return n
}

func names(pods []object) []string {
	var out []string
	for _, p := range pods {
		out = append(out, p.str("metadata", "name"))
	}
	slices.Sort(out)
	return out
}

// restarts is how often containers of a component had to be started again.
func restarts(pods []object) int {
	n := 0
	for _, p := range pods {
		list, _ := p.at("status", "containerStatuses").([]any)
		for _, c := range list {
			n += object(c.(map[string]any)).num("restartCount")
		}
	}
	return n
}
