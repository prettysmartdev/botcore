package agenthosts

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/e2e/report"
)

const (
	// started bounds how long a pod may take until it is ready, and answered how long a turn
	// may that does nothing. Both have room for a machine that is busy with something else.
	started  = 5 * time.Minute
	answered = 5 * time.Minute
	// drainFor is drain.timeout, and stopsIn what a pod may take to stop at most, as the chart
	// has it. Kubernetes kills it then.
	drainFor = 20
	stopsIn  = (drainFor + 90) * time.Second
)

// pool is an installation of the chart in a namespace of its own, with a runtime of its own.
type pool struct {
	t       *testing.T
	ns      string
	name    string // of the release, the runtime and the bot
	values  object
	turns   int
	expects map[string]bool // the turns that may fail, by name
	mayFail *regexp.Regexp  // the errors that any turn may have
}

// hostValues are the values for a pool that can work in this cluster.
func hostValues(runtime string) object {
	agent, err := os.ReadFile("guest/scripted.toml")
	if err != nil {
		panic(err)
	}
	in := func(ns, app string, port int) object {
		return object{"ports": []object{{"port": port, "protocol": "TCP"}}, "to": []object{{
			"namespaceSelector": object{"matchLabels": object{"kubernetes.io/metadata.name": ns}}, "podSelector": object{"matchLabels": object{"app": app}}}}}
	}
	return object{
		"image":         object{"repository": hostImage, "tag": mode, "pullPolicy": "Never"},
		"replicas":      1,
		"botcore":       object{"url": "http://botcore." + botcoreNS + ".svc:8080", "tokenSecret": object{"name": "runner-token"}},
		"runtimes":      []object{{"name": runtime, "agent": "scripted", "onInterrupt": "stop", "repos": repos}},
		"slots":         2,
		"guest":         object{"memory": 512, "rootDisk": "2GiB", "mountQuota": "1GiB"},
		"kvm":           object{"gid": kvmGroup},
		"network":       object{"allow": []string{"example.com"}},
		"agentImages":   object{"registry": registryHost, "insecure": true},
		"awman":         object{"config": object{"agents": object{"auth": object{"mode": "none", "refresh": object{"enabled": false}}}}, "agents": object{"scripted": string(agent)}, "resources": object{"requests": object{"cpu": "100m"}}},
		"persistence":   object{"size": "5Gi", "minFree": "1Gi"},
		"drain":         object{"timeout": drainFor},
		"nodeSelector":  object{"e2e/agent-hosts": "true"},
		"tolerations":   []object{{"key": "e2e/agent-hosts", "operator": "Exists"}},
		"networkPolicy": object{"botcore": []object{{"namespaceSelector": object{"matchLabels": object{"kubernetes.io/metadata.name": botcoreNS}}}}, "extraEgress": []object{in(kitNS, "git", 3000), in(kitNS, "registry", 5000), in(kitNS, "control", 9000)}},
	}
}

// with returns the values with one more in them, at a path such as "drain.timeout".
func (o object) with(path string, value any) object {
	out := maps.Clone(o)
	first, rest, deeper := strings.Cut(path, ".")
	if deeper {
		under, _ := out[first].(object)
		value = under.with(rest, value)
	}
	out[first] = value
	return out
}

// prepare makes the namespace, the runner's token and the bot. All goes with the test, and
// before that it is seen whether the test left something it must not.
func prepare(t *testing.T, name string) *pool {
	t.Helper()
	needCluster(t)
	p := &pool{t: t, ns: "e2e-" + name, name: name, values: hostValues(name), expects: map[string]bool{}}
	ctx := t.Context()
	for _, old := range left { // a host that stays has a node that this test may need
		old.remove(ctx)
	}
	left = nil
	// An agent host with kvm.mode privileged needs this level, as the guide says.
	must(t, p.namespace("privileged"))
	t.Cleanup(func() {
		ctx := context.WithoutCancel(ctx)
		if t.Failed() {
			explain(ctx, t, p.ns)
			if keep {
				left = append(left, p)
				return
			}
		}
		p.remove(ctx)
	})
	p.secret(ctx)
	must(t, putBot(ctx, name, name))
	return p
}

// left are the pools that KEEP=1 has kept after a failure, until the next test.
var left []*pool

// poolLabel marks the namespaces of pools.
const poolLabel = "e2e/pool"

func (p *pool) namespace(level string) error {
	ns := namespace(p.ns, level)
	ns["metadata"].(object)["labels"].(object)[poolLabel] = "true"
	return apply(p.t.Context(), "default", ns)
}

// secret makes a token for the runner and copies it into the hosts' namespace, as the guide
// says.
func (p *pool) secret(ctx context.Context) {
	p.t.Helper()
	bct, err := token(ctx, "runner", "--tenant", tenant, "--runtime", p.name)
	must(p.t, err)
	must(p.t, apply(ctx, p.ns, object{"apiVersion": "v1", "kind": "Secret", "metadata": object{"name": "runner-token"}, "stringData": object{"token": bct}}))
}

func putBot(ctx context.Context, name, runtime string) error {
	_, err := ask[object](ctx, "bot", object{"Name": name, "Runtime": runtime, "Refs": object{"repo": "http://" + gitHost + "/shop.git", "base": "main"}})
	return err
}

func (p *pool) remove(ctx context.Context) {
	helm(ctx, nil, "uninstall", p.name, "-n", p.ns, "--ignore-not-found", "--timeout", "3m")
	if _, err := kubectl(ctx, "delete", "namespace", p.ns, "--ignore-not-found", "--timeout=240s"); err != nil {
		p.t.Errorf("the namespace of the test stays: %v", err)
	}
}

// install makes a pool with these many hosts and waits until they are ready.
func install(t *testing.T, name string, replicas int, more ...func(*pool)) *pool {
	t.Helper()
	p := prepare(t, name)
	p.values["replicas"] = replicas
	for _, m := range more {
		m(p)
	}
	p.upgrade()
	p.ready()
	return p
}

// set changes a value for the next upgrade.
func set(path string, value any) func(*pool) {
	return func(p *pool) { p.values = p.values.with(path, value) }
}

func (p *pool) upgrade() {
	p.t.Helper()
	if out, err := helm(p.t.Context(), p.values, "upgrade", "--install", p.name, hostsChart, "-n", p.ns, "-f", "-"); err != nil {
		p.t.Fatalf("%v\n%s", err, out)
	}
}

// ready waits until all hosts are.
func (p *pool) ready() {
	p.t.Helper()
	want, _ := p.values["replicas"].(int)
	until(p.t, "the agent hosts of "+p.name+" are ready", started, func() (bool, error) {
		o, err := get(p.t.Context(), p.ns, "statefulset", p.name+"-botcore-agent-hosts")
		if err != nil {
			return false, err
		}
		is := func(path ...string) int { n, _ := o.at(path...).(float64); return int(n) }
		if is("status", "observedGeneration") != is("metadata", "generation") || is("status", "readyReplicas") != want ||
			is("status", "updatedReplicas") != want || o.str("status", "currentRevision") != o.str("status", "updateRevision") {
			return false, fmt.Errorf("%v", o["status"])
		}
		// A pod that is told to go counts as ready until it is gone, and another one then
		// takes its place. Kubernetes tells the pod of a node to go that it has missed. And
		// the StatefulSet's numbers are old for a moment after a pod was deleted by force,
		// so the pods are asked as well.
		hosts, err := p.hosts()
		if err != nil {
			return false, err
		}
		ready := 0
		for _, h := range hosts {
			if h.str("metadata", "deletionTimestamp") != "" {
				return false, fmt.Errorf("%s is told to go", h.name())
			}
			for _, c := range h.list("status", "conditions") {
				if c.str("type") == "Ready" && c.str("status") == "True" {
					ready++
				}
			}
		}
		if ready != want || len(hosts) != want {
			return false, fmt.Errorf("%d of %d pods are ready, and %d are wanted", ready, len(hosts), want)
		}
		return true, nil
	})
}

// host is one pod of the agent hosts.
type host struct{ object }

func (h host) name() string { return h.str("metadata", "name") }
func (h host) uid() string  { return h.str("metadata", "uid") }
func (h host) node() string { return h.str("spec", "nodeName") }

// container gives what Kubernetes says of awman's container or the runner's.
func (h host) container(name string) object {
	for _, c := range append(h.list("status", "initContainerStatuses"), h.list("status", "containerStatuses")...) {
		if c.str("name") == name {
			return c
		}
	}
	return nil
}

func (h host) restarts(container string) int {
	n, _ := h.container(container).at("restartCount").(float64)
	return int(n)
}

func (h host) isReady() bool {
	for _, c := range h.list("status", "conditions") {
		if c.str("type") == "Ready" {
			return c.str("status") == "True"
		}
	}
	return false
}

func (p *pool) hosts() ([]host, error) {
	o, err := get(p.t.Context(), p.ns, "pods", "-l", "app.kubernetes.io/name=botcore-agent-hosts")
	var out []host
	for _, i := range o.list("items") {
		out = append(out, host{i})
	}
	return out, err
}

func (p *pool) host(name string) (host, error) {
	o, err := get(p.t.Context(), p.ns, "pod", name)
	return host{o}, err
}

// awmanCommand is a command as awman knows it.
type awmanCommand struct {
	ID      string            `json:"id"`
	Status  string            `json:"status"`
	Attempt int               `json:"attempt"`
	Labels  map[string]string `json:"labels"`
	Result  struct {
		Failure struct {
			Stage string `json:"stage"`
		} `json:"failure"`
	} `json:"result"`
}

// refused says that awman refused the command before it started anything. It does that if it
// can't go on in the conversation of a turn that was cut off, and the runner then starts
// another command for the turn, with a new conversation.
func (c awmanCommand) refused() bool { return c.Result.Failure.Stage == "preflight" }

func (p *pool) commands(pod string) ([]awmanCommand, error) {
	out, err := kubectl(p.t.Context(), "exec", "-n", p.ns, pod, "-c", "runner", "--", "hostkit", "commands")
	if err != nil {
		return nil, err
	}
	var all []awmanCommand
	return all, json.Unmarshal([]byte(out), &all)
}

// The two scripts of an agent. Each first makes a tool call that has NAME-began in its title,
// which shows in the thread's log, and leaves a mark that can be looked for from outside: a
// file on the thread's branch, or a line of the ledger. NAME is the turn's name.

func quick() string {
	if mode == standin {
		return "act NAME-began\nact NAME"
	}
	return "echo tool NAME-began; echo NAME > NAME.txt"
}

// long goes on for some seconds, and leaves the mark at its end.
func long(seconds int) string {
	if mode == standin {
		return fmt.Sprintf("act NAME-began\nsleep %d000\nact NAME", seconds)
	}
	return fmt.Sprintf("echo tool NAME-began; sleep %d; echo NAME > NAME.txt", seconds)
}

// begins counts how often a turn's script has begun.
func begins(turn report.HostTurn) int {
	n := 0
	for _, said := range turn.Said {
		if strings.Contains(said, turn.Name+"-began") {
			n++
		}
	}
	return n
}

// submit puts a turn on a new thread, or on that of an earlier turn.
func (p *pool) submit(on *report.HostTurn, script string) *report.HostTurn {
	p.t.Helper()
	p.turns++
	name := fmt.Sprintf("%s-%d-%d", p.name, began.Unix(), p.turns)
	in := object{"Bot": p.name, "Name": name, "Prompt": strings.ReplaceAll(script, "NAME", name)}
	if on != nil {
		in["Thread"] = on.Thread
	}
	turn, err := ask[report.HostTurn](p.t.Context(), "turn", in)
	must(p.t, err)
	return &turn
}

// look brings what is known of a turn up to date.
func (p *pool) look(turn *report.HostTurn) error {
	all, err := p.all()
	if err != nil {
		return err
	}
	for _, one := range all {
		if one.Turn == turn.Turn {
			*turn = one
			return nil
		}
	}
	return fmt.Errorf("the driver doesn't know the turn %s", turn.Name)
}

func (p *pool) all() ([]report.HostTurn, error) {
	return ask[[]report.HostTurn](p.t.Context(), "turns", object{"Bot": p.name})
}

// runs waits until a turn's agent works, and says on which host.
func (p *pool) runs(turn *report.HostTurn) host {
	p.t.Helper()
	until(p.t, "the agent of "+turn.Name+" works", answered, func() (bool, error) {
		err := p.look(turn)
		if err == nil && turn.Ends > 0 {
			p.t.Fatalf("the turn has ended already: %+v", *turn)
		}
		return begins(*turn) > 0, errors.Join(err, fmt.Errorf("%+v", *turn))
	})
	h := p.where(turn)
	// What says later that no sandbox is left has to see one while there is one. Else it would
	// be content with a list in which it finds none, whatever runs.
	until(p.t, "the sandbox of "+turn.Name+" is in the list of "+h.node(), 30*time.Second, func() (bool, error) {
		pids, err := sandboxes(p.t.Context(), h.node())
		if err != nil || len(pids) > 0 {
			return err == nil, err
		}
		if err := p.look(turn); err == nil && turn.Ends > 0 {
			return true, nil // it was over before anybody looked
		}
		out, err := onNode(p.t.Context(), h.node(), "ps -o pid,args")
		return false, errors.Join(err, fmt.Errorf("the node's processes:\n%s", out))
	})
	return h
}

// where finds the host that got a turn.
func (p *pool) where(turn *report.HostTurn) host {
	p.t.Helper()
	hosts, err := p.hosts()
	must(p.t, err)
	var errs []error
	for _, h := range hosts {
		all, err := p.commands(h.name())
		errs = append(errs, err) // it can be on a node that is cut off
		for _, c := range all {
			// It can have ended by now: a node that is cut off is slow to give no answer.
			if c.Labels["botcore/turn"] == turn.Turn {
				return h
			}
		}
	}
	p.t.Fatalf("no host has the turn %s: %v", turn.Name, errors.Join(errs...))
	return host{}
}

// ends waits until a turn has ended, and says how.
func (p *pool) ends(turn *report.HostTurn, most time.Duration) string {
	p.t.Helper()
	until(p.t, "the turn "+turn.Name+" has ended", most, func() (bool, error) {
		return p.look(turn) == nil && turn.Ends > 0, fmt.Errorf("%+v", *turn)
	})
	note(p.t, "it is %s %s", turn.Status, turn.Error)
	return turn.Status
}

// works runs a quick turn, on a new thread or on that of an earlier turn.
func (p *pool) works(on *report.HostTurn) *report.HostTurn {
	p.t.Helper()
	turn := p.submit(on, quick())
	if p.ends(turn, answered) != "done" {
		p.t.Fatalf("a turn failed: %+v", *turn)
	}
	return turn
}

// interrupted waits for the end of a turn that lost its host, and has it be a failure:
// without a journal nobody knows how far it had come. Its thread then goes on.
func (p *pool) interrupted(turn *report.HostTurn) {
	p.t.Helper()
	p.expects[turn.Name] = true
	if p.ends(turn, answered) != "failed" {
		p.t.Errorf("a turn that lost its host must fail: %+v", *turn)
	}
	p.works(turn)
}

// repos are the repositories that the chart lets the threads name: those of the suite's Git
// server.
var repos = []string{"http://" + gitHost + "/*"}

// sandbox finds the processes of sandboxes: a microVM of awman, or an agent of the stand-in.
// The node's ps puts a process's own name in braces before a command line that begins with
// another, as that of a microVM does: {VM:name} /usr/local/bin/awman machine --name …
var sandbox = regexp.MustCompile(`(?m)^ *(\d+) +(\{[^}]*\} +)?\S*(awman machine |/fakeagent).*$`)

// sandboxes lists the processes of those on a node, by the node's own list.
func sandboxes(ctx context.Context, node string) ([]string, error) {
	out, err := onNode(ctx, node, "ps -o pid,args")
	if err != nil {
		return nil, err
	}
	var pids []string
	for _, m := range sandbox.FindAllStringSubmatch(out, -1) {
		pids = append(pids, m[1])
	}
	return pids, nil
}

// gone waits until a node has no sandbox left.
func gone(t *testing.T, node string, most time.Duration) {
	t.Helper()
	until(t, "no sandbox is left on "+node, most, func() (bool, error) {
		pids, err := sandboxes(t.Context(), node)
		return err == nil && len(pids) == 0, errors.Join(err, fmt.Errorf("processes %v", pids))
	})
}

// signal sends a signal to the main process of a container, from the node.
func (h host) signal(t *testing.T, container, signal string) {
	t.Helper()
	args := map[string]string{"awman": "awman daemon start", "runner": "botcore-awman run -config"}[container]
	out, err := onNode(t.Context(), h.node(), "ps -o pid,args")
	must(t, err)
	m := regexp.MustCompile(`(?m)^ *(\d+) +(/\S*/)?` + args).FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("there is no %s on %s:\n%s", args, h.node(), out)
	}
	_, err = onNode(t.Context(), h.node(), "kill -"+signal+" "+m[1])
	must(t, err)
	note(t, "sent %s to %s of %s", signal, container, h.name())
}

// settled checks at the end of a test what must hold whatever happened: each turn ended
// once, no command ran twice, the files are there, and no sandbox is left.
func (p *pool) settled() {
	p.t.Helper()
	ctx := p.t.Context()
	var all []report.HostTurn
	until(p.t, "every turn has ended", answered, func() (bool, error) {
		var err error
		all, err = p.all()
		open := slices.DeleteFunc(slices.Clone(all), func(t report.HostTurn) bool { return t.Ends > 0 })
		return err == nil && len(open) == 0, errors.Join(err, fmt.Errorf("open: %+v", open))
	})
	ok, byID := map[string]bool{}, map[string]bool{}
	for _, turn := range all {
		if turn.Ends != 1 {
			p.t.Errorf("a turn ended %d times: %+v", turn.Ends, turn)
		}
		if n := begins(turn); n > 1 {
			p.t.Errorf("the agent of a turn began %d times: %+v", n, turn)
		}
		switch {
		case turn.Status == "done" || p.expects[turn.Name] || p.mayFail != nil && p.mayFail.MatchString(turn.Error):
		case mode == real && strings.Contains(turn.Error, "(cleanup_timeout)"):
			// awman 0.15.3 did that now and then to a command whose agent had ended, with
			// nothing killed: it could not confirm that the agent's settings were put away.
			// Nobody has measured it with 0.16, so it is noted if it happens.
			note(p.t, "awman failed a turn by itself: %+v", turn)
		default:
			p.t.Errorf("a turn is %s: %+v", turn.Status, turn)
		}
		ok[turn.Name], byID[turn.Turn] = turn.Status == "done", turn.Status == "done"
	}
	p.once(byID)
	if mode == standin {
		marks := map[string]int{}
		all, err := acts(ctx)
		must(p.t, err)
		for _, a := range all {
			if a.Kind == "act" {
				marks[a.ID]++
			}
		}
		for name, n := range marks {
			if n > 1 {
				p.t.Errorf("an agent did %s %d times", name, n)
			}
		}
		for name, done := range ok {
			if done && marks[name] != 1 {
				p.t.Errorf("the turn %s is done, and its agent told the ledger %d times", name, marks[name])
			}
		}
	} else {
		p.files(all)
	}
	for _, w := range workers {
		gone(p.t, w, 2*time.Minute)
	}
}

// once checks what the hosts' awmans know: no turn has two commands that started, and none is
// done whose command awman began again. awman 0.16 begins no command of the runner again after a
// restart. If one did, the runner would stop it and fail the turn. That its script didn't run
// twice is seen from the turn's log.
func (p *pool) once(done map[string]bool) {
	p.t.Helper()
	hosts, err := p.hosts()
	must(p.t, err)
	seen := map[string]string{}
	for _, h := range hosts {
		if !h.isReady() {
			continue
		}
		all, err := p.commands(h.name())
		must(p.t, err)
		for _, c := range all {
			turn := c.Labels["botcore/turn"]
			if c.refused() {
				continue
			}
			if c.Attempt != 1 {
				note(p.t, "awman on %s began the command %s of the turn %s %d times: it is %s", h.name(), c.ID, turn, c.Attempt, c.Status)
				if done[turn] {
					p.t.Errorf("the turn %s is done although its command was begun again", turn)
				}
			}
			if other := seen[turn]; other != "" {
				p.t.Errorf("the turn %s has two commands, on %s and %s", turn, other, h.name())
			}
			seen[turn] = h.name()
		}
	}
}

// files checks that each turn that is done has its file on its thread's branch.
func (p *pool) files(all []report.HostTurn) {
	p.t.Helper()
	on := map[string]string{}
	for _, turn := range all {
		if turn.Status != "done" {
			continue
		}
		if _, ok := on[turn.Thread]; !ok {
			out, err := kubectl(p.t.Context(), "exec", "-n", kitNS, "git", "--", "git", "-C", "/git/shop.git", "ls-tree", "--name-only", "refs/heads/botcore/"+turn.Thread)
			must(p.t, err)
			on[turn.Thread] = "\n" + out + "\n"
		}
		if !strings.Contains(on[turn.Thread], "\n"+turn.Name+".txt\n") {
			p.t.Errorf("the turn %s is done, and its file isn't on its branch, which has:%s", turn.Name, on[turn.Thread])
		}
	}
}

// explain writes down the state of a namespace after a failure. Tokens are only in Secrets
// and in what botcore refuses to print, but the logs are masked all the same.
func explain(ctx context.Context, t *testing.T, ns string) {
	show := func(args ...string) {
		out, err := kubectl(ctx, args...)
		if err != nil {
			out += err.Error()
		}
		t.Logf("$ kubectl %s\n%s", strings.Join(args, " "), tokenForm.ReplaceAllString(out, "bct_***"))
	}
	show("get", "pods", "-A", "-o", "wide")
	show("get", "events", "-n", ns, "--sort-by=.lastTimestamp")
	show("describe", "pods", "-n", ns)
	names, _ := kubectl(ctx, "get", "pods", "-n", ns, "-o", "name")
	for _, name := range strings.Fields(names) {
		for _, c := range []string{"owners", "kvm-check", "prepare", "awman", "runner"} {
			show("logs", "-n", ns, name, "-c", c, "--tail=200")
		}
		for _, c := range []string{"awman", "runner"} {
			show("logs", "-n", ns, name, "-c", c, "--previous", "--tail=100")
		}
		show("exec", "-n", ns, name, "-c", "awman", "--", "sh", "-c", "find /state/awman -name '*.log' -exec tail -n 200 {} +")
	}
	show("logs", "-n", botcoreNS, "deployment/botcore", "--tail=50")
	show("logs", "-n", kitNS, "git", "--tail=50")
	show("logs", "-n", kitNS, "control", "--tail=50")
	for _, w := range workers {
		out, err := onNode(ctx, w, "ls -l /dev/kvm; df -h /var/lib/rancher; ps -o pid,args | grep -v containerd-shim | tail -n 40")
		t.Logf("%s: %s %v", w, out, err)
	}
}
