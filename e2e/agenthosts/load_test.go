package agenthosts

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/e2e/report"
)

// TestUpgradeHosts changes a value that gives every agent host a new pod, while turns run.
func TestUpgradeHosts(t *testing.T) {
	p := install(t, "rolling", 2)
	before, err := p.hosts()
	must(t, err)
	p.during(func() {
		p.values = p.values.with("podAnnotations", object{"e2e/round": "2"})
		p.upgrade()
		until(t, "all hosts are new", 2*started, func() (bool, error) {
			hosts, err := p.hosts()
			if err != nil {
				return false, err
			}
			serving, fresh := 0, 0
			for _, h := range hosts {
				old := false
				for _, b := range before {
					old = old || b.uid() == h.uid()
				}
				if h.isReady() && h.str("metadata", "deletionTimestamp") == "" {
					serving++
					if !old {
						fresh++
					}
				}
			}
			if serving < len(before)-1 {
				t.Fatalf("only %d of %d hosts take work", serving, len(before))
			}
			return fresh == len(before), fmt.Errorf("%d are", fresh)
		})
	})
	p.ready()
	p.settled() // no turn may be lost
}

// TestUpgradeBotcore puts another version of botcore under the agent hosts, while turns run.
func TestUpgradeBotcore(t *testing.T) {
	p := install(t, "server", 2)
	p.during(func() {
		out, err := installBotcore(t.Context(), "v2")
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		note(t, "botcore is another version")
	})
	p.settled()
	hosts, err := p.hosts()
	must(t, err)
	for _, h := range hosts {
		if h.restarts("runner")+h.restarts("awman") > 0 {
			t.Errorf("%s was started again: awman %d times, the runner %d", h.name(), h.restarts("awman"), h.restarts("runner"))
		}
	}
}

// lost are the errors of a turn that lost its host, or whose awman was away just then, or whose
// node was cut off when awman pushed. No
// other may come up in a soak.
var lost = regexp.MustCompile(`lost its runner|execution_lost|could not follow the agent's command|did not answer|^asking awman|` +
	`cancelled in awman|^stopping a command|^waiting for a command|started the agent's command again|closed the clone|could not set up|` +
	`without pushing its work|cleanup_timeout|push_failed`)

// A deliberately killed daemon can miss the owner-lease renewal before it is back.
// The command is fenced rather than replayed; TestLeaseRunsOut covers this outcome.
// Keep this exact message local to the soak's fault model.
var soakLost = regexp.MustCompile(lost.String() +
	`|^awman stopped the agent's command before it was done \(lease_expired\)$`)

// TestSoak has many turns while pods and nodes go away at random, one after the other.
// SOAK_TURNS is how many, and SOAK_SEED repeats the order of an earlier run.
func TestSoak(t *testing.T) {
	needCluster(t)
	turns, err := strconv.Atoi(env("SOAK_TURNS", "40"))
	must(t, err)
	seed, err := strconv.ParseUint(env("SOAK_SEED", strconv.Itoa(os.Getpid())), 10, 64)
	must(t, err)
	note(t, "%d turns with SOAK_SEED=%d", turns, seed)
	dice := rand.New(rand.NewPCG(seed, 0))
	p := install(t, "soak", 3)
	p.mayFail = soakLost
	most := 10*time.Minute + time.Duration(turns)*10*time.Second
	p.load(6, turns, long(1), func() {
		began := time.Now()
		for round := 1; ; round++ {
			busy, err := ask[int](t.Context(), "busy", object{})
			must(t, err)
			if busy == 0 {
				note(t, "the load is over after %d rounds", round-1)
				return
			}
			if time.Since(began) > most {
				t.Fatalf("%d threads are still busy after %v", busy, most)
			}
			hosts, err := p.hosts()
			must(t, err)
			h := hosts[dice.IntN(len(hosts))]
			switch what := dice.IntN(6); what {
			case 0, 1:
				grace := []string{"--grace-period=0", "--force"}
				if what == 1 {
					grace = nil
				}
				note(t, "round %d: delete %s %v", round, h.name(), grace)
				_, err := kubectl(t.Context(), append([]string{"delete", "pod", "-n", p.ns, h.name(), "--timeout=300s"}, grace...)...)
				must(t, err)
			case 2, 3:
				p.killed(h, []string{"awman", "runner"}[what-2])
			case 4:
				note(t, "round %d: drain %s", round, h.node())
				_, err := kubectl(t.Context(), "drain", h.node(), "--ignore-daemonsets", "--delete-emptydir-data", "--force",
					"--pod-selector=app.kubernetes.io/name=botcore-agent-hosts", "--timeout=300s")
				must(t, err)
				_, err = kubectl(t.Context(), "uncordon", h.node())
				must(t, err)
			case 5:
				note(t, "round %d: cut %s off", round, h.node())
				cut(t, h.node())
				// Longer than the lease, so that its threads go elsewhere.
				until(t, "Kubernetes misses it", 3*time.Minute, func() (bool, error) {
					now, err := p.host(h.name())
					return err == nil && !now.isReady(), err
				})
				// A Ready node can still have an eviction queued from its outage.
				// Wait for that decision before reconnecting, as TestLostNode does,
				// so the next fault cannot target a pod about to be replaced.
				until(t, "the lost pod is told to go", 3*time.Minute, func() (bool, error) {
					now, err := p.host(h.name())
					return err == nil && now.str("metadata", "deletionTimestamp") != "", err
				})
				gone(t, h.node(), 2*time.Minute)
				join(t, h.node())
			}
			p.ready()
		}
	})
	p.settled()
	all, err := p.all()
	must(t, err)
	why := map[string]int{}
	for _, turn := range all {
		why[turn.Status+" "+turn.Error]++
	}
	for what, n := range why {
		note(t, "%d turns: %s", n, what)
	}
	// Each round costs the turns of one host at most. If most are lost, the hosts don't work, and
	// the errors above only hide that.
	well := 0
	for _, turn := range all {
		if turn.Status == "done" {
			well++
		}
	}
	if well < turns/2 {
		t.Errorf("only %d of %d turns are done", well, turns)
	}
	if len(all) != turns {
		t.Errorf("%d turns were submitted, and not %d", len(all), turns)
	}
}

// load has turns on many threads until these many were submitted, and calls do once some have
// ended.
func (p *pool) load(threads, turns int, script string, do func()) {
	p.t.Helper()
	p.turns++
	_, err := ask[object](p.t.Context(), "many", report.HostTurns{Bot: p.name, Threads: threads, Turns: turns, Prompt: script,
		Name: fmt.Sprintf("%s-%d-load%d", p.name, began.Unix(), p.turns)})
	must(p.t, err)
	until(p.t, "the first turns are done", answered, func() (bool, error) { return p.done(threads) })
	do()
}

// done says whether these many turns have ended.
func (p *pool) done(most int) (bool, error) {
	all, err := p.all()
	n := 0
	for _, turn := range all {
		if turn.Ends > 0 {
			n++
		}
	}
	return err == nil && n >= most, errors.Join(err, fmt.Errorf("%d turns have ended", n))
}

// idle waits until everything that load submits has ended.
func (p *pool) idle(most time.Duration) {
	p.t.Helper()
	until(p.t, "the load is over", most, func() (bool, error) {
		busy, err := ask[int](p.t.Context(), "busy", object{})
		return err == nil && busy == 0, errors.Join(err, fmt.Errorf("%d threads are busy", busy))
	})
}

// during has turns on some threads for as long as do changes something.
func (p *pool) during(do func()) {
	p.t.Helper()
	p.load(3, 100000, long(3), do)
	_, err := ask[object](p.t.Context(), "stop", object{})
	must(p.t, err)
	p.idle(answered)
	all, err := p.all()
	must(p.t, err)
	note(p.t, "%d turns were submitted", len(all))
}
