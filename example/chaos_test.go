package example_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// TestChaosExampleTurn runs the example turn many times while runners and
// botcore instances are killed at random: by the test at random moments,
// and by the runners themselves at the agent's marked points, such as
// right after the charge and before its commit. Every turn must finish or
// fail cleanly, and no order may be charged twice.
func TestChaosExampleTurn(t *testing.T) {
	e := newEnv(t, envOptions{instances: 2, leaseTTL: 1500 * time.Millisecond, attempts: 40})
	for i := range 3 {
		e.startRunner(i, 0.04)
	}
	chaos(t, e, 150*time.Millisecond, func() *proc {
		if rand.IntN(4) == 0 {
			return e.botcores[rand.IntN(len(e.botcores))]
		}
		return e.runners[rand.IntN(len(e.runners))]
	})
}

// TestChaosEmbedded is the same with botcore embedded: one process is botcore,
// the runner and the agent, and all of it dies at once and starts again on the
// same database. The kills are further apart, as each stops every turn until
// the leases of the dead runner have run out, and until the new botcore has run
// for as long as a lease: before that it takes nothing over.
func TestChaosEmbedded(t *testing.T) {
	e := newEnv(t, envOptions{embedded: true, leaseTTL: time.Second, attempts: 40, env: crashEnv(0.04)})
	chaos(t, e, 750*time.Millisecond, func() *proc { return e.botcores[0] })
}

// chaos runs example turns while it kills a victim every pause to four times
// that, and checks what became of each.
func chaos(t *testing.T, e *env, pause time.Duration, victim func() *proc) {
	rounds := 30
	if v, err := strconv.Atoi(os.Getenv("BOTCORE_TEST_CHAOS_ROUNDS")); err == nil && v > 0 {
		rounds = v
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rounds)*20*time.Second+2*time.Minute)
	defer cancel()

	// The killer.
	var kills atomic.Int64
	stop := make(chan struct{})
	var killer sync.WaitGroup
	killer.Add(1)
	go func() {
		defer killer.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(pause + rand.N(3*pause)):
			}
			victim().kill()
			kills.Add(1)
		}
	}()

	type outcome struct {
		order  string
		status string
		stats  orderStats
		err    error
	}
	results := make(chan outcome, rounds)
	sem := make(chan struct{}, 6)
	for i := range rounds {
		order := fmt.Sprintf("order-%d", i)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem }()
			status, stats, err := runOrder(ctx, e, e.client(i), order)
			results <- outcome{order, status, stats, err}
		}()
	}
	counts := map[string]int{}
	var total orderStats
	for range rounds {
		r := <-results
		if r.err != nil {
			t.Errorf("%s: %v", r.order, r.err)
			continue
		}
		counts[r.status]++
		total.unknown += r.stats.unknown
		total.retried += r.stats.retried
		total.takeovers += r.stats.takeovers
		charges := e.svc.Charges(r.order)
		switch {
		case charges > 1:
			t.Errorf("%s: charged %d times", r.order, charges)
		case r.status == "done" && charges != 1:
			t.Errorf("%s: done with %d charges", r.order, charges)
		}
	}
	close(stop)
	killer.Wait()
	restarts := 0
	for _, p := range append(append([]*proc{}, e.runners...), e.botcores...) {
		p.mu.Lock()
		restarts += p.starts - 1
		p.mu.Unlock()
	}
	t.Logf("%d turns: %v; %d kills by the test, %d process restarts in all; "+
		"%d turns taken over after a lost runner, %d steps rerun, %d payments with an unknown outcome; %d model calls",
		rounds, counts, kills.Load(), restarts, total.takeovers, total.retried, total.unknown, e.svc.ModelCalls())
	if counts["done"] == 0 {
		t.Errorf("no turn finished")
	}
}

// runOrder drives one example turn from the client's side: create,
// submit, approve when asked, wait for the end, then check what the log
// promises.
func runOrder(ctx context.Context, e *env, c *client.Client, order string) (string, orderStats, error) {
	status, stats, err := runOrderChecked(ctx, c, order)
	return status, stats, err
}

// orderStats counts what the kills did to one order's turn.
type orderStats struct {
	takeovers int // claims after a lost runner
	retried   int // steps that ran again
	unknown   int // once steps whose outcome was unknown
}

func runOrderChecked(ctx context.Context, c *client.Client, order string) (string, orderStats, error) {
	var stats orderStats
	status, err := func() (string, error) {
		st, evs, err := driveOrder(ctx, c, order)
		stats.retried = len(ofType(evs, "step.retried"))
		stats.unknown = len(ofType(evs, "step.unknown"))
		for _, ev := range ofType(evs, "turn.started") {
			var d struct{ Attempt int }
			_ = json.Unmarshal(ev.Data, &d)
			if d.Attempt > 1 {
				stats.takeovers++
			}
		}
		return st, err
	}()
	return status, stats, err
}

func driveOrder(ctx context.Context, c *client.Client, order string) (string, []core.Event, error) {
	var evs []core.Event
	th, err := retry(ctx, func() (core.ThreadID, error) {
		return c.Create(ctx, client.NewThread{Scope: core.Scope{"acme", "orders"}, Runtime: "order"})
	})
	if err != nil {
		return "", evs, err
	}
	sub, err := retry(ctx, func() (client.Submitted, error) {
		return c.Submit(ctx, th, client.Input{Text: order, Key: order})
	})
	if err != nil {
		return "", evs, err
	}
	answered := false
	evs, err = waitEnd(ctx, c, th, sub.Turn, func(evs []core.Event) error {
		if answered || len(ofType(evs, "question")) == 0 {
			return nil
		}
		_, err := retry(ctx, func() (client.Answered, error) {
			return c.Answer(ctx, th, sub.Turn, "approve", map[string]bool{"approve": true})
		})
		answered = err == nil
		return err
	})
	if err != nil {
		return "", evs, err
	}
	status, data, n := turnEnd(evs, sub.Turn)
	if n != 1 {
		return "", evs, fmt.Errorf("thread %s: the turn ended %d times", th, n)
	}
	if status != "done" && status != "failed" {
		return "", evs, fmt.Errorf("thread %s: the turn ended as %q", th, status)
	}
	if q := len(ofType(evs, "question")); q != 1 {
		return "", evs, fmt.Errorf("thread %s: %d question events", th, q)
	}
	// A replayed parent finds the same children: two spawn events, two
	// different threads, however many times it ran.
	kids := map[string]bool{}
	spawned := ofType(evs, "child.spawned")
	for _, ev := range spawned {
		var d struct {
			ThreadID string `json:"thread_id"`
		}
		_ = json.Unmarshal(ev.Data, &d)
		kids[d.ThreadID] = true
	}
	if len(spawned) > 2 || len(kids) != len(spawned) {
		return "", evs, fmt.Errorf("thread %s: %d spawn events for %d children", th, len(spawned), len(kids))
	}
	if status == "done" {
		if len(kids) != 2 {
			return "", evs, fmt.Errorf("thread %s: done with %d children", th, len(kids))
		}
		var res struct {
			Charged bool
			Checks  []string
		}
		if err := json.Unmarshal(data["result"], &res); err != nil || !res.Charged || len(res.Checks) != 2 {
			return "", evs, fmt.Errorf("thread %s: done with result %s", th, data["result"])
		}
	}
	// Each child's log is whole too, and each child ended exactly once.
	for kid := range kids {
		kevs, err := readLog(ctx, c, core.ThreadID(kid))
		if err != nil {
			return "", evs, err
		}
		// The parent's end cancels a child that had not ended, and that
		// cancel is settled a moment later.
		for deadline := time.Now().Add(20 * time.Second); len(ofType(kevs, "turn.ended")) == 0 && time.Now().Before(deadline); {
			time.Sleep(100 * time.Millisecond)
			if kevs, err = readLog(ctx, c, core.ThreadID(kid)); err != nil {
				return "", evs, err
			}
		}
		if n := len(ofType(kevs, "turn.ended")); n != 1 {
			return "", evs, fmt.Errorf("child %s of %s: ended %d times", kid, th, n)
		}
	}
	return status, evs, nil
}
