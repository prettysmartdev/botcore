package conformance

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/testkit"
)

// balancer passes connections on to the instances that are ready, in turn, as a
// Service of Kubernetes does. It knows nothing of what is in them. It looks every
// 100 ms who is ready, and doesn't touch a connection that is there.
type balancer struct {
	url   string
	all   []*deployment
	ready []atomic.Bool
	next  atomic.Int64
	taken []atomic.Int64 // connections that each has got
}

func balance(t *testing.T, all ...*deployment) *balancer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := &balancer{url: "http://" + ln.Addr().String(), all: all, ready: make([]atomic.Bool, len(all)), taken: make([]atomic.Int64, len(all))}
	over := make(chan struct{})
	var wg sync.WaitGroup
	t.Cleanup(func() {
		close(over)
		_ = ln.Close()
		wg.Wait()
	})
	probe := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	for i, d := range all {
		wg.Go(func() {
			for {
				res, err := probe.Get(d.url + "/readyz")
				if err == nil {
					_ = res.Body.Close()
				}
				b.ready[i].Store(err == nil && res.StatusCode == http.StatusOK)
				select {
				case <-over:
					return
				case <-time.After(100 * time.Millisecond):
				}
			}
		})
	}
	wg.Go(func() {
		for {
			from, err := ln.Accept()
			if err != nil {
				return
			}
			go b.pass(from.(*net.TCPConn))
		}
	})
	return b
}

// pass gives a connection to the next instance that is ready.
func (b *balancer) pass(from *net.TCPConn) {
	defer from.Close()
	n := int(b.next.Add(1))
	for i := range b.all {
		i = (n + i) % len(b.all)
		if !b.ready[i].Load() {
			continue
		}
		c, err := net.Dial("tcp", strings.TrimPrefix(b.all[i].url, "http://"))
		if err != nil {
			return // a Service doesn't try another one either
		}
		b.taken[i].Add(1)
		to := c.(*net.TCPConn)
		defer to.Close()
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = io.Copy(from, to)
			_ = from.CloseWrite()
		}()
		_, _ = io.Copy(to, from)
		_ = to.CloseWrite()
		<-done
		return
	}
}

// awaitReady waits until connections go to an instance.
func (b *balancer) awaitReady(t *testing.T, i int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	testkit.Until(ctx, t, fmt.Sprintf("instance %d to be ready", i), b.ready[i].Load)
}

// twin is another instance on the database of d, at an address of its own.
func (d *deployment) twin(t *testing.T) *deployment {
	t.Helper()
	b := &deployment{t: t, programs: d.programs, token: d.token, lease: d.lease, attempts: d.attempts, database: d.database, db: d.db,
		log: filepath.Join(t.TempDir(), "botcore.log"), env: d.env, telemetry: d.telemetry}
	var err error
	if b.Botcore, err = testkit.Serve(t, testkit.Reserve(t), b.log, b.command); err != nil {
		t.Fatal(err)
	}
	b.url = b.URL()
	return b
}

// Two instances serve one database behind a load balancer. They are replaced one
// after the other by another build, and back, while clients submit, turns run and
// stream text, readers follow and questions wait. No turn fails or runs twice, also
// of a runtime that can't replay, and no reader misses an event or gets one twice.
//
// The other build has the same source and says another version. So this shows that
// nothing in botcore needs both to be the same build. It can't show that of two
// builds whose code differs.
func TestConformanceRollingRestart(t *testing.T) {
	t.Parallel()
	needsRowLocks(t) // the same databases let two instances serve them
	newer := filepath.Join(t.TempDir(), "botcore-newer")
	build(t)
	if err := command("../server", "go", "build", "-ldflags", "-X main.version=v99.0.0", "-o", newer, "./cmd/botcore"); err != nil {
		t.Fatal(err)
	}
	eachClient(t, func(t *testing.T, s sdk) {
		// The lease is longer than the test: nothing is mended by one that runs out.
		first := deploy(t, settings{env: []string{"BOTCORE_DRAIN_DELAY=500ms"}})
		older := first.programs.botcore
		second := first.twin(t)
		b := balance(t, first, second)
		b.awaitReady(t, 0)
		b.awaitReady(t, 1)
		// What a world takes for botcore is the balancer.
		front := &deployment{Botcore: first.Botcore, t: t, programs: first.programs, url: b.url, token: first.token, lease: first.lease, attempts: first.attempts,
			database: first.database, db: first.db, log: first.log, env: first.env, telemetry: first.telemetry}
		w := front.world(t)
		w.limit(4 * time.Minute)

		replays := scripted
		replays.Name = "replays"
		both := options{runtimes: []runtimeSpec{bare, replays}, slots: 20}
		runners := []*runner{w.start(s, "a", both), w.start(s, "b", both)}
		c := w.client(s, "c", clientOptions{})
		login := grant{Scope: []string{"acme", "eng"}, Verbs: []string{"read"}}

		type sent struct {
			th        *thread
			turn, key string
		}
		var turns []sent
		var threads []*thread
		browsers := map[*thread]*eventStream{}
		for i := range 6 {
			th := w.thread(fmt.Sprintf("t%d", i), []string{"script", "replays"}[i%2])
			threads = append(threads, th)
			c.follow(th.name, nil, op{"selector": op{"thread": th.id}, "start": "beginning"})
			browsers[th] = c.listen(login, "thread="+th.id+"&start=beginning", "")
		}
		submit := func(th *thread, key string, ops ...op) string {
			t.Helper()
			got := read[submitted](t, c.do("submit", op{"thread": th.id, "key": key, "text": w.script(ops...)}))
			return got.Turn
		}
		waits := w.thread("waits", "replays")
		c.follow(waits.name, nil, op{"selector": op{"thread": waits.id}, "start": "beginning"})
		asked := submit(waits, "asks", ask("q"), work("answered"))
		waits.await(asked, "turn.parked", 1)
		// This one goes on through all of it.
		long := w.thread("long", "script")
		c.follow(long.name, nil, op{"selector": op{"thread": long.id}, "start": "beginning"})
		throughout := submit(long, "long", work("begins"), slow("held", "held", 60), work("ends"))
		w.awaitRun(throughout, "begins", 1)

		more := func() {
			// Each turn's steps have names of their own, by which the readers know them.
			n := len(turns)
			th, key := threads[n%len(threads)], fmt.Sprintf("k%d", n)
			turns = append(turns, sent{th, submit(th, key, slow("talk "+key, "", 10), op{"op": "step", "key": key, "effect": "once"}), key})
			time.Sleep(20 * time.Millisecond)
		}
		for round, one := range []struct {
			d       *deployment
			at      int
			program string
		}{{first, 0, newer}, {second, 1, newer}, {first, 0, older}, {second, 1, older}} {
			streams := runners[0].streams() + runners[1].streams()
			one.d.programs.botcore = one.program // from the next start on
			taken := b.taken[one.at].Load()
			done := make(chan struct{})
			go func() {
				defer close(done)
				one.d.restart(true)
			}()
			for restarting := true; restarting; {
				more()
				select {
				case <-done:
					restarting = false
				default:
				}
			}
			b.awaitReady(t, one.at)
			w.until("the new instance to get connections", func() bool {
				more()
				direct.CloseIdleConnections() // so that there are new ones
				return b.taken[one.at].Load() > taken
			})
			t.Logf("round %d: %d turns so far, %d work streams before and %d after", round, len(turns), streams, runners[0].streams()+runners[1].streams())
		}
		if n := runners[0].streams() + runners[1].streams(); n < 4 {
			t.Errorf("the runners opened %d work streams; the restarts have not touched them", n)
		}

		w.open("held")
		long.wantOnce(throughout, "ends")
		if !waits.answer(asked, "q", `"yes"`) {
			t.Error("the answer was not accepted")
		}
		waits.end(asked, "done")
		if n := len(w.runs(asked, "answered")); n != 1 {
			t.Errorf("the turn with the question went on %d times, want once", n)
		}
		for _, one := range turns {
			one.th.wantOnce(one.turn, one.key)
		}
		for _, th := range append(slices.Clone(threads), waits, long) {
			n := len(th.events())
			w.until("the reader of "+th.name+" to have all events", func() bool {
				count := 0
				for _, f := range c.said(th.name) {
					if f.Update != nil && f.Update.Type == "event" {
						count++
					}
				}
				return count >= n
			})
			got := w.seen("the subscription of " + th.name)
			got.updates(c.said(th.name))
			if len(got.seqs) != n || got.seqs[0] != 1 {
				t.Errorf("the reader of %s got %d events, and the log has %d", th.name, len(got.seqs), n)
			}
			if browser := browsers[th]; browser != nil {
				w.until("the browser of "+th.name+" to have all events", func() bool {
					all, ended := browser.events()
					if ended {
						t.Fatalf("the browser's stream of %s has ended", th.name)
					}
					count := 0
					for _, e := range all {
						if e.name == "event" || e.name == "void" {
							count++
						}
					}
					return count >= n
				})
				all, _ := browser.events()
				got = w.seen("the browser of " + th.name)
				got.stream(all)
				if len(got.seqs) != n {
					t.Errorf("the browser of %s got %d events, and the log has %d", th.name, len(got.seqs), n)
				}
			}
		}
		c.stop()
		for _, r := range runners {
			r.terminate()
		}
	})
}
