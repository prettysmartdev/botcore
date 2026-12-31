package example_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/testkit"
)

// link is a bad network in front of the bus of one instance. The others connect to
// it, and it passes on what they say to each other: always late, sometimes not for a
// while, and until somebody cuts the connections.
type link struct {
	l    net.Listener
	to   string // where the instance listens
	seed uint64

	mu    sync.Mutex
	conns map[net.Conn]bool
	quiet time.Time // nothing passes before
	made  uint64
	wg    sync.WaitGroup
}

func newLink(t *testing.T, to string, seed uint64) *link {
	t.Helper()
	k := &link{l: must(net.Listen("tcp", "127.0.0.1:0"))(t), to: to, seed: seed, conns: map[net.Conn]bool{}}
	k.wg.Go(func() {
		for {
			in, err := k.l.Accept()
			if err != nil {
				return
			}
			k.wg.Go(func() { k.join(in) })
		}
	})
	t.Cleanup(func() {
		_ = k.l.Close()
		k.stall(0)
		// One that is being made isn't among them yet.
		for done := k.closed(); !done(); {
			k.cut()
			time.Sleep(10 * time.Millisecond)
		}
	})
	return k
}

// closed returns a function that says whether nothing runs any more.
func (k *link) closed() func() bool {
	done := make(chan struct{})
	go func() { k.wg.Wait(); close(done) }()
	return func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}
}

// join connects in with the instance until one of them or a cut ends it.
func (k *link) join(in net.Conn) {
	defer in.Close()
	out, err := net.DialTimeout("tcp", k.to, time.Second)
	if err != nil {
		return // the instance is down
	}
	defer out.Close()
	k.mu.Lock()
	k.conns[in] = true
	k.made += 2
	n := k.made
	k.mu.Unlock()
	defer func() {
		k.mu.Lock()
		delete(k.conns, in)
		k.mu.Unlock()
	}()
	var wg sync.WaitGroup
	for i, ends := range [][2]net.Conn{{in, out}, {out, in}} {
		wg.Go(func() {
			defer in.Close()
			defer out.Close()
			k.pass(ends[0], ends[1], rand.New(rand.NewPCG(k.seed, n+uint64(i))))
		})
	}
	wg.Wait()
}

func (k *link) pass(from, to net.Conn, rnd *rand.Rand) {
	buf := make([]byte, 32<<10)
	for {
		n, err := from.Read(buf)
		if err != nil {
			return
		}
		most := 10 * time.Millisecond
		if rnd.IntN(10) == 0 {
			most = 200 * time.Millisecond
		}
		time.Sleep(rnd.N(most))
		for wait := k.wait(); wait > 0; wait = k.wait() {
			time.Sleep(wait)
		}
		if _, err := to.Write(buf[:n]); err != nil {
			return
		}
	}
}

func (k *link) wait() time.Duration {
	k.mu.Lock()
	defer k.mu.Unlock()
	return time.Until(k.quiet)
}

// stall holds back what is on its way, and all that comes, for a while.
func (k *link) stall(d time.Duration) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.quiet = time.Now().Add(d)
}

// cut closes the connections, and returns how many there were. What is on its way
// is lost.
func (k *link) cut() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	for c := range k.conns {
		_ = c.Close()
	}
	return len(k.conns)
}

// attempt is one run of a step.
type attempt struct {
	thread core.ThreadID
	turn   core.TurnID
	step   string
	n      int
}

// words is the text that a run of a step writes. Each word says whose it is.
func (a attempt) words(chunks int) []string {
	var out []string
	for i := range chunks {
		out = append(out, fmt.Sprintf("%s/%s/%s/%d:%d ", a.thread, a.turn, a.step, a.n, i))
	}
	return out
}

// truth is what the runners did. They write it down before botcore hears of it.
type truth struct {
	mu      sync.Mutex
	tenants map[core.ThreadID]string
	roots   map[core.ThreadID]core.ThreadID
	runs    map[attempt]*run
	ended   map[core.TurnID]bool // as any reader saw
}

type run struct {
	at   int    // the instance of its runner
	said string // so far
}

func (tr *truth) thread(id core.ThreadID, tenant string, root core.ThreadID) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.tenants[id], tr.roots[id] = tenant, root
}

func (tr *truth) say(a attempt, at int, word string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	r := tr.runs[a]
	if r == nil {
		r = &run{at: at}
		tr.runs[a] = r
	}
	r.said += word
}

func (tr *truth) end(turn core.TurnID) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.ended[turn] = true
}

func (tr *truth) over(turn core.TurnID) bool {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.ended[turn]
}

// wrong says what is wrong with a piece of text, and returns the instance of the
// runner that wrote it.
func (tr *truth) wrong(a attempt, offset int64, text string) (at int, why string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	r := tr.runs[a]
	if r == nil {
		return 0, "nobody wrote it"
	}
	if end := offset + int64(len(text)); offset < 0 || end > int64(len(r.said)) || r.said[offset:end] != text {
		return r.at, fmt.Sprintf("the runner wrote %q", r.said[min(max(offset, 0), int64(len(r.said))):])
	}
	return r.at, ""
}

// follower is a reader that checks each piece of text when it gets it. Only its own
// goroutine uses the maps.
type follower struct {
	*reader
	t      *testing.T
	truth  *truth
	at     int           // its instance
	tenant string        // whose threads it follows, or
	root   core.ThreadID // the tree, or
	thread core.ThreadID // the thread

	attempts map[attempt]int // the newest of each step, by its attempt 0
	written  map[attempt]bool
	over     map[core.TurnID]bool
	mistakes int
	far      int // pieces that came early from a runner at another instance
	retried  int
}

func (f *follower) wants(th core.ThreadID) bool {
	f.truth.mu.Lock()
	defer f.truth.mu.Unlock()
	switch {
	case f.thread != "":
		return th == f.thread
	case f.root != "":
		return f.truth.roots[th] == f.root
	}
	return f.truth.tenants[th] == f.tenant
}

func (f *follower) mistake(format string, args ...any) {
	if f.mistakes++; f.mistakes <= 10 {
		f.t.Errorf("%s %s: %s", time.Now().Format("15:04:05.000"), f.name, fmt.Sprintf(format, args...))
	}
}

func (f *follower) follow(ctx context.Context, sub *client.Subscription) {
	defer close(f.done)
	for u, err := range sub.Updates(ctx) {
		f.take(u, err)
		switch {
		case err != nil:
		case u.Text != nil:
			f.early(*u.Text)
		case u.Event != nil:
			f.stored(*u.Event)
		}
	}
}

func (f *follower) early(p client.EarlyText) {
	step := attempt{p.Thread, p.Turn, p.StepKey, 0}
	run := step
	run.n = p.Attempt
	what := fmt.Sprintf("the early text %q at %d of %+v", p.Text, p.Offset, run)
	if !f.wants(p.Thread) {
		f.mistake("%s is of a thread that it doesn't follow", what)
	}
	if f.over[p.Turn] {
		f.mistake("%s came after the end of the turn", what)
	}
	if f.written[step] {
		f.mistake("%s came after the end of the step", what)
	}
	if p.Attempt < f.attempts[step] {
		f.mistake("%s came after attempt %d", what, f.attempts[step])
	}
	at, why := f.truth.wrong(run, p.Offset, p.Text)
	if why != "" {
		f.mistake("%s has wrong words: %s", what, why)
	}
	f.attempts[step] = max(f.attempts[step], p.Attempt)
	if at != f.at {
		f.mu.Lock()
		f.far++
		f.mu.Unlock()
	}
}

func (f *follower) stored(ev core.Event) {
	step := attempt{ev.Thread, ev.Turn, ev.StepKey, 0}
	run := step
	switch ev.Type {
	case "step.text", "step.retried":
		var d struct {
			Attempt int
			Offset  int64
			Text    string
		}
		if err := json.Unmarshal(ev.Data, &d); err != nil {
			f.mistake("%s: %v", ev.Type, err)
			return
		}
		run.n = d.Attempt
		f.attempts[step] = max(f.attempts[step], d.Attempt)
		if ev.Type == "step.retried" {
			f.retried++
		} else if _, why := f.truth.wrong(run, d.Offset, d.Text); why != "" {
			f.mistake("the stored text %q at %d of %+v has wrong words: %s", d.Text, d.Offset, run, why)
		}
	case "wrote": // stored with the end of its step
		f.written[step] = true
		run.n = max(f.attempts[step], 1)
		f.mu.Lock()
		got := f.text[string(ev.Turn)+"/"+ev.StepKey]
		f.mu.Unlock()
		if want := strings.Join(run.words(linkChunks), ""); got != want {
			f.mistake("the text of %+v is %q; want %q", run, got, want)
		}
	case "turn.ended":
		f.over[ev.Turn] = true
		if status, _, _ := turnEnd([]core.Event{ev}, ev.Turn); status != "done" {
			f.mistake("turn %s of thread %s ended as %s: %s", ev.Turn, ev.Thread, status, ev.Data)
		}
		f.truth.end(ev.Turn)
	}
}

const (
	linkSteps  = 3
	linkChunks = 20
)

// teller is a runtime at an instance whose turns write text that says whose it is.
// In a thread that is a family, each turn also has a child that does.
func (tr *truth) teller(at int) scripted {
	return scripted{name: "teller", run: func(ctx context.Context, th runtime.Thread, tn runtime.Turn) error {
		root := th.ID
		if r, ok := th.Refs["root"]; ok {
			root = core.ThreadID(r.Value)
		}
		tr.thread(th.ID, th.Scope[0], root)
		for i := range linkSteps {
			key := fmt.Sprintf("s%d", i)
			if _, err := tn.Step(ctx, key, runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
				a := attempt{th.ID, tn.ID(), key, s.Attempt()}
				for _, word := range a.words(linkChunks) {
					tr.say(a, at, word)
					s.Text(word)
					select {
					case <-ctx.Done():
						return nil, context.Cause(ctx)
					case <-time.After(50 * time.Millisecond):
					}
				}
				s.Emit("wrote", "", i)
				return i, nil
			}); err != nil {
				return err
			}
			if i > 0 || root != th.ID || th.Scope[1] != "family" {
				continue
			}
			child, err := tn.Spawn(ctx, "child", runtime.Child{Runtime: "teller", Input: "go", Refs: map[string]string{"root": string(root)}})
			if err != nil {
				return err
			}
			if _, err := tn.Join(ctx, child); err != nil {
				return err
			}
		}
		return nil
	}}
}

// TestFailureBusLinks has three instances whose connections for the bus "nats" are
// slow, stand still and break, and which are killed and paused, all at random, while
// turns run at each. The readers at each instance get every stored event, in order,
// and all turns end. No early text is of a thread that its reader doesn't follow, comes
// after the end of its step, is of an older attempt than what came before, or has
// other words than the runner wrote there.
//
// BOTCORE_TEST_SEED makes the same choices as the run that logged it. What they
// meet depends on the time that everything takes.
func TestFailureBusLinks(t *testing.T) {
	if os.Getenv("BOTCORE_TEST_DATABASE_URL") == "" {
		t.Skip("several instances need Postgres")
	}
	const instances, chaos = 3, 35 * time.Second
	seed := rand.Uint64()
	if v := os.Getenv("BOTCORE_TEST_SEED"); v != "" {
		seed = must(strconv.ParseUint(v, 10, 64))(t)
	}
	t.Logf("BOTCORE_TEST_SEED=%d", seed)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()

	var links []*link
	var env [][]string
	for i := range instances {
		at := testkit.Reserve(t).String()
		if strings.HasSuffix(at, ":0") {
			t.Skip("this system reserves no port for the bus of an instance")
		}
		k := newLink(t, at, seed+uint64(i))
		links = append(links, k)
		env = append(env, []string{"BOTCORE_BUS=nats", "BOTCORE_BUS_LISTEN=" + at, "BOTCORE_BUS_ADVERTISE=" + k.l.Addr().String()})
	}
	// The lease is shorter than some pauses, so that turns also go on elsewhere. No
	// turn may fail because that happens to it often.
	e := newEnv(t, envOptions{instances: instances, leaseTTL: 3 * time.Second, attempts: 100, each: env})
	tr := &truth{tenants: map[core.ThreadID]string{}, roots: map[core.ThreadID]core.ThreadID{}, runs: map[attempt]*run{}, ended: map[core.TurnID]bool{}}
	for i := range instances {
		e.local(i, fmt.Sprintf("r%d", i), nil, 16, tr.teller(i))
	}

	var followers []*follower
	follow := func(at int, what string, sel client.Selector, from client.From, f follower) {
		rctx, stop := context.WithCancel(context.Background())
		f.reader = &reader{name: fmt.Sprintf("the reader of %s at instance %d", what, at), stop: stop, done: make(chan struct{}),
			events: map[core.ThreadID][]core.Event{}, text: map[string]string{}}
		f.t, f.truth, f.at = t, tr, at
		f.attempts, f.written, f.over = map[attempt]int{}, map[attempt]bool{}, map[core.TurnID]bool{}
		followers = append(followers, &f)
		go f.follow(rctx, e.client(at).Subscribe(sel, from))
		t.Cleanup(func() { stop(); <-f.done })
	}
	tenants := []string{"acme", "globex"}
	for i := range instances {
		for _, tenant := range tenants {
			follow(i, "tenant "+tenant, client.Under(tenant), client.Now(), follower{tenant: tenant})
		}
	}
	for _, f := range followers {
		testkit.Until(ctx, t, f.name, f.isLive)
	}
	var roots []core.ThreadID
	for _, tenant := range tenants {
		for _, name := range []string{"family", "1", "2", "3"} {
			th := threadUnder(ctx, t, e.client(0), "teller", tenant, name)
			tr.thread(th, tenant, th)
			roots = append(roots, th)
			for i := range instances {
				switch name {
				case "family":
					follow(i, "tree "+string(th), client.Tree(th), client.Beginning(), follower{root: th})
					follow(i, "thread "+string(th), client.Thread(th), client.Beginning(), follower{thread: th})
				case "1":
					follow(i, "thread "+string(th), client.Thread(th), client.Beginning(), follower{thread: th})
				}
			}
		}
	}
	for _, f := range followers {
		testkit.Until(ctx, t, f.name, f.isLive)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	end := sync.OnceFunc(func() { close(stop); wg.Wait() })
	defer end()
	defer cancel() // for the turns that are waited for, if the test fails
	var mu sync.Mutex
	var kills, pauses, stalls, cuts int
	var did []string // for a run that fails
	note := func(n *int, format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		*n++
		did = append(did, time.Now().Format("15:04:05.000 ")+fmt.Sprintf(format, args...))
	}
	// Each kind of trouble has its own choices, so they don't depend on the others.
	kinds := uint64(0)
	again := func(least, most time.Duration, do func(rnd *rand.Rand, instance int)) {
		kinds++
		rnd := rand.New(rand.NewPCG(seed, kinds<<32))
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(least + rnd.N(most-least)):
				}
				do(rnd, rnd.IntN(instances))
			}
		})
	}
	again(2500*time.Millisecond, 4500*time.Millisecond, func(_ *rand.Rand, i int) {
		e.botcores[i].kill()
		note(&kills, "killed instance %d", i)
	})
	again(time.Second, 2500*time.Millisecond, func(rnd *rand.Rand, i int) {
		d := 300*time.Millisecond + rnd.N(4700*time.Millisecond)
		p := e.botcores[i].process()
		p.Signal(syscall.SIGSTOP)
		note(&pauses, "paused instance %d for %v", i, d)
		// It can be killed meanwhile, and the next one isn't paused.
		p.Wait(d)
		p.Signal(syscall.SIGCONT)
	})
	again(1500*time.Millisecond, 4*time.Second, func(rnd *rand.Rand, i int) {
		d := 200*time.Millisecond + rnd.N(2800*time.Millisecond)
		links[i].stall(d)
		note(&stalls, "stalled the link of instance %d for %v", i, d)
	})
	again(800*time.Millisecond, 2*time.Second, func(_ *rand.Rand, i int) {
		if n := links[i].cut(); n > 0 {
			note(&cuts, "cut %d connections to instance %d", n, i)
		}
	})
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("what happened:\n%s", strings.Join(did, "\n"))
		}
	})

	// Each thread has one turn after the other for as long as that goes on.
	var turns int
	var submitters sync.WaitGroup
	began := time.Now()
	for i, th := range roots {
		submitters.Go(func() {
			for n := 0; time.Since(began) < chaos; n++ {
				c := e.client(i + n)
				sent, err := retry(ctx, func() (client.Submitted, error) {
					return c.Submit(ctx, th, client.Input{Text: "go", Key: fmt.Sprint(n)})
				})
				if err != nil {
					t.Errorf("thread %s: turn %d: %v", th, n, err)
					return
				}
				mu.Lock()
				turns++
				mu.Unlock()
				if !testkit.Poll(ctx, func() bool { return tr.over(sent.Turn) }) {
					t.Errorf("thread %s: no reader saw the end of turn %s", th, sent.Turn)
					return
				}
			}
		})
	}
	testkit.Poll(ctx, func() bool { return time.Since(began) >= chaos })
	end()
	submitters.Wait()
	if t.Failed() {
		return // the readers would wait for what doesn't come
	}

	// All children are known now: the turn of a parent ends after that of its child.
	var threads []core.ThreadID
	tr.mu.Lock()
	for th, root := range tr.roots {
		threads = append(threads, th)
		if th != root {
			turns++
		}
	}
	tr.mu.Unlock()
	c := e.client(0)
	its := map[*follower][]core.ThreadID{}
	var early, far [instances]int
	var retried int
	for _, f := range followers {
		want := 0
		for _, th := range threads {
			if f.wants(th) {
				its[f] = append(its[f], th)
				want += len(ofType(must(readLog(ctx, c, th))(t), "turn.ended"))
			}
		}
		testkit.Until(ctx, t, "the end of all turns at "+f.name, func() bool { return f.ended() >= want })
	}
	time.Sleep(time.Second) // for text that is late
	ended := 0
	for _, f := range followers {
		f.stop()
		<-f.done
		f.check(ctx, t, c, its[f], 0)
		for th := range f.events {
			if !f.wants(th) {
				t.Errorf("%s has events of thread %s", f.name, th)
			}
		}
		if f.reloads > 0 {
			t.Errorf("%s was told to read everything again", f.name)
		}
		if f.mistakes > 10 {
			t.Errorf("%s: %d mistakes in all", f.name, f.mistakes)
		}
		early[f.at] += f.reader.early
		far[f.at] += f.far
		if f.tenant != "" && f.at == 0 {
			ended += f.ended()
			retried += f.retried
		}
	}
	if ended != turns {
		t.Errorf("%d turns ended; want %d", ended, turns)
	}
	t.Logf("%d turns in %v, %d steps begun again; %d kills, %d pauses, %d cuts, %d stalls; early pieces at each instance: %v, of them from runners at another: %v",
		turns, time.Since(began).Round(time.Millisecond), retried, kills, pauses, cuts, stalls, early, far)
	if kills < 5 || pauses < 5 || cuts < 5 || stalls < 5 || retried == 0 {
		t.Error("too little went wrong for this test to say anything")
	}
	for i, n := range far {
		if n == 0 {
			t.Errorf("no early text of other instances came to instance %d", i)
		}
	}
}
