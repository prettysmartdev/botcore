package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/e2e/report"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// load submits turns on many threads, follows the whole tenant with several readers, and
// writes down what the runners say that they do.
type load struct {
	url, tenant, tokenFile string

	mu      sync.Mutex
	token   string
	renewed chan struct{} // closed when there is another token
	began   time.Time
	threads map[core.ThreadID]string // the runtime of each
	turns   map[core.TurnID]*turn
	calls   []time.Duration         // of each submit
	noted   map[core.ThreadID]int64 // up to where progress has seen the logs
	ran     map[core.TurnID]map[string]*ran
	rep     report.Report // the counters; the rest is worked out when somebody asks
	readers []*reader
	busy    bool // while turns are submitted

	stopping chan struct{}
	users    sync.WaitGroup
}

type turn struct {
	runtime          string
	submitted, ended time.Time
	accepted         bool
	status           string
	why              string
	starts           int
}

type ran struct {
	once bool
	runs map[string]bool
}

func runLoad(ctx context.Context) error {
	l := &load{
		url: os.Getenv("BOTCORE_URL"), tenant: os.Getenv("E2E_TENANT"), tokenFile: os.Getenv("E2E_TOKEN_FILE"),
		renewed: make(chan struct{}), began: time.Now(),
		threads: map[core.ThreadID]string{}, turns: map[core.TurnID]*turn{}, ran: map[core.TurnID]map[string]*ran{},
		noted: map[core.ThreadID]int64{},
	}
	if err := l.readToken(); err != nil {
		return err
	}
	go func() {
		for range time.Tick(time.Second) {
			if err := l.readToken(); err != nil {
				fmt.Fprintln(os.Stderr, "agents: the token can't be read:", err)
			}
		}
	}()
	readers, err := number("E2E_READERS")
	if err != nil {
		return err
	}
	for range readers {
		r := &reader{l: l, logs: map[core.ThreadID]*logged{}}
		l.readers = append(l.readers, r)
		go r.run(ctx)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /ran", l.work)
	mux.HandleFunc("POST /start", func(w http.ResponseWriter, r *http.Request) { l.answer(w, l.start(ctx, r.URL.Query())) })
	mux.HandleFunc("POST /stop", func(w http.ResponseWriter, r *http.Request) { l.answer(w, l.stop(ctx, r.URL.Query())) })
	mux.HandleFunc("POST /stats", func(w http.ResponseWriter, r *http.Request) { l.answer(w, nil) })
	srv := &http.Server{Addr: fmt.Sprintf(":%d", report.Port), Handler: mux}
	go func() {
		<-ctx.Done()
		srv.Close()
	}()
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (l *load) answer(w http.ResponseWriter, err error) {
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := json.NewEncoder(w).Encode(l.report()); err != nil {
		fmt.Fprintln(os.Stderr, "agents:", err)
	}
}

// readToken looks at the file of the Secret, whose content the kubelet changes when the
// token is rotated.
func (l *load) readToken() error {
	b, err := os.ReadFile(l.tokenFile)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if token := string(b); token != l.token {
		l.token = token
		close(l.renewed)
		l.renewed = make(chan struct{})
	}
	return nil
}

// client makes a client with connections of its own, as another app would have. The
// channel is closed when the token is no longer the one in the file.
func (l *load) client() (*client.Client, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return client.New(client.Config{URL: l.url, Token: l.token}), l.renewed
}

func (l *load) failed(call string, began time.Time, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.rep.Errors++
	if len(l.rep.Failures) < 100 {
		l.rep.Failures = append(l.rep.Failures, report.Failure{At: time.Now(), Call: call, Text: err.Error(), Took: time.Since(began).Milliseconds()})
	}
}

// wrong writes down what must not be. The caller has the lock.
func (l *load) wrong(format string, args ...any) {
	if len(l.rep.Wrong) < 50 {
		l.rep.Wrong = append(l.rep.Wrong, fmt.Sprintf(format, args...))
	}
}

// work is the ledger: a runner says here what it is about to do.
func (l *load) work(w http.ResponseWriter, r *http.Request) {
	var in report.Ran
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	steps := l.ran[core.TurnID(in.Turn)]
	if steps == nil {
		steps = map[string]*ran{}
		l.ran[core.TurnID(in.Turn)] = steps
	}
	if steps[in.Step] == nil {
		steps[in.Step] = &ran{once: in.Once, runs: map[string]bool{}}
	}
	steps[in.Step].runs[in.Run] = true
}

// start begins to submit turns on new threads: steady, fragile, typed and long say on how many
// of each runtime, pause how long a user waits after each submit, and ms and longms how long a
// turn takes. A thread has at most three turns waiting.
func (l *load) start(ctx context.Context, q url.Values) error {
	num := func(name string, def int) int {
		if n, err := strconv.Atoi(q.Get(name)); err == nil {
			return n
		}
		return def
	}
	l.mu.Lock()
	if l.busy {
		l.mu.Unlock()
		return errors.New("the load runs already")
	}
	l.busy, l.stopping = true, make(chan struct{})
	for _, r := range l.readers {
		r.lastly = time.Now()
	}
	l.mu.Unlock()

	pause := time.Duration(num("pause", 300)) * time.Millisecond
	type user struct {
		c  *client.Client
		th core.ThreadID
	}
	for _, kind := range []struct {
		runtime             string
		threads, ms, queued int
	}{
		{report.Steady, num("steady", 10), num("ms", 400), 3},
		{report.Fragile, num("fragile", 4), num("ms", 400), 3},
		{report.Typed, num("typed", 0), num("ms", 400), 3},
		{report.Long, num("long", 0), num("longms", 45000), 1},
	} {
		for range kind.threads {
			c, _ := l.client()
			th, err := c.Create(ctx, client.NewThread{Scope: core.Scope{l.tenant, "load"}, Runtime: kind.runtime})
			if err != nil {
				return fmt.Errorf("create a thread: %w", err)
			}
			l.mu.Lock()
			l.threads[th] = kind.runtime
			l.mu.Unlock()
			l.users.Add(1)
			go func() {
				defer l.users.Done()
				l.use(ctx, th, kind.runtime, kind.ms, kind.queued, pause)
			}()
		}
	}
	return nil
}

// use submits turns to one thread until the load stops.
func (l *load) use(ctx context.Context, th core.ThreadID, runtime string, ms, queued int, pause time.Duration) {
	c, renewed := l.client()
	var mine []core.TurnID
	for n := 0; ; {
		select {
		case <-ctx.Done():
			return
		case <-l.stopping:
			return
		case <-renewed:
			c, renewed = l.client()
		case <-time.After(pause/2 + rand.N(pause+1)):
		}
		l.mu.Lock()
		mine = slices.DeleteFunc(mine, func(id core.TurnID) bool { return l.turns[id].status != "" })
		l.mu.Unlock()
		if len(mine) >= queued {
			continue
		}
		n++
		input, err := json.Marshal(report.Work{Ms: ms/2 + rand.IntN(ms+1)})
		if err != nil {
			panic(err)
		}
		// The same input again and again until it is in, as an app does that must not lose
		// what its user said. The key makes that safe.
		first := time.Now()
		for {
			began := time.Now()
			s, err := c.Submit(ctx, th, client.Input{Text: string(input), Key: strconv.Itoa(n)})
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				l.mu.Lock()
				t := l.turn(s.Turn)
				t.runtime, t.submitted, t.accepted = runtime, first, true
				l.calls = append(l.calls, time.Since(began))
				l.rep.Submitted++
				l.mu.Unlock()
				mine = append(mine, s.Turn)
				break
			}
			l.failed("submit", began, err)
			time.Sleep(200 * time.Millisecond)
			c, renewed = l.client()
		}
	}
}

// turn is what is known of a turn. A reader can see it before its submit has returned.
// The caller has the lock.
func (l *load) turn(id core.TurnID) *turn {
	t := l.turns[id]
	if t == nil {
		t = &turn{}
		l.turns[id] = t
	}
	return t
}

// stop ends the submits, waits until every turn has ended and every reader has seen all,
// and then checks everything. wait is how long that may take, in seconds.
func (l *load) stop(ctx context.Context, q url.Values) error {
	l.mu.Lock()
	if !l.busy {
		l.mu.Unlock()
		return errors.New("the load doesn't run")
	}
	close(l.stopping)
	l.mu.Unlock()
	seconds, err := strconv.Atoi(q.Get("wait"))
	if err != nil {
		seconds = 120
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(seconds)*time.Second)
	defer cancel()

	idle := make(chan struct{})
	go func() { l.users.Wait(); close(idle) }()
	select {
	case <-idle:
	case <-ctx.Done():
		return errors.New("some submits are still not accepted")
	}
	l.mu.Lock()
	for _, r := range l.readers { // for one that is silent until now
		l.rep.MaxSilence = max(l.rep.MaxSilence, time.Since(r.lastly).Milliseconds())
	}
	l.busy = false
	l.mu.Unlock()

	var logs map[core.ThreadID]*logged
	for {
		open := l.open()
		if open == 0 {
			if logs, err = l.readLogs(ctx); err == nil && l.behind(logs) == 0 {
				break
			}
		}
		select {
		case <-ctx.Done():
			l.mu.Lock()
			l.wrong("after %d seconds, %d turns had not ended and readers were behind on %d logs (%v)", seconds, open, l.behindLocked(logs), err)
			l.mu.Unlock()
			return nil
		case <-time.After(500 * time.Millisecond):
		}
	}
	l.check(logs)
	return nil
}

func (l *load) open() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, t := range l.turns {
		if t.status == "" {
			n++
		}
	}
	return n
}

func (l *load) behind(logs map[core.ThreadID]*logged) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.behindLocked(logs)
}

func (l *load) behindLocked(logs map[core.ThreadID]*logged) int {
	n := 0
	for th, log := range logs {
		for _, r := range l.readers {
			if seen := r.logs[th]; seen == nil || seen.seq < log.seq {
				n++
			}
		}
	}
	return n
}

// readLogs reads the log of every thread of the tenant, page by page.
func (l *load) readLogs(ctx context.Context) (map[core.ThreadID]*logged, error) {
	c, _ := l.client()
	logs := map[core.ThreadID]*logged{}
	for th, err := range c.AllThreads(ctx, client.ThreadFilter{Under: core.Scope{l.tenant}}) {
		if err != nil {
			return nil, fmt.Errorf("list the threads: %w", err)
		}
		log := &logged{ended: map[core.TurnID]int{}}
		for {
			page, err := c.Events(ctx, th.ID, log.seq, 1000)
			if err != nil {
				return nil, fmt.Errorf("read a log: %w", err)
			}
			for _, e := range page.Events {
				if e.Seq != log.seq+1 {
					return nil, fmt.Errorf("the log of %s has event %d after %d", th.ID, e.Seq, log.seq)
				}
				log.add(e)
				l.mu.Lock()
				l.progress(e)
				l.mu.Unlock()
			}
			if len(page.Events) == 0 || log.seq >= page.LastSeq {
				break
			}
		}
		logs[th.ID] = log
	}
	return logs, nil
}

// check compares what the clients were told, what the readers got, what the runners did
// and what the logs have.
func (l *load) check(logs map[core.ThreadID]*logged) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ends := map[core.TurnID]int{}
	for th, log := range logs {
		for id, n := range log.ended {
			ends[id] += n
		}
		for i, r := range l.readers {
			if seen := r.logs[th]; seen == nil || seen.seq != log.seq || seen.sum != log.sum {
				l.wrong("reader %d has another log of %s than botcore", i, th)
			}
		}
	}
	for th := range l.threads {
		if logs[th] == nil {
			l.wrong("thread %s is gone", th)
		}
	}
	for id, t := range l.turns {
		if !t.accepted {
			l.wrong("turn %s has run, but no submit returned it", id)
		}
		if ends[id] != 1 {
			l.wrong("turn %s ended %d times", id, ends[id])
		}
		if pay := l.ran[id]["pay"]; t.status == "done" && (pay == nil || len(pay.runs) == 0) {
			l.wrong("turn %s is done, but nobody did its work", id)
		}
	}
	for id, steps := range l.ran {
		if t := l.turns[id]; t == nil {
			l.wrong("a runner has run turn %s, which nobody submitted", id)
		}
		for key, s := range steps {
			if s.once && len(s.runs) > 1 {
				l.wrong("step %s of turn %s must not be repeated, and was done %d times", key, id, len(s.runs))
			}
		}
	}
}

func (l *load) report() report.Report {
	l.mu.Lock()
	defer l.mu.Unlock()
	rep := l.rep
	rep.Threads, rep.Seconds, rep.Ended = len(l.threads), time.Since(l.began).Seconds(), map[string]int{}
	rep.Failures, rep.Wrong = slices.Clone(rep.Failures), slices.Clone(rep.Wrong)
	var took []time.Duration
	for id, t := range l.turns {
		if t.status != "" {
			rep.Ended[t.status]++
			if t.accepted {
				took = append(took, t.ended.Sub(t.submitted))
			}
		}
		if t.status != "" && t.status != "done" {
			rep.Failed = append(rep.Failed, fmt.Sprintf("%s turn %s is %s: %s", t.runtime, id, t.status, t.why))
		}
		if t.starts > 1 {
			rep.Restarted++
		}
	}
	for _, steps := range l.ran {
		for _, s := range steps {
			if !s.once && len(s.runs) > 1 {
				rep.Repeated++
			}
		}
	}
	rep.TurnP50, rep.TurnP99, rep.TurnMax = percentiles(took)
	rep.SubmitP50, rep.SubmitP99, rep.SubmitMax = percentiles(slices.Clone(l.calls))
	for _, r := range l.readers {
		rep.Events = append(rep.Events, r.events)
	}
	return rep
}

func percentiles(d []time.Duration) (p50, p99, most int64) {
	if len(d) == 0 {
		return 0, 0, 0
	}
	slices.Sort(d)
	return d[len(d)/2].Milliseconds(), d[len(d)*99/100].Milliseconds(), d[len(d)-1].Milliseconds()
}

// logged is the log of a thread as somebody has read it: how far, and a sum over it.
type logged struct {
	seq   int64
	sum   uint64
	ended map[core.TurnID]int
}

func (g *logged) add(e core.Event) {
	h := fnv.New64a()
	fmt.Fprintf(h, "%d %d %s %s %s %s %s", g.sum, e.Seq, e.Turn, e.StepKey, e.Type, e.ID, e.Data)
	g.seq, g.sum = e.Seq, h.Sum64()
	if g.ended != nil && e.Type == "turn.ended" {
		g.ended[e.Turn]++
	}
}

// reader follows all threads of the tenant from the beginning on.
type reader struct {
	l      *load
	logs   map[core.ThreadID]*logged // guarded by l.mu, as events is
	reread map[core.ThreadID]int64   // up to where a page read had the events already
	events int
	lastly time.Time // its last event, or when the load began
	cursor string
}

func (r *reader) run(ctx context.Context) {
	for ctx.Err() == nil {
		c, renewed := r.l.client()
		following, cancel := context.WithCancel(ctx)
		go func() {
			select {
			case <-renewed:
				cancel()
			case <-following.Done():
			}
		}()
		from := client.Beginning()
		if r.cursor != "" {
			from = client.After(r.cursor)
		}
		began := time.Now()
		for u, err := range c.Subscribe(client.Under(r.l.tenant), from).Updates(following) {
			if err != nil {
				if following.Err() == nil {
					r.l.failed("read", began, err)
					time.Sleep(200 * time.Millisecond)
				}
				break
			}
			if u.Reload {
				r.reload(ctx)
			}
			if u.Event != nil {
				r.add(*u.Event)
			}
			if u.Cursor != "" {
				r.cursor = u.Cursor
			}
		}
		cancel()
	}
}

// reload does what a reader has to do when the history of the store changed: it forgets
// what it has and reads the logs again. The stream goes on with what is stored from now on.
func (r *reader) reload(ctx context.Context) {
	for {
		began := time.Now()
		logs, err := r.l.readLogs(ctx)
		if ctx.Err() != nil {
			return
		}
		r.l.mu.Lock()
		if err == nil {
			r.logs, r.reread = logs, map[core.ThreadID]int64{}
			for th, log := range logs {
				r.reread[th] = log.seq
			}
			r.l.rep.Reloads++
		}
		r.l.mu.Unlock()
		if err == nil {
			return
		}
		r.l.failed("reload", began, err)
		time.Sleep(200 * time.Millisecond)
	}
}

func (r *reader) add(e core.Event) {
	r.l.mu.Lock()
	defer r.l.mu.Unlock()
	now := time.Now()
	if r.l.busy {
		r.l.rep.MaxSilence = max(r.l.rep.MaxSilence, now.Sub(r.lastly).Milliseconds())
	}
	r.lastly = now
	r.l.progress(e)
	r.events++
	if e.Seq <= r.reread[e.Thread] {
		return
	}
	log := r.logs[e.Thread]
	if log == nil {
		log = &logged{}
		r.logs[e.Thread] = log
	}
	if e.Seq != log.seq+1 {
		r.l.wrong("a reader got event %d of %s after %d", e.Seq, e.Thread, log.seq)
	}
	log.add(e)
}

// progress notes when a turn begins and ends, by whoever is the first to get the event.
// The caller has the lock.
func (l *load) progress(e core.Event) {
	if e.Seq <= l.noted[e.Thread] {
		return
	}
	l.noted[e.Thread] = e.Seq
	switch e.Type {
	case "turn.started":
		l.turn(e.Turn).starts++
	case "turn.requeued":
		l.turn(e.Turn).starts--
	case "turn.ended":
		var end struct{ Status, Error string }
		if err := json.Unmarshal(e.Data, &end); err != nil {
			l.wrong("the end of turn %s can't be read: %v", e.Turn, err)
		}
		t := l.turn(e.Turn)
		t.status, t.why, t.ended = end.Status, end.Error, time.Now()
	}
}
