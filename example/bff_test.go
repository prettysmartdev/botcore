package example_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/bff"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/testkit"
)

// app is the backend of a front end. Its users log in with their name as the
// cookie.
func app(t *testing.T, c *client.Client, users map[string]core.Grant) string {
	t.Helper()
	h, err := bff.New(bff.Config{Client: c, Path: "/api", Login: func(r *http.Request) (*core.Grant, error) {
		if g, ok := users[r.Header.Get("Cookie")]; ok {
			return &g, nil
		}
		return nil, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	return srv.URL + "/api"
}

// fetch makes a request of a user's browser.
func fetch(ctx context.Context, t *testing.T, user, method, url, body string, headers ...string) *http.Response {
	t.Helper()
	r := must(http.NewRequestWithContext(ctx, method, url, strings.NewReader(body)))(t)
	r.Header.Set("Cookie", user)
	r.Header.Set("Content-Type", "application/json")
	for i := 0; i < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	return must(http.DefaultClient.Do(r))(t)
}

func ask(ctx context.Context, t *testing.T, user, method, url, body string) (int, string) {
	t.Helper()
	res := fetch(ctx, t, user, method, url, body)
	defer res.Body.Close()
	return res.StatusCode, string(must(io.ReadAll(res.Body))(t))
}

// page is a page in a browser that shows one thread.
type page struct {
	t        *testing.T
	api      string
	thread   core.ThreadID
	mu       sync.Mutex
	lastID   string
	lastSeq  int64
	repeated int // events that it had already
	texts    client.Texts
	text     string
	ended    bool
	live     bool
}

// connect follows the thread as an EventSource does, until drop is called.
func (p *page) connect(ctx context.Context) (drop func()) {
	p.t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	p.mu.Lock()
	p.live = false
	lastID := p.lastID
	p.mu.Unlock()
	res := fetch(ctx, p.t, "ann", "GET", p.api+"/events?thread="+url.QueryEscape(string(p.thread)), "", "Last-Event-ID", lastID)
	if res.StatusCode != http.StatusOK {
		p.t.Fatalf("GET /events: %s", res.Status)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer res.Body.Close()
		lines := bufio.NewScanner(res.Body)
		lines.Buffer(nil, 1<<20)
		field := map[string]string{}
		for lines.Scan() {
			name, value, _ := strings.Cut(lines.Text(), ": ")
			if name != "" {
				field[name] = value
				continue
			}
			p.take(field)
			field = map[string]string{}
		}
	}()
	drop = func() { cancel(); <-done }
	p.t.Cleanup(drop)
	return drop
}

func (p *page) take(field map[string]string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if id := field["id"]; id != "" {
		p.lastID = id
	}
	data := []byte(field["data"])
	switch field["event"] {
	case "event", "void":
		var e core.Event
		if err := json.Unmarshal(data, &e); err != nil {
			p.t.Errorf("%s: %v", data, err)
		}
		p.event(e)
	case "text":
		var e struct {
			Thread  core.ThreadID
			Turn    core.TurnID
			StepKey string `json:"step_key"`
			Attempt int
			Offset  int64
			Text    string
		}
		if err := json.Unmarshal(data, &e); err != nil {
			p.t.Errorf("%s: %v", data, err)
		}
		early := client.EarlyText(e)
		p.show(p.texts.Add(client.Update{Text: &early}))
	case "checkpoint":
		p.live = p.live || string(data) == `{"live":true}`
	case "": // a heartbeat
	default:
		p.t.Errorf("the stream has %v", field)
	}
}

func (p *page) event(e core.Event) {
	if e.Seq <= p.lastSeq {
		p.repeated++
		return
	}
	if e.Seq != p.lastSeq+1 {
		p.t.Errorf("event %d comes after %d", e.Seq, p.lastSeq)
	}
	p.lastSeq = e.Seq
	p.ended = p.ended || e.Type == "turn.ended"
	p.show(p.texts.AddEvent(e))
}

func (p *page) show(s client.StepText, changed bool) {
	if changed {
		p.text = s.Text
		if s.Offset != 0 {
			p.t.Errorf("the page has the text only from %d", s.Offset)
		}
	}
}

// load reads the log, as a page does that has nothing yet.
func (p *page) load(ctx context.Context) {
	p.t.Helper()
	for {
		status, body := ask(ctx, p.t, "ann", "GET", fmt.Sprintf("%s/threads/%s/events?after=%d&limit=3", p.api, p.thread, p.lastSeq), "")
		var got struct {
			Events  []core.Event
			LastSeq int64 `json:"last_seq"`
		}
		if err := json.Unmarshal([]byte(body), &got); err != nil || status != http.StatusOK {
			p.t.Fatalf("%d %s: %v", status, body, err)
		}
		p.mu.Lock()
		for _, e := range got.Events {
			p.event(e)
		}
		all := p.lastSeq >= got.LastSeq
		p.mu.Unlock()
		if all {
			return
		}
	}
}

func (p *page) is(ok func() bool) func() bool {
	return func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return ok()
	}
}

// TestBFFReloadMidReply drops a browser and loads its page anew, again and
// again, while a reply is being written. Every page ends up with the stored
// text, and with each event once.
func TestBFFReloadMidReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	words := make(chan string)
	stop := sync.OnceFunc(func() { close(words) })
	defer stop()
	e := newEnv(t, envOptions{leaseTTL: 10 * time.Second})
	e.local(0, "r", nil, 1, scripted{name: "talker", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "reply", runtime.Pure, func(_ context.Context, s *runtime.Step) (any, error) {
			for w := range words {
				s.Text(w)
			}
			return nil, nil
		})
		return err
	}})
	c := e.client(0)
	api := app(t, c, map[string]core.Grant{"ann": {Scope: core.Scope{"acme", "ann"}, Verbs: []core.Verb{core.Read, core.Write}}})
	th := threadUnder(ctx, t, c, "talker", "acme", "ann")

	first := &page{t: t, api: api, thread: th}
	drop := first.connect(ctx)
	testkit.Until(ctx, t, "the page to be live", first.is(func() bool { return first.live }))
	if status, body := ask(ctx, t, "ann", "POST", api+"/threads/"+string(th)+"/submit", `{"text":"talk"}`); status != http.StatusOK {
		t.Fatalf("submit: %d %s", status, body)
	}
	var reply strings.Builder
	say := func(n int) {
		for range n {
			w := fmt.Sprintf("wörd-%d ", reply.Len())
			reply.WriteString(w)
			select {
			case words <- w:
			case <-ctx.Done():
				t.Fatal("the step takes no more")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	pages := []*page{first}
	for range 4 {
		say(5)
		// The page has early text that isn't stored, or it is just being stored.
		testkit.Until(ctx, t, "the reply so far", first.is(func() bool { return first.text == reply.String() }))
		say(3)
		drop()
		saved := first.lastID
		say(5) // nobody reads this
		drop = first.connect(ctx)
		anew := &page{t: t, api: api, thread: th, lastID: saved}
		anew.load(ctx)
		anew.connect(ctx)
		pages = append(pages, anew)
	}
	for i, p := range pages {
		testkit.Until(ctx, t, fmt.Sprintf("page %d to have the reply so far", i), p.is(func() bool { return p.text == reply.String() }))
	}
	stop()
	for i, p := range pages {
		testkit.Until(ctx, t, fmt.Sprintf("the turn to end on page %d", i), p.is(func() bool { return p.ended }))
	}

	log := must(readLog(ctx, c, th))(t)
	var texts client.Texts
	var stored string
	for _, ev := range log {
		if s, ok := texts.AddEvent(ev); ok {
			stored = s.Text
		}
	}
	if stored != reply.String() {
		t.Fatalf("botcore has %q; want %q", stored, &reply)
	}
	for i, p := range pages {
		p.mu.Lock()
		if p.text != stored || p.lastSeq != int64(len(log)) {
			t.Errorf("page %d has %d events and %q; want %d and %q", i, p.lastSeq, p.text, len(log), stored)
		}
		p.mu.Unlock()
	}
	// A page that went on from its last id had nothing twice.
	if first.repeated != 0 {
		t.Errorf("%d events came again", first.repeated)
	}
}

// TestBFFHoldsUsersToTheirGrant has users of one app try each other's threads.
func TestBFFHoldsUsersToTheirGrant(t *testing.T) {
	ctx := testContext(t)
	e := newEnv(t, envOptions{})
	e.local(0, "r", nil, 1, asker())
	c := e.client(0)
	ann, bob := core.Scope{"acme", "ann"}, core.Scope{"acme", "bob"}
	api := app(t, c, map[string]core.Grant{
		"ann":    {Scope: ann, Verbs: []core.Verb{core.Read, core.Write}},
		"anns":   {Scope: ann, Verbs: []core.Verb{core.Decide}},
		"bob":    {Scope: bob, Verbs: []core.Verb{core.Read, core.Write, core.Decide}},
		"reader": {Scope: ann, Verbs: []core.Verb{core.Read}},
	})
	th := threadUnder(ctx, t, c, asker().Name(), ann...)
	thread := "/threads/" + string(th)
	if status, body := ask(ctx, t, "ann", "POST", api+thread+"/submit", `{"text":"go"}`); status != http.StatusOK {
		t.Fatalf("submit: %d %s", status, body)
	}
	var q core.Event
	for _, ev := range waitType(ctx, t, c, th, "question") {
		if ev.Type == "question" {
			q = ev
		}
	}
	answer := fmt.Sprintf(`{"turn":%q,"key":%q,"answer":true}`, q.Turn, q.StepKey)
	turn := "/turns/" + string(q.Turn) + "/cancel"
	for _, tc := range []struct {
		user, method, path, body string
		status                   int
	}{
		{"", "GET", "/events", "", 401},
		{"bob", "GET", thread + "/events", "", 404},
		{"bob", "GET", "/events?thread=" + string(th), "", 404},
		{"bob", "GET", "/events?tree=" + string(th), "", 404},
		{"bob", "GET", "/events?under=acme%2Fann", "", 403},
		{"bob", "GET", "/events?under=acme", "", 403},
		{"bob", "GET", "/events?under=acme%2Fbob&under=acme%2Fann", "", 403},
		{"bob", "POST", thread + "/submit", `{"text":"go"}`, 404},
		{"bob", "POST", thread + "/answer", answer, 404},
		{"bob", "POST", thread + "/cancel", `{"tree":true}`, 404},
		{"bob", "POST", turn, `{}`, 404},
		{"reader", "POST", thread + "/submit", `{"text":"go"}`, 403},
		{"reader", "POST", turn, `{}`, 403},
		{"anns", "GET", thread + "/events", "", 403},
		{"anns", "GET", "/events", "", 403},
		// To write is not to decide.
		{"ann", "POST", thread + "/answer", answer, 403},
		{"anns", "POST", thread + "/answer", answer, 200},
	} {
		if status, body := ask(ctx, t, tc.user, tc.method, api+tc.path, tc.body); status != tc.status {
			t.Errorf("%q: %s %s: %d %s; want %d", tc.user, tc.method, tc.path, status, body, tc.status)
		}
	}
	wantEnd(ctx, t, c, th, q.Turn, "done")
}

// TestBFFHidesTheRefsOfBots has the client of a logged-in user read a bot. The
// app's own token is an administrator's here, and the grant still counts.
func TestBFFHidesTheRefsOfBots(t *testing.T) {
	ctx := testContext(t)
	c := newEnv(t, envOptions{}).client(0)
	if _, _, err := c.PutBot(ctx, client.NewBot{Name: "bot", Runtime: "any", Refs: map[string]string{"box": "hidden"}}); err != nil {
		t.Fatal(err)
	}
	h := must(bff.New(bff.Config{Client: c, Login: func(*http.Request) (*core.Grant, error) {
		return &core.Grant{Scope: core.Scope{"acme"}, Verbs: []core.Verb{core.Read, core.Write, core.Decide}}, nil
	}}))(t)
	user := must(h.Client(httptest.NewRequest("GET", "/", nil)))(t)
	if b := must(user.GetBot(ctx, "bot", 0))(t); b.Version != 1 || len(b.Refs) != 0 {
		t.Errorf("a user gets %+v, want no refs", b)
	}
	if b := must(c.GetBot(ctx, "bot", 0))(t); b.Refs["box"] != "hidden" {
		t.Errorf("the administrator gets %+v", b)
	}
}
