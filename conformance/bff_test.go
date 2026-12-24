package conformance

import (
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"
)

// The BFF of every language sends the same bytes: those that the suite makes by
// the spec from what botcore's own API gives.
func TestConformanceBFFStream(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	values := []any{
		nil, true, "", 1, raw("1.50"), raw("1e2"), raw("12345678901234567890"), raw(`{ "z": 1, "a": [ ], "a b" : { } }`),
		"<a href=\"x\">&amp;</a>", "line\nbreak\r\ttab \\ / \u2028\u2029 \u007f \u0001\b\f", "é, e\u0301, 漢字, 🌍", raw(`"\u00e9\u003C\/\ud83c\udf0d"`), "\n\ndata: x\n\n",
	}
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		events := []op{{"type": "bare"}, {"type": "with <é> \u2028", "id": "\"id\" & \n more"}}
		for i, v := range values {
			events = append(events, op{"type": "value", "id": fmt.Sprint(i), "data": v})
		}
		th.end(th.run(op{"op": "step", "key": "say <1>", "effect": "pure", "text": []string{"héllo <b>\n\n"}, "events": events},
			op{"op": "result", "value": "done & <dusted>"}), "done")
		answer := th.run(op{"op": "ask", "key": "q", "question": "?"})
		th.await(answer, "turn.parked", 1)
		// An answer is stored as it was sent.
		th.answer(answer, "q", "{ \"b\" : 1.50,\n \"a\": [ null, \"\\u00e9 < \\/\" ] }")
		th.end(answer, "done")

		var want strings.Builder
		n := 0
		all := th.replay()
		for _, m := range all {
			want.WriteString(frame(t, m))
			n++
		}
		login := grant{Scope: []string{"acme", "eng"}, Verbs: []string{"read"}}
		got := func(query, lastID string) string {
			var b strings.Builder
			for _, e := range c.listen(login, query, lastID).await("everything", func(e sse) bool { return e.data == `{"live":true}` }) {
				b.WriteString(e.raw)
			}
			return b.String()
		}
		diff(t, "the stream from the start", got("thread="+th.id+"&start=beginning", ""), want.String())
		// After any event it goes on with the next. First comes the place itself.
		middle := all[n/2]
		var rest strings.Builder
		rest.WriteString(fmt.Sprintf("id: %s\nevent: checkpoint\ndata: {\"live\":false}\n\n", middle.GetCursor()))
		for _, m := range all[n/2+1:] {
			rest.WriteString(frame(t, m))
		}
		diff(t, "the stream after a cursor", got("thread="+th.id+"&cursor="+url.QueryEscape(middle.GetCursor()), ""), rest.String())
		diff(t, "the stream after a last id", got("tree="+th.id+"&start=beginning&cursor="+url.QueryEscape(all[0].GetCursor()), middle.GetCursor()), rest.String())

		// A page of the log has the same JSON.
		var page []string
		log := th.events()
		for _, e := range log {
			page = append(page, eventJSON(t, e))
		}
		_, body := c.request(&login, "GET", "/threads/"+th.id+"/events", "", "")
		diff(t, "a page", string(body), fmt.Sprintf(`{"events":[%s],"last_seq":%d}`, strings.Join(page, ","), len(log)))
		_, body = c.request(&login, "GET", "/threads/"+th.id+"/events?after=2&limit=2", "", "")
		diff(t, "a short page", string(body), fmt.Sprintf(`{"events":[%s],"last_seq":%d}`, strings.Join(page[2:4], ","), len(log)))
	})
}

// now is the place of a reader that has everything. On Postgres it moves on with
// everything that anyone does.
var now = regexp.MustCompile(`id: [^\n]+\nevent: checkpoint\ndata: {"live":true}`)

func diff(t *testing.T, what, got, want string) {
	t.Helper()
	const same = "id: now\nevent: checkpoint\ndata: {\"live\":true}"
	got, want = now.ReplaceAllLiteralString(got, same), now.ReplaceAllLiteralString(want, same)
	if got == want {
		return
	}
	i := 0
	for i < len(got) && i < len(want) && got[i] == want[i] {
		i++
	}
	from := max(0, i-60)
	t.Errorf("%s differs at byte %d:\n got %q\nwant %q", what, i, got[from:min(len(got), i+100)], want[from:min(len(want), i+100)])
}

// A quiet stream shows that it is alive, and an old one ends without a word.
func TestConformanceBFFQuiet(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{heartbeat: 100 * time.Millisecond, streamAge: 3 * time.Second})
		began := time.Now()
		// Without a selector it is all that the login may read.
		stream := c.listen(grant{Scope: []string{"acme", w.runtime("quiet")}, Verbs: []string{"read"}}, "", "")
		w.until("the stream to end", func() bool { _, ended := stream.events(); return ended })
		if took := time.Since(began); took < 2900*time.Millisecond {
			t.Errorf("the stream ended after %s", took)
		}
		stream.mu.Lock()
		defer stream.mu.Unlock()
		if stream.err != nil {
			t.Errorf("the stream ended with %v", stream.err)
		}
		if n := strings.Count(stream.raw, ": ping\n\n"); n < 2 {
			t.Errorf("%d heartbeats in %q", n, stream.raw)
		}
		all := strings.ReplaceAll(stream.raw, ": ping\n\n", "")
		for block := range strings.SplitAfterSeq(all, "\n\n") {
			if block != "" && !strings.Contains(block, "event: checkpoint\n") {
				t.Errorf("a quiet stream has %q", block)
			}
		}
	})
}

// A stream goes on for only as long as the login it was opened with. None of
// these would end by its age within the time of the test.
func TestConformanceBFFLogin(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		c := w.client(s, "c", clientOptions{recheck: time.Second})
		eng := func(verbs ...string) *grant { return &grant{Scope: []string{"acme", "eng"}, Verbs: verbs} }
		read := eng("read")
		const loggedOut = "event: end\ndata: {\"code\":\"denied\",\"message\":\"there is no login\",\"status\":401}\n\n"
		live := func(e sse) bool { return e.data == `{"live":true}` }
		open := func(session, query string) *eventStream {
			t.Helper()
			stream := c.listen(grant{Session: session}, query, "")
			stream.await("its place", live)
			return stream
		}
		checked := func(session string, times int) {
			t.Helper()
			from := c.asked(session)
			w.until("more checks of the login", func() bool { return c.asked(session) >= from+times })
		}

		// The session is ended in the app's store. The next check sees it, and says so.
		c.setLogin("out", read, 0)
		stream := open("out", "")
		checked("out", 2)
		before := c.setLogin("out", nil, 0)
		diff(t, "a stream after the logout", stream.rest(), loggedOut)
		if n := c.asked("out") - before; n != 1 {
			t.Errorf("the stream ended after %d checks", n)
		}
		if got, _ := c.request(&grant{Session: "out"}, "GET", "/events", "", ""); got != "401 denied" {
			t.Errorf("coming back after the logout: %s", got)
		}

		// The order of the verbs is no change, and another verb is one.
		c.setLogin("verbs", eng("read", "write"), 0)
		stream = open("verbs", "")
		c.setLogin("verbs", eng("write", "read", "write"), 0)
		checked("verbs", 2)
		if _, ended := stream.events(); ended {
			t.Error("the order of the verbs ended a stream")
		}
		c.setLogin("verbs", read, 0)
		diff(t, "a stream with other verbs", stream.rest(), "")
		c.listen(grant{Session: "verbs"}, "", stream.place()).await("its place", live)

		// Another scope counts for what the browser has if that is the whole scope.
		th := w.thread("root", "script")
		c.setLogin("scope", read, 0)
		stream, thread := open("scope", ""), open("scope", "thread="+th.id)
		c.setLogin("scope", &grant{Scope: []string{"acme"}, Verbs: []string{"read"}}, 0)
		diff(t, "a stream of another scope", stream.rest(), "id: "+stream.place()+"\nevent: reload\ndata: {}\n\n")
		diff(t, "a thread's stream with another scope", thread.rest(), "")
		c.listen(grant{Session: "scope"}, "", stream.place()).await("its place", live)

		// Two failures in a row don't end a stream, with an error of any kind.
		c.setLogin("store", read, 0)
		stream = open("store", "thread="+th.id)
		for _, name := range []string{"down", "over"} {
			c.setLogin("store", failing[name], 2)
			checked("store", 4)
		}
		th.end(th.run(op{"op": "result", "value": 1}), "done")
		stream.await("the end of the turn", endInStream)
		// More of them do, without a word. The browser comes back and is told.
		before = c.setLogin("store", failing["down"], 0)
		if all := stream.rest(); strings.Contains(all, "event: end\n") {
			t.Errorf("a stream whose login fails has %q", all)
		}
		if n := c.asked("store") - before; n != 3 {
			t.Errorf("the stream ended after %d failures", n)
		}
		if got, _ := c.request(&grant{Session: "store"}, "GET", "/events", "", ""); got != "500 internal" {
			t.Errorf("coming back while the login fails: %s", got)
		}
	})
}

// An app that closes the streams of a login doesn't wait for a check.
func TestConformanceBFFCloseStreams(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{}) // which checks no open stream
		read := &grant{Scope: []string{"acme", "eng"}, Verbs: []string{"read"}}
		live := func(e sse) bool { return e.data == `{"live":true}` }
		open := func(login grant) *eventStream {
			stream := c.listen(login, "", "")
			stream.await("its place", live)
			return stream
		}
		c.setLogin("ann", read, 0)
		c.setLogin("bob", read, 0)
		one, two := open(grant{Session: "ann"}), open(grant{Session: "ann"})
		others := []*eventStream{open(grant{Session: "bob"}), open(*read)}

		// It ends the login first, so that the browser gets no new stream.
		c.setLogin("ann", nil, 0)
		c.do("close_streams", op{"session": ""})
		c.do("close_streams", op{"session": "ann"})
		diff(t, "a closed stream", one.rest(), "")
		diff(t, "the other closed stream", two.rest(), "")
		if got, _ := c.request(&grant{Session: "ann"}, "GET", "/events", "", ""); got != "401 denied" {
			t.Errorf("coming back after the logout: %s", got)
		}
		for _, stream := range others {
			if _, ended := stream.events(); ended {
				t.Error("the stream of someone else ended")
			}
		}
	})
}

// One login can't take every connection of a BFF.
func TestConformanceBFFStreamsOfALogin(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{streams: 2})
		read := &grant{Scope: []string{"acme", "eng"}, Verbs: []string{"read"}}
		open := func(login grant) *eventStream {
			stream := c.listen(login, "", "")
			stream.await("its place", func(e sse) bool { return e.data == `{"live":true}` })
			return stream
		}
		c.setLogin("ann", read, 0)
		c.setLogin("bob", read, 0)
		first := open(grant{Session: "ann"})
		open(grant{Session: "ann"})
		if got, _ := c.request(&grant{Session: "ann"}, "GET", "/events", "", ""); got != "429 busy" {
			t.Errorf("the third stream of a login: %s", got)
		}
		open(grant{Session: "bob"})
		for range 3 {
			open(*read) // without a key
		}
		first.cancel()
		w.until("room for another stream", func() bool {
			got, _ := c.request(&grant{Session: "ann"}, "GET", "/events", "", "")
			return got == "200"
		})
	})
}

// failing has logins for which the app's function fails, with an error of the
// SDK and with another one.
var failing = map[string]*grant{
	"over":   {Error: &loginError{Code: "denied", Message: "your trial is over"}},
	"crowd":  {Error: &loginError{Code: "busy", Message: "come back later"}},
	"broken": {Error: &loginError{Code: "internal", Message: "secret"}},
	"down":   {Error: &loginError{Message: "secret"}},
}

// wrong has logins for which the app's function returns what can't be a grant.
var wrong = map[string]*grant{
	"nothing":    {},
	"no scope":   {Scope: []string{}, Verbs: []string{"read"}},
	"no verbs":   {Scope: []string{"acme", "eng"}, Verbs: []string{}},
	"empty tier": {Scope: []string{"acme", ""}, Verbs: []string{"read"}},
	"odd verb":   {Scope: []string{"acme", "eng"}, Verbs: []string{"read", "admin"}},
}

// raw makes a GET with the path as it is, and returns the status.
func (c *client) raw(login *grant, path string) int {
	c.w.t.Helper()
	req, err := http.NewRequestWithContext(c.w.ctx, http.MethodGet, c.bff, nil)
	if err != nil {
		c.w.t.Fatal(err)
	}
	req.URL.Opaque = path
	if login != nil {
		req.Header.Set("Conformance-Login", url.PathEscape(string(encode(login))))
	}
	res, err := direct.Do(req)
	if err != nil {
		c.w.t.Fatal(err)
	}
	_ = res.Body.Close()
	return res.StatusCode
}

// What a browser asks for is held to its login, and what is wrong with a
// request has the same status and code in every language.
func TestConformanceBFFRequests(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		turn := th.run(op{"op": "ask", "key": "q", "question": "?", "as": "answer"})
		th.await(turn, "turn.parked", 1)

		const js = "application/json"
		thread := "/threads/" + th.id
		tests := []struct{ login, method, path, contentType, body, want string }{
			{"token", "GET", "/events", "", "", "401 denied"}, // that is no login
			{"token", "POST", thread + "/submit", js, `{"text":"[]"}`, "401 denied"},
			{"all", "GET", "/nothing", "", "", "404 not_found"},
			{"token", "GET", "/nothing", "", "", "404 not_found"},
			{"all", "GET", thread, "", "", "404 not_found"},
			{"all", "GET", thread + "/submit", "", "", "405 not_found"},
			{"token", "POST", "/events", js, "{}", "405 not_found"},

			{"over", "GET", "/events", "", "", "403 denied"},
			{"over", "GET", "/nothing", "", "", "404 not_found"},
			{"crowd", "POST", thread + "/submit", js, `{"text":"[]"}`, "429 busy"},
			{"broken", "GET", thread + "/events", "", "", "500 internal"},
			{"down", "GET", "/events", "", "", "500 internal"},

			{"read", "GET", thread + "/events", "", "", "200"},
			{"write", "GET", thread + "/events", "", "", "403 denied"},
			{"other", "GET", thread + "/events", "", "", "404 not_found"},
			{"read", "GET", thread + "/events?after=x", "", "", "400 invalid"},
			{"read", "GET", thread + "/events?limit=-1", "", "", "400 invalid"},
			{"read", "GET", thread + "/events?after=9007199254740991&limit=2147483647", "", "", "200"},
			{"read", "GET", thread + "/events?after=9007199254740992", "", "", "400 invalid"},
			{"read", "GET", thread + "/events?after=99999999999999999999", "", "", "400 invalid"},
			{"read", "GET", thread + "/events?limit=2147483648", "", "", "400 invalid"},
			{"read", "GET", thread + "/events?limit=99999999999999999999", "", "", "400 invalid"},

			{"read", "GET", "/events", "", "", "200"},
			{"odd", "GET", "/events", "", "", "200"},
			{"odd", "GET", "/events?under=acme%2F" + url.QueryEscape(url.PathEscape("é,; %")), "", "", "200"},
			{"read", "GET", "/events?under=acme%2Feng%2Fann&thread=" + th.id, "", "", "200"},
			{"read", "GET", "/events?under=acme", "", "", "403 denied"},
			{"other", "GET", "/events?thread=" + th.id, "", "", "404 not_found"},
			{"write", "GET", "/events", "", "", "403 denied"},
			{"read", "GET", "/events?start=later", "", "", "400 invalid"},
			{"read", "GET", "/events?cursor=nonsense", "", "", "400 invalid"},
			{"read", "GET", "/events?under=", "", "", "400 invalid"},
			{"read", "GET", "/events?later=%zz", "", "", "400 invalid"},
			{"read", "GET", "/events?thread=%ff", "", "", "400 invalid"},
			{"read", "GET", "/events?later=1;thread=" + th.id, "", "", "400 invalid"},
			{"read", "GET", thread + "/events?after=0;limit=1", "", "", "400 invalid"},
			{"read", "GET", "/threads/%ff/events", "", "", "400 invalid"},

			{"write", "POST", thread + "/submit", js, `{"text":"[]"}`, "200"},
			{"write", "POST", thread + "/submit", "Application/JSON; charset=utf-8", `{"text":"[]","later":1}`, "200"},
			{"read", "POST", thread + "/submit", js, `{"text":"[]"}`, "403 denied"},
			{"decide", "POST", thread + "/submit", js, `{"text":"[]"}`, "403 denied"},
			{"other", "POST", thread + "/submit", js, `{"text":"[]"}`, "404 not_found"},
			{"write", "POST", thread + "/submit", "text/plain", `{"text":"[]"}`, "415 invalid"},
			{"write", "POST", thread + "/submit", "", `{"text":"[]"}`, "415 invalid"},
			{"token", "POST", thread + "/submit", "text/plain", `{"text":"[]"}`, "401 denied"},
			{"write", "POST", thread + "/submit", js, ``, "400 invalid"},
			{"write", "POST", thread + "/submit", js, `[]`, "400 invalid"},
			{"write", "POST", thread + "/submit", js, `{"text":""}`, "400 invalid"},
			{"write", "POST", thread + "/submit", js, `{"text":1}`, "400 invalid"},
			{"write", "POST", thread + "/submit", js, `{"text":"[]","mode":"later"}`, "400 invalid"},
			{"write", "POST", thread + "/submit", js, `{"text":"[]","mode":null}`, "400 invalid"},
			{"write", "POST", thread + "/submit", js, `{"text":"[]","key":null}`, "400 invalid"},
			{"write", "POST", thread + "/submit", js, `{"text":"[]","key":1}`, "400 invalid"},
			{"write", "POST", thread + "/submit", js, `{"text":null}`, "400 invalid"},
			{"decide", "POST", thread + "/answer", js, `{"turn":"` + turn + `","key":null,"answer":1}`, "400 invalid"},
			{"decide", "POST", thread + "/answer", js, `{"turn":null,"key":"q","answer":1}`, "400 invalid"},
			{"write", "POST", thread + "/submit", js, `{"text":"` + strings.Repeat("x", 1<<20) + `"}`, "413 invalid"},

			{"write", "POST", thread + "/answer", js, `{"turn":"` + turn + `","key":"q","answer":1}`, "403 denied"},
			{"decide", "POST", thread + "/answer", js, `{"turn":"` + turn + `","key":"q"}`, "400 invalid"},
			{"write", "POST", thread + "/submit", js, `{"text":"\ud83d"}`, "400 invalid"},
			{"write", "POST", thread + "/submit", js, "{\"text\":\"\xff\"}", "400 invalid"},
			{"decide", "POST", thread + "/answer", js, `{"turn":"` + turn + `","key":"q","answer":{"a":["\uDF0D\uD83C"]}}`, "400 invalid"},
			{"decide", "POST", thread + "/answer", js, `{"turn":"` + turn + `","key":"none","answer":1}`, "404 not_found"},

			{"read", "POST", "/turns/" + turn + "/cancel", js, `{}`, "403 denied"},
			{"other", "POST", "/turns/" + turn + "/cancel", js, `{}`, "404 not_found"},
			{"decide", "POST", thread + "/cancel", js, `{}`, "403 denied"},
			{"write", "POST", thread + "/cancel", js, `{"tree":"yes"}`, "400 invalid"},
			{"write", "POST", thread + "/cancel", js, ``, "400 invalid"},
		}
		for _, tc := range tests {
			login := logins[tc.login]
			if failing[tc.login] != nil {
				login = failing[tc.login]
			}
			got, _ := c.request(login, tc.method, tc.path, tc.contentType, tc.body)
			if got != tc.want {
				t.Errorf("%s %s %.80s with the login %q: %s, want %s", tc.method, tc.path, tc.body, tc.login, got, tc.want)
			}
		}

		// A page of another site can't post, whoever is logged in.
		own := strings.TrimSuffix(c.bff, "/bff")
		for _, tc := range []struct{ site, origin, want string }{
			{"same-origin", own, "200"},
			{"none", own, "200"},
			{"cross-site", "https://evil.example", "403 denied"},
			{"same-site", own, "403 denied"},
			{"", own, "200"},
			{"", "https://evil.example", "403 denied"},
			{"", "null", "403 denied"},
		} {
			for _, login := range []string{"write", "token"} {
				headers, want := []string{"Origin", tc.origin}, tc.want
				if tc.site != "" {
					headers = append(headers, "Sec-Fetch-Site", tc.site)
				}
				if login == "token" && want == "200" {
					want = "401 denied"
				}
				if got, _ := c.request(logins[login], "POST", thread+"/submit", js, `{"text":"[]"}`, headers...); got != want {
					t.Errorf("a post from %s, %q, with the login %q: %s, want %s", tc.origin, tc.site, login, got, want)
				}
			}
		}

		// A grant that can't be one is the app's mistake, and not the browser's.
		for name, login := range wrong {
			for _, path := range []string{"/events", thread + "/events"} {
				got, body := c.request(login, "GET", path, "", "")
				if want := `{"error":{"code":"internal","message":"internal error"}}`; got != "500 internal" || string(body) != want {
					t.Errorf("GET %s with the grant %q: %s %s, want 500 %s", path, name, got, body, want)
				}
			}
		}

		// Without the prefix there is nothing, and no path is resolved.
		for path, want := range map[string]int{
			"/bff" + thread + "/events":                   200,
			thread + "/events":                            404,
			"/events":                                     404,
			"/BFF" + thread + "/events":                   404,
			"//bff" + thread + "/events":                  404,
			"/bff/threads/x/.." + "/" + th.id + "/events": 404,
			"/bff/x/.." + thread + "/events":              404,
			"/bff/x/%2E%2e" + thread + "/events":          404,
			"/bff/." + thread + "/events":                 404,
			"/x/../bff" + thread + "/events":              404,
			"/bff/threads/../events":                      404,
			"/bff/threads/%2e/events":                     404,
			"/bff/threads/x/%2e./" + th.id + "/events":    404,
			"/bff/threads/%252e%252e/events":              404, // an id that no thread has
			"/bff/threads/x\\..\\" + th.id + "/events":    404,
			"/bff/threads//events":                        404,
			"/bff/threads/a%2Fb^/events":                  404,
			"/bff" + thread + "/events#x":                 200,
			"/bff" + thread + "/events?after=0#x":         200,
			"/bff" + thread + "#/events":                  404,
			"/bff/threads/é/events":                       400,
			"/bff" + thread + "/events?later=é":           400,
			"/bff//threads/" + th.id + "/events":          404,
			"/bff/threads\\" + th.id + "/events":          404,
			"/bff" + thread + "/events?after=0&x=/../y":   200,
			"/bff" + thread + "/events/..":                404,
			"/bff" + thread + "/events/":                  404,
			"/bff/threads/" + th.id[:8] + "..%2F/events":  404,
		} {
			if got := c.raw(logins["read"], path); got != want {
				t.Errorf("GET %s: %d, want %d", path, got, want)
			}
		}

		// Go's own server refuses these before the BFF is asked, so only the status
		// is the same.
		for _, path := range []string{"/bff/threads/%zz/events", "/bff/nothing%4", "/%zz"} {
			if got := c.raw(nil, path); got != http.StatusBadRequest {
				t.Errorf("GET %s: %d, want 400", path, got)
			}
		}

		// What the app's error says is for the browser if the error is the SDK's.
		for login, want := range map[string]string{"over": "your trial is over", "broken": "internal error", "down": "internal error"} {
			_, got := c.request(failing[login], "GET", "/events", "", "")
			if said := read[struct{ Error struct{ Message string } }](t, got).Error.Message; said != want {
				t.Errorf("the login %q: the message is %q, want %q", login, said, want)
			}
		}

		// The answers. The answer to the question goes through as it was sent.
		answer := func(body string) []byte {
			_, got := c.request(logins["decide"], "POST", thread+"/answer", js, `{"turn":"`+turn+`","key":"q","answer":`+body+`}`)
			return got
		}
		same(t, "the first answer", answer(`{"n":1.5,"none":null,"text":"\uD83C\uDF0D \\ud83d"}`), op{"accepted": true})
		same(t, "the second answer", answer(`false`), op{"accepted": false, "refusal": "answered"})
		same(t, "the result", th.end(turn, "done").Result, op{"answer": op{"n": 1.5, "none": nil, "text": `🌍 \ud83d`}})

		submit := func(body op) submitted {
			body["text"] = w.script(op{"op": "gate", "gate": "never"})
			_, got := c.request(logins["write"], "POST", thread+"/submit", js, string(encode(body)))
			return read[submitted](t, got)
		}
		one := submit(op{"key": "k"})
		if again := submit(op{"key": "k"}); !one.Created || again != (submitted{Turn: one.Turn}) {
			t.Errorf("a submit is %+v, and with the same key %+v", one, again)
		}
		th.await(one.Turn, "turn.started", 1)
		if steered := submit(op{"mode": "steer"}); steered != (submitted{Turn: one.Turn, Created: true, Steered: true}) {
			t.Errorf("a steered submit is %+v", steered)
		}
		_, got := c.request(logins["write"], "POST", "/turns/"+one.Turn+"/cancel", js, "{}")
		same(t, "a cancel", got, op{})
		th.end(one.Turn, "cancelled")
		for _, body := range []string{"{}", `{"tree":true}`} {
			two := submit(op{})
			_, got = c.request(logins["write"], "POST", thread+"/cancel", js, body)
			same(t, "a cancel", got, op{})
			th.end(two.Turn, "cancelled")
		}
	})
}
