package conformance

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

func stampOf(t *timestamppb.Timestamp) string {
	return t.AsTime().Truncate(time.Millisecond).Format("2006-01-02T15:04:05.000Z")
}

func enumName(value string) string { return strings.ToLower(value[strings.LastIndex(value, "_")+1:]) }

// listedThread is a thread of botcore's list as an SDK's client writes it.
func listedThread(s *botcorev1.ThreadSummary) op {
	return op{"id": s.GetId(), "scope": s.GetScope(), "runtime": s.GetRuntime(), "bot": s.GetBot(), "bot_version": s.GetBotVersion(),
		"status": enumName(s.GetStatus().String()), "unfinished_turns": s.GetUnfinishedTurns(), "runtime_version": s.GetRuntimeVersion(),
		"question_open": s.GetQuestionOpen(), "runner": s.GetRunnerId(), "lease_expired": s.GetLeaseExpired(),
		"created": stampOf(s.GetCreatedAt()), "active": stampOf(s.GetActiveAt())}
}

type listedPage struct {
	Threads []struct {
		ID string `json:"id"`
	} `json:"threads"`
	Next string `json:"next"`
}

// An SDK's list of threads is botcore's: each field, each filter and all pages. A
// grant sees its own threads, and what is wider is denied.
func TestConformanceListThreads(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{idle: -1}) // it gives an idle thread up at once
		c := w.client(s, "c", clientOptions{})
		runtime := w.runtime("script")

		idle, queued, running, parked := w.thread("idle", "script"), w.thread("queued", "nobody"), w.thread("running", "script"), w.thread("parked", "script")
		idle.end(idle.run(work("one")), "done")
		queued.submit("[]")
		queued.submit("[]")
		w.awaitRun(running.run(hold("busy")), "busy", 1)
		parked.await(parked.run(ask("q")), "turn.parked", 1)
		parked.released()
		other := w.create("other", &botcorev1.CreateThreadRequest{Scope: []string{"globex"},
			Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: runtime}})
		idle.released()

		mine := []string{idle.id, running.id, parked.id, other.id}
		slices.Sort(mine)
		for _, tc := range []struct {
			fields op
			req    *botcorev1.ListThreadsRequest
			status string
			unfin  int32
			want   []string
		}{
			{op{"id_prefix": queued.id}, &botcorev1.ListThreadsRequest{IdPrefix: queued.id}, "queued", 2, []string{queued.id}},
			{op{"runtime": runtime, "status": "idle", "under": []string{"acme"}}, &botcorev1.ListThreadsRequest{Runtime: runtime, IdPrefix: idle.id}, "idle", 0, []string{idle.id}},
			{op{"runtime": runtime, "status": "running"}, &botcorev1.ListThreadsRequest{Runtime: runtime, IdPrefix: running.id}, "running", 1, []string{running.id}},
			{op{"runtime": runtime, "status": "parked", "under": []string{"acme", "eng"}}, &botcorev1.ListThreadsRequest{Runtime: runtime, IdPrefix: parked.id}, "parked", 1, []string{parked.id}},
		} {
			list := must(call(w.ctx, w.api.ListThreads, tc.req))(t).GetThreads()
			if len(list) != 1 || enumName(list[0].GetStatus().String()) != tc.status || list[0].GetUnfinishedTurns() != tc.unfin {
				t.Fatalf("botcore lists %v for %v; want one that is %s with %d turns", list, tc.req, tc.status, tc.unfin)
			}
			if tc.status == "running" && list[0].GetRunnerId() != w.runtime(a.id) {
				t.Errorf("the running thread has the runner %q; want %q", list[0].GetRunnerId(), w.runtime(a.id))
			}
			if tc.status == "parked" && !list[0].GetQuestionOpen() {
				t.Error("the parked thread has no open question")
			}
			same(t, "the list of what is "+tc.status, c.do("list_threads", tc.fields), op{"threads": []op{listedThread(list[0])}, "next": ""})
			same(t, "all that is "+tc.status, c.do("all_threads", tc.fields), tc.want)
		}

		// In pages, and with the walk through all of them.
		var ids []string
		for page := ""; ; {
			got := read[listedPage](t, c.do("list_threads", op{"runtime": runtime, "limit": 1, "page": page}))
			if len(got.Threads) > 1 {
				t.Fatalf("a page of 1 has %d threads", len(got.Threads))
			}
			for _, th := range got.Threads {
				ids = append(ids, th.ID)
			}
			if page = got.Next; page == "" {
				break
			}
		}
		slices.Sort(ids)
		all := read[[]string](t, c.do("all_threads", op{"runtime": runtime}))
		slices.Sort(all)
		if !slices.Equal(ids, mine) || !slices.Equal(all, mine) {
			t.Errorf("the pages have %v and the walk %v; want %v", ids, all, mine)
		}

		reads := func(scope ...string) *grant { return &grant{Scope: scope, Verbs: []string{"read"}} }
		r := c.ask(reads("globex"), "all_threads", op{"runtime": runtime})
		if r.Error != nil {
			t.Fatal(r.outcome())
		}
		same(t, "what a grant sees", r.OK, []string{other.id})
		for what, tc := range map[string]struct {
			g      *grant
			fields op
			want   string
		}{
			"a wider scope":        {reads("acme", "eng"), op{"under": []string{"acme"}}, "denied"},
			"another scope":        {reads("acme"), op{"under": []string{"globex"}}, "denied"},
			"no verb read":         {&grant{Scope: []string{"acme"}, Verbs: []string{"write", "decide"}}, op{}, "denied"},
			"an empty scope":       {nil, op{"under": []string{}}, "invalid"},
			"not a page token":     {nil, op{"page": "x"}, "invalid"},
			"a status that is not": {nil, op{"status": "done"}, "invalid"},
		} {
			if got := c.ask(tc.g, "list_threads", tc.fields).outcome(); got != tc.want {
				t.Errorf("%s: %s, want %s", what, got, tc.want)
			}
		}
		w.open("busy")
		c.stop()
	})
}

// An SDK's list of runners is botcore's, and only an admin gets it. A runner is in
// it once it has connected and no more once it has left.
func TestConformanceListRunners(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		secret := d.newToken(t, "runner", "--runtime", w.runtime("script"), "--tenant", "acme")
		a := w.start(s, "a", options{slots: 3, token: secret})
		b := w.start(s, "b", options{runtimes: []runtimeSpec{{Kind: "script", Name: "other", Version: "v7", Capabilities: capabilities{Replay: true}}}})
		one, two := w.runtime(a.id), w.runtime(b.id)

		// Another SDK's runners can be in the list too.
		type runner struct {
			ID       string `json:"id"`
			Token    string `json:"token"`
			Runtimes []struct {
				Name, Version       string
				Replay, Steer, Park bool
			} `json:"runtimes"`
			Tenants   []string  `json:"tenants"`
			Max       int       `json:"max_threads"`
			Held      int       `json:"held_threads"`
			Instance  string    `json:"instance"`
			Protocol  string    `json:"protocol"`
			Connected time.Time `json:"connected"`
			Seen      time.Time `json:"seen"`
		}
		find := func(id string) (found *runner) {
			for page := ""; ; {
				got := read[struct {
					Runners []json.RawMessage
					Next    string
				}](t, c.do("list_runners", op{"limit": 1, "page": page}))
				for _, raw := range got.Runners {
					if r := read[runner](t, raw); r.ID == id {
						found = &r
					}
				}
				if page = got.Next; page == "" {
					return found
				}
			}
		}
		w.until("both runners in the list", func() bool { return find(one) != nil && find(two) != nil })
		first, second := find(one), find(two)
		if first.Token != strings.Split(secret, "_")[1] || !slices.Equal(first.Tenants, []string{"acme"}) || first.Max != 3 || first.Held != 0 ||
			first.Protocol != protocolVersion || first.Instance == "" || first.Seen.Before(first.Connected) || time.Since(first.Connected).Abs() > 10*time.Minute {
			t.Errorf("the runner with a token is %+v", first)
		}
		if rt := second.Runtimes; second.Token != "" || second.Tenants == nil || len(second.Tenants) != 0 || second.Instance != first.Instance ||
			len(rt) != 1 || rt[0].Name != w.runtime("other") || rt[0].Version != "v7" || !rt[0].Replay || rt[0].Steer || rt[0].Park {
			t.Errorf("the runner without a stored token is %+v", second)
		}
		if ids := read[[]string](t, c.do("all_runners", nil)); !slices.Contains(ids, one) || !slices.Contains(ids, two) {
			t.Errorf("the walk through all runners gives %v; want %s and %s in it", ids, one, two)
		}

		th := w.thread("held", "script")
		w.awaitRun(th.run(hold("busy")), "busy", 1)
		if r := find(one); r == nil || r.Held != 1 {
			t.Errorf("the runner of a running turn is %+v; want one that holds a thread", r)
		}
		w.open("busy")

		if got := c.ask(&grant{Scope: []string{"acme"}, Verbs: []string{"read", "write", "decide"}}, "list_runners", nil).outcome(); got != "denied" {
			t.Errorf("the runners for a grant: %s, want denied", got)
		}
		b.terminate()
		w.until("the runner that left to be out of the list", func() bool { return find(two) == nil })
		if find(one) == nil {
			t.Error("the other runner is not in the list any more")
		}
		c.stop()
	})
}
