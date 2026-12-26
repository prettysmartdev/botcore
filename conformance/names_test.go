package conformance

import (
	"io"
	"net/http"
	"regexp"
	"slices"
	"testing"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

type known struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type knownPage struct {
	Names []known `json:"names"`
	Next  string  `json:"next"`
}

func namesOf(all []known) (names []string) {
	for _, n := range all {
		names = append(names, n.Name)
	}
	return names
}

var metricIDs = regexp.MustCompile(`\b(tenant|runtime)_id="([^"]*)"`)

// metricIDs reads the identifiers of the tenants or of the runtimes on /metrics.
func (w *world) metricIDs(kind string) (ids []string) {
	w.t.Helper()
	req, err := http.NewRequestWithContext(w.ctx, http.MethodGet, w.d.url+"/metrics", nil)
	if err != nil {
		w.t.Fatal(err)
	}
	res, err := direct.Do(req)
	if err != nil {
		w.t.Fatal(err)
	}
	defer res.Body.Close()
	page, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != http.StatusOK {
		w.t.Fatalf("/metrics: %s, %v", res.Status, err)
	}
	for _, m := range metricIDs.FindAllStringSubmatch(string(page), -1) {
		if m[1] == kind && m[2] != "other" && !slices.Contains(ids, m[2]) {
			ids = append(ids, m[2])
		}
	}
	return ids
}

// The metrics have identifiers and no names, and both SDKs find the name behind each
// one. A grant finds only its own tenant and the runtimes of its threads, and the rest as
// if it weren't there.
func TestConformanceListNames(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		c := w.client(s, "c", clientOptions{})
		runtime := w.runtime("script")
		// Their names sort as they stand here.
		tenants := []string{w.runtime("tenant-a"), w.runtime("tenant-b"), w.runtime("tenant-c")}
		for _, tenant := range tenants {
			th := w.create(tenant, &botcorev1.CreateThreadRequest{Scope: []string{tenant, "eng"},
				Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: runtime}})
			th.end(th.run(work("one")), "done")
		}
		w.create("idle", &botcorev1.CreateThreadRequest{Scope: tenants[:1], Agent: &botcorev1.CreateThreadRequest_Runtime{Runtime: w.runtime("nobody")}})

		// Every identifier in the metrics has a name, and those of this test are there.
		found := map[string][]known{}
		for kind, want := range map[string][]string{"tenant": tenants, "runtime": {runtime}} {
			ids := w.metricIDs(kind)
			got := read[[]known](t, c.do("all_"+kind+"s", op{"ids": ids}))
			if len(got) != len(ids) {
				t.Errorf("of the %ss %q in the metrics, only %v have a name", kind, ids, got)
			}
			for _, n := range got {
				if !slices.Contains(ids, n.ID) {
					t.Errorf("asked for the %ss %q and got %v", kind, ids, n)
				}
				if slices.Contains(want, n.Name) {
					found[kind] = append(found[kind], n)
				}
			}
			if !slices.Equal(namesOf(found[kind]), want) {
				t.Fatalf("the metrics have the %ss %v; want %q", kind, found[kind], want)
			}
		}
		mine := found["tenant"]
		ids := []string{mine[0].ID, mine[1].ID, mine[2].ID}

		// Both lists are botcore's.
		all := read[knownPage](t, c.do("list_tenants", op{"limit": 500}))
		var want []known
		for _, tenant := range must(call(w.ctx, w.api.ListTenants, &botcorev1.ListTenantsRequest{Ids: ids}))(t).GetTenants() {
			want = append(want, known{tenant.GetId(), tenant.GetName()})
		}
		for _, n := range mine {
			if !slices.Contains(all.Names, n) || !slices.Contains(want, n) {
				t.Errorf("the tenant %v isn't in %v and in botcore's %v", n, all.Names, want)
			}
		}
		// One that no runner has, and that only the first tenant uses.
		runtimes := read[[]known](t, c.do("all_runtimes", op{}))
		at := slices.IndexFunc(runtimes, func(n known) bool { return n.Name == w.runtime("nobody") })
		if at < 0 || !slices.Contains(runtimes, found["runtime"][0]) {
			t.Fatalf("the runtimes are %v; want also one that no runner has", runtimes)
		}
		nobodys := runtimes[at]

		// In pages, by name. An identifier that nothing has is left out.
		var paged []known
		pages := 0
		for page := ""; ; pages++ {
			got := read[knownPage](t, c.do("list_tenants", op{"ids": append([]string{"t_nobody", found["runtime"][0].ID}, ids...), "limit": 2, "page": page}))
			paged = append(paged, got.Names...)
			if page = got.Next; page == "" {
				break
			}
		}
		if !slices.Equal(paged, mine) || pages != 1 {
			t.Errorf("%d pages before the last have %v; want 1 with %v", pages, paged, mine)
		}

		// A grant has the tenant of its scope and the runtimes of this tenant.
		same(t, "a tenant that is not there", c.do("list_tenants", op{"ids": []string{"t_nobody"}}), op{"names": []op{}, "next": ""})
		g := &grant{Scope: []string{tenants[1], "eng"}, Verbs: []string{"read"}}
		service := w.client(s, "service", clientOptions{token: d.newToken(t, "service", "--scope", tenants[1]+"/eng", "--verbs", "read")})
		for what, ask := range map[string]func(what string, fields op) returned{
			"a grant":         func(what string, fields op) returned { return c.ask(g, what, fields) },
			"a service token": func(what string, fields op) returned { return service.ask(nil, what, fields) },
		} {
			for name, fields := range map[string]op{"without a filter": {}, "with the identifiers of all": {"ids": ids}} {
				r := ask("all_tenants", fields)
				if r.Error != nil {
					t.Fatalf("%s: %s", what, r.outcome())
				}
				same(t, "what "+what+" sees "+name, r.OK, mine[1:2])
			}
			r := ask("list_tenants", op{"ids": ids[:1]})
			if r.Error != nil {
				t.Fatalf("%s: %s", what, r.outcome())
			}
			same(t, "another tenant for "+what, r.OK, op{"names": []op{}, "next": ""})
			for name, fields := range map[string]op{"without a filter": {}, "with the identifiers of all": {"ids": []string{nobodys.ID, found["runtime"][0].ID}}} {
				r := ask("all_runtimes", fields)
				if r.Error != nil {
					t.Fatalf("%s: %s", what, r.outcome())
				}
				same(t, "the runtimes that "+what+" sees "+name, r.OK, found["runtime"])
			}
			r = ask("list_runtimes", op{"ids": []string{nobodys.ID}})
			if r.Error != nil {
				t.Fatalf("%s: %s", what, r.outcome())
			}
			same(t, "another tenant's runtime for "+what, r.OK, op{"names": []op{}, "next": ""})
		}
		service.stop()

		next := read[knownPage](t, c.do("list_tenants", op{"ids": ids, "limit": 1})).Next
		for what, tc := range map[string]struct {
			g      *grant
			fields op
			want   string
		}{
			"no verb read":           {&grant{Scope: tenants[:1], Verbs: []string{"write", "decide"}}, op{}, "denied"},
			"not a page token":       {nil, op{"page": "x"}, "invalid"},
			"too many identifiers":   {nil, op{"ids": slices.Repeat(ids[:1], 101)}, "invalid"},
			"another filter's token": {nil, op{"page": next}, "invalid"},
			"another grant's token":  {g, op{"ids": ids, "page": next}, "invalid"},
		} {
			for _, list := range []string{"list_tenants", "list_runtimes"} {
				if got := c.ask(tc.g, list, tc.fields).outcome(); got != tc.want {
					t.Errorf("%s, %s: %s, want %s", list, what, got, tc.want)
				}
			}
		}
		c.stop()
	})
}
