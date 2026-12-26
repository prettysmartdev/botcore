package observability

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/textparse"
)

// The series that a real botcore gives Prometheus have the names and the labels that
// find says, for each kind of metric. What isn't there yet has had nothing to count.
func TestNamesOfTheSeries(t *testing.T) {
	all := metrics(t)
	url, token := botcore(t)
	call := func(name, body string) (out struct {
		ThreadID string `json:"threadId"`
	}) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), "POST", url+"/botcore.v1.ClientService/"+name, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Botcore-Protocol-Version", "2")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if err := json.NewDecoder(res.Body).Decode(&out); err != nil || res.StatusCode != http.StatusOK {
			t.Fatalf("%s: %s, %v", name, res.Status, err)
		}
		return out
	}
	thread := call("CreateThread", `{"scope": ["acme"], "runtime": "nobodys"}`).ThreadID
	call("Submit", `{"threadId": "`+thread+`", "input": [{"role": "user", "text": "hi"}]}`)
	call("Cancel", `{"threadId": "`+thread+`"}`)

	// The end is a write under a lease of botcore's own, which gives a histogram.
	var seen map[string]map[string]bool // the series of each metric
	kinds := map[string]bool{}
	for began := time.Now(); !kinds["counter"] || !kinds["gauge"] || !kinds["histogram"]; time.Sleep(50 * time.Millisecond) {
		if time.Since(began) > 30*time.Second {
			t.Fatalf("a kind of metric is missing: %v", seen)
		}
		seen, kinds = map[string]map[string]bool{}, map[string]bool{}
		for _, s := range scrape(t, url) {
			name := s.Get(labels.MetricName)
			if !strings.HasPrefix(name, "botcore_") {
				continue
			}
			m, has, found := find(all, name)
			if !found {
				t.Fatalf("operations.md doesn't have %s", s)
			}
			var got []string
			s.Range(func(l labels.Label) {
				if l.Name != labels.MetricName {
					got = append(got, l.Name)
				}
			})
			if has = slices.Sorted(slices.Values(has)); !slices.Equal(got, has) {
				t.Fatalf("%s has the labels %v; want %v", name, got, has)
			}
			if seen[m.name] == nil {
				seen[m.name] = map[string]bool{}
			}
			seen[m.name][name], kinds[m.kind] = true, true
		}
	}
	for name, series := range seen {
		want := 1
		if all[name].kind == "histogram" {
			want = 3
		}
		if len(series) != want {
			t.Errorf("%s has the series %v", name, series)
		}
	}
}

// scrape reads /metrics with what Prometheus reads it with.
func scrape(t *testing.T, url string) (out []labels.Labels) {
	t.Helper()
	res, err := http.Get(url + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	page, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatal(res.Status, err)
	}
	p, err := textparse.New(page, res.Header.Get("Content-Type"), labels.NewSymbolTable(), textparse.ParserOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for {
		entry, err := p.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		if entry == textparse.EntrySeries {
			var l labels.Labels
			p.Labels(&l)
			out = append(out, l)
		}
	}
}

// botcore builds the binary of this copy and runs "botcore dev" until the test ends.
func botcore(t *testing.T) (url, token string) {
	t.Helper()
	var env []string
	for _, v := range os.Environ() {
		if !strings.HasPrefix(v, "BOTCORE_") && !strings.HasPrefix(v, "OTEL_") && !strings.HasPrefix(v, "GOWORK=") {
			env = append(env, v)
		}
	}
	bin := filepath.Join(t.TempDir(), "botcore")
	build := exec.Command("go", "build", "-o", bin, "./cmd/botcore")
	build.Dir, build.Env = repo+"server", env
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	cmd := exec.Command(bin, "dev", "--json", "--stop-with-stdin", "--dir", t.TempDir(), "--port", "0")
	cmd.Env = env
	var log bytes.Buffer
	cmd.Stderr = &log
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = in.Close()
		if err := cmd.Wait(); err != nil {
			t.Errorf("botcore dev: %v\n%s", err, &log)
		}
	})
	line, err := bufio.NewReader(out).ReadBytes('\n')
	var info struct{ URL, Token string }
	if err := errors.Join(err, json.Unmarshal(line, &info)); err != nil {
		t.Fatalf("botcore dev doesn't serve: %v\n%s", err, line)
	}
	return info.URL, info.Token
}
