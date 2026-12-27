//go:build unix

package runner

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// provider answers aw's model component like the API that it is for. In each turn
// it has a shell command run, then has a file read, and then is done.
type provider struct {
	t *testing.T

	mu    sync.Mutex
	asked []string // the bodies
	// hold is called with the number of the answer in the turn, before it.
	hold func(n int)
}

func (p *provider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var in struct {
		Messages []struct {
			Role    string
			Content json.RawMessage
		}
	}
	if err := json.Unmarshal(body, &in); err != nil {
		p.t.Error(err)
	}
	n := 0
	for i := len(in.Messages) - 1; i >= 0; i-- {
		if in.Messages[i].Role != "user" {
			continue
		}
		if !strings.Contains(string(in.Messages[i].Content), `"tool_result"`) {
			break
		}
		n++
	}
	p.mu.Lock()
	p.asked = append(p.asked, string(body))
	hold := p.hold
	p.mu.Unlock()
	if hold != nil {
		hold(n)
	}
	calls := []string{`{"command":"echo one >> ledger; sleep 0.3"}`, `{"path":"ledger"}`}
	names, stop := []string{"shell", "read_file"}, "tool_use"
	block, delta := `{"type":"text","text":""}`, `{"type":"text_delta","text":"All done."}`
	if n < len(calls) {
		in, _ := json.Marshal(calls[n])
		block = fmt.Sprintf(`{"type":"tool_use","id":"toolu_%d","name":%q,"input":{}}`, n+1, names[n])
		delta = fmt.Sprintf(`{"type":"input_json_delta","partial_json":%s}`, in)
	} else {
		stop = "end_turn"
	}
	w.Header().Set("Content-Type", "text/event-stream")
	for _, e := range []string{
		`{"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"m","content":[],"stop_reason":null,"usage":{"input_tokens":1,"output_tokens":1}}}`,
		`{"type":"content_block_start","index":0,"content_block":` + block + `}`,
		`{"type":"content_block_delta","index":0,"delta":` + delta + `}`,
		`{"type":"content_block_stop","index":0}`,
		`{"type":"message_delta","delta":{"stop_reason":"` + stop + `","stop_sequence":null},"usage":{"output_tokens":1}}`,
		`{"type":"message_stop"}`,
	} {
		kind := strings.Split(e, `"`)[3]
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, e)
	}
}

func (p *provider) last() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.asked[len(p.asked)-1]
}

// TestRealAw has the real aw as the agent. BOTCORE_TEST_AW names a checkout of it
// that is built, with its components:
//
//	cargo build -p aw, and the components for wasm32-wasip3 in release
func TestRealAw(t *testing.T) {
	aw := os.Getenv("BOTCORE_TEST_AW")
	if aw == "" {
		t.Skip("BOTCORE_TEST_AW names no checkout of aw")
	}
	components := filepath.Join(aw, "target", "wasm32-wasip3", "release")
	cache := t.TempDir() // it takes aw a while to compile its components
	for name, tc := range map[string]struct {
		// kill has the sandbox killed at a moment.
		kill   func(x *hosted, p *provider, dir string, kill func())
		starts int
		cutOff bool
	}{
		"one turn": {func(*hosted, *provider, string, func()) {}, 1, false},
		"killed at the model": {func(_ *hosted, p *provider, _ string, kill func()) {
			var once sync.Once
			p.hold = func(n int) {
				if n == 1 {
					once.Do(kill)
				}
			}
		}, 2, false},
		"killed in the shell": {func(x *hosted, _ *provider, dir string, kill func()) {
			go func() {
				for x.t.Context().Err() == nil {
					if _, err := os.Stat(filepath.Join(dir, "ledger")); err == nil {
						kill()
						return
					}
					time.Sleep(time.Millisecond)
				}
			}()
		}, 2, true},
	} {
		t.Run(name, func(t *testing.T) {
			p := &provider{t: t}
			model := httptest.NewServer(p)
			defer model.Close()
			home, dir := t.TempDir(), t.TempDir()
			// aw trusts a manifest of its home that is named, and no path.
			manifest := filepath.Join(home, "manifests", "journaled.toml")
			if err := os.Mkdir(filepath.Dir(manifest), 0o700); err != nil {
				t.Fatal(err)
			}
			x := startHosted(t, setup{o: Options{SnapshotWait: 20 * time.Second}})
			if err := x.h.Listen("127.0.0.1"); err != nil {
				t.Fatal(err)
			}
			at := x.h.Addr().String()
			hook := func(name, kind, file, config, permissions string) string {
				return fmt.Sprintf("[[hook]]\nname = %q\n%spath = %q\n%spermissions = { %s }\n\n", name, kind, filepath.Join(components, file), config, permissions)
			}
			text := "[aw]\nmanifest = 1\n\n" +
				hook("journal", "", "aw_journal.wasm", fmt.Sprintf("config = { url = %q, token = { env = %q }, history = true }\n", "http://"+at, TokenSecret),
					fmt.Sprintf("http = [%q], schemes = [\"http\"]", at)) +
				hook("model", "kind = \"model\"\n", "aw_model_anthropic.wasm", fmt.Sprintf("config = { model = \"m\", api_key = { env = \"MODEL_KEY\" }, base_url = %q }\n", model.URL),
					fmt.Sprintf("http = [%q], schemes = [\"http\"]", strings.TrimPrefix(model.URL, "http://"))) +
				hook("fs", "kind = \"tools\"\n", "aw_tools_fs.wasm", "", `fs = [{ host = "{cwd}", mode = "rw" }]`) +
				hook("shell", "kind = \"tools\"\n", "aw_tools_shell.wasm", "", `process = ["sh"], env = ["PATH", "HOME"], fs = [{ host = "{cwd}", mode = "rw" }]`)
			if err := os.WriteFile(manifest, []byte(text), 0o600); err != nil {
				t.Fatal(err)
			}
			x.d.Look(func(string) (string, bool) {
				b, err := os.ReadFile(filepath.Join(dir, "ledger"))
				return string(b), err == nil
			})
			x.d.Agent(daemontest.Process(func(run *daemontest.Run) (*exec.Cmd, error) {
				cmd := exec.Command(filepath.Join(aw, "target", "debug", "aw"), "-p", run.Prompt, "--approval", "allow-all")
				cmd.Dir = dir
				cmd.Env = append(os.Environ(), "HOME="+home, "AW_HOME="+home, "AW_CACHE_DIR="+cache, "AW_DEV_COMPONENTS="+components, "MODEL_KEY=k")
				for k, v := range run.Env {
					cmd.Env = append(cmd.Env, k+"="+v)
				}
				return cmd, nil
			}))
			tc.kill(x, p, dir, func() {
				for _, id := range x.d.Alive() {
					x.d.KillSandbox(id)
				}
			})
			turn := x.Submit("first prompt")
			var end runtimetest.End
			for limit := time.Now().Add(3 * time.Minute); ; time.Sleep(10 * time.Millisecond) {
				if x.state(turn, "awman/end") == "done" || time.Now().After(limit) {
					end = x.Wait(turn)
					break
				}
			}
			if end.Status != runtimetest.Done || x.d.Starts("first prompt") != tc.starts {
				t.Fatalf("the turn ended as %+v after %d starts", end, x.d.Starts("first prompt"))
			}
			if b, _ := os.ReadFile(filepath.Join(dir, "ledger")); string(b) != "one\n" {
				t.Errorf("the shell command's file is %q", b)
			}
			if got := strings.Contains(p.last(), cutOff); got != tc.cutOff {
				t.Errorf("the model was told of a cut-off call: %v, want %v", got, tc.cutOff)
			}
			if got := find[Text](x.fixture, turn, EventMessage); got.Text != "All done." {
				t.Errorf("the message is %q", got.Text)
			}
			if tc.starts > 1 {
				return
			}
			x.must("second prompt")
			for _, want := range []string{"first prompt", "echo one", "toolu_2", "All done.", "second prompt"} {
				if !strings.Contains(p.last(), want) {
					t.Errorf("the second turn's model was not told %q: %s", want, p.last())
				}
			}
		})
	}
}
