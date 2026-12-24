package conformance

import (
	"encoding/binary"
	"errors"
	"net/http"
	"testing"

	"connectrpc.com/connect"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

// What no retry heals ends a runner when it connects, and what can go away by
// itself doesn't.
func TestConformanceRunnerRefusedAtConnect(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	denied := coded(connect.CodePermissionDenied, botcorev1.ErrorCode_ERROR_CODE_DENIED)
	busy := coded(connect.CodeResourceExhausted, botcorev1.ErrorCode_ERROR_CODE_BUSY)
	away := coded(connect.CodeUnavailable, botcorev1.ErrorCode_ERROR_CODE_UNAVAILABLE)
	nobody := connect.NewError(connect.CodeUnavailable, errors.New("a proxy that finds nobody"))
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		if code := w.start(s, "denied", options{net: network{refusals: []error{denied}}}).exit(); code != 1 {
			t.Errorf("a runner that was denied ended with code %d, want 1", code)
		}
		r := w.start(s, "patient", options{net: network{refusals: []error{busy, away, nobody, busy}}})
		th := w.thread("root", "script")
		th.end(th.run(), "done")
		r.terminate()
	})
}

// The URL is held to one rule, also where the URL parsers of the languages don't
// agree. A runner would try again forever to reach such a botcore.
func TestConformanceURLs(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		var runners []*runner
		wrong := []string{"localhost:8080", "http://127.0.0.999:1", "http://exa<mple", "http://127.0.0.1\u00a0", "http://hos%74:1", "http://127.0.0.1:1/%zz", "http://127.0.0.1:65536"}
		for i, url := range wrong {
			runners = append(runners, w.start(s, string(rune('a'+i)), options{url: url}))
		}
		for i, r := range runners {
			if code := r.exit(); code != 1 {
				t.Errorf("a runner with the URL %q ended with code %d, want 1", wrong[i], code)
			}
		}
	})
}

// botcore says 401 to a token it doesn't know. To an SDK that is denied.
func TestConformanceWrongToken(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		req, err := http.NewRequestWithContext(w.ctx, http.MethodPost, w.d.url+"/botcore.v1.ClientService/GetBot", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		const other = "another-conformance-token"
		req.Header.Set("Authorization", "Bearer "+other)
		req.Header.Set("Content-Type", "application/proto")
		req.Header.Set(versionHeader, protocolVersion)
		res, err := direct.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		if res.StatusCode != http.StatusUnauthorized {
			t.Fatalf("botcore answers a wrong token with %d", res.StatusCode)
		}
		if code := w.start(s, "a", options{token: other}).exit(); code != 1 {
			t.Errorf("a runner with a wrong token ended with code %d, want 1", code)
		}
		if len(s.Client) == 0 {
			return
		}
		c := w.client(s, "c", clientOptions{token: other})
		if got, want := c.ask(nil, "events", op{"thread": "any"}), (failure{Code: "denied"}); got.Error == nil || *got.Error != want {
			t.Errorf("a call with a wrong token gave %s, want %+v", encode(got), want)
		}
		// The app has the wrong token, and not the browser.
		if got, _ := c.request(logins["read"], "GET", "/threads/any/events", "", ""); got != "403 denied" {
			t.Errorf("the BFF with a wrong token: %s", got)
		}
	})
}

// A setting of 0 is the default, and the defaults are the same.
func TestConformanceZeroIsTheDefault(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		r := w.start(s, "a", options{zeros: true})
		th := w.thread("root", "script")
		th.end(th.run(), "done")
		th.idleOn(r) // and isn't given up at once
		r.wiring.mu.Lock()
		hello := r.hello
		r.wiring.mu.Unlock()
		// The only message of the stream, behind a byte of flags and its length.
		if len(hello) < 5 || hello[0] != 0 || int(binary.BigEndian.Uint32(hello[1:5])) != len(hello)-5 {
			t.Fatalf("the runner began with %q", hello)
		}
		var work botcorev1.WorkRequest
		if err := unmarshal(http.Header{}, hello[5:], &work); err != nil {
			t.Fatal(err)
		}
		if got := work.GetMaxTurns(); got != 10 {
			t.Errorf("the runner takes %d threads, want 10", got)
		}
	})
}
