package wire_test

import (
	"errors"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

// The same lists are in the test of the SDK for TypeScript.
func TestURLs(t *testing.T) {
	for _, url := range []string{
		"http://localhost:8080", "https://botcore.example.com", "https://botcore.example.com/", "http://proxy/under/a/path", "HTTP://LOCALHOST:8080", "http://[::1]:8080", "http://user:pass@botcore", "http://a:65535", "http://a:", "http://a.b-c_d./%7e<{", "http://1.2.3.4", "http://a.1b", "http://[::ffff:1.2.3.4]/",
	} {
		if err := wire.New(wire.Options{URL: url}).Err(); err != nil {
			t.Errorf("%q: %v", url, err)
		}
	}
	for _, url := range []string{
		"", "localhost", "localhost:8080", "127.0.0.1:8080", "//localhost:8080", "/botcore", "http:localhost:8080", "http://", "http:///botcore", "http://:8080", "http://a:port", "http://a:65536", "ftp://a", "unix:///tmp/botcore.sock", "tcp://localhost:8080", "postgres://localhost/botcore", "http://a?x=1", "http://a#x", "http://a b", "http://a\\b", "http://a\n", " http://a", "http://1.2.3.999", "http://1.2.3", "http://01.2.3.4", "http://1.2.3.4.", "http://0x7f.1", "http://a.0x", "http://exa<mple", "http://a^b", "http://a\u00a0", "http://a\u00e9", "http://a/\u00e9", "http://a/\x7f", "http://hos%74:1", "http://a/%zz", "http://a/%", "http://a%b@c", "http://a@b@c", "http://[::1", "http://[::1%25eth0]", "http://[1.2.3.4]", "http://[:::]", "http://[a]",
	} {
		c := wire.New(wire.Options{URL: url})
		want := &core.Error{Code: core.CodeInvalid}
		if err := c.Err(); !errors.Is(err, want) {
			t.Errorf("%q: %v", url, err)
			continue // the calls would try to connect
		}
		// Every kind of call fails at once, also those that are tried again when
		// botcore can't be reached.
		begun := time.Now()
		_, submit := c.Submit(t.Context(), wire.Submit{Thread: "th"})
		_, _, events := c.ListEvents(t.Context(), "th", 0, 0)
		for call, err := range map[string]error{
			"submit": submit, "events": events, "commit": c.Held(wire.Lease{}, time.Minute).CommitStep(t.Context(), wire.Commit{}, true),
			"subscribe": c.WithGrant(core.Grant{}).Subscribe(t.Context(), wire.Subscribe{}, func(wire.Update) bool { return true }),
			"work":      c.Work(t.Context(), wire.Hello{}, wire.Notices{}),
		} {
			if !errors.Is(err, want) {
				t.Errorf("%s with the URL %q: %v", call, url, err)
			}
		}
		if took := time.Since(begun); took > 4*time.Second {
			t.Errorf("%q: the calls failed after %v", url, took)
		}
	}
	if err := wire.New(wire.Options{Handler: wiretest.New(t, wiretest.Hooks{}).Handler}).Err(); err != nil {
		t.Errorf("in memory: %v", err)
	}
}
