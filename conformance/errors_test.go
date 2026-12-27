package conformance

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

const secret = "a message for the app's developers"

// coded is an error of botcore as it travels.
func coded(c connect.Code, code botcorev1.ErrorCode) error {
	err := connect.NewError(c, secret)
	detail, bad := connectproto.NewErrorDetail(&botcorev1.ErrorDetail{Code: code, Message: secret, Fix: secret})
	if bad != nil {
		panic(bad)
	}
	return err.WithDetail(detail)
}

// Every SDK has every code of botcore, says of the same errors that trying again
// can help, and gives them the same status in its BFF.
func TestConformanceErrorCodes(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	tests := []struct {
		name string
		err  error
		want failure
		bff  string // the status and code
		said string // the message
	}{
		{"lease lost", coded(connect.CodeAborted, botcorev1.ErrorCode_ERROR_CODE_LEASE_LOST), failure{Code: "lease_lost"}, "409 lease_lost", "this can't be done now"},
		{"parked", coded(connect.CodeFailedPrecondition, botcorev1.ErrorCode_ERROR_CODE_PARKED), failure{Code: "parked"}, "409 parked", "this can't be done now"},
		{"busy", coded(connect.CodeResourceExhausted, botcorev1.ErrorCode_ERROR_CODE_BUSY), failure{Code: "busy", Retryable: true}, "429 busy", "too much is waiting; try again later"},
		{"denied", coded(connect.CodePermissionDenied, botcorev1.ErrorCode_ERROR_CODE_DENIED), failure{Code: "denied"}, "403 denied", "this login may not do that"},
		{"not found", coded(connect.CodeNotFound, botcorev1.ErrorCode_ERROR_CODE_NOT_FOUND), failure{Code: "not_found"}, "404 not_found", "there is no such thing, or this login may not see it"},
		{"unsupported version", coded(connect.CodeFailedPrecondition, botcorev1.ErrorCode_ERROR_CODE_UNSUPPORTED_VERSION), failure{Code: "unsupported_version"}, "409 unsupported_version", "this can't be done now"},
		{"outcome unknown", coded(connect.CodeFailedPrecondition, botcorev1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN), failure{Code: "outcome_unknown"}, "409 outcome_unknown", "this can't be done now"},
		{"invalid", coded(connect.CodeInvalidArgument, botcorev1.ErrorCode_ERROR_CODE_INVALID), failure{Code: "invalid"}, "400 invalid", "botcore can't take this request"},
		{"limit exceeded", coded(connect.CodeFailedPrecondition, botcorev1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED), failure{Code: "limit_exceeded"}, "409 limit_exceeded", "a limit is reached"},
		{"has children", coded(connect.CodeFailedPrecondition, botcorev1.ErrorCode_ERROR_CODE_HAS_CHILDREN), failure{Code: "has_children"}, "409 has_children", "the thread has children"},
		{"internal", coded(connect.CodeInternal, botcorev1.ErrorCode_ERROR_CODE_INTERNAL), failure{Code: "internal"}, "500 internal", "internal error"},
		{"a code of a later botcore", coded(connect.CodeUnavailable, 99), failure{Code: "internal"}, "500 internal", "internal error"},
		// botcore was reached, and its database was not.
		{"unavailable", coded(connect.CodeUnavailable, botcorev1.ErrorCode_ERROR_CODE_UNAVAILABLE), failure{Code: "unavailable", Retryable: true}, "503 unavailable", "the service is not available right now; try again later"},
		// Something on the way says so, such as a proxy.
		{"unreachable", connect.NewError(connect.CodeUnavailable, secret), failure{Retryable: true, Unreachable: true}, "503 unavailable", "the service is not available right now; try again later"},
	}
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		login := &grant{Scope: []string{"acme", "eng"}, Verbs: []string{"read", "write"}}
		for _, tt := range tests {
			// Without a key, a submit is tried once.
			c.relay.fail(tt.err, 1)
			if got := c.ask(nil, "submit", op{"thread": th.id, "text": "[]"}); got.Error == nil || *got.Error != tt.want {
				t.Errorf("%s: the submit gave %s, want the error %+v", tt.name, encode(got), tt.want)
			}
			c.relay.fail(tt.err, 1)
			got, body := c.request(login, "POST", "/threads/"+th.id+"/submit", "application/json", `{"text":"[]"}`)
			if !strings.Contains(string(body), `"message":"`+tt.said+`"`) {
				t.Errorf("%s: the BFF says %s, want %q", tt.name, body, tt.said)
			}
			if got != tt.bff {
				t.Errorf("%s: the BFF answers %s, want %s", tt.name, got, tt.bff)
			}
		}

		// What is safe to repeat goes on by itself while the database is away.
		busy, away := tests[2].err, tests[len(tests)-2].err
		c.relay.fail(away, 2)
		same(t, "the log", c.do("events", op{"thread": th.id}), op{"events": []op{}, "last_seq": 0})
		if n := c.relay.left(); n != 0 {
			t.Errorf("the log was read with %d failures to come", n)
		}
		c.follow("all", nil, op{"selector": op{"thread": th.id}})
		live := func(u updated) bool { return u.Type == "checkpoint" && u.Live }
		c.awaitUpdate("all", "its place", live)
		browser := c.listen(*login, "thread="+th.id, "")
		browser.await("its place", func(e sse) bool { return e.name == "checkpoint" && strings.Contains(e.data, "true") })
		w.start(s, "a", options{})
		// A reader comes back too when the token has too many streams for a moment, as
		// after a restart of botcore.
		for _, refusal := range []error{away, busy} {
			c.relay.fail(refusal, 4)
			c.relay.cut()
			w.until("the readers to try again", func() bool { return c.relay.left() == 0 })
			turn := th.run()
			th.end(turn, "done")
			c.awaitUpdate("all", "the new turn", func(u updated) bool { return u.Type == "event" && strings.Contains(string(u.Event), turn) })
			browser.await("the new turn", func(e sse) bool { return strings.Contains(e.data, turn) })
		}

		// The first call is the caller's to repeat.
		c.relay.fail(busy, 1)
		c.follow("first", nil, op{"selector": op{"thread": th.id}})
		if got := c.awaitEnd("first"); got != "busy" {
			t.Errorf("a first subscribe while botcore is busy ended with %q", got)
		}
		c.stop()
	})
}

// A proxy that has a time limit for a call ends a stream with a reset, as often as it
// likes. A subscription goes on from its place then, without a gap or a repeat. An
// internal error that botcore returns ends it.
func TestConformanceStreamsThatAProxyResets(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{tls: true})
		th := w.thread("root", "script")
		c.follow("all", nil, op{"selector": op{"thread": th.id}, "start": "beginning"})
		w.start(s, "a", options{})
		for range 4 {
			turn := th.run()
			th.end(turn, "done")
			c.relay.reset() // some of the turn may have come
			c.awaitUpdate("all", "the end of the turn", func(u updated) bool {
				return u.Type == "event" && strings.Contains(string(u.Event), turn) && strings.Contains(string(u.Event), "turn.ended")
			})
			c.relay.reset() // all of it has
		}
		got := w.seen("the subscription")
		for _, f := range c.said("all") {
			if f.Update != nil && f.Update.Type == "event" {
				got.event(f.Update.Event)
			}
		}
		if want := len(th.events()); len(got.seqs) != want {
			t.Errorf("it saw %d events of %d", len(got.seqs), want)
		}

		c.relay.fail(coded(connect.CodeInternal, botcorev1.ErrorCode_ERROR_CODE_INTERNAL), 1)
		c.relay.reset()
		if end := c.awaitEnd("all"); end != "internal" {
			t.Errorf("after an internal error of botcore it ended with %q", end)
		}
		c.stop()
	})
}
