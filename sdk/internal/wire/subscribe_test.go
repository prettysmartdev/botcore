package wire_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// feeds is a botcore whose Subscribe follows a script: each call runs the next
// function.
type feeds struct {
	botcorev1connect.UnimplementedClientServiceHandler
	mu     sync.Mutex
	asked  []*botcorev1.SubscribeRequest
	script []func(send func(cursor string, seq int64)) error
}

func (f *feeds) Subscribe(_ context.Context, req *connect.Request[botcorev1.SubscribeRequest], s *connect.ServerStream[botcorev1.SubscribeResponse]) error {
	f.mu.Lock()
	n := len(f.asked)
	f.asked = append(f.asked, req.Msg)
	f.mu.Unlock()
	return f.script[min(n, len(f.script)-1)](func(cursor string, seq int64) {
		m := &botcorev1.SubscribeResponse{Cursor: cursor}
		if seq > 0 {
			m.Message = &botcorev1.SubscribeResponse_Event{Event: &botcorev1.Event{ThreadId: "th", Seq: seq, Type: "new.kind"}}
		}
		_ = s.Send(m)
	})
}

func serveFeeds(t *testing.T, f *feeds) *wire.Conn {
	_, h := botcorev1connect.NewClientServiceHandler(f)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return wire.New(wire.Options{URL: srv.URL, Token: "secret"})
}

// A subscription goes on from its last cursor, however its connection ends.
func TestSubscribeGoesOn(t *testing.T) {
	down := connect.NewError(connect.CodeUnavailable, errors.New("stopping"))
	f := &feeds{script: []func(func(string, int64)) error{
		func(func(string, int64)) error { return down }, // before anything came
		func(send func(string, int64)) error { send("1.1", 0); send("1.2", 1); return nil },
		func(send func(string, int64)) error { send("1.2", 0); return down },
		func(send func(string, int64)) error { send("1.3", 2); send("1.4", 3); <-t.Context().Done(); return nil },
	}}
	c := serveFeeds(t, f)
	var seqs []int64
	sel := wire.Selector{AnyOf: []wire.Selector{{Under: core.Scope{"acme", "eng"}}, {Tree: "root"}, {Thread: "th"}}}
	err := c.Subscribe(t.Context(), wire.Subscribe{Selector: sel, Beginning: true}, func(u wire.Update) bool {
		if u.Event != nil {
			seqs = append(seqs, u.Event.Seq)
		}
		return u.Cursor != "1.4"
	})
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "events", seqs, []int64{1, 2, 3})
	var cursors, starts []string
	for _, r := range f.asked {
		cursors, starts = append(cursors, r.GetCursor()), append(starts, r.GetStart().String())
	}
	equal(t, "cursors", cursors, []string{"", "", "1.2", "1.2"})
	equal(t, "starts", strings.Join(starts[:3], " "),
		"SUBSCRIBE_START_BEGINNING SUBSCRIBE_START_BEGINNING SUBSCRIBE_START_NOW")
	parts := f.asked[0].GetSelector().GetAnyOf().GetSelectors()
	if len(parts) != 3 || len(parts[0].GetUnder().GetTiers()) != 2 || parts[1].GetTreeId() != "root" || parts[2].GetThreadId() != "th" {
		t.Errorf("selector %v", f.asked[0].GetSelector())
	}
}

// refuse is botcore's own error.
func refuse(t *testing.T, code botcorev1.ErrorCode) error {
	t.Helper()
	err := connect.NewError(connect.CodeUnknown, errors.New("no"))
	d, bad := connect.NewErrorDetail(&botcorev1.ErrorDetail{Code: code})
	if bad != nil {
		t.Fatal(bad)
	}
	err.AddDetail(d)
	return err
}

// All readers of an instance that stops come to the next one at once, which can
// have too many streams for a moment.
func TestSubscribeGoesOnWhenBotcoreIsBusy(t *testing.T) {
	busy := func(func(string, int64)) error { return refuse(t, botcorev1.ErrorCode_ERROR_CODE_BUSY) }
	away := func(func(string, int64)) error { return refuse(t, botcorev1.ErrorCode_ERROR_CODE_UNAVAILABLE) }
	f := &feeds{script: []func(func(string, int64)) error{
		func(send func(string, int64)) error { send("1.1", 1); return nil },
		busy, away,
		func(send func(string, int64)) error { send("1.2", 2); <-t.Context().Done(); return nil },
	}}
	var seqs []int64
	err := serveFeeds(t, f).Subscribe(t.Context(), wire.Subscribe{}, func(u wire.Update) bool {
		seqs = append(seqs, u.Event.Seq)
		return u.Event.Seq < 2
	})
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "events", seqs, []int64{1, 2})
	equal(t, "the last cursor", f.asked[3].GetCursor(), "1.1")
}

func TestSubscribeEnds(t *testing.T) {
	all := func(wire.Update) bool { return true }
	// A refusal isn't tried again, and neither is a first call while botcore is busy.
	for code, want := range map[botcorev1.ErrorCode]error{
		botcorev1.ErrorCode_ERROR_CODE_NOT_FOUND: core.ErrNotFound, botcorev1.ErrorCode_ERROR_CODE_BUSY: core.ErrBusy,
	} {
		f := &feeds{script: []func(func(string, int64)) error{func(func(string, int64)) error { return refuse(t, code) }}}
		if err := serveFeeds(t, f).Subscribe(t.Context(), wire.Subscribe{}, all); !errors.Is(err, want) || len(f.asked) != 1 {
			t.Errorf("got %v after %d calls, want %v", err, len(f.asked), want)
		}
	}
	// So does the end of the caller's context, with its cause.
	why := errors.New("enough")
	ctx, cancel := context.WithCancelCause(t.Context())
	f := &feeds{script: []func(func(string, int64)) error{func(send func(string, int64)) error { send("1.1", 0); <-ctx.Done(); return nil }}}
	err := serveFeeds(t, f).Subscribe(ctx, wire.Subscribe{}, func(wire.Update) bool { cancel(why); return true })
	if !errors.Is(err, why) {
		t.Errorf("got %v; want %v", err, why)
	}
	// Nothing to talk to.
	if err := wire.New(wire.Options{URL: "http://127.0.0.1:1"}).Subscribe(t.Context(), wire.Subscribe{}, all); !wire.IsTransport(err) {
		t.Errorf("without a botcore: %v", err)
	}
}

// Readers that lost their connection at the same moment come back spread over the
// whole of a second, and over more if that fails. The same numbers are in the
// test of the SDK for TypeScript.
func TestReaderDelay(t *testing.T) {
	for try, limit := range map[int]time.Duration{0: time.Second, 1: 2 * time.Second, 2: 4 * time.Second, 3: 5 * time.Second, 4: 5 * time.Second, 1000: 5 * time.Second} {
		for _, random := range []float64{0, 0.25, 0.5, 0.75} {
			want := time.Duration(random * float64(limit))
			if got := wire.ReaderDelay(try, func() float64 { return random }); got != want {
				t.Errorf("attempt %d with %v waits %v, want %v", try, random, got, want)
			}
		}
	}
}

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got %#v\nwant %#v", what, got, want)
	}
}
