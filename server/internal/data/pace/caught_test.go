package pace

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestCaught(t *testing.T) {
	var out strings.Builder
	log := slog.New(slog.NewTextHandler(&out, nil))
	if err := Caught(log, "a thing", func() error { return nil }); err != nil {
		t.Errorf("got %v; want no error", err)
	}
	if err := Caught(log, "a thing", func() error { return errLook }); err != errLook {
		t.Errorf("got %v; want what the function returned", err)
	}
	if out.Len() > 0 {
		t.Errorf("logged %q; want nothing", out.String())
	}
	err := Caught(log, "a thing", func() error { panic(errLook) }, "thread", "t1")
	if !errors.Is(err, ErrCaught) || errors.Is(err, errLook) {
		t.Errorf("got %v; want ErrCaught alone", err)
	}
	line := out.String()
	for _, want := range []string{"level=ERROR", "a mistake in botcore was caught", `doing="a thing"`, "thread=t1", errLook.Error(), "TestCaught"} {
		if !strings.Contains(line, want) {
			t.Errorf("logged %q; want %q in it", line, want)
		}
	}
	if strings.Count(line, "\n") != 1 {
		t.Errorf("logged %q; want one line", line)
	}
}

// A look with a mistake counts as one that failed, and the next comes as usual.
func TestPollerGoesOnAfterAMistake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var out strings.Builder
		p := Poller{Every: 10 * time.Second, Doing: "looking", Log: slog.New(slog.NewTextHandler(&out, nil))}
		got := looks(t, p, 25*time.Second, func(_ context.Context, n int) (bool, error) {
			if n == 1 {
				panic("no luck")
			}
			return false, nil
		})
		wantLooks(t, got, 0, 10*time.Second, 20*time.Second)
		if n := strings.Count(out.String(), "doing=looking"); n != 1 {
			t.Errorf("%d lines in %q; want 1", n, out.String())
		}
	})
}
