package wire

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// A call that insists goes on until there is a definite answer. Internal errors
// count as one after a minute without anything else.
func TestInsist(t *testing.T) {
	unreachable := &TransportError{Err: errors.New("gone")}
	for _, tc := range []struct {
		name string
		// answer is what botcore says at a time after the first call.
		answer   func(after time.Duration) error
		want     error
		min, max time.Duration
	}{
		{"it is back after an hour", func(after time.Duration) error {
			if after < time.Hour {
				return unreachable
			}
			return nil
		}, nil, time.Hour, time.Hour + 2*time.Second},
		{"it is unavailable and busy for an hour", func(after time.Duration) error {
			switch {
			case after < time.Minute:
				return core.ErrBusy
			case after < time.Hour:
				return core.ErrUnavailable
			}
			return nil
		}, nil, time.Hour, time.Hour + 2*time.Second},
		{"refused", func(time.Duration) error { return core.ErrDenied }, core.ErrDenied, 0, 0},
		{"lost after a while", func(after time.Duration) error {
			if after < time.Hour {
				return unreachable
			}
			return core.ErrLeaseLost
		}, core.ErrLeaseLost, time.Hour, time.Hour + 2*time.Second},
		{"internal errors only", func(time.Duration) error { return core.ErrInternal }, core.ErrInternal, time.Minute, time.Minute + 2*time.Second},
		{"internal errors, and an outage in between", func(after time.Duration) error {
			if after > 50*time.Second && after < 100*time.Second {
				return unreachable
			}
			return core.ErrInternal
		}, core.ErrInternal, 160 * time.Second, 163 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				began := time.Now()
				var last time.Time
				call := func(context.Context, *connect.Request[int]) (*connect.Response[int], error) {
					last = time.Now()
					if err := tc.answer(time.Since(began)); err != nil {
						return nil, asConnect(t, err)
					}
					return connect.NewResponse(new(int)), nil
				}
				_, sent, err := insist(t.Context(), insisting(slog.DiscardHandler), "Call", call, new(int))
				if !errors.Is(err, tc.want) || (tc.want == nil) != (err == nil) {
					t.Errorf("got %v; want %v", err, tc.want)
				}
				if took := time.Since(began); took < tc.min || took > tc.max {
					t.Errorf("it took %s; want between %s and %s", took, tc.min, tc.max)
				}
				if !sent.Equal(last) {
					t.Errorf("the last attempt was sent at %s, and it says %s", last, sent)
				}
			})
		})
	}
	t.Run("the caller stops", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			stopping := errors.New("stopping")
			ctx, cancel := context.WithCancelCause(t.Context())
			time.AfterFunc(time.Hour, func() { cancel(stopping) })
			_, _, err := insist(ctx, insisting(slog.DiscardHandler), "Call", func(ctx context.Context, _ *connect.Request[int]) (*connect.Response[int], error) {
				<-ctx.Done() // a connection that swallows everything
				return nil, connect.NewError(connect.CodeDeadlineExceeded, ctx.Err())
			}, new(int))
			if !errors.Is(err, stopping) {
				t.Errorf("got %v; want the reason", err)
			}
		})
	})
}

func insisting(to slog.Handler) *Held {
	return &Held{conn: &Conn{}, limit: time.Minute, log: slog.New(to)}
}

// A call that waits says so in the log, less and less often, and a short outage isn't
// worth a word.
func TestInsistWarns(t *testing.T) {
	for _, tc := range []struct {
		outage time.Duration
		want   []time.Duration // when it warns, give or take a few seconds
	}{
		{8 * time.Second, nil},
		{40 * time.Minute, []time.Duration{10 * time.Second, 30 * time.Second, 70 * time.Second, 150 * time.Second, 310 * time.Second, 630 * time.Second, 1230 * time.Second, 1830 * time.Second}},
	} {
		t.Run(tc.outage.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				began := time.Now()
				var got []time.Duration
				log := warnings(func(r slog.Record) {
					got = append(got, time.Since(began))
					fields := map[string]any{}
					r.Attrs(func(a slog.Attr) bool { fields[a.Key] = a.Value.Any(); return true })
					if fields["call"] != "Call" || fields["error"] == nil || r.Level != slog.LevelWarn {
						t.Errorf("logged %v %s %v", r.Level, r.Message, fields)
					}
				})
				_, _, err := insist(t.Context(), insisting(log), "Call", func(context.Context, *connect.Request[int]) (*connect.Response[int], error) {
					if time.Since(began) < tc.outage {
						return nil, connect.NewError(connect.CodeUnavailable, errors.New("gone"))
					}
					return connect.NewResponse(new(int)), nil
				}, new(int))
				if err != nil {
					t.Error(err)
				}
				if !slices.EqualFunc(got, tc.want, func(a, b time.Duration) bool { return a >= b && a < b+10*time.Second }) {
					t.Errorf("warned after %v, want %v", got, tc.want)
				}
			})
		})
	}
}

// warnings is a log that gives every entry to a function.
type warnings func(slog.Record)

func (w warnings) Enabled(context.Context, slog.Level) bool      { return true }
func (w warnings) Handle(_ context.Context, r slog.Record) error { w(r); return nil }
func (w warnings) WithAttrs([]slog.Attr) slog.Handler            { return w }
func (w warnings) WithGroup(string) slog.Handler                 { return w }

// asConnect is err as it arrives from botcore.
func asConnect(t *testing.T, err error) error {
	code, ok := map[error]botcorev1.ErrorCode{
		core.ErrBusy:        botcorev1.ErrorCode_ERROR_CODE_BUSY,
		core.ErrUnavailable: botcorev1.ErrorCode_ERROR_CODE_UNAVAILABLE,
		core.ErrDenied:      botcorev1.ErrorCode_ERROR_CODE_DENIED,
		core.ErrLeaseLost:   botcorev1.ErrorCode_ERROR_CODE_LEASE_LOST,
		core.ErrInternal:    botcorev1.ErrorCode_ERROR_CODE_INTERNAL,
	}[err]
	if !ok {
		return connect.NewError(connect.CodeUnavailable, err)
	}
	ce := connect.NewError(connect.CodeUnknown, err)
	d, bad := connect.NewErrorDetail(&botcorev1.ErrorDetail{Code: code})
	if bad != nil {
		t.Fatal(bad)
	}
	ce.AddDetail(d)
	return ce
}
