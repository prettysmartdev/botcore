package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func TestDBErr(t *testing.T) {
	live := context.Background()
	done, cancel := context.WithCancel(live)
	cancel()
	code := func(c string) error {
		return fmt.Errorf("append: %w", &pgconn.PgError{Severity: "ERROR", Code: c, Message: "driver text"})
	}
	other := errors.New("other")
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want error // nil: passed through as it is
	}{
		{"08006", live, code("08006"), model.ErrUnavailable},
		{"57P01", live, code("57P01"), model.ErrUnavailable},
		{"57P02", live, code("57P02"), model.ErrUnavailable},
		{"57P03", live, code("57P03"), model.ErrUnavailable},
		{"57P05", live, code("57P05"), model.ErrUnavailable},
		{"25P03", live, code("25P03"), model.ErrUnavailable},
		{"53300", live, code("53300"), model.ErrUnavailable},
		{"40001", live, code("40001"), model.ErrUnavailable},
		{"40P01", live, code("40P01"), model.ErrUnavailable},
		{"connect", live, &pgconn.ConnectError{}, model.ErrUnavailable},
		{"network", live, fmt.Errorf("read: %w", &net.OpError{Op: "read", Err: other}), model.ErrUnavailable},
		{"EOF", live, fmt.Errorf("read: %w", io.EOF), model.ErrUnavailable},
		{"unexpected EOF", live, io.ErrUnexpectedEOF, model.ErrUnavailable},
		{"conn closed", live, pgconn.ErrConnClosed, model.ErrUnavailable},

		{"22021", live, code("22021"), model.ErrInvalid},
		{"22P05", live, code("22P05"), model.ErrInvalid},
		{"22P02", live, code("22P02"), model.ErrInvalid},
		{"22003", live, code("22003"), model.ErrInvalid},
		{"54000", live, code("54000"), model.ErrInvalid},

		{"unique violation", live, code("23505"), nil},
		{"undefined table", live, code("42P01"), nil},
		{"statement timeout", live, code("57014"), nil},
		{"cancelled", done, context.Canceled, nil},
		{"network error after a cancel", done, &net.OpError{Op: "read", Err: other}, nil},
		{"a narrower deadline", live, context.DeadlineExceeded, nil},
		{"already classified", live, fmt.Errorf("%w: %w", model.ErrUnavailable, io.EOF), nil},
		{"lease lost", live, model.ErrLeaseLost, nil},
		{"other", live, other, nil},
	} {
		got := dbErr(tc.ctx, tc.err)
		if tc.want == nil {
			if got != tc.err {
				t.Errorf("%s: got %v; want it unchanged", tc.name, got)
			}
			continue
		}
		if !errors.Is(got, tc.want) {
			t.Errorf("%s: got %v; want %v", tc.name, got, tc.want)
		}
		if tc.want == model.ErrInvalid && (strings.Contains(got.Error(), "driver text") || strings.Contains(got.Error(), "SQLSTATE")) {
			t.Errorf("%s: the message has the driver's text: %v", tc.name, got)
		}
	}
	if err := dbErr(live, nil); err != nil {
		t.Errorf("no error became %v", err)
	}
}
