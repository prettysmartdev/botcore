package runner

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/core"
)

// An error that names where botcore is must not reach the thread's log. It
// keeps its kind, so that the SDK can still tell what happened.
func TestUnreached(t *testing.T) {
	s := &session{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	dial := &net.OpError{Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.IPv4(10, 1, 2, 3), Port: 8443}, Err: errors.New("connection refused")}
	for name, err := range map[string]error{
		"network":     fmt.Errorf("can't reach botcore: unavailable: %w", dial),
		"unavailable": fmt.Errorf("botcore at 10.1.2.3:8443: %w", core.ErrUnavailable),
	} {
		got := s.unreached(err)
		if strings.Contains(got.Error(), "10.1.2.3") || strings.Contains(got.Error(), "8443") {
			t.Errorf("%s: the error still names the address: %v", name, got)
		}
		if !errors.Is(got, err) {
			t.Errorf("%s: the error lost its kind", name)
		}
	}
	for _, err := range []error{nil, core.ErrLeaseLost, core.ErrCancelled, errRerun, errors.New("the agent's command failed in awman (x)")} {
		if got := s.unreached(err); got != err {
			t.Errorf("unreached(%v) = %v, want it as it is", err, got)
		}
	}
}
