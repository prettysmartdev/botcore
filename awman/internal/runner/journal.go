package runner

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"strings"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// Fits checks that awman, by its status, has what the runtime's configuration
// needs. It is asked when the runner starts, and again for each thread, since
// awman can be another one by then. The error is fit for a thread's log.
func (r *Runtime) Fits(st daemon.Status) error {
	if !r.cfg.Journal {
		return nil
	}
	var missing []string
	need := func(has bool, name string) {
		if !has {
			missing = append(missing, name)
		}
	}
	need(st.Secrets, "command_secrets")
	need(st.Snapshots, "workspace_snapshots")
	need(st.HostAddress != "", "host_access")
	if len(missing) > 0 {
		return fmt.Errorf("the runtime %q has journal = true, and the awman on this machine lacks what that needs (%s): install one that has it, or take journal = true out",
			r.cfg.Name, strings.Join(missing, ", "))
	}
	// Without the journal the agent would do again what it had done, each time
	// the turn runs again.
	if r.o.Journal == nil {
		return fmt.Errorf("the runtime %q has journal = true, and this runner was started without a journal to serve", r.cfg.Name)
	}
	// The journal has what the agents see, so it is served on one address and
	// never on all of the machine.
	if a, err := netip.ParseAddr(st.HostAddress); err != nil || a.WithZone("").Unmap().IsUnspecified() || a.IsMulticast() {
		return fmt.Errorf("the runtime %q has journal = true, and what awman gives as host_access is not the address of one interface", r.cfg.Name)
	}
	return nil
}

// reach asks awman whether it still has what the runner needs, and with a journal
// notes the address on which its sandboxes can reach one. It is asked for each turn:
// awman can be another one since the runner started, and one without leases would
// take the turn's command without a word on the lease that is missing.
func (s *session) reach(ctx context.Context) error {
	st, err := s.rt.api.Status(ctx)
	switch {
	case err != nil && ctx.Err() != nil:
		return context.Cause(ctx)
	case err != nil:
		return fmt.Errorf("asking awman what it can do: %w", clean(err))
	}
	if !st.Leases {
		return errNoLeases
	}
	if missing := st.Missing(); len(missing) > 0 {
		return fmt.Errorf("the awman on this machine lacks what the runner needs (%s): install a newer one, and turn its worker feature on", strings.Join(missing, ", "))
	}
	if err := s.rt.Fits(st); err != nil {
		return err
	}
	s.rt.learn(st)
	s.address = st.HostAddress
	return nil
}

// maxNumber is the highest number that a step of a turn can get. botcore lets a
// turn run a few times, and each run has a few commands at most.
const maxNumber = 50

// numbered is the key of the step with a number. The first has none.
func numbered(key string, n int) string {
	if n > 1 {
		key += "/" + strconv.Itoa(n)
	}
	return key
}

// step runs a step of the runner's own, which is never repeated, and returns
// the number that it got. Without a journal that is always from.
//
// With a journal the turn can run again, and what the runner does for one run
// says nothing about the next: the command of a run that was cut off is over,
// and the refs that it stored may be older than the session is now. So a step
// that an earlier run began, whatever became of it, is passed over, and the
// next number is used.
func (s *session) step(ctx context.Context, t runtime.Turn, key string, from int, fn func(st *runtime.Step, n int) (any, error)) (int, error) {
	for n := from; n <= maxNumber; n++ {
		ran := false
		_, err := t.Step(ctx, numbered(key, n), runtime.Once, func(_ context.Context, st *runtime.Step) (any, error) {
			ran = true
			return fn(st, n)
		})
		var stored *runtime.StepError
		earlier := err == nil || errors.Is(err, core.ErrOutcomeUnknown) || errors.As(err, &stored)
		if ran || !earlier || !s.rt.cfg.Journal {
			return n, err
		}
	}
	return maxNumber, fmt.Errorf("this turn has run too often: its step %q has had %d numbers, and gets no other", key, maxNumber)
}
