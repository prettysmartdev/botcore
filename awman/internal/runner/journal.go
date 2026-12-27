package runner

import (
	"context"
	"fmt"
	"net/netip"
	"strings"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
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
	// The journal has what the agents see, so it is served on one address and
	// never on all of the machine.
	if a, err := netip.ParseAddr(st.HostAddress); err != nil || a.IsUnspecified() || a.IsMulticast() {
		return fmt.Errorf("the runtime %q has journal = true, and what awman gives as host_access is not the address of one interface", r.cfg.Name)
	}
	return nil
}

// reach asks awman whether it still has what a journal needs, and notes the
// address on which its sandboxes can reach one.
func (s *session) reach(ctx context.Context) error {
	if !s.rt.cfg.Journal {
		return nil
	}
	st, err := s.rt.api.Status(ctx)
	switch {
	case err != nil && ctx.Err() != nil:
		return context.Cause(ctx)
	case err != nil:
		return fmt.Errorf("asking awman what it can do: %w", clean(err))
	}
	if err := s.rt.Fits(st); err != nil {
		return err
	}
	s.address = st.HostAddress
	return nil
}
