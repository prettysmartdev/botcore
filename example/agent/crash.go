package agent

import (
	"log/slog"
	"math/rand/v2"
	"os"
	"strconv"
	"syscall"
)

// CrashHooks makes the process kill itself at the agent's marked points, for
// the failure tests. EXAMPLE_CRASH_RATE is the probability at each point, and
// EXAMPLE_CRASH_AFTER_CHARGE_RATE the one right after the charge. Without them
// it does nothing.
func CrashHooks(getenv func(string) string, log *slog.Logger) Hooks {
	rate, _ := strconv.ParseFloat(getenv("EXAMPLE_CRASH_RATE"), 64)
	// The window that matters most: the charge is made and not yet stored.
	afterCharge, _ := strconv.ParseFloat(getenv("EXAMPLE_CRASH_AFTER_CHARGE_RATE"), 64)
	if rate <= 0 && afterCharge <= 0 {
		return Hooks{}
	}
	return Hooks{At: func(point string) {
		r := rate
		if point == "after-charge" && afterCharge > 0 {
			r = afterCharge
		}
		if rand.Float64() < r {
			log.Warn("crashing on purpose", "at", point)
			// Die the way a killed process does: no cleanup, no commit.
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {}
		}
	}}
}
