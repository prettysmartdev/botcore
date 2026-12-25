package cli

import (
	"bytes"
	"errors"
	"log/slog"
	"regexp"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/command"
)

func TestDevLog(t *testing.T) {
	var out bytes.Buffer
	log := slog.New(&devLog{out: &out})
	for _, tc := range []struct {
		say  func()
		want string
	}{
		{func() {
			log.Debug(command.LogTurnStarted, "thread", "t1", "turn", "x", "runtime", "echo", "attempt", 1)
		}, "turn started   echo  thread t1"},
		{func() { log.Debug(command.LogTurnStarted, "thread", "t1", "runtime", "echo", "attempt", 2) }, "turn started   echo  thread t1  attempt 2"},
		{func() {
			log.Debug(command.LogTurnEnded, "thread", "t1", "runtime", "echo", "status", "done", "duration", 1500*time.Millisecond)
		}, "turn done      echo  thread t1  after 1.5s"},
		{func() {
			log.Debug(command.LogTurnEnded, "thread", "t1", "runtime", "echo", "status", "failed", "error", "no\n\x1b[31mmodel")
		}, `turn failed    echo  thread t1  no  \[31mmodel`},
		{func() { log.Info("a runner has connected", "runtimes", []string{"echo"}, "empty", "") }, `a runner has connected  runtimes=\[echo\]`},
		{func() { log.With("a", 1).WithGroup("g").Error("it broke", "err", errors.New("why")) }, "error: it broke  a=1  g.err=why"},
		{func() { log.Info("a\u202eb\u2066c\u200fd\u2028e") }, "abcd e"},
		{func() { log.Warn("nobody is there", "fix", "start one") }, "warning: nobody is there\n          Fix: start one"},
	} {
		out.Reset()
		tc.say()
		if !regexp.MustCompile(`^\d\d:\d\d:\d\d  ` + tc.want + `\n$`).MatchString(out.String()) {
			t.Errorf("it wrote %q; want %q", out.String(), tc.want)
		}
	}
}
