package cli

import (
	"bytes"
	"errors"
	"log/slog"
	"regexp"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func TestDevLog(t *testing.T) {
	var out bytes.Buffer
	log := slog.New(&devLog{out: &out})
	for _, tc := range []struct {
		say  func()
		want string
	}{
		{func() {
			log.Debug(model.LogTurnStarted, "thread", "t1", "turn", "x", "runtime", "echo", "attempt", 1)
		}, "turn started   echo  thread t1"},
		{func() { log.Debug(model.LogTurnStarted, "thread", "t1", "runtime", "echo", "attempt", 2) }, "turn started   echo  thread t1  attempt 2"},
		{func() {
			log.Debug(model.LogTurnEnded, "thread", "t1", "runtime", "echo", "status", "done", "duration", 1500*time.Millisecond)
		}, "turn done      echo  thread t1  after 1.5s"},
		{func() {
			log.Debug(model.LogTurnEnded, "thread", "t1", "runtime", "echo", "status", "failed", "error_bytes", 8)
		}, `turn failed    echo  thread t1  see the thread or its runner's log for the error`},
		{func() {
			log.Debug(model.LogTurnEnded, "thread", "t1", "runtime", "echo", "status", "cancelled", "error_bytes", 9)
		}, `turn cancelled echo  thread t1`},
		{func() { log.Info("a runner has connected", "runtimes", []string{"echo"}, "empty", "") }, `a runner has connected  runtimes=\[echo\]`},
		{func() { log.With("a", 1).WithGroup("g").Error("it broke", "err", errors.New("why")) }, "error: it broke  a=1  g.err=why"},
		{func() { log.Info("one", "a", "no\n\x1b[31mmodel") }, `one  a=no  \[31mmodel`},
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
