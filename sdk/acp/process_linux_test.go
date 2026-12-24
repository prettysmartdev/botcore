package acp

import (
	"bufio"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// TestAgentDiesWithItsRunner kills a process that has an agent running, and
// checks that the agent, which ignores the end of its input, is gone too.
func TestAgentDiesWithItsRunner(t *testing.T) {
	if agent := os.Getenv(helperEnv); agent != "" {
		p, err := startProcess([]string{agent, "-stay"}, nil, "", slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		fmt.Println("pid", p.cmd.Process.Pid)
		select {}
	}
	cmd := exec.Command(os.Args[0], "-test.run", "^TestAgentDiesWithItsRunner$")
	cmd.Env = append(os.Environ(), helperEnv+"="+testAgent)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var pid string
	for lines := bufio.NewScanner(out); pid == "" && lines.Scan(); {
		pid, _ = strings.CutPrefix(lines.Text(), "pid ")
		if pid == lines.Text() {
			pid = ""
		}
	}
	if pid == "" {
		t.Fatal("the helper started no agent")
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	for range 200 {
		stat, err := os.ReadFile("/proc/" + pid + "/stat")
		if err != nil || strings.Contains(string(stat), ") Z ") {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("the agent %s still runs", pid)
}
