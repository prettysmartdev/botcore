//go:build unix

package main

import (
	"bufio"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// starter is a program that starts botcore dev, says so and waits to be killed. The
// shell between the two writes down how botcore ended. It has none of the pipes'
// other ends, so these close with this process.
func starter(dir string) {
	cmd := exec.Command("sh", "-c", `"$0" dev --stop-with-stdin --dir "$1/dev" ; echo $? > "$1/exit.new"; mv "$1/exit.new" "$1/exit"`, os.Args[0], dir)
	cmd.Env = append(os.Environ(), "BOTCORE_TEST_AS_BINARY=1", "BOTCORE_TEST_AS_STARTER=")
	in, err := cmd.StdinPipe()
	if err != nil {
		panic(err)
	}
	defer in.Close()
	log, err := cmd.StderrPipe()
	if err != nil {
		panic(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		panic(err)
	}
	if err := cmd.Start(); err != nil {
		panic(err)
	}
	go func() { _, _ = io.Copy(io.Discard, out) }()
	lines := bufio.NewScanner(log)
	for lines.Scan() {
		_, _ = os.Stdout.WriteString(lines.Text() + "\n")
	}
}

// When the program that started it is killed, nobody has the other end of its log
// either. It still stops in order.
func TestDevOutlivesItsStarterOnlyToStop(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = append(os.Environ(), "BOTCORE_TEST_AS_STARTER="+dir)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var log strings.Builder
	serves := make(chan bool, 1)
	go func() {
		for lines := bufio.NewScanner(out); lines.Scan(); {
			log.WriteString(lines.Text() + "\n")
			if strings.Contains(lines.Text(), "is serving") {
				serves <- true
				return
			}
		}
		serves <- false
	}()
	select {
	case ok := <-serves:
		if !ok {
			t.Fatalf("it doesn't serve:\n%s", &log)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("it doesn't serve in time")
	}
	time.Sleep(100 * time.Millisecond) // it still has to print where it is
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	for began := time.Now(); ; time.Sleep(20 * time.Millisecond) {
		exit, err := os.ReadFile(filepath.Join(dir, "exit"))
		if err == nil {
			if got := strings.TrimSpace(string(exit)); got != "0" {
				t.Errorf("it ended with %s", got)
			}
			break
		}
		if time.Since(began) > 30*time.Second {
			t.Fatal("it goes on without its starter")
		}
	}
	// SQLite removes these when the database is closed.
	for _, name := range []string{"dev.db-wal", "dev.db-shm"} {
		if _, err := os.Stat(filepath.Join(dir, "dev", name)); !os.IsNotExist(err) {
			t.Errorf("it left %s: %v", name, err)
		}
	}
}
