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

	"github.com/prettysmartdev/botcore/server/internal/await"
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
	copied := make(chan struct{})
	go func() {
		defer close(copied)
		copyLines(out)
	}()
	copyLines(log)
	<-copied
}

func copyLines(from io.Reader) {
	for lines := bufio.NewScanner(from); lines.Scan(); {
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
		// It has nothing more to print once it has said both.
		for lines := bufio.NewScanner(out); lines.Scan(); {
			log.WriteString(lines.Text() + "\n")
			if text := log.String(); strings.Contains(text, "is serving") && strings.Contains(text, "BOTCORE_TOKEN=") {
				serves <- true
				return
			}
		}
		serves <- false
	}()
	if !await.Get(t, "it to serve", serves) {
		t.Fatalf("it doesn't serve:\n%s", &log)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	var exit []byte
	await.Until(t, "it to stop without its starter", func() bool {
		exit, err = os.ReadFile(filepath.Join(dir, "exit"))
		return err == nil
	})
	if got := strings.TrimSpace(string(exit)); got != "0" {
		t.Errorf("it ended with %s", got)
	}
	// SQLite removes these when the database is closed.
	for _, name := range []string{"dev.db-wal", "dev.db-shm"} {
		if _, err := os.Stat(filepath.Join(dir, "dev", name)); !os.IsNotExist(err) {
			t.Errorf("it left %s: %v", name, err)
		}
	}
}
