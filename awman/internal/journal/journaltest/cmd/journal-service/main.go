// Command journal-service stands in for the example service of aw's repository
// in aw's own tests. It is only for tests.
package main

import (
	"fmt"
	"os"

	"github.com/prettysmartdev/botcore/awman/internal/journal"
	"github.com/prettysmartdev/botcore/awman/internal/journal/journaltest"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "journal-service:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) < 1 || len(args) > 2 {
		return fmt.Errorf("usage: journal-service <directory> [address]")
	}
	address := "127.0.0.1:7071"
	if len(args) == 2 {
		address = args[1]
	}
	if err := os.MkdirAll(args[0], 0o700); err != nil {
		return err
	}
	listener, err := journal.Listen(address)
	if err != nil {
		return err
	}
	service := journaltest.NewService(args[0], journaltest.Lines(func(line string) {
		fmt.Fprintln(os.Stderr, line)
	}))
	// The one line on stdout: aw's tests read the address from it.
	fmt.Printf("listening on http://%s\n", listener.Addr())
	return service.Serve(listener)
}
