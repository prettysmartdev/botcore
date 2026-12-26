// Package orphan ends a program whose test is gone.
package orphan

import (
	"io"
	"log/slog"
	"os"
)

// Watch ends the process with code 1 when its standard input ends, if
// EXAMPLE_END_WITH_STDIN is set. The tests set it for the runners that they start,
// and keep the other end of the input for as long as they run. A runner whose test
// was killed would go on calling botcore for ever.
func Watch() {
	if os.Getenv("EXAMPLE_END_WITH_STDIN") == "" {
		return
	}
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		slog.Error("the test that started this process is gone")
		os.Exit(1)
	}()
}
