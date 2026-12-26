// Package lifeline ends a helper program when the test that started it is gone.
// A test that runs into its time limit can't clean up, and neither can one that
// is killed.
package lifeline

import (
	"context"
	"io"
	"os"
)

// Hold returns a context that ends when standard input does. The test holds the
// other end of it.
func Hold(ctx context.Context) context.Context {
	ctx, end := context.WithCancel(ctx)
	go func() {
		defer end()
		_, _ = io.Copy(io.Discard, os.Stdin)
	}()
	return ctx
}
