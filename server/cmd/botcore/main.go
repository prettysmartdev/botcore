// The botcore binary. main only assembles: it captures arguments,
// environment and signals, and gives the CLI the RPC frontend to serve
// with.
package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/prettysmartdev/botcore/server/internal/cli"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/rpc"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := cli.Run(ctx, cli.Env{
		Args:    os.Args[1:],
		Getenv:  os.Getenv,
		Environ: os.Environ(),
		Stdout:  os.Stdout,
		Stderr:  os.Stderr,
		Frontend: func(c *command.Commands, a *command.Access) http.Handler {
			return rpc.NewHandler(c, a, rpc.Options{})
		},
	})
	stop()
	os.Exit(code)
}
