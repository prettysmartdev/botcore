// The smallest runner that is of use, and the one in docs/runners.md.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/prettysmartdev/botcore/sdk/runtime"
)

func main() {
	echo := runtime.Custom("echo", runtime.Capabilities{Replay: true}, func(ctx context.Context, t runtime.Turn) error {
		_, err := t.Step(ctx, "reply", runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
			s.Text("You said: " + t.Input()[0].Text) // call your model here, and pass its text on as it comes
			return nil, nil
		})
		return err
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runtime.Run(ctx, runtime.Config{
		URL:      os.Getenv("BOTCORE_URL"),
		Token:    os.Getenv("BOTCORE_TOKEN"),
		Runtimes: []runtime.Runtime{echo},
	}); err != nil {
		log.Fatal(err)
	}
}
