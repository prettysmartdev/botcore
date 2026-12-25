package example_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/server"
	"github.com/prettysmartdev/botcore/server/botcoretest"
)

// A test of a program with the public helper: a runner and a client on a botcore
// in the same process, once in memory and once over a port.
func TestBotcoreForTests(t *testing.T) {
	bc := botcoretest.Start(t, server.Options{})
	url, token := bc.Listen()
	for name, on := range map[string]struct {
		runner runtime.Config
		client client.Config
	}{
		"memory": {runtime.Config{Handler: bc.Handler()}, client.Config{Handler: bc.Handler()}},
		"port":   {runtime.Config{URL: url, Token: token}, client.Config{URL: url, Token: token}},
	} {
		t.Run(name, func(t *testing.T) {
			on.runner.Runtimes = []runtime.Runtime{runtime.Custom("echo-"+name, runtime.Capabilities{Replay: true},
				func(ctx context.Context, tn runtime.Turn) error {
					_, err := tn.Step(ctx, "reply", runtime.Pure, func(_ context.Context, s *runtime.Step) (any, error) {
						s.Text("You said: " + tn.Input()[0].Text)
						return nil, nil
					})
					return err
				})}
			ctx, stop := context.WithTimeout(t.Context(), time.Minute)
			ran := make(chan error, 1)
			go func() { ran <- runtime.Run(ctx, on.runner) }()
			defer func() {
				stop()
				if err := <-ran; err != nil {
					t.Error(err)
				}
			}()

			c := client.New(on.client)
			th := must(c.Create(ctx, client.NewThread{Scope: []string{"acme"}, Runtime: "echo-" + name}))(t)
			sent := must(c.Submit(ctx, th, client.Input{Text: "hello"}))(t)
			evs := must(waitEnd(ctx, c, th, sent.Turn, nil))(t)
			texts := ofType(evs, "step.text")
			if len(texts) != 1 || !strings.Contains(string(texts[0].Data), "You said: hello") {
				t.Errorf("the reply is %+v", texts)
			}
		})
	}
}
