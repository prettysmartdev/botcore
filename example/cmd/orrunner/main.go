// The Open Responses runner for the failure tests: a process that runs an agent
// with one tool of each effect against a botcore and a model endpoint.
//
// The environment says what to do:
//
//	BOTCORE_URL, BOTCORE_TOKEN  the botcore instance
//	ORRUNNER_NAME               the runtime's name
//	ORRUNNER_VERSION            the runtime's version, or empty
//	ORRUNNER_MODEL_URL          the model endpoint, which also counts tool runs
//	ORRUNNER_SERVICES_URL       the payment service
//	ORRUNNER_GATE_URL           called by the tool "read", if it is set
//	ORRUNNER_NO_LOOKUP          if set, "pay" can't look up a lost outcome
//	ORRUNNER_KILL_AT            the point to die at, see kill.go
//	ORRUNNER_TRACE              a file to write every point to
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/prettysmartdev/botcore/example/orphan"

	"github.com/prettysmartdev/botcore/example/fakes"
	"github.com/prettysmartdev/botcore/sdk/openresponses"
	"github.com/prettysmartdev/botcore/sdk/openresponses/openresponsestest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

func main() {
	orphan.Watch()
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	if err := run(log); err != nil {
		log.Error("runner stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	agent, err := newAgent()
	if err != nil {
		return err
	}
	p, err := newPoints(log, os.Getenv("ORRUNNER_KILL_AT"), os.Getenv("ORRUNNER_TRACE"))
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runtime.Run(ctx, runtime.Config{
		URL:        os.Getenv("BOTCORE_URL"),
		Token:      os.Getenv("BOTCORE_TOKEN"),
		Runtimes:   []runtime.Runtime{watched{agent, p}},
		HTTPClient: &http.Client{Transport: transport{http.DefaultTransport, p}},
		Logger:     log,
	})
}

func newAgent() (*openresponses.Runtime, error) {
	model := os.Getenv("ORRUNNER_MODEL_URL")
	gate := os.Getenv("ORRUNNER_GATE_URL")
	svc := &fakes.Client{URL: os.Getenv("ORRUNNER_SERVICES_URL")}

	type order struct{ Order string }
	pay := openresponses.Tool{
		Name: "pay", Effect: runtime.Once, Approval: true,
		Func: func(ctx context.Context, c openresponses.Call) (any, error) {
			var o order
			if err := c.Decode(&o); err != nil {
				return nil, err
			}
			if _, err := svc.Charge(ctx, o.Order, 42); err != nil {
				return nil, err
			}
			return "charged " + o.Order, nil
		},
		// The payment service has no idempotency keys, but it knows its orders.
		Unknown: func(ctx context.Context, c openresponses.Call) (any, error) {
			var o order
			if err := c.Decode(&o); err != nil {
				return nil, err
			}
			charged, err := svc.Charged(ctx, o.Order)
			if err != nil {
				return nil, err
			}
			if !charged {
				return "not charged " + o.Order, nil
			}
			return "charged " + o.Order, nil
		},
	}
	if os.Getenv("ORRUNNER_NO_LOOKUP") != "" {
		pay.Unknown = nil
	}
	read := openresponses.Tool{
		Name: "read", Effect: runtime.Idempotent,
		Func: func(ctx context.Context, c openresponses.Call) (any, error) {
			if gate != "" {
				if err := get(ctx, gate); err != nil {
					return nil, err
				}
			}
			return "a page", openresponsestest.Report(ctx, model, c.Tool, c.IdempotencyKey)
		},
	}
	add := openresponses.Tool{
		Name: "add", Effect: runtime.Pure,
		Func: func(ctx context.Context, c openresponses.Call) (any, error) {
			var v struct{ A, B int }
			if err := c.Decode(&v); err != nil {
				return nil, err
			}
			return v.A + v.B, openresponsestest.Report(ctx, model, c.Tool, c.IdempotencyKey)
		},
	}
	return openresponses.New(openresponses.Config{
		Name: os.Getenv("ORRUNNER_NAME"), Version: os.Getenv("ORRUNNER_VERSION"),
		BaseURL: model, Model: "scripted", Tools: []openresponses.Tool{pay, read, add},
	})
}

func get(ctx context.Context, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("the gate answered %s", res.Status)
	}
	return nil
}
