package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/e2e/report"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// pauseTimeout is short, because the runtimes have nothing to pause.
const pauseTimeout = 5 * time.Second

func runRunner(ctx context.Context) error {
	slots, err := number("BOTCORE_RUNNER_SLOTS")
	if err != nil {
		return err
	}
	grace, err := number("BOTCORE_RUNNER_GRACE_SECONDS")
	if err != nil {
		return err
	}
	l := ledger(os.Getenv("E2E_LEDGER"))
	return runtime.Run(ctx, runtime.Config{
		URL:   os.Getenv("BOTCORE_URL"),
		Token: os.Getenv("BOTCORE_TOKEN"),
		Runtimes: []runtime.Runtime{
			runtime.Custom(report.Steady, runtime.Capabilities{Replay: true}, l.steady),
			runtime.Custom(report.Fragile, runtime.Capabilities{}, l.fragile),
			runtime.Custom(report.Long, runtime.Capabilities{Replay: true}, l.long),
		},
		MaxThreads:    slots,
		FinishTimeout: time.Duration(grace)*time.Second - pauseTimeout - 5*time.Second,
		PauseTimeout:  pauseTimeout,
	})
}

func number(name string) (int, error) {
	n, err := strconv.Atoi(os.Getenv(name))
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s has to be a number above 0", name)
	}
	return n, nil
}

// ledger is the address of the load generator, which writes down each piece of work. It
// is a witness outside of botcore: what botcore has stored can't show that something was
// done twice.
type ledger string

func (l ledger) ran(ctx context.Context, t runtime.Turn, step string, once bool) error {
	body, err := json.Marshal(report.Ran{Turn: string(t.ID()), Step: step, Once: once, Run: rand.Text()})
	if err != nil {
		return err
	}
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, string(l)+"/ran", bytes.NewReader(body))
		if err != nil {
			return err
		}
		res, err := http.DefaultClient.Do(req)
		if err == nil {
			res.Body.Close()
			if res.StatusCode == http.StatusOK {
				return nil
			}
			err = fmt.Errorf("status %s", res.Status)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the ledger can't be reached: %w", err)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// step does something for a while, and says so while it does.
func (l ledger) step(ctx context.Context, t runtime.Turn, key string, e runtime.Effect, takes time.Duration) error {
	_, err := t.Step(ctx, key, e, func(ctx context.Context, s *runtime.Step) (any, error) {
		if err := l.ran(ctx, t, key, e == runtime.Once); err != nil {
			return nil, err
		}
		const pieces = 4
		for i := range pieces {
			s.Text(fmt.Sprintf("%s %d of %d. %s\n", key, i+1, pieces, strings.Repeat("word ", 20)))
			select {
			case <-ctx.Done():
				return nil, context.Cause(ctx)
			case <-time.After(takes / pieces):
			}
		}
		return map[string]string{"step": key}, nil
	})
	return err
}

func takes(t runtime.Turn) (time.Duration, error) {
	var w report.Work
	if err := json.Unmarshal([]byte(t.Input()[0].Text), &w); err != nil {
		return 0, fmt.Errorf("the input is not from the load generator: %w", err)
	}
	return time.Duration(w.Ms) * time.Millisecond, nil
}

func (l ledger) steady(ctx context.Context, t runtime.Turn) error {
	d, err := takes(t)
	if err != nil {
		return err
	}
	if err := l.step(ctx, t, "think", runtime.Pure, d/2); err != nil {
		return err
	}
	return l.step(ctx, t, "pay", runtime.Once, d/2)
}

func (l ledger) fragile(ctx context.Context, t runtime.Turn) error {
	d, err := takes(t)
	if err != nil {
		return err
	}
	return l.step(ctx, t, "pay", runtime.Once, d)
}

func (l ledger) long(ctx context.Context, t runtime.Turn) error {
	d, err := takes(t)
	if err != nil {
		return err
	}
	for i := range int(d / time.Second) {
		if err := l.step(ctx, t, fmt.Sprintf("think-%d", i+1), runtime.Pure, time.Second); err != nil {
			return err
		}
	}
	return l.step(ctx, t, "pay", runtime.Once, 0)
}
