//go:build unix

// The Go conformance runner. conformance/README.md is its specification.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prettysmartdev/botcore/conformance/runners/go/script"
	"github.com/prettysmartdev/botcore/conformance/runners/go/telemetry"
	"github.com/prettysmartdev/botcore/sdk/acp"
	"github.com/prettysmartdev/botcore/sdk/openresponses"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// config is the JSON in CONFORMANCE_CONFIG.
type config struct {
	BotcoreURL string `json:"botcore_url"`
	Token      string `json:"token"`
	SuiteURL   string `json:"suite_url"`
	RunnerID   string `json:"runner_id"`
	MaxTurns   int    `json:"max_turns"`
	IdleMS     int    `json:"idle_ms"`
	FinishMS   int    `json:"finish_ms"`
	Runtimes   []spec `json:"runtimes"`
	telemetry.Config
}

type spec struct {
	Kind         string       `json:"kind"`
	Name         string       `json:"name"`
	Version      string       `json:"version"`
	Capabilities capabilities `json:"capabilities"`
	Pause        bool         `json:"pause"`
	Tools        []tool       `json:"tools"`
	Command      []string     `json:"command"`
	Root         string       `json:"root"`
}

type capabilities struct {
	Replay bool `json:"replay"`
	Steer  bool `json:"steer"`
	Park   bool `json:"park"`
}

type tool struct {
	Name     string `json:"name"`
	Effect   string `json:"effect"`
	Approval bool   `json:"approval"`
	Unknown  bool   `json:"unknown"`
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	go func() {
		// Nothing is written to it. It ends with the suite, also if that is killed.
		_, _ = io.Copy(io.Discard, os.Stdin)
		log.Error("the suite is gone")
		os.Exit(1)
	}()
	if err := run(log); err != nil {
		log.Error("runner stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	var cfg config
	if err := json.Unmarshal([]byte(os.Getenv("CONFORMANCE_CONFIG")), &cfg); err != nil {
		return fmt.Errorf("reading CONFORMANCE_CONFIG: %w", err)
	}
	var runtimes []runtime.Runtime
	for _, s := range cfg.Runtimes {
		rt, err := s.build(cfg, log)
		if err != nil {
			return err
		}
		runtimes = append(runtimes, rt)
	}
	tracers, meters, flush, err := cfg.Config.Start()
	if err != nil {
		return err
	}
	defer flush()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	return runtime.Run(ctx, runtime.Config{
		URL: cfg.BotcoreURL, Token: cfg.Token, RunnerID: cfg.RunnerID, Runtimes: runtimes,
		MaxThreads: cfg.MaxTurns, IdleTimeout: time.Duration(cfg.IdleMS) * time.Millisecond,
		FinishTimeout: time.Duration(cfg.FinishMS) * time.Millisecond, Logger: log,
		TracerProvider: tracers, MeterProvider: meters,
	})
}

func (s spec) build(cfg config, log *slog.Logger) (runtime.Runtime, error) {
	suite := script.Suite{URL: cfg.SuiteURL}
	switch s.Kind {
	case "script":
		return &script.Runtime{
			ID: s.Name, Ver: s.Version, Caps: runtime.Capabilities(s.Capabilities),
			Pause: s.Pause, RunnerID: cfg.RunnerID, Suite: suite,
		}, nil
	case "openresponses":
		var tools []openresponses.Tool
		for _, t := range s.Tools {
			tools = append(tools, t.build(suite))
		}
		return openresponses.New(openresponses.Config{
			Name: s.Name, Version: s.Version, BaseURL: cfg.SuiteURL, Model: "scripted", Tools: tools,
		})
	case "acp":
		return acp.New(acp.Config{Name: s.Name, Command: s.Command, Workspace: acp.Dir{Root: s.Root}, Logger: log})
	}
	return nil, errors.New("unknown kind of runtime: " + s.Kind)
}

func (t tool) build(suite script.Suite) openresponses.Tool {
	call := func(unknown bool) func(context.Context, openresponses.Call) (any, error) {
		return func(ctx context.Context, c openresponses.Call) (any, error) {
			return suite.Tool(ctx, script.ToolCall{
				Tool: c.Tool, CallID: c.ID, Arguments: c.Arguments, IdempotencyKey: c.IdempotencyKey, Unknown: unknown,
			})
		}
	}
	out := openresponses.Tool{Name: t.Name, Effect: script.Effects[t.Effect], Approval: t.Approval, Func: call(false)}
	if t.Unknown {
		out.Unknown = call(true)
	}
	return out
}
