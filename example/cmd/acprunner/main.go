//go:build unix

// The ACP runner: a process that runs an agent of the Agent Client Protocol
// against a botcore instance. Its settings are environment variables:
//
//	BOTCORE_URL, BOTCORE_TOKEN
//	EXAMPLE_ACP_COMMAND     starts the agent; arguments are separated by spaces
//	EXAMPLE_ACP_ROOT        the directory for the threads' workspaces
//	EXAMPLE_ACP_SHARED      optional: storage that every runner can reach, for
//	                        copies of the workspaces
//	EXAMPLE_ACP_IDLE        optional: how long an idle thread stays here
//	EXAMPLE_ACP_HOST        set by the check of real agents instead of the
//	                        command and the root; see acp_real_test.go
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/prettysmartdev/botcore/example/orphan"

	"github.com/prettysmartdev/botcore/sdk/acp"
	"github.com/prettysmartdev/botcore/sdk/acp/realagent"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

func main() {
	orphan.Watch()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("runner stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	rt, err := agent(log)
	if err != nil {
		return err
	}
	var idle time.Duration
	if v := os.Getenv("EXAMPLE_ACP_IDLE"); v != "" {
		if idle, err = time.ParseDuration(v); err != nil {
			return err
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runtime.Run(ctx, runtime.Config{
		URL:         os.Getenv("BOTCORE_URL"),
		Token:       os.Getenv("BOTCORE_TOKEN"),
		Runtimes:    []runtime.Runtime{rt},
		IdleTimeout: idle,
		Logger:      log,
	})
}

func agent(log *slog.Logger) (*acp.Runtime, error) {
	if v := os.Getenv("EXAMPLE_ACP_HOST"); v != "" {
		var h realagent.Host
		if err := json.Unmarshal([]byte(v), &h); err != nil {
			return nil, err
		}
		return h.Runtime(log)
	}
	var ws acp.Workspace = acp.Dir{Root: os.Getenv("EXAMPLE_ACP_ROOT")}
	if shared := os.Getenv("EXAMPLE_ACP_SHARED"); shared != "" {
		ws = copies{local: acp.Dir{Root: os.Getenv("EXAMPLE_ACP_ROOT")}, shared: shared}
	}
	return acp.New(acp.Config{
		Name:    "acp",
		Command: strings.Fields(os.Getenv("EXAMPLE_ACP_COMMAND")),
		// The agent runs commands of its own, so it doesn't get botcore's token.
		Env: slices.DeleteFunc(os.Environ(), func(kv string) bool {
			return strings.HasPrefix(kv, "BOTCORE_")
		}),
		Workspace: ws,
		Logger:    log,
	})
}
