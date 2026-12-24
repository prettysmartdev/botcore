package openresponses_test

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"

	"github.com/prettysmartdev/botcore/sdk/openresponses"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// A runner for an agent that can look up orders and refund them. A refund needs
// an approval, and is never made twice.
func Example() {
	refunds := &refundService{url: "https://refunds.internal"}
	rt, err := openresponses.New(openresponses.Config{
		Name:         "support",
		Version:      "2026-12-01", // change it with the tools
		BaseURL:      "https://api.example.com/v1",
		APIKey:       os.Getenv("MODEL_API_KEY"),
		Model:        "some-model",
		Instructions: "You help customers with their orders.",
		Tools: []openresponses.Tool{{
			Name:        "refund",
			Description: "Refund an order in full.",
			Parameters:  json.RawMessage(`{"type":"object","properties":{"order":{"type":"string"}},"required":["order"],"additionalProperties":false}`),
			Strict:      true,
			Effect:      runtime.Once,
			Approval:    true,
			Func: func(ctx context.Context, c openresponses.Call) (any, error) {
				var args struct{ Order string }
				if err := c.Decode(&args); err != nil {
					return nil, err
				}
				return refunds.create(ctx, c.IdempotencyKey, args.Order)
			},
			// The runner died during a refund. Only the service knows.
			Unknown: func(ctx context.Context, c openresponses.Call) (any, error) {
				made, err := refunds.exists(ctx, c.IdempotencyKey)
				if err != nil {
					return nil, err
				}
				if !made {
					return "The refund was not made.", nil
				}
				return "The refund was made.", nil
			},
		}},
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := runtime.Run(ctx, runtime.Config{
		URL:      "http://localhost:8080",
		Token:    os.Getenv("BOTCORE_TOKEN"),
		Runtimes: []runtime.Runtime{rt},
	}); err != nil {
		log.Print(err)
	}
}

type refundService struct {
	url    string
	client http.Client
}

// create makes a refund and records it under the key.
func (s *refundService) create(ctx context.Context, key, order string) (string, error) {
	return "Refunded order " + order + ".", nil
}

func (s *refundService) exists(ctx context.Context, key string) (bool, error) { return true, nil }
