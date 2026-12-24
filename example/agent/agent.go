// Package agent is the example: a custom runtime whose turn makes a model
// call, asks for an approval, makes a payment and spawns two children.
// Everything here is agent code. Nothing in it knows about leases, queues
// or crashes, except for the one thing only an agent can decide: what to
// do when a payment's outcome is unknown.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/prettysmartdev/botcore/example/fakes"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// Amount is what every order costs.
const Amount = 42

// Result is what an order turn returns.
type Result struct {
	Order   string   `json:"order"`
	Charged bool     `json:"charged"`
	Checks  []string `json:"checks,omitempty"`
	Summary string   `json:"summary,omitempty"`
}

// Hooks lets a test stop the process at a named point. The zero value does
// nothing.
type Hooks struct {
	At func(point string)
}

func (h Hooks) at(point string) {
	if h.At != nil {
		h.At(point)
	}
}

// Order is the runtime for the parent turn. The input's text is the order
// id.
func Order(svc *fakes.Client, h Hooks) runtime.Runtime {
	caps := runtime.Capabilities{Replay: true, Park: true}
	return runtime.Custom("order", caps, func(ctx context.Context, t runtime.Turn) error {
		order := t.Input()[0].Text

		// 1. A model call. Pure: after a crash it simply runs again.
		if _, err := t.Step(ctx, "plan", runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
			text, err := svc.Complete(ctx, "plan order "+order)
			if err != nil {
				return nil, err
			}
			h.at("after-model")
			s.Emit("message", "plan", map[string]string{"text": text})
			return text, nil
		}); err != nil {
			return err
		}

		// 2. An approval. The turn parks here and holds nothing while a
		// person thinks.
		answer, err := t.Ask(ctx, "approve", runtime.Question{Text: fmt.Sprintf("Charge %d for order %s?", Amount, order)})
		if err != nil {
			return err
		}
		var approval struct {
			Approve bool `json:"approve"`
		}
		if err := json.Unmarshal(answer.Data, &approval); err != nil {
			return fmt.Errorf("the approval is not readable: %w", err)
		}
		h.at("after-approval")
		if !approval.Approve {
			t.SetResult(Result{Order: order})
			return nil
		}

		// 3. The payment.
		if err := pay(ctx, t, svc, order, h); err != nil {
			return err
		}

		// 4. Two children. A rerun finds the same two through the keys.
		var kids []core.ThreadID
		for _, check := range []string{"stock", "fraud"} {
			id, err := t.Spawn(ctx, "check/"+check, runtime.Child{Runtime: "check", Input: check + " " + order})
			if err != nil {
				return err
			}
			h.at("after-spawn")
			kids = append(kids, id)
		}
		results, err := t.Join(ctx, kids...)
		if err != nil {
			return err
		}
		h.at("after-join")
		res := Result{Order: order, Charged: true}
		for _, r := range results {
			if r.Err != nil {
				// A failed check doesn't undo the order. The parent decides.
				res.Checks = append(res.Checks, "failed: "+r.Err.Error())
				continue
			}
			var text string
			_ = json.Unmarshal(r.Result, &text)
			res.Checks = append(res.Checks, text)
		}

		// 5. A last model call.
		out, err := t.Step(ctx, "summary", runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
			text, err := svc.Complete(ctx, "summarise order "+order)
			if err != nil {
				return nil, err
			}
			s.Emit("message", "summary", map[string]string{"text": text})
			return text, nil
		})
		if err != nil {
			return err
		}
		_ = json.Unmarshal(out, &res.Summary)
		t.SetResult(res)
		return nil
	})
}

// pay charges the order once. The charge is a once step, so botcore never
// repeats it on a guess: if a runner died between the call and the commit,
// the rerun gets "outcome unknown". Only the payment service knows what
// happened, so the agent asks it, and charges again only when the service
// says there was no charge.
//
// The fake answers at once. With a real service, a request from the dead
// runner could still be on its way, so check after its timeout or use the
// service's own idempotency keys with an idempotent step.
func pay(ctx context.Context, t runtime.Turn, svc *fakes.Client, order string, h Hooks) error {
	for try := 1; try <= 3; try++ {
		key := fmt.Sprintf("pay/%d", try)
		_, err := t.Step(ctx, key, runtime.Once, func(ctx context.Context, s *runtime.Step) (any, error) {
			id, err := svc.Charge(ctx, order, Amount)
			if err != nil {
				return nil, err
			}
			h.at("after-charge")
			s.Emit("payment", id, map[string]any{"order": order, "amount": Amount})
			return id, nil
		})
		if err == nil {
			return nil
		}
		if !errors.Is(err, core.ErrOutcomeUnknown) {
			return err
		}
		out, err := t.Step(ctx, key+"/check", runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
			return svc.Charged(ctx, order)
		})
		if err != nil {
			return err
		}
		var charged bool
		if err := json.Unmarshal(out, &charged); err != nil {
			return err
		}
		if charged {
			return nil
		}
	}
	return errors.New("the payment's outcome stayed unknown after three tries")
}

// Check is the runtime for the children: one model call.
func Check(svc *fakes.Client, h Hooks) runtime.Runtime {
	caps := runtime.Capabilities{Replay: true, Park: true}
	return runtime.Custom("check", caps, func(ctx context.Context, t runtime.Turn) error {
		out, err := t.Step(ctx, "check", runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
			text, err := svc.Complete(ctx, t.Input()[0].Text)
			if err != nil {
				return nil, err
			}
			h.at("child-after-model")
			return text, nil
		})
		if err != nil {
			return err
		}
		var text string
		_ = json.Unmarshal(out, &text)
		t.SetResult(text)
		return nil
	})
}
