package acp

import (
	"context"
	"iter"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// turn is what this package uses of a runtime.Turn. The one difference is that
// a step's function gets an interface, so that tests can run whole turns without
// a botcore: a runtime.Step can't be made outside its package.
type turn interface {
	ID() core.TurnID
	Input() []core.Message
	History(ctx context.Context, after int64) iter.Seq2[core.Event, error]
	Ask(ctx context.Context, key string, q runtime.Question) (runtime.Answer, error)
	SetResult(v any)
	step(ctx context.Context, key string, fn func(step) error) error
}

// step is what this package uses of a *runtime.Step.
type step interface {
	Emit(typ, id string, data any)
	SetRef(key, value string)
	Text(chunk string)
}

type realTurn struct{ runtime.Turn }

// step declares runtime.Once: what the agent did can't be repeated.
func (t realTurn) step(ctx context.Context, key string, fn func(step) error) error {
	_, err := t.Step(ctx, key, runtime.Once, func(_ context.Context, s *runtime.Step) (any, error) {
		return nil, fn(s)
	})
	return err
}
