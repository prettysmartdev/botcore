package command

import (
	"context"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// The values that a frontend passes in and gets back are in model, and the settings
// in config. This package names no type of the layers below it in what it exports.
// What a frontend implements for them is declared here and in subscribe.go, with the
// methods that they ask for.

// RunnerConn sends work to one connected runner. The frontend that holds the
// runner's stream implements it. Send never blocks: if the runner is not taking
// messages, it fails. A Send that failed sent nothing. If the stream ends with an
// offer that the runner may not have got, the frontend withdraws it.
type RunnerConn interface {
	Send(ctx context.Context, w model.Work) error
}
