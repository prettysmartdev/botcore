package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/engine/outbox"
)

// BridgeOptions connect the job queues of an app.
type BridgeOptions struct {
	Bridge driver.Bridge
	// Receive names the queues whose jobs become turns.
	Receive []string
	// Send names the queues that jobs from the outbox go to. A queue belongs
	// to one bridge.
	Send []string
	// Once there are grants, the one that the bridge submits under goes here.
}

// TurnJob is the data of a job that becomes a turn. The turn's key is made of
// the job's ID and its queue (model.JobKey), so a job that comes again adds
// nothing.
type TurnJob struct {
	Thread string          `json:"thread_id"`
	Input  []model.Message `json:"input"`
	// Mode is "queue", which is the default, or "steer".
	Mode model.SubmitMode `json:"mode,omitempty"`
}

// bridges runs the way in of every configured bridge. The way out is the
// engine's outbox.
type bridges struct {
	cmds  *Commands
	all   []BridgeOptions
	retry time.Duration // before a Receive that failed is called again
	log   *slog.Logger
}

func checkBridges(all []BridgeOptions) error {
	receives := map[[2]string]bool{}
	for _, b := range all {
		if b.Bridge == nil {
			return errors.New("a bridge is configured without its driver")
		}
		if len(b.Receive)+len(b.Send) == 0 {
			return fmt.Errorf("the bridge %q has no queue to receive from or send to", b.Bridge.Info().Name)
		}
		for _, q := range b.Receive {
			// The keys of the turns couldn't tell two such queues apart.
			from := [2]string{b.Bridge.Info().Name, q}
			if receives[from] {
				return fmt.Errorf("the queue %q is received from twice by bridges with the name %q", q, from[0])
			}
			receives[from] = true
		}
	}
	return nil
}

func outboxTargets(all []BridgeOptions) []outbox.Target {
	var out []outbox.Target
	for _, b := range all {
		if len(b.Send) > 0 {
			info := b.Bridge.Info()
			out = append(out, outbox.Target{Name: info.Name, Queues: b.Send, SharesTx: info.SharesTx, Send: b.Bridge.Send})
		}
	}
	return out
}

func (b *bridges) run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, o := range b.all {
		for _, q := range o.Receive {
			wg.Go(func() { b.receive(ctx, o.Bridge, q) })
		}
	}
	wg.Wait()
}

func (b *bridges) receive(ctx context.Context, from driver.Bridge, queue string) {
	name := from.Info().Name
	for ctx.Err() == nil {
		err := from.Receive(ctx, queue, func(ctx context.Context, tx driver.Tx, j driver.Job) error {
			return b.submit(ctx, tx, name, queue, j)
		})
		if ctx.Err() != nil {
			return
		}
		b.log.Error("bridge: receiving jobs stopped and starts again", "bridge", name, "queue", queue, "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(b.retry):
		}
	}
}

// submit is the driver.OnJob of every bridge. Once there are grants, the
// bridge's is checked here.
func (b *bridges) submit(ctx context.Context, tx driver.Tx, bridge, queue string, j driver.Job) error {
	if j.ID == "" {
		return invalid("a job without an ID can't become a turn, because a repeat would be another turn")
	}
	in := TurnJob{Mode: model.SubmitQueue}
	if err := json.Unmarshal(j.Data, &in); err != nil {
		return invalid("the data of job %q is not {\"thread_id\": ..., \"input\": [{\"role\": ..., \"text\": ...}]}: %v", j.ID, err)
	}
	if _, e := b.cmds.submit(ctx, tx, in.Thread, in.Input, model.JobKey(bridge, queue, j.ID), in.Mode); e != nil {
		return e
	}
	return nil
}
