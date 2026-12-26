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
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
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
	// Grant is what the jobs it receives may do. Nil means everything.
	Grant *Grant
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
	ids   []Identity    // of each in all
	retry time.Duration // before a Receive that failed is called again
	log   *slog.Logger
}

// identities checks the bridges and returns the identity of each.
func identities(all []BridgeOptions) ([]Identity, error) {
	if err := checkBridges(all); err != nil {
		return nil, err
	}
	out := make([]Identity, len(all))
	for i, b := range all {
		id, err := localWith(b.Grant)
		if err == nil && len(b.Receive) > 0 {
			if e := id.can(model.VerbWrite); e != nil {
				err = e // it could never take a job
			}
		}
		if err != nil {
			return nil, fmt.Errorf("the bridge %q: %w", b.Bridge.Info().Name, err)
		}
		out[i] = id
	}
	return out, nil
}

func checkBridges(all []BridgeOptions) error {
	receives := map[[2]string]bool{}
	sends := map[string]string{} // the bridge of each queue
	for _, b := range all {
		for _, q := range b.Send {
			if b.Bridge != nil {
				sends[q] = b.Bridge.Info().Name
			}
		}
	}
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
			// What a runner sends there would come back as input, with the
			// bridge's rights and not the runner's. Two bridges can be two ways to
			// one queue system, so this holds for all of them together.
			if to, ok := sends[q]; ok {
				return fmt.Errorf("the queue %q is received from by the bridge %q and sent to by the bridge %q; "+
					"jobs from botcore would come back as turns, so use a queue of its own for each direction", q, from[0], to)
			}
		}
	}
	return nil
}

func outboxTargets(all []BridgeOptions) []outbox.Target {
	var out []outbox.Target
	for _, b := range all {
		if len(b.Send) > 0 {
			out = append(out, outbox.Target{Name: b.Bridge.Info().Name, Queues: b.Send, Send: b.Bridge.Send})
		}
	}
	return out
}

// errBridgesStopped is for a job that comes after the end. It comes again.
var errBridgesStopped = fmt.Errorf("%w: botcore has stopped", model.ErrUnavailable)

func (b *bridges) run(ctx context.Context) {
	// Also a bridge that returns too early leaves no job behind that is being stored.
	jobs := pace.NewTasks()
	defer jobs.Close()
	var wg sync.WaitGroup
	for i, o := range b.all {
		for _, q := range o.Receive {
			wg.Go(func() { b.receive(ctx, jobs, b.ids[i], o.Bridge, q) })
		}
	}
	wg.Wait()
}

func (b *bridges) receive(ctx context.Context, jobs *pace.Tasks, id Identity, from driver.Bridge, queue string) {
	name := from.Info().Name
	for ctx.Err() == nil {
		err := pace.Caught(b.log, "receiving jobs", func() error {
			return from.Receive(ctx, queue, func(ctx context.Context, tx driver.Tx, j driver.Job) error {
				// The bridge may call this from anywhere.
				err := errBridgesStopped
				jobs.Do(func() {
					err = pace.Caught(b.log, "submitting a job", func() error { return b.submit(ctx, id, tx, name, queue, j) },
						"bridge", name, "queue", queue, "job", j.ID)
				})
				return err
			})
		}, "bridge", name, "queue", queue)
		if ctx.Err() != nil {
			return
		}
		b.log.Error("bridge: receiving jobs stopped and starts again", "bridge", name, "queue", queue, "err", err)
		pace.Sleep(ctx, b.retry)
	}
}

// submit is the driver.OnJob of every bridge, under the bridge's identity.
func (b *bridges) submit(ctx context.Context, id Identity, tx driver.Tx, bridge, queue string, j driver.Job) error {
	if j.ID == "" {
		return invalid("a job without an ID can't become a turn, because a repeat would be another turn")
	}
	in := TurnJob{Mode: model.SubmitQueue}
	if err := json.Unmarshal(j.Data, &in); err != nil {
		return invalid("the data of job %q is not {\"thread_id\": ..., \"input\": [{\"role\": ..., \"text\": ...}]}: %v", j.ID, err)
	}
	if _, e := b.cmds.submit(ctx, id, tx, in.Thread, in.Input, model.JobKey(bridge, queue, j.ID), in.Mode); e != nil {
		return e
	}
	return nil
}
