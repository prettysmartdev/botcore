package engine_test

import (
	"context"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// sent tells when a runner is offered a turn.
type sent chan *turn.Offer

func (s sent) Send(_ context.Context, w dispatch.Work) error {
	if w.Offer != nil {
		s <- w.Offer
	}
	return nil
}

// BenchmarkAppsSubmit is the time from the commit of an app's transaction to
// when a runner is sent the turn: for an app that runs no instance, and for one
// whose instance knows that a commit is coming.
//
//	go test ./internal/engine -run '^$' -bench AppsSubmit -benchtime 200x
func BenchmarkAppsSubmit(b *testing.B) {
	for name, told := range map[string]bool{"AnotherProcess": false, "SameProcess": true} {
		b.Run(name, func(b *testing.B) {
			db := dbtest.Open(b)
			ctx, cancel := context.WithCancel(context.Background())
			e, err := engine.New(db.Store, engine.Filled(engine.Options{LeaseTTL: time.Minute, SweepInterval: time.Second, Workers: 4,
				MaxAttempts: 3, Tree: model.DefaultTreeLimits, Logger: slog.New(slog.DiscardHandler)}))
			if err != nil {
				b.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- e.Run(ctx) }()
			defer func() { cancel(); <-done }()
			got := make(sent, 1)
			defer e.Connect(ctx, &dispatch.Runner{ID: "w", MaxTurns: 1, Conn: got, Drop: func() {},
				Runtimes: map[string]turn.Runtime{"r": {Caps: model.Capabilities{Replay: true}}}})()
			var took []time.Duration
			for range b.N {
				th, err := db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
				if err != nil {
					b.Fatal(err)
				}
				if err := db.InTx(ctx, func(tx driver.Tx) error {
					_, err := db.Store.SubmitIn(ctx, tx, th.ID, store.Submission{Room: dbtest.Room(10000)})
					if told {
						e.ExpectSubmit()
					}
					return err
				}); err != nil {
					b.Fatal(err)
				}
				committed := time.Now()
				o := <-got
				took = append(took, time.Since(committed))
				if _, _, err := e.Accept(ctx, o.Lease, o.Turn, turn.Runtime{}); err != nil {
					b.Fatal(err)
				}
				if _, err := e.Turns.End(ctx, o.Lease, o.Turn, model.TurnDone, nil, "", nil); err != nil {
					b.Fatal(err)
				}
				if _, err := e.Turns.SaveRefs(ctx, o.Lease, nil, true, ""); err != nil {
					b.Fatal(err)
				}
			}
			slices.Sort(took)
			ms := func(q float64) float64 { return took[int(q*float64(len(took)-1))].Seconds() * 1000 }
			b.ReportMetric(ms(.5), "p50-ms")
			b.ReportMetric(ms(.99), "p99-ms")
			b.ReportMetric(ms(1), "max-ms")
			b.ReportMetric(0, "ns/op")
		})
	}
}
