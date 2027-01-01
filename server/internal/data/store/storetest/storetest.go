// Package storetest is the store suite: what every implementation of
// store.Store must do, and the migrations it needs. It never asks which
// database is underneath.
package storetest

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Run runs the suite. open returns an empty database, without botcore's
// tables, and cleans up after the test it is given.
func Run(t *testing.T, open func(t *testing.T) *dbtest.DB) {
	runStress(t, open)
	for _, tc := range []struct {
		name string
		fn   func(*suite)
	}{
		{"Now", testNow},
		{"CreateThread", testCreateThread},
		{"SubmitKeyAndOrder", testSubmit},
		{"SubmitBusy", testSubmitBusy},
		{"UnknownIDs", testUnknownIDs},
		{"BadValues", testBadValues},
		{"StaleOwnerCannotWrite", testStaleOwner},
		{"FencedRollsBack", testRollback},
		{"MistakeHoldsNothing", testMistake},
		{"FailedStatementRollsBack", testFailedStatement},
		{"RefusedWriteRollsBack", testRefusedWrite},
		{"Claim", testClaim},
		{"ClaimDuringATransaction", testClaimDuringTx},
		{"Ready", testReady},
		{"ReadyIsFair", testReadyFair},
		{"ReadyIsFairBesideOtherLooks", testReadyFairBeside},
		{"ReadyMatchesVersions", testReadyVersions},
		{"ReadyForTheEngine", testReadyEngine},
		{"ReadyWithoutARunner", testReadyLost},
		{"Renew", testRenew},
		{"RenewBesideALock", testRenewBesideALock},
		{"TurnLifecycle", testTurnLifecycle},
		{"Journal", testJournal},
		{"EventPages", testEventPages},
		{"Answer", testAnswer},
		{"CancelTurnAndThread", testCancel},
		{"CancelTree", testCancelTree},
		{"CancelledTurns", testCancelledTurns},
		{"SpawnAndJoin", testSpawn},
		{"TurnsKnowTheirTree", testTurnsKnowTheirTree},
		{"TreeSizeCountsLive", testTreeSizeCountsLive},
		{"OfferedAndLostCount", testOfferedAndLostCount},
		{"CancelChildren", testCancelChildren},
		{"NotifyNeedsTree", testNotifyNeedsTree},
		{"TreeRules", testTreeRules},
		{"Refs", testRefs},
		{"Delete", testDelete},
		{"DeletedChild", testDeletedChild},
		{"WakeAfterCommit", testWake},
		{"Committed", testCommitted},
		{"ReadyLater", testReadyLater},
		{"SubmitIn", testSubmitIn},
		{"SubmitInFails", testSubmitInFails},
		{"SubmitInRace", testSubmitInRace},
		{"SubmitInWakes", testSubmitInWakes},
		{"SubmitInHoldsNothing", testSubmitInHoldsNothing},
		{"InboxComesFirst", testInboxComesFirst},
		{"InboxBacklog", testInboxBacklog},
		{"SubmitInIsBusy", testSubmitInBusy},
		{"CommitIsFinal", testCommitIsFinal},
		{"InboxOfADeletedThread", testDeletedInbox},
		{"PurgeInbox", testPurgeInbox},
		{"Decisions", testDecisions},
		{"RefusalNeedsNoLock", testRefusalNeedsNoLock},
		{"SubmitPending", testSubmitPending},
		{"Withdraw", testWithdraw},
		{"OneOrder", testOneOrder},
		{"MoverRefuses", testMoverRefuses},
		{"SubmitInDoesNotTrustAPIRows", testSubmitInDoesNotTrustAPIRows},
		{"CancelInInbox", testCancelInInbox},
		{"CancelledRepeat", testCancelledRepeat},
		{"SteerRow", testSteerRow},
		{"InboxLongKey", testLongKeyInInbox},
		{"InboxRepeat", testRepeatInInbox},
		{"InboxRepeatBesideRow", testRepeatBesideRow},
		{"InboxRepeatedSteer", testRepeatedSteer},
		{"InboxMovers", testMoveRace},
		{"Outbox", testOutbox},
		{"OutboxTakes", testOutboxTakes},
		{"OutboxOutlivesTheThread", testOutboxOutlives},
		{"OutboxTakers", testOutboxTakers},
		{"Values", testValues},
		{"HoldIdle", testHold},
		{"Offered", testOffered},
		{"HeldByMany", testHeldBy},
		{"IdleOwnerDies", testIdleOwnerDies},
		{"Steer", testSteer},
		{"Trace", testTrace},
		{"SteerQueues", testSteerQueues},
		{"SteerCancelled", testSteerCancelled},
		{"CancelSteer", testCancelSteer},
		{"ChildResultAsTurn", testChildTurn},
		{"Orphans", testOrphans},
		{"Bots", testBots},
		{"SpawnBot", testSpawnBot},
		{"Deletions", testDeletions},
		{"DeletionTakes", testDeletionTakes},
		{"DeletionBackoff", testDeletionBackoff},
		{"StepAge", testStepAge},
		{"ReadyForTenants", testReadyTenants},
		{"DeletionsForTenants", testDeletionsTenants},
		{"Tokens", testTokens},
		{"EventsHeld", testEventsHeld},
		{"Locate", testLocate},
		{"SubmitWithin", testSubmitWithin},
		{"PathRange", testPathRange},
		{"TenantLimit", testTenantLimit},
		{"TenantOverrun", testTenantOverrun},
		{"TenantLimitInASnapshot", testTenantLimitSnapshot},
		{"UnstartTurn", testUnstartTurn},
		{"UncountTurn", testUncountTurn},
		{"Resume", testResume},
		{"ReleaseKeepsWhatIsLeft", testReleaseKeepsWhatIsLeft},
		{"ParkedTurnWakes", testParkedTurnWakes},
		{"ParkedTurnWakesInATree", testParkedTurnWakesInATree},
		{"Settled", testSettled},
		{"DeletionWaitsForTheLease", testDeletionWaitsForTheLease},
		{"GivingUp", testGivingUp},
		{"FeedSelectors", testFeedSelectors},
		{"FeedNarrowScope", testFeedNarrowScope},
		{"FeedLargeEvents", testFeedLargeEvents},
		{"FeedLateCommit", testFeedLateCommit},
		{"FeedOrderInThread", testFeedOrderInThread},
		{"FeedGeneration", testFeedGeneration},
		{"FeedGenerationsDiffer", testFeedGenerationsDiffer},
		{"FeedHistory", testFeedHistory},
		{"FeedDelete", testFeedDelete},
		{"Threads", testThreads},
		{"TextSteps", testTextSteps},
		{"CancelledOf", testCancelledOf},
		{"Notifier", testNotifier},
		{"ListStatus", testListStatus},
		{"ListFilters", testListFilters},
		{"ListSparse", testListSparse},
		{"ListTurns", testListTurns},
		{"KeyCheck", testKeyCheck},
		{"ReplaceKeyCheck", testReplaceKeyCheck},
		{"KnownNames", testKnownNames},
		{"KnownNamesOfOthers", testKnownNamesOfOthers},
		{"KnownNamesOfSpawns", testKnownNamesOfSpawns},
		{"RuntimesOfATenant", testRuntimesOfATenant},
		{"KnownNamesAfterARestore", testKnownNamesAfterARestore},
		{"NameIDsStay", testNameIDsStay},
		{"NameIDsAdded", testNameIDsAdded},
		{"KnownNamesAtOnce", testKnownNamesAtOnce},
		{"KnownNamesFoundAtOnce", testKnownNamesFoundAtOnce},
		{"Depths", testDepths},
		{"DepthsOfManyTenants", testDepthsOfManyTenants},
		{"DepthsOfWhatIsLost", testDepthsOfWhatIsLost},
		{"DepthsOfRuntimes", testDepthsOfRuntimes},
		{"DepthsOfTheFeed", testDepthsOfTheFeed},
		{"Changes", testChanges},
		{"ListTurnsPages", testListTurnsPages},
		{"ListTurnsLongKeys", testListTurnsLongKeys},
		{"Runners", testRunners},
		{"Instances", testInstances},
		{"StressSharedDatabase", stressShared},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			db := open(t)
			if err := db.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			tc.fn(&suite{T: t, ctx: ctx, s: db.Store, db: db})
		})
	}
	t.Run("Migrate", func(t *testing.T) {
		t.Parallel()
		testMigrate(t, open(t))
	})
	t.Run("FirstVersion", func(t *testing.T) {
		t.Parallel()
		testFirstVersion(t, open(t))
	})
	for _, layout := range []int{7, 100, 107} {
		t.Run(fmt.Sprint("OldLayout", layout), func(t *testing.T) {
			t.Parallel()
			testOldLayout(t, open(t), layout)
		})
	}
}

type suite struct {
	*testing.T
	ctx context.Context
	s   store.Store
	db  *dbtest.DB

	still *time.Timer // see progress; nil if the test has a limit as a whole
}

const (
	long  = time.Minute
	short = time.Millisecond
)

// full is a runtime that can do everything, and bare one that can't.
var (
	full = model.Capabilities{Replay: true, Steer: true, Park: true}
	bare = model.Capabilities{}
)

func (t *suite) ok(err error) {
	t.Helper()
	if err != nil {
		if why := context.Cause(t.ctx); why != nil && !errors.Is(err, why) {
			err = fmt.Errorf("%w: %w", why, err)
		}
		t.Fatal(err)
	}
}

func (t *suite) is(err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got error %v; want %v", err, want)
	}
}

func (t *suite) equal(got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v; want %+v", got, want)
	}
}

// sameJSON compares by meaning, because a store may reformat JSON.
func (t *suite) sameJSON(got json.RawMessage, want string) {
	t.Helper()
	var g, w any
	t.ok(json.Unmarshal([]byte(want), &w))
	if err := json.Unmarshal(got, &g); err != nil || !reflect.DeepEqual(g, w) {
		t.Fatalf("got JSON %q; want %s", got, want)
	}
}

func (t *suite) thread(tenant string) string {
	t.Helper()
	th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{tenant}, Runtime: "r1"})
	t.ok(err)
	return th.ID
}

func (t *suite) send(thread string, in store.Submission) store.Submitted {
	t.Helper()
	out, err := dbtest.Submit(t.ctx, t.s, thread, in)
	t.ok(err)
	return out
}

func (t *suite) submit(thread string) string {
	t.Helper()
	return t.send(thread, store.Submission{}).Turn.ID
}

func (t *suite) claim(thread, owner string, ttl time.Duration) model.Lease {
	t.Helper()
	l, err := t.s.Claim(t.ctx, thread, owner, ttl)
	t.ok(err)
	if l == nil {
		t.Fatalf("thread %s is not claimable", thread)
	}
	return *l
}

// expired waits until the leases on threads have run out, by the database's clock.
func (t *suite) expired(threads ...string) {
	t.Helper()
	for _, id := range threads {
		await.Until(t, "the lease to run out", func() bool { return t.peek(id).LeaseExpired })
	}
}

// redeliver makes every deletion due again that was handed out, as if the time to
// confirm it had gone by.
func (t *suite) redeliver() {
	t.Helper()
	t.db.Exec(t, `UPDATE deletions SET sent_until = $1 WHERE take IS NOT NULL`, t.db.Time(time.Now().Add(-time.Second)))
}

func (t *suite) notClaimable(thread string) {
	t.Helper()
	l, err := t.s.Claim(t.ctx, thread, "other", long)
	t.ok(err)
	if l != nil {
		t.Fatalf("thread %s was claimed; want it not claimable", thread)
	}
}

func (t *suite) fenced(l model.Lease, fn func(store.Fenced)) {
	t.Helper()
	t.ok(t.s.Fenced(t.ctx, l, func(f store.Fenced) error { fn(f); return nil }))
}

// fencedTree is fenced for what also concerns the parent or the children.
func (t *suite) fencedTree(l model.Lease, fn func(store.Fenced)) {
	t.Helper()
	t.ok(t.s.FencedTree(t.ctx, l, func(f store.Fenced) error { fn(f); return nil }))
}

// running makes a thread with one turn that owner is running.
func (t *suite) running(tenant, owner string) (model.Lease, string) {
	t.Helper()
	thread := t.thread(tenant)
	turn := t.submit(thread)
	l := t.claim(thread, owner, long)
	t.start(l, turn)
	return l, turn
}

func (t *suite) start(l model.Lease, turn string) {
	t.Helper()
	t.fenced(l, func(f store.Fenced) {
		_, err := f.StartTurn(t.ctx, turn, "v1", full)
		t.ok(err)
	})
}

func (t *suite) release(l model.Lease, ready bool) {
	t.Helper()
	t.fenced(l, func(f store.Fenced) { t.ok(f.Release(t.ctx, ready)) })
}

func (t *suite) spawn(l model.Lease, turn, key string) model.Thread {
	t.Helper()
	var child model.Thread
	t.fenced(l, func(f store.Fenced) {
		var err error
		child, err = f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: key, Runtime: "r1"})
		t.ok(err)
	})
	return child
}

func (t *suite) turn(l model.Lease, id string) model.Turn {
	t.Helper()
	var turn model.Turn
	t.fenced(l, func(f store.Fenced) {
		var err error
		turn, err = f.Turn(t.ctx, id)
		t.ok(err)
	})
	return turn
}

// offers takes runtimes as "name" or "name@version", for everyone, or with
// "tenant:" before that, for one tenant.
func offers(runtimes ...string) (out []store.RuntimeVersion) {
	for _, r := range runtimes {
		tenant, rest, ok := strings.Cut(r, ":")
		if !ok {
			tenant, rest = "", r
		}
		name, version, _ := strings.Cut(rest, "@")
		out = append(out, store.RuntimeVersion{Name: name, Version: version, Tenant: tenant})
	}
	return out
}

// ready takes runtimes as offers does.
func (t *suite) ready(limit, perTenant int, runtimes ...string) []driver.Wake {
	t.Helper()
	w, err := t.s.Ready(t.ctx, offers(runtimes...), nil, limit, perTenant)
	t.ok(err)
	return w
}

func (t *suite) isReady(thread string, runtimes ...string) bool {
	t.Helper()
	return slices.ContainsFunc(t.ready(1000, 1000, runtimes...), func(w driver.Wake) bool { return w.Thread == thread })
}

func (t *suite) logEnd(thread string) int64 {
	t.Helper()
	_, last, err := t.s.Events(t.ctx, thread, 0, 1)
	t.ok(err)
	return last
}

// parallel runs fn(0) to fn(n-1) at once and waits for all. A failure in
// one is reported by returning it.
func (t *suite) parallel(n int, fn func(i int) error) {
	t.Helper()
	start := make(chan struct{})
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			errs[i] = fn(i)
		})
	}
	close(start)
	wg.Wait()
	t.ok(errors.Join(errs...))
}

func testCreateThread(t *suite) {
	th, err := t.s.CreateThread(t.ctx, store.NewThread{
		Scope: model.Scope{"acme", "eng", "u17"}, Labels: map[string]string{"project": "p7"}, Runtime: "r1"})
	t.ok(err)
	t.equal(th, model.Thread{ID: th.ID, RootID: th.ID, Scope: model.Scope{"acme", "eng", "u17"},
		Labels: map[string]string{"project": "p7"}, Runtime: "r1"})
	t.notClaimable(th.ID) // it has nothing to do

	_, err = t.s.CreateThread(t.ctx, store.NewThread{Runtime: "r1"})
	t.is(err, model.ErrInvalid)
	_, err = t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme"}})
	t.is(err, model.ErrInvalid)
	_, err = t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme"}, Bot: "nobody"})
	t.is(err, model.ErrNotFound)
	// With both, one of them would be dropped without a word.
	_, _, err = t.s.PutBot(t.ctx, "helper", "r2", nil)
	t.ok(err)
	_, err = t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r1", Bot: "helper"})
	t.is(err, model.ErrInvalid)
}

func testSubmit(t *suite) {
	thread := t.thread("acme")
	input := []model.Message{{Role: "user", Text: "hi"}}
	sent := t.send(thread, store.Submission{Input: input, Key: "a"})
	a := sent.Turn
	t.equal(sent, store.Submitted{ID: a.ID, Origin: store.OriginAPI, Tenant: "acme", Turn: a, Created: true})
	t.equal(a, model.Turn{ID: a.ID, ThreadID: thread, N: a.N, Key: "a", Input: input, Status: model.TurnQueued})

	b := t.send(thread, store.Submission{}).Turn
	c := t.send(thread, store.Submission{}).Turn // no key never matches no key
	if !(a.N < b.N && b.N < c.N) {
		t.Fatalf("turn numbers %d, %d, %d are not in order", a.N, b.N, c.N)
	}

	t.equal(t.send(thread, store.Submission{Key: "a", MaxQueued: 1}), store.Submitted{Turn: a}) // a repeat is never busy

	// The same key at once from many callers gives one turn.
	var mu sync.Mutex
	ids := map[string]int{}
	t.parallel(8, func(int) error {
		sent, err := dbtest.Submit(t.ctx, t.s, thread, store.Submission{Key: "race"})
		mu.Lock()
		defer mu.Unlock()
		if sent.Created {
			ids[sent.Turn.ID]++
		} else {
			ids[sent.Turn.ID] += 0
		}
		return err
	})
	if len(ids) != 1 {
		t.Fatalf("one key gave %d turns", len(ids))
	}
	for _, n := range ids {
		t.equal(n, 1)
	}

	// Turns are worked on in order.
	l := t.claim(thread, "w1", long)
	for _, want := range []string{a.ID, b.ID, c.ID} {
		t.fenced(l, func(f store.Fenced) {
			head, err := f.HeadTurn(t.ctx)
			t.ok(err)
			t.equal(head.ID, want)
			t.ok(f.EndTurn(t.ctx, want, model.TurnDone, nil, ""))
		})
	}
	t.equal(t.logEnd(thread), int64(0)) // a submit writes no events
}

func testSubmitBusy(t *suite) {
	thread := t.thread("acme")
	for range 2 {
		_, _, err := t.s.Submit(t.ctx, thread, store.Submission{MaxQueued: 2})
		t.ok(err)
	}
	_, _, err := t.s.Submit(t.ctx, thread, store.Submission{MaxQueued: 2})
	t.is(err, model.ErrBusy)

	// A turn that ended makes room.
	l := t.claim(thread, "w1", long)
	t.fenced(l, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		t.ok(f.EndTurn(t.ctx, head.ID, model.TurnDone, nil, ""))
	})
	_, _, err = t.s.Submit(t.ctx, thread, store.Submission{MaxQueued: 2})
	t.ok(err)
}

func testUnknownIDs(t *suite) {
	l, turn := t.running("acme", "w1")
	_, foreign := t.running("acme", "w1")
	for _, id := range []string{"00000000-0000-0000-0000-000000000000", "nonsense", "", "x' OR 1=1 --", "zero\x00byte", "not utf-8 \xff"} {
		_, _, err := t.s.Submit(t.ctx, id, store.Submission{})
		t.is(err, model.ErrNotFound)
		_, _, err = t.s.Answer(t.ctx, id, turn, "k", json.RawMessage(`1`))
		t.is(err, model.ErrNotFound)
		_, _, err = t.s.Answer(t.ctx, l.Thread, id, "k", json.RawMessage(`1`))
		t.is(err, model.ErrNotFound)
		t.is(t.s.Delete(t.ctx, id, false), model.ErrNotFound)
		t.is(t.s.Delete(t.ctx, id, true), model.ErrNotFound)
		_, _, err = t.s.Events(t.ctx, id, 0, 10)
		t.is(err, model.ErrNotFound)
		_, err = t.s.Peek(t.ctx, id)
		t.is(err, model.ErrNotFound)
		t.notClaimable(id)
		t.is(t.s.Fenced(t.ctx, model.Lease{Thread: id, Epoch: 1, Owner: "w1"}, nil), model.ErrLeaseLost)
		states, err := t.s.Renew(t.ctx, []model.Lease{{Thread: id, Epoch: 1, Owner: "w1"}}, long)
		t.ok(err)
		t.equal(states, []model.LeaseState{{Thread: id, Lost: true}})
		if id != "" { // empty means the field is not set
			for _, target := range []model.CancelTarget{{Turn: id}, {Thread: id}, {Tree: id}} {
				_, err = t.s.Cancel(t.ctx, target)
				t.is(err, model.ErrNotFound)
			}
		}
	}
	for _, target := range []model.CancelTarget{{}, {Turn: turn, Thread: l.Thread}} {
		_, err := t.s.Cancel(t.ctx, target)
		t.is(err, model.ErrInvalid)
	}

	// A lease on one thread gives nothing on another thread's turn.
	for _, id := range []string{foreign, "nonsense", "00000000-0000-0000-0000-000000000000"} {
		t.ok(t.s.FencedTree(t.ctx, l, func(f store.Fenced) error {
			_, err := f.Turn(t.ctx, id)
			t.is(err, model.ErrNotFound)
			_, err = f.StartTurn(t.ctx, id, "v1", full)
			t.is(err, model.ErrNotFound)
			t.is(f.ParkTurn(t.ctx, id), model.ErrNotFound)
			t.is(f.EndTurn(t.ctx, id, model.TurnDone, nil, ""), model.ErrNotFound)
			_, err = f.Step(t.ctx, id, "k")
			t.is(err, model.ErrNotFound)
			t.is(f.PutStep(t.ctx, model.Step{TurnID: id, Key: "k"}), model.ErrNotFound)
			_, err = f.Append(t.ctx, id, "", model.NewEvent{Type: "x"})
			t.is(err, model.ErrNotFound)
			t.is(f.Outbox(t.ctx, id, nil), model.ErrNotFound)
			_, _, err = f.TakeAnswer(t.ctx, id, "k")
			t.is(err, model.ErrNotFound)
			_, err = f.TakeSteer(t.ctx, id)
			t.is(err, model.ErrNotFound)
			t.is(f.RequeueSteer(t.ctx, id), model.ErrNotFound)
			_, err = f.StepAge(t.ctx, id, "k")
			t.is(err, model.ErrNotFound)
			_, err = f.Spawn(t.ctx, store.NewChild{Turn: id, Key: "k", Runtime: "r1"})
			t.is(err, model.ErrNotFound)
			t.is(f.CancelChildren(t.ctx, id), model.ErrNotFound)
			t.is(f.NotifyParent(t.ctx, id), model.ErrNotFound)
			_, err = f.Children(t.ctx, []string{id})
			t.is(err, model.ErrInvalid)
			return nil
		}))
	}
}

// What the database can't store is the caller's mistake, not an internal
// error.
func testBadValues(t *suite) {
	l, turn := t.running("acme", "w1")
	refused := func(err error) {
		t.Helper()
		t.is(err, model.ErrInvalid)
		if strings.Contains(err.Error(), "SQLSTATE") || strings.Contains(err.Error(), "ERROR") {
			t.Fatalf("the message has the driver's text: %v", err)
		}
	}
	for _, key := range []string{"zero\x00byte", "not utf-8 \xff", incompressible()} {
		_, _, err := t.s.Submit(t.ctx, l.Thread, store.Submission{Key: key})
		refused(err)
	}
	_, err := t.s.Claim(t.ctx, l.Thread, "zero\x00byte", long)
	refused(err)
	_, err = t.s.Held(t.ctx, "zero\x00byte")
	refused(err)
	_, err = t.s.HeldBy(t.ctx, []string{"w1", "zero\x00byte"})
	refused(err)
	for _, data := range []string{`{broken`, `"\u0000"`, `{"a\\\u0000":1}`, "\"\xff\"", `"\ud83d"`, `"\ude00\ud83d"`} {
		refused(t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
			_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "x", Data: json.RawMessage(data)})
			return err
		}))
	}
	t.equal(t.logEnd(l.Thread), int64(0))

	// These look like the ones above and are fine.
	const fine = `["\\u0000", "\ud83d\ude00", "\u00e9\"", "é"]`
	t.fenced(l, func(f store.Fenced) {
		_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "x", Data: json.RawMessage(fine)})
		t.ok(err)
	})
	events, _, err := t.s.Events(t.ctx, l.Thread, 0, 1)
	t.ok(err)
	t.sameJSON(events[0].Data, fine)
}

// incompressible is a key too long for an index, even compressed.
func incompressible() string {
	var b strings.Builder
	for range 1000 {
		b.WriteString(rand.Text())
	}
	return b.String()
}

// A runner stalls, loses its lease, and then tries to commit.
func testStaleOwner(t *suite) {
	thread := t.thread("acme")
	turn := t.submit(thread)
	old := t.claim(thread, "w1", short)
	t.start(old, turn)
	t.expired(thread)

	// The lease ran out, but nobody took over: the owner may still write.
	t.fenced(old, func(f store.Fenced) {
		_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "late"})
		t.ok(err)
	})

	now := t.claim(thread, "w2", long)
	if now.Epoch <= old.Epoch {
		t.Fatalf("epoch went from %d to %d", old.Epoch, now.Epoch)
	}
	for name, l := range map[string]model.Lease{
		"old lease":              old,
		"old epoch, new owner":   {Thread: thread, Epoch: old.Epoch, Owner: "w2"},
		"new epoch, wrong owner": {Thread: thread, Epoch: now.Epoch, Owner: "w1"},
		"no owner":               {Thread: thread, Epoch: now.Epoch},
	} {
		for _, fenced := range []func(context.Context, model.Lease, func(store.Fenced) error) error{t.s.Fenced, t.s.FencedTree} {
			err := fenced(t.ctx, l, func(f store.Fenced) error {
				t.Errorf("%s: the write was let through", name)
				return nil
			})
			t.is(err, model.ErrLeaseLost)
		}
	}
	t.equal(t.logEnd(thread), int64(1))
	t.equal(t.turn(now, turn).Status, model.TurnRunning)

	// A released thread has no owner to write as, and neither does a
	// deleted one.
	t.release(now, false)
	t.is(t.s.Fenced(t.ctx, now, nil), model.ErrLeaseLost)
	t.is(t.s.Fenced(t.ctx, model.Lease{Thread: thread, Epoch: now.Epoch}, nil), model.ErrLeaseLost)
	t.ok(t.s.Delete(t.ctx, thread, false))
	t.is(t.s.Fenced(t.ctx, now, nil), model.ErrLeaseLost)
}

// A write that panics stores nothing, and leaves no lock and no connection behind.
func testMistake(t *suite) {
	parent, turn := t.running("acme", "w1")
	l := t.claim(t.spawn(parent, turn, "k").ID, "w2", long)
	for range 20 { // more than there are connections
		for _, write := range []func(context.Context, model.Lease, func(store.Fenced) error) error{t.s.Fenced, t.s.FencedTree} {
			func() {
				defer func() { t.equal(recover(), "a mistake of the test") }()
				_ = write(t.ctx, l, func(f store.Fenced) error {
					_, err := f.Append(t.ctx, "", "", model.NewEvent{Type: "x"})
					t.ok(err)
					panic("a mistake of the test")
				})
			}()
		}
	}
	t.fencedTree(l, func(f store.Fenced) { t.equal(f.Thread().LastSeq, int64(0)) })
	t.ok(t.s.Delete(t.ctx, l.Thread, false))
}

func testRollback(t *suite) {
	l, turn := t.running("acme", "w1")
	boom := errors.New("boom")
	var child string
	err := t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
		_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "x"})
		t.ok(err)
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "k", Kind: model.KindStep, State: model.StepBegun}))
		t.ok(f.SaveRefs(t.ctx, map[string]string{"a": "1"}))
		th, err := f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "c", Runtime: "r1"})
		t.ok(err)
		child = th.ID
		t.ok(f.EndTurn(t.ctx, turn, model.TurnDone, nil, ""))
		t.ok(f.Release(t.ctx, false))
		return boom
	})
	t.is(err, boom)

	_, err = t.s.Peek(t.ctx, child)
	t.is(err, model.ErrNotFound)
	t.fenced(l, func(f store.Fenced) { // still the owner
		t.equal(f.Thread().LastSeq, int64(0))
		step, err := f.Step(t.ctx, turn, "k")
		t.ok(err)
		t.equal(step, (*model.Step)(nil))
		refs, err := f.Refs(t.ctx)
		t.ok(err)
		t.equal(len(refs), 0)
	})
	t.equal(t.turn(l, turn).Status, model.TurnRunning)
}

// What a transaction did before a statement failed is not stored, even if
// the caller overlooks the error.
func testFailedStatement(t *suite) {
	l, turn := t.running("acme", "w1")
	good, bad := model.NewEvent{Type: "x"}, model.NewEvent{Type: "x", Data: json.RawMessage(`{broken`)}
	if err := t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
		if _, err := f.Append(t.ctx, turn, "", good, bad); err == nil {
			t.Error("an event that is not JSON was accepted")
		}
		return nil
	}); err == nil {
		t.Error("the commit worked")
	}
	t.equal(t.logEnd(l.Thread), int64(0))
}

// A caller that gives up is told so, and nothing else is wrong.
func testGivingUp(t *suite) {
	l, turn := t.running("acme", "w1")
	gone, cancel := context.WithCancel(t.ctx)
	givesUp := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, context.Canceled) || errors.Is(err, model.ErrUnavailable) {
			t.Fatalf("%s: %v; want context.Canceled alone", what, err)
		}
	}
	givesUp("in a transaction", t.s.Fenced(gone, l, func(f store.Fenced) error {
		_, err := f.Append(gone, turn, "", model.NewEvent{Type: "x"})
		t.ok(err)
		cancel()
		_, err = f.Append(gone, turn, "", model.NewEvent{Type: "y"})
		return err
	}))
	_, _, err := t.s.Submit(gone, l.Thread, store.Submission{})
	givesUp("Submit", err)
	_, err = t.s.Peek(gone, l.Thread)
	givesUp("Peek", err)
	_, _, err = t.s.Events(gone, l.Thread, 0, 1)
	givesUp("Events", err)

	// A loop of botcore's own that gave the call a time sees an outage.
	late, end := context.WithCancelCause(t.ctx)
	end(fmt.Errorf("%w: too slow", model.ErrUnavailable))
	_, err = t.s.Peek(late, l.Thread)
	t.is(err, model.ErrUnavailable)
	_, err = t.s.HeldBy(late, []string{"w1"})
	t.is(err, model.ErrUnavailable)
	t.is(t.s.Fenced(late, l, func(store.Fenced) error { return nil }), model.ErrUnavailable)
	t.equal(t.logEnd(l.Thread), int64(0))
}

func testClaim(t *suite) {
	thread := t.thread("acme")
	t.submit(thread)
	first := t.claim(thread, "w1", long)
	t.equal(first.Epoch, int64(1))
	t.notClaimable(thread)
	held, err := t.s.Held(t.ctx, "w1")
	t.ok(err)
	t.equal(held, 1)

	// Renew can't shorten it for sure: it refuses a turn that has waited longer than that.
	t.db.Exec(t, `UPDATE threads SET lease_until = $2 WHERE id = $1`, thread, t.db.Time(time.Now().Add(-time.Second)))
	held, err = t.s.Held(t.ctx, "w1")
	t.ok(err)
	t.equal(held, 0)
	second := t.claim(thread, "w2", long)
	t.equal(second.Epoch, int64(2))

	// Released with work left: claimable at once. Without: not at all.
	t.release(second, true)
	third := t.claim(thread, "w3", long)
	t.release(third, false)
	t.notClaimable(thread)
	t.submit(thread)
	t.claim(thread, "w4", short)
	t.expired(thread)

	t.equal(t.isReady(thread, "r1"), true)

	// Many claims at once: one wins.
	var mu sync.Mutex
	won := 0
	t.parallel(8, func(int) error {
		l, err := t.s.Claim(t.ctx, thread, "racer", long)
		if l != nil {
			mu.Lock()
			won++
			mu.Unlock()
		}
		return err
	})
	t.equal(won, 1)

	_, err = t.s.Claim(t.ctx, thread, "", long)
	t.is(err, model.ErrInvalid)
}

// A lease has run out, but its owner is in the middle of a write that gives
// the thread up. A claim made meanwhile may skip the thread or wait for the
// write, but it must not take the thread from under it.
func testClaimDuringTx(t *suite) {
	thread := t.thread("acme")
	t.submit(thread)
	l := t.claim(thread, "w1", short)
	t.expired(thread)
	var claimed *model.Lease
	done := make(chan error, 1)
	t.fenced(l, func(f store.Fenced) {
		go func() {
			var err error
			claimed, err = t.s.Claim(t.ctx, thread, "w2", long)
			done <- err
		}()
		select {
		case err := <-done: // skipped
			done <- err
		case <-time.After(50 * time.Millisecond): // waiting
		}
		t.ok(f.Release(t.ctx, false))
	})
	t.ok(<-done)
	t.equal(claimed, (*model.Lease)(nil))
}

func testReady(t *suite) {
	thread := t.thread("acme")
	t.equal(t.isReady(thread, "r1"), false) // nothing to do
	turn := t.submit(thread)
	t.equal(t.ready(10, 10, "r1"), []driver.Wake{{Thread: thread, Tenant: "acme"}})

	// 1: the runtime.
	t.equal(t.isReady(thread, "r2"), false)
	t.equal(t.isReady(thread), false)
	t.equal(t.isReady(thread, "r2", "r1"), true)

	// 2: marked for settling, whatever the runtime. A claim clears it.
	_, err := t.s.Cancel(t.ctx, model.CancelTarget{Thread: thread})
	t.ok(err)
	t.equal(t.isReady(thread), true)
	p, err := t.s.Peek(t.ctx, thread)
	t.ok(err)
	t.equal(p, store.Peeked{Tenant: "acme", Runtime: "r1", Settle: true, Ready: true, Head: turn, Cancelled: true})
	l := t.claim(thread, "w1", long)
	t.equal(t.isReady(thread, "r1"), false) // a live lease
	p, err = t.s.Peek(t.ctx, thread)
	t.ok(err)
	t.equal(p, store.Peeked{Tenant: "acme", Runtime: "r1", Owned: true, Owner: "w1", Epoch: 1, Ready: true, Head: turn, Cancelled: true})
	t.end(l, turn, model.TurnCancelled) // or its cancel marks the thread again
	turn = t.submit(thread)
	t.release(l, true)
	t.equal(t.isReady(thread), false)

	// 3: a lease that ran out. A few are listed whatever the runtime.
	t.claim(thread, "w1", short)
	await.Until(t, "the lease to have run out a while ago", func() bool { return t.peek(thread).ExpiredFor >= 5*short })
	t.equal(t.isReady(thread), true)
	p, err = t.s.Peek(t.ctx, thread)
	t.ok(err)
	if p.ExpiredFor < 5*short || p.ExpiredFor > time.Minute {
		t.Errorf("a lease of %s that began a moment ago has run out %s ago", short, p.ExpiredFor)
	}
	p.ExpiredFor = 0
	t.equal(p, store.Peeked{Tenant: "acme", Runtime: "r1", Owned: true, Owner: "w1", Epoch: 2, LeaseExpired: true, Ready: true, Head: turn})

	// The one that has been ready longest is first.
	older, newer := t.thread("b"), t.thread("b")
	t.submit(older)
	t.submit(newer)
	t.submit(older) // more work doesn't move it back
	var got []string
	for _, w := range t.ready(10, 10, "r1") {
		if w.Tenant == "b" {
			got = append(got, w.Thread)
		}
	}
	t.equal(got, []string{older, newer})
}

func testReadyFair(t *suite) {
	for range 20 {
		t.submit(t.thread("busy"))
	}
	t.submit(t.thread("quiet1"))
	t.submit(t.thread("quiet2"))
	count := map[string]int{}
	for _, w := range t.ready(100, 3, "r1") {
		count[w.Tenant]++
	}
	t.equal(count, map[string]int{"busy": 3, "quiet1": 1, "quiet2": 1})
	t.equal(len(t.ready(4, 3, "r1")), 4)

	// With room for one, every tenant gets its turn.
	seen := map[string]bool{}
	for range 200 {
		seen[t.ready(1, 1, "r1")[0].Tenant] = true
	}
	t.equal(len(seen), 3)
}

// Looks for one thing and looks for another come in turns, as when the runners of a
// runtime have room only now and then. Every tenant gets its turn in the looks that
// are for it, whatever the others are for.
func testReadyFairBeside(t *suite) {
	const tenants, looks = 12, 300 // Postgres draws them, and 40 looks are usual
	on := func(tenant, runtime string) {
		th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{tenant}, Runtime: runtime})
		t.ok(err)
		t.submit(th.ID)
	}
	var own []string
	for i := range tenants {
		tenant := fmt.Sprintf("t%02d", i)
		t.submit(t.thread(tenant))
		t.park(tenant, "1")
		own = append(own, tenant+":r1")
	}
	// The others' tenant is the last one, also in the order of the names.
	t.submit(t.thread("z"))
	t.park("z", "2")
	on("z", "r2")
	on("z", "r3")
	for name, turns := range map[string]func(look int) (these, others []string){
		"runtimes":             func(int) (these, others []string) { return []string{"r1"}, []string{"r2"} },
		"versions":             func(int) (these, others []string) { return []string{"r1@1"}, []string{"r1@2"} },
		"tenants":              func(int) (these, others []string) { return own, []string{"z:r1"} },
		"runtimes in new sets": func(i int) (these, others []string) { return []string{"r1", fmt.Sprint("n", i)}, []string{"r2"} },
		"versions in new sets": func(i int) (these, others []string) { return []string{"r1@1", fmt.Sprint("r3@", i)}, []string{"r3"} },
		"tenants in other sets": func(i int) (these, others []string) {
			return append([]string{"z:r2"}, own...), []string{"z:r2", "z:r3"}
		},
	} {
		seen := map[string]bool{}
		for i := 0; i < looks && len(seen) < tenants; i++ {
			these, others := turns(i)
			for _, w := range t.ready(4, 2, these...) {
				if w.Tenant != "z" {
					seen[w.Tenant] = true
				}
			}
			t.equal(len(t.ready(4, 2, others...)) > 0, true)
		}
		if len(seen) != tenants {
			t.Errorf("%s: %d looks list %d of the %d tenants", name, looks, len(seen), tenants)
		}
	}
}

// park makes a thread that is ready again after its turn parked on a version.
func (t *suite) park(tenant, version string) string {
	t.Helper()
	thread := t.thread(tenant)
	turn := t.submit(thread)
	t.fenced(t.claim(thread, "w1", long), func(f store.Fenced) {
		_, err := f.StartTurn(t.ctx, turn, version, full)
		t.ok(err)
		t.ok(f.ParkTurn(t.ctx, turn))
		t.ok(f.Release(t.ctx, true))
	})
	return thread
}

// A thread that nobody here can run is not listed, so it doesn't use up its
// tenant's places.
func testReadyVersions(t *suite) {
	var parked []string
	for range 4 {
		parked = append(parked, t.park("acme", "1"))
	}
	t.submit(parked[0]) // the parked turn is the head, not this one
	fresh := t.thread("acme")
	t.submit(fresh)

	list := func(limit int, runtimes ...string) (got []string) {
		for _, w := range t.ready(limit, 4, runtimes...) {
			got = append(got, w.Thread)
		}
		return got
	}
	t.equal(list(4, "r1@2"), []string{fresh})
	t.equal(list(10, "r1@1"), parked)
	t.equal(list(10, "r1@2", "r1@1"), parked)
	t.equal(list(10, "r1"), parked) // no version offered matches any
	t.equal(len(list(10, "r2@1")), 0)
	t.equal(len(list(10, "r2@1", "r1@3")), 1)

	// A turn that started on an unnamed version runs on any.
	unnamed := t.park("other", "")
	t.equal(t.isReady(unnamed, "r1@2"), true)
	t.equal(t.isReady(unnamed, "r2@2"), false)
}

// Work for the engine itself needs no runtime and has its own limit.
func testReadyEngine(t *suite) {
	want := map[string]bool{}
	for i := range 6 {
		thread := t.thread("acme")
		t.submit(thread)
		if i%2 == 0 {
			_, err := t.s.Cancel(t.ctx, model.CancelTarget{Thread: thread})
			t.ok(err)
		} else {
			t.claim(thread, "w1", short)
		}
		want[thread] = true
	}
	for thread := range want {
		if t.peek(thread).Owned {
			t.expired(thread)
		}
	}
	plain := t.thread("acme")
	t.submit(plain)

	got := map[string]bool{}
	for _, w := range t.ready(10, 1) {
		t.equal(w.Tenant, "acme")
		got[w.Thread] = true
	}
	t.equal(got, want)
	t.equal(len(t.ready(2, 1)), 4) // two that are to settle, and two whose owner is gone

	// Each group has the whole limit, the engine's come first, and no
	// thread is in two.
	both := t.ready(6, 1, "r1")
	t.equal(len(both), 7)
	t.equal(both[6].Thread, plain)
	seen := map[string]bool{}
	for _, w := range both {
		seen[w.Thread] = true
	}
	t.equal(len(seen), 7)
}

// Threads whose owner is gone and that nobody here can go on with don't keep out
// those that somebody can. Each of them is listed at some time.
func testReadyLost(t *suite) {
	lose := func(runtime, version string) string {
		th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: runtime})
		t.ok(err)
		turn := t.submit(th.ID)
		l := t.claim(th.ID, "w1", short)
		if version != "" {
			t.fenced(l, func(f store.Fenced) {
				_, err := f.StartTurn(t.ctx, turn, version, full)
				t.ok(err)
			})
		}
		return th.ID
	}
	others := map[string]bool{}
	for range store.ReadyUnserved + 2 {
		others[lose("r2", "")] = true
	}
	others[lose("r1", "v2")] = true // it goes on with that version only
	served := map[string]bool{lose("r1", "v1"): true, lose("r1", ""): true}
	t.expired(slices.Concat(slices.Collect(maps.Keys(others)), slices.Collect(maps.Keys(served)))...)
	seen := map[string]bool{}
	for range 1000 {
		n, mine := 0, 0
		for _, w := range t.ready(100, 100, "r1@v1") {
			if served[w.Thread] {
				mine++
				continue
			}
			n++
			seen[w.Thread] = true
		}
		t.equal([]int{mine, n}, []int{len(served), store.ReadyUnserved})
		if len(seen) == len(others) {
			break
		}
	}
	t.equal(seen, others)
	t.equal(len(t.ready(1, 100, "r1@v1")), 2)
	// A runner for one tenant is one for the threads of that tenant.
	t.equal(len(t.ready(100, 100, "acme:r1@v1")), len(served)+store.ReadyUnserved)
	t.equal(len(t.ready(100, 100, "other:r1@v1")), store.ReadyUnserved)
}

func testRenew(t *suite) {
	plain, plainTurn := t.running("acme", "w1")
	cancelled, turn := t.running("acme", "w1")
	lost, _ := t.running("acme", "w1")
	t.release(lost, false)
	queued := t.thread("acme")
	t.submit(queued)
	offered := t.claim(queued, "w1", short) // its turn has not started
	between := t.idle("w1")
	_, err := t.s.Renew(t.ctx, []model.Lease{between}, short)
	t.ok(err)
	t.expired(queued, between.Thread)

	running, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: turn})
	t.ok(err)
	t.equal(running, []store.RunningTurn{{Thread: cancelled.Thread, Turn: turn, Owner: "w1"}})
	_, err = t.s.Cancel(t.ctx, model.CancelTarget{Thread: queued})
	t.ok(err)

	stale := plain
	stale.Epoch--
	foreign := plain
	foreign.Owner = "w2"
	// Repeated identities retain their positions and states. A different
	// epoch or owner of the same thread must never share the live answer.
	states, err := t.s.Renew(t.ctx, []model.Lease{plain, cancelled, lost, stale, offered, between, plain, cancelled, stale, foreign, lost}, long)
	t.ok(err)
	t.equal(states, []model.LeaseState{
		{Thread: plain.Thread, RunningTurn: plainTurn},
		{Thread: cancelled.Thread, CancelledTurn: turn, RunningTurn: turn},
		{Thread: lost.Thread, Lost: true},
		{Thread: plain.Thread, Lost: true},
		{Thread: queued, NotRenewed: true},
		{Thread: between.Thread},
		{Thread: plain.Thread, RunningTurn: plainTurn},
		{Thread: cancelled.Thread, CancelledTurn: turn, RunningTurn: turn},
		{Thread: plain.Thread, Lost: true},
		{Thread: plain.Thread, Lost: true},
		{Thread: lost.Thread, Lost: true},
	})
	t.equal(t.peek(between.Thread).LeaseExpired, false) // it had run out, and is live again
	t.claim(queued, "w2", long)

	// A turn that an earlier owner left running doesn't run under this lease.
	t.release(plain, true)
	plain = t.claim(plain.Thread, "w2", long)
	t.equal(t.renew(plain), model.LeaseState{Thread: plain.Thread, NotRenewed: true})

	states, err = t.s.Renew(t.ctx, nil, long)
	t.ok(err)
	t.equal(len(states), 0)
}

// A transaction has one of a runner's threads locked. The runner's other
// leases are extended, during it where the database can do that and else after
// it, and none is reported as lost.
func testRenewBesideALock(t *suite) {
	locked, _ := t.running("acme", "w1")
	free, _ := t.running("acme", "w1")
	leases := []model.Lease{locked, free}
	type answer struct {
		states []model.LeaseState
		err    error
	}
	answers := make(chan answer, 1)
	var got answer
	during := false
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
		if err := dbtest.ExecTx(t.ctx, tx, `UPDATE threads SET epoch = epoch WHERE id = $1`, locked.Thread); err != nil {
			return err
		}
		go func() {
			states, err := t.s.Renew(t.ctx, leases, long)
			answers <- answer{states, err}
		}()
		wait := 300 * time.Millisecond // SQLite waits for the transaction
		if t.db.Pool() != nil {
			wait = 20 * time.Second
		}
		select {
		case got = <-answers:
			during = true
		case <-time.After(wait):
		}
		return nil
	}))
	if !during {
		got = <-answers
	}
	t.ok(got.err)
	t.equal([]bool{got.states[0].Lost, got.states[1].Lost, got.states[1].NotRenewed}, []bool{false, false, false})
	t.equal(got.states[0].NotRenewed, during)
	t.equal(during, t.db.Pool() != nil)
	t.equal(t.renew(locked).NotRenewed, false) // it goes on once the transaction is over
}

// A start or a spawn that a unique index refuses can't be passed over: nothing that
// the transaction did is stored, although its function returns no error.
func testRefusedWrite(t *suite) {
	l, turn := t.running("acme", "w1")
	second := t.submit(l.Thread)
	t.spawn(l, turn, "used")
	for name, refused := range map[string]func(store.Fenced) error{
		"start": func(f store.Fenced) error { _, err := f.StartTurn(t.ctx, second, "v1", full); return err },
		"spawn": func(f store.Fenced) error {
			_, err := f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "used", Runtime: "r1"})
			return err
		},
	} {
		if err := t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
			t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: name}))
			t.is(refused(f), model.ErrInvalid)
			return nil
		}); err == nil {
			t.Errorf("%s: the transaction with the refused write was committed", name)
		}
		t.fenced(l, func(f store.Fenced) {
			step, err := f.Step(t.ctx, turn, name)
			t.ok(err)
			t.equal(step, (*model.Step)(nil))
		})
	}
}

func testTurnLifecycle(t *suite) {
	thread := t.thread("acme")
	first, second := t.submit(thread), t.submit(thread)
	l := t.claim(thread, "w1", long)
	t.fenced(l, func(f store.Fenced) {
		t.is(f.ParkTurn(t.ctx, first), model.ErrInvalid) // not running
		n, err := f.StartTurn(t.ctx, first, "v1", full)
		t.ok(err)
		t.equal([]any{n.Attempt, n.First, n.QueuedAt.IsZero(), n.StartedAt.Before(n.QueuedAt)}, []any{1, true, false, false})
		was := n
		n, err = f.StartTurn(t.ctx, first, "v1", full)
		t.ok(err)
		t.equal([]any{n.Attempt, n.First, n.QueuedAt.Equal(was.QueuedAt), n.StartedAt.Equal(was.StartedAt)}, []any{2, false, true, true})
	})
	turn := t.turn(l, first)
	t.equal([]any{turn.Status, turn.Attempts, turn.RuntimeVersion, turn.CanPark, turn.CanSteer, turn.Epoch},
		[]any{model.TurnRunning, 2, "v1", true, true, l.Epoch})
	p, err := t.s.Peek(t.ctx, thread)
	t.ok(err)
	t.equal(p, store.Peeked{Tenant: "acme", Runtime: "r1", RuntimeVersion: "v1", Owned: true, Owner: "w1", Epoch: 1, Ready: true,
		Head: first, Accepted: true, Attempts: 2})

	// One turn at a time.
	t.is(t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
		_, err := f.StartTurn(t.ctx, second, "v1", full)
		return err
	}), model.ErrInvalid)

	t.fenced(l, func(f store.Fenced) {
		t.ok(f.ParkTurn(t.ctx, first))
		head, err := f.HeadTurn(t.ctx) // a parked turn stays ahead of the queue
		t.ok(err)
		t.equal([]any{head.ID, head.Status, head.Attempts}, []any{first, model.TurnParked, 0})
		n, err := f.StartTurn(t.ctx, first, "v1", full)
		t.ok(err)
		t.equal([]any{n.Attempt, n.First}, []any{1, false})
		t.is(f.EndTurn(t.ctx, first, model.TurnParked, nil, ""), model.ErrInvalid)
		t.ok(f.EndTurn(t.ctx, first, model.TurnFailed, json.RawMessage(`{"a":1}`), "it broke"))
		t.is(f.EndTurn(t.ctx, first, model.TurnDone, nil, ""), model.ErrInvalid)
		_, err = f.StartTurn(t.ctx, first, "v1", full)
		t.is(err, model.ErrInvalid)
		t.ok(f.EndTurn(t.ctx, second, model.TurnCancelled, nil, ""))
		head, err = f.HeadTurn(t.ctx)
		t.ok(err)
		t.equal(head, (*model.Turn)(nil))
	})
	turn = t.turn(l, first)
	t.equal([]any{turn.Status, turn.Error}, []any{model.TurnFailed, "it broke"})
	t.sameJSON(turn.Result, `{"a":1}`)
}

func testJournal(t *suite) {
	l, turn := t.running("acme", "w1")
	step := model.Step{TurnID: turn, Key: "pay", Kind: model.KindStep, Effect: model.EffectOnce,
		State: model.StepBegun, Attempts: 1, Epoch: l.Epoch}
	t.fenced(l, func(f store.Fenced) {
		got, err := f.Step(t.ctx, turn, "pay")
		t.ok(err)
		t.equal(got, (*model.Step)(nil))
		t.ok(f.PutStep(t.ctx, step))
	})
	t.fenced(l, func(f store.Fenced) {
		got, err := f.Step(t.ctx, turn, "pay")
		t.ok(err)
		t.equal(*got, step)
		step.State, step.Attempts, step.Value = model.StepDone, 2, json.RawMessage(`"ok"`)
		t.ok(f.PutStep(t.ctx, step))
		got, err = f.Step(t.ctx, turn, "pay")
		t.ok(err)
		t.equal(*got, step)
		t.ok(f.Outbox(t.ctx, turn, []model.OutboxJob{{Queue: "q", Kind: "k", Data: json.RawMessage(`{}`)}, {Queue: "q"}}))
	})
}

func testEventPages(t *suite) {
	l, turn := t.running("acme", "w1")
	t.fenced(l, func(f store.Fenced) {
		last, err := f.Append(t.ctx, turn, "s1", model.NewEvent{Type: "a", ID: "e1", Data: json.RawMessage(`{"n":1}`)}, model.NewEvent{Type: "b"})
		t.ok(err)
		t.equal(last, int64(2))
		last, err = f.Append(t.ctx, "", "", model.NewEvent{Type: "c"})
		t.ok(err)
		t.equal(last, int64(3))
		last, err = f.Append(t.ctx, turn, "") // nothing to add
		t.ok(err)
		t.equal(last, int64(3))
	})
	page, last, err := t.s.Events(t.ctx, l.Thread, 0, 2)
	t.ok(err)
	t.equal(last, int64(3))
	t.equal(len(page), 2)
	e := page[0]
	t.sameJSON(e.Data, `{"n":1}`)
	if age := time.Since(e.Time); age < -time.Hour || age > time.Hour {
		t.Fatalf("event time %v", e.Time)
	}
	e.Data, e.Time = nil, time.Time{}
	t.equal(e, model.Event{ThreadID: l.Thread, Seq: 1, TurnID: turn, StepKey: "s1", Type: "a", ID: "e1"})
	page, last, err = t.s.Events(t.ctx, l.Thread, 2, 10)
	t.ok(err)
	t.equal([]any{len(page), page[0].Seq, page[0].Type, page[0].TurnID, last}, []any{1, int64(3), "c", "", int64(3)})
	page, last, err = t.s.Events(t.ctx, l.Thread, 3, 10)
	t.ok(err)
	t.equal([]any{len(page), last}, []any{0, int64(3)})
}

func testAnswer(t *suite) {
	l, turn := t.running("acme", "w1")
	_, _, err := t.s.Answer(t.ctx, l.Thread, turn, "q", json.RawMessage(`"yes"`))
	t.is(err, model.ErrNotFound) // not asked yet
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "work", Kind: model.KindStep, State: model.StepBegun}))
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepBegun}))
		_, found, err := f.TakeAnswer(t.ctx, turn, "q")
		t.ok(err)
		t.equal(found, false)
		t.ok(f.ParkTurn(t.ctx, turn))
		t.ok(f.Release(t.ctx, false))
	})
	t.notClaimable(l.Thread)

	_, _, err = t.s.Answer(t.ctx, l.Thread, turn, "work", json.RawMessage(`1`))
	t.is(err, model.ErrNotFound) // a step, but not a question
	_, _, err = t.s.Answer(t.ctx, t.thread("acme"), turn, "q", json.RawMessage(`1`))
	t.is(err, model.ErrNotFound) // another thread's question
	_, _, err = t.s.Answer(t.ctx, l.Thread, turn, "q", nil)
	t.is(err, model.ErrInvalid)
	_, _, err = t.s.Answer(t.ctx, l.Thread, turn, "q", json.RawMessage(`{`))
	t.is(err, model.ErrInvalid)
	// The form of an id tells nobody more than that there is no such question.
	for name, id := range map[string]string{"unknown turn": "00000000-0000-4000-8000-000000000000", "malformed turn": "nope"} {
		t.Run(name, func(tt *testing.T) {
			s := *t
			s.T = tt
			_, _, err := s.s.Answer(s.ctx, l.Thread, id, "q", json.RawMessage(`1`))
			s.is(err, model.ErrNotFound)
			s.equal(err.Error(), fmt.Sprintf("not found: turn %s of thread %s has not asked a question %q", id, l.Thread, "q"))
		})
	}
	t.notClaimable(l.Thread)

	refused, _, err := t.s.Answer(t.ctx, l.Thread, turn, "q", json.RawMessage(`"yes"`))
	t.ok(err)
	t.equal(refused, model.AnswerRefusal(""))
	refused, _, err = t.s.Answer(t.ctx, l.Thread, turn, "q", json.RawMessage(`"no"`))
	t.ok(err)
	t.equal(refused, model.AnswerAnswered)

	l = t.claim(l.Thread, "w2", long)
	for range 2 { // a rerun reads the same answer
		t.fenced(l, func(f store.Fenced) {
			got, found, err := f.TakeAnswer(t.ctx, turn, "q")
			t.ok(err)
			t.equal(found, true)
			t.sameJSON(got, `"yes"`)
		})
	}

	// Nobody reads an answer to a turn that has ended.
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "late", Kind: model.KindAsk, State: model.StepBegun}))
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "old", Kind: model.KindAsk, State: model.StepFailed}))
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepDone, Value: json.RawMessage(`"yes"`)}))
		t.ok(f.EndTurn(t.ctx, turn, model.TurnDone, nil, ""))
		t.ok(f.Release(t.ctx, false))
	})
	q := t.listen()
	refused, _, err = t.s.Answer(t.ctx, l.Thread, turn, "late", json.RawMessage(`1`))
	t.ok(err)
	t.equal(refused, model.AnswerTurnEnded)
	for key, want := range map[string]model.AnswerRefusal{"old": model.AnswerExpired, "q": model.AnswerAnswered} {
		refused, _, err = t.s.Answer(t.ctx, l.Thread, turn, key, json.RawMessage(`1`))
		t.ok(err)
		t.equal(refused, want)
	}
	t.equal(len(q.take()), 0)
	t.notClaimable(l.Thread)
	t.submit(l.Thread)
	t.fenced(t.claim(l.Thread, "w3", long), func(f store.Fenced) {
		_, found, err := f.TakeAnswer(t.ctx, turn, "late")
		t.ok(err)
		t.equal(found, false)
	})
	t.equal(t.logEnd(l.Thread), int64(0))
}

func testCancel(t *suite) {
	l, first := t.running("acme", "w1")
	second := t.submit(l.Thread)

	// One turn, which is queued: its neighbours are left alone.
	running, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: second})
	t.ok(err)
	t.equal(len(running), 0)
	t.equal(t.turn(l, first).CancelRequested, false)
	t.equal(t.turn(l, second).CancelRequested, true)
	t.equal(t.turn(l, second).Status, model.TurnQueued) // it ends nothing

	// The whole thread, twice.
	for range 2 {
		running, err = t.s.Cancel(t.ctx, model.CancelTarget{Thread: l.Thread})
		t.ok(err)
		t.equal(running, []store.RunningTurn{{Thread: l.Thread, Turn: first, Owner: "w1"}})
	}
	t.equal(t.turn(l, first).CancelRequested, true)

	// A parked turn has no runner, and its thread becomes ready.
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.ParkTurn(t.ctx, first))
		t.ok(f.Release(t.ctx, false))
	})
	t.equal(t.isReady(l.Thread), true) // the cancel is still to be done
	running, err = t.s.Cancel(t.ctx, model.CancelTarget{Turn: first})
	t.ok(err)
	t.equal(len(running), 0)
	t.equal(t.isReady(l.Thread), true)

	// Turns that have ended are not marked, and wake nothing.
	l = t.claim(l.Thread, "w2", long)
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.EndTurn(t.ctx, first, model.TurnCancelled, nil, ""))
		t.ok(f.EndTurn(t.ctx, second, model.TurnCancelled, nil, ""))
		t.ok(f.Release(t.ctx, false))
	})
	for _, target := range []model.CancelTarget{{Turn: first}, {Thread: l.Thread}, {Tree: l.Thread}} {
		_, err = t.s.Cancel(t.ctx, target)
		t.ok(err)
	}
	t.notClaimable(l.Thread)
	t.equal(t.logEnd(l.Thread), int64(0))
}

func testCancelledTurns(t *suite) {
	l, first := t.running("acme", "w1")
	var queued []string
	for range 4 {
		queued = append(queued, t.submit(l.Thread))
	}
	cancelled := func() (got []string) {
		t.fenced(l, func(f store.Fenced) {
			turns, err := f.CancelledTurns(t.ctx)
			t.ok(err)
			for _, turn := range turns {
				t.equal([]any{turn.Status, turn.CancelRequested}, []any{model.TurnQueued, true})
				got = append(got, turn.ID)
			}
		})
		return got
	}
	t.equal(len(cancelled()), 0)
	// The running turn is not in the list, and the last cancel isn't first.
	for _, id := range []string{queued[3], first, queued[1]} {
		_, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: id})
		t.ok(err)
	}
	t.equal(cancelled(), []string{queued[1], queued[3]})
	t.fenced(l, func(f store.Fenced) { t.ok(f.EndTurn(t.ctx, queued[1], model.TurnCancelled, nil, "")) })
	t.equal(cancelled(), []string{queued[3]})
}

func testCancelTree(t *suite) {
	root, rootTurn := t.running("acme", "w1")
	mid := t.spawn(root, rootTurn, "mid")
	midLease := t.claim(mid.ID, "w2", long)
	var midTurn string
	t.fenced(midLease, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		midTurn = head.ID
		_, err = f.StartTurn(t.ctx, midTurn, "v1", full)
		t.ok(err)
	})
	leaf := t.spawn(midLease, midTurn, "leaf")
	t.equal([]any{leaf.Depth, leaf.ParentID, leaf.RootID}, []any{2, mid.ID, root.Thread})

	// From the middle: the root is not touched.
	running, err := t.s.Cancel(t.ctx, model.CancelTarget{Tree: mid.ID})
	t.ok(err)
	t.equal(running, []store.RunningTurn{{Thread: mid.ID, Turn: midTurn, Owner: "w2"}})
	t.equal(t.turn(root, rootTurn).CancelRequested, false)
	t.equal(t.isReady(leaf.ID), true) // marked for settling, so no runtime needed

	running, err = t.s.Cancel(t.ctx, model.CancelTarget{Tree: root.Thread})
	t.ok(err)
	t.equal(len(running), 2)
	t.equal(t.turn(root, rootTurn).CancelRequested, true)
	for _, id := range []string{root.Thread, mid.ID, leaf.ID} {
		t.equal(t.logEnd(id), int64(0))
	}
}

func testSpawn(t *suite) {
	th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme", "eng"}, Labels: map[string]string{"p": "7"}, Runtime: "r1"})
	t.ok(err)
	turn := t.submit(th.ID)
	l := t.claim(th.ID, "w1", long)
	t.start(l, turn)

	input := []model.Message{{Role: "user", Text: "go"}}
	var a model.Thread
	t.fenced(l, func(f store.Fenced) {
		a, err = f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "a", Runtime: "r2", Input: input, Refs: map[string]string{"dir": "x"}})
		t.ok(err)
	})
	t.equal(a, model.Thread{ID: a.ID, Scope: th.Scope, Labels: th.Labels, Runtime: "r2", ParentID: th.ID, RootID: th.ID, Depth: 1})
	b := t.spawn(l, turn, "b")
	t.is(t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
		_, err := f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "a", Runtime: "r1"})
		return err
	}), model.ErrInvalid)

	stranger := t.thread("acme")
	t.fenced(l, func(f store.Fenced) {
		children, threads, err := f.TreeSize(t.ctx)
		t.ok(err)
		t.equal([]int{children, threads}, []int{2, 3})
		got, err := f.Children(t.ctx, []string{b.ID, a.ID})
		t.ok(err)
		t.equal(got, []model.ChildResult{{ThreadID: b.ID, Status: model.TurnQueued}, {ThreadID: a.ID, Status: model.TurnQueued}})
		_, err = f.Children(t.ctx, []string{a.ID, stranger})
		t.is(err, model.ErrInvalid)
		// The parent waits for its children.
		t.ok(f.ParkTurn(t.ctx, turn))
		t.ok(f.Release(t.ctx, false))
	})
	t.notClaimable(th.ID)

	// The child has its input and refs. Later turns don't change its result.
	al := t.claim(a.ID, "w2", long)
	later := t.submit(a.ID)
	t.fencedTree(al, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		t.equal(head.Input, input)
		refs, err := f.Refs(t.ctx)
		t.ok(err)
		t.equal(refs, map[string]model.Ref{"dir": {Value: "x"}})
		t.ok(f.EndTurn(t.ctx, head.ID, model.TurnFailed, json.RawMessage(`1`), "no luck"))
		t.ok(f.EndTurn(t.ctx, later, model.TurnDone, json.RawMessage(`2`), ""))
		t.ok(f.NotifyParent(t.ctx, head.ID))
		t.ok(f.Release(t.ctx, false))
	})

	l = t.claim(th.ID, "w3", long) // the child's end made it ready
	t.fencedTree(l, func(f store.Fenced) {
		got, err := f.Children(t.ctx, []string{a.ID})
		t.ok(err)
		t.equal(got, []model.ChildResult{{ThreadID: a.ID, Status: model.TurnFailed, Result: json.RawMessage(`1`), Error: "no luck"}})
		t.ok(f.NotifyParent(t.ctx, turn)) // a root has nobody to tell
	})
}

// Each turn has the tree of its thread, however it was queued, so that the
// unfinished work of a tree can be counted without its threads.
func testTurnsKnowTheirTree(t *suite) {
	l, turn := t.running("acme", "w1")
	var child, grandchild string
	t.fenced(l, func(f store.Fenced) {
		c, err := f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "c", Runtime: "r1"})
		t.ok(err)
		child = c.ID
	})
	below := t.claim(child, "w2", long)
	t.fenced(below, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		_, err = f.StartTurn(t.ctx, head.ID, "v1", full)
		t.ok(err)
		c, err := f.Spawn(t.ctx, store.NewChild{Turn: head.ID, Key: "c", Runtime: "r1"})
		t.ok(err)
		grandchild = c.ID
	})
	for _, thread := range []string{l.Thread, child, grandchild} {
		t.submit(thread)
		t.submitIn(thread, store.Submission{}, nil)
		t.move(thread)
		t.equal(t.turns(thread), 3)
	}
	var wrong int
	t.db.Row(t, []any{&wrong}, `SELECT count(*) FROM turns u JOIN threads t ON t.id = u.thread_id
		WHERE u.root_id <> t.root_id OR u.parent_id IS DISTINCT FROM t.parent_id`)
	t.equal(wrong, 0)
	var live int
	t.db.Row(t, []any{&live}, `SELECT count(*) FROM turns WHERE root_id = $1 AND parent_id IS NOT NULL`, l.Thread)
	t.equal(live, 6)
}

func testCancelChildren(t *suite) {
	l, turn := t.running("acme", "w1")
	mine := t.spawn(l, turn, "a")
	next := t.submit(l.Thread)
	other := t.spawn(l, next, "a") // spawned by another turn

	if err := t.s.Fenced(t.ctx, l, func(f store.Fenced) error { return f.CancelChildren(t.ctx, turn) }); err == nil {
		t.Fatal("CancelChildren worked without FencedTree")
	}
	h := t.listen()
	cancel := func(running ...store.RunningTurn) {
		t.Helper()
		h.all()
		t.ok(t.s.FencedTree(t.ctx, l, func(f store.Fenced) error { return f.CancelChildren(t.ctx, turn) }))
		var said []store.RunningTurn
		for _, did := range h.all() {
			said = append(said, did.Running...)
		}
		t.equal(said, running)
	}
	cancel() // they are queued
	for id, want := range map[string]bool{mine.ID: true, other.ID: false} {
		t.equal(t.isReady(id), want)
		cl := t.claim(id, "w2", long)
		t.fenced(cl, func(f store.Fenced) {
			head, err := f.HeadTurn(t.ctx)
			t.ok(err)
			t.equal([]any{head.CancelRequested, head.Status}, []any{want, model.TurnQueued})
		})
	}

	runs := t.claim(t.spawn(l, turn, "b").ID, "w3", long)
	var head string
	t.fenced(runs, func(f store.Fenced) {
		turn, err := f.HeadTurn(t.ctx)
		t.ok(err)
		head = turn.ID
	})
	t.start(runs, head)
	cancel(store.RunningTurn{Thread: runs.Thread, Turn: head, Owner: "w3"})
	got, err := t.s.CancelledOf(t.ctx, []string{"w3"})
	t.ok(err)
	t.equal(got, []store.RunningTurn{{Thread: runs.Thread, Turn: head, Owner: "w3"}})
}

func testRefs(t *suite) {
	t.bot("helper", "r-old", map[string]string{"model": "old"})
	t.bot("helper", "r-new", map[string]string{"model": "m", "skills": "s"})
	th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme"}, Bot: "helper"})
	t.ok(err)
	t.equal(th.Runtime, "r-new")
	// The thread keeps the version it started with.
	t.bot("helper", "r3", map[string]string{"model": "newest"})

	turn := t.submit(th.ID)
	l := t.claim(th.ID, "w1", long)
	t.fenced(l, func(f store.Fenced) {
		_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "x"}, model.NewEvent{Type: "y"})
		t.ok(err)
		t.ok(f.SaveRefs(t.ctx, map[string]string{"model": "mine", "big": strings.Repeat("x", model.MaxRefBytes)}))
		t.ok(f.SaveRefs(t.ctx, nil))
		_, err = f.Append(t.ctx, turn, "", model.NewEvent{Type: "z"})
		t.ok(err)
		t.ok(f.SaveRefs(t.ctx, map[string]string{"big": ""}))
		t.is(f.SaveRefs(t.ctx, map[string]string{"big": strings.Repeat("x", model.MaxRefBytes+1)}), model.ErrInvalid)
		refs, err := f.Refs(t.ctx)
		t.ok(err)
		t.equal(refs, map[string]model.Ref{"model": {Value: "mine", Seq: 2}, "skills": {Value: "s"}, "big": {Seq: 3}})
	})
}

func testDelete(t *suite) {
	root, turn := t.running("acme", "w1")
	child := t.spawn(root, turn, "a")
	cl := t.claim(child.ID, "w2", long)
	var leaf model.Thread
	t.fenced(cl, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: head.ID, Key: "k", Kind: model.KindStep, State: model.StepBegun}))
		t.ok(f.SaveRefs(t.ctx, map[string]string{"a": "b"}))
		t.ok(f.Outbox(t.ctx, head.ID, []model.OutboxJob{{Queue: "q"}}))
		_, err = f.Append(t.ctx, head.ID, "", model.NewEvent{Type: "x"})
		t.ok(err)
		leaf, err = f.Spawn(t.ctx, store.NewChild{Turn: head.ID, Key: "leaf", Runtime: "r1"})
		t.ok(err)
	})
	t.is(t.s.Delete(t.ctx, root.Thread, false), model.ErrHasChildren)
	t.is(t.s.Delete(t.ctx, child.ID, false), model.ErrHasChildren)
	t.ok(t.s.Delete(t.ctx, leaf.ID, false))

	bystander := t.thread("acme")
	t.ok(t.s.Delete(t.ctx, root.Thread, true))
	for _, id := range []string{root.Thread, child.ID, leaf.ID} {
		_, _, err := t.s.Events(t.ctx, id, 0, 1)
		t.is(err, model.ErrNotFound)
	}
	t.equal(t.logEnd(bystander), int64(0))
	t.is(t.s.Fenced(t.ctx, root, nil), model.ErrLeaseLost)
}

// A parent that waits for a child wakes up when the child is deleted, and
// finds it cancelled.
func testDeletedChild(t *suite) {
	q := t.listen()
	l, turn := t.running("acme", "w1")
	var ids []string
	for _, tree := range []bool{false, true} {
		var child, unrecorded model.Thread
		t.fenced(l, func(f store.Fenced) {
			var err error
			key := fmt.Sprint(tree)
			child, err = f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: key, Runtime: "r1"})
			t.ok(err)
			value, err := json.Marshal(map[string]string{"thread_id": child.ID})
			t.ok(err)
			t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: key, Kind: model.KindSpawn, State: model.StepDone, Value: value}))
			unrecorded, err = f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: key + "2", Runtime: "r1"})
			t.ok(err)
			t.ok(f.Release(t.ctx, false))
		})
		t.notClaimable(l.Thread)
		q.take()
		t.ok(t.s.Delete(t.ctx, child.ID, tree))
		t.equal(q.take(), []driver.Wake{{Thread: l.Thread, Tenant: "acme"}})
		t.equal(t.isReady(l.Thread, "r1"), true)
		t.ok(t.s.Delete(t.ctx, unrecorded.ID, tree))

		l = t.claim(l.Thread, "w1", long)
		ids = append(ids, child.ID)
		t.fenced(l, func(f store.Fenced) {
			var want []model.ChildResult
			for _, id := range ids {
				want = append(want, model.ChildResult{ThreadID: id, Status: model.TurnCancelled, Error: "the thread was deleted"})
			}
			got, err := f.Children(t.ctx, ids)
			t.ok(err)
			t.equal(got, want)
			_, err = f.Children(t.ctx, []string{child.ID, unrecorded.ID})
			t.is(err, model.ErrInvalid)
		})
	}

	// To another thread it is still not a child.
	other, _ := t.running("acme", "w1")
	t.fenced(other, func(f store.Fenced) {
		_, err := f.Children(t.ctx, ids)
		t.is(err, model.ErrInvalid)
	})
	q.take()
	t.ok(t.s.Delete(t.ctx, l.Thread, true)) // a root has no parent to wake
	t.equal(len(q.take()), 0)
}

// heard keeps what the store announces.
type heard struct {
	mu  sync.Mutex
	did []store.Committed
}

// listen has the store announce to what it returns.
func (t *suite) listen() *heard {
	h := &heard{}
	t.s.SetAnnouncer(func(_ context.Context, did store.Committed) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.did = append(h.did, did)
	})
	return h
}

// all returns what was announced since the last call.
func (h *heard) all() []store.Committed {
	h.mu.Lock()
	defer h.mu.Unlock()
	did := h.did
	h.did = nil
	return did
}

// take is all for a test that only looks at the wakes.
func (h *heard) take() (wakes []driver.Wake) {
	for _, did := range h.all() {
		wakes = append(wakes, did.Wakes...)
	}
	return wakes
}

func testWake(t *suite) {
	q := t.listen()
	woken := func(what string, threads ...string) {
		t.Helper()
		var want []driver.Wake
		for _, id := range threads {
			want = append(want, driver.Wake{Thread: id, Tenant: "acme"})
		}
		if got := q.take(); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s woke %v; want %v", what, got, want)
		}
	}
	thread := t.thread("acme")
	woken("CreateThread")
	turn := t.submit(thread)
	woken("Submit", thread)
	_, _, err := t.s.Submit(t.ctx, thread, store.Submission{MaxQueued: 1})
	t.is(err, model.ErrBusy)
	woken("a refused Submit")
	l := t.claim(thread, "w1", long)
	t.start(l, turn)
	woken("Claim and StartTurn")

	child := t.spawn(l, turn, "a")
	woken("Spawn", child.ID)
	t.ok(t.s.FencedTree(t.ctx, l, func(f store.Fenced) error { return f.CancelChildren(t.ctx, turn) }))
	woken("CancelChildren", child.ID)
	cl := t.claim(child.ID, "w2", long)
	t.fencedTree(cl, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		t.ok(f.EndTurn(t.ctx, head.ID, model.TurnDone, nil, ""))
		t.ok(f.NotifyParent(t.ctx, head.ID))
	})
	woken("NotifyParent", thread)
	t.release(cl, true)
	woken("Release with work", child.ID)

	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepBegun}))
	})
	for _, want := range [][]string{{thread}, nil} { // the second answer changes nothing
		_, _, err = t.s.Answer(t.ctx, thread, turn, "q", json.RawMessage(`1`))
		t.ok(err)
		woken("Answer", want...)
	}
	_, err = t.s.Cancel(t.ctx, model.CancelTarget{Tree: thread})
	t.ok(err)
	woken("Cancel", thread) // the child's turn has ended
	t.is(t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
		t.ok(f.Release(t.ctx, true))
		return model.ErrInvalid
	}), model.ErrInvalid)
	woken("a rolled back transaction")
	t.end(l, turn, model.TurnCancelled)
	t.release(l, false)
	woken("Release without work")
}

func testNow(s *suite) {
	before := time.Now()
	now, err := s.s.Now(s.ctx)
	if err != nil {
		s.Fatal(err)
	}
	// The database can be on another host, whose clock is a little off.
	if off := now.Sub(before); off < -time.Minute || off > time.Minute {
		s.Errorf("the database's clock is off by %s", off)
	}
}
