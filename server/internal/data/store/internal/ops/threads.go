package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

var addThread = SQL(`INSERT INTO threads (id, root_id, tenant, scope, labels, runtime, bot_name, bot_version, created_at)
	VALUES ($1, $1, $2, $3, $4, $5, $6, $7, {now})
	RETURNING ` + ThreadCols)

// CreateThread stores a new root.
func CreateThread(ctx context.Context, inTx InTx, n store.NewThread) (model.Thread, error) {
	if n.Scope.Tenant() == "" {
		return model.Thread{}, fmt.Errorf("%w: a thread needs a scope", model.ErrInvalid)
	}
	if err := model.CheckAgent(n.Runtime, n.Bot); err != nil {
		return model.Thread{}, err
	}
	if n.Labels == nil {
		n.Labels = map[string]string{}
	}
	var row ThreadRow
	err := inTx(ctx, func(t Tx) error {
		var version any
		if n.Bot != "" {
			bot, err := ReadBot(ctx, t, n.Bot, 0)
			if err != nil {
				return err
			}
			n.Runtime, version = bot.Runtime, bot.Version
		}
		if err := get(ctx, t, row.Dst(), addThread, NewID(), Key(n.Scope.Tenant()), Key(n.Scope.Path()), n.Labels,
			Key(n.Runtime), Optional(n.Bot), version); err != nil {
			return err
		}
		return nameThread(ctx, t, row.Thread())
	})
	if err != nil {
		return model.Thread{}, err
	}
	return row.Thread(), nil
}

var someThreads = SQL(`SELECT ` + ThreadCols + ` FROM threads WHERE id {in $1}`)

// Threads reads threads, in any order. Those that aren't there are left out.
func Threads(ctx context.Context, r Reader, ids []string) ([]model.Thread, error) {
	var out []model.Thread
	var row ThreadRow
	err := each(ctx, r, row.Dst(), func() { out = append(out, row.Thread()) }, someThreads, known(ids))
	return out, err
}

// known are those of the ids that have the form of one. Nothing has the others.
func known(ids []string) []string {
	return slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return !model.IsID(id) })
}

var threadThere = SQL(`SELECT EXISTS (SELECT 1 FROM threads WHERE id = $1)`)

// CheckThread refuses a thread that isn't there.
func CheckThread(ctx context.Context, r Reader, id string) error {
	var there bool
	err := get(ctx, r, []any{&there}, threadThere, Ident(id))
	if err == nil && !there {
		return NotFound("thread", id)
	}
	return err
}

var (
	question = SQL(`SELECT t.status, coalesce(t.trace_context, ''), s.state, EXISTS (SELECT 1 FROM signals a WHERE a.turn_id = s.turn_id AND a.kind = 'answer' AND a.key = s.key)
		FROM steps s JOIN turns t ON t.id = s.turn_id
		WHERE s.turn_id = $1 AND s.key = $2 AND s.kind = $3 AND t.thread_id = $4`)
	addAnswer = SQL(`INSERT INTO signals (thread_id, turn_id, kind, key, payload, created_at)
		VALUES ($1, $2, 'answer', $3, $4, {now})`)
)

// Answer stores the answer to a question, or says why nobody would read it. The
// caller has the thread locked and has checked the answer. trace is that of the turn, if
// the answer was taken.
func Answer(ctx context.Context, t Tx, thread, turn, key string, answer json.RawMessage) (_ model.AnswerRefusal, trace string, _ error) {
	var status model.TurnStatus
	var state model.StepState
	var answered bool
	err := get(ctx, t, []any{&status, &trace, &state, &answered}, question, Ident(turn), key, string(model.KindAsk), thread)
	if errors.Is(err, ErrNoRow) {
		return "", "", fmt.Errorf("%w: turn %s of thread %s has not asked a question %q", model.ErrNotFound, turn, thread, key)
	}
	if err != nil {
		return "", "", err
	}
	if refused := refusedAnswer(state, answered, status); refused != "" {
		return refused, "", nil
	}
	if _, err := do(ctx, t, addAnswer, thread, turn, Key(key), answer); err != nil {
		return "", "", err
	}
	return "", trace, Resume(ctx, t, thread)
}

// refusedAnswer says why nobody would read an answer to a question, from its step,
// whether it has an answer, and its turn. Empty if somebody would.
func refusedAnswer(step model.StepState, answered bool, turn model.TurnStatus) model.AnswerRefusal {
	switch {
	case answered || step == model.StepDone:
		return model.AnswerAnswered
	case step != model.StepBegun:
		return model.AnswerExpired
	case turn.Ended():
		return model.AnswerTurnEnded
	}
	return ""
}

// threadOfTurn is the thread of the turn $1. The turn can be one that is still in the
// inbox, or one whose input went to another turn.
const threadOfTurn = `coalesce((SELECT thread_id FROM turns WHERE id = $1),
	(SELECT thread_id FROM signals WHERE submit_id = $1), (SELECT thread_id FROM inbox WHERE id = $1))`

var ofTurn = SQL(`SELECT CAST(id AS text) FROM threads WHERE id = ` + threadOfTurn)

// ThreadOf returns the thread a turn belongs to, which never changes.
func ThreadOf(ctx context.Context, r Reader, turn string) (thread string, err error) {
	err = get(ctx, r, []any{&thread}, ofTurn, Ident(turn))
	if errors.Is(err, ErrNoRow) {
		err = NotFound("turn", turn)
	}
	return thread, err
}

var (
	placeOfThread = SQL(`SELECT scope, runtime FROM threads WHERE id = $1`)
	placeOfTurn   = SQL(`SELECT scope, runtime FROM threads WHERE id = ` + threadOfTurn)
)

// Locate implements store.Store.
func Locate(ctx context.Context, r Reader, thread, turn string) (store.Place, error) {
	what, id, q := "thread", thread, placeOfThread
	if thread == "" && turn != "" {
		what, id, q = "turn", turn, placeOfTurn
	}
	var scope string
	var p store.Place
	err := get(ctx, r, []any{&scope, &p.Runtime}, q, Ident(id))
	if errors.Is(err, ErrNoRow) {
		return store.Place{}, NotFound(what, id)
	}
	p.Scope = model.ParseScope(scope)
	return p, err
}

var countChildren = SQL(`SELECT count(*) FROM threads WHERE parent_id = $1`)

// CheckNoChildren refuses to delete a thread alone if it has children.
func CheckNoChildren(ctx context.Context, r Reader, thread string) error {
	var children int
	err := get(ctx, r, []any{&children}, countChildren, thread)
	if err == nil && children > 0 {
		return fmt.Errorf("%w: thread %s has %d; delete the whole tree or delete them first", model.ErrHasChildren, thread, children)
	}
	return err
}
