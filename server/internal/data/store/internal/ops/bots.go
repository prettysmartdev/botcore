package ops

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

var botQuery = SQL(`SELECT version, runtime, refs FROM bots
	WHERE name = $1 AND (CAST($2 AS bigint) = 0 OR version = CAST($2 AS bigint))
	ORDER BY version DESC LIMIT 1`)

// ReadBot reads one version of a bot, or with 0 the newest.
func ReadBot(ctx context.Context, r Reader, name string, version int) (model.Bot, error) {
	b := model.Bot{Name: name}
	err := get(ctx, r, []any{&b.Version, &b.Runtime, JSON{&b.Refs}}, botQuery, name, version)
	if errors.Is(err, ErrNoRow) {
		if version != 0 {
			return model.Bot{}, fmt.Errorf("%w: there is no version %d of bot %q", model.ErrNotFound, version, name)
		}
		return model.Bot{}, NotFound("bot", name)
	}
	return b, err
}

var addBot = SQL(`INSERT INTO bots (name, version, runtime, refs, created_at) VALUES ($1, $2, $3, $4, {now})`)

// PutBot stores a new version of the bot, unless the newest is the same.
func PutBot(ctx context.Context, inTx InTx, name, runtime string, refs map[string]string) (out model.Bot, created bool, err error) {
	if err := model.CheckBot(name, runtime); err != nil {
		return model.Bot{}, false, err
	}
	if err := model.CheckRefs(refs); err != nil {
		return model.Bot{}, false, err
	}
	if refs == nil {
		refs = map[string]string{}
	}
	for {
		taken := false
		err := inTx(ctx, func(t Tx) error {
			newest, err := ReadBot(ctx, t, name, 0)
			if err != nil && !errors.Is(err, model.ErrNotFound) {
				return err
			}
			if err == nil && newest.Runtime == runtime && maps.Equal(newest.Refs, refs) {
				out, created = newest, false
				return nil
			}
			out, created = model.Bot{Name: name, Version: newest.Version + 1, Runtime: runtime, Refs: refs}, true
			_, err = do(ctx, t, addBot, Key(name), out.Version, Key(runtime), refs)
			taken = t.Dialect().IsUnique(err, BotVersions)
			return err
		})
		if taken {
			continue // somebody else stored this version first; compare with theirs
		}
		if err != nil {
			return model.Bot{}, false, err
		}
		return out, created, nil
	}
}

var saveRef = SQL(`INSERT INTO refs (thread_id, key, value, seq)
	SELECT id, $2, $3, last_seq FROM threads WHERE id = $1
	ON CONFLICT (thread_id, key) DO UPDATE SET value = excluded.value, seq = excluded.seq`)

// SaveRefs stores a thread's refs at the log's current position.
func SaveRefs(ctx context.Context, t Tx, thread string, refs map[string]string) error {
	if err := model.CheckRefs(refs); err != nil || len(refs) == 0 {
		return err
	}
	stmts := make([]Stmt, 0, len(refs))
	for k, v := range refs {
		stmts = append(stmts, Stmt{Query: t.Dialect().Text(saveRef), Args: []any{thread, Key(k), v}})
	}
	return t.All(ctx, stmts...)
}

var (
	botRefs = SQL(`SELECT b.refs FROM threads t
		JOIN bots b ON b.name = t.bot_name AND b.version = t.bot_version WHERE t.id = $1`)
	threadRefs = SQL(`SELECT key, value, seq FROM refs WHERE thread_id = $1`)
)

// Refs are a thread's refs over those of its bot, which have log position 0.
func Refs(ctx context.Context, r Reader, thread string) (map[string]model.Ref, error) {
	defaults := map[string]string{}
	err := get(ctx, r, []any{JSON{&defaults}}, botRefs, thread)
	if err != nil && !errors.Is(err, ErrNoRow) {
		return nil, err
	}
	refs := map[string]model.Ref{}
	for k, v := range defaults {
		refs[k] = model.Ref{Value: v}
	}
	var k string
	var ref model.Ref
	err = each(ctx, r, []any{&k, &ref.Value, &ref.Seq}, func() { refs[k] = ref }, threadRefs, thread)
	return refs, err
}
