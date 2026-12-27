// Package journaltest is for testing package journal: a Log that keeps a run in
// a file, and a service around it that behaves like the example service of aw's
// repository, so that aw's own tests can run against package journal. Nothing
// of it is in a program that is shipped.
package journaltest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"sync"

	"github.com/prettysmartdev/botcore/awman/internal/journal"
)

// record is one record of a run's file. One of its fields is set. The parts that
// aw sent are in the file byte for byte, so a record can go over several lines.
type record struct {
	// Asked is the first `begin` of a tool call, before it may run.
	Asked *askedRecord `json:"asked,omitempty"`
	// Begin is a call that was let through to run, each time.
	Begin *beginRecord `json:"begin,omitempty"`
	// Replayed is a model call that was replayed and came with a `system` or
	// `tools` that the file doesn't have.
	Replayed *beginRecord `json:"replayed,omitempty"`
	End      *endRecord   `json:"end,omitempty"`
	// Unknown is the key of a tool call that was answered `unknown`.
	Unknown *string `json:"unknown,omitempty"`
	// History is the conversation before the run, as it was first given.
	History *[]json.RawMessage `json:"history,omitempty"`
}

// bytes writes the record. encoding/json would take the white space out of what
// aw sent.
func (r record) bytes() []byte {
	begin := func(field string, b *beginRecord) []byte {
		return fmt.Appendf(nil, `{%q:{"kind":%q,"key":%s,"names":%s,"input":%s}}`, field, b.Kind, quote(b.Key), quote(b.Names), b.Input)
	}
	switch {
	case r.Begin != nil:
		return begin("begin", r.Begin)
	case r.Replayed != nil:
		return begin("replayed", r.Replayed)
	case r.End != nil:
		return fmt.Appendf(nil, `{"end":{"kind":%q,"key":%s,"names":%s,"output":%s}}`, r.End.Kind, quote(r.End.Key), quote(r.End.Names), r.End.Output)
	case r.History != nil:
		messages := make([][]byte, len(*r.History))
		for i, m := range *r.History {
			messages[i] = m
		}
		return fmt.Appendf(nil, `{"history":[%s]}`, bytes.Join(messages, []byte(",")))
	default:
		return []byte(quote(r))
	}
}

type askedRecord struct {
	Key       string         `json:"key"`
	Name      string         `json:"name"`
	Arguments string         `json:"arguments"`
	Effect    journal.Effect `json:"effect"`
}

type beginRecord struct {
	Kind  journal.Kind    `json:"kind"`
	Key   string          `json:"key"`
	Input json.RawMessage `json:"input"`
	Names names           `json:"names"`
}

type endRecord struct {
	Kind   journal.Kind    `json:"kind"`
	Key    string          `json:"key"`
	Names  names           `json:"names"`
	Output json.RawMessage `json:"output"`
}

// names is journal.Names as the file has it.
type names struct {
	Messages, System, Tools, Params, Meta string
}

func written(n journal.Names) names {
	return names{n.Messages.String(), n.System.String(), n.Tools.String(), n.Params.String(), n.Meta.String()}
}

func (n names) read() journal.Names {
	hash := func(text string) journal.Hash {
		h, _ := journal.ParseHash(text)
		return h
	}
	return journal.Names{
		Messages: hash(n.Messages), System: hash(n.System), Tools: hash(n.Tools), Params: hash(n.Params), Meta: hash(n.Meta),
	}
}

// File is a journal.Log that keeps a run in a file. Each record is on disk
// before the method that writes it returns.
type File struct {
	path string
	// before gives the history of a run that has none in its file yet, or nil
	// for a run that nothing came before.
	before func() ([]json.RawMessage, error)

	mu sync.Mutex
	// whole is how much of the file is whole records.
	whole int64
	// broken is set once a record may be there in part.
	broken error
	run    run
	// again is set while the file's records are given to a journal once more.
	again bool
}

// OpenFile reads the run at path, which has no file before its first record. A
// record that was cut off when its writer was killed was never acknowledged, so
// it is dropped. before may be nil.
func OpenFile(path string, before func() ([]json.RawMessage, error)) (*File, error) {
	f := &File{path: path, before: before, run: newRun()}
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	records := json.NewDecoder(bytes.NewReader(data))
	for {
		var r record
		switch err := records.Decode(&r); {
		case errors.Is(err, io.EOF):
			return f, nil
		case errors.Is(err, io.ErrUnexpectedEOF):
			return f, os.Truncate(path, f.whole)
		case err != nil:
			return nil, fmt.Errorf("record %d of the run cannot be read: %w", len(f.run.records)+1, err)
		}
		f.run.note(r)
		f.whole = records.InputOffset()
	}
}

// save writes a record and waits until it is on disk. f.mu is held.
func (f *File) save(r record) error {
	if f.again {
		return nil
	}
	if f.broken != nil {
		return f.broken
	}
	line := append(r.bytes(), '\n')
	if err := f.write(line); err != nil {
		// What was written in part must not stay in front of the next record.
		if terr := os.Truncate(f.path, f.whole); terr != nil && !errors.Is(terr, fs.ErrNotExist) {
			f.broken = errors.Join(err, terr)
		}
		return err
	}
	f.whole += int64(len(line))
	f.run.note(r)
	return nil
}

func (f *File) write(line []byte) (err error) {
	file, err := os.OpenFile(f.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	if _, err := file.Write(line); err != nil {
		return err
	}
	return file.Sync()
}

// Asked implements journal.Log.
func (f *File) Asked(_ context.Context, key string, now journal.Asked) (journal.Asked, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	was, known := f.run.asked[key]
	if f.again {
		// The record that is given again was let through at the time.
		return was, true, nil
	}
	if known && !now.Effect.Stricter(was.Effect) {
		return was, false, nil
	}
	err := f.save(record{Asked: &askedRecord{Key: key, Name: now.Name, Arguments: now.Arguments.String(), Effect: now.Effect}})
	if err != nil {
		return journal.Asked{}, false, err
	}
	if known {
		return was, false, nil
	}
	return f.run.asked[key], true, nil
}

// Ended implements journal.Log.
func (f *File) Ended() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.run.ended
}

// Open implements journal.Log.
func (f *File) Open(_ context.Context, r journal.Request) (journal.Opened, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	begin := &beginRecord{Kind: r.Kind, Key: r.Key, Input: r.Input}
	if r.Asks != nil {
		begin.Names = written(r.Asks.Names)
	}
	c := f.run.find(r.Kind, r.Key)
	switch {
	case c != nil && c.output != nil:
		if r.Asks != nil && !(f.run.hasSetup(r.Asks.Names.System) && f.run.hasSetup(r.Asks.Names.Tools)) {
			if err := f.save(record{Replayed: begin}); err != nil {
				return journal.Opened{}, err
			}
		}
		return journal.Opened{Decision: journal.Replay, Output: journal.Output{Asked: c.asks.names, JSON: c.output}}, nil
	case c != nil && !f.again && (c.unknown || r.Kind == journal.Tool && r.Effect == journal.Once):
		if !c.unknown {
			if err := f.save(record{Unknown: &r.Key}); err != nil {
				return journal.Opened{}, err
			}
		}
		return journal.Opened{Decision: journal.Unknown}, nil
	}
	if err := f.save(record{Begin: begin}); err != nil {
		return journal.Opened{}, err
	}
	return journal.Opened{Decision: journal.Run, Call: &fileCall{file: f, kind: r.Kind, key: r.Key}}, nil
}

// History implements journal.Log.
func (f *File) History(context.Context) ([]json.RawMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.run.history == nil && f.before != nil {
		history, err := f.before()
		if err != nil {
			return nil, err
		}
		if err := f.save(record{History: &history}); err != nil {
			return nil, err
		}
	}
	if f.run.history == nil {
		return nil, nil
	}
	return *f.run.history, nil
}

// fileCall is a call of a File that may run.
type fileCall struct {
	file *File
	kind journal.Kind
	key  string
}

func (c *fileCall) Ask(_ context.Context, r journal.Request) error {
	c.file.mu.Lock()
	defer c.file.mu.Unlock()
	return c.file.save(record{Begin: &beginRecord{Kind: r.Kind, Key: r.Key, Input: r.Input, Names: written(r.Asks.Names)}})
}

func (c *fileCall) Store(_ context.Context, o journal.Output) error {
	c.file.mu.Lock()
	defer c.file.mu.Unlock()
	end := &endRecord{Kind: c.kind, Key: c.key, Output: o.JSON}
	if c.kind == journal.Model {
		end.Names = written(o.Asked)
	}
	return c.file.save(record{End: end})
}

func (c *fileCall) Abandon(reason error) {
	if !errors.Is(reason, journal.ErrUnknown) {
		return
	}
	c.file.mu.Lock()
	defer c.file.mu.Unlock()
	// If this fails, a rerun decides by the same records and gets to the same
	// answer.
	_ = c.file.save(record{Unknown: &c.key})
}

// Resume gives the journal j everything that is in the file, in its order, as
// if aw asked for it again. Without it, j is the journal of a new attempt,
// which is what the runner has after a restart. The example service goes on
// with the same token instead, so it has to know what it did before.
func (f *File) Resume(j *journal.Journal) error {
	f.mu.Lock()
	records := f.run.records
	f.run, f.again = newRun(), true
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.again = false
	}()
	ctx := context.Background()
	for i, r := range records {
		f.mu.Lock()
		f.run.note(r)
		var again *beginRecord
		switch {
		case r.Begin != nil:
			again = r.Begin
		case r.Replayed != nil:
			again = r.Replayed
		case r.Unknown != nil:
			// Nothing but the answer to another `begin` makes a call unknown.
			again = &beginRecord{Kind: journal.Tool, Key: *r.Unknown, Input: f.run.find(journal.Tool, *r.Unknown).input}
		}
		var effect journal.Effect
		if again != nil {
			effect = f.run.asked[again.Key].Effect
		}
		f.mu.Unlock()
		var err error
		switch {
		case again != nil:
			_, err = j.Begin(ctx, again.body(effect))
		case r.End != nil:
			err = j.End(ctx, r.End.body())
		case r.History != nil:
			_, err = j.History(ctx)
		}
		if err != nil {
			return fmt.Errorf("record %d of the run is not taken again: %w", i+1, err)
		}
	}
	return nil
}

// body is the `begin` that the record came from. Its effect is recorded by
// itself.
func (b *beginRecord) body(effect journal.Effect) []byte {
	return fmt.Appendf(nil, `{"kind":%q,"key":%s,"effect":%s,"input":%s,"input_sha256":"%x"}`, b.Kind, quote(b.Key), quote(effect), b.Input, sha256.Sum256(b.Input))
}

func (e *endRecord) body() []byte {
	messages := "null"
	if e.Kind == journal.Model {
		messages = quote(e.Names.Messages)
	}
	return fmt.Appendf(nil, `{"kind":%q,"key":%s,"messages_sha256":%s,"output":%s}`, e.Kind, quote(e.Key), messages, e.Output)
}

// quote writes a value that has no JSON of aw in it. It cannot fail on those.
func quote(v any) string {
	written, _ := json.Marshal(v)
	return string(written)
}
