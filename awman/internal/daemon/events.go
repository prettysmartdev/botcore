package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// silenceLimit is how long an event stream may be without a byte. awman
	// sends a comment every 15 seconds if there is nothing else.
	silenceLimit = time.Minute
	// maxFrame is the most that one event may take. It is four times what
	// awman's own client allows, and is there so that a broken daemon can't
	// fill the memory.
	maxFrame = 64 << 20
)

// Events follows a command. An event that awman sends without an id has the
// cursor of the one before it.
//
// The events come as they happen if the stream was there before the first of them.
// A stream that is opened later gets them late: awman passes them on once it has
// written them to its log, which it does every 8 KiB or so and when the command
// ends. It breaks such a stream off after a few seconds. If awman dies, the events that
// it had not written are lost.
//
// A stream that is opened before awman has begun the command is not there in time
// either: awman looks only once a second whether there is something to follow. It says
// so at once, with an EventWaiting, and whoever wants the events as they happen opens
// the stream again then.
func (c *Client) Events(ctx context.Context, id, after string) iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		if err := c.follow(ctx, id, after, func(e Event) bool { return yield(e, nil) }); err != nil {
			yield(Event{}, err)
		}
	}
}

// follow reads the stream until Done, or until yield returns false. Neither is
// an error.
func (c *Client) follow(ctx context.Context, id, after string, yield func(Event) bool) error {
	path, err := item("/worker/commands/", id, "/events")
	if err != nil {
		return err
	}
	// Leaving for any reason ends the request, so that awman stops sending.
	open, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var q url.Values
	if after != "" {
		q = url.Values{"after": {after}}
	}
	res, err := c.send(open, request{method: "GET", path: path, query: q})
	if err != nil {
		return err
	}
	defer res.Body.Close()

	quiet := errors.New("awman's event stream went silent")
	in := &frames{r: bufio.NewReaderSize(&watched{r: res.Body, limit: c.silence, expired: func() { stop(quiet) }}, 64<<10)}
	cursor := after
	for {
		f, err := in.next()
		switch {
		case ctx.Err() != nil:
			return fmt.Errorf("reading awman's event stream: %w", ctx.Err())
		case context.Cause(open) == quiet:
			return quiet
		case errors.Is(err, io.EOF):
			return fmt.Errorf("awman's event stream ended before the command did: %w", io.ErrUnexpectedEOF)
		case err != nil:
			return fmt.Errorf("reading awman's event stream: %w", err)
		}
		if f.id != "" {
			cursor = f.id
		}
		e, ok, err := f.event(cursor)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if !yield(e) || e.Kind == EventDone {
			return nil
		}
	}
}

// watched calls expired if a read takes longer than the limit. The time between
// reads doesn't count, because then the caller is busy and not awman silent.
type watched struct {
	r       io.Reader
	limit   time.Duration
	expired func()
}

func (w *watched) Read(p []byte) (int, error) {
	t := time.AfterFunc(w.limit, w.expired)
	defer t.Stop()
	return w.r.Read(p)
}

// frame is one server-sent event.
type frame struct {
	id, name string
	data     []byte
}

// frames splits a stream into server-sent events.
type frames struct{ r *bufio.Reader }

// next returns the next frame that has data. A frame that the stream breaks off
// in is dropped.
func (s *frames) next() (frame, error) {
	var f frame
	size, some := 0, false
	for {
		line, err := s.line(maxFrame - size)
		if err != nil {
			return frame{}, err
		}
		size += len(line)
		if len(line) == 0 {
			if some {
				return f, nil
			}
			f, size = frame{}, 0
			continue
		}
		field, value, _ := bytes.Cut(line, []byte(":"))
		value = bytes.TrimPrefix(value, []byte(" "))
		// A comment has an empty field name.
		switch string(field) {
		case "id":
			f.id = string(value)
		case "event":
			f.name = string(value)
		case "data":
			if some {
				f.data = append(f.data, '\n')
			}
			f.data, some = append(f.data, value...), true
		}
	}
}

// line reads a line of any length up to the limit, without its end.
func (s *frames) line(limit int) ([]byte, error) {
	var line []byte
	for {
		part, err := s.r.ReadSlice('\n')
		if len(line)+len(part) > limit {
			return nil, fmt.Errorf("an event is longer than %d bytes", maxFrame)
		}
		line = append(line, part...)
		switch {
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case err != nil:
			return nil, err
		}
		return bytes.TrimSuffix(line[:len(line)-1], []byte("\r")), nil
	}
}

// event reads what awman put into a frame. ok is false for an event that the
// runner has no use for.
func (f frame) event(cursor string) (e Event, ok bool, err error) {
	if f.name == "operation_error" {
		// awman ends the stream after this one. The HTTP status was sent
		// before, so the error gets the one that it would have had.
		var w struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		if json.Unmarshal(f.data, &w) != nil || w.Message == "" {
			w.Message = "the command's events can't be read"
		}
		return Event{}, false, &Error{HTTP: 500, Code: w.Code, Message: cut(w.Message, maxErrorText)}
	}
	switch f.name {
	case "stdout_line", "stderr_line", "step_activity", "agent_identity", "done":
	case "status_message":
		// Only the one without an id, which is no event of the command.
		var w struct {
			Payload struct {
				Data struct {
					Phase string `json:"phase"`
				} `json:"data"`
			} `json:"payload"`
		}
		if f.id != "" || json.Unmarshal(f.data, &w) != nil || w.Payload.Data.Phase != "queue" {
			return Event{}, false, nil
		}
		return Event{Kind: EventWaiting, Cursor: cursor, Attempt: attempt(cursor)}, true, nil
	default:
		return Event{}, false, nil
	}
	var w struct {
		Attempt int `json:"attempt"`
		Payload struct {
			Data json.RawMessage `json:"data"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(f.data, &w); err != nil {
		return Event{}, false, fmt.Errorf("reading one of awman's events: %w", err)
	}
	e = Event{Cursor: cursor, Attempt: w.Attempt}
	if e.Attempt < 1 {
		e.Attempt = attempt(cursor)
	}
	var data any
	var line string
	var activity struct {
		Kind    string `json:"kind"`
		Summary string `json:"summary"`
	}
	var identity struct {
		Conversation string `json:"native_session_id"`
	}
	switch f.name {
	case "stdout_line", "stderr_line":
		data = &line
	case "step_activity":
		data = &activity
	case "agent_identity":
		data = &identity
	case "done":
		e.Kind = EventDone
		return e, true, nil
	}
	if err := json.Unmarshal(w.Payload.Data, data); err != nil {
		return Event{}, false, fmt.Errorf("reading one of awman's events: %w", err)
	}
	switch f.name {
	case "stdout_line", "stderr_line":
		e.Kind, e.Text, e.Stderr = EventOutput, line, f.name == "stderr_line"
	case "step_activity":
		e.Kind, e.Activity, e.Text = EventActivity, activity.Kind, activity.Summary
	case "agent_identity":
		e.Kind, e.Text = EventConversation, identity.Conversation
	}
	return e, true, nil
}

// attempt reads the attempt out of a cursor, which is "attempt:sequence". It is
// 1 if the cursor says nothing.
func attempt(cursor string) int {
	a, _, ok := strings.Cut(cursor, ":")
	if n, err := strconv.Atoi(a); ok && err == nil && n > 0 {
		return n
	}
	return 1
}
