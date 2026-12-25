package bff

import (
	"cmp"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const (
	maxBody = 1 << 20
	// maxAfter is the largest number that every language has exactly.
	maxAfter = 1<<53 - 1
	maxLimit = 1<<31 - 1
)

// call makes a call to botcore, and returns what is sent as JSON. id is the
// thread or the turn in the path.
type call func(w http.ResponseWriter, r *http.Request, c *client.Client, id string) (any, error)

type route struct {
	method string
	call   call // nil for the stream
}

// routes has every path below the prefix.
var routes = map[string]route{
	"/events":              {http.MethodGet, nil},
	"/threads/{id}/events": {http.MethodGet, page},
	"/threads/{id}/submit": {http.MethodPost, submit},
	"/threads/{id}/answer": {http.MethodPost, answer},
	"/threads/{id}/cancel": {http.MethodPost, cancelThread},
	"/turns/{id}/cancel":   {http.MethodPost, cancelTurn},
}

func unescape(part string) (string, error) {
	s, err := url.PathUnescape(part)
	if err != nil || !utf8.ValidString(s) {
		return "", invalid("%s is not percent-encoded text", part)
	}
	return s, nil
}

// query reads the parameters. One that can't be read is refused and not left
// out, because without its selector a stream would cover more.
func query(r *http.Request) (url.Values, error) {
	_, search, err := target(r.URL)
	if err != nil {
		return nil, err
	}
	q, err := url.ParseQuery(search)
	if err != nil {
		return nil, invalid("the query can't be read: %v", err)
	}
	for name, values := range q {
		if !utf8.ValidString(name) || slices.ContainsFunc(values, func(v string) bool { return !utf8.ValidString(v) }) {
			return nil, invalid("the query is not UTF-8")
		}
	}
	return q, nil
}

func page(_ http.ResponseWriter, r *http.Request, c *client.Client, thread string) (any, error) {
	q, err := query(r)
	if err != nil {
		return nil, err
	}
	number := func(name string, most int64) (int64, error) {
		value := cmp.Or(q.Get(name), "0")
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n > most || strings.Trim(value, "0123456789") != "" { // no sign
			return 0, invalid("%s is not a whole number from 0 to %d", name, most)
		}
		return n, nil
	}
	after, err := number("after", maxAfter)
	if err != nil {
		return nil, err
	}
	limit, err := number("limit", maxLimit)
	if err != nil {
		return nil, err
	}
	got, err := c.Events(r.Context(), core.ThreadID(thread), after, int(limit))
	if err != nil {
		return nil, err
	}
	out := struct {
		Events  []event `json:"events"`
		LastSeq int64   `json:"last_seq"`
	}{make([]event, 0, len(got.Events)), got.LastSeq}
	for _, e := range got.Events {
		out.Events = append(out.Events, toEvent(e))
	}
	return out, nil
}

func submit(w http.ResponseWriter, r *http.Request, c *client.Client, thread string) (any, error) {
	b, err := read(w, r)
	if err != nil {
		return nil, err
	}
	var in client.Input // a browser doesn't choose a role
	var mode string
	if in.Text, err = b.text("text"); err != nil {
		return nil, err
	}
	if in.Text == "" {
		return nil, invalid("text is missing or empty")
	}
	if mode, err = b.text("mode"); err != nil {
		return nil, err
	}
	switch mode {
	case "", "queue":
	case "steer":
		in.Mode = client.Steer
	default:
		return nil, invalid("mode is queue or steer")
	}
	if in.Key, err = b.text("key"); err != nil {
		return nil, err
	}
	got, err := c.Submit(r.Context(), core.ThreadID(thread), in)
	return struct {
		Turn    core.TurnID `json:"turn"`
		Created bool        `json:"created"`
		Steered bool        `json:"steered"`
	}(got), err
}

func answer(w http.ResponseWriter, r *http.Request, c *client.Client, thread string) (any, error) {
	b, err := read(w, r)
	if err != nil {
		return nil, err
	}
	if b["answer"] == nil {
		return nil, invalid("answer is missing")
	}
	turn, err := b.text("turn")
	if err != nil {
		return nil, err
	}
	key, err := b.text("key")
	if err != nil {
		return nil, err
	}
	got, err := c.Answer(r.Context(), core.ThreadID(thread), core.TurnID(turn), key, b["answer"])
	return struct {
		Accepted bool   `json:"accepted"`
		Refusal  string `json:"refusal,omitempty"`
	}{got.Accepted, got.Refusal}, err
}

func cancelThread(w http.ResponseWriter, r *http.Request, c *client.Client, thread string) (any, error) {
	b, err := read(w, r)
	if err != nil {
		return nil, err
	}
	cancel := c.CancelThread
	switch string(b["tree"]) {
	case "", "false":
	case "true":
		cancel = c.CancelTree
	default:
		return nil, invalid("tree is true or false")
	}
	return struct{}{}, cancel(r.Context(), core.ThreadID(thread))
}

func cancelTurn(w http.ResponseWriter, r *http.Request, c *client.Client, turn string) (any, error) {
	if _, err := read(w, r); err != nil {
		return nil, err
	}
	return struct{}{}, c.CancelTurn(r.Context(), core.TurnID(turn))
}

// body is a JSON object. It isn't read into a struct, because encoding/json
// takes names in any case.
type body map[string]json.RawMessage

// escapes finds every escape in a JSON text that counts here: a whole surrogate
// pair, half of one, or another. Only half of one has 6 characters.
var escapes = regexp.MustCompile(`\\u[dD][89abAB][0-9a-fA-F]{2}\\u[dD][c-fC-F][0-9a-fA-F]{2}|\\u[dD][89a-fA-F][0-9a-fA-F]{2}|\\.`)

func read(w http.ResponseWriter, r *http.Request) (body, error) {
	// A form or a script of another site can send other types with the user's
	// cookie, but not this one.
	declared, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";")
	if !strings.EqualFold(strings.TrimSpace(declared), "application/json") {
		return nil, &refusal{http.StatusUnsupportedMediaType, "invalid", "the body has to be declared as application/json"}
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var large *http.MaxBytesError
	switch {
	case errors.As(err, &large):
		return nil, &refusal{http.StatusRequestEntityTooLarge, "invalid", "the body is too large"}
	case err != nil:
		return nil, invalid("the body can't be read")
	}
	if !utf8.Valid(raw) {
		return nil, invalid("the body is not UTF-8")
	}
	if !json.Valid(raw) {
		return nil, invalid("the body is not JSON")
	}
	// encoding/json would put U+FFFD in its place, and the runtime would get what
	// nobody has said.
	if slices.ContainsFunc(escapes.FindAll(raw, -1), func(e []byte) bool { return len(e) == 6 }) {
		return nil, invalid("the body has half of a surrogate pair, which is not Unicode")
	}
	var b body
	if json.Unmarshal(raw, &b) != nil || b == nil {
		return nil, invalid("the body is not a JSON object")
	}
	return b, nil
}

// text reads a field that is a string, or empty if it is missing. One that is
// null is refused: a submit whose key got lost on the way would be stored again
// with each repeat.
func (b body) text(name string) (s string, err error) {
	if raw := b[name]; raw != nil && (string(raw) == "null" || json.Unmarshal(raw, &s) != nil) {
		return "", invalid("%s is not a string", name)
	}
	return s, nil
}
