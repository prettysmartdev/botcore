package sqlite

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// maxKey is the most bytes of a value that is in an index. SQLite has no
// such limit. Postgres does, and this is under it, so that what works on
// SQLite works there too.
const maxKey = 2600

// key is a text parameter that goes into an index.
type key string

// ident is a parameter that names a thread or a turn. Text that can't be
// stored names nothing, so it is no error: it becomes the empty id, which
// nothing has.
type ident string

// optional is a parameter that is null when its text is empty.
type optional struct{ text key }

// bind makes a statement's arguments ready for SQLite, which stores any
// bytes as text and any text as JSON. It refuses what Postgres refuses,
// with model.ErrInvalid. A value of one of Go's composite types is passed
// as JSON.
//
// It also gives the statement :now, and :lease to compare the end of a lease
// with, if it asks for them; see clock. SQLite has no clock
// but the host's, which it reads in milliseconds. This reads the same clock
// in microseconds, so that threads made ready one after the other are
// listed in that order. A transaction has its lock by then.
func bind(c *clock, query string, args []any) ([]any, error) {
	out := make([]any, len(args), len(args)+2)
	for i, a := range args {
		if o, ok := a.(optional); ok {
			if o.text == "" {
				continue
			}
			a = o.text
		}
		switch a := a.(type) {
		case nil, bool, int, int64:
			out[i] = a
		case ident:
			if model.CheckText(string(a)) != nil {
				a = ""
			}
			out[i] = string(a)
		case key:
			if len(a) > maxKey {
				return nil, fmt.Errorf("%w: a key or another value is too long to store", model.ErrInvalid)
			}
			if err := model.CheckText(string(a)); err != nil {
				return nil, err
			}
			out[i] = string(a)
		case string:
			if err := model.CheckText(a); err != nil {
				return nil, err
			}
			out[i] = a
		case json.RawMessage:
			if err := model.CheckJSON(a); err != nil {
				return nil, err
			}
			out[i] = string(a)
		default:
			b, err := json.Marshal(a)
			if err != nil {
				return nil, err
			}
			if err := model.CheckJSON(b); err != nil {
				return nil, err
			}
			out[i] = string(b)
		}
	}
	if now, lease := strings.Contains(query, ":now"), strings.Contains(query, ":lease"); now || lease {
		at, leaseAt := c.now()
		if now {
			out = append(out, sql.Named("now", at))
		}
		if lease {
			out = append(out, sql.Named("lease", leaseAt))
		}
	}
	return out, nil
}

// fromJSON scans a JSON column into the variable that to points to. Null
// sets it to nothing.
type fromJSON struct{ to any }

// Scan implements sql.Scanner.
func (j fromJSON) Scan(src any) error {
	var text string
	switch src := src.(type) {
	case nil:
	case string:
		text = src
	case []byte:
		text = string(src)
	default:
		return fmt.Errorf("a JSON column holds a %T", src)
	}
	// Each row gets memory of its own: Unmarshal would add to the last
	// row's map and write over its slice.
	switch to := j.to.(type) {
	case *json.RawMessage:
		*to = nil
		if text != "" {
			*to = json.RawMessage(text)
		}
		return nil
	case *map[string]string:
		*to = nil
	case *map[string]model.Ref:
		*to = nil
	case *[]model.Message:
		*to = nil
	case *[]model.Verb:
		*to = nil
	case *[]string:
		*to = nil
	default:
		return fmt.Errorf("no way to read JSON into a %T", j.to)
	}
	if text == "" {
		return nil
	}
	return json.Unmarshal([]byte(text), j.to)
}
