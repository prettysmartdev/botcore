package sqlite

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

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
// It also gives the statement :now, if it asks for it. SQLite has no clock
// but the host's, which it reads in milliseconds. This reads the same clock
// in microseconds, so that threads made ready one after the other are
// listed in that order. A transaction has its lock by then.
func bind(query string, args []any) ([]any, error) {
	out := make([]any, len(args), len(args)+1)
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
			if checkText(string(a)) != nil {
				a = ""
			}
			out[i] = string(a)
		case key:
			if len(a) > maxKey {
				return nil, fmt.Errorf("%w: a key or another value is too long to store", model.ErrInvalid)
			}
			if err := checkText(string(a)); err != nil {
				return nil, err
			}
			out[i] = string(a)
		case string:
			if err := checkText(a); err != nil {
				return nil, err
			}
			out[i] = a
		case json.RawMessage:
			if err := checkJSON(a); err != nil {
				return nil, err
			}
			out[i] = string(a)
		default:
			b, err := json.Marshal(a)
			if err != nil {
				return nil, err
			}
			if err := checkJSON(b); err != nil {
				return nil, err
			}
			out[i] = string(b)
		}
	}
	if strings.Contains(query, ":now") {
		out = append(out, sql.Named("now", time.Now().UnixMicro()))
	}
	return out, nil
}

func checkText(s string) error {
	if strings.IndexByte(s, 0) >= 0 || !utf8.ValidString(s) {
		return fmt.Errorf("%w: a value contains a zero byte or text that is not UTF-8", model.ErrInvalid)
	}
	return nil
}

// checkJSON refuses what is not JSON, and strings that are not text: with a
// zero byte or half a surrogate pair.
func checkJSON(b []byte) error {
	if !json.Valid(b) {
		return fmt.Errorf("%w: a value is not valid JSON", model.ErrInvalid)
	}
	if !utf8.Valid(b) {
		return checkText(string(b))
	}
	// A backslash is only ever inside a string, and valid JSON has four
	// digits after \u.
	unit := func(i int) uint64 {
		if i+6 > len(b) || b[i] != '\\' || b[i+1] != 'u' {
			return 0
		}
		u, _ := strconv.ParseUint(string(b[i+2:i+6]), 16, 16)
		return u
	}
	for i := 0; i < len(b); i++ {
		if b[i] != '\\' {
			continue
		}
		if b[i+1] != 'u' {
			i++
			continue
		}
		u := unit(i)
		i += 5
		high, low := u >= 0xd800 && u < 0xdc00, u >= 0xdc00 && u < 0xe000
		if high {
			if next := unit(i + 1); next >= 0xdc00 && next < 0xe000 {
				i += 6
				continue
			}
		}
		if u == 0 || high || low {
			return fmt.Errorf("%w: a value contains a zero byte or text that is not UTF-8", model.ErrInvalid)
		}
	}
	return nil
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
	default:
		return fmt.Errorf("no way to read JSON into a %T", j.to)
	}
	if text == "" {
		return nil
	}
	return json.Unmarshal([]byte(text), j.to)
}
