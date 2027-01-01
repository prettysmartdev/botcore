package sqlite

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// maxKey is the most bytes of a value that is in an index. SQLite has no
// such limit. Postgres does, and this is under it, so that what works on
// SQLite works there too.
const maxKey = 2600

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
		switch v := a.(type) {
		case ops.Optional:
			if v == "" {
				continue
			}
			a = ops.Key(v)
		case json.RawMessage:
			if len(v) == 0 {
				continue
			}
		case []string:
			a = list(v) // and not null
		}
		switch a := a.(type) {
		case nil, bool, int, int64, []byte:
			out[i] = a
		case ops.Ident:
			if model.CheckText(string(a)) != nil {
				a = ""
			}
			out[i] = string(a)
		case ops.Key:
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
