package ops

import (
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func TestRender(t *testing.T) {
	d := New(Dialect{Now: "NOW", In: "= ANY (%s)", Rows: "SELECT %s AS id", Lock: "LOCK %s"})
	const text = `SELECT {now} FROM t WHERE id {in $1} AND id IN ({rows $12}) AND k = '{}' {lock t}`
	if got, want := d.render(text), `SELECT NOW FROM t WHERE id = ANY ($1) AND id IN (SELECT $12 AS id) AND k = '{}' LOCK t`; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if got := New(Dialect{}).render(`SELECT 1 {lock t}`); got != `SELECT 1 ` {
		t.Errorf("without locks: %s", got)
	}
	for i := range queries {
		if text := d.Text(Query(i)); strings.ContainsAny(strings.ReplaceAll(text, "'{}'", ""), "{}") {
			t.Errorf("not all is rendered: %s", text)
		}
	}
}

func TestNewID(t *testing.T) {
	seen := map[string]bool{}
	for range 1000 {
		id := NewID()
		if !model.IsID(id) || id[14] != '4' || seen[id] {
			t.Fatalf("%q is not a new random id", id)
		}
		seen[id] = true
	}
}
