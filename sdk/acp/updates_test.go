package acp

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"testing"

	sdk "github.com/coder/acp-go-sdk"
)

var update = flag.Bool("update", false, "write testdata/updates.jsonl anew")

// updateCase is a line of testdata/updates.jsonl: an update as an agent sends
// it, and what the runtime makes of it, or nothing if it stores nothing.
type updateCase struct {
	Name string          `json:"name"`
	In   json.RawMessage `json:"in"`
	Out  *updateItem     `json:"out,omitempty"`
}

type updateItem struct {
	Type string `json:"type"` // "text" for a piece of a message
	ID   string `json:"id,omitempty"`
	Data any    `json:"data"`
}

// TestUpdates checks what is stored of every kind of update. The TypeScript SDK
// is tested with the same file, which keeps the two equal. After a change here,
// run the test with -update and look at the difference.
func TestUpdates(t *testing.T) {
	const file = "testdata/updates.jsonl"
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	for line := range bytes.Lines(raw) {
		var c updateCase
		if err := json.Unmarshal(line, &c); err != nil {
			t.Fatalf("%v: %s", err, line)
		}
		var u sdk.SessionUpdate
		c.Out = nil
		if json.Unmarshal(c.In, &u) == nil {
			if it, ok := translate(u); ok {
				c.Out = &updateItem{Type: it.event, ID: it.id, Data: it.data}
				if it.kind == itemText {
					c.Out.Type, c.Out.Data = "text", it.text
				}
			}
		}
		enc := json.NewEncoder(&out)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(c); err != nil {
			t.Fatal(err)
		}
		if got := out.Bytes()[out.Len()-len(line):]; !*update && !bytes.Equal(got, line) {
			t.Errorf("%s: got\n%s\nwant\n%s", c.Name, got, line)
		}
	}
	if *update {
		if err := os.WriteFile(file, out.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
