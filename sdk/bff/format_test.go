package bff

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// updates.jsonl has what a subscription says, and stream.txt the bytes that the
// BFF of every language makes of it.
func TestGoldenStream(t *testing.T) {
	const dir = "../../conformance/testdata/sse/"
	in, err := os.Open(dir + "updates.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	want, err := os.ReadFile(dir + "stream.txt")
	if err != nil {
		t.Fatal(err)
	}
	rest := string(want)
	for lines := json.NewDecoder(in); ; {
		var line struct {
			Cursor string
			Event  *struct {
				Thread, Turn   string
				Seq            int64
				StepKey        string `json:"step_key"`
				Type, ID, Data string
				Time           time.Time
			}
			Text       *earlyText
			Checkpoint checkpoint
			Reload     *struct{}
			End        *problem
		}
		if err := lines.Decode(&line); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		u := client.Update{Cursor: line.Cursor, Reload: line.Reload != nil, Live: line.Checkpoint.Live}
		if e := line.Event; e != nil {
			u.Event = &core.Event{Thread: core.ThreadID(e.Thread), Seq: e.Seq, Turn: core.TurnID(e.Turn), StepKey: e.StepKey, Type: e.Type, ID: e.ID, Time: e.Time}
			if e.Data != "" {
				u.Event.Data = json.RawMessage(e.Data)
			}
		}
		if line.Text != nil {
			text := client.EarlyText(*line.Text)
			u.Text = &text
		}
		got, err := frame(u)
		if line.End != nil {
			got, err = endFrame(&refusal{line.End.Status, line.End.Code, line.End.Message})
		}
		if err != nil {
			t.Fatal(err)
		}
		next, after, _ := strings.Cut(rest, "\n\n")
		if string(got) != next+"\n\n" {
			t.Errorf("got  %q\nwant %q", got, next+"\n\n")
		}
		rest = after
	}
	if rest != "" {
		t.Errorf("%q is left", rest)
	}
}

func TestDataThatIsNotJSON(t *testing.T) {
	var syntax *json.SyntaxError
	if b, err := frame(client.Update{Cursor: "1.1", Event: &core.Event{Data: json.RawMessage(`{`)}}); !errors.As(err, &syntax) {
		t.Errorf("got %q, %v", b, err)
	}
}
