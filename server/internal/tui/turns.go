package tui

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

const (
	// turnsPerCall is how many turns are asked for beyond those that wait.
	turnsPerCall = 20
	// turnPages and stepPages bound how far one look at a thread goes: through its
	// turns, and through the steps of turns that have more than come with a turn.
	turnPages = 5
	stepPages = 5
)

// listing is what botcore's list of turns says: which turns wait, and the effect
// and the attempts of each step, which the events don't have.
type listing struct {
	turns map[core.TurnID]client.TurnSummary
	// waiting are the turns that haven't ended and have no events, the oldest first.
	waiting []*turn
	// sought are the turns that were looked for. One that wasn't found is too old.
	sought map[core.TurnID]bool
	// chosen is one that somebody chose to cancel.
	chosen core.TurnID
}

func over(s client.TurnStatus) bool {
	return s == client.TurnDone || s == client.TurnFailed || s == client.TurnCancelled
}

// seekTurns returns what reads the list, the newest turn first, as far as the thread
// shows and up to the turn that runs. What a turn that has ended was, it stays, so
// it is read once.
func (m *Model) seekTurns() func(context.Context) ([]client.TurnSummary, error) {
	t := m.open
	missing, ended, shown := map[core.TurnID]bool{}, map[core.TurnID]bool{}, map[core.TurnID]bool{}
	for _, one := range t.turns {
		if _, ok := t.list.turns[one.id]; !ok && !t.list.sought[one.id] {
			missing[one.id] = true
		}
	}
	for _, one := range t.turns {
		shown[one.id] = true
	}
	t.list.sought = shown
	for id, one := range t.list.turns {
		ended[id] = over(one.Status)
	}
	limit := min(turnsPerCall+t.about.UnfinishedTurns, 100)
	return func(ctx context.Context) ([]client.TurnSummary, error) {
		var out []client.TurnSummary
		began := false // a turn that doesn't wait for its first start has come
		page := ""
		for range turnPages {
			p, err := m.client.ListTurns(ctx, t.id, client.PageOptions{Limit: limit, Page: page})
			if err != nil {
				return nil, err
			}
			for _, one := range p.Turns {
				delete(missing, one.ID)
				began = began || one.Status != client.TurnQueued
				if !ended[one.ID] && (shown[one.ID] || !over(one.Status)) {
					out = append(out, one)
				}
			}
			if page = p.Next; page == "" || began && len(missing) == 0 {
				break
			}
		}
		calls := 0
		for i := range out {
			for one := &out[i]; one.MoreSteps != "" && calls < stepPages; calls++ {
				p, err := m.client.ListTurns(ctx, t.id, client.PageOptions{Page: one.MoreSteps})
				if err != nil {
					return nil, err
				}
				one.MoreSteps = ""
				for _, more := range p.Turns { // the one
					one.Steps, one.MoreSteps = append(one.Steps, more.Steps...), more.MoreSteps
				}
			}
		}
		return out, nil
	}
}

// listed takes what seekTurns found.
func (t *thread) listed(found []client.TurnSummary) {
	shows := map[core.TurnID]*turn{}
	for _, one := range t.turns {
		shows[one.id] = one
	}
	maps.DeleteFunc(t.list.turns, func(id core.TurnID, _ client.TurnSummary) bool { return shows[id] == nil })
	if t.list.turns == nil {
		t.list.turns = map[core.TurnID]client.TurnSummary{}
	}
	t.list.waiting = nil
	for _, one := range slices.Backward(found) {
		if of := shows[one.ID]; of != nil {
			t.list.turns[one.ID] = one
			of.lines = nil
		} else if !over(one.Status) {
			t.list.turns[one.ID] = one
			t.list.waiting = append(t.list.waiting, &turn{id: one.ID, status: string(one.Status)})
		}
	}
}

// waiting are the turns that wait and have no events yet. One that has begun since
// the list came isn't among them.
func (t *thread) waiting() []*turn {
	return slices.DeleteFunc(slices.Clone(t.list.waiting), func(w *turn) bool {
		return slices.ContainsFunc(t.turns, func(o *turn) bool { return o.id == w.id })
	})
}

// choose goes to the next or the previous of the turns that wait. Before the first
// of them none is chosen, and c is for the turn that runs.
func (m *Model) choose(by int) {
	t := m.open
	waiting := t.waiting()
	if len(waiting) == 0 || !t.read {
		t.list.chosen = ""
		m.say("No turn waits.")
		return
	}
	at := slices.IndexFunc(waiting, func(o *turn) bool { return o.id == t.list.chosen })
	if at = min(at+by, len(waiting)-1); at < 0 {
		t.list.chosen = ""
		return
	}
	t.list.chosen = waiting[at].id
	// These are the last lines, one for each.
	lines, h := len(m.threadLines(m.w)), m.threadHeight()
	line := lines - len(waiting) + at
	if from := t.place.from(lines, h); line < from || line >= from+h {
		t.place.move(line-h/2-from, lines, h)
	}
}

// cancelOne cancels the turn that is chosen, or else the one that runs.
func (m *Model) cancelOne() tea.Cmd {
	t := m.open
	id := t.list.chosen
	t.list.chosen = ""
	if id == "" {
		of := t.current()
		if of == nil {
			m.say("No turn runs. n chooses one that waits, and C cancels all.")
			return nil
		}
		id = of.id
	} else if i := slices.IndexFunc(t.turns, func(o *turn) bool { return o.id == id }); i >= 0 && t.turns[i].ended {
		// It must not become the turn that runs now.
		m.say("The turn " + short(string(id)) + " has ended.")
		return nil
	}
	return m.act("cancelled the turn "+short(string(id)), func(ctx context.Context) error { return m.client.CancelTurn(ctx, id) })
}

// waitingLines has one line for each turn that waits.
func (m *Model) waitingLines(w int) []string {
	t, look := m.open, m.theme
	waiting := t.waiting()
	if len(waiting) == 0 {
		return nil
	}
	out := []string{""}
	for _, o := range waiting {
		s := t.list.turns[o.id]
		mark, name := "  ", look.bold.Render("turn "+short(string(o.id)))
		if o.id == t.list.chosen {
			mark, name = "> ", look.chosen.Render("turn "+short(string(o.id)))
		}
		line := mark + name + "  " + clean(o.status) + attempts(s.Attempts)
		if !s.Created.IsZero() {
			line += look.dim.Render("  since " + s.Created.Local().Format(time.DateTime))
		}
		out = append(out, cut(line, w))
	}
	return out
}

func attempts(n int) string {
	if n < 1 {
		return ""
	}
	return fmt.Sprintf("  attempt %d", n)
}

// shownStep is a step with what the list says about it.
type shownStep struct {
	*step
	listed client.StepSummary
}

// stepsOf are the steps of a turn in the order in which they began, also those that
// have stored no event.
func (t *thread) stepsOf(o *turn) []shownStep {
	listed := map[string]client.StepSummary{}
	for _, s := range t.list.turns[o.id].Steps {
		listed[s.Key] = s
	}
	var out []shownStep
	for _, s := range o.steps {
		out = append(out, shownStep{s, listed[s.key]})
		delete(listed, s.key)
	}
	for _, s := range t.list.turns[o.id].Steps {
		if _, ok := listed[s.Key]; ok {
			out = append(out, shownStep{&step{key: s.Key}, s})
		}
	}
	slices.SortStableFunc(out, func(a, b shownStep) int {
		x, y := a.listed.Began, b.listed.Began
		switch { // one that the list didn't have yet is the newest
		case x.IsZero() && y.IsZero():
			return 0
		case x.IsZero():
			return 1
		case y.IsZero():
			return -1
		}
		return x.Compare(y)
	})
	return out
}

// about is the line of a step.
func (s shownStep) about(look theme) string {
	line := "  step " + clean(s.key)
	if s.listed.Effect != "" {
		line += "  " + clean(string(s.listed.Effect))
	}
	line += attempts(max(s.attempt, s.listed.Attempts))
	if s.unknown || s.listed.Status == client.StepUnknown {
		return look.busy.Render(line) + "  " + look.bad.Render("outcome unknown")
	}
	if s.listed.Status != "" {
		line += "  " + string(s.listed.Status)
	}
	return look.busy.Render(line)
}
