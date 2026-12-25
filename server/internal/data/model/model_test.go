package model_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func TestNewScope(t *testing.T) {
	long := strings.Repeat("x", 128)
	for _, tiers := range [][]string{{"acme"}, {"acme", "eng", "u17"}, {"a b", "ü", "."}, {long}} {
		s, err := model.NewScope(tiers)
		if err != nil {
			t.Errorf("NewScope(%q): %v", tiers, err)
			continue
		}
		if s.Tenant() != tiers[0] {
			t.Errorf("tenant of %q is %q", tiers, s.Tenant())
		}
		if got := s.Path(); got != strings.Join(tiers, "/")+"/" {
			t.Errorf("path of %q is %q", tiers, got)
		}
		if back := model.ParseScope(s.Path()); !slices.Equal(back, s) {
			t.Errorf("%q came back from its path as %q", s, back)
		}
	}
	for _, tiers := range [][]string{nil, {}, {""}, {"acme", ""}, {"", "eng"}, {"a/b"}, {"acme", "/"}, {"a\x00"}, {long + "x"}} {
		if s, err := model.NewScope(tiers); !errors.Is(err, model.ErrInvalid) {
			t.Errorf("NewScope(%q) = %q, %v; want ErrInvalid", tiers, s, err)
		}
	}
}

func TestNewScopeCopies(t *testing.T) {
	tiers := []string{"acme", "eng"}
	s, err := model.NewScope(tiers)
	if err != nil {
		t.Fatal(err)
	}
	tiers[0] = "other"
	if s.Tenant() != "acme" {
		t.Fatal("a scope changes with the slice it was made from")
	}
	if model.Scope(nil).Tenant() != "" {
		t.Fatal("an empty scope has a tenant")
	}
}

func TestTurnStatusEnded(t *testing.T) {
	for s, want := range map[model.TurnStatus]bool{
		model.TurnQueued: false, model.TurnRunning: false, model.TurnParked: false, "": false,
		model.TurnDone: true, model.TurnFailed: true, model.TurnCancelled: true,
	} {
		if s.Ended() != want {
			t.Errorf("%q.Ended() = %v", s, !want)
		}
	}
}

func TestStepFinal(t *testing.T) {
	for s, want := range map[model.StepState]bool{
		model.StepBegun: false, model.StepDone: true, model.StepFailed: true, model.StepUnknown: true,
	} {
		if (model.Step{State: s}).Final() != want {
			t.Errorf("a %s step has Final() = %v", s, !want)
		}
	}
}

// No two jobs of different queues share a key, whatever their names are.
func TestJobKey(t *testing.T) {
	seen := map[string]bool{}
	for _, j := range [][3]string{{"b", "q", "1"}, {"b", "q/1", ""}, {"b/q", "1", ""}, {"b", "q", "/1"}, {"b", "q%2F1", ""}, {"", "b/q", "1"}, {"b", "", "q/1"}} {
		key := model.JobKey(j[0], j[1], j[2])
		if seen[key] || !strings.HasPrefix(key, model.JobKeyPrefix) {
			t.Errorf("job %q has the key %q, which is another's or not botcore's own", j, key)
		}
		seen[key] = true
	}
}

func TestStatusOfStep(t *testing.T) {
	for _, tc := range []struct {
		state  model.StepState
		effect model.Effect
		turn   model.TurnStatus
		want   model.StepStatus
	}{
		{model.StepBegun, model.EffectPure, model.TurnRunning, model.StepIsRunning},
		{model.StepBegun, model.EffectOnce, model.TurnRunning, model.StepIsRunning},
		{model.StepBegun, model.EffectNone, model.TurnParked, model.StepIsRunning},
		{model.StepBegun, model.EffectOnce, model.TurnQueued, model.StepIsRunning},
		{model.StepBegun, model.EffectOnce, model.TurnCancelled, model.StepIsUnknown},
		{model.StepBegun, model.EffectIdempotent, model.TurnFailed, model.StepIsUnfinished},
		{model.StepBegun, model.EffectNone, model.TurnDone, model.StepIsUnfinished},
		{model.StepDone, model.EffectOnce, model.TurnCancelled, model.StepIsDone},
		{model.StepFailed, model.EffectPure, model.TurnRunning, model.StepIsFailed},
		{model.StepUnknown, model.EffectOnce, model.TurnRunning, model.StepIsUnknown},
	} {
		if got := model.StatusOfStep(tc.state, tc.effect, tc.turn); got != tc.want {
			t.Errorf("a step that is %s with the effect %d in a turn that is %s: %s; want %s", tc.state, tc.effect, tc.turn, got, tc.want)
		}
	}
}
