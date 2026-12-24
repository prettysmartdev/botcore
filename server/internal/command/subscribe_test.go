package command

import (
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// checkSelector is where grants decide what a subscriber may read. This is
// what it has to keep to.
func TestCheckSelector(t *testing.T) {
	t.Run("a service token may read everything", func(t *testing.T) {
		c := &Commands{}
		for _, sel := range []model.Selector{{Thread: "t"}, {Tree: "t"}, {Under: model.Scope{"acme"}},
			{AnyOf: []model.Selector{{Under: model.Scope{"acme"}}, {Thread: "t"}}}} {
			if err := c.checkSelector(t.Context(), Identity{ok: true}, sel); err != nil {
				t.Errorf("%+v: %v", sel, err)
			}
		}
	})
	t.Run("grants", func(t *testing.T) {
		t.Skip("pending: checkSelector has to be connected to the grants of an Identity")
		// With an identity that may read under acme/eng only:
		//   - allowed: Under(acme, eng), Under(acme, eng, u17), and Thread and Tree
		//     of a thread at or below acme/eng.
		//   - CodeDenied: Under(acme), Under(acme, engineering), Under(other), and
		//     Thread and Tree of a thread elsewhere.
		//   - CodeDenied as a whole: an AnyOf with one part that isn't allowed, at
		//     any depth.
		//   - A thread that isn't there gives the same answer as one that the
		//     caller may not read, so that nobody can probe for ids.
		// With an identity that may only submit under acme: everything is denied.
	})
}
