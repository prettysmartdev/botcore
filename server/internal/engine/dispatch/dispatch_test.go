package dispatch_test

import (
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

func newRunner(id, runtime, version string, drops *int) *dispatch.Runner {
	return &dispatch.Runner{ID: id, Runtimes: map[string]turn.Runtime{runtime: {Version: version}}, Drop: func() { *drops++ }}
}

func TestFor(t *testing.T) {
	reg := dispatch.NewRegistry()
	var drops int
	reg.Add(newRunner("a", "agent", "v1", &drops))
	remove := reg.Add(newRunner("b", "agent", "v2", &drops))
	reg.Add(newRunner("c", "other", "v1", &drops))
	for _, tc := range []struct {
		runtime, version string
		want             int
	}{{"agent", "", 2}, {"agent", "v1", 1}, {"agent", "v3", 0}, {"other", "", 1}, {"none", "", 0}} {
		if got := reg.For(tc.runtime, tc.version, "acme"); len(got) != tc.want {
			t.Errorf("For(%q, %q) gave %d runners; want %d", tc.runtime, tc.version, len(got), tc.want)
		}
	}
	remove()
	if got := reg.For("agent", "", "acme"); len(got) != 1 || got[0].ID != "a" {
		t.Errorf("after b left, agent has %d runners; want a alone", len(got))
	}
	if drops != 0 {
		t.Errorf("a runner that left by itself was dropped")
	}
}

// A runner that names tenants is offered nothing of any other.
func TestForTenants(t *testing.T) {
	reg := dispatch.NewRegistry()
	var drops int
	some := newRunner("some", "agent", "v1", &drops)
	some.Tenants = []string{"acme"}
	none := newRunner("none", "agent", "v1", &drops)
	none.Tenants = []string{}
	reg.Add(some)
	reg.Add(none)
	for tenant, want := range map[string]int{"acme": 1, "acme2": 0, "acm": 0, "": 0} {
		if got := reg.For("agent", "v1", tenant); len(got) != want {
			t.Errorf("For the tenant %q gave %d runners; want %d", tenant, len(got), want)
		}
	}
	if got := some.Offers(); len(got) != 1 || got[0].Tenant != "acme" {
		t.Errorf("offers %+v; want agent for acme alone", got)
	}
	if got := none.Offers(); len(got) != 0 {
		t.Errorf("a runner for no tenant offers %+v", got)
	}
}

func TestReconnectReplaces(t *testing.T) {
	reg := dispatch.NewRegistry()
	var oldDrops, newDrops int
	first := newRunner("a", "agent", "v1", &oldDrops)
	removeOld := reg.Add(first)
	second := newRunner("a", "agent", "v1", &newDrops)
	reg.Add(second)
	removeOld() // the old stream's handler returns after the new one is in
	if reg.ByID("a") != second || len(reg.All()) != 1 {
		t.Fatal("the new connection is not the only one")
	}
	if oldDrops != 1 || newDrops != 0 {
		t.Fatalf("dropped old %d and new %d times; want 1 and 0", oldDrops, newDrops)
	}
	reg.Drop(first) // gone already, and no reason to drop the new one
	if reg.ByID("a") != second || oldDrops != 1 || newDrops != 0 {
		t.Fatalf("Drop of the old connection dropped old %d and new %d times; want 1 and 0", oldDrops, newDrops)
	}
	reg.DropID("a")
	reg.DropID("a")
	if reg.ByID("a") != nil || newDrops != 1 {
		t.Fatalf("DropID left the runner or dropped it %d times", newDrops)
	}
}
