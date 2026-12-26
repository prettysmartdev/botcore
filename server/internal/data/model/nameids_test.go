package model_test

import (
	"fmt"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// installation is the key of one, and other is that of another.
func installation() (key, other []byte) {
	for i := range 32 {
		key, other = append(key, byte(i)), append(other, byte(i+1))
	}
	return key, other
}

// Dashboards and alerts have these identifiers, so they must stay the same for ever.
func TestNameIDs(t *testing.T) {
	key, other := installation()
	ids, again, others := model.NewNameIDs(key), model.NewNameIDs(key), model.NewNameIDs(other)
	for range 2 { // the second time from memory
		for _, tc := range []struct{ got, again, other, want string }{
			{ids.Tenant("acme"), again.Tenant("acme"), others.Tenant("acme"), "t_lmqmuyzth33n"},
			{ids.Runtime("acme"), again.Runtime("acme"), others.Runtime("acme"), "r_txkeqhiinajd"},
			{ids.Runtime("écho/1"), again.Runtime("écho/1"), others.Runtime("écho/1"), "r_jrmsrm3ssmud"},
			{ids.Runner("acme"), again.Runner("acme"), others.Runner("acme"), "rn_vlh4rd5kl5on"},
		} {
			if tc.got != tc.want || tc.again != tc.want {
				t.Errorf("the identifiers are %s and %s; want %s", tc.got, tc.again, tc.want)
			}
			if tc.other == tc.want {
				t.Errorf("another installation also has %s", tc.other)
			}
		}
	}
	if n := testing.AllocsPerRun(100, func() { ids.Tenant("acme"); ids.Runtime("acme"); ids.Runner("acme") }); n != 0 {
		t.Errorf("a name that is known costs %v allocations", n)
	}
	// More names than are remembered are right all the same.
	for range 2 {
		seen := map[string]bool{}
		for i := range 10050 {
			seen[ids.Tenant(fmt.Sprint("tenant ", i))] = true
		}
		if len(seen) != 10050 {
			t.Fatalf("10050 names have %d identifiers", len(seen))
		}
	}
	if got, want := ids.Tenant("tenant 10049"), again.Tenant("tenant 10049"); got != want {
		t.Errorf("a name that isn't remembered is %s; want %s", got, want)
	}
}
