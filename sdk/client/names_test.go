package client_test

import (
	"errors"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

func TestListNames(t *testing.T) {
	c, s := setup(t)
	s.SetNames([]wire.KnownName{{ID: "t_1", Name: "acme"}, {ID: "t_2", Name: "globex"}, {ID: "t_3", Name: "initech"}},
		[]wire.KnownName{{ID: "r_1", Name: "echo"}, {ID: "r_2", Name: "helper"}, {ID: "r_3", Name: "slow"}})

	s.FailNext("ListTenants", wiretest.ErrUnreachable) // repeating it is safe
	tenants, err := c.ListTenants(t.Context(), client.TenantFilter{}, client.PageOptions{Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "a page of tenants", tenants, client.TenantPage{Tenants: []client.Tenant{{ID: "t_1", Name: "acme"}}, Next: "1"})
	s.FailNext("ListRuntimes", wiretest.ErrUnreachable)
	runtimes, err := c.ListRuntimes(t.Context(), client.RuntimeFilter{IDs: []string{"r_3", "r_9"}}, client.PageOptions{})
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "the runtime behind an identifier", runtimes, client.RuntimePage{Runtimes: []client.Runtime{{ID: "r_3", Name: "slow"}}})
	equal(t, "queries", s.NameQueries(), []wiretest.NameQuery{{Call: "ListTenants", Limit: 1}, {Call: "ListRuntimes", IDs: []string{"r_3", "r_9"}}})

	var names []string
	for tenant, err := range c.AllTenants(t.Context(), client.TenantFilter{IDs: []string{"t_1", "t_2", "t_3"}}) {
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, tenant.Name)
	}
	for runtime, err := range c.AllRuntimes(t.Context(), client.RuntimeFilter{}) {
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, runtime.Name)
	}
	equal(t, "all names", names, []string{"acme", "globex", "initech", "echo", "helper", "slow"})
	// The filter goes along with each page.
	equal(t, "the second page's query", s.NameQueries()[3], wiretest.NameQuery{Call: "ListTenants", IDs: []string{"t_1", "t_2", "t_3"}, Page: "2"})

	s.FailNext("ListTenants", core.ErrDenied)
	s.FailNext("ListRuntimes", core.ErrDenied)
	n := 0
	for _, err := range c.AllTenants(t.Context(), client.TenantFilter{}) {
		if n++; !errors.Is(err, core.ErrDenied) {
			t.Errorf("got %v", err)
		}
	}
	for _, err := range c.AllRuntimes(t.Context(), client.RuntimeFilter{}) {
		if n++; !errors.Is(err, core.ErrDenied) {
			t.Errorf("got %v", err)
		}
	}
	if n != 2 {
		t.Errorf("two lists that failed gave %d errors", n)
	}
}
