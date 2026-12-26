package client

import (
	"context"
	"iter"

	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// TenantFilter says which tenants to list.
type TenantFilter struct {
	// IDs are identifiers from the metrics or the traces, at most 100. Without any, all
	// tenants that the grant covers are listed. One that botcore doesn't know, or
	// that the grant doesn't cover, is left out.
	IDs []string
}

// Tenant is a tenant that has or had a thread.
type Tenant struct {
	// ID is the tenant_id of botcore's metrics. It is the same for as long as botcore
	// keeps its database.
	ID string
	// Name is the first tier of the scope of its threads.
	Name string
}

// TenantPage is a part of the list of tenants.
type TenantPage struct {
	Tenants []Tenant
	// Next is what to read the next page with. Empty on the last page.
	Next string
}

// ListTenants reads a page of the tenants that have or had a thread, by name. It
// needs the verb read. An admin token gets all of them, and a grant only the tenant
// of its scope. AllTenants goes through all pages.
func (c *Client) ListTenants(ctx context.Context, f TenantFilter, o PageOptions) (_ TenantPage, err error) {
	ctx, span := c.call(ctx, wire.SpanListTenants, wire.Attrs{})
	defer span.EndCall(ctx, &err)
	tenants, next, err := c.conn.ListTenants(ctx, f.IDs, o.Limit, o.Page)
	page := TenantPage{Next: next}
	for _, t := range tenants {
		page.Tenants = append(page.Tenants, Tenant(t))
	}
	return page, err
}

// AllTenants goes through all tenants that fit the filter, and reads a page whenever
// it needs one. It ends after the first error.
func (c *Client) AllTenants(ctx context.Context, f TenantFilter) iter.Seq2[Tenant, error] {
	return all(func(page string) ([]Tenant, string, error) {
		p, err := c.ListTenants(ctx, f, PageOptions{Page: page})
		return p.Tenants, p.Next, err
	})
}

// RuntimeFilter says which runtimes to list.
type RuntimeFilter struct {
	// IDs are identifiers from the metrics or the traces, at most 100. Without any, all
	// runtimes that the grant covers are listed. One that botcore doesn't know or that the
	// grant doesn't cover is left out.
	IDs []string
}

// Runtime is a runtime that has or had a thread.
type Runtime struct {
	// ID is the runtime_id of botcore's metrics. It is the same for as long as
	// botcore keeps its database.
	ID   string
	Name string
}

// RuntimePage is a part of the list of runtimes.
type RuntimePage struct {
	Runtimes []Runtime
	// Next is what to read the next page with. Empty on the last page.
	Next string
}

// ListRuntimes reads a page of the runtimes that have or had a thread, by name. It
// needs the verb read. An admin token gets all of them, and a grant only those that a
// thread of its tenant has or had. AllRuntimes goes through all pages.
func (c *Client) ListRuntimes(ctx context.Context, f RuntimeFilter, o PageOptions) (_ RuntimePage, err error) {
	ctx, span := c.call(ctx, wire.SpanListRuntimes, wire.Attrs{})
	defer span.EndCall(ctx, &err)
	runtimes, next, err := c.conn.ListRuntimes(ctx, f.IDs, o.Limit, o.Page)
	page := RuntimePage{Next: next}
	for _, r := range runtimes {
		page.Runtimes = append(page.Runtimes, Runtime(r))
	}
	return page, err
}

// AllRuntimes goes through all runtimes that fit the filter, and reads a page
// whenever it needs one. It ends after the first error.
func (c *Client) AllRuntimes(ctx context.Context, f RuntimeFilter) iter.Seq2[Runtime, error] {
	return all(func(page string) ([]Runtime, string, error) {
		p, err := c.ListRuntimes(ctx, f, PageOptions{Page: page})
		return p.Runtimes, p.Next, err
	})
}
