package main

import (
	"context"

	"github.com/prettysmartdev/botcore/sdk/client"
)

func listNames(ctx context.Context, cl *client.Client, c command) (any, error) {
	names := []object{}
	add := func(id, name string) { names = append(names, object{"id": id, "name": name}) }
	page := client.PageOptions{Limit: c.Limit, Page: c.Page}
	next := ""
	switch c.Op {
	case "list_tenants":
		got, err := cl.ListTenants(ctx, client.TenantFilter{IDs: c.IDs}, page)
		if err != nil {
			return nil, err
		}
		for _, t := range got.Tenants {
			add(t.ID, t.Name)
		}
		next = got.Next
	case "list_runtimes":
		got, err := cl.ListRuntimes(ctx, client.RuntimeFilter{IDs: c.IDs}, page)
		if err != nil {
			return nil, err
		}
		for _, r := range got.Runtimes {
			add(r.ID, r.Name)
		}
		next = got.Next
	case "all_tenants":
		for t, err := range cl.AllTenants(ctx, client.TenantFilter{IDs: c.IDs}) {
			if err != nil {
				return nil, err
			}
			add(t.ID, t.Name)
		}
		return names, nil
	default:
		for r, err := range cl.AllRuntimes(ctx, client.RuntimeFilter{IDs: c.IDs}) {
			if err != nil {
				return nil, err
			}
			add(r.ID, r.Name)
		}
		return names, nil
	}
	return object{"names": names, "next": next}, nil
}
