package command

import (
	"context"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// idsMost is how many identifiers one call may ask for.
const idsMost = 100

// NameList is a page of the names of tenants or of runtimes.
type NameList struct {
	Names []model.KnownName
	Next  string // the token of the next page, empty on the last one
}

// ListTenants lists the tenants that ever had a thread, with their identifiers in the
// metrics, or those with the given identifiers. A grant covers one tenant, that of its
// scope, and an identifier of another one finds nothing, as if it weren't there.
func (c *Commands) ListTenants(ctx context.Context, id Identity, ids []string, limit int, page string) (NameList, *Error) {
	if e := id.can(model.VerbRead); e != nil {
		return NameList{}, e
	}
	f := store.NameFilter{Kind: model.NameTenant, IDs: ids}
	if id.kind != model.TokenAdmin {
		f.Name = id.grant.Scope.Tenant()
	}
	return c.listNames(ctx, "list tenants", f, limit, page)
}

// ListRuntimes is the same for the runtimes that threads were created with. A grant gets
// those that a thread of its tenant has or had, and the rest is as if it weren't there.
func (c *Commands) ListRuntimes(ctx context.Context, id Identity, ids []string, limit int, page string) (NameList, *Error) {
	if e := id.can(model.VerbRead); e != nil {
		return NameList{}, e
	}
	f := store.NameFilter{Kind: model.NameRuntime, IDs: ids}
	if id.kind != model.TokenAdmin {
		f.Tenant = id.grant.Scope.Tenant()
	}
	return c.listNames(ctx, "list runtimes", f, limit, page)
}

func (c *Commands) listNames(ctx context.Context, what string, f store.NameFilter, limit int, page string) (NameList, *Error) {
	if len(f.IDs) > idsMost {
		return NameList{}, invalid("the call asks for %d identifiers, and %d is the most", len(f.IDs), idsMost)
	}
	for _, one := range f.IDs {
		if err := model.CheckText(one); err != nil {
			return NameList{}, c.fail(ctx, what, err)
		}
	}
	limit, e := listLimit(limit)
	if e != nil {
		return NameList{}, e
	}
	of := listOf("names", f.Kind, f.Name, f.Tenant, f.IDs)
	from, e := c.readPage(ctx, page, of)
	if e != nil {
		return NameList{}, e
	}
	key, err := c.install.get(ctx)
	if err != nil {
		return NameList{}, c.fail(ctx, what, err)
	}
	found, err := c.st.KnownNames(ctx, key.ids, f, string(from.Key), limit+1)
	if err != nil {
		return NameList{}, c.fail(ctx, what, err)
	}
	out := NameList{Names: found}
	if len(found) > limit {
		out.Names = found[:limit]
		if out.Next, e = c.pageToken(ctx, pagePlace{Of: of, Key: []byte(found[limit-1].Name)}); e != nil {
			return NameList{}, e
		}
	}
	return out, nil
}

// Names reads all tenants or all runtimes from the database itself, whether instances
// run or not, or those with the given identifiers. The identifiers are made with the
// installation key, so it needs the key, and the one that the instances have.
func Names(ctx context.Context, cfg config.Config, kind model.NameKind, ids []string) ([]model.KnownName, error) {
	if err := cfg.NeedKey("making the identifiers of names"); err != nil {
		return nil, err
	}
	install, err := newInstallation(cfg.InstallationKey)
	if err != nil {
		return nil, err
	}
	db, err := openDatabase(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer func() { _ = db.Close() }() // it only looked
	if err := install.compare(ctx, db.Store); err != nil {
		return nil, err
	}
	out := []model.KnownName{}
	for after := ""; ; {
		page, err := db.Store.KnownNames(ctx, install.key.ids, store.NameFilter{Kind: kind, IDs: ids}, after, listMost)
		if err != nil {
			return nil, err
		}
		if out = append(out, page...); len(page) < listMost {
			return out, nil
		}
		after = page[len(page)-1].Name
	}
}
