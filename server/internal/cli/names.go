package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"text/tabwriter"

	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// nameJSON is a tenant or a runtime as --json prints it.
type nameJSON struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// names runs "botcore tenants" and "botcore runtimes".
func names(ctx context.Context, e Env, name string, args []string) int {
	asJSON := false
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.BoolVar(&asJSON, "json", false, "")
	ids, err := parseMixed(fs, args)
	if err != nil {
		return misused(e, name, err)
	}
	cfg, _, err := config.Resolve(nil, e.Getenv)
	if err == nil {
		err = cfg.NeedKey("making the identifiers of names")
	}
	if err != nil {
		return misused(e, name, err)
	}
	kind := model.NameTenant
	if name == "runtimes" {
		kind = model.NameRuntime
	}
	all, err := command.Names(ctx, cfg, kind, ids)
	if err == nil {
		err = printNames(e.Stdout, all, asJSON)
	}
	if err != nil {
		return failed(e, name, err)
	}
	return 0
}

func printNames(out io.Writer, all []model.KnownName, asJSON bool) error {
	if asJSON {
		list := make([]nameJSON, len(all))
		for i, n := range all {
			list[i] = nameJSON(n)
		}
		return printJSON(out, list)
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tNAME")
	for _, n := range all {
		// Quoted, because a client can put anything into the name of a runtime.
		fmt.Fprintf(w, "%s\t%q\n", n.ID, n.Name)
	}
	return w.Flush()
}

// parseMixed reads flags that stand before the arguments, between them or after them,
// and returns the arguments.
func parseMixed(fs *flag.FlagSet, args []string) (pos []string, err error) {
	for rest := args; len(rest) > 0; {
		if err := fs.Parse(rest); err != nil {
			return nil, config.FlagError(err)
		}
		if rest = fs.Args(); len(rest) > 0 {
			pos, rest = append(pos, rest[0]), rest[1:]
		}
	}
	return pos, nil
}
