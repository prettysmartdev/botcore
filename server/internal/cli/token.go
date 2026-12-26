package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// many is a flag that can be given several times.
type many []string

func (m *many) String() string     { return strings.Join(*m, ", ") }
func (m *many) Set(v string) error { *m = append(*m, v); return nil }

// token runs one of the commands of "botcore token".
func token(ctx context.Context, e Env, name string, args []string) int {
	n := command.NewToken{}
	scope, verbs, asJSON := "", "", false
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.BoolVar(&asJSON, "json", false, "")
	want := 0
	switch name {
	case "token create":
		want = 1
		fs.StringVar(&n.Name, "name", "", "")
		fs.StringVar(&scope, "scope", "", "")
		fs.StringVar(&verbs, "verbs", "", "")
		fs.Var((*many)(&n.Runtimes), "runtime", "")
		fs.Var((*many)(&n.Tenants), "tenant", "")
		fs.Var((*many)(&n.Spawns), "spawn", "")
	case "token revoke":
		want = 1
	}
	misused := func(err error) int { return misused(e, name, err) }
	// The argument can stand before the flags and after them.
	var pos []string
	for rest := args; len(rest) > 0; {
		if err := fs.Parse(rest); err != nil {
			return misused(err)
		}
		if rest = fs.Args(); len(rest) > 0 {
			pos, rest = append(pos, rest[0]), rest[1:]
		}
	}
	if len(pos) > want {
		// Not what it is: it may be a token.
		return misused(errors.New("too many arguments"))
	}
	if len(pos) < want {
		c, _, _ := find(strings.Fields(name))
		return misused(fmt.Errorf("an argument is missing; it is %q", "botcore "+synopsis(c)))
	}
	cfg, _, err := config.Resolve(nil, e.Getenv)
	if err != nil {
		return misused(err)
	}

	if err := func() error {
		t, err := command.OpenTokens(ctx, cfg, slog.New(slog.NewTextHandler(e.Stderr, nil)))
		if err != nil {
			return err
		}
		defer func() { _ = t.Close() }() // what this did is committed
		switch name {
		case "token create":
			n.Kind = pos[0]
			if scope != "" {
				n.Scope = strings.Split(scope, "/")
			}
			if verbs != "" {
				n.Verbs = strings.Split(verbs, ",")
			}
			tok, secret, cerr := t.Create(ctx, command.Local(), n)
			if cerr != nil {
				return cerr
			}
			if asJSON {
				out := tokenOut(tok)
				out.Token = secret
				return printJSON(e.Stdout, out)
			}
			fmt.Fprintf(e.Stderr, "Created the %s token %s. This is the only time that it is shown:\n", tok.Kind, tok.ID)
			_, err := fmt.Fprintln(e.Stdout, secret)
			return err
		case "token list":
			all, cerr := t.List(ctx, command.Local())
			if cerr != nil {
				return cerr
			}
			if asJSON {
				out := make([]tokenJSON, len(all))
				for i, tok := range all {
					out[i] = tokenOut(tok)
				}
				return printJSON(e.Stdout, out)
			}
			return printTokens(e.Stdout, all)
		default:
			tok, cerr := t.Revoke(ctx, command.Local(), pos[0])
			if cerr != nil {
				return cerr
			}
			if asJSON {
				return printJSON(e.Stdout, tokenOut(tok))
			}
			_, err := fmt.Fprintf(e.Stdout, "Revoked the %s token %s.\n", tok.Kind, tok.ID)
			return err
		}
	}(); err != nil {
		return failed(e, name, err)
	}
	return 0
}

// tokenJSON is a token as --json prints it. It never has the hash.
type tokenJSON struct {
	ID   string `json:"id"`
	Kind string `json:"kind"`
	Name string `json:"name"`
	// Token is only there when it was just created.
	Token     string       `json:"token,omitempty"`
	Scope     []string     `json:"scope,omitempty"`
	Verbs     []model.Verb `json:"verbs,omitempty"`
	Runtimes  []string     `json:"runtimes,omitempty"`
	Tenants   []string     `json:"tenants,omitempty"`
	Spawns    []string     `json:"spawns,omitempty"`
	CreatedAt time.Time    `json:"created_at"`
	RevokedAt *time.Time   `json:"revoked_at,omitempty"`
}

func tokenOut(t model.Token) tokenJSON {
	out := tokenJSON{ID: t.ID, Kind: string(t.Kind), Name: t.Name, Scope: t.Grant.Scope, Verbs: t.Grant.Verbs,
		Runtimes: t.Serves.Runtimes, Tenants: t.Serves.Tenants, Spawns: t.Serves.Spawns, CreatedAt: t.CreatedAt.UTC()}
	if !t.RevokedAt.IsZero() {
		at := t.RevokedAt.UTC()
		out.RevokedAt = &at
	}
	return out
}

func printJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func printTokens(out io.Writer, all []model.Token) error {
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tKIND\tNAME\tALLOWS\tCREATED\tREVOKED")
	for _, t := range all {
		allows, revoked := "everything", "-"
		switch t.Kind {
		case model.TokenService:
			allows = fmt.Sprintf("%s on %s", join(t.Grant.Verbs), t.Grant.Scope)
		case model.TokenRunner:
			allows = fmt.Sprintf("%s for %s", join(t.Serves.Runtimes), join(t.Serves.Tenants))
			if len(t.Serves.Spawns) > 0 {
				allows += ", may spawn " + join(t.Serves.Spawns)
			}
		}
		if !t.RevokedAt.IsZero() {
			revoked = t.RevokedAt.UTC().Format(time.RFC3339)
		}
		fmt.Fprintf(w, "%s\t%s\t%q\t%s\t%s\t%s\n", t.ID, t.Kind, t.Name, allows, t.CreatedAt.UTC().Format(time.RFC3339), revoked)
	}
	return w.Flush()
}

func join[T ~string](all []T) string {
	out := make([]string, len(all))
	for i, s := range all {
		out[i] = string(s)
	}
	return strings.Join(out, ",")
}
