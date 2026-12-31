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
	tokenform "github.com/prettysmartdev/botcore/server/token"
)

// many is a flag that can be given several times.
type many []string

func (m *many) String() string     { return strings.Join(*m, ", ") }
func (m *many) Set(v string) error { *m = append(*m, v); return nil }

// token runs one of the commands of "botcore token".
func token(ctx context.Context, e Env, name string, args []string) int {
	n := command.NewToken{}
	scope, verbs, asJSON := "", "", false
	var tokenID, hash, output string
	ifExists := false
	var wait time.Duration
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.BoolVar(&asJSON, "json", false, "")
	want := 0
	switch name {
	case "token create", "token add":
		want = 1
		if name == "token add" {
			fs.StringVar(&tokenID, "id", "", "")
			fs.StringVar(&hash, "sha256", "", "")
			fs.StringVar(&output, "output", "", "")
			fs.DurationVar(&wait, "wait", 0, "")
		}
		fs.StringVar(&n.Name, "name", "", "")
		fs.StringVar(&scope, "scope", "", "")
		fs.StringVar(&verbs, "verbs", "", "")
		fs.Var((*many)(&n.Runtimes), "runtime", "")
		fs.Var((*many)(&n.Tenants), "tenant", "")
		fs.Var((*many)(&n.Spawns), "spawn", "")
	case "token revoke":
		want = 1
		fs.BoolVar(&ifExists, "if-exists", false, "")
		fs.StringVar(&output, "output", "", "")
		fs.DurationVar(&wait, "wait", 0, "")
	}
	misused := func(err error) int { return misused(e, name, err) }
	pos, err := parseMixed(fs, args)
	if err == nil {
		err = checkWait(wait)
	}
	if err != nil {
		return misused(err)
	}
	if len(pos) > want {
		// Not what it is: it may be a token.
		return misused(errors.New("too many arguments"))
	}
	if len(pos) < want {
		c, _, _ := find(strings.Fields(name))
		return misused(fmt.Errorf("an argument is missing; it is %q", "botcore "+synopsis(c)))
	}
	if name == "token add" && (tokenID == "" || hash == "") {
		return misused(errors.New("--id and --sha256 say which token it is, and both are needed"))
	}
	cfg, _, err := config.Resolve(nil, e.Getenv)
	if err != nil {
		return misused(err)
	}
	if scope != "" {
		n.Scope = strings.Split(scope, "/")
	}
	if verbs != "" {
		n.Verbs = strings.Split(verbs, ",")
	}
	if want == 1 {
		n.Kind = pos[0]
	}

	// result is for a program that runs the command, and only add and revoke have one.
	result := tokenResult{Kind: n.Kind, Result: string(command.TokenFailed)}
	if name == "token revoke" {
		tokenID, result.Kind = pos[0], ""
	}
	if tokenform.CheckID(tokenID) == nil { // it may be a whole token by mistake
		result.ID = tokenID
	}
	err = func() error {
		if err := awaitDatabase(ctx, e, name, cfg, wait); err != nil {
			return err
		}
		t, err := command.OpenTokens(ctx, cfg, slog.New(slog.NewTextHandler(e.Stderr, nil)))
		if err != nil {
			return err
		}
		defer func() { _ = t.Close() }() // what this did is committed
		switch name {
		case "token create":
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
		case "token add":
			// A wrong key would make other identifiers than the instances do. It is
			// found before the token is stored, so nothing is half done.
			ids, cerr := t.RuntimeIDs(ctx, command.Local(), n.Runtimes)
			if cerr != nil {
				return cerr
			}
			tok, added, cerr := t.Add(ctx, command.Local(), n, tokenID, hash)
			result.Result = string(added)
			if cerr != nil {
				return cerr
			}
			result.RuntimeIDs = ids
			if asJSON {
				return nil // below
			}
			text := "Added the %s token %s.\n"
			if added == command.TokenExists {
				text = "The %s token %s is there already.\n"
			}
			_, err := fmt.Fprintf(e.Stdout, text, tok.Kind, tok.ID)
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
			if cerr != nil && cerr.Code == command.CodeNotFound {
				result.Result = "not_found"
				if ifExists {
					if !asJSON {
						fmt.Fprintln(e.Stderr, "There is no token with this id.")
					}
					return nil
				}
			}
			if cerr != nil {
				return cerr
			}
			result.Result, result.ID, result.Kind = "revoked", tok.ID, string(tok.Kind)
			if asJSON {
				out := tokenOut(tok)
				result.token = &out
				return nil
			}
			_, err := fmt.Fprintf(e.Stdout, "Revoked the %s token %s.\n", tok.Kind, tok.ID)
			return err
		}
	}()
	exit := 0
	if err != nil {
		exit = failed(e, name, err)
	}
	if name == "token create" || name == "token list" {
		return exit
	}
	switch {
	case unreachable(err):
		exit, result.Result = exitUnreachable, "unreachable"
	case result.Result == string(command.TokenConflict):
		exit = exitNeedsAction
	case result.Result == string(command.TokenRevoked) && name == "token add":
		exit = exitTooLate
	}
	result.problem = problemOf(err)
	err = nil
	if asJSON && result.token != nil {
		result.token.Result = result.Result
		err = printJSON(e.Stdout, result.token)
	} else if asJSON {
		err = printJSON(e.Stdout, result)
	}
	if err = errors.Join(err, writeResult(output, result)); err != nil && exit == 0 {
		return failed(e, name, err)
	} else if err != nil {
		fmt.Fprintf(e.Stderr, "botcore %s: %v\n", name, err)
	}
	return exit
}

// tokenResult is what became of "botcore token add" and "botcore token revoke".
type tokenResult struct {
	Result string `json:"result"`
	ID     string `json:"id,omitempty"`
	Kind   string `json:"kind,omitempty"`
	// RuntimeIDs are what the metrics call the runtimes of a runner token that was added,
	// in the order of the flags. A hundred of them, the most that the operator for
	// Kubernetes asks for, fit into the termination message of a container.
	RuntimeIDs []string `json:"runtime_ids,omitempty"`
	problem
	token *tokenJSON // all of it, for stdout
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
	// Result is only there when it was just revoked.
	Result string `json:"result,omitempty"`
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
