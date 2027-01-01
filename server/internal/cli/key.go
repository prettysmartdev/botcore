package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
)

// ExitWrongKey is the exit code of an instance or a command whose installation key is
// not the database's. Nothing tries again after it: the setting has to change.
const ExitWrongKey = 7

// keyCreate runs "botcore key create". It needs no database and reads no setting.
func keyCreate(e Env, args []string) int {
	const name = "key create"
	output := ""
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&output, "output", "", "")
	if err := fs.Parse(args); err != nil {
		return misused(e, name, config.FlagError(err))
	}
	if fs.NArg() > 0 {
		return misused(e, name, fmt.Errorf("unexpected argument %q", fs.Arg(0)))
	}
	key := instkey.New()
	if output == "" {
		fmt.Fprintln(e.Stderr, "This is the installation key. It is shown this once, and botcore stores it nowhere: keep it in a password manager or an encrypted vault, and give every instance of the installation the same one.")
		if _, err := fmt.Fprintln(e.Stdout, key.Reveal()); err != nil {
			return failed(e, name, err)
		}
		return 0
	}
	if err := writeKeyFile(output, key); err != nil {
		return failed(e, name, err)
	}
	fmt.Fprintf(e.Stderr, "Wrote a new installation key to %s, which only you can read. Keep a copy in a password manager or an encrypted vault, and give every instance of the installation the same key: %s=%s\n",
		output, instkey.EnvFile, output)
	return 0
}

// writeKeyFile writes the key to a new file that only its owner can read. It never
// writes over a file, also not through a link.
func writeKeyFile(path string, key instkey.Key) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return fmt.Errorf("%s is there already, and a key file is never written over: name a new file, or delete this one if nothing uses its key", path)
	}
	if err != nil {
		return err
	}
	_, err = f.WriteString(key.Reveal() + "\n")
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(path) // a part of a key is of no use
	}
	return err
}

// keyReplace runs "botcore key replace".
func keyReplace(ctx context.Context, e Env, args []string) int {
	const name = "key replace"
	if len(args) > 0 {
		return misused(e, name, fmt.Errorf("unexpected argument %q", args[0]))
	}
	cfg, _, err := config.Resolve(nil, e.Getenv)
	if err == nil {
		err = cfg.NeedKey("botcore key replace")
	}
	if err != nil {
		return misused(e, name, err)
	}
	replaced, err := command.ReplaceKey(ctx, cfg)
	if err != nil {
		return failed(e, name, err)
	}
	if !replaced {
		fmt.Fprintln(e.Stdout, "The database has this installation key already. Nothing was changed.")
		return 0
	}
	fmt.Fprintln(e.Stdout, "The installation key is replaced. Give every instance the new key before it starts: one with the old key refuses to start.")
	fmt.Fprintln(e.Stdout, "All threads, messages and tokens are as they were. The identifiers of tenants, runtimes and runners in metrics and traces are new, and page tokens of lists that were given out don't work any more.")
	return 0
}
