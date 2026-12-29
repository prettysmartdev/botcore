//go:build unix

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cgi"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// serveGit is a Git server over HTTP that anybody may push to, with Git's own
// program for that, as `hostkit git` of e2e/cmd/hostkit is. awman clones the
// thread's repository from it and pushes the thread's branch to it.
//
// Usage: chaosdemo git -listen ADDRESS -root DIR REPOSITORY...
func serveGit(args []string) error {
	flags := flag.NewFlagSet("git", flag.ContinueOnError)
	listen := flags.String("listen", "127.0.0.1:0", "the address to listen on")
	root := flags.String("root", "", "the directory of the repositories")
	lifeline := flags.Bool("lifeline", false, "end when standard input does")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *root == "" {
		return errors.New("git needs -root")
	}
	out, err := exec.Command("git", "--exec-path").Output()
	if err != nil {
		return fmt.Errorf("git --exec-path: %w", err)
	}
	backend := filepath.Join(strings.TrimSpace(string(out)), "git-http-backend")
	if _, err := os.Stat(backend); err != nil {
		return fmt.Errorf("Git's server for HTTP is not installed: %w", err)
	}
	for _, name := range flags.Args() {
		if err := seed(filepath.Join(*root, name+".git")); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	if *lifeline {
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			os.Exit(0)
		}()
	}
	return http.Serve(ln, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := cgi.Handler{Path: backend, Dir: *root, Stderr: os.Stderr, Env: []string{
			"GIT_PROJECT_ROOT=" + *root, "GIT_HTTP_EXPORT_ALL=1", "GIT_PROTOCOL=" + r.Header.Get("Git-Protocol"),
			"GIT_CONFIG_COUNT=2", "GIT_CONFIG_KEY_0=http.receivepack", "GIT_CONFIG_VALUE_0=true",
			"GIT_CONFIG_KEY_1=safe.directory", "GIT_CONFIG_VALUE_1=*"}}
		h.ServeHTTP(w, r)
	}))
}

// seed makes a repository without a work tree, with one commit on main.
func seed(dir string) error {
	const script = `set -e
[ -e "$1/HEAD" ] && exit 0
export GIT_AUTHOR_NAME=demo GIT_AUTHOR_EMAIL=demo@example.com GIT_COMMITTER_NAME=demo GIT_COMMITTER_EMAIL=demo@example.com
git init --quiet --bare --initial-branch=main "$1"
cd "$1"
blob=$(echo "A repository for the chaos demo." | git hash-object -w --stdin)
tree=$(printf '100644 blob %s\tREADME.md\n' "$blob" | git mktree)
git update-ref refs/heads/main "$(echo first | git commit-tree "$tree")"`
	cmd := exec.CommandContext(context.Background(), "sh", "-c", script, "sh", dir)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	return cmd.Run()
}
