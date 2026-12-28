package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/cgi"
	"os"
	"os/exec"
	"path/filepath"
)

// gitPort is where the Git server listens, and gitRoot where the repositories are.
const gitPort, gitRoot = 3000, "/git"

// git makes the repositories, each with one commit on main, and serves them with Git's own
// server for HTTP. Anybody may read them and push to them.
func git(ctx context.Context, repositories []string) error {
	for _, name := range repositories {
		if err := seed(ctx, filepath.Join(gitRoot, name+".git")); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return listen(ctx, gitPort, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := cgi.Handler{Path: "/usr/lib/git-core/git-http-backend", Dir: gitRoot, Stderr: os.Stderr, Env: []string{
			"GIT_PROJECT_ROOT=" + gitRoot, "GIT_HTTP_EXPORT_ALL=1", "GIT_PROTOCOL=" + r.Header.Get("Git-Protocol"),
			"GIT_CONFIG_COUNT=2", "GIT_CONFIG_KEY_0=http.receivepack", "GIT_CONFIG_VALUE_0=true",
			"GIT_CONFIG_KEY_1=safe.directory", "GIT_CONFIG_VALUE_1=*"}}
		h.ServeHTTP(w, r)
	}))
}

// seed makes a repository without a work tree.
func seed(ctx context.Context, dir string) error {
	const script = `set -e
[ -e "$1/HEAD" ] && exit 0
export GIT_AUTHOR_NAME=e2e GIT_AUTHOR_EMAIL=e2e@example.com GIT_COMMITTER_NAME=e2e GIT_COMMITTER_EMAIL=e2e@example.com
git init --quiet --bare --initial-branch=main "$1"
cd "$1"
blob=$(echo "A repository for tests." | git hash-object -w --stdin)
tree=$(printf '100644 blob %s\tREADME.md\n' "$blob" | git mktree)
git update-ref refs/heads/main "$(echo first | git commit-tree "$tree")"`
	cmd := exec.CommandContext(ctx, "sh", "-c", script, "sh", dir)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	return cmd.Run()
}
