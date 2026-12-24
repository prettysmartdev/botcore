//go:build unix

package main

import (
	"context"
	"os"
	"path/filepath"

	"github.com/prettysmartdev/botcore/sdk/acp"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// refCopy names a thread's newest copy, as a path below shared.
const refCopy = "workspace"

// copies is an acp.Workspace that lets a thread move between machines with its
// files. When a thread is paused, its directory is copied to shared storage, and
// the next runner starts from there.
//
// Only the copy counts. What a crash leaves in the local directory is thrown
// away, because nothing says whether another machine has had the thread since.
// The agent then hears from the log what its files don't show.
type copies struct {
	local  acp.Dir
	shared string
}

func (c copies) Open(ctx context.Context, th runtime.Thread) (acp.Place, error) {
	if err := c.local.Delete(ctx, th); err != nil {
		return acp.Place{}, err
	}
	p, err := c.local.Open(ctx, th)
	ref, ok := th.Refs[refCopy]
	if err != nil || !ok {
		return p, err
	}
	p.AsOf = ref.Seq
	return p, os.CopyFS(p.Dir, os.DirFS(filepath.Join(c.shared, ref.Value)))
}

func (c copies) Save(_ context.Context, th runtime.Thread, p acp.Place) (map[string]string, error) {
	of := filepath.Join(c.shared, string(th.ID))
	if err := os.MkdirAll(of, 0o700); err != nil {
		return nil, err
	}
	to, err := os.MkdirTemp(of, "copy-")
	if err != nil {
		return nil, err
	}
	if err := os.CopyFS(to, os.DirFS(p.Dir)); err != nil {
		return nil, err
	}
	return map[string]string{refCopy: filepath.Join(string(th.ID), filepath.Base(to))}, nil
}

func (c copies) Delete(ctx context.Context, th runtime.Thread) error {
	// Dir also refuses an id that isn't a plain directory name.
	if err := c.local.Delete(ctx, th); err != nil {
		return err
	}
	return os.RemoveAll(filepath.Join(c.shared, string(th.ID)))
}
