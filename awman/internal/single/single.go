//go:build unix

// Package single keeps a second runner from working beside the same awman
// daemon. Each would stop the other's commands as leftovers.
package single

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// name is the lock's file, beside the daemon's socket. awman keeps that
// directory for its owner alone, so nobody else can put something in its place.
const name = "botcore-awman.lock"

// Lock takes the lock for the daemon behind the socket, and returns what gives
// it back. The system gives it back too when the process ends, however it
// ends. It fails if another runner holds it.
func Lock(socket string) (release func(), err error) {
	// The socket's own place, whatever link leads to it: two runners that
	// name the same daemon differently must meet at one lock.
	if real, err := filepath.EvalSymlinks(socket); err == nil {
		socket = real
	} else if dir, derr := filepath.EvalSymlinks(filepath.Dir(socket)); derr == nil {
		socket = filepath.Join(dir, filepath.Base(socket))
	}
	path := filepath.Join(filepath.Dir(socket), name)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, fmt.Errorf("opening the runner's lock beside awman's socket: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errors.New("another botcore-awman works beside this awman daemon; only one can, because each would stop the other's commands")
		}
		return nil, fmt.Errorf("taking the runner's lock beside awman's socket: %w", err)
	}
	return func() { f.Close() }, nil
}
