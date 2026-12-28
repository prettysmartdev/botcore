//go:build !linux && !darwin

package space

import "errors"

// Free fails: awman has no daemon on this system.
func Free(string) (uint64, error) {
	return 0, errors.New("botcore-awman can tell this only on Linux and macOS")
}
