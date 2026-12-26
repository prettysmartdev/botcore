//go:build !unix

package single

import "errors"

// Lock fails: awman has no daemon on this system.
func Lock(string) (func(), error) {
	return nil, errors.New("botcore-awman runs where awman's daemon does, on Linux and macOS")
}
