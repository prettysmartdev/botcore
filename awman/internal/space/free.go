//go:build linux || darwin

package space

import "syscall"

// Free is how many bytes a program without special rights can still write to the file
// system that path is in.
func Free(path string) (uint64, error) {
	var s syscall.Statfs_t
	for {
		switch err := syscall.Statfs(path, &s); err {
		case nil:
			return s.Bavail * uint64(s.Bsize), nil
		case syscall.EINTR:
		default:
			return 0, err
		}
	}
}
