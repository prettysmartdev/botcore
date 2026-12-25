//go:build !linux

package sqlite

// fileID can't tell one file from another here.
func fileID(string) string { return "" }
