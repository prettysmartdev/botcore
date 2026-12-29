//go:build unix && !linux

package main

// newKVM is never called here: awman's microVMs for the demo need Linux.
func newKVM(bin, self, awmanPath string, guest guestImages) world { panic("no microVMs here") }
