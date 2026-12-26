//go:build unix && !linux

package testkit

import "testing"

// Reserve returns an address on this machine. Only Linux lets a server listen
// beside a socket that keeps the port. Here the first server chooses the port, its
// log says which, and one that starts again tries for a while to get it back.
func Reserve(testing.TB) *Addr { return &Addr{hp: "127.0.0.1:0"} }
