package testkit

import (
	"fmt"
	"os"
	"syscall"
	"testing"
)

// Reserve returns an address on this machine that is the test's until it ends.
//
// A server that starts again has to come back at the same address, and a port that
// is only free can go to somebody else meanwhile. So the test keeps a socket that
// is bound to it and never listens. SO_REUSEADDR on both sides lets a server listen
// beside it, and Go and Node set that for theirs. While no server listens, a
// connection is refused. The system gives the port to nobody who asks for a free
// one, for a server or for an outgoing connection.
func Reserve(t testing.TB) *Addr {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(os.NewSyscallError("socket", err))
	}
	t.Cleanup(func() { _ = syscall.Close(fd) })
	if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
		t.Fatal(os.NewSyscallError("setsockopt", err))
	}
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(os.NewSyscallError("bind", err))
	}
	at, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatal(os.NewSyscallError("getsockname", err))
	}
	return &Addr{hp: fmt.Sprintf("127.0.0.1:%d", at.(*syscall.SockaddrInet4).Port), known: true}
}
