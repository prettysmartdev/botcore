package command

import (
	"errors"
	"fmt"
	"syscall"
)

// ErrPortTaken: another program listens on the address.
var ErrPortTaken = errors.New("another program has the port")

// CantListen is the error for an address that an instance can't listen on.
func CantListen(addr string, err error) error {
	err = fmt.Errorf("can't listen on %s: %w", addr, err)
	if !portTaken(err) {
		return err
	}
	return takenPort{fmt.Errorf("%w; stop the program that has the port, or give botcore another address with --listen or BOTCORE_LISTEN", err)}
}

func portTaken(err error) bool { return errors.Is(err, syscall.EADDRINUSE) }

type takenPort struct{ error }

func (e takenPort) Unwrap() []error { return []error{e.error, ErrPortTaken} }
