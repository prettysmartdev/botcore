package command

import (
	"errors"

	"golang.org/x/sys/windows"
)

// portTaken knows two errors. Windows gives the second one for a port that it
// keeps for others, such as Hyper-V, and for one that somebody has for himself.
func portTaken(err error) bool {
	return errors.Is(err, windows.WSAEADDRINUSE) || errors.Is(err, windows.WSAEACCES)
}
