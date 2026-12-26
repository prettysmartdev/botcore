//go:build unix

package testkit

import (
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Addr is an address on this machine for a server that a test can stop and start
// again. See Reserve.
type Addr struct {
	mu    sync.Mutex
	hp    string // host and port
	known bool   // whether hp is where the server is; otherwise its port is 0
}

// String is what to give the server to listen on.
func (a *Addr) String() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.hp
}

// URL is where the server is. Before the first Await, only an address that is
// reserved has one.
func (a *Addr) URL() string { return "http://" + a.String() }

var listens = regexp.MustCompile(`\blisten=(127\.0\.0\.1:\d+)`)

// inUse is in the log of a server whose address somebody else has.
const inUse = "address already in use"

// Await waits until the server p says in its log that it serves, with the text
// serving, and returns an error if it ends or stays silent instead.
//
// A server has to say it itself. That somebody answers at the address isn't
// enough: it could be the botcore of another test, which takes the same calls and
// has another database.
func (a *Addr) Await(p *Process, serving string) error {
	// So long that only a server that hangs needs it.
	if !p.Await(serving, time.Minute) {
		return fmt.Errorf("the server at %s doesn't serve: %s", a, p.Said())
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.known {
		return nil
	}
	_, said, _ := strings.Cut(p.Said(), serving)
	m := listens.FindStringSubmatch(said)
	if m == nil {
		return fmt.Errorf("the server doesn't say where it listens: %s", p.Said())
	}
	a.hp, a.known = m[1], true
	return nil
}
