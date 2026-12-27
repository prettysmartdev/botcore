package daemontest

import (
	"errors"
	"fmt"
	"sync"
)

// host is what the stand-in needs of whatever it runs in: a test, or a program.
type host interface {
	Error(args ...any)
	Errorf(format string, args ...any)
	Cleanup(fn func())
}

// program is the host of a stand-in that no test holds.
type program struct {
	report func(error)

	mu       sync.Mutex
	cleanups []func()
}

func (p *program) Error(args ...any)                 { p.report(errors.New(fmt.Sprint(args...))) }
func (p *program) Errorf(format string, args ...any) { p.report(fmt.Errorf(format, args...)) }

func (p *program) Cleanup(fn func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cleanups = append(p.cleanups, fn)
}

// New starts a stand-in in a program of its own. It keeps its socket in dir,
// whose path has to be short: the system allows about 100 bytes for a socket's.
// What goes wrong later is reported to the function. set is called before
// the socket is there, so that no request can come before the agent is set.
//
// stop ends the daemon and every sandbox. It leaves dir as it is.
func New(dir string, report func(error), set func(d *Daemon)) (d *Daemon, stop func()) {
	p := &program{report: report}
	d = newDaemon(p, dir)
	set(d)
	d.Restart()
	return d, func() {
		d.close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, fn := range p.cleanups {
			fn()
		}
		p.cleanups = nil
	}
}
