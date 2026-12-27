//go:build unix

package killtest

import (
	"io"
	"net"
	"sync"
	"testing"
)

// proxy is the network between a runner and botcore.
type proxy struct {
	l  net.Listener
	to string

	mu    sync.Mutex
	state network
	conns []net.Conn
}

type network int

const (
	works network = iota
	// refused breaks every connection, and each new one at once.
	refused
	// silent keeps the connections and carries nothing. Nobody is told.
	silent
)

func newProxy(t *testing.T, to string) *proxy {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{l: l, to: to}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	t.Cleanup(func() {
		l.Close()
		p.set(refused)
	})
	return p
}

func (p *proxy) url() string { return "http://" + p.l.Addr().String() }

func (p *proxy) is() network {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}

// set changes the network. When it works again, what it carried before is broken:
// bytes are missing from it.
func (p *proxy) set(n network) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = n
	if n != silent {
		for _, c := range p.conns {
			c.Close()
		}
		p.conns = nil
	}
}

// keep takes on a connection, unless the network refuses it.
func (p *proxy) keep(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == refused {
		c.Close()
		return false
	}
	p.conns = append(p.conns, c)
	return true
}

func (p *proxy) serve(in net.Conn) {
	if !p.keep(in) || p.is() == silent {
		return
	}
	out, err := net.Dial("tcp", p.to)
	if err != nil {
		in.Close()
		return
	}
	if !p.keep(out) {
		in.Close()
		return
	}
	go p.carry(in, out)
	p.carry(out, in)
}

func (p *proxy) carry(from, to net.Conn) {
	buf := make([]byte, 32<<10)
	for {
		n, err := from.Read(buf)
		if p.is() == silent {
			// It is still open, and set closes it.
			_, _ = io.Copy(io.Discard, from)
			return
		}
		if _, werr := to.Write(buf[:n]); err != nil || werr != nil {
			from.Close()
			to.Close()
			return
		}
	}
}
