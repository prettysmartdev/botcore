package wire

import (
	"context"
	"net"
	"net/http"
	"time"
)

// inMemory returns a client whose requests go to h over net.Pipe, whatever
// their URL. Both ends are net/http, so streams, cancellation and broken
// connections behave as they do over a network. Nothing has to be closed: a
// connection ends with its request's context, or when it is idle.
//
// An embedded botcore has a handler of its own for callers in its process, which
// need no token. A method hands it out, because over a connection nobody can
// call one.
func inMemory(h http.Handler) *http.Client {
	if l, ok := h.(interface{ InMemory() http.Handler }); ok {
		h = l.InMemory()
	}
	srv := &http.Server{Handler: h}
	return &http.Client{Transport: &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			near, far := net.Pipe()
			// Serve starts a goroutine for the one connection and returns.
			_ = srv.Serve(&oneConn{conn: far})
			return near, nil
		},
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     time.Minute,
	}}
}

// oneConn is a listener that accepts one connection.
type oneConn struct {
	conn  net.Conn
	taken bool
}

func (l *oneConn) Accept() (net.Conn, error) {
	if l.taken {
		return nil, net.ErrClosed
	}
	l.taken = true
	return l.conn, nil
}

func (l *oneConn) Close() error   { return nil }
func (l *oneConn) Addr() net.Addr { return l.conn.LocalAddr() }
