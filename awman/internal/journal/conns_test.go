package journal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

// from opens a connection from an address of this machine.
func from(t *testing.T, address, to string) net.Conn {
	t.Helper()
	d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(address)}, Timeout: 10 * time.Second}
	c, err := d.Dial("tcp", to)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	return c
}

// closed waits until the server has closed a connection without a word.
func closed(t *testing.T, about string, c net.Conn) {
	t.Helper()
	n, err := c.Read(make([]byte, 1))
	var timeout net.Error
	if n > 0 || err == nil || errors.As(err, &timeout) && timeout.Timeout() {
		t.Errorf("%s: got %d bytes and %v, want it closed", about, n, err)
	}
}

const getHistory = "GET /v1/history HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\n\r\n"

// history asks over a connection that stays open.
func history(t *testing.T, c net.Conn, token string) *http.Response {
	t.Helper()
	if _, err := fmt.Fprintf(c, getHistory, token); err != nil {
		t.Fatal(err)
	}
	answer, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, answer.Body); err != nil {
		t.Fatal(err)
	}
	return answer
}

func (l *limited) counts() (open, addresses int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.open, len(l.from)
}

func TestConnectionsHaveLimits(t *testing.T) {
	inner, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := limit(inner, 4, 3)
	s := NewServer(nil)
	register(t, s, token, newMemory())
	h := NewHTTP(s, nil)
	h.ReadHeaderTimeout, h.IdleTimeout = time.Second, time.Second
	go func() { _ = h.Serve(l) }()
	defer h.Close()
	to := l.Addr().String()

	// One that was used and rests, one that says nothing, and one that stops within
	// its head.
	used := from(t, "127.0.0.1", to)
	if answer := history(t, used, token); answer.StatusCode != 200 || answer.Close {
		t.Errorf("got %d, and that the connection closes: %v", answer.StatusCode, answer.Close)
	}
	silent, slow := from(t, "127.0.0.1", to), from(t, "127.0.0.1", to)
	if _, err := io.WriteString(slow, "GET /v1/history HTTP/1.1\r\nHost:"); err != nil {
		t.Fatal(err)
	}
	// One over a limit gets no answer, also to a good request.
	over := func(about, address string) {
		t.Helper()
		c := from(t, address, to)
		_, _ = fmt.Fprintf(c, getHistory, token) // it can be closed already
		closed(t, about, c)
	}
	over("a fourth of one address", "127.0.0.1")
	// Another address has the last place.
	if answer := history(t, from(t, "127.0.0.2", to), token); answer.StatusCode != 200 {
		t.Errorf("another address: %d", answer.StatusCode)
	}
	over("a fifth of all", "127.0.0.3")

	// Each goes when its time is up, and then there is room again.
	closed(t, "one that rests", used)
	closed(t, "one that says nothing", silent)
	_, _ = io.Copy(io.Discard, slow) // net/http can say why
	for open, _ := l.counts(); open > 0; open, _ = l.counts() {
		time.Sleep(time.Millisecond)
	}
	if _, addresses := l.counts(); addresses != 0 {
		t.Errorf("%d addresses are still noted", addresses)
	}
	if answer := history(t, from(t, "127.0.0.1", to), token); answer.StatusCode != 200 {
		t.Errorf("after they are gone: %d", answer.StatusCode)
	}
}

// Nobody keeps a connection without a token.
func TestARefusedTokenEndsTheConnection(t *testing.T) {
	_, url, _ := server(t)
	c := from(t, "127.0.0.1", url[len("http://"):])
	if answer := history(t, c, "unknown"); answer.StatusCode != 401 || !answer.Close {
		t.Errorf("got %d, and that the connection closes: %v", answer.StatusCode, answer.Close)
	}
	closed(t, "the connection", c)
}

func TestTheServersOwnLimits(t *testing.T) {
	l, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if l, ok := l.(*limited); !ok || l.all != maxConns || l.each != maxConnsEach {
		t.Errorf("the listener is %+v", l)
	}
	if h := NewHTTP(nil, nil); h.ReadHeaderTimeout > 10*time.Second || h.IdleTimeout > 30*time.Second {
		t.Errorf("a connection may be silent for %v and rest for %v", h.ReadHeaderTimeout, h.IdleTimeout)
	}
}
