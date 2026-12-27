package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/journal"
)

// Host is the JournalHost of a runner: one server for all its turns, on the one
// address at which awman's sandboxes reach this machine.
type Host struct {
	port   int
	log    *slog.Logger
	server *journal.Server
	// maxLogged is maxLogged, or less in a test.
	maxLogged int

	mu      sync.Mutex
	address string // as awman gave it
	on      net.Addr
	http    *http.Server
	closed  bool
}

var _ JournalHost = (*Host)(nil)

// NewHost makes a host that will listen on a port. A logger of nil is the
// default one.
func NewHost(port int, log *slog.Logger) *Host {
	if log == nil {
		log = slog.Default()
	}
	return &Host{port: port, log: log, server: journal.NewServer(log), maxLogged: maxLogged}
}

// Listen has the host listen on an address that awman gives as host_access. If
// it did on another one, it stops that once the new one is open.
func (h *Host) Listen(address string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.listen(address)
}

func (h *Host) listen(address string) error {
	if h.closed {
		return http.ErrServerClosed
	}
	if h.http != nil && h.address == address {
		return nil
	}
	at, err := netip.ParseAddr(address)
	if err != nil {
		return errors.New("what awman gives as host_access is not an IP address")
	}
	l, err := journal.Listen(netip.AddrPortFrom(at, uint16(h.port)).String())
	if err != nil {
		return fmt.Errorf("the journal can't listen on %s, the address and port that awman's sandboxes are to reach it at (journal_port): %w",
			net.JoinHostPort(address, strconv.Itoa(h.port)), err)
	}
	if h.http != nil {
		h.log.Warn("awman gives its sandboxes another address of this machine now, and the journal has moved there", "address", l.Addr())
		go shut(h.http)
	}
	h.address, h.on, h.http = address, l.Addr(), journal.NewHTTP(h.server, h.log)
	go func(s *http.Server) {
		if err := s.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
			h.log.Error("the journal no longer listens", "error", err)
			h.mu.Lock()
			defer h.mu.Unlock()
			if h.http == s {
				h.http = nil // the next turn opens it again
			}
		}
	}(h.http)
	return nil
}

// shut lets a server finish what it is answering.
func shut(s *http.Server) {
	ctx, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	if s.Shutdown(ctx) != nil {
		_ = s.Close()
	}
}

// Addr is where the host listens, or nil.
func (h *Host) Addr() net.Addr {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.on
}

// Close stops listening for good.
func (h *Host) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	if h.http != nil {
		_ = h.http.Close()
	}
}

// errNoHost is all that the thread's readers are told of a listener that can't be
// opened. The address is in the runner's log.
var errNoHost = errors.New("the runner can't serve the journal at the address that awman gives for its sandboxes now; the runner's log says why")

// Begin implements JournalHost.
func (h *Host) Begin(ctx context.Context, token string, a Attempt) (func() string, error) {
	h.mu.Lock()
	err := h.listen(a.Address)
	h.mu.Unlock()
	if err != nil {
		h.log.Error("a turn is refused, because its agent could not reach the journal", "error", err)
		return nil, errNoHost
	}
	r := newRecord(a, token, h.log.With("thread", a.Thread.ID, "turn", a.Turn.ID()))
	r.maxLogged = h.maxLogged
	if a.Runtime.Snapshot != config.SnapshotTurn {
		if !a.session.snapshots {
			return nil, errors.New(`the thread's awman session was made without snapshots, and snapshot = "call" needs them: close the session in awman once its work is on the thread's branch`)
		}
		r.keep = newKeeper(r, a.session)
	}
	if err := r.begin(ctx); err != nil {
		return nil, err
	}
	if r.attempt, err = h.server.Register(token, r); err != nil {
		return nil, err
	}
	return r.end, nil
}

// end refuses the token, and waits until what the agent was given an answer for is
// stored, unless the turn is over or the journal broken. It returns the text of
// the last answer.
func (r *record) end() string {
	r.attempt.End()
	select {
	case <-r.attempt.Idle():
	case <-r.a.turn.Done():
	}
	if r.keep != nil {
		// What aw was told is taken gets stored, unless that has failed. And a
		// step on its way to botcore would set the thread's refs after a later one
		// has.
		r.keep.rest()
	}
	// Whatever is still under way changes nothing of the session any more.
	r.change(func() {
		if r.broken == nil {
			r.broken = errOver
		}
	})
	if r.keep != nil {
		r.keep.finish(r.a.session)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.last
}
