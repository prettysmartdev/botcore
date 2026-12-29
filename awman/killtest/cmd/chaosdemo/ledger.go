//go:build unix

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// record is one request that the ledger got.
type record struct {
	// Seq counts from 1, in the order in which they arrived.
	Seq  int    `json:"seq"`
	Kind string `json:"kind"`
	ID   string `json:"id"`
	// Command and Attempt are awman's, if the stand-in's agent sent them, and
	// PID is that agent's process group.
	Command string    `json:"command,omitempty"`
	Attempt string    `json:"attempt,omitempty"`
	PID     int       `json:"pid,omitempty"`
	At      time.Time `json:"at"`
}

// The kinds of requests. An action is what the demo is about. The others are
// what the stand-ins of awman/killtest tell besides: that a clone was made,
// that an agent has started, and how far it has come.
var kinds = []string{"act", "start", "mark", "clone", "asked"}

// longestHold is how long the ledger keeps an answer back at most. Nobody is
// left waiting if the demo is gone.
const longestHold = 10 * time.Minute

// ledger is the world outside of the sandboxes. It writes down each request
// before it answers, and never changes or forgets one: there is no request that
// does. The demo can only ask it to keep the answers to some actions back for a
// while, so that a kill finds a call that has arrived and doesn't know it.
type ledger struct {
	mu      sync.Mutex
	records []record
	held    map[string]bool
	// changed is closed and made again when a record is added or the held
	// actions are let go.
	changed chan struct{}
}

func newLedger() *ledger {
	return &ledger{held: map[string]bool{}, changed: make(chan struct{})}
}

func (l *ledger) notify() {
	close(l.changed)
	l.changed = make(chan struct{})
}

func (l *ledger) handler() http.Handler {
	mux := http.NewServeMux()
	for _, kind := range kinds {
		mux.HandleFunc("POST /"+kind, func(w http.ResponseWriter, r *http.Request) { l.arrive(w, r, kind) })
	}
	mux.HandleFunc("POST /v1/chat/completions", answer)
	mux.HandleFunc("GET /records", l.list)
	mux.HandleFunc("POST /hold", func(_ http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, id := range r.URL.Query()["id"] {
			l.held[id] = true
		}
	})
	mux.HandleFunc("POST /release", func(http.ResponseWriter, *http.Request) {
		l.mu.Lock()
		defer l.mu.Unlock()
		clear(l.held)
		l.notify()
	})
	return mux
}

// arrive writes a request down and then answers it. The answer to an action
// that is held comes when the demo lets go.
func (l *ledger) arrive(w http.ResponseWriter, r *http.Request, kind string) {
	now := time.Now()
	id := r.FormValue("id")
	pid, _ := strconv.Atoi(r.FormValue("pid"))
	l.mu.Lock()
	l.records = append(l.records, record{Seq: len(l.records) + 1, Kind: kind, ID: id,
		Command: r.FormValue("command"), Attempt: r.FormValue("attempt"), PID: pid, At: now})
	l.notify()
	longest := time.After(longestHold)
	for kind == "act" && l.held[id] {
		changed := l.changed
		l.mu.Unlock()
		select {
		case <-changed:
		case <-r.Context().Done(): // whoever asked is gone
			return
		case <-longest:
			fmt.Fprintln(w, "ok")
			return
		}
		l.mu.Lock()
	}
	l.mu.Unlock()
	fmt.Fprintln(w, "ok")
}

// list answers with the records after a place. If there is none yet, it waits
// for one for as many milliseconds as it is told.
func (l *ledger) list(w http.ResponseWriter, r *http.Request) {
	after, _ := strconv.Atoi(r.URL.Query().Get("after"))
	ms, _ := strconv.Atoi(r.URL.Query().Get("wait"))
	end := time.After(time.Duration(min(ms, 30000)) * time.Millisecond)
	l.mu.Lock()
	for len(l.records) <= after {
		changed := l.changed
		l.mu.Unlock()
		select {
		case <-changed:
		case <-end:
			_ = json.NewEncoder(w).Encode([]record{})
			return
		case <-r.Context().Done():
			return
		}
		l.mu.Lock()
	}
	out := append([]record{}, l.records[min(max(after, 0), len(l.records)):]...)
	l.mu.Unlock()
	_ = json.NewEncoder(w).Encode(out)
}

// serveLedger is the ledger as a process of its own: chaosdemo ledger -listen ADDRESS.
func serveLedger(args []string) error {
	flags := flag.NewFlagSet("ledger", flag.ContinueOnError)
	listen := flags.String("listen", "127.0.0.1:0", "the address to listen on")
	lifeline := flags.Bool("lifeline", false, "end when standard input does")
	if err := flags.Parse(args); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	fmt.Println("the ledger listens on", ln.Addr())
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	srv := &http.Server{Handler: newLedger().handler()}
	if *lifeline {
		// The demo holds the other end, so the ledger goes with it, however it ends.
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			stop()
		}()
	}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// book asks a ledger.
type book struct {
	url string
	c   *http.Client
}

func newBook(url string) *book {
	return &book{url: strings.TrimSuffix(url, "/"), c: &http.Client{Timeout: 40 * time.Second}}
}

// after reads the records after a place, and waits a moment if there is none.
func (b *book) after(ctx context.Context, n int, wait time.Duration) ([]record, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/records?after=%d&wait=%d", b.url, n, wait.Milliseconds()), nil)
	if err != nil {
		return nil, err
	}
	res, err := b.c.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the ledger answered %s", res.Status)
	}
	var out []record
	return out, json.NewDecoder(res.Body).Decode(&out)
}

func (b *book) post(ctx context.Context, path string, ids ...string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.url+path+"?"+url.Values{"id": ids}.Encode(), nil)
	if err != nil {
		return err
	}
	res, err := b.c.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("the ledger answered %s to %s", res.Status, path)
	}
	return nil
}

// hold has the ledger keep the answers to these actions back, once they have
// arrived, until release.
func (b *book) hold(ctx context.Context, ids ...string) error { return b.post(ctx, "/hold", ids...) }

func (b *book) release(ctx context.Context) error { return b.post(ctx, "/release") }
