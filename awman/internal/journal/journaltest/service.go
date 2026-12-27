package journaltest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/prettysmartdev/botcore/awman/internal/journal"
)

// Service is a journal service that behaves like the example of aw's
// repository: any token starts a run, `<name>.2` carries on the conversation of
// `<name>.1`, and a run goes on under its token after the service was
// started again.
type Service struct {
	directory string
	server    *journal.Server

	mu   sync.Mutex
	runs map[string]*served
}

// served is a run that a request came for since the service started.
type served struct {
	file    *File
	attempt *journal.Attempt
}

// NewService serves the runs whose files are in directory.
func NewService(directory string, logger *slog.Logger) *Service {
	return &Service{directory: directory, server: journal.NewServer(logger), runs: map[string]*served{}}
}

// run is the run that token names.
func (s *Service) run(token string) (*served, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.runs[token]; r != nil {
		return r, nil
	}
	// The hash is a safe file name, and keeps the token off the disk.
	path := filepath.Join(s.directory, fmt.Sprintf("%x.jsonl", sha256.Sum256([]byte(token))))
	var before func() ([]json.RawMessage, error)
	if token, ok := carriesOn(token); ok {
		before = func() ([]json.RawMessage, error) { return s.conversation(token) }
	}
	file, err := OpenFile(path, before)
	if err != nil {
		return nil, err
	}
	attempt, err := s.server.Register(token, file)
	if err != nil {
		return nil, err
	}
	if err := file.Resume(attempt.Journal()); err != nil {
		attempt.End()
		return nil, err
	}
	s.runs[token] = &served{file, attempt}
	return s.runs[token], nil
}

// conversation is the whole one of the run that token names.
func (s *Service) conversation(token string) ([]json.RawMessage, error) {
	before, err := s.run(token)
	if err != nil {
		return nil, err
	}
	before.file.mu.Lock()
	defer before.file.mu.Unlock()
	messages, err := before.file.run.conversation()
	if err != nil {
		return nil, &journal.Refusal{Status: http.StatusConflict, Text: "the conversation of the run before this one cannot be read: " + err.Error()}
	}
	if messages == nil {
		return nil, &journal.Refusal{Status: http.StatusConflict, Text: "the run before this one has no model call, so there is no conversation to carry on"}
	}
	return messages, nil
}

// Request is the whole request of a model call, put together again.
func (s *Service) Request(token, key string) ([]byte, error) {
	r, err := s.run(token)
	if err != nil {
		return nil, err
	}
	r.file.mu.Lock()
	defer r.file.mu.Unlock()
	return r.file.run.request(key)
}

// ServeHTTP answers one request. All but `GET /requests/<key>` is package
// journal's work.
func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok && token != "" {
		_, err := s.run(token)
		if err != nil {
			refuse(w, err)
			return
		}
		if key, ok := strings.CutPrefix(r.URL.Path, "/requests/"); ok && r.Method == http.MethodGet {
			request, err := s.Request(token, key)
			if err != nil {
				refuse(w, err)
				return
			}
			respond(w, http.StatusOK, request)
			return
		}
	}
	s.server.ServeHTTP(w, r)
}

func refuse(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	var refusal *journal.Refusal
	if errors.As(err, &refusal) {
		status = refusal.Status
	}
	respond(w, status, []byte(quote(map[string]string{"error": err.Error()})))
}

func respond(w http.ResponseWriter, status int, answer []byte) {
	// Without it, a large answer is sent in chunks, which aw's tests don't read.
	w.Header().Set("Content-Length", strconv.Itoa(len(answer)))
	w.WriteHeader(status)
	_, _ = w.Write(answer)
}

// Serve answers requests until the listener is closed. It closes each
// connection after its answer, and takes requests without a Host, like the
// example. aw's tests send such.
func (s *Service) Serve(l net.Listener) error {
	server := journal.NewHTTP(s, nil)
	server.SetKeepAlivesEnabled(false)
	return server.Serve(hostless{l})
}

// carriesOn is the token of the run that comes before the one that token
// names, if there is one.
func carriesOn(token string) (string, bool) {
	at := strings.LastIndexByte(token, '.')
	if at < 0 {
		return "", false
	}
	number, err := strconv.ParseUint(token[at+1:], 10, 64)
	if err != nil || number <= 1 {
		return "", false
	}
	return fmt.Sprintf("%s.%d", token[:at], number-1), true
}

// hostless is a listener whose connections add a Host to a request that has
// none, since net/http refuses one without.
type hostless struct{ net.Listener }

func (l hostless) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &hostlessConn{Conn: c}, nil
}

type hostlessConn struct {
	net.Conn
	// head is what came until the first line is there, and then what of it was not
	// read yet.
	head []byte
	done bool
}

func (c *hostlessConn) Read(p []byte) (int, error) {
	for !c.done {
		end := bytes.Index(c.head, []byte("\r\n\r\n"))
		if end < 0 && len(c.head) < 16<<10 {
			part := make([]byte, 4<<10)
			n, err := c.Conn.Read(part)
			c.head = append(c.head, part[:n]...)
			if err != nil {
				return 0, err
			}
			continue
		}
		c.done = true
		if end >= 0 && !bytes.Contains(bytes.ToLower(c.head[:end]), []byte("\r\nhost:")) {
			line := bytes.Index(c.head, []byte("\r\n"))
			c.head = bytes.Join([][]byte{c.head[:line], c.head[line:]}, []byte("\r\nHost: journal"))
		}
	}
	if len(c.head) > 0 {
		n := copy(p, c.head)
		c.head = c.head[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}

// lines is a slog.Handler that writes the message of each record as a line and
// nothing else, as the example does on stderr.
type lines struct {
	slog.Handler
	write func(line string)
}

// Lines makes a logger that gives each message to write, without its time,
// level and attributes, but for that of an error.
func Lines(write func(line string)) *slog.Logger {
	return slog.New(lines{slog.DiscardHandler, write})
}

func (lines) Enabled(context.Context, slog.Level) bool { return true }

func (l lines) Handle(_ context.Context, r slog.Record) error {
	line := r.Message
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "error" {
			line += ": " + a.Value.String()
		}
		return true
	})
	l.write(line)
	return nil
}
