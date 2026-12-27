package fakeaw

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// service sends the requests, as aw's hook does.
type service struct {
	url, token string
	timeout    time.Duration
	http       *http.Client
}

func newService(o Options) *service {
	s := &service{url: strings.TrimRight(o.URL, "/"), token: o.Token, timeout: o.Timeout}
	if s.timeout <= 0 {
		s.timeout = 30 * time.Second
	}
	// The address is one of this machine, whatever proxy the environment names,
	// and a redirect is not followed.
	s.http = &http.Client{
		Transport:     &http.Transport{MaxIdleConnsPerHost: 8, IdleConnTimeout: 10 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return s
}

// Refusal is an answer of the service that isn't a success. Text is what it
// said, if anything.
type Refusal struct {
	Status int
	Text   string
}

func (r *Refusal) Error() string {
	if r.Text == "" {
		return fmt.Sprintf("it answered HTTP %d", r.Status)
	}
	return fmt.Sprintf("it answered HTTP %d: %s", r.Status, r.Text)
}

func (s *service) send(ctx context.Context, method, path string, body []byte, limit time.Duration) ([]byte, error) {
	limited, done := context.WithTimeout(ctx, limit)
	defer done()
	req, err := http.NewRequestWithContext(limited, method, s.url+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	if s.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.token)
	}
	res, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	answer, err := io.ReadAll(res.Body)
	if res.StatusCode < 200 || res.StatusCode > 299 {
		var said struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(answer, &said) != nil {
			said.Error = ""
		}
		if s.token != "" {
			said.Error = strings.ReplaceAll(said.Error, s.token, "[redacted]")
		}
		return nil, &Refusal{Status: res.StatusCode, Text: strings.TrimSpace(said.Error)}
	}
	return answer, err
}

// begin asks whether a call may run. It is never sent again.
func (s *service) begin(ctx context.Context, body []byte) (doing, error) {
	answer, err := s.send(ctx, "POST", "/v1/calls/begin", body, s.timeout)
	if err != nil {
		return doing{}, err
	}
	return readDoing(answer)
}

func (s *service) history(ctx context.Context) ([]sent, error) {
	answer, err := s.send(ctx, "GET", "/v1/history", nil, s.timeout)
	if err != nil {
		return nil, err
	}
	return readHistory(answer)
}

// The waits between two tries of an end, and how many tries that hang the
// timeout has room for.
const (
	firstWait   = 50 * time.Millisecond
	longestWait = time.Second
	hanging     = 3
)

// end stores an output. It sends the same body until the service has taken it,
// has refused it or the token for good, or the timeout is over.
func (s *service) end(ctx context.Context, body []byte) error {
	over := time.Now().Add(s.timeout)
	last := fmt.Errorf("it did not answer within %d ms", s.timeout.Milliseconds())
	for wait := firstWait; ; wait = min(2*wait, longestWait) {
		left := time.Until(over)
		if left <= 0 {
			return last
		}
		_, err := s.send(ctx, "POST", "/v1/calls/end", body, min(left, s.timeout/hanging))
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var refused *Refusal
		switch {
		case err == nil:
			return nil
		case errors.As(err, &refused) && (refused.Status == http.StatusConflict || refused.Status == http.StatusUnauthorized):
			return err
		case !errors.Is(err, context.DeadlineExceeded):
			last = err // the answer to an earlier try says more
		}
		select {
		case <-time.After(max(0, min(wait, time.Until(over)))):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
