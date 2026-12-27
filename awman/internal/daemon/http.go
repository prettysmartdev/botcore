package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// maxBody is the most of an answer that is read into memory. The event
	// stream has its own limit, maxFrame.
	maxBody = 16 << 20
	// maxErrorText cuts what awman says about a refusal.
	maxErrorText = 4 << 10
	// callLimit is how long a call may take from start to end, and headerLimit
	// how long awman may take to begin an answer. They only matter if the
	// daemon hangs. A caller that wants less gives its context a deadline.
	callLimit   = time.Minute
	headerLimit = 30 * time.Second
)

// newHTTP makes the HTTP client for a socket. The socket is looked up for every
// new connection, because a daemon that starts again may use another one. header
// is how long awman may take to begin an answer, or 0 for no limit.
func newHTTP(socket func() (string, error), header time.Duration) *http.Client {
	var d net.Dialer
	return &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				path, err := socket()
				if err != nil {
					return nil, err
				}
				return d.DialContext(ctx, "unix", path)
			},
			DisableCompression:    true,
			MaxIdleConnsPerHost:   16,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: header,
		},
		// awman redirects nothing.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// request is one call to the daemon.
type request struct {
	method string
	// path is below /v1, with its parts escaped.
	path   string
	query  url.Values
	header http.Header
	// body is sent as JSON, unless it is nil.
	body any
	// secrets are in the body, and must not be in an error. awman may repeat the
	// request in what it says.
	secrets map[string]Secret
	// wait is how much longer than usual the call may take, because awman was
	// asked to wait before it answers.
	wait time.Duration
}

// repeatable is the header of a request that net/http may send again if a
// connection that it kept was closed. The empty value has that meaning to
// net/http, which doesn't send the header.
func repeatable() http.Header { return http.Header{"X-Idempotency-Key": {}} }

// send makes the call and returns the answer if it is a 2xx. Any other answer
// is an *Error.
func (c *Client) send(ctx context.Context, r request) (*http.Response, error) {
	var body io.Reader
	if r.body != nil {
		data, err := json.Marshal(r.body)
		if err != nil {
			return nil, fmt.Errorf("encoding a request to awman: %w", err)
		}
		body = bytes.NewReader(data)
	}
	u := "http://awman/v1" + r.path
	if len(r.query) > 0 {
		u += "?" + r.query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, r.method, u, body)
	if err != nil {
		return nil, fmt.Errorf("asking awman: %w", bare(err))
	}
	if r.header != nil {
		req.Header = r.header
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	via := c.http
	if r.wait > 0 {
		via = c.slow
	}
	res, err := via.Do(req)
	if err != nil && ctx.Err() != nil {
		return nil, fmt.Errorf("asking awman: %w", ctx.Err())
	}
	if err != nil {
		return nil, fmt.Errorf("asking awman: %w", bare(err))
	}
	if res.StatusCode/100 != 2 {
		defer res.Body.Close()
		return nil, refusal(res, r.secrets)
	}
	return res, nil
}

// call makes a call and decodes its answer into out, unless out is nil. It
// returns the status of the answer.
func (c *Client) call(ctx context.Context, r request, out any) (int, error) {
	limited, cancel := context.WithTimeoutCause(ctx, c.limit+r.wait, errors.New("awman did not answer in time"))
	defer cancel()
	res, err := c.send(limited, r)
	if err != nil {
		if ctx.Err() == nil && limited.Err() != nil {
			return 0, context.Cause(limited)
		}
		return 0, err
	}
	defer res.Body.Close()
	// Read to the end even if nobody wants it, so that the connection can be
	// used again.
	data, err := io.ReadAll(io.LimitReader(res.Body, maxBody+1))
	switch {
	case err != nil && ctx.Err() == nil && limited.Err() != nil:
		return 0, context.Cause(limited)
	case err != nil && ctx.Err() != nil:
		return 0, fmt.Errorf("reading awman's answer: %w", ctx.Err())
	case err != nil:
		return 0, fmt.Errorf("reading awman's answer: %w", err)
	case len(data) > maxBody:
		return 0, fmt.Errorf("awman's answer is longer than %d bytes", maxBody)
	case out == nil:
		return res.StatusCode, nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return 0, fmt.Errorf("reading awman's answer: %w", err)
	}
	return res.StatusCode, nil
}

// refusal reads an answer that isn't a 2xx. The secrets are taken out of its text,
// and before that is cut, since a piece of one is harder to find. The code stays
// as it is: it is a word of awman's own, and the runner goes by it.
func refusal(res *http.Response, secrets map[string]Secret) error {
	e := &Error{HTTP: res.StatusCode}
	var body struct {
		Error string `json:"error"`
		Code  string `json:"code"`
		// It has another form for each code, so it is read by itself.
		Details json.RawMessage `json:"details"`
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxBody))
	if err == nil && json.Unmarshal(data, &body) == nil {
		for _, value := range secrets {
			body.Error = Hide(body.Error, string(value), hidden)
		}
		e.Code, e.Message = body.Code, cut(body.Error, maxErrorText)
		var missed struct{ Path, Reason string }
		if body.Code == SnapshotIncomplete && json.Unmarshal(body.Details, &missed) == nil {
			e.Path, e.Reason = cut(missed.Path, maxErrorText), missed.Reason
		}
	}
	if e.Message == "" {
		e.Message = strings.ToLower(http.StatusText(res.StatusCode))
	}
	if e.Message == "" {
		e.Message = fmt.Sprintf("http status %d", res.StatusCode)
	}
	return e
}

// bare drops the address of the request from an error, because the address
// holds labels and ids.
func bare(err error) error {
	var u *url.Error
	if errors.As(err, &u) {
		return u.Err
	}
	return err
}

// cut shortens a text to at most n bytes, between two characters.
func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
