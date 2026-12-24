// Package fakes holds the two services the example agent talks to: a
// scripted model and a payment service that counts charges. They stand in
// for what lies outside botcore.
package fakes

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
)

// Server is both fake services on one handler.
type Server struct {
	mu      sync.Mutex
	charges map[string]int
	calls   int
}

// NewServer builds the fakes.
func NewServer() *Server { return &Server{charges: map[string]int{}} }

// Charges reports how many times an order was charged.
func (s *Server) Charges(order string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.charges[order]
}

// ModelCalls reports how many completions the model served.
func (s *Server) ModelCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// ServeHTTP serves POST /model, POST /charge and GET /charges?order=.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/model":
		var in struct{ Prompt string }
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		s.calls++
		s.mu.Unlock()
		// The script: the same prompt always gets the same reply.
		_ = json.NewEncoder(w).Encode(map[string]string{"text": "reply to: " + in.Prompt})
	case r.Method == http.MethodPost && r.URL.Path == "/charge":
		var in struct {
			Order  string
			Amount int
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Order == "" {
			http.Error(w, "bad charge", http.StatusBadRequest)
			return
		}
		// No idempotency key on purpose: a second call is a second charge,
		// so the tests can see one.
		s.mu.Lock()
		s.charges[in.Order]++
		n := s.charges[in.Order]
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{"charge_id": fmt.Sprintf("ch_%s_%d", in.Order, n)})
	case r.Method == http.MethodGet && r.URL.Path == "/charges":
		_ = json.NewEncoder(w).Encode(map[string]int{"count": s.Charges(r.URL.Query().Get("order"))})
	default:
		http.NotFound(w, r)
	}
}

// Client calls the fakes.
type Client struct {
	URL  string
	HTTP *http.Client
}

// Local returns a client of a Server in this process, without a port. The
// Server forgets its charges with the process.
func Local() *Client {
	return &Client{URL: "http://fakes", HTTP: &http.Client{Transport: local{NewServer()}}}
}

type local struct{ s *Server }

func (l local) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body == nil {
		r.Body = http.NoBody
	}
	w := httptest.NewRecorder()
	l.s.ServeHTTP(w, r)
	return w.Result(), nil
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.URL+path, body)
	if err != nil {
		return err
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	res, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(res.Body)
		return fmt.Errorf("%s %s: %s: %s", method, path, res.Status, bytes.TrimSpace(b))
	}
	return json.NewDecoder(res.Body).Decode(out)
}

// Complete asks the model.
func (c *Client) Complete(ctx context.Context, prompt string) (string, error) {
	var out struct{ Text string }
	err := c.do(ctx, http.MethodPost, "/model", map[string]string{"prompt": prompt}, &out)
	return out.Text, err
}

// Charge makes a payment and returns its id.
func (c *Client) Charge(ctx context.Context, order string, amount int) (string, error) {
	var out struct {
		ChargeID string `json:"charge_id"`
	}
	err := c.do(ctx, http.MethodPost, "/charge", map[string]any{"order": order, "amount": amount}, &out)
	return out.ChargeID, err
}

// Charged asks whether an order was charged.
func (c *Client) Charged(ctx context.Context, order string) (bool, error) {
	var out struct{ Count int }
	err := c.do(ctx, http.MethodGet, "/charges?order="+url.QueryEscape(order), nil, &out)
	return out.Count > 0, err
}
