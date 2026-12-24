// Package client is what an app or service uses to talk to botcore: create
// threads, send them input, answer their questions, cancel, delete and read
// their events.
//
// Errors that botcore reports match the values in core, such as
// core.ErrNotFound.
package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// Config says which botcore to talk to, and as whom.
type Config struct {
	// URL is botcore's base URL, such as "http://localhost:8080".
	URL string
	// Token is a client token.
	Token string
	// HTTPClient is optional.
	HTTPClient *http.Client
}

// Client makes calls to botcore. It is safe for concurrent use.
//
// After a connection error, a call is tried again for a few seconds if
// repeating it does no harm. Create, Submit without a key, Answer and Delete are
// tried once: if one of them returns a connection error, botcore may or may not
// have handled it.
type Client struct{ conn *wire.Conn }

// New returns a Client. It doesn't connect until the first call.
func New(cfg Config) *Client {
	return &Client{conn: wire.New(wire.Options{URL: cfg.URL, Token: cfg.Token, HTTPClient: cfg.HTTPClient})}
}

// NewThread describes a thread to create.
type NewThread struct {
	// Scope is the thread's path of tenancy tiers. The first is the tenant.
	Scope  core.Scope
	Labels map[string]string
	// Runtime names the runtime that runs the thread. Set this or Bot.
	Runtime string
	// Bot names the bot the thread belongs to, which says what its runtime is.
	Bot string
}

// Create makes a thread and returns its id.
func (c *Client) Create(ctx context.Context, n NewThread) (core.ThreadID, error) {
	return c.conn.CreateThread(ctx, wire.NewThread(n))
}

// Input is the input for one turn.
type Input struct {
	// Text is short for one message from the user. If Messages is set too, it
	// comes after them.
	Text     string
	Messages []core.Message
	// Key makes the submit safe to repeat: a second one with the same key
	// adds nothing and returns the first one's turn.
	Key string
}

// Submitted is a turn in the queue.
type Submitted struct {
	Turn core.TurnID
	// Created is false if the key had been used, so nothing was added. That
	// can have been this same call, if its first try got through and the
	// connection broke before the answer.
	Created bool
}

// Submit queues a turn for a thread and doesn't wait for it to run.
func (c *Client) Submit(ctx context.Context, th core.ThreadID, in Input) (Submitted, error) {
	messages := in.Messages
	if in.Text != "" {
		messages = append(messages[:len(messages):len(messages)], core.Message{Role: "user", Text: in.Text})
	}
	turn, created, err := c.conn.Submit(ctx, th, messages, in.Key)
	return Submitted{Turn: turn, Created: created}, err
}

// Answer answers a question that a turn asked. key is the one in the "question"
// event, and answer is sent as JSON. accepted is false if the question already
// had an answer. The first one stands.
func (c *Client) Answer(ctx context.Context, th core.ThreadID, turn core.TurnID, key string, answer any) (accepted bool, err error) {
	raw, err := json.Marshal(answer)
	if err != nil {
		return false, fmt.Errorf("encoding the answer: %w", err)
	}
	return c.conn.Answer(ctx, th, turn, key, raw)
}

// CancelTurn cancels one turn.
func (c *Client) CancelTurn(ctx context.Context, turn core.TurnID) error {
	return c.conn.CancelTurn(ctx, turn)
}

// CancelThread cancels every unfinished turn of a thread.
func (c *Client) CancelThread(ctx context.Context, th core.ThreadID) error {
	return c.conn.CancelThread(ctx, th)
}

// CancelTree cancels every unfinished turn of a thread and of all threads below
// it.
func (c *Client) CancelTree(ctx context.Context, root core.ThreadID) error {
	return c.conn.CancelTree(ctx, root)
}

// Delete deletes a thread with its log. It returns core.ErrHasChildren if the
// thread has children; use DeleteTree for those.
func (c *Client) Delete(ctx context.Context, th core.ThreadID) error {
	return c.conn.Delete(ctx, th, false)
}

// DeleteTree deletes a thread and every thread below it.
func (c *Client) DeleteTree(ctx context.Context, th core.ThreadID) error {
	return c.conn.Delete(ctx, th, true)
}

// Page is part of a thread's log.
type Page struct {
	Events []core.Event
	// LastSeq is where the log ended when the page was read. There is more to
	// read if the last event's Seq is below it.
	LastSeq int64
}

// Events reads up to limit events that come after the given number. Use 0 for
// after to read from the start, and 0 for limit to get botcore's default.
func (c *Client) Events(ctx context.Context, th core.ThreadID, after int64, limit int) (Page, error) {
	events, last, err := c.conn.ListEvents(ctx, th, after, limit)
	return Page{Events: events, LastSeq: last}, err
}
