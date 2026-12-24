package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// takeOrders is the app: each line of in is an order, and becomes a turn. It
// returns when in ends.
func takeOrders(ctx context.Context, c *client.Client, in io.Reader, out io.Writer) {
	lines := bufio.NewScanner(in)
	ask := func(prompt string) (string, bool) {
		fmt.Fprint(out, prompt)
		ok := lines.Scan()
		return strings.TrimSpace(lines.Text()), ok
	}
	fmt.Fprintln(out, `Name an order to place, such as "order-1", or go on with an earlier one with "follow THREAD".`)
	for {
		line, ok := ask("> ")
		if !ok {
			return
		}
		if line == "" {
			continue
		}
		var thread core.ThreadID
		var err error
		if id, found := strings.CutPrefix(line, "follow "); found {
			thread = core.ThreadID(strings.TrimSpace(id))
		} else {
			thread, err = place(ctx, c, line)
		}
		if err == nil {
			fmt.Fprintln(out, "thread", thread)
			err = follow(ctx, c, thread, out, ask)
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			fmt.Fprintln(out, "That didn't work:", err)
		}
	}
}

// place starts a thread with one turn.
func place(ctx context.Context, c *client.Client, order string) (core.ThreadID, error) {
	th, err := c.Create(ctx, client.NewThread{Scope: core.Scope{"acme", "orders"}, Runtime: "order"})
	if err == nil {
		_, err = c.Submit(ctx, th, client.Input{Text: order, Key: order})
	}
	return th, err
}

// follow prints a thread's log until its turn has ended, and asks for the
// approval if the turn waits for one.
func follow(ctx context.Context, c *client.Client, th core.ThreadID, out io.Writer, ask func(string) (string, bool)) error {
	var question core.TurnID // the turn that waits for an answer
	for after := int64(0); ; {
		page, err := c.Events(ctx, th, after, 0)
		if err != nil {
			return err
		}
		for _, ev := range page.Events {
			after = ev.Seq
			fmt.Fprintf(out, "%4d  %-14s %s\n", ev.Seq, ev.Type, ev.Data)
			switch ev.Type {
			case "question":
				question = ev.Turn
			case "answer":
				question = ""
			case "turn.ended":
				return nil
			}
		}
		if question != "" && after >= page.LastSeq {
			reply, _ := ask("Approve? [y/N] ")
			if _, err := c.Answer(ctx, th, question, "approve", map[string]bool{"approve": reply == "y"}); err != nil {
				return err
			}
			question = ""
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}
