// Command hostkit is what the suite in e2e/agenthosts runs in the cluster besides botcore
// and the agent hosts themselves.
//
//	hostkit control                    submits turns, reads their logs, and keeps the ledger
//	hostkit ask PATH                   gives the control pod an order, with the body on stdin
//	hostkit git REPOSITORY...          a Git server over HTTP that anybody may push to
//	hostkit commands                   lists the commands of the awman beside the runner
//	hostkit probe ADDRESS...           says which addresses take a connection
//	hostkit resolve NAME               says whether a name has an address
//	hostkit fetch URL...               says which URLs give an answer over HTTP
//
// Under the name "awman" it is the stand-in for awman, see standin.go.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// port is where the control pod listens, and otherPort is open there for nothing but the
// test that nobody gets there.
const port, otherPort = 9000, 9001

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	if filepath.Base(os.Args[0]) == "awman" {
		err = awman(ctx, os.Args[1:])
	} else {
		err = run(ctx, os.Args[1:])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, filepath.Base(os.Args[0])+":", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	what := strings.Join(args[:min(1, len(args))], "")
	switch {
	case what == "control":
		return control(ctx)
	case what == "ask" && len(args) == 2:
		return ask(ctx, args[1])
	case what == "git":
		return git(ctx, args[1:])
	case what == "commands":
		return commands(ctx)
	case what == "probe":
		probe(ctx, args[1:])
		return nil
	case what == "fetch":
		fetch(ctx, args[1:])
		return nil
	case what == "resolve" && len(args) == 2:
		_, err := net.DefaultResolver.LookupHost(ctx, args[1])
		return err
	}
	return fmt.Errorf("unknown command %q", args)
}

// listen serves until ctx is over.
func listen(ctx context.Context, port int, h http.Handler) error {
	srv := &http.Server{Addr: fmt.Sprintf(":%d", port), Handler: h}
	defer context.AfterFunc(ctx, func() { srv.Close() })()
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// ask sends stdin to the control server of this pod and prints the answer.
func ask(ctx context.Context, path string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/ask/%s", port, path), os.Stdin)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		said, _ := io.ReadAll(res.Body)
		return fmt.Errorf("%s: %s", res.Status, said)
	}
	_, err = io.Copy(os.Stdout, res.Body)
	return err
}

// commands prints all commands that awman knows, as JSON. It asks as the runner does: from
// its container, over the socket and nothing else.
func commands(ctx context.Context) error {
	c := http.Client{Timeout: 20 * time.Second, Transport: over("/run/awman/api.sock")}
	all := []json.RawMessage{}
	for next := ""; ; {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://awman/v1/worker/commands?limit=500"+next, nil)
		if err != nil {
			return err
		}
		res, err := c.Do(req)
		if err != nil {
			return err
		}
		var page struct {
			Items []json.RawMessage `json:"items"`
			Next  string            `json:"next_cursor"`
		}
		err = json.NewDecoder(res.Body).Decode(&page)
		res.Body.Close()
		if err != nil || res.StatusCode != http.StatusOK {
			return fmt.Errorf("awman answered %s (%v)", res.Status, err)
		}
		all = append(all, page.Items...)
		if page.Next == "" {
			return json.NewEncoder(os.Stdout).Encode(all)
		}
		next = "&cursor=" + page.Next
	}
}

// over makes connections to a Unix socket, whatever address they are for.
func over(socket string) *http.Transport {
	return &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "unix", socket)
	}}
}

// probe prints for each address whether it takes a connection.
func probe(ctx context.Context, addresses []string) {
	d := net.Dialer{Timeout: 3 * time.Second}
	each(addresses, func(a string) bool {
		c, err := d.DialContext(ctx, "tcp", a)
		if err == nil {
			c.Close()
		}
		return err == nil
	})
}

// fetch prints for each URL whether a server answers there, whatever it says. In a guest a
// connection proves nothing: awman takes it first and then looks whether it is allowed.
func fetch(ctx context.Context, urls []string) {
	c := http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}, // who it is doesn't matter here
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	each(urls, func(url string) bool {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return false
		}
		res, err := c.Do(req)
		if err == nil {
			res.Body.Close()
		}
		return err == nil
	})
}

// each tries all at once, and each several times, so that what is open but slow to answer
// isn't taken for closed.
func each(all []string, try func(string) bool) {
	said := make([]chan string, len(all))
	for i, a := range all {
		said[i] = make(chan string, 1)
		go func() {
			for range 3 {
				if try(a) {
					said[i] <- "open"
					return
				}
				time.Sleep(200 * time.Millisecond)
			}
			said[i] <- "closed"
		}()
	}
	for i, a := range all {
		fmt.Println(a, <-said[i])
	}
}
