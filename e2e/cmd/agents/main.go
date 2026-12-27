// Command agents is everything that the end-to-end suite runs in the cluster besides
// botcore itself: runners, and a load generator that submits turns, follows them and
// checks what it got.
//
//	agents runner                      a runner, as a RunnerPool or a Deployment starts it
//	agents load                        the load generator, which waits for orders
//	agents ask PATH                    gives the load generator in this pod an order
//	agents call URL                    lists a thread at a botcore, with the token on stdin
//	agents probe ADDRESS...            says which addresses take a connection
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prettysmartdev/botcore/e2e/report"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	what := ""
	if len(os.Args) > 1 {
		what = os.Args[1]
	}
	var err error
	switch what {
	case "runner":
		err = runRunner(ctx)
	case "load":
		err = runLoad(ctx)
	case "ask":
		err = ask(ctx, os.Args[2])
	case "call":
		err = call(ctx, os.Args[2])
	case "probe":
		probe(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", what)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "agents:", err)
		os.Exit(1)
	}
}

// ask sends a POST to the load generator and prints the answer.
func ask(ctx context.Context, path string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/%s", report.Port, path), nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if _, err := io.Copy(os.Stdout, res.Body); err != nil {
		return err
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("status %s", res.Status)
	}
	return nil
}

// call prints what botcore says to a token: "welcome", "denied", or another error.
func call(ctx context.Context, url string) error {
	token, err := io.ReadAll(os.Stdin)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	c := client.New(client.Config{URL: url, Token: string(token)})
	_, err = c.ListThreads(ctx, client.ThreadFilter{}, client.PageOptions{Limit: 1})
	switch {
	case err == nil:
		fmt.Println("welcome")
	case errors.Is(err, core.ErrDenied):
		fmt.Println("denied")
	default:
		fmt.Println(err)
	}
	return nil
}

// probe prints which addresses it can connect to. It waits first, because what enforces
// NetworkPolicies hears of a new pod a moment after it runs, and lets it do everything until then.
func probe(addresses []string) {
	time.Sleep(10 * time.Second)
	for _, a := range addresses {
		said := "closed"
		// A network that learns of new pods late can refuse the first ones, so an open
		// port gets more than one chance.
		for range 3 {
			if c, err := net.DialTimeout("tcp", a, 2*time.Second); err == nil {
				c.Close()
				said = "open"
				break
			}
			time.Sleep(500 * time.Millisecond)
		}
		fmt.Println(a, said)
	}
}
