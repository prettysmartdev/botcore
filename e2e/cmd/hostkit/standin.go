package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// awman is the stand-in for the program awman in an agent host's pod. The work is done by
// fakeawman and fakeagent of awman/killtest, which have awman's rules for leases
// and know nothing of a pod. This adds what they lack of awman 0.16 there:
//
//   - It starts as the chart starts awman, with "awman daemon start" and AWMAN_HOME.
//   - It refuses to start where a file awman.pid says that its own process number is awman,
//     as awman does in a restarted container.
//   - Told to stop, it waits without a limit until no command runs any more.
//   - It names no address of its host for the agents. awman does that only with a port in
//     network.hostPorts, and the suite's values have none.
//
// Unlike awman it forgets its sessions, their leases and its commands when it ends. So it
// also has no snapshots, which awman 0.16 has: a stored one is in the thread's Git
// repository and outlives the pod. One of the stand-in would be lost with its container, and
// the runner would rely on files that it was told are safe. AGENT_HOSTS=kvm tries those.
func awman(ctx context.Context, args []string) error {
	switch strings.Join(args, " ") {
	case "--version":
		fmt.Println("awman 0.16.0")
		return nil
	case "daemon start":
		return daemon(ctx)
	}
	return fmt.Errorf("the stand-in for awman doesn't know %q", args)
}

func daemon(ctx context.Context) error {
	dir := filepath.Join(os.Getenv("AWMAN_HOME"), "data", "daemon")
	// awman wants all of it to belong to its user alone, and so the chart's init containers.
	for _, d := range []string{os.Getenv("AWMAN_HOME"), dir} {
		if s, err := os.Stat(d); err != nil {
			return err
		} else if s.Mode().Perm() != 0o700 {
			return fmt.Errorf("invalid configuration: %s requires private ownership (0700)", d)
		}
	}
	if _, err := os.Stat(filepath.Join(os.Getenv("AWMAN_HOME"), "config.json")); err != nil {
		return err
	}
	pid := filepath.Join(dir, "awman.pid")
	if b, err := os.ReadFile(pid); err == nil && string(b) == strconv.Itoa(os.Getpid()) {
		return fmt.Errorf("the awman daemon is already running (PID %s); stop it with 'awman daemon stop'", b)
	}
	if err := os.WriteFile(pid, []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
		return err
	}

	// The path of a socket has to be short.
	inner, err := os.MkdirTemp("/tmp", "aw")
	if err != nil {
		return err
	}
	socket := filepath.Join(inner, "api.sock")
	work := exec.Command("fakeawman", inner, "/usr/local/bin/fakeagent")
	work.Env = append(os.Environ(), "KILLTEST_SNAPSHOTS=off")
	work.Stdout, work.Stderr = os.Stdout, os.Stderr
	if _, err := work.StdinPipe(); err != nil { // it ends when this does
		return err
	}
	if err := work.Start(); err != nil {
		return err
	}
	ended := make(chan error, 1)
	go func() { ended <- work.Wait() }()
	for began := time.Now(); ; time.Sleep(20 * time.Millisecond) {
		if c, err := net.Dial("unix", socket); err == nil {
			c.Close()
			break
		} else if time.Since(began) > 30*time.Second {
			return fmt.Errorf("fakeawman doesn't listen: %w", err)
		}
	}

	l, err := net.Listen("unix", filepath.Join(dir, "api.sock"))
	if err != nil {
		return err
	}
	if err := os.Chmod(filepath.Join(dir, "api.sock"), 0o600); err != nil {
		return err
	}
	t := over(socket)
	proxy := &httputil.ReverseProxy{
		Rewrite:        func(r *httputil.ProxyRequest) { r.Out.URL.Scheme, r.Out.URL.Host = "http", "awman" },
		Transport:      t,
		FlushInterval:  -1, // events come as they happen
		ModifyResponse: noHostPorts,
		ErrorLog:       log.New(io.Discard, "", 0), // a client that went away
	}
	go func() { ended <- http.Serve(l, proxy) }()
	fmt.Println("the stand-in for awman listens")

	select {
	case err := <-ended:
		return fmt.Errorf("the stand-in ended by itself: %w", err)
	case <-ctx.Done():
	}
	fmt.Println("told to stop, and waiting for what runs")
	c := http.Client{Transport: t, Timeout: 5 * time.Second}
	for ; ; time.Sleep(200 * time.Millisecond) {
		if n, err := unfinished(&c); err != nil {
			return err
		} else if n == 0 {
			break
		}
	}
	fmt.Println("nothing runs any more")
	return errors.Join(work.Process.Kill(), os.Remove(pid))
}

func unfinished(c *http.Client) (int, error) {
	n := 0
	for _, status := range []string{"queued", "running"} {
		res, err := c.Get("http://awman/v1/worker/commands?status=" + status)
		if err != nil {
			return 0, err
		}
		var page struct{ Items []any }
		err = json.NewDecoder(res.Body).Decode(&page)
		res.Body.Close()
		if err != nil {
			return 0, err
		}
		n += len(page.Items)
	}
	return n, nil
}

// noHostPorts takes out of the daemon's status what awman says only with a port in
// network.hostPorts.
func noHostPorts(res *http.Response) error {
	if res.Request.URL.Path != "/v1/status" {
		return nil
	}
	var status map[string]any
	err := json.NewDecoder(res.Body).Decode(&status)
	res.Body.Close()
	if err != nil {
		return err
	}
	delete(status, "host_access")
	b, err := json.Marshal(status)
	res.Body, res.ContentLength = io.NopCloser(bytes.NewReader(b)), int64(len(b))
	res.Header.Set("Content-Length", strconv.Itoa(len(b)))
	return err
}
