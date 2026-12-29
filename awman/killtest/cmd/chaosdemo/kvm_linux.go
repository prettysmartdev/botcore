//go:build linux

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/sdk/client"
)

// leases is what an awman says it has when a command that its end interrupted
// does not run again by itself: awman #208, restart recovery and leases.
const leases = "session_leases"

// scripted is the agent of the guests: guest/scripted of e2e/agenthosts, which
// runs its prompt as a shell script and reports as Claude Code does. The image
// of the guests has the program.
const scripted = `schema = 1
display_name = "Scripted"

[run]
command = ["scripted"]
non_interactive = "-p"
output_format = "claude_stream_json"

[automation]
adapter = "claude"

[image]
install = ["true"]
`

// kvm is the world of a machine with KVM: the real awman from its release, the
// real runner botcore-awman, and a microVM for each turn. The agent in it is a
// shell script, so no model is called. awman clones from a Git server on the
// loopback and pushes each thread's branch there.
type kvm struct {
	local
	self, awman, guest string

	home, socket string
	gitAt        string
	git          *proc
	daemon, run  *proc
	version      string
	has          []string // awman's capabilities
}

func newKVM(bin, self, awmanPath, guest string) world {
	// On a real disk: awman keeps the guests' disks there, and /tmp can be memory.
	return &kvm{local: local{bin: bin, root: "/var/tmp"}, self: self, awman: awmanPath, guest: guest}
}

func (k *kvm) title() string {
	out, err := exec.Command(k.awman, "--version").Output()
	version := strings.TrimSpace(string(out))
	if err != nil {
		version = "awman"
	}
	return "Chaos demo with the REAL " + version + " and its microVMs, on this machine. botcore, the runner botcore-awman, awman and the ledger are real. " +
		"The agent in each microVM is a shell script, so no model is called."
}

// bound has room for a turn whose runner died: it ends when botcore's lease has
// run out, and the next one waits until the old sandbox is stopped.
func (k *kvm) bound() time.Duration { return 4 * time.Minute }

func (k *kvm) bot() client.NewBot {
	return client.NewBot{Name: "shop", Runtime: "coder", Refs: map[string]string{"repo": "http://" + k.gitAt + "/shop.git", "base": "main"}}
}

// prompt is a shell script for the guest. A line "tool X" of its output is a
// tool call in the thread's log. Each action is one request to the ledger,
// which the guest reaches at a port of the host that awman lets it reach, and
// it is never tried again.
func (k *kvm) prompt(name string, acts []string) string {
	_, port, _ := strings.Cut(k.ledgerAt, ":")
	var b strings.Builder
	for _, act := range acts {
		fmt.Fprintf(&b, "echo 'tool act %s'; wget -q -T 300 -O /dev/null --post-data 'id=%s' http://host.builtin.internal:%s/act || exit 1; echo done > %s.txt\n",
			act, act, port, strings.ReplaceAll(act, "/", "-"))
	}
	fmt.Fprintf(&b, "echo 'did %s'\n", name)
	return b.String()
}

func (k *kvm) start(ctx context.Context) error {
	if err := k.need("botcore", "botcore-awman"); err != nil {
		return err
	}
	if _, err := os.Stat(k.awman); err != nil {
		return fmt.Errorf("there is no awman at %s: `make chaos-demo` fetches the release that botcore is built for", k.awman)
	}
	if out, err := exec.CommandContext(ctx, "docker", "image", "inspect", "--format", "{{.Id}}", k.guest).CombinedOutput(); err != nil {
		return fmt.Errorf("Docker doesn't have the image %s of the guests, which `make chaos-demo` builds: %w\n%s", k.guest, err, out)
	}
	// The runner wants 18 seconds or more to stop a microVM within a lease.
	k.lease = 20 * time.Second
	if err := k.begin(ctx, k.self); err != nil {
		return err
	}
	k.home = filepath.Join(k.dir, "a")
	k.socket = filepath.Join(k.home, "data", "daemon", "api.sock")
	for _, d := range []string{filepath.Join(k.home, "agents"), filepath.Dir(k.socket), filepath.Join(k.dir, "home"), filepath.Join(k.dir, "git")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
	}
	k.gitAt = freeAddr()
	k.git = &proc{name: "the Git server", path: k.self, args: []string{"git", "-lifeline", "-listen", k.gitAt, "-root", filepath.Join(k.dir, "git"), "shop"},
		log: filepath.Join(k.dir, "git.log")}
	if err := k.git.start(); err != nil {
		return err
	}
	if err := waitFor(ctx, 20*time.Second, "the Git server to listen (see "+k.git.log+")", func() bool { return dials(k.gitAt) }); err != nil {
		return err
	}
	_, port, _ := strings.Cut(k.ledgerAt, ":")
	ledgerPort, _ := strconv.Atoi(port)
	config := map[string]any{
		"runtime": map[string]any{"kind": "builtin", "builtin": map[string]any{
			"stateDir": filepath.Join(k.dir, "b"), "vcpus": 1, "memory": "512MiB", "rootDisk": "2GiB", "mountQuota": "1GiB",
			// A guest reaches no private address. The ledger is on this machine's
			// loopback, and this is awman's way to let a guest get there.
			"network": map[string]any{"mode": "allowlist", "allow": []string{"example.com"}, "hostPorts": []int{ledgerPort}},
			// The image of the guests as Docker has it, under the name that awman looks for.
			"images": map[string]any{"awman-shop-scripted:latest": map[string]any{"type": "docker-local", "reference": k.guest}},
		}},
		"agents": map[string]any{"auth": map[string]any{"mode": "none", "refresh": map[string]any{"enabled": false}}},
		"daemon": map[string]any{"maxConcurrentJobs": 2, "features": map[string]any{"worker": map[string]any{
			"enabled": true, "maxConcurrentJobs": 2, "pull": map[string]any{"enabled": false}}}},
	}
	b, err := json.MarshalIndent(config, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(k.home, "config.json"), b, 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(k.home, "agents", "scripted.toml"), []byte(scripted), 0o600); err != nil {
		return err
	}
	// HOME, so that awman reads and writes nothing of this user's own.
	k.daemon = &proc{name: "awman", path: k.awman, args: []string{"daemon", "start"}, log: filepath.Join(k.dir, "awman.log"), bare: true,
		env: []string{"HOME=" + filepath.Join(k.dir, "home"), "AWMAN_HOME=" + k.home, "AWMAN_AGENTS_DEFAULT=scripted"}}
	if err := k.startDaemon(ctx); err != nil {
		return err
	}
	file := filepath.Join(k.dir, "botcore-awman.toml")
	runner := fmt.Sprintf("botcore = %q\nawman_socket = %q\nmax_threads = 2\nfinish_timeout = \"5s\"\n\n[[runtime]]\nname = \"coder\"\nagent = \"scripted\"\non_interrupt = \"stop\"\nrepos = [%q]\n",
		"http://"+k.botcoreAt, k.socket, "http://"+k.gitAt+"/*")
	if err := os.WriteFile(file, []byte(runner), 0o600); err != nil {
		return err
	}
	k.run = &proc{name: "the runner", path: filepath.Join(k.bin, "botcore-awman"), args: []string{"run", "-config", file},
		log: filepath.Join(k.dir, "runner.log"), env: []string{"BOTCORE_TOKEN=" + token}}
	return k.run.start()
}

// startDaemon starts awman and waits until it answers. It keeps what awman
// says of itself.
func (k *kvm) startDaemon(ctx context.Context) error {
	if err := k.daemon.start(); err != nil {
		return err
	}
	api, err := daemon.Dial(k.socket)
	if err != nil {
		return err
	}
	defer api.Close()
	return waitFor(ctx, time.Minute, "awman to answer (see "+k.daemon.log+")", func() bool {
		status, err := api.Status(ctx)
		if err == nil {
			k.version, k.has = status.Version, status.Capabilities
		}
		return err == nil || !k.daemon.running()
	})
}

func (k *kvm) stop(keep bool) {
	// The runner first: it stops what runs, and needs awman for that.
	for _, p := range []*proc{k.run, k.daemon} {
		if p != nil {
			p.term(20 * time.Second)
		}
	}
	for _, pid := range k.machines() {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
	if k.git != nil {
		k.git.kill()
	}
	k.end(keep)
}

// machines are the processes of this awman's microVMs. Such a process is
// "awman machine --name …", and nothing in its arguments says whose it is, but
// it has the environment of the daemon that started it.
func (k *kvm) machines() []int {
	var out []int
	dirs, _ := filepath.Glob("/proc/[0-9]*")
	for _, dir := range dirs {
		args, err := os.ReadFile(filepath.Join(dir, "cmdline"))
		if err != nil || !bytes.Contains(args, []byte("\x00machine\x00--name\x00")) {
			continue
		}
		env, err := os.ReadFile(filepath.Join(dir, "environ"))
		if err != nil || !slices.Contains(strings.Split(string(env), "\x00"), "AWMAN_HOME="+k.home) {
			continue
		}
		// One that has ended and that nobody has waited for yet is no sandbox.
		if stat, err := os.ReadFile(filepath.Join(dir, "stat")); err == nil {
			if i := bytes.LastIndexByte(stat, ')'); i >= 0 && bytes.HasPrefix(stat[i+1:], []byte(" Z")) {
				continue
			}
		}
		if pid, err := strconv.Atoi(filepath.Base(dir)); err == nil {
			out = append(out, pid)
		}
	}
	return out
}

func (k *kvm) sandboxes(context.Context) ([]string, error) {
	var out []string
	for _, pid := range k.machines() {
		out = append(out, fmt.Sprintf("the microVM of the process %d", pid))
	}
	return out, nil
}

func (k *kvm) skip(_ context.Context, victim string) string {
	if (victim == awman || victim == machine) && !slices.Contains(k.has, leases) {
		return fmt.Sprintf("awman %s can run a command again that its own end interrupted, and a call would then be made twice. "+
			"The demo kills awman once botcore is built for an awman with restart recovery and leases (awman #208), which says so with %q. "+
			"`-kill-awman yes` kills this one all the same.", k.version, leases)
	}
	return ""
}

func (k *kvm) kill(ctx context.Context, victim string, _ *turn) (string, error) {
	switch victim {
	case sandbox:
		return k.killSandbox(ctx)
	case runner:
		k.run.kill()
		return fmt.Sprintf("the runner dies (SIGKILL to the process %d)", k.run.pid()), nil
	case awman:
		k.daemon.kill()
		return fmt.Sprintf("awman dies (SIGKILL to the process %d), and its microVM with it", k.daemon.pid()), nil
	case botcore:
		k.core.kill()
		return fmt.Sprintf("botcore dies (SIGKILL to the process %d)", k.core.pid()), nil
	case machine:
		// As if the machine lost its power, except that the disk has all that was
		// written. Only the ledger, which is the world outside, and the Git server go on.
		for _, pid := range k.machines() {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
		k.run.kill()
		k.daemon.kill()
		k.core.kill()
		return "everything dies at once, as on a machine that loses its power: botcore, awman, the runner and the microVM", nil
	}
	return "", errors.New("no such victim")
}

func (k *kvm) killSandbox(ctx context.Context) (string, error) {
	pids := k.machines()
	if len(pids) == 0 {
		return "", errors.New("the turn has no microVM")
	}
	for _, pid := range pids {
		if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
			return "", err
		}
	}
	err := waitFor(ctx, 20*time.Second, "the microVM to be gone", func() bool { return len(k.machines()) == 0 })
	return fmt.Sprintf("the sandbox dies (SIGKILL to the microVM's process %d)", pids[0]), err
}

func (k *kvm) restore(ctx context.Context, victim string) (string, error) {
	switch victim {
	case sandbox:
		return "", nil // awman starts no sandbox again
	case runner:
		return "the runner", k.run.start()
	case awman:
		return "awman", k.startDaemon(ctx)
	case botcore:
		return "botcore", k.startBotcore(ctx)
	case machine:
		if err := k.startDaemon(ctx); err != nil {
			return "", err
		}
		if err := k.startBotcore(ctx); err != nil {
			return "", err
		}
		return "awman, botcore, the runner", k.run.start()
	}
	return "", errors.New("no such victim")
}
