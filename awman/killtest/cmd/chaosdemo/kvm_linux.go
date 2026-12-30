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

// kvm is the world of a machine with KVM: the real awman from its release, the
// real runner botcore-awman, and a microVM for each turn. The agent in it is a
// shell script, or aw with the model of model.go. awman clones from a Git server on
// the loopback and pushes each thread's branch there.
type kvm struct {
	local
	self, awman string
	guest       guestImages

	home, socket string
	gitAt        string
	git          *proc
	daemon, run  *proc
}

func newKVM(bin, self, awmanPath string, guest guestImages) world {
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
		agentsAre
}

// bound has room for a turn whose runner died: it ends when botcore's lease has
// run out, and the next one waits until the old sandbox is stopped.
func (k *kvm) bound() time.Duration { return 4 * time.Minute }

func (k *kvm) bot(runtime string) client.NewBot {
	return client.NewBot{Name: "shop-" + runtime, Runtime: runtime, Refs: map[string]string{"repo": "http://" + k.gitAt + "/shop.git", "base": "main"}}
}

func (k *kvm) prompt(runtime, name string, acts []string) string {
	return guestPrompt(runtime, name, acts, portOf(k.ledgerAt))
}

func portOf(addr string) int {
	_, port, _ := strings.Cut(addr, ":")
	n, _ := strconv.Atoi(port)
	return n
}

func (k *kvm) start(ctx context.Context) error {
	if err := k.need("botcore", "botcore-awman"); err != nil {
		return err
	}
	if _, err := os.Stat(k.awman); err != nil {
		return fmt.Errorf("there is no awman at %s: `make chaos-demo` fetches the release that botcore is built for", k.awman)
	}
	// botcore's default. awman's lease has to fit into the end of it, and with less
	// it is so short that a disk that is busy for a second or two ends a turn.
	k.lease = 30 * time.Second
	if err := k.begin(ctx, k.self); err != nil {
		return err
	}
	k.home = filepath.Join(k.dir, "a")
	k.socket = filepath.Join(k.home, "data", "daemon", "api.sock")
	// awman takes the manifests of aw from the home of its user.
	manifests := filepath.Join(k.dir, "home", ".aw", "manifests")
	for _, d := range []string{filepath.Join(k.home, "agents"), filepath.Dir(k.socket), manifests, filepath.Join(k.dir, "git")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
	}
	// The images as files, under the names that awman looks for. awman only reads those. With
	// Docker as their source it would want to build them again from the thread's repository.
	images := map[string]any{}
	for name, image := range k.guest.byName() {
		file := filepath.Join(k.dir, strings.ReplaceAll(name, ":", "-")+".tar")
		if out, err := exec.CommandContext(ctx, "docker", "save", "--output", file, image).CombinedOutput(); err != nil {
			return fmt.Errorf("Docker doesn't have the image %s of the guests, which `make chaos-demo` builds: %w\n%s", image, err, out)
		}
		images[name] = map[string]any{"type": "archive", "path": file}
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
	ledger, journal := portOf(k.ledgerAt), portOf(freeAddr())
	config := map[string]any{
		"runtime": map[string]any{"kind": "builtin", "builtin": map[string]any{
			"stateDir": filepath.Join(k.dir, "b"), "vcpus": 1, "memory": "512MiB", "rootDisk": "2GiB", "mountQuota": "1GiB",
			"network": map[string]any{"mode": "allowlist", "allow": []string{"example.com"}},
			"images":  images,
			// awman gets only the default agent's image when it makes a clone. With its
			// builder it gets that of another agent when that one starts.
			"builder": map[string]any{"enabled": true},
		}},
		// A guest reaches no private address. The ledger, with the model in it, and the
		// journal are on this machine's loopback, and this is awman's way to let a guest
		// get there.
		"network": map[string]any{"hostPorts": []int{ledger, journal}},
		"agents":  map[string]any{"auth": map[string]any{"mode": "none", "refresh": map[string]any{"enabled": false}}},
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
	if err := os.WriteFile(filepath.Join(manifests, manifestName+".toml"), []byte(awManifest(guestHost, ledger, journal)), 0o600); err != nil {
		return err
	}
	// HOME, so that awman reads and writes nothing of this user's own.
	k.daemon = &proc{name: "awman", path: k.awman, args: []string{"daemon", "start"}, log: filepath.Join(k.dir, "awman.log"), bare: true,
		env: []string{"HOME=" + filepath.Join(k.dir, "home"), "AWMAN_HOME=" + k.home, "AWMAN_AGENTS_DEFAULT=scripted"}}
	if err := k.startDaemon(ctx); err != nil {
		return err
	}
	file := filepath.Join(k.dir, "botcore-awman.toml")
	runner := fmt.Sprintf(`botcore = %q
awman_socket = %q
max_threads = 2
finish_timeout = "5s"
journal_port = %d

[[runtime]]
name = %q
agent = "scripted"
on_interrupt = "stop"
repos = [%[5]q]

[[runtime]]
name = %[6]q
agent = "aw"
journal = true
manifest = %[7]q
repos = [%[5]q]
`, "http://"+k.botcoreAt, k.socket, journal, plain, "http://"+k.gitAt+"/*", journaled, manifestName)
	if err := os.WriteFile(file, []byte(runner), 0o600); err != nil {
		return err
	}
	k.run = &proc{name: "the runner", path: filepath.Join(k.bin, "botcore-awman"), args: []string{"run", "-config", file},
		log: filepath.Join(k.dir, "runner.log"), env: []string{"BOTCORE_TOKEN=" + token}}
	return k.run.start()
}

// startDaemon starts awman and waits until it answers.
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
		_, err := api.Status(ctx)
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

func (k *kvm) kill(ctx context.Context, victim string, _ *turn) (string, error) {
	switch victim {
	case sandbox:
		return k.killSandbox(ctx)
	case runner:
		return fmt.Sprintf("the runner dies (SIGKILL to the process %d)", k.run.pid()), k.run.crash()
	case awman:
		return fmt.Sprintf("awman dies (SIGKILL to the process %d), and its microVM with it", k.daemon.pid()), k.daemon.crash()
	case botcore:
		return fmt.Sprintf("botcore dies (SIGKILL to the process %d)", k.core.pid()), k.core.crash()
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
		// One that ended by itself meanwhile is gone as well.
		if err := syscall.Kill(pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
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
