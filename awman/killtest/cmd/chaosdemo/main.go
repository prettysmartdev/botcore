//go:build unix

// Command chaosdemo shows in a few minutes what botcore is for: a job that works
// through a list of outside actions keeps its promise while the processes around
// it are killed. `make chaos-demo` builds what it needs and runs it, and
// docs/chaos-demo.md says what it shows and what it doesn't.
//
// It starts botcore, awman, the runner and a ledger, which is a process of its
// own that writes down each action that reaches it. Then it submits turns on a
// thread, each with a few outside actions, and kills with SIGKILL, one after the
// other, the sandbox, the runner, awman and botcore, each during a call that has
// reached the ledger and has no answer yet. It starts each one again. The same
// list runs beside it in a plain retry loop, which dies at the same points. All of
// that happens on two threads: one of a plain agent, whose turn stops when it is cut
// off, and one of aw with botcore's journal, whose turn goes on.
//
// It ends with an error if an action of the job reached the ledger twice, if a
// turn ended more than once or not at all, if a sandbox is still running, or if a
// turn with the journal is not done.
//
// Usage:
//
//	chaosdemo [-mode standin|kvm] [-bin DIR] [-kill-awman auto|yes|no] [-kill-machine]
//	chaosdemo -context NAME -namespace NAME -botcore-image IMAGE -host-image IMAGE -kvm-gid NUMBER
//
// The ledger and the retry loop are this program, too: chaosdemo ledger and
// chaosdemo retry. chaosdemo manifest prints the manifest of aw, for the image of
// the guests.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"
	"time"
)

func main() { os.Exit(exitCode(os.Args[1:], options{})) }

// exitCode runs the program and says how it ends: with 1 if the demo failed or
// could not run.
func exitCode(args []string, o options) int {
	if err := command(args, os.Stdout, o); err != nil {
		fmt.Fprintln(os.Stderr, "chaosdemo:", err)
		return 1
	}
	return 0
}

func command(args []string, out io.Writer, o options) error {
	if len(args) > 0 {
		switch args[0] {
		case "ledger":
			return serveLedger(args[1:])
		case "retry":
			return retryLoop(args[1:])
		case "git":
			return serveGit(args[1:])
		case "forward":
			return forward(args[1:])
		case "manifest":
			// For the image of the guests: aw fetches what this names, once, when that is built.
			_, err := io.WriteString(out, awManifest(guestHost, ledgerPort, journalPort))
			return err
		case "probe":
			if len(args) != 2 {
				return errors.New("probe takes one address")
			}
			conn, err := net.DialTimeout("tcp", args[1], 3*time.Second)
			if err == nil {
				conn.Close()
			}
			return err
		}
	}
	flags := flag.NewFlagSet("chaosdemo", flag.ContinueOnError)
	mode := flags.String("mode", "", "standin or kvm; without it, kvm where /dev/kvm can be used and standin elsewhere")
	bin := flags.String("bin", "", "the directory with the programs that the demo starts; by default the one of this program")
	killAwman := flags.String("kill-awman", "auto", "auto, yes or no: whether awman alone is killed, too. auto is yes")
	awmanPath := flags.String("awman", "", "the awman to run with -mode kvm; by default the one named awman in -bin")
	guest := flags.String("guest", "botcore-chaos-demo-guest:latest", "the image in Docker of the guests with the scripted agent, for -mode kvm and a cluster")
	guestAw := flags.String("guest-aw", "botcore-chaos-demo-guest-aw:latest", "the image in Docker of the guests with aw, for -mode kvm and a cluster")
	var co clusterOptions
	flags.StringVar(&co.context, "context", "", "a kube context: the demo then runs in that cluster, in -namespace")
	flags.StringVar(&co.namespace, "namespace", "", "the namespace for the demo in a cluster, which it makes and removes. It touches no other")
	flags.StringVar(&co.kubectl, "kubectl", "kubectl", "the kubectl to use")
	flags.StringVar(&co.helm, "helm", "helm", "the helm to use")
	flags.StringVar(&co.charts, "charts", "deploy/chart", "the directory with the charts botcore and botcore-agent-hosts")
	flags.StringVar(&co.botcoreImage, "botcore-image", "", "botcore's image, as the cluster's nodes get it")
	flags.StringVar(&co.hostImage, "host-image", "", "the image of the agent hosts with this program in it, as the cluster's nodes get it")
	flags.StringVar(&co.registryImage, "registry-image", "registry:2", "the image of the registry that holds the guests' image in the namespace")
	flags.IntVar(&co.kvmGID, "kvm-gid", 0, "the number of the group that owns /dev/kvm on the cluster's nodes")
	flags.BoolVar(&co.keep, "keep", false, "leave the namespace in the cluster at the end")
	killMachine := flags.Bool("kill-machine", false, "also kill everything at once at the end, as a machine does that loses its power")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unknown argument %q", flags.Arg(0))
	}
	if *killAwman != "auto" && *killAwman != "yes" && *killAwman != "no" {
		return fmt.Errorf("-kill-awman is auto, yes or no, and not %q", *killAwman)
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	if *bin == "" {
		*bin = filepath.Dir(self)
	}
	// The programs are started from other directories.
	if *bin, err = filepath.Abs(*bin); err != nil {
		return err
	}
	o.out, o.killAwman, o.machine, o.self = out, *killAwman, *killMachine, self
	images := guestImages{scripted: *guest, aw: *guestAw}
	var w world
	if co.context != "" || co.namespace != "" {
		if *mode != "" || *killMachine {
			return errors.New("-mode and -kill-machine are for one machine, and -context names a cluster")
		}
		co.guest, co.botcore = images, filepath.Join(*bin, "botcore")
		o.machine = false
		w, err = newCluster(co)
	} else {
		w, err = choose(*mode, *bin, self, *awmanPath, images)
	}
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	// The first Ctrl-C has the demo clean up. A second one ends it at once.
	context.AfterFunc(ctx, stop)
	return run(ctx, w, o)
}

// choose takes the world that was asked for, or the most real one that this
// machine can have.
func choose(mode, bin, self, awmanPath string, guest guestImages) (world, error) {
	why := ""
	switch mode {
	case "standin":
		why = "-mode standin asks for them"
	case "kvm", "":
		if why = noKVM(); why != "" && mode == "kvm" {
			return nil, fmt.Errorf("-mode kvm can't be had: %s", why)
		}
	default:
		return nil, fmt.Errorf("-mode is standin or kvm, and not %q", mode)
	}
	if why != "" {
		return &standin{local: local{bin: bin, root: "/tmp"}, why: why, self: self}, nil
	}
	if awmanPath == "" {
		awmanPath = filepath.Join(bin, "awman")
	}
	return newKVM(bin, self, awmanPath, guest), nil
}

// noKVM says why this machine can't run awman's microVMs, or nothing.
func noKVM() string {
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		return fmt.Sprintf("awman's microVMs need Linux on x86-64 with KVM here, and this is %s on %s", runtime.GOOS, runtime.GOARCH)
	}
	f, err := os.OpenFile("/dev/kvm", os.O_RDWR, 0)
	if err != nil {
		return "this machine has no /dev/kvm that the demo can open"
	}
	_ = f.Close()
	if _, err := exec.LookPath("docker"); err != nil {
		return "the image of the microVMs comes from Docker, and this machine has no docker"
	}
	return ""
}
