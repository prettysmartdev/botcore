// Command kvm-check says whether awman can start microVMs here, and if not, what is
// wrong and what to change. It is an init container of the chart botcore-agent-hosts,
// with the same rights as awman's container, so that a node that can't do it is found
// before the runner takes a turn.
//
// Usage:
//
//	kvm-check [-gid GROUP] [-device /dev/kvm]
//
// GROUP is the value kvm.gid of the chart. It is only for the message.
package main

import (
	"flag"
	"fmt"
	"os"
)

func main() {
	gid := flag.Int("gid", -1, "the group of the device on the node, as the chart's value kvm.gid has it")
	device := flag.String("device", "/dev/kvm", "the device")
	flag.Parse()
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "kvm-check: it takes no arguments, and got %q\n", flag.Arg(0))
		os.Exit(2)
	}
	good, err := judge(look(*device), *gid)
	if err != nil {
		fmt.Fprintln(os.Stderr, "kvm-check:", err)
		os.Exit(1)
	}
	fmt.Println("kvm-check:", good)
}
