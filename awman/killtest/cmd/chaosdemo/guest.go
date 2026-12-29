//go:build unix

package main

import (
	"fmt"
	"strings"
)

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

// guestScript is a shell script for the guest. A line "tool X" of its output is
// a tool call in the thread's log. Each action is one request to the ledger,
// which the guest reaches at a port of its host that awman lets it reach, and
// it is never tried again.
func guestScript(name string, acts []string, port int) string {
	var b strings.Builder
	for _, act := range acts {
		fmt.Fprintf(&b, "echo 'tool act %s'; wget -q -T 300 -O /dev/null --post-data 'id=%s' http://host.builtin.internal:%d/act || exit 1; echo done > %s.txt\n",
			act, act, port, strings.ReplaceAll(act, "/", "-"))
	}
	fmt.Fprintf(&b, "echo 'did %s'\n", name)
	return b.String()
}
