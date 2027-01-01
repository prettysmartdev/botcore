//go:build unix

package main

import (
	"fmt"
	"strings"
)

// The two runtimes of the demo. The agent of a plain one can't go on where it was
// when it is started again, so its turn stops if it is cut off. A journaled one is aw
// with botcore's journal, and its turn goes on.
const plain, journaled = "coder", "journaled"

// manifestName is the name of awManifest at awman and in the runner's configuration.
const manifestName = "chaos-demo"

const agentsAre = "The agent of one thread is a shell script. That of the other is aw with the journal, and its model is a script of the demo, so nothing here costs anything."

// guestImages are the images of the guests in Docker, one for each agent.
type guestImages struct{ scripted, aw string }

// byName has the images under the names that awman looks for: those of the agents in a
// clone of the repository shop.
func (g guestImages) byName() map[string]string {
	return map[string]string{"awman-shop-scripted:latest": g.scripted, "awman-shop-aw:latest": g.aw}
}

// guestPrompt is what makes a guest's agent do these actions, one after the other.
func guestPrompt(runtime, name string, acts []string, ledger int) string {
	if runtime == journaled {
		return modelPrompt(name, acts)
	}
	return guestScript(name, acts, ledger)
}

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

// guestHost is the name that awman gives a guest for the machine that it runs on.
// Only the ports of network.hostPorts are open there.
const guestHost = "host.awman.internal"

// guestScript is a shell script for the guest. A line "tool X" of its output is
// a tool call in the thread's log. Each action is one request to the ledger,
// which the guest reaches at a port of its host that awman lets it reach, and
// it is never tried again.
func guestScript(name string, acts []string, port int) string {
	var b strings.Builder
	for _, act := range acts {
		fmt.Fprintf(&b, "echo 'tool act %s'; wget -q -T 300 -O /dev/null --post-data 'id=%s' http://%s:%d/act || exit 1; echo done > %s.txt\n",
			act, act, guestHost, port, strings.ReplaceAll(act, "/", "-"))
	}
	fmt.Fprintf(&b, "echo 'did %s'\n", name)
	return b.String()
}
