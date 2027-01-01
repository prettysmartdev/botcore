package agenthosts

import (
	"fmt"
	"strings"
	"testing"
)

// TestKillAtEnd kills awman between the end of an agent and the push of its files. awman
// then calls the command done, with the files in the clone and nowhere else: awman #211
// (restart marks unpushed work as done). Such a turn must not be done: its work isn't on the thread's branch. The next turn of the thread
// on that host brings it there.
func TestKillAtEnd(t *testing.T) {
	only(t, real, "the stand-in for awman pushes nothing")
	p := install(t, "killend", 1)
	hit := 0
	for try := 1; try <= 4 && hit == 0; try++ {
		turn := p.submit(nil, long(5))
		h := p.runs(turn)
		before := h.restarts("awman")
		// On the node, because nothing else is quick enough: awman needs less than a second
		// from the agent's end to the push. It writes its log of the command, which is on the
		// host's volume, when the agent has ended, and the rest of it after the push.
		out, err := onNode(t.Context(), h.node(), fmt.Sprintf(`
			pid=$(ps -o pid,args | awk '$2 ~ /(^|\/)awman$/ && $3 == "daemon" && $4 == "start" {print $1; exit}')
			[ -n "$pid" ] || { echo "there is no awman"; exit 1; }
			n=0
			until log=$(grep -ls '%s-began' /var/lib/rancher/k3s/storage/*_%s_*/awman/api/sessions/*/commands/*/events.log) && grep -qs AgentTurnCompleted $log; do
				n=$((n+1)); [ $n -lt 20000 ] || { echo "the agent didn't end"; exit 1; }
			done
			sleep 0.3 # awman first stops the sandbox, and a kill before that is a failure of another kind
			kill -KILL $pid`, turn.Name, p.ns))
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		note(t, "killed awman as the agent of %s ended", turn.Name)
		until(t, "awman is back", 2*started, func() (bool, error) {
			now, err := p.host(h.name())
			return err == nil && now.restarts("awman") > before && now.isReady(), err
		})
		switch status := p.ends(turn, answered); {
		case status == "done":
			// The push was quicker. settled looks for the file.
		case strings.Contains(turn.Error, "without pushing its work"):
			hit++
			p.expects[turn.Name] = true
			next := p.works(turn)
			for _, name := range []string{turn.Name, next.Name} {
				if _, err := onBranch(t.Context(), turn.Thread, name+".txt"); err != nil {
					t.Errorf("the next turn of the thread didn't bring the file of %s to the branch: %v", name, err)
				}
			}
		default:
			// awman was killed before it knew of the agent's end.
			if !lost.MatchString(turn.Error) {
				t.Errorf("the turn is %s: %+v", status, *turn)
			}
			p.expects[turn.Name] = true
			p.works(turn)
		}
	}
	note(t, "%d turns were caught between the agent's end and the push", hit)
	p.settled()
}
