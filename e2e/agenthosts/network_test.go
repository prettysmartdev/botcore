package agenthosts

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"
)

// places are addresses in and around the cluster, by what they are.
type places struct {
	botcore string
	// shut are those that neither an agent host nor an agent may reach.
	shut map[string]string
	// podOnly are those that the pod may reach, because these tests let it, but not an agent.
	podOnly map[string]string
}

func findPlaces(t *testing.T, h host) places {
	t.Helper()
	service := func(ns, name string) string {
		o, err := get(t.Context(), ns, "service", name)
		must(t, err)
		return o.str("spec", "clusterIP")
	}
	node := func(name string) string {
		o, err := get(t.Context(), "", "node", name)
		must(t, err)
		for _, a := range o.list("status", "addresses") {
			if a.str("type") == "InternalIP" {
				return a.str("address")
			}
		}
		t.Fatalf("%s has no address", name)
		return ""
	}
	control, err := get(t.Context(), kitNS, "pod", "control")
	must(t, err)
	other := workers[0]
	if other == h.node() {
		other = workers[1]
	}
	return places{
		botcore: service(botcoreNS, "botcore") + ":8080",
		shut: map[string]string{
			"the API's Service":        service("default", "kubernetes") + ":443",
			"the API on its node":      node(server) + ":6443",
			"the kubelet of its node":  node(h.node()) + ":10250",
			"the kubelet of another":   node(other) + ":10250",
			"another pod":              control.str("status", "podIP") + ":9001",
			"a cloud's metadata":       "169.254.169.254:80",
			"a cloud's metadata (TLS)": "169.254.169.254:443",
		},
		podOnly: map[string]string{
			"botcore":            service(botcoreNS, "botcore") + ":8080",
			"the driver":         service(kitNS, "control") + ":9000",
			"the Git server":     service(kitNS, "git") + ":3000",
			"the image registry": service(kitNS, "registry") + ":5000",
		},
	}
}

// opened reads what hostkit says of addresses.
func opened(out string) map[string]bool {
	open := map[string]bool{}
	for _, line := range strings.FieldsFunc(out, func(r rune) bool { return r == '\n' || r == ';' }) {
		if a, said, ok := strings.Cut(strings.TrimSpace(line), " "); ok {
			open[a] = said == "open"
		}
	}
	return open
}

const public = "example.com:443"

// TestNetworkPolicy tries addresses from the pod's own network, which is the one that awman
// makes the agents' connections from.
func TestNetworkPolicy(t *testing.T) {
	p := install(t, "network", 1)
	hosts, err := p.hosts()
	must(t, err)
	h := hosts[0]
	at := findPlaces(t, h)
	addresses := []string{public, at.botcore}
	for _, a := range at.shut {
		addresses = append(addresses, a)
	}
	try := func(ns, pod, container string) (map[string]bool, error) {
		out, err := kubectl(t.Context(), append([]string{"exec", "-n", ns, pod, "-c", container, "--", "hostkit", "probe"}, addresses...)...)
		if open := opened(out); err != nil || len(open) == len(addresses) {
			return open, err
		}
		return nil, errors.New("the probe said: " + out)
	}
	// A pod without a policy gets at all of these, else the test below would prove nothing.
	free, err := try(kitNS, "git", "git")
	must(t, err)
	for what, a := range at.shut {
		if !free[a] && !strings.HasPrefix(a, "169.254.") {
			t.Fatalf("%s (%s) is closed for a pod without a policy, too", what, a)
		}
	}
	if !free[public] {
		note(t, "this machine has no way to %s, so that isn't tried", public)
	}
	until(t, "the policy is in force", time.Minute, func() (bool, error) {
		open, err := try(p.ns, h.name(), "runner")
		if err != nil {
			return false, err
		}
		var wrong []error
		for what, a := range at.shut {
			if open[a] {
				wrong = append(wrong, fmt.Errorf("%s (%s) is open", what, a))
			}
		}
		if !open[at.botcore] {
			wrong = append(wrong, errors.New("botcore is closed"))
		}
		if free[public] && !open[public] {
			wrong = append(wrong, fmt.Errorf("%s is closed", public))
		}
		return len(wrong) == 0, errors.Join(wrong...)
	})
	_, err = kubectl(t.Context(), "exec", "-n", p.ns, h.name(), "-c", "runner", "--", "hostkit", "resolve", "botcore."+botcoreNS+".svc.cluster.local")
	must(t, err)
}

// TestSandbox looks around from inside a microVM, as an agent could.
func TestSandbox(t *testing.T) {
	only(t, real, "a sandbox of the stand-in is a process like any other")
	p := install(t, "sandbox", 1)
	hosts, err := p.hosts()
	must(t, err)
	h := hosts[0]
	at := findPlaces(t, h)
	// Something that listens in the pod, on its loopback as on its address. Without that, it
	// would say nothing that both are closed.
	_, err = kubectl(t.Context(), "exec", "-n", p.ns, h.name(), "-c", "runner", "--", "sh", "-c", "hostkit git >/dev/null 2>&1 & sleep 1")
	must(t, err)
	own := "http://" + h.str("status", "podIP") + ":3000/"
	out, err := kubectl(t.Context(), "exec", "-n", p.ns, h.name(), "-c", "runner", "--", "hostkit", "fetch", "http://127.0.0.1:3000/", own)
	must(t, err)
	if strings.Count(out, " open") != 2 {
		t.Fatalf("nothing listens in the pod: %s", out)
	}
	const allowed = "https://example.com/" // see hostValues
	shut := map[string]string{
		"a host that isn't listed":         "https://github.com/",
		"an address that isn't listed":     "https://1.1.1.1/",
		"the API by its name":              "https://kubernetes.default.svc.cluster.local/",
		"the pod's own address":            own,
		"the pod's loopback through awman": "http://host.awman.internal:3000/",
		"the same by awman's older name":   "http://host.builtin.internal:3000/",
	}
	all := maps.Clone(at.shut)
	maps.Copy(all, at.podOnly)
	for what, a := range all {
		scheme := "https://"
		if strings.HasSuffix(a, ":80") || strings.HasSuffix(a, ":8080") || strings.HasSuffix(a, "000") || strings.HasSuffix(a, ":9001") {
			scheme = "http://"
		}
		shut[what] = scheme + a + "/"
	}
	urls := []string{allowed}
	for _, url := range shut {
		urls = append(urls, url)
	}
	look := func(script string) string {
		// The thread gets the last line, so all is one.
		turn := p.submit(nil, "echo NAME > NAME.txt; { "+script+"; } | tr '\\n' ';'; echo")
		if p.ends(turn, answered) != "done" || len(turn.Said) == 0 {
			t.Fatalf("the turn found nothing out: %+v", *turn)
		}
		return turn.Said[len(turn.Said)-1]
	}
	open := opened(look("hostkit fetch " + strings.Join(urls, " ")))
	if len(open) != len(urls) {
		t.Fatalf("the guest tried %d of %d URLs: %v", len(open), len(urls), open)
	}
	for what, url := range shut {
		if open[url] {
			t.Errorf("an agent can reach %s: %s", what, url)
		}
	}
	if !open[allowed] {
		t.Errorf("an agent can't reach %s, which is allowed", allowed)
	}
	found := look("for f in /dev/kvm /run/awman /state /etc/awman /etc/botcore-awman /var/run/secrets; do [ ! -e $f ] || echo $f; done; find / -xdev -name api.sock 2>/dev/null; echo looked")
	if strings.Trim(found, "; ") != "looked" {
		t.Errorf("an agent sees files of the pod: %s", found)
	}
	p.settled()
}
