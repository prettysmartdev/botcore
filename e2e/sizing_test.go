package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestSizing measures what one pod of botcore does and takes, for "Sizing" in
// docs/kubernetes.md. It compares nothing, and what it prints depends on the machine, on which
// Postgres, the runners and the clients run as well. So it only runs with E2E_SIZING=1.
func TestSizing(t *testing.T) {
	if os.Getenv("E2E_SIZING") != "1" {
		t.Skip("measures, and checks no more than the others do: set E2E_SIZING=1")
	}
	o := usual()
	o.sets = []string{"autoscaling.enabled=false", "replicas=1"}
	o.slots = 100
	s := install(t, plain, o)
	s.steady(20 * time.Second)
	idle := s.usage()
	note(t, "SIZING idle: %.0f MiB, %d connections", idle.memory, idle.connections)
	for _, threads := range []int{10, 25, 50, 100, 200} {
		// Turns of a second on average with two steps, and each thread always has some that wait.
		before := s.order(fmt.Sprintf("start?steady=%d&fragile=0&ms=1000&pause=500", threads))
		s.steady(15 * time.Second)
		first, done, began := s.usage(), s.order("stats").Ended["done"], time.Now()
		most := first
		for range 10 {
			s.steady(3 * time.Second)
			now := s.usage()
			now.memory, now.connections = max(most.memory, now.memory), max(most.connections, now.connections)
			most = now
		}
		rate := float64(s.order("stats").Ended["done"]-done) / time.Since(began).Seconds()
		cores := (most.cpu - first.cpu) / most.at.Sub(first.at).Seconds()
		rep := s.order("stop?wait=240")
		note(t, "SIZING %d threads: %.1f turns/s, %.2f cores, %.1f ms of CPU for a turn, %.0f MiB at most, %d connections at most; Postgres %.2f cores, the machine %.0f%% busy; submits so far p50 %dms p99 %dms",
			threads, rate, cores, 1000*cores/rate, most.memory, most.connections, (most.postgres-first.postgres)/most.at.Sub(first.at).Seconds(),
			100*(most.busy-first.busy)/(most.all-first.all), rep.SubmitP50, rep.SubmitP99)
		if len(rep.Wrong) > 0 {
			t.Error(rep.Wrong)
		}
		if n := rep.Errors - before.Errors; n > 0 {
			note(t, "SIZING that was too much: %d calls failed, such as %q", n, rep.Failures[len(rep.Failures)-1].Text)
			break
		}
	}
}

type usage struct {
	at          time.Time
	cpu         float64 // seconds since the pod began
	memory      float64 // MiB that can't be taken away from it
	connections int
	postgres    float64 // seconds of CPU that Postgres took
	busy, all   float64 // time of all processors of this machine, on Linux
}

// usage is what the only pod of botcore takes now, as its kubelet says.
func (s *site) usage() usage {
	s.t.Helper()
	pod := s.pods.list("server")[0]
	u := s.stats(pod)
	u.connections = s.count("SELECT count(*) FROM pg_stat_activity WHERE client_addr = '" + pod.str("status", "podIP") + "'")
	u.postgres = s.stats(s.get("pod", "botcore-postgres-0")).cpu
	b, _ := os.ReadFile("/proc/stat")
	line, _, _ := strings.Cut(string(b), "\n")
	for i, f := range strings.Fields(line) {
		// user, nice, system, idle, iowait, irq, softirq, steal; the guests are in user
		if n, err := strconv.ParseFloat(f, 64); err == nil && i <= 8 {
			u.all += n
			if i != 4 && i != 5 {
				u.busy += n
			}
		}
	}
	return u
}

func (s *site) stats(pod object) usage {
	s.t.Helper()
	var stats struct {
		Pods []struct {
			PodRef struct{ Name, Namespace string }
			CPU    struct {
				Time                 time.Time
				UsageCoreNanoSeconds float64
			}
			Memory struct{ WorkingSetBytes float64 }
		}
	}
	must(s.t, json.Unmarshal([]byte(s.kubectl("get", "--raw", "/api/v1/nodes/"+pod.str("spec", "nodeName")+"/proxy/stats/summary")), &stats))
	for _, p := range stats.Pods {
		if p.PodRef.Name == pod.str("metadata", "name") && p.PodRef.Namespace == s.ns {
			return usage{at: p.CPU.Time, cpu: p.CPU.UsageCoreNanoSeconds / 1e9, memory: p.Memory.WorkingSetBytes / (1 << 20)}
		}
	}
	s.t.Fatalf("the kubelet doesn't know %s", pod.str("metadata", "name"))
	return usage{}
}
