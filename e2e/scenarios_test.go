package e2e

import (
	"context"
	"encoding/base64"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

// both runs a scenario once for each way to install botcore.
func both(t *testing.T, scenario func(t *testing.T, mode string)) {
	for _, mode := range []string{plain, operator} {
		t.Run(mode, func(t *testing.T) { scenario(t, mode) })
	}
}

// The chart installs botcore into a namespace that enforces the restricted Pod Security
// Standard, and runners there answer turns.
func TestInstall(t *testing.T) {
	both(t, func(t *testing.T, mode string) {
		o := usual()
		o.typed = mode == operator
		o.init = true // as the guide says: the installation begins with "botcore init"
		s := install(t, mode, o)
		s.connected(2)
		s.load("steady=2&fragile=2&long=1&longms=2000" + typed(mode, 2))
		s.finish(allowed{})
		if n := restarts(s.pods.list("server")); n != 0 {
			t.Errorf("botcore was started again %d times", n)
		}
	})
}

// Without a name for the Secret of the installation key, the chart says how to make one. While
// the Secret isn't there, nothing starts, and the operator says why. Once it is, all starts by
// itself.
func TestNoInstallationKey(t *testing.T) {
	both(t, func(t *testing.T, mode string) {
		needCluster(t)
		s := prepare(t, "testnoinstallationkey-"+mode, mode)
		s.database()
		_, err := s.tryHelm("install", "installationKey.existingSecret.name=")
		if err == nil || !strings.Contains(err.Error(), "botcore init") || !strings.Contains(err.Error(), "create secret generic "+keySecret+" --from-file=key=FILE") {
			t.Fatalf("Helm doesn't say how to make the key: %v", err)
		}
		s.helm("install")
		if mode == operator {
			until(t, "the operator says that the Secret is missing", 2*time.Minute, func() (bool, error) {
				o, err := s.tryGet("botcore/" + s.name)
				if err != nil {
					return false, err
				}
				status, reason := o.condition("Degraded")
				return status == "True" && reason == "SecretMissing", fmt.Errorf("Degraded is %s (%s)", status, reason)
			})
		} else {
			s.steady(10 * time.Second)
		}
		if n := s.pods.ready("server"); n != 0 {
			t.Errorf("%d pods are ready without a key", n)
		}
		s.installationKey(keySecret)
		s.ready()
		s.connected(2)
	})
}

// A pod of botcore is deleted under load. It takes calls until the drain is over, its
// streams go on at the other pod, and no client notices.
func TestDrain(t *testing.T) {
	s := install(t, plain, usual())
	s.load("steady=10&fragile=4")
	for _, pod := range names(s.pods.list("server")) {
		began := time.Now()
		s.kubectl("delete", "pod", pod)
		took := time.Since(began)
		note(t, "%s was gone after %.1fs", pod, took.Seconds())
		// 10 seconds of BOTCORE_DRAIN_DELAY, and less than the 15 of BOTCORE_STOP_TIMEOUT.
		if took < 10*time.Second || took > 25*time.Second {
			t.Errorf("a drain of 10 seconds and a stop of 15 at most took %v", took)
		}
		until(t, "another pod is there", 2*time.Minute, func() (bool, error) { return s.pods.ready("server") == 2, nil })
		s.steady(5 * time.Second)
	}
	s.finish(allowed{})
}

// All pods are replaced under load, first by a restart and then by another version with the
// same tables. There are never fewer ready pods than there should be, and no client notices.
func TestRollingUpgrade(t *testing.T) {
	both(t, func(t *testing.T, mode string) {
		o := usual()
		o.typed = mode == operator
		s := install(t, mode, o)
		s.load("steady=10&fragile=4" + typed(mode, 4))
		before := names(s.pods.list("server"))

		s.pods.mark()
		began := time.Now()
		s.kubectl("rollout", "restart", "deployment/botcore")
		s.ready()
		note(t, "the restart took %.0fs", time.Since(began).Seconds())
		s.connected(2)

		began = time.Now()
		s.helm("upgrade", version(same)...)
		s.ready()
		note(t, "the upgrade took %.0fs", time.Since(began).Seconds())
		until(t, "the old pods are gone", time.Minute, func() (bool, error) { return len(s.pods.list("server")) == 2, nil })
		s.connected(2)
		s.steady(5 * time.Second)

		for _, p := range s.pods.list("server") {
			if name := p.str("metadata", "name"); slices.Contains(before, name) || !strings.HasSuffix(image(p), ":"+same) {
				t.Errorf("%s with %s is still there", name, image(p))
			}
		}
		if least, together := s.pods.since(); least < 2 {
			t.Errorf("at one time only %d pods were ready", least)
		} else if len(together) != 2 {
			t.Errorf("the two versions never ran side by side, only %v did", slices.Collect(maps.Keys(together)))
		}
		if mode == operator {
			if reasons := s.reasons(); slices.Contains(reasons, "Stopping") {
				t.Error("the operator stopped all instances, which it needn't have")
			}
		}
		s.finish(allowed{})
	})
}

// typed adds threads for the runner on the SDK for TypeScript, which is there with the operator.
func typed(mode string, threads int) string {
	if mode != operator {
		return ""
	}
	return fmt.Sprintf("&typed=%d", threads)
}

func image(p object) string {
	return object(p.at("spec", "containers").([]any)[0].(map[string]any)).str("image")
}

// reasons are those of all Events.
func (s *site) reasons() []string {
	s.t.Helper()
	var out []string
	for _, e := range items(s.get("events.events.k8s.io")) {
		out = append(out, e.str("reason"))
	}
	return out
}

func (s *site) tablesVersion() int {
	s.t.Helper()
	return s.count("SELECT max(version) FROM botcore_schema")
}

// An upgrade to a version with other tables. Everything stops for it, but no turn is lost
// or done twice. Going back is refused and changes nothing.
func TestTables(t *testing.T) {
	both(t, func(t *testing.T, mode string) {
		s := install(t, mode, usual())
		s.load("steady=10&fragile=4")
		old := s.tablesVersion()
		s.pods.mark()

		began := time.Now()
		if mode == operator {
			s.helm("upgrade", version(newer)...)
			s.ready()
			for _, want := range []string{"Stopping", "MigrationStarted", "Migrated"} {
				if !slices.Contains(s.reasons(), want) {
					t.Errorf("there is no Event with the reason %s", want)
				}
			}
		} else {
			s.forgotten(newer, old, "stop every instance")
			if n := s.order("stats").Errors; n != 0 {
				t.Errorf("a refused upgrade made %d calls of clients fail", n)
			}
			began = time.Now()
			// The steps of docs/kubernetes.md.
			s.kubectl("scale", "deploy/botcore", "--replicas=0")
			s.kubectl("wait", "--for=delete", "pod", "--timeout=2m", "-l", "app.kubernetes.io/instance=botcore,app.kubernetes.io/component=server")
			s.helm("upgrade", version(newer)...)
			s.kubectl("scale", "deploy/botcore", "--replicas=2")
			s.ready()
		}
		note(t, "the upgrade took %.0fs", time.Since(began).Seconds())
		if now := s.tablesVersion(); now != old+1 {
			t.Errorf("the tables have version %d after an upgrade from %d", now, old)
		}
		if _, together := s.pods.since(); len(together) > 0 {
			t.Errorf("versions with different tables ran at the same time: %v", slices.Collect(maps.Keys(together)))
		}
		s.steady(10 * time.Second)
		interrupted := s.order("stats").Errors

		// Back to the version before.
		s.pods.mark()
		if mode == operator {
			before := names(s.pods.list("server"))
			s.helm("upgrade", "image.tag=v1")
			until(t, "the operator refuses the downgrade", 3*time.Minute, func() (bool, error) {
				b, err := s.tryGet("botcore/botcore")
				_, reason := b.condition("Degraded")
				return reason == "DowngradeRefused", err
			})
			s.steady(10 * time.Second)
			if now := names(s.pods.list("server")); !slices.Equal(before, now) {
				t.Errorf("a refused downgrade replaced %v by %v", before, now)
			}
			s.helm("upgrade", version(newer)...)
			s.ready()
		} else {
			s.forgotten("v1", old+1, "a schema never goes back")
		}
		if least, _ := s.pods.since(); least < 2 {
			t.Errorf("a refused downgrade left only %d pods ready", least)
		}
		if n := s.order("stats").Errors; n != interrupted {
			t.Errorf("a refused downgrade made %d calls of clients fail", n-interrupted)
		}
		s.finish(allowed{errors: true, lost: true, attempts: true, submit: downSubmit, silence: downSilence})
	})
}

// forgotten tries an upgrade of a plain installation that must not work, and checks that it
// has changed nothing and that the log of the Job says why.
func (s *site) forgotten(tag string, tables int, why string) {
	s.t.Helper()
	before := names(s.pods.list("server"))
	if _, err := s.tryHelm("upgrade", version(tag)...); err == nil {
		s.t.Fatalf("an upgrade to version %s went through", tag)
	}
	if now := s.tablesVersion(); now != tables {
		s.t.Errorf("a refused upgrade changed the tables from %d to %d", tables, now)
	}
	if now := names(s.pods.list("server")); !slices.Equal(before, now) {
		s.t.Errorf("a refused upgrade replaced %v by %v", before, now)
	}
	if log := s.kubectl("logs", "job/botcore-migrate"); !strings.Contains(log, why) {
		s.t.Errorf("the Job doesn't say why: %s", log)
	}
}

// Runners come and go under load, down to none and back. Turns that run then are finished
// or handed back, and none of them counts that as an attempt.
func TestRunnerScaling(t *testing.T) {
	o := usual()
	scaling := func(max int) object {
		return object{"mode": "Operator", "min": 0, "max": max, "scaleDownAfterSeconds": 15}
	}
	o.pool = scaling(3)
	o.grace = 20 // so a turn that is running has 10 seconds to end
	s := install(t, operator, o)
	until(t, "no runner runs while there is nothing to do", 2*time.Minute, func() (bool, error) {
		p, err := s.tryGet("deployment/agents-runner")
		return err == nil && p.num("spec", "replicas") == 0 && len(s.pods.list("runner")) == 0, err
	})
	runners := func(n int) {
		t.Helper()
		until(t, fmt.Sprintf("there are %d runners", n), 3*time.Minute, func() (bool, error) {
			return s.pods.ready("runner") == n && len(s.pods.list("runner")) == n, nil
		})
	}

	began := time.Now()
	s.load("steady=10&fragile=6&long=14&longms=25000")
	note(t, "10 turns were answered %.0fs after the first came to an empty pool", time.Since(began).Seconds())
	runners(3)
	s.steady(10 * time.Second) // long turns are in the middle of it
	s.patch("runnerpool/agents", object{"scaling": scaling(1)})
	runners(1)
	s.steady(5 * time.Second)
	s.patch("runnerpool/agents", object{"scaling": object{"mode": "None", "min": 0, "max": 3}})
	runners(0)
	if n := s.count("SELECT coalesce(sum(handbacks), 0) FROM turns"); n == 0 {
		t.Error("no turn was handed back, so this has shown nothing")
	} else {
		note(t, "turns were handed back %d times", n)
	}
	s.patch("runnerpool/agents", object{"scaling": scaling(3)})
	until(t, "runners come back for the turns that wait", 2*time.Minute, func() (bool, error) { return s.pods.ready("runner") > 0, nil })
	s.finish(allowed{silence: fromZero})
	runners(0)

	began = time.Now()
	s.load("steady=2&fragile=2")
	note(t, "10 turns were answered %.0fs after the first came to an empty pool", time.Since(began).Seconds())
	s.finish(allowed{silence: fromZero})
}

// botcore goes from one pod to four and back under load.
func TestServerScaling(t *testing.T) {
	both(t, func(t *testing.T, mode string) {
		o := usual()
		o.sets = []string{"autoscaling.enabled=false", "replicas=1"}
		s := install(t, mode, o)
		s.load("steady=10&fragile=4")
		for _, n := range []int{4, 1} {
			if mode == operator {
				s.helm("upgrade", fmt.Sprintf("replicas=%d", n))
			} else {
				s.kubectl("scale", "deployment/botcore", fmt.Sprintf("--replicas=%d", n))
			}
			until(t, fmt.Sprintf("there are %d pods", n), 3*time.Minute, func() (bool, error) {
				return s.pods.ready("server") == n && len(s.pods.list("server")) == n, nil
			})
			s.connected(n)
			s.steady(10 * time.Second)
		}
		s.finish(allowed{})
	})
}

// Both nodes with pods of botcore and runners are drained under load, one after the other.
// The second one has all of them by then, so the PodDisruptionBudget has to hold.
func TestNodeDrain(t *testing.T) {
	s := install(t, operator, usual())
	s.load("steady=10&fragile=4")
	for _, node := range []string{clusterName + "-worker", clusterName + "-worker2"} {
		s.pods.mark()
		began := time.Now()
		s.kubectl("cordon", node)
		t.Cleanup(func() { kubectl(context.Background(), "uncordon", node) })
		s.kubectl("drain", node, "--ignore-daemonsets", "--delete-emptydir-data", "--timeout=5m")
		note(t, "the drain of %s took %.0fs", node, time.Since(began).Seconds())
		until(t, "everything runs on the other node", 3*time.Minute, func() (bool, error) {
			return s.pods.ready("server") == 2 && s.pods.ready("runner") >= 2 && s.pods.ready("operator") == 1, nil
		})
		if least, _ := s.pods.since(); least < 1 {
			t.Error("at one time no pod of botcore was ready, although the PodDisruptionBudget allows one to be missing")
		}
		for _, p := range slices.Concat(s.pods.list("server"), s.pods.list("runner")) {
			if p.str("spec", "nodeName") == node && p.at("metadata", "deletionTimestamp") == nil {
				t.Errorf("%s is still on %s", p.str("metadata", "name"), node)
			}
		}
		s.kubectl("uncordon", node)
	}
	s.settled("botcore/botcore")
	s.settled("runnerpool/agents")
	s.finish(allowed{})
}

// generation is that of the store, which goes up when its history may have changed.
func (s *site) generation() string {
	s.t.Helper()
	return s.sql("SELECT generation FROM feed")
}

// Postgres goes away under load: it is restarted, it crashes, and then it is gone for longer
// than a lease lasts. The pods say that they aren't ready, are not restarted for it, and go on
// by themselves. Only the last one may cost turns, and only those that nobody may go on with.
func TestPostgresRestart(t *testing.T) {
	s := install(t, operator, usual())
	s.load("steady=10&fragile=4")
	pods := names(s.pods.list("server"))
	back := func() {
		t.Helper()
		s.kubectl("rollout", "status", "statefulset/botcore-postgres", "--timeout=180s")
		began, before := time.Now(), 0
		until(t, "botcore answers turns again", 2*time.Minute, func() (bool, error) {
			done := s.order("stats").Ended["done"]
			if before == 0 {
				before = done
			}
			return done > before+10 && s.pods.ready("server") == 2, nil
		})
		note(t, "that was %.0fs after Postgres was ready", time.Since(began).Seconds())
	}

	generation := s.generation()
	s.kubectl("delete", "pod", "botcore-postgres-0")
	back()
	if now := s.generation(); now != generation {
		t.Errorf("a restart changed the generation from %s to %s", generation, now)
	}

	// One of its processes is killed, which ends all sessions and has it go through its log.
	s.kubectl("exec", "botcore-postgres-0", "--", "bash", "-c", "kill -9 "+s.sql("SELECT pid FROM pg_stat_activity WHERE backend_type = 'checkpointer'"))
	time.Sleep(3 * time.Second)
	back()
	until(t, "the generation has gone up", time.Minute, func() (bool, error) { return s.generation() != generation, nil })
	generation = s.generation()
	s.steady(15 * time.Second)
	if now := s.generation(); now != generation {
		t.Errorf("one crash raised the generation twice, to %s and to %s", generation, now)
	}
	if rep := s.order("stats"); len(rep.Failed) > 0 {
		t.Errorf("turns failed although Postgres was away for a moment only: %v", rep.Failed)
	} else {
		note(t, "after a restart and a crash: %d turns submitted, %v, %d errors for clients, %d reloads", rep.Submitted, rep.Ended, rep.Errors, rep.Reloads)
	}

	s.kubectl("scale", "statefulset/botcore-postgres", "--replicas=0")
	until(t, "no pod says that it is ready", time.Minute, func() (bool, error) { return s.pods.ready("server") == 0, nil })
	s.steady(30 * time.Second)
	s.kubectl("scale", "statefulset/botcore-postgres", "--replicas=1")
	back()

	if n := restarts(s.pods.list("server")); n != 0 {
		t.Errorf("botcore was started again %d times, which doesn't help a database that is away", n)
	}
	if now := names(s.pods.list("server")); !slices.Equal(pods, now) {
		t.Errorf("the pods of botcore %v were replaced by %v", pods, now)
	}
	s.settled("botcore/botcore")
	// The crash raised the generation once, so each reader had to read again once.
	s.finish(allowed{errors: true, lost: true, attempts: true, submit: downSubmit, silence: downSilence, reloads: 3})
}

// A suspended botcore has no pods. If its tables are newer than its image when it comes back,
// as after a restore, it stays away and says why.
func TestSuspend(t *testing.T) {
	s := install(t, operator, usual())
	suspend := func(on bool) { s.patch("botcore/botcore", object{"suspend": on}) }
	suspended := func() {
		t.Helper()
		suspend(true)
		until(t, "botcore is suspended", 2*time.Minute, func() (bool, error) {
			b, err := s.tryGet("botcore/botcore")
			return b.str("status", "phase") == "Suspended" && len(s.pods.list("server")) == 0, err
		})
	}

	suspended()
	s.sql("INSERT INTO botcore_schema (version) VALUES (9999)")
	suspend(false)
	until(t, "the operator refuses to go below the tables", 2*time.Minute, func() (bool, error) {
		b, err := s.tryGet("botcore/botcore")
		_, reason := b.condition("Degraded")
		return reason == "DowngradeRefused", err
	})
	if n := len(s.pods.list("server")); n != 0 {
		t.Errorf("there are %d pods of botcore on tables that are too new", n)
	}

	s.sql("DELETE FROM botcore_schema WHERE version = 9999")
	suspended()
	suspend(false)
	s.settled("botcore/botcore")
	s.load("steady=2&fragile=2")
	s.finish(allowed{})
}

// secret is a token out of a Secret.
func (s *site) secret(name string) string {
	s.t.Helper()
	b, err := base64.StdEncoding.DecodeString(s.get("secret", name).str("data", "token"))
	must(s.t, err)
	return string(b)
}

// says is what a botcore answers to a token.
func (s *site) says(url, token string) string {
	s.t.Helper()
	out, err := kubectlIn(s.t.Context(), []byte(token), "exec", "-i", "-n", s.ns, "load", "--", "/agents", "call", url)
	must(s.t, err)
	return out
}

// Tokens are rotated under load while the operator is killed again and again, and a Secret is
// deleted by hand. Nobody is refused who takes the new token, and the old one stops working.
func TestTokenRotation(t *testing.T) {
	s := install(t, operator, usual())
	s.load("steady=10&fragile=4")
	const here = "http://botcore:8080"
	first, runner := s.secret("shop"), names(s.pods.list("runner"))

	s.patch("botcoretoken/shop", object{"rotation": "1"})
	s.patch("botcoretoken/agents-runner", object{"rotation": "1"})
	for range 4 {
		s.kubectl("delete", "pods", "-l", "app.kubernetes.io/component=operator", "--grace-period=1", "--wait=false")
		s.steady(4 * time.Second)
	}
	renewed := func(old string) string {
		t.Helper()
		now := old
		until(t, "the Secret has a new token", 2*time.Minute, func() (bool, error) {
			o, err := s.tryGet("secret", "shop")
			if err != nil {
				return false, err
			}
			b, err := base64.StdEncoding.DecodeString(o.str("data", "token"))
			now = string(b)
			return now != old && now != "", err
		})
		// The kubelet brings it into the pod within a minute or so, and at once if the pod
		// itself changes.
		s.kubectl("annotate", "--overwrite", "pod", "load", "e2e/now="+time.Now().Format("150405.000"))
		return now
	}
	second := renewed(first)
	if got := s.says(here, second); got != "welcome" {
		t.Errorf("the new token doesn't work: %s", got)
	}
	until(t, "the old token is refused", 3*time.Minute, func() (bool, error) { return s.says(here, first) == "denied", nil })
	until(t, "the runners have been replaced", 3*time.Minute, func() (bool, error) {
		now := names(s.pods.list("runner"))
		return len(now) == 2 && !slices.ContainsFunc(now, func(p string) bool { return slices.Contains(runner, p) }), nil
	})

	s.kubectl("delete", "secret", "shop")
	third := renewed(second)
	until(t, "the token of the deleted Secret is refused", 3*time.Minute, func() (bool, error) {
		return s.says(here, second) == "denied", nil
	})
	if got := s.says(here, third); got != "welcome" {
		t.Errorf("the token after that doesn't work: %s", got)
	}
	for _, token := range []string{"shop", "agents-runner"} {
		s.settled("botcoretoken/" + token)
	}
	// One for each of the two, and the old one of the runners, which works for as long as their
	// pods can take to end. A crash left none behind.
	if n := s.count("SELECT count(*) FROM tokens WHERE revoked_at IS NULL"); n != 3 {
		t.Errorf("%d tokens are valid, and 3 should be", n)
	}
	s.finish(allowed{})
}

// Two installations in two namespaces, one with the operator and one without, and a third in
// the database of the second one. Each has its own turns, tokens and tables, and the end of
// one is nothing to the others.
func TestTwoInstallations(t *testing.T) {
	small := usual()
	small.sets = []string{"autoscaling.enabled=false", "replicas=1", "database.poolSize=4", "database.maxConnections=50"}
	a := install(t, operator, usual())
	// The namespace is that of the test, so the second one is a test of its own.
	t.Run("second", func(t *testing.T) {
		b := install(t, plain, small)
		b.kubectl("exec", "botcore-postgres-0", "--", "psql", "-h", "127.0.0.1", "-U", "botcore", "-c", "CREATE SCHEMA third")
		c := *b
		c.name = "third-botcore"
		c.sets = append(slices.Clone(small.sets), "database.schema=third", "installationKey.existingSecret.name=third-key")
		c.installationKey("third-key")
		c.helm("install")
		c.ready()

		a.load("steady=6&fragile=2")
		b.load("steady=6&fragile=2")
		urlA, urlB, urlC := "http://botcore."+a.ns+":8080", "http://botcore:8080", "http://third-botcore:8080"
		tokenA, tokenB := a.secret("shop"), b.secret("shop")
		for _, q := range []struct{ url, token, want string }{{urlA, tokenA, "welcome"}, {urlB, tokenB, "welcome"},
			{urlA, tokenB, "denied"}, {urlB, tokenA, "denied"}, {urlC, tokenB, "denied"}} {
			if got := b.says(q.url, q.token); got != q.want {
				t.Errorf("%s says %q and not %q", q.url, got, q.want)
			}
		}
		if n := b.count("SELECT count(*) FROM third.threads"); n != 0 {
			t.Errorf("the third installation has %d threads of the second", n)
		}
		t.Run("policies", func(t *testing.T) { policies(t, a) })

		if out, err := command(t.Context(), nil, env("HELM", "helm"), "uninstall", c.name, "-n", c.ns); err != nil {
			t.Error(out, err)
		}
		b.finish(allowed{})
	})
	a.steady(20 * time.Second) // the second one is removed now
	a.finish(allowed{})
}

// policies checks who can connect to what.
func policies(t *testing.T, s *site) {
	if !enforced {
		t.Skip("the network of this cluster doesn't enforce NetworkPolicies")
	}
	address := func(component string) string {
		for _, p := range s.pods.list(component) {
			if working(p) {
				return p.str("status", "podIP")
			}
		}
		t.Fatalf("there is no %s", component)
		return ""
	}
	api, ops, bus := address("server")+":8080", address("server")+":9090", address("server")+":6222"
	database := s.get("pod", "botcore-postgres-0").str("status", "podIP") + ":5432"
	of := func(component, instance string) object {
		return object{"app.kubernetes.io/name": "botcore", "app.kubernetes.io/component": component, "app.kubernetes.io/instance": instance}
	}
	const elsewhere = "e2e-elsewhere"
	must(t, apply(t.Context(), elsewhere, namespace(elsewhere)))
	t.Cleanup(func() { kubectl(context.Background(), "delete", "namespace", elsewhere, "--wait=false") })
	for _, c := range []struct {
		who                     string
		ns                      string
		labels                  object
		api, ops, bus, database bool
	}{
		{"somebody in another namespace", elsewhere, object{"app": "probe"}, true, false, false, false},
		{"somebody in the same namespace", s.ns, object{"app": "probe"}, true, false, false, false},
		{"a migration", s.ns, of("migrate", "e2e"), true, false, false, true},
		{"a runner", s.ns, of("runner", "agents"), true, false, false, false},
		{"an instance of another installation", elsewhere, of("server", "botcore"), true, false, false, false},
		{"another installation in the same namespace", s.ns, of("server", "other"), true, false, false, true},
	} {
		got, err := probe(t.Context(), c.ns, c.labels, api, ops, bus, database)
		must(t, err)
		if want := map[string]bool{api: c.api, ops: c.ops, bus: c.bus, database: c.database}; !maps.Equal(got, want) {
			t.Errorf("%s reaches %v, and should reach %v (the API, the metrics, the bus, the database)", c.who, got, want)
		}
	}
}

// everything lists all that is in the namespace, but for Events and what comes and goes
// with something else.
func (s *site) everything() []string {
	s.t.Helper()
	kinds := s.kubectl("api-resources", "--namespaced", "--verbs=list", "-o", "name")
	var list []string
	for _, k := range strings.Fields(kinds) {
		if !strings.HasPrefix(k, "events") && !strings.HasPrefix(k, "endpoint") && k != "pods.metrics.k8s.io" {
			list = append(list, k)
		}
	}
	return strings.Fields(s.kubectl("get", strings.Join(list, ","), "-o", "name"))
}

// After an uninstall there is what the guide says and nothing else: the database, what
// people made themselves, the definitions, and with the operator its Lease.
func TestUninstall(t *testing.T) {
	both(t, func(t *testing.T, mode string) {
		needCluster(t)
		s := prepare(t, "testuninstall-"+mode, mode)
		s.installationKey(keySecret)
		s.database()
		before := s.everything()
		s.helm("install")
		s.ready()
		s.clients()
		s.runners(usual())
		s.load("steady=2&fragile=2")
		rep := s.finish(allowed{})

		if out, err := command(t.Context(), nil, env("HELM", "helm"), "uninstall", "botcore", "-n", s.ns); err != nil {
			t.Fatal(out, err)
		}
		var ours []string
		if mode == operator {
			ours = []string{"lease.coordination.k8s.io/botcore-operator.botcore.prettysmart.dev"}
		} else {
			// Without the operator, the runners and the tokens are ours.
			s.kubectl("delete", "deployment", "echo-runner")
			ours = []string{"secret/shop", "secret/echo-runner"}
		}
		s.kubectl("delete", "pod,service", "load")
		var left []string
		until(t, "everything else is gone", 2*time.Minute, func() (bool, error) {
			left = slices.DeleteFunc(s.everything(), func(o string) bool { return slices.Contains(before, o) || slices.Contains(ours, o) })
			return len(left) == 0, fmt.Errorf("these are left: %v", left)
		})
		for _, o := range slices.Concat(before, ours) {
			s.kubectl("get", o)
		}
		if n := strings.Count(s.kubectl("get", "crd", "-o", "name"), "botcore.prettysmart.dev"); n != 3 {
			t.Errorf("%d of the 3 definitions are left", n)
		}
		if n := s.count("SELECT count(*) FROM turns"); n != rep.Submitted {
			t.Errorf("the database has %d of %d turns", n, rep.Submitted)
		}
		// Nobody can use the tokens of the operator any more. Those made by hand are for
		// people to revoke.
		if n := s.count("SELECT count(*) FROM tokens WHERE revoked_at IS NULL"); mode == operator && n != 0 {
			t.Errorf("%d tokens of the operator are still valid", n)
		}
	})
}
