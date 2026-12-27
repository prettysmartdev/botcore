// Package e2e is the end-to-end suite for Kubernetes. It makes a cluster with kind,
// installs botcore there with the Helm chart of the working tree, has runners and a load
// generator work through it, and does to it what happens to an installation: upgrades,
// restarts, nodes that are drained, a database that goes away.
//
// `make e2e` builds the images and runs it. The tests skip without
// BOTCORE_TEST_KIND=1, which that sets. Each test installs what it needs in a namespace of
// its own, so any of them can run alone.
//
// What must hold is checked from three sides: by the load generator, which knows every turn
// that it submitted and every event that its readers got; by a ledger outside of botcore,
// in which the runners write what they do; and in botcore's own tables. See cmd/agents.
//
// Not tried are a Postgres that fails over to a standby, streams through an Ingress or a
// gateway, and what others bring, such as Argo CD, KEDA and cert-manager.
package e2e
