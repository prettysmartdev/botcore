// Package observability checks deploy/observability: that the dashboard and the alerts
// ask for metrics that botcore has, with labels that they have, and that the alerts
// come when they should. It has only tests.
//
// It is a module of its own that isn't in go.work. The language of Prometheus comes
// with much of Prometheus, and in the workspace that would change the versions that
// botcore itself is built with here. `make observability` runs it.
package observability
