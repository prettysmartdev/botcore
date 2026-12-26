// Package cost has only tests, which measure what telemetry costs. They send spans and
// write /metrics as cmd/botcore does. In a package that others import, tests like these
// would put the modules that do that into the go.sum of every program with botcore in it.
package cost
