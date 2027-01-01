# Project status

botcore is in early alpha, and nothing is released yet.

## What works

- durable turns on Postgres or SQLite with the built-in queue
- botcore as a service or embedded in a Go program
- submit within an app's own transaction
- an outbox for jobs to your app's queues
- bots, refs, pause and restore
- runners in Go and TypeScript with custom, Open Responses and ACP runtimes.

Apps submit input and follow a single thread, a thread tree (made up of a parent thread and subthreads), or a tenant. Updates are live with the client in Go and TypeScript at every instance. The instances of a service find each other in Postgres and connect directly, with nothing else to run. Access is handled by tokens and grants.

botcore is observable using OpenTelemetry via traces and metrics, with [a dashboard and alerts](../deploy/observability/).

botcore also provides helpers for building BFFs in Go and TypeScript and for webapps via `@botcore/sdk/browser`. A conformance suite holds both SDKs to the same behaviour.

## What isn't there yet

- an SDK for Rust
- Google AX builtin runner
- bridges to pg-boss, DBOS and River
- selecting threads by label
- input that interrupts a turn.

[`aspec/`](../aspec/) describes the finished system and marks what is planned, and the [issues](https://github.com/prettysmartdev/botcore/issues) track planned work and upcoming milestones.
