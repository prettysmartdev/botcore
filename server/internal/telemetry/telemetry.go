// Package telemetry is the one place that names what botcore measures: every
// metric with its labels, and every span with its attributes. The layers get a
// *Metrics and a *Tracer from the command layer and call their methods. They use
// only the API of OpenTelemetry here. What becomes of the data is the business of
// whoever made the providers: the botcore binary, or the program that embeds
// botcore.
//
// A nil *Metrics and a nil *Tracer are off. All methods work on them, do nothing
// and allocate nothing. So nobody asks whether telemetry is on.
//
// # To add a metric
//
//  1. Add a field to Metrics, and a line to build that names it: the full name with
//     botcore_ in front and _total, _seconds or _bytes at the end, the unit, one
//     sentence of help, and its labels.
//  2. Add a method that records it. It takes the values of the labels as arguments
//     and begins with "if m == nil". A tenant goes through m.labels, which leaves
//     it out if the operator wants that. A runtime goes through m.runtime. The two
//     make identifiers of the names, see IDs, because /metrics needs no token.
//  3. Call the method where the event is certain: after the commit, not in the
//     transaction, and never while a lock is held.
//  4. Add a line to the table in aspec/devops/operations.md. A test compares the
//     two, and another one checks that names and labels keep the rules.
//  5. Add it to an event in command/metrics_test.go, which makes it happen.
//
// A label has few values, and never the id of a thread, a turn, a runner or a
// token. A gauge that is observed, such as the connections, is read during a
// scrape. So its function reads memory only. What only the database knows is asked
// by a loop that keeps the answer: engine.sampling, which gives it to Observe.
//
// # To add a span
//
//  1. Add a constant to the names of the spans in trace.go, and to SpanNames.
//  2. Get the context that it goes under. For work on a turn, that is
//     Resume(ctx, turn.Trace), whatever instance does it.
//  3. For a write to a turn, take Tracer.Now before it, and after the commit call
//     Tracer.Since and end the span at once. So a span never says what was not
//     stored, and no write waits for one. Tracer.Start is for work that stores
//     nothing. None stays open while a turn waits. For the time in the queue there is
//     Tracer.Record. Work that belongs to no turn begins with Tracer.Background.
//  4. What it says about itself is a field of Attrs. A new field needs a key there.
//     It is an id, a number or one of a few words. It is never input, output, a
//     result, a ref, a token, a grant or the text of an error. Nor is it a name that
//     somebody has chosen, such as the key of a step or a tier of a scope. For the
//     names of tenants, runtimes and runners Attrs makes identifiers, see IDs.
//
// Start makes no span if the context has none that it could belong to. So a turn
// from before tracing was on has no spans, instead of many that nobody can connect.
// Whether a turn is traced is decided at its submit, and stored in its Trace. Every
// instance goes by that.
package telemetry

// scope names the code that the data comes from.
const scope = "github.com/prettysmartdev/botcore/server"
