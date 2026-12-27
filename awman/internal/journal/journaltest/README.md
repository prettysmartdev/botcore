# journaltest

Helpers for the tests of package `journal`. None of this is in a program that is shipped.

- `File` is a `journal.Log` that keeps a run in a file. Each record is on disk before it is acted on.
- `Service` behaves like the example service of aw's repository, `examples/journal-service.rs`: any token starts a run, `trip.2` carries on the conversation of `trip.1`, and `GET /requests/<key>` answers with a model call's whole request. Package `journal` makes every decision about a call.
- `cmd/journal-service` is that service as a program. It takes the example's arguments, a directory and an address, and prints `listening on http://ADDR`.

## aw's own tests against package journal

aw has tests that kill an agent and start it again, with the example service as a process beside it. `TestAwsOwnTests` runs them with this program in the example's place:

```sh
cd awman
BOTCORE_TEST_AW=/path/to/aw go test -count=1 -v -run TestAwsOwnTests ./internal/journal/journaltest
```

Without `BOTCORE_TEST_AW` the test is skipped. The checkout has to be built first, with the example service in it:

```sh
make guest && cargo build -p aw -p aw-test
```

The test puts its program at `target/debug/journal-service` and runs `cargo test -p aw --test journal`. It must not run the tests of the whole workspace, because cargo would build the example again. Afterwards the example is back. If the test is killed before that, the example is at `target/debug/journal-service.example`, and the next run of the test puts it back.
