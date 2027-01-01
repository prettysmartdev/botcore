//go:build unix

// Package testkit is for tests that run whole processes: a botcore, runners, and
// a database for them. The conformance suite and the tests of the example use it.
// It is never published, and it knows botcore only as a program: it imports
// nothing of this repository's.
//
// Two test runs on one machine don't disturb each other, also if one of them was
// interrupted and left processes behind:
//
//   - Reserve gives a botcore an address that no other program can get while the
//     test runs, also while botcore is down.
//   - Token gives each deployment a token of its own, so a runner that finds another
//     deployment behind the address it knows is refused there.
//   - Start gives each process a standard input that ends with this one, so a runner
//     can notice that, and kills what is still running on SIGINT and SIGTERM.
//
// Every botcore needs an installation key. Serve gives it one, the same for all on one
// database, so a test names none.
package testkit
