# User Interface

botcore has no graphical interface. It is used through the SDK and the CLI in [`cli.md`](cli.md).

For people who develop or operate, there is a view in the terminal: `botcore dev` shows it, and `botcore tui` does for any botcore. It lists threads and runners, follows a thread live, submits, answers, cancels and deletes. It uses the client part of the Go SDK and nothing else, so it can do nothing that a program of yours can't. [`cli.md`](cli.md) says what it shows.

Front ends are built by its users. The SDK supports them with:
- The BFF part. It takes input and serves events to browsers over server-sent events, on the app's own origin and under a grant that the app makes from its login. It has no framework: in Go it is an `http.Handler`, and in TypeScript a function from a standard `Request` to a `Response`, with an adapter for Node's `http`. Creating and deleting threads stays with the app.
- `/browser` of the npm package, with event types and a reader that connects again and resumes by itself. It drops what comes twice, puts a step's early and stored text together, and says when a page has to load its threads again. It works with the BFF of every language.
- Two formats: native, which keeps everything including thread trees, and AG-UI (planned), which existing chat components can read. The native one, with its requests, is in [`apis.md`](../architecture/apis.md).

The reader uses `fetch` and not the browser's `EventSource`. That one gives up for good on any answer but 200, doesn't say which one it was, can't send a saved cursor as a header, and doesn't notice a dead connection. The format works with it all the same.

A browser has at most six connections to one origin over HTTP/1.1, over all its tabs, and an open stream takes one. So a page follows all of its threads with one stream, and an app that people open in many tabs is served over HTTP/2.

Machine use:
- Every operation is available through the API. Nothing is only in the CLI except migration, tokens and the store generation.
