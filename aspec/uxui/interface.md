# User Interface

botcore has no graphical interface. It is used through the SDK and the CLI in [`cli.md`](cli.md).

Front ends are built by its users. The SDK supports them with:
- The BFF part, which serves events to browsers over server-sent events.
- The `/browser` package, with event types and an SSE reader that resumes by itself.
- Two formats: native, which keeps everything including thread trees, and AG-UI, which existing chat components can read.

Machine use:
- Every operation is available through the API. Nothing is only in the CLI except migration, tokens and the store generation.
