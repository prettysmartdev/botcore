Answers of awman 0.15.3, recorded from a debug build that ran with a script in
place of `docker`. Paths and the repository's address were changed, and the long
lists of the agent's credential routes and of setup steps were taken out.

| File | What it is | Where awman makes it |
| --- | --- | --- |
| `server.json` | the daemon's address | `src/data/fs/daemon_sidecar.rs` |
| `status.json` | `GET /v1/status` | `src/command/daemon_api/core.rs` |
| `sessions.json` | `GET /v1/worker/sessions` | `src/frontend/api/routes.rs` |
| `command_*.json` | `GET /v1/worker/commands/{id}` | `src/frontend/api/routes.rs`, `src/data/fs/api_db.rs` |
| `events.sse` | `GET /v1/worker/commands/{id}/events` | `src/frontend/api/routes.rs`, `src/data/execution_event.rs` |

`command_lost.json` is a command that ran when the daemon was killed, after the
next start. `command_pushed.json` is not a recording: it is `command_done.json`
with the `pushed` that `src/data/fs/api_db.rs` describes.
