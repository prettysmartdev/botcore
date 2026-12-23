# CLI Design

Binary name: botcore
Install path: /usr/local/bin
Storage location: none. State is in the database.

## Design principles:

### Command structure
Top level command groups:
- `botcore serve`: run an instance
- `botcore migrate`: bring botcore's own tables to this version
- `botcore token`: create, list and revoke service, runner and admin tokens
- `botcore generation raise`: tell readers to reload after a restore that lost commits

### Flag structure
Flag guidance:
- Every setting has an environment variable and a flag of the same name. The flag wins.
- Secrets are read from the environment only, so they don't show up in process lists.

### Inputs and outputs
I/O Guidance:
- stdout: results. `--json` for machine use. A new token is printed once.
- stderr: logs and errors
- The exit code is non-zero on any failure.

### Configuration
Global config:
- Environment variables and flags, listed in [`devops/operations.md`](../devops/operations.md). There is no config file.
