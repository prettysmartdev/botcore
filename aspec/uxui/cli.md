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
- `botcore generation raise`: tell readers to reload after a restore that botcore can't notice by itself

### Tokens
- `botcore token create service --scope TENANT[/TIER...] --verbs read,write,decide`: any of the three verbs, and the scope to stay within
- `botcore token create runner --runtime NAME --tenant NAME`: both can be repeated
- `botcore token create admin`
- `botcore token list`: all tokens, also the revoked ones, without their secrets
- `botcore token revoke ID`: the id from the list, which is also the part of the token after `bct_`
- `create` also takes `--name TEXT`, and all three take `--json`.
- They work directly on the database in `BOTCORE_DATABASE_URL`. `create` prints the token alone to stdout and the rest to stderr, so a script can take it.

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
