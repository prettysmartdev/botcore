# CLI Design

Binary name: botcore
Install path: /usr/local/bin
Storage location: none. State is in the database.

## Design principles:

### Command structure
Top level command groups:
- `botcore serve`: run an instance
- `botcore migrate`: bring botcore's own tables to this version. It says which versions it applied, or that there was nothing to do. It refuses tables that are newer than it, and those from before the first release, and changes nothing in them.
- `botcore token`: create, list and revoke service, runner and admin tokens
- `botcore generation raise`: tell readers to reload after a restore that botcore can't notice by itself

Help:
- `botcore help`, `--help` or `-h` lists the commands. After a command or a group, `--help` shows that one's own help, and `botcore serve --help` has every setting. Help goes to stdout, with the exit code 0.
- `botcore` alone and a group alone, such as `botcore token`, print their usage to stderr, with the exit code 2.

### Tokens
- `botcore token create service --scope TENANT[/TIER...] --verbs read,write,decide`: any of the three verbs, and the scope to stay within
- `botcore token create runner --runtime NAME --tenant NAME [--spawn NAME]`: all can be repeated. `--spawn` names a runtime that the runner's turns may start children on and that it doesn't run itself. Those in `--runtime` need no `--spawn`. A token can't be changed, so another list takes another token.
- `botcore token create admin`
- `botcore token list`: all tokens, also the revoked ones, without their secrets
- `botcore token revoke ID`: the id from the list, which is also the part of the token after `bct_`
- `create` also takes `--name TEXT`, and all three take `--json`.
- They work directly on the database in `BOTCORE_DATABASE_URL`. `create` prints the token alone to stdout and the rest to stderr, so a script can take it.

### Flag structure
Flag guidance:
- Every setting has an environment variable and a flag of the same name. The flag wins. Only `serve` has these flags. The other commands need just the database, whose URL is a secret.
- Secrets are read from the environment only, so they don't show up in process lists.

### Inputs and outputs
I/O Guidance:
- stdout: results. `--json` for machine use. A new token is printed once.
- stderr: logs and errors, and the usage after a mistake
- The exit code is 0 on success, 2 for a mistake in the command line or in the value of a setting, and 1 on any other failure.

### Configuration
Global config:
- Environment variables and flags, listed in [`devops/operations.md`](../devops/operations.md). There is no config file.
