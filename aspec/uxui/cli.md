# CLI Design

Binary name: botcore
Install path: /usr/local/bin
Storage location: none. State is in the database. Only `botcore dev` keeps files, in `.botcore` in the project.

## Design principles:

### Command structure
Top level command groups:
- `botcore serve`: run an instance. With `--wait DURATION`, such as `--wait 30s`, it goes on trying to reach a database that it can't reach at the start, as the commands below do, and then ends with 1. That is for a new pod, whose first connections can be refused. By default it tries once. `BOTCORE_WAIT` is its environment variable.
- `botcore dev`: run a botcore for the project in this directory, see below
- `botcore dev send`: send a message to an agent of that botcore and print the reply, see below
- `botcore tui`: show the threads and the runners of any botcore in the terminal, see below
- `botcore new`: write a small runner and a client into a project, and a Makefile that starts the runner, see below
- `botcore init`: set up an installation, see below
- `botcore doctor`: check the database, the clock, the port and whether a runner and a client can connect
- `botcore version`, or `botcore --version`: the version, the commit, and the versions of the schema and of the protocol
- `botcore migrate`: bring botcore's own tables to this version. It says which versions it applied, or that there was nothing to do. It refuses tables that are newer than it, and those from before the first release, and changes nothing in them. With `--check` it only looks, see below.
- `botcore key create`: make an installation key, and `botcore key replace`: give the database another one, see below
- `botcore token`: create, add, list and revoke service, runner and admin tokens
- `botcore tenants` and `botcore runtimes`: the names behind the identifiers in the metrics and the traces, see below
- `botcore generation raise`: tell readers to reload after a restore that botcore can't notice by itself

Help:
- `botcore help`, `--help` or `-h` lists the commands. After a command or a group, `--help` shows that one's own help, and `botcore serve --help` has every setting. Help goes to stdout, with the exit code 0.
- `botcore` alone and a group alone, such as `botcore token`, print their usage to stderr, with the exit code 2.

### Tokens
- `botcore token create service --scope TENANT[/TIER...] --verbs read,write,decide`: any of the three verbs, and the scope to stay within
- `botcore token create runner --runtime NAME --tenant NAME [--spawn NAME]`: all can be repeated. `--spawn` names a runtime that the runner's turns may start children on and that it doesn't run itself. Those in `--runtime` need no `--spawn`. A token can't be changed, so another list takes another token.
- `botcore token create admin`
- `botcore token add KIND --id ID --sha256 HEX`, with the flags of `create` for that kind: stores a token that was made elsewhere, without seeing it. The Go package `server/token` makes such tokens. [`security.md`](../architecture/security.md) has the form. A repeat with the same id, hash, kind and grant changes nothing and is no failure, whatever the name is. Another hash, kind or grant under the id is refused, and so is a token that was revoked. For a runner token, the result has `runtime_ids`: the identifiers that the metrics have for its runtimes, in the order of the flags. A runtime that has none yet gets one, so it needs no thread for that. If they can't be read, the token is stored and the command fails all the same. Repeat it then.
- `botcore token list`: all tokens, also the revoked ones, without their secrets
- `botcore token revoke ID`: the id from the list, which is also the part of the token after `bct_`. A token that is revoked already stays as it is. An id that no token has is a failure, except with `--if-exists`.
- `create` and `add` also take `--name TEXT`, and all four take `--json`.
- They work directly on the database in `BOTCORE_DATABASE_URL`, and need no installation key. `create` prints the token alone to stdout and the rest to stderr, so a script can take it.

### Migrate
- `botcore migrate --check` changes nothing and waits for no migration that runs. It says whether there is something to do, by its exit code and with `--json`.
- `botcore migrate --only-new` migrates a database without botcore's tables, and does what is left to do in one that is at this version. It refuses one with older tables, because old instances may still work on them, also if another botcore made them just now. That is for an installer that can't stop them.
- With `--json`, they print `result`, `needs`, the schema version of this botcore, and `has`, that of the database, which is 0 without botcore's tables and missing if it isn't known. `generation` is the store's, as text, because it is too large for a number in some languages. `applied` lists the versions that this run has reached, `version` is that of botcore, and `message` and `fix` say what went wrong.
- After a migration that failed, run it again. It goes on after the last version that it reached.

### Commands that a program runs
`botcore migrate`, `token add` and `token revoke` are made for a job in a cluster too. `--output FILE` writes the result to a file, as one line of JSON of at most 4096 bytes, whatever it is. That can be the termination log of a container. Only a mistake in the command line writes nothing. New fields can come, and the texts can change.

`--wait DURATION`, such as `--wait 30s`, is for all three, also with `--check` and `--only-new`. While the database can't be reached, they try to connect again every second until the time is over, and end with 5 then. In a cluster with network policies, the first connections of a new pod can be refused for a moment. Only connecting is tried again. A wrong password, a server without the TLS that the URL asks for or with a certificate that it doesn't accept, a database that is newer, or a migration that fails ends the command at once. Without the option they try once.

| Exit code | `migrate` | `token add` | `token revoke` |
|---|---|---|---|
| 0 | `up_to_date`, or `migrated` | `added`, or `exists` | `revoked`, or `not_found` with `--if-exists` |
| 1 | `failed` | `failed` | `failed`, or `not_found` |
| 2 | a mistake in the command line or in a setting | the same | the same |
| 3 | `migration_needed`, with `--check` or `--only-new` | `conflict`: the id has another token | |
| 4 | `newer`: the database is newer than this botcore | `revoked` | |
| 5 | `unreachable`: the database can't be reached, and the same command may work later | the same | the same |
| 6 | `old_layout`: the tables are from before the first release | | |

### Tenants and runtimes
- `botcore tenants [ID...]` and `botcore runtimes [ID...]` print the identifier and the name of each tenant or runtime that has or had a thread, sorted by name, and of runtimes that only a token or a runner has named so far. With identifiers from the metrics or the traces, such as `t_90210012142c0334`, they print only those. One that nothing has is left out.
- With `--json`, they print a list of objects with `id` and `name`. In the table the names are quoted, because a client can put any characters into the name of a runtime.
- They work directly on the database in `BOTCORE_DATABASE_URL`, like `botcore token`, so whoever can use them can read everything there anyway. They need no installation key.

### `botcore dev`
`botcore dev [--run DIR]... [--dir DIR] [--port PORT] [--reset] [--postgres URL] [--json] [--no-tui] [--stop-with-stdin] [--listen HOST] [--unsafe-listen]`

It is the same instance as that of `serve`, with a database, a port and a token that nobody has to choose.
- `DIR` is `.botcore` by default. It holds `dev.db` (SQLite), `dev.env`, `dev.key`, `dev.lock` and a `.gitignore` that keeps these files out of git. It has their exact names, those of the files that SQLite puts beside `dev.db`, and `.botcore-*` for files that are being written. So a `DIR` that becomes a project later shows git all of its own files, `.gitignore` included. Only in a directory with the name `.botcore` the `.gitignore` is hidden too.
- It takes a `DIR` that is not there yet, that is empty, or that it made itself, which it sees by its `dev.lock`. It refuses any other one and changes nothing there, so `--dir .` in a project is an error. If only `dev.lock` is missing beside a `dev.db`, it says how to go on with that database. If `DIR` is a symbolic link, it uses the directory behind it, by the same rule. It refuses links in the place of `dev.lock`, `dev.db`, `dev.env` and `dev.key`.
- It makes an installation key of its own at the first start, in `dev.key`, which only you can read. `--reset` deletes it with the database. Nobody has to keep it.
- Every start brings the database to this version. If the tables are newer, or from before the first release, it stops and names `--reset`, which deletes the SQLite file.
- `--postgres URL` uses that database instead. The start migrates it like any other, so don't name one that an older botcore still uses: that one can't go back. While it migrates, others may have to wait: see [`operations.md`](../devops/operations.md). `--reset` doesn't work with it, because the database can hold more than botcore's tables. The URL shows up in process lists, so leave a password to `PGPASSWORD` or `~/.pgpass`. The bus is `nats` then, as with `serve`, but takes connections only at a free port of this machine, so that several on one machine find each other and nobody else gets in. `BOTCORE_BUS_LISTEN` changes that. That database belongs to the `dev.key` of this `DIR` then: a `botcore dev` with another `DIR` has another key and is refused, with the exit code 7.
- It listens on `127.0.0.1`. The port is the one in `--port`, else the one that the project had last if it can be had, else the first free one from the project's usual one on. That is one of 8080 to 8179, and comes from the path of `DIR`, so two projects seldom share it. After 8179 the search goes on at 8080. Another host needs `--listen`, and one that other machines can reach also `--unsafe-listen`.
- The token is `botcore-dev-token-not-a-secret`, an admin token. No other botcore takes it. [`security.md`](../architecture/security.md) has more.
- It prints the URL, the token, where the data is, and the two lines `BOTCORE_URL=…` and `BOTCORE_TOKEN=…`, which are also in `DIR/dev.env`. With `--json`, stdout gets one line of JSON with `pid`, `url`, `token`, `database` and `env_file` once it serves, and the log is in JSON.
- The log, on stderr, has one line for each turn that starts, waits or ends, with its runtime, its thread and how long it took.
- One directory has one `botcore dev`. A second one says where the first one serves and its process id, and exits with 1. The system frees the lock when the process ends, however that happens. The lock is one of the operating system on `dev.lock`. A network file system may not pass it on, and neither may Docker on macOS between a container and its host. There, take care yourself that a directory has only one: SQLite's own locks have the same limits, so two could damage the database.
- A lease lasts 30 seconds, as with `serve`, so that a runner which is paused in a debugger for a moment keeps its turn. How soon a turn goes on after something ends:
  - The runner stops, for example with Ctrl-C: at once at the next runner, because it gives its threads up. That needs code which ends when its context or signal does.
  - The runner is killed: once its lease has run out, 20 to 30 seconds later. The new runner must also have been connected for 15 seconds.
  - botcore stops or is killed, and the runner stays up: the runner goes on by itself, if botcore is back within about 10 seconds. After two thirds of a lease without a renewal the runner stops the turn. Then the same runner gets it again only 45 seconds after the lease has run out, and one that is started anew sooner.
  - Both are killed: once the lease has run out, and both have been up for 15 seconds.
  - `BOTCORE_LEASE_TTL` changes the lease, as a test that kills runners may want.
- It takes the other settings from the environment. `BOTCORE_DATABASE_URL`, `BOTCORE_LISTEN`, `BOTCORE_TLS_CERT`, `BOTCORE_TLS_KEY`, `BOTCORE_TOKEN` and the two settings of the installation key are not used, and a warning says so if one is set.
- Ctrl-C stops it. Turns that weren't finished go on after the next start.
- With `--stop-with-stdin`, it also stops in order, as on SIGTERM and with the exit code 0, when its standard input closes. That is for a program that starts it and may die without stopping it, such as a test runner that is killed: it holds the other end of a pipe, which the system closes with it. It doesn't matter that the log's pipe is closed then too. But one that is still open while nobody reads it can hold botcore up once it is full, also in its stop, as for any program. So that program has to read the log or send it to a file. What comes through the input is thrown away, and there is no view.
  - If the input closes before botcore serves, as with `</dev/null`, it says so and exits with 1. If something else is wrong too, it says that.
  - If the input is a terminal, that is a mistake in the command line. In the background, it could not read from there.
  - Without the flag, the input doesn't matter, so `</dev/null` is fine.
- `--run DIR` also starts the runner of the project in `DIR`, and stops it with botcore. It can be there more than once, for several runners beside one botcore.
  - The project says how in its Makefile: botcore runs `make botcore/run` in `DIR`. Set-up belongs into the prerequisites of that target, so that make does it again only when something has changed, and the last command starts the runner with `exec`. `botcore new` writes such a Makefile. The least is:

    ```make
    .PHONY: botcore/run
    botcore/run:
    	exec go run ./starter runner
    ```

  - The runner gets `BOTCORE_URL` and `BOTCORE_TOKEN` in its environment and no other variable of botcore's. Its input is empty. `DIR/.botcore` is not used: the data is where it is without `--run`, in `.botcore` of the directory that botcore starts in, or in `--dir`. `make botcore/run` by itself works beside a botcore that runs already, if the runner finds it as the starter does.
  - Each line of the log then begins with whose it is: `botcore` or the last part of `DIR`, with as much more of the path as tells two apart. In a terminal each name has a colour of its own, in the view too. There are no colours in a pipe, with `NO_COLOR` or with `TERM=dumb`, and the names are always there. What a runner prints reaches the terminal without its escape sequences and control characters. With `--json` a runner's line is an object like botcore's, with the line as `msg` and the name as `runner`.
  - It refuses, with the exit code 2 and before anything starts, a `DIR` that is no directory, that is there twice or that has no Makefile, and a machine without `make`. A Makefile without the target is found when make runs, and said with what to add.
  - A runner whose set-up fails or that ends is said, with its exit code, and botcore and the other runners go on. botcore doesn't start it again.
  - To stop, botcore first sends every runner what Ctrl-C would, all at the same time, to the runner and everything that it started. They have 20 seconds, in which a runner gives its threads back, so that their turns go on at once after the next start. What is left then is killed, and a second Ctrl-C does that at once. botcore stops after them.
  - Each runner is in a process group of its own, so Ctrl-C in the terminal reaches only botcore. If botcore is killed or its terminal closes, a small guard process stops the runners in the same way.
  - Only with `--run` does botcore run anything of a project. Linux and macOS only; it works with the make that macOS has.
- In a terminal it shows the view of `botcore tui`, with the log in it. With `--no-tui`, `--json` or `--stop-with-stdin`, in a pipe, and in a terminal with `TERM=dumb`, it prints the log. Closing the view stops botcore, as Ctrl-C does.

### `botcore dev send`
`botcore dev send [MESSAGE] [--thread ID] [--runtime NAME] [--dir DIR] [--url URL]` sends one message to an agent, prints the reply as it comes, and ends when the turn ends.

- The botcore is the one in `--url` or `BOTCORE_URL`, with the token in `BOTCORE_TOKEN`, else that of `botcore dev` in `DIR`, which is `.botcore` by default. If there is none, or nobody answers there, it says to start `botcore dev`.
- Without `--thread` it starts a thread, in the scope `demo`. `--runtime` names its runtime. That can be left out if the connected runners offer one name between them. If they offer several, it lists them and exits with 2. If no runner is connected, it exits with 1.
- With `--thread` it goes on with that thread. Without a `MESSAGE` it then follows the turn that runs, from the start of its reply, so a question can be answered later. If no turn runs, that is a failure. If an earlier turn hasn't ended, a new message waits for it.
- stdout gets the text of the reply and nothing else. stderr gets `thread ID` in a line of its own as soon as the thread is there, and at the end the command that goes on with it. If a step runs again after its text was printed, the new text follows on a new line, and stderr says so.
- Control characters and those that change the direction of text are taken out of the reply. Newlines and tabs stay.
- If no connected runner has the runtime, it says so and waits for one.
- Ctrl-C ends the command and not the turn, and it says so. The exit code is 1, because the reply isn't whole.

Questions of the agent go to stderr:
- Each line of one begins with `botcore asks |`. In a terminal that is shown in reverse, which text of the agent can't do, and no text of the agent is printed while a question waits for its answer.
- It shows one question at a time, the oldest first. What was typed before a question showed is thrown away. If a question goes away while it shows, such as one that is answered in the view, the next one comes only after Enter.
- It shows all that the question has. A new line of the text begins with `|` and one that was too long goes on with `>`. Characters that can't be seen show as their numbers, such as `\u202e`.
- For a permission, as the runtime for ACP asks it, it shows the whole tool call, with its input, and the choices with their numbers. Any other question takes an answer as `botcore tui` does: JSON is sent as it is, and any other text as a JSON string.
- It asks only if stdin, stdout and stderr are a terminal. Otherwise it answers nothing. It prints the question and how to answer it, and exits with 8. So it does if the input ends before an answer. The turn goes on waiting.

| Exit code | Meaning |
|---|---|
| 0 | The turn is done |
| 1 | The turn failed or was cancelled, or another failure |
| 2 | A mistake in the command line, also several runtimes without `--runtime` |
| 8 | The agent asks something, and nobody has answered |

### `botcore tui`
`botcore tui [--url URL] [--token TOKEN]` shows a running botcore in the terminal. The URL and the token are the flags, else `BOTCORE_URL` and `BOTCORE_TOKEN`. The variable is the safer way for a token, because other users of the machine can see a command line, and the shell keeps it.

It is a client like any other: it shows and does what the token allows. The runners need an admin token. Without one, that part says so and the rest works.

| Part | What it shows |
|---|---|
| Threads | By scope, with status, unfinished turns, runtime, the runner that has the lease and the time since something happened. Next to it: that a question is open, that a lease has run out, or that no connected runner can run the turn, once that has lasted for 3 seconds. |
| One thread | Its turns, live, with status and attempt: the input, each step with its effect, its attempt and what became of it, its text as it is written and the runtime's events, questions with what became of them, and how the turn ended. Below them each turn that waits, on a line of its own. Or the events of the log, one a line. |
| Runners | Those that are connected to any instance, with their runtimes, tenants and threads, and which turns they run |
| Log | That of `botcore dev`. Another botcore's log isn't there. |

- Keys: `enter` opens a thread, `N` in the list begins one, `i` submits input, `c` cancels the turn that runs and `C` all unfinished ones, `n` and `p` choose one of the turns that wait for `c` to cancel instead, `a` answers the question, `d` deletes. `/` finds a thread by the start of its id, `s`, `r` and `t` keep a scope, a runtime or a status, and `x` clears that. In the list `n` and `p` turn pages. `?` shows all of them.
- `N` asks for a runtime among those that the connected runners offer, and doesn't ask if there is only one. Then it asks for the first message, creates the thread, opens it and sends the message. `esc` leaves before anything is created. The thread goes into the scope that `s` keeps, or else into the tenant `demo`, or into one that a runner of that runtime serves if none serves `demo`. Without a runner, it says how to start one. It needs the list of runners, so an admin token.
- `d` and `C` ask first, and only `y` is a yes. A thread with children is deleted with them after a second question.
- An answer that is JSON is sent as it is, and any other text as a JSON string.
- A submit whose answer got lost keeps its text. Sent again as it is, it is never there twice.
- It has one page of threads, 100 of them, and asks for that again every 2 seconds. A thread that is open has a subscription of its own, and begins with the last 500 events. Going up reads the ones before.
- The turns that wait and the effect of each step come from `ListTurns`, which is asked again when something happens in the thread and every 2 seconds. One look has 5 pages of turns at most, up to the turn that runs and those whose events show, and 5 more for turns with over 100 steps. An older turn shows without the effects, and a turn with still more steps says so. The input of a turn that waits isn't there, because that call returns no content. A botcore without the call shows as before, by the events alone.
- Text from threads can't give orders to the terminal: control characters show as spaces.
- A small terminal shows less, and one without colours (`NO_COLOR`) the same without them. Whatever a colour says, the text says too.
- Without a terminal, or with `TERM=dumb`, it refuses with the exit code 1. A missing or wrong URL and a missing token are mistakes in the command line, with the exit code 2.

### `botcore new`
`botcore new [--lang go|ts] [--dir DIR] [--force]` writes `starter/`: a runner with an agent that repeats what it is told, and a client that sends it a message and prints the reply as it comes. It also writes a Makefile with the target `botcore/run`, which starts the runner. It says which commands to go on with: first those with `botcore dev --run .`, which starts botcore and the runner together, and then those for a terminal each.
- The language is that of the project's `go.mod` or `package.json`. With both or neither, `--lang` has to say it.
- The programs read `BOTCORE_URL` and `BOTCORE_TOKEN` from the environment, or else from `.botcore/dev.env`.
- If one of the files is there already, nothing is written, unless `--force` is given. `go.mod` and `package.json` are made if the project has none. An existing `package.json` only gets the scripts `botcore`, `starter:runner` and `starter:client`, and one of these that is there already stays.
- A Makefile that is there already, under any of the names that make looks for (`GNUmakefile`, `makefile` and `Makefile`), doesn't stop `new`. It stays as it is, and `new` prints the lines to add, unless it has the target `botcore/run`. `--force` overwrites it only if it is exactly as `new` wrote it, for either language, and is no link.
- If a file can't be written, those before it are taken back, so the next `new` starts from where this one did. Each file gets into its place whole. `--force` refuses a symbolic link in the place of `starter/` or of one of its files. A `package.json` that is a link stays as it is, and `new` prints the scripts to add.
- The TypeScript files run without a build step, on Node 22.18 or later.

### `botcore init`
`botcore init` sets up an installation: it makes [the installation key](../architecture/security.md#the-installation-key), and helps to get it to where the instances read it. It asks questions, has no flags and needs no database.

1. It shows the new key, this once. It says to save it in a password manager or an encrypted vault, and what losing it means. It goes on only after a `y` to the question whether the key is saved.
2. If there is a `kubectl` whose current context may create Secrets, it offers to make a Kubernetes Secret. It shows the context, the cluster, the namespace and the name first, `botcore-installation-key` with the key under `key` by default. `y` makes it, `c` changes the namespace or the name, and anything else is a no. It never replaces a Secret that is there. The key goes to `kubectl` through its standard input and is in no argument.
3. Without that, or after a no, it offers to write the key to a new file, `botcore-installation-key` by default, with the mode 0600. It never writes over a file.
4. It prints the settings for the Helm chart, the operator and `botcore serve`. If it wrote a file, it also prints the command that makes the Secret from it.

- Without a terminal for its input and its output, it exits with 1 and names `botcore key create`.
- If the input ends before the key is saved, nothing is stored, and that key is of no use.
- `--lang`, `--dir` and `--force` are flags of `botcore new`, and `init` says so, with the exit code 2.

### Installation key
- `botcore key create [--output FILE]` makes a key, for scripts. It prints the key alone to stdout and the rest to stderr. With `--output`, it writes the key to a new file with the mode 0600 instead and prints only where it is. If the file is there already, it changes nothing and exits with 1. It needs no database and reads no setting.
- `botcore key replace` makes the key in `BOTCORE_INSTALLATION_KEY_FILE` or `BOTCORE_INSTALLATION_KEY` the one of the database in `BOTCORE_DATABASE_URL`, in place of the one that it was set up with. It is for a key that was lost, or that somebody else has seen. It takes no flags, and doesn't need the old key.
  - It refuses with 1 while instances are alive on the database, and says how many. One that was killed counts for 10 seconds.
  - If the database has this key already, it says so, changes nothing and exits with 0. Without a key it exits with 2.
  - No thread, message or token changes, and tenants and runtimes keep their identifiers in metrics and traces. Page tokens that were given out stop working.

### `botcore doctor`
`botcore doctor [--url URL] [--dir DIR] [--json]` changes nothing, and says what to change for each check that fails:

| Check | What is looked at |
|---|---|
| `database` | It can be reached. It is the one in `BOTCORE_DATABASE_URL`, else that of `botcore dev` in `DIR`. |
| `schema` | Its version is the one that this binary needs |
| `clock` | The clocks of the database and of this host are at most 5 seconds apart |
| `key` | The installation key is set, has the right form and is the one that the database was set up with. Without the database, only the first two. If neither setting of the key nor `BOTCORE_DATABASE_URL` is there, it is the `dev.key` of `botcore dev` in `DIR`. |
| `bus` | Every instance that the database lists as alive answers at the address of its bus: it takes a certificate that is made from the installation key, and then speaks as a NATS server does. One with another key is named as such. Nothing is joined. Skipped on SQLite, and without a key. From another network than the instances' it can fail while they hear each other |
| `port` | botcore answers there, or botcore could listen on the port, which is tried, if none has to be there |
| `client`, `runner` | Both can connect. A token for only one of the two skips the other. The runner's call is refused once it has been let in, so it gets no turn. |

The address is `--url`, else `BOTCORE_URL`, else that of `botcore dev` in `DIR`, else `BOTCORE_LISTEN`. The token is the one in `BOTCORE_TOKEN`. It is sent only after a first call without it was answered as botcore answers, so that another program which happens to have the port doesn't get it. That is no proof: a program that pretends to be botcore gets the token, as from any client. The exit code is 1 if a check fails. `--json` prints `{"ok", "checks": [{"name", "status", "message", "fix"}]}`, and `status` is `ok`, `failed` or `skipped`.

### Flag structure
Flag guidance:
- Every setting has an environment variable and a flag of the same name. The flag wins. Only `serve` has these flags. That includes `--wait`, as `BOTCORE_WAIT`. The `--wait` of `migrate` and `token` is a flag only. `migrate`, `key replace`, `token`, `tenants`, `runtimes`, `generation` and `doctor` take the URL of the database from the environment, because it is a secret. `dev`, `dev send`, `tui`, `new`, `key create`, `doctor` and `version` have a few flags of their own.
- Secrets are read from the environment only, or from a file that a setting names, so they don't show up in process lists. `botcore dev --postgres` and `botcore tui --token` are the exceptions, and both can be left out: Postgres reads `PGPASSWORD`, and `tui` reads `BOTCORE_TOKEN`.

### Inputs and outputs
I/O Guidance:
- stdout: results. `--json` for machine use. A new token is printed once.
- stderr: logs and errors, and the usage after a mistake
- The exit code is 0 on success, 2 for a mistake in the command line or in the value of a setting, 7 for a wrong installation key, and 1 on any other failure. `migrate`, `token add` and `token revoke` tell some failures apart, see above.
- 7 means that the installation key isn't the one that the database was set up with. `serve` and `dev` can end with it. Trying again doesn't help. A key that is malformed, or both settings at once, is a mistake in a setting, so that is 2, and so is `serve` without any key. A URL of the database that is missing, or that can't be one, is 2 too. If the server refuses the connection, for example because there is no such user or database yet, that is 1, because it can change while the setting stays.
- 8 means that the agent asks something and nobody has answered. Only `dev send` ends with it, because there is no terminal to ask in or its input ended.

### Errors
An error says what is wrong and what to do about it. These come first for most people, so they have advice of their own:

| Error | Advice |
|---|---|
| The token is missing or wrong | Create one, or take the one in `dev.env`. The token of `botcore dev` at another botcore is named as such. |
| The tables are older or newer than the binary | `botcore migrate`, a newer binary, or `botcore dev --reset` |
| There is no installation key | `botcore init`, or `botcore key create` in a script, and the names of the two settings |
| The installation key is not the database's | Look at the two settings. If the key is lost, `botcore key replace` |
| Another program has the port | Stop it, or listen elsewhere |
| Another program has the SQLite file locked | Close it |
| No runner has a runtime that a turn waits for | A line in the log names the runtime and those that are connected |

### Configuration
Global config:
- Environment variables and flags, listed in [`devops/operations.md`](../devops/operations.md). There is no config file.
