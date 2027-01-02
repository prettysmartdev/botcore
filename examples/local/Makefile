# Claude Code, Codex and aw on botcore. README.md has the rest.
#
# From the root of a clone, "botcore dev --run examples/local" starts botcore and
# makes botcore/run here: it sets up what is not set up yet and starts the runner.
# "make botcore/run" by itself is for a botcore that runs already: the one in
# BOTCORE_URL and BOTCORE_TOKEN, or "botcore dev" in this directory.
#
# "make check" says which agents can run, and what the others miss.

.PHONY: botcore/run check go

botcore/run: go node_modules/.installed .aw-components
	exec go run . runner

check: go
	@go run . check

go:
	@command -v go >/dev/null 2>&1 || { echo 'Go is missing. Install Go 1.27 or newer (https://go.dev/dl, or "brew install go"), and start again.'; exit 1; }

# The set-up of an agent that fails or can't be done leaves that agent out, and the
# runner says so. It doesn't stop the others, so these recipes never fail.

# The adapters of Claude Code and Codex, in the versions of package-lock.json.
node_modules/.installed: package-lock.json
	@if command -v npm >/dev/null 2>&1; then \
		echo 'Installing the adapters of Claude Code and Codex. The first time takes a minute or two.'; \
		if npm ci --ignore-scripts --no-audit --no-fund; then touch $@; \
		else echo 'The adapters did not install, so Claude Code and Codex are left out. The lines above say why.'; fi; \
	fi

# The components of aw's agent, with the checksums of aw.lock. aw keeps them, so
# the next start needs no network.
.aw-components: aw.toml aw.lock
	@if command -v aw >/dev/null 2>&1; then \
		echo 'Fetching the components of aw.'; \
		if aw check -m aw.toml >/dev/null; then touch $@; \
		else echo 'aw did not get its components, so its turns will fail. The lines above say why.'; fi; \
	fi
