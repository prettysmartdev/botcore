# Build, check and test every Go module in the repository, and the npm package in
# ts/.
#
# Each module has its own go.mod, so Go commands run once per module. go.work
# lists them, and has Go build each with the others as they are here.

MODULES := $(shell sed -n 's|^[[:space:]]*\./||p' go.work)

# The branch `make breaking` compares the schema with.
BASE ?= origin/main

# Versions of the code generators. The one for TypeScript is in ts/package.json.
# The generated code in proto/gen records the
# plugin versions, so changing one here also changes the generated files.
BUF_VERSION                := v1.76.0
PROTOC_GEN_GO_VERSION      := v1.36.12
GOVULNCHECK_VERSION        := v1.11.0
PROTOC_GEN_CONNECT_VERSION := v1.21.1

# Database tests run on the Postgres that BOTCORE_TEST_DATABASE_URL names.
# Without it they run on SQLite, and those only for Postgres skip, unless
# BOTCORE_TEST_REQUIRE_DB=1 makes that a failure. If the caller has set the URL,
# that database is used; otherwise the targets that need one start a container.
POSTGRES_IMAGE     ?= postgres:16
POSTGRES_CONTAINER ?= botcore-postgres
POSTGRES_PORT      ?= 5433
TEST_DATABASE_URL  := $(or $(BOTCORE_TEST_DATABASE_URL),postgres://postgres@127.0.0.1:$(POSTGRES_PORT)/botcore_test?sslmode=disable)
NEEDS_POSTGRES     := $(if $(BOTCORE_TEST_DATABASE_URL),,postgres)
WITH_DB            := BOTCORE_TEST_DATABASE_URL='$(TEST_DATABASE_URL)' BOTCORE_TEST_REQUIRE_DB=1
WITH_REAL          := BOTCORE_TEST_REAL=1
WITH_SQLITE        := env -u BOTCORE_TEST_DATABASE_URL -u BOTCORE_TEST_REQUIRE_DB

# Extra flags for `go test`, for example GOTESTFLAGS=-race.
GOTESTFLAGS ?=

# How long the tests of one package may take. The store suite on SQLite with the race
# detector takes several minutes on a busy machine. A test that is stuck ends sooner:
# each has a limit of its own.
TEST_TIMEOUT ?= 20m

# The tests in example/ that kill processes. test-failure and
# test-failure-sqlite run these; test-db and test skip them.
FAILURE_TESTS   ?= Chaos|Failure
FAILURE_TIMEOUT ?= 20m

# The conformance suite in conformance/. CONFORMANCE_SDKS limits it to some
# languages, and CONFORMANCE_ROUNDS sets the turns with random kills.
CONFORMANCE_TESTS   ?= TestConformance
CONFORMANCE_TIMEOUT ?= 15m

# Sets $$skip to the tests of the module $$m that have targets of their own.
SKIP_SLOW = skip= && if [ "$$m" = example ]; then skip='$(FAILURE_TESTS)'; elif [ "$$m" = conformance ]; then skip=TestConformance; fi

# `make tools` installs here. The plugins must be on PATH for buf to find them.
GOTOOLS_BIN := $(or $(shell go env GOBIN),$(shell go env GOPATH)/bin)
export PATH := $(GOTOOLS_BIN):$(PATH)

# $(call each_module,command) runs a command in every module, carries
# on after a failure so one run shows every problem, and fails at the end if any
# failed. The command can use $$m, the module's directory.
define each_module
@status=0; \
for m in $(MODULES); do \
	echo "== $$m"; \
	(cd "$$m" && $(1)) || status=1; \
done; \
exit $$status
endef

.DEFAULT_GOAL := build
.NOTPARALLEL:
.PHONY: dev tools generate build botcore lint breaking layers outside committed observability vuln test test-db test-failure test-failure-sqlite test-load conformance conformance-sqlite test-all test-real postgres postgres-stop

# botcore on SQLite and the example runner, in one process that needs nothing but
# Go. It takes orders from the terminal, and runners and clients on BOTCORE_LISTEN.
dev: export BOTCORE_DATABASE_URL ?= sqlite:$(CURDIR)/botcore.db
dev: export BOTCORE_LISTEN ?= 127.0.0.1:8080
dev: export BOTCORE_TOKEN ?= dev-token-for-this-machine
dev:
	@cd example && go build -o ../bin/embedded ./cmd/embedded && exec ../bin/embedded

## Code generation

# GOTOOLCHAIN=auto lets Go fetch the newer version that buf asks for. Without it
# the install fails where GOTOOLCHAIN is "local", as actions/setup-go sets it.
tools:
	GOTOOLCHAIN=auto go install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
	GOTOOLCHAIN=auto go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	GOTOOLCHAIN=auto go install connectrpc.com/connect/cmd/protoc-gen-connect-go@$(PROTOC_GEN_CONNECT_VERSION)

# What the npm package needs, code generator included. It is installed again when
# the lock file changes.
NPM_INSTALLED := ts/node_modules/.package-lock.json
$(NPM_INSTALLED): ts/package-lock.json
	cd ts && npm ci
	@touch $@

# --clean empties proto/gen and ts/src/gen first, so code for a deleted .proto
# file goes too.
generate: $(NPM_INSTALLED)
	cd proto && buf generate --clean

## Build and checks

build: botcore $(NPM_INSTALLED)
	$(call each_module,go build ./...)
	@echo "== ts" && cd ts && npm run --silent build

botcore:
	@echo "== bin/botcore" && cd server && go build -o ../bin/botcore ./cmd/botcore

lint: $(NPM_INSTALLED)
	$(call each_module,unformatted=$$(gofmt -l .) && if [ -n "$$unformatted" ]; then echo "needs gofmt:"; echo "$$unformatted"; exit 1; fi && go vet ./...)
	cd proto && buf lint
	@echo "== ts" && cd ts && npm run --silent lint

# The base branch's schema is unpacked with `git archive` instead of being given
# to buf as a git reference, because buf clones and would not see origin/main.
breaking:
	@git rev-parse --verify --quiet '$(BASE)^{commit}' >/dev/null || { \
		echo "breaking: $(BASE) not found; fetch it or set BASE=<ref>" >&2; exit 1; }
	@if ! git cat-file -e '$(BASE):proto/buf.yaml' 2>/dev/null; then \
		echo "breaking: $(BASE) has no proto/ yet, so there is nothing to compare with"; \
		exit 0; \
	fi; \
	dir=$$(mktemp -d) && trap 'rm -rf "$$dir"' EXIT && \
	git archive --format=tar --output="$$dir/base.tar" '$(BASE)' proto && \
	tar -xf "$$dir/base.tar" -C "$$dir" && \
	(cd proto && buf breaking --against "$$dir/proto") && \
	echo "breaking: no breaking change against $(BASE)"

layers:
	@cd tools/layers && go run . -root ../.. $(MODULES)
	@node ts/scripts/layers.mjs

# Whether the modules would work without the rest of the repository in a release of
# this copy. The first part checks that each go.mod is complete by itself. The
# second one packs the modules with go.mod files that name each other, as a release
# has them, so it doesn't see that a go.mod names a version that is too old.
# `make committed` does.
outside:
	$(call each_module,GOWORK=off go mod tidy -diff)
	@cd tools/outside && go run . -root ../..

# Whether the dashboard and the alerts in deploy/observability ask for what botcore
# has. This module isn't in go.work, so that the parts of Prometheus that it uses don't
# change the versions that botcore is built with here. Prometheus also asks for a newer
# Go than botcore does, and GOTOOLCHAIN=auto lets Go fetch it, as for the tools above.
observability: export GOWORK = off
observability: export GOTOOLCHAIN = auto
observability:
	cd tools/observability && test -z "$$(gofmt -l .)" && go mod tidy -diff && go vet ./... && go test -count=1 $(GOTESTFLAGS) ./...

# Whether each module builds with the versions that its own go.mod names, which is
# what everyone else gets. That fails after a change that needs something new of
# proto/ or sdk/, until a commit after it has named that one: a go.mod can only
# name what is on main already. aspec/devops/cicd.md has the steps.
committed:
	$(call each_module,GOWORK=off GOFLAGS=-mod=readonly go build ./...)

# Known vulnerabilities in what the modules call, Go's own packages included, so
# the result also depends on the version of Go. It asks vuln.go.dev.
vuln: MODULES += tools/observability
vuln:
	GOTOOLCHAIN=auto go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
	$(call each_module,if [ "$$m" = tools/observability ]; then export GOWORK=off; fi && govulncheck ./...)

## Tests

# The runtimes against real agents and a real model endpoint, with the runner of
# each SDK. Variables say which; without them, everything skips. They cost model
# calls, so this target alone turns them on, and no other one passes the switch
# on. See aspec/devops/localdev.md.
unexport BOTCORE_TEST_REAL
test-real: $(NEEDS_POSTGRES) botcore $(NPM_INSTALLED)
	cd sdk && $(WITH_REAL) go test ./openresponses -run TestRealEndpoint -count=1 -v -timeout 60m
	cd ts && npm run --silent build && $(WITH_REAL) node --test --test-reporter=spec dist/openresponses/real.test.js
	cd example && $(WITH_DB) $(WITH_REAL) BOTCORE_TEST_REAL_ACP_SDK=go go test . -run TestACPRealAgents -count=1 -v -timeout 60m
	cd example && $(WITH_DB) $(WITH_REAL) BOTCORE_TEST_REAL_ACP_SDK=ts go test . -run TestACPRealAgents -count=1 -v -timeout 60m

# Everything except the failure tests and the conformance suite, on SQLite. The
# tests of ts/ that need a botcore are in test-db.
test: $(NPM_INSTALLED)
	$(call each_module,$(SKIP_SLOW) && $(WITH_SQLITE) go test -timeout $(TEST_TIMEOUT) $(GOTESTFLAGS) $${skip:+-skip "$$skip"} ./...)
	@echo "== ts" && cd ts && $(WITH_SQLITE) npm test --silent

# The same on Postgres. The SQLite store's own tests run here too, and the tests
# of ts/ that start bin/botcore.
test-db: $(NEEDS_POSTGRES) botcore $(NPM_INSTALLED)
	$(call each_module,$(SKIP_SLOW) && $(WITH_DB) go test -timeout $(TEST_TIMEOUT) $(GOTESTFLAGS) $${skip:+-skip "$$skip"} -count=1 ./...)
	@echo "== ts" && cd ts && $(WITH_DB) npm test --silent

# The failure tests: botcore and runner processes killed at random.
test-failure: $(NEEDS_POSTGRES)
	@if [ ! -f example/go.mod ]; then echo "== example: not there, skipped"; exit 0; fi; \
	cd example && $(WITH_DB) go test ./... -run '$(FAILURE_TESTS)' -count=1 -timeout $(FAILURE_TIMEOUT) $(GOTESTFLAGS)

test-failure-sqlite:
	cd example && $(WITH_SQLITE) go test ./... -run '$(FAILURE_TESTS)' -count=1 -timeout $(FAILURE_TIMEOUT) $(GOTESTFLAGS)

# Every SDK's runner against a real botcore. The suite builds what it starts.
conformance: $(NEEDS_POSTGRES) $(NPM_INSTALLED)
	cd conformance && $(WITH_DB) go test . -run '$(CONFORMANCE_TESTS)' -count=1 -timeout $(CONFORMANCE_TIMEOUT) $(GOTESTFLAGS)

# The same scenarios and the same records.
conformance-sqlite: $(NPM_INSTALLED)
	cd conformance && $(WITH_SQLITE) go test . -run '$(CONFORMANCE_TESTS)' -count=1 -timeout $(CONFORMANCE_TIMEOUT) $(GOTESTFLAGS)

# The time from storing an event to a live reader, while LOAD_TURNS turns run.
# With 1000 or more, it fails if the promised limit isn't kept.
LOAD_TURNS ?= 1000
test-load: $(NEEDS_POSTGRES)
	cd example && BOTCORE_TEST_LOAD_TURNS=$(LOAD_TURNS) $(WITH_DB) go test . -run '^TestLiveLatency$$' -v -count=1 -timeout 10m

test-all: observability test test-db test-failure test-failure-sqlite conformance conformance-sqlite

# A throwaway Postgres for local tests. It has no volume, so its data goes with
# it. The check uses TCP because the image's temporary set-up server listens only
# on its socket, and would look ready too early.
postgres:
	@if [ -n "$$(docker ps -q --filter 'name=^$(POSTGRES_CONTAINER)$$')" ]; then \
		echo "postgres: $(POSTGRES_CONTAINER) is already running"; \
	else \
		docker run --rm -d --name $(POSTGRES_CONTAINER) \
			-e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=botcore_test \
			-p 127.0.0.1:$(POSTGRES_PORT):5432 $(POSTGRES_IMAGE) >/dev/null || exit 1; \
	fi; \
	for i in $$(seq 60); do \
		if docker exec $(POSTGRES_CONTAINER) pg_isready -q -h 127.0.0.1 -U postgres -d botcore_test; then \
			echo "postgres: ready on 127.0.0.1:$(POSTGRES_PORT)"; exit 0; \
		fi; \
		sleep 1; \
	done; \
	echo "postgres: not ready after 60 seconds" >&2; exit 1

postgres-stop:
	docker stop $(POSTGRES_CONTAINER)

## Releases, the npm packages and the local run

.PHONY: binary dist image image-builder image-archive image-load npm-packages test-release test-image test-localrun

# What a release is built with. VERSION is a tag such as v0.1.0. Without it the
# binary says what Go knows about the build. This is the one place that names the
# variables, which are in server/cmd/botcore.
VERSION         ?=
COMMIT          ?= $(shell git rev-parse HEAD 2>/dev/null)
VERSION_PACKAGE := main
RELEASE_LDFLAGS  = -s -w $(if $(VERSION),-X $(VERSION_PACKAGE).version=$(VERSION)) $(if $(COMMIT),-X $(VERSION_PACKAGE).commit=$(COMMIT))
PLATFORMS       := linux_amd64 linux_arm64 darwin_amd64 darwin_arm64 windows_amd64 windows_arm64
IMAGE           ?= ghcr.io/prettysmartdev/botcore
IMAGE_TAG        = $(IMAGE):$(or $(VERSION:v%=%),dev)

# One binary as a release has it, static and for any system: GOOS=... GOARCH=... OUT=...
OUT ?= $(CURDIR)/bin/botcore
binary:
	@cd server && CGO_ENABLED=0 GOOS='$(GOOS)' GOARCH='$(GOARCH)' go build -trimpath -buildvcs=false -ldflags '$(strip $(RELEASE_LDFLAGS))' -o '$(OUT)' ./cmd/botcore

# All of them, as archives with checksums.txt in dist/release.
dist:
	@rm -rf dist/bin dist/release
	@for p in $(PLATFORMS); do \
		echo "== $$p"; os=$${p%_*}; ext=; if [ $$os = windows ]; then ext=.exe; fi; \
		$(MAKE) --no-print-directory binary GOOS=$$os GOARCH=$${p#*_} OUT="$(CURDIR)/dist/bin/$$p/botcore$$ext" || exit 1; \
	done
	node tools/release/pack.mjs dist/bin dist/release

# The image for this machine. A release builds the same file for two processors.
image:
	docker buildx build --load --tag '$(IMAGE_TAG)' --build-arg 'VERSION=$(VERSION)' --build-arg 'COMMIT=$(COMMIT)' .

# What a release pushes: the image for both processors in one file. That needs a
# builder of its own, which image-builder makes and selects. image-load takes
# the one for this machine out of it with skopeo, so what is tried is what is
# pushed.
BUILDKIT := moby/buildkit:v0.35.2@sha256:806a47f64ca083ba5729962932a9a5221cce2caf09948e20e671161835091f0c
image-builder:
	docker buildx create --use --driver docker-container --driver-opt 'image=$(BUILDKIT)'
image-archive:
	@mkdir -p dist
	docker buildx build --platform linux/amd64,linux/arm64 --provenance=false --output type=oci,dest=dist/image.tar \
		--build-arg 'VERSION=$(VERSION)' --build-arg 'COMMIT=$(COMMIT)' .
image-load:
	@rm -f dist/image-here.tar
	skopeo copy oci-archive:dist/image.tar 'docker-archive:dist/image-here.tar:$(IMAGE_TAG)'
	docker load --input dist/image-here.tar

# What a release publishes on npm, as .tgz files in dist/npm: the SDK, and
# @botcore/cli with the checksums that `make dist` made.
npm-packages: $(NPM_INSTALLED)
	cd ts && npm run --silent build
	node tools/release/npm.mjs '$(VERSION)' dist/release/checksums.txt dist/npm

# The launcher of @botcore/cli and the scripts of a release.
test-release:
	node --test npm/cli/test/*.test.js tools/release/*.test.mjs

# Whether the image that `make image` or `make image-load` left runs botcore for a developer.
test-image:
	node tools/release/tryimage.mjs '$(IMAGE_TAG)' $(if $(VERSION),'$(VERSION)' '$(COMMIT)')

# From an empty directory to a first reply, as a developer has it, with what this
# copy builds in place of what a release publishes.
test-localrun: $(NPM_INSTALLED)
	node tools/localrun/localrun.mjs
