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
PROTOC_GEN_CONNECT_VERSION := v2.2.0
CONTROLLER_GEN_VERSION     := v0.23.0

# The Kubernetes API that the tests of operator/ run against: etcd and
# kube-apiserver, from the releases of kubernetes-sigs/controller-tools. The checksums
# are those in its envtest-releases.yaml.
ENVTEST_VERSION := v1.37.0
ENVTEST_SHA512_linux_amd64  := 1d1c453633b72c161a5d5a886cde7ac850be1a2ac796a9e1d4ffacacc64868295bdd2d57aa66cd0c158f5ce510f5dfe3fbc61ac21bd3dcfb875bd70658aa663a
ENVTEST_SHA512_linux_arm64  := ae6a670502988200b0131c943758cfd3d3a58cf4e6247ef7f0e6a6467f1cd9a333c802e86101f0446b1b92a0e327387224e1e44fe1a4693da0929c6e529cfe9a
ENVTEST_SHA512_darwin_arm64 := fb38cfacdd71b5e97a4d4cceac861af5f55069cf783f0e49cf181bfc32eb3e557c2091a534dc5d38f1b92c5ba142bc1979f215a5385b3630ea6a661be6fa161b

# kind, which makes the cluster of `make e2e` in CI. The checksums are those of its release.
KIND_VERSION := v0.30.0
KIND_SHA256_linux_amd64  := 517ab7fc89ddeed5fa65abf71530d90648d9638ef0c4cde22c2c11f8097b8889
KIND_SHA256_linux_arm64  := 7ea2de9d2d190022ed4a8a4e3ac0636c8a455e460b9a13ccf19f15d07f4f00eb
KIND_SHA256_darwin_arm64 := ceaf40df1d1551c481fb50e3deb5c3deecad5fd599df5469626b70ddf52a1518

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
.PHONY: dev tools generate build botcore lint breaking layers outside committed observability chart chart-copy chart-golden chart-schemas vuln test test-db test-failure test-failure-sqlite test-load conformance conformance-sqlite test-all test-real postgres postgres-stop

# botcore on SQLite and the example runner, in one process that needs nothing but
# Go. It takes orders from the terminal, and runners and clients on BOTCORE_LISTEN.
dev: export BOTCORE_DATABASE_URL ?= sqlite:$(CURDIR)/make-dev.db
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
	GOTOOLCHAIN=auto go install connectrpc.com/connect/v2/cmd/protoc-gen-connect-go@$(PROTOC_GEN_CONNECT_VERSION)

# What the npm package needs, code generator included. It is installed again when
# the lock file changes.
NPM_INSTALLED := ts/node_modules/.package-lock.json
$(NPM_INSTALLED): ts/package-lock.json
	cd ts && npm ci
	@touch $@

# --clean empties proto/gen and ts/src/gen first, so code for a deleted .proto
# file goes too.
generate: $(NPM_INSTALLED) generate-operator
	cd proto && buf generate --clean

# The resources of the operator: their CRDs, their code, their documentation and what it
# may do in a cluster. All of it comes from the comments in operator/.
.PHONY: generate-operator envtest
CONTROLLER_GEN = go run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION)
generate-operator:
	@rm -rf operator/config/crd operator/config/rbac
	cd operator && $(CONTROLLER_GEN) object crd paths=./api/... output:crd:dir=config/crd
	cd operator && $(CONTROLLER_GEN) rbac:roleName=botcore-operator paths=./internal/... output:rbac:dir=config/rbac
	cd operator && go run ./internal/reference config/crd > ../docs/kubernetes-resources.md

# The programs for the tests of operator/, in bin/envtest. Without them those tests skip,
# unless BOTCORE_TEST_REQUIRE_ENVTEST=1 makes that a failure.
ENVTEST_PLATFORM := $(shell go env GOHOSTOS)_$(shell go env GOHOSTARCH)
ENVTEST_DIR      := $(CURDIR)/bin/envtest/$(ENVTEST_VERSION)
envtest: $(ENVTEST_DIR)/kube-apiserver
$(ENVTEST_DIR)/kube-apiserver:
	@sum='$(ENVTEST_SHA512_$(ENVTEST_PLATFORM))'; name=envtest-$(ENVTEST_VERSION)-$(subst _,-,$(ENVTEST_PLATFORM)).tar.gz; \
	if [ -z "$$sum" ]; then echo "envtest: no checksum for $(ENVTEST_PLATFORM)" >&2; exit 1; fi; \
	dir=$$(mktemp -d) && trap 'rm -rf "$$dir"' EXIT && \
	curl --fail --silent --show-error --location --proto '=https' --retry 5 --output "$$dir/$$name" \
		"https://github.com/kubernetes-sigs/controller-tools/releases/download/envtest-$(ENVTEST_VERSION)/$$name" && \
	(cd "$$dir" && echo "$$sum  $$name" | shasum -a 512 -c -) && \
	mkdir -p '$(ENVTEST_DIR)' && tar -xzf "$$dir/$$name" --strip-components=2 -C '$(ENVTEST_DIR)' && touch $@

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

# The Helm chart: whether Kubernetes would take what it makes of the values in its ci/,
# and whether it refuses what it should. Helm and kubeconform are tools of this module,
# which isn't in go.work, for the same reason.
chart chart-golden chart-schemas: export GOWORK = off
chart:
	cd tools/chart && test -z "$$(gofmt -l .)" && go mod tidy -diff && go vet ./... && go test -count=1 $(GOTESTFLAGS) ./...

# What the chart has from elsewhere, because it can only read its own files: the alerts,
# the dashboard, the resources of the operator and what it may do. `make chart` says if a
# file is left there that the operator doesn't have any more.
chart-copy:
	cp deploy/observability/alerts.yaml deploy/observability/dashboard.json deploy/chart/botcore/files/
	cp operator/config/rbac/role.yaml deploy/chart/botcore/files/operator-role.yaml
	cp operator/config/crd/*.yaml deploy/chart/botcore/crds/

# After a change of the chart that is meant. The difference belongs in the same commit.
chart-golden:
	cd tools/chart && go test -count=1 -run TestGolden . -update

# The schemas of Kubernetes that the resources are compared with, for other versions.
chart-schemas:
	cd tools/chart && go run ./fetch

# Known vulnerabilities in what the modules call, Go's own packages included, so
# the result also depends on the version of Go. It asks vuln.go.dev.
vuln: MODULES += tools/observability tools/chart
vuln:
	GOTOOLCHAIN=auto go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
	$(call each_module,if [ "$$m" = tools/observability ] || [ "$$m" = tools/chart ]; then export GOWORK=off; fi && govulncheck ./...)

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

# The operator, with a Kubernetes API and helm, without which the targets above skip
# what needs them. It ends the operator at every write, and they do at some.
.PHONY: test-operator
test-operator: envtest
	cd operator && BOTCORE_TEST_EVERY_CRASH=1 BOTCORE_TEST_REQUIRE_ENVTEST=1 BOTCORE_TEST_REQUIRE_HELM=1 go test $(GOTESTFLAGS) -count=1 -timeout 40m ./...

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
	cd example && BOTCORE_TEST_LOAD_TURNS=$(LOAD_TURNS) $(WITH_DB) go test . -run '^TestLiveLatency$$' -v -count=1 -timeout 10m $(GOTESTFLAGS)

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

.PHONY: binary operator-binary dist image operator-image image-builder image-archive operator-image-archive image-load operator-image-load npm-packages chart-package test-release test-image test-operator-image test-localrun
.PHONY: agent-host-binaries agent-host-image agent-host-image-archive agent-host-image-load test-agent-host-image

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
OPERATOR_IMAGE     ?= $(IMAGE)-operator
OPERATOR_IMAGE_TAG  = $(OPERATOR_IMAGE):$(or $(VERSION:v%=%),dev)
AGENT_HOST_IMAGE     ?= $(IMAGE)-agent-host
AGENT_HOST_IMAGE_TAG  = $(AGENT_HOST_IMAGE):$(or $(VERSION:v%=%),dev)
# The awman in the image of the agent hosts, which Dockerfile.agent-host names. Inside its build
# that file isn't there, and the build says it instead.
#
# For developers: AWMAN_BINARY=/a/path/awman puts an awman that you have built in its place, in
# agent-host-image, e2e-agent-hosts and chaos-demo. Its version is then "local-" and the start of
# its checksum, in the image's label and in `botcore-awman version`, so that nobody takes such an
# image for a release. What a release pushes can't be built with it.
AWMAN_BINARY  ?=
AWMAN_LOCAL   := $(if $(AWMAN_BINARY),$(shell sha256sum '$(AWMAN_BINARY)' | cut -c 1-12))
AWMAN_VERSION := $(if $(AWMAN_BINARY),local-$(AWMAN_LOCAL),$(if $(wildcard Dockerfile.agent-host),$(shell sed -n 's/^ARG AWMAN_VERSION=//p' Dockerfile.agent-host)))
NO_AWMAN_BINARY = $(if $(AWMAN_BINARY),$(error $@ takes only the awman that Dockerfile.agent-host names: leave AWMAN_BINARY out))

# One binary as a release has it, static and for any system: GOOS=... GOARCH=... OUT=...
OUT ?= $(CURDIR)/bin/botcore
binary:
	@cd server && CGO_ENABLED=0 GOOS='$(GOOS)' GOARCH='$(GOARCH)' go build -trimpath -buildvcs=false -ldflags '$(strip $(RELEASE_LDFLAGS))' -o '$(OUT)' ./cmd/botcore

# The same for the operator.
operator-binary: OUT = $(CURDIR)/bin/botcore-operator
operator-binary:
	@cd operator && CGO_ENABLED=0 GOOS='$(GOOS)' GOARCH='$(GOARCH)' go build -trimpath -buildvcs=false -ldflags '$(strip $(RELEASE_LDFLAGS))' -o '$(OUT)' ./cmd/botcore-operator

# The programs of ours in the image of the agent hosts, in the directory OUT. awman's microVMs
# run on no other system.
agent-host-binaries: OUT = $(CURDIR)/bin/agent-host
agent-host-binaries:
	@mkdir -p '$(OUT)' && cd awman && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -buildvcs=false \
		-ldflags '$(strip $(RELEASE_LDFLAGS) -X main.awmanVersion=$(AWMAN_VERSION))' -o '$(OUT)/' ./cmd/botcore-awman ./cmd/kvm-check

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

# The image of the operator.
operator-image:
	docker buildx build --load --file Dockerfile.operator --tag '$(OPERATOR_IMAGE_TAG)' --build-arg 'VERSION=$(VERSION)' --build-arg 'COMMIT=$(COMMIT)' .

# The image of the agent hosts, which there is for one processor only. AWMAN_BINARY takes the place
# of the stage "awman" in the file. It gets a directory of its own, as all of it goes to the build.
agent-host-image:
	$(if $(AWMAN_BINARY),$(if $(AWMAN_LOCAL),,$(error there is no awman at AWMAN_BINARY=$(AWMAN_BINARY))))
	$(if $(AWMAN_BINARY),@rm -rf dist/awman-local && mkdir -p dist/awman-local && cp '$(AWMAN_BINARY)' dist/awman-local/awman-linux-amd64)
	docker buildx build --load --platform linux/amd64 --file Dockerfile.agent-host --tag '$(AGENT_HOST_IMAGE_TAG)' \
		$(if $(AWMAN_BINARY),--build-context awman=dist/awman-local --build-arg 'AWMAN_VERSION=$(AWMAN_VERSION)') \
		--build-arg 'VERSION=$(VERSION)' --build-arg 'COMMIT=$(COMMIT)' .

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
operator-image-archive:
	@mkdir -p dist
	docker buildx build --platform linux/amd64,linux/arm64 --provenance=false --output type=oci,dest=dist/operator-image.tar \
		--file Dockerfile.operator --build-arg 'VERSION=$(VERSION)' --build-arg 'COMMIT=$(COMMIT)' .
operator-image-load:
	@rm -f dist/operator-image-here.tar
	skopeo copy oci-archive:dist/operator-image.tar 'docker-archive:dist/operator-image-here.tar:$(OPERATOR_IMAGE_TAG)'
	docker load --input dist/operator-image-here.tar
agent-host-image-archive:
	$(NO_AWMAN_BINARY)@mkdir -p dist
	docker buildx build --platform linux/amd64 --provenance=false --output type=oci,dest=dist/agent-host-image.tar \
		--file Dockerfile.agent-host --build-arg 'VERSION=$(VERSION)' --build-arg 'COMMIT=$(COMMIT)' .
agent-host-image-load:
	@rm -f dist/agent-host-image-here.tar
	skopeo copy --override-arch amd64 oci-archive:dist/agent-host-image.tar 'docker-archive:dist/agent-host-image-here.tar:$(AGENT_HOST_IMAGE_TAG)'
	docker load --input dist/agent-host-image-here.tar

# What a release publishes on npm, as .tgz files in dist/npm: the SDK, and
# @botcore/cli with the checksums that `make dist` made.
npm-packages: $(NPM_INSTALLED)
	cd ts && npm run --silent build
	node tools/release/npm.mjs '$(VERSION)' dist/release/checksums.txt dist/npm

# The Helm charts that a release publishes, in dist/chart, and whether Helm can use them.
chart-package: export GOWORK = off
chart-package:
	node tools/release/chart.mjs '$(VERSION)' '$(COMMIT)' dist/chart
	@cd tools/chart && for values in plain operator; do \
		go tool helm.sh/helm/v4/cmd/helm template botcore '../../dist/chart/botcore-$(VERSION:v%=%).tgz' --kube-version 1.30.0 \
			-f ../../deploy/chart/botcore/ci/$$values.yaml | grep 'image: "ghcr.io/prettysmartdev/botcore:$(VERSION:v%=%)"' || exit 1; \
	done
	@cd tools/chart && go tool helm.sh/helm/v4/cmd/helm template hosts '../../dist/chart/botcore-agent-hosts-$(VERSION:v%=%).tgz' --kube-version 1.33.0 \
		-f ../../deploy/chart/botcore-agent-hosts/ci/plain.yaml | grep 'image: "ghcr.io/prettysmartdev/botcore-agent-host:$(VERSION:v%=%)"'

# The launcher of @botcore/cli and the scripts of a release.
test-release:
	node --test npm/cli/test/*.test.js tools/release/*.test.mjs

# Whether the image that `make image` or `make image-load` left runs botcore for a developer.
test-image:
	node tools/release/tryimage.mjs '$(IMAGE_TAG)' $(if $(VERSION),'$(VERSION)' '$(COMMIT)')

# Whether the image of the operator starts, doesn't run as root and says what it is.
# What it does in a cluster is tried by e2e.
test-operator-image:
	node tools/release/tryoperator.mjs '$(OPERATOR_IMAGE_TAG)' $(if $(VERSION),'$(VERSION)' '$(COMMIT)')

# Whether the image of the agent hosts has what the chart needs of it. No microVM is started.
test-agent-host-image:
	deploy/agent-hosts/try-image.sh '$(AGENT_HOST_IMAGE_TAG)' '$(AWMAN_VERSION)' '$(VERSION)' '$(COMMIT)'

# Whether awman's own release workflow built the binary that Dockerfile.agent-host names. It
# downloads the binary, compares the checksum, and asks GitHub, for which gh needs a token.
.PHONY: verify-awman
verify-awman:
	$(NO_AWMAN_BINARY)@mkdir -p dist/awman
	curl --fail --silent --show-error --location --proto '=https' --retry 5 --output dist/awman/awman-linux-amd64 \
		'https://github.com/prettysmartdev/awman/releases/download/$(AWMAN_VERSION)/awman-linux-amd64'
	echo "$$(node tools/release/awman.mjs sha256)  dist/awman/awman-linux-amd64" | sha256sum --check
	gh attestation verify dist/awman/awman-linux-amd64 --repo prettysmartdev/awman \
		--signer-workflow prettysmartdev/awman/.github/workflows/release.yml

# Everything together in a cluster that kind makes: the chart, the operator, runners and turns, and
# what happens to an installation. See e2e/doc.go. It needs Docker, kind, kubectl and helm, whose
# names KIND, KUBECTL and HELM can change. `make kind` gets the version of kind that CI has, which
# is then taken. KIND_IMAGE is the image of the nodes, without which kind takes its own. E2E chooses
# tests by their names, and KEEP=1 leaves the cluster there. e2e-run takes the images as they are,
# so they can come from elsewhere under the names below.
.PHONY: e2e e2e-images e2e-run kind
PINNED_KIND    := $(CURDIR)/bin/kind/$(KIND_VERSION)/kind
KIND           ?= $(or $(wildcard $(PINNED_KIND)),kind)
E2E            ?= .
E2E_TIMEOUT    ?= 60m
E2E_NODE_IMAGE ?= node:22-slim
e2e: e2e-images e2e-run
e2e-images: $(NPM_INSTALLED)
	$(MAKE) image VERSION=v0.0.0-e2e.1 IMAGE_TAG=botcore-e2e:v1
	$(MAKE) image VERSION=v0.0.0-e2e.2 IMAGE_TAG=botcore-e2e:v2
	@rm -rf bin/e2e && mkdir -p bin/e2e
	@# One with newer tables, from a copy with one more migration.
	e2e/next-tables.sh bin/e2e/next
	$(MAKE) -C bin/e2e/next image VERSION=v0.0.0-e2e.3 COMMIT='$(COMMIT)' IMAGE_TAG=botcore-e2e:v3
	$(MAKE) operator-image VERSION=v0.0.0-e2e.1 OPERATOR_IMAGE_TAG=botcore-operator-e2e:v1
	$(MAKE) operator-image VERSION=v0.0.0-e2e.2 OPERATOR_IMAGE_TAG=botcore-operator-e2e:v2
	cd e2e && CGO_ENABLED=0 GOOS=linux go build -trimpath -o ../bin/e2e/image/agents ./cmd/agents
	printf 'FROM scratch\nCOPY agents /agents\nUSER 65532:65532\nENTRYPOINT ["/agents"]\n' | docker build --tag botcore-agents-e2e:v1 --file - bin/e2e/image
	@# The SDK for TypeScript with nothing but what an app gets of it, and the test runner in it.
	cd ts && npm run --silent build
	mkdir bin/e2e/typed && cp -R ts/package.json ts/package-lock.json ts/dist e2e/runner.mjs bin/e2e/typed
	cd bin/e2e/typed && npm ci --omit=dev --ignore-scripts
	@# A peer of the SDK, which npm leaves out here because it is a tool of ours, too.
	mkdir -p bin/e2e/typed/node_modules/@opentelemetry && cp -R ts/node_modules/@opentelemetry/api bin/e2e/typed/node_modules/@opentelemetry/
	printf 'FROM $(E2E_NODE_IMAGE)\nCOPY . /app\nUSER 65532:65532\nENTRYPOINT ["node", "/app/runner.mjs"]\n' | docker build --tag botcore-typed-e2e:v1 --file - bin/e2e/typed
	@# Built, because kind can't load an image that Docker has pulled for one processor of many.
	echo 'FROM $(POSTGRES_IMAGE)' | docker build --tag botcore-postgres-e2e:v1 -
e2e-run:
	cd e2e && BOTCORE_TEST_KIND=1 KIND='$(KIND)' go test -count=1 -v -timeout $(E2E_TIMEOUT) -run '$(E2E)' .

# The suite for the agent hosts on Kubernetes: a cluster of k3s in containers, botcore's chart
# and that of the agent hosts, and what happens to their pods and nodes. See
# e2e/agenthosts/doc.go. It needs Docker, and Helm, for which it takes that of tools/chart
# without HELM. AGENT_HOSTS chooses what the hosts run: "kvm" is awman with microVMs, which
# needs a /dev/kvm, and "standin" plays awman anywhere. Without it the machine decides. E2E and
# KEEP=1 are as above, and SOAK_TURNS is how many turns TestSoak submits.
.PHONY: e2e-agent-hosts e2e-agent-hosts-images e2e-agent-hosts-run
AGENT_HOSTS             ?=
SOAK_TURNS              ?= 40
E2E_AGENT_HOSTS_TIMEOUT ?= 90m
E2E_HOSTS                = bin/e2e-hosts
E2E_REGISTRY_IMAGE       = registry:2@sha256:a3d8aaa63ed8681a604f1dea0aa03f100d5895b6a58ace528858a7b332415373
e2e-agent-hosts: e2e-agent-hosts-images e2e-agent-hosts-run
e2e-agent-hosts-images:
	$(MAKE) image VERSION=v0.0.0-e2e.1 IMAGE_TAG=botcore-e2e:v1
	$(MAKE) image VERSION=v0.0.0-e2e.2 IMAGE_TAG=botcore-e2e:v2
	$(MAKE) agent-host-image VERSION=v0.0.0-e2e.1 AGENT_HOST_IMAGE_TAG=botcore-agent-host-e2e:real
	@rm -rf $(E2E_HOSTS) && mkdir -p $(E2E_HOSTS)
	cd e2e && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o ../$(E2E_HOSTS)/hostkit ./cmd/hostkit
	cd awman && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o ../$(E2E_HOSTS)/ ./killtest/cmd/fakeawman ./killtest/cmd/fakeagent
	cp e2e/agenthosts/guest/scripted $(E2E_HOSTS)/
	@# The image of a release with one program more, which asks awman and tries addresses.
	printf 'FROM botcore-agent-host-e2e:real\nCOPY hostkit /usr/local/bin/\n' | docker build --platform linux/amd64 --tag botcore-agent-host-e2e:kvm --file - $(E2E_HOSTS)
	@# That one with the stand-in in place of awman and of the check for KVM.
	printf 'FROM botcore-agent-host-e2e:kvm\nCOPY hostkit /usr/local/bin/awman\nCOPY fakeawman fakeagent /usr/local/bin/\nCOPY --chmod=755 yes /usr/local/bin/kvm-check\nENV KILLTEST_LEDGER=http://control.e2e-kit.svc.cluster.local:9000 KILLTEST_STOP_TAKES=150ms\n' > $(E2E_HOSTS)/standin
	printf '#!/bin/sh\nexit 0\n' > $(E2E_HOSTS)/yes
	docker build --platform linux/amd64 --tag botcore-agent-host-e2e:standin --file $(E2E_HOSTS)/standin $(E2E_HOSTS)
	docker build --platform linux/amd64 --tag botcore-guest-e2e:v1 --file e2e/agenthosts/guest/Dockerfile $(E2E_HOSTS)
	echo 'FROM $(POSTGRES_IMAGE)' | docker build --tag botcore-postgres-e2e:v1 -
	docker pull --quiet --platform linux/amd64 $(E2E_REGISTRY_IMAGE)
	docker tag $(E2E_REGISTRY_IMAGE) botcore-registry-e2e:v1
e2e-agent-hosts-run:
	cd e2e && BOTCORE_TEST_AGENT_HOSTS=1 AGENT_HOSTS='$(AGENT_HOSTS)' SOAK_TURNS='$(SOAK_TURNS)' go test -count=1 -v -timeout $(E2E_AGENT_HOSTS_TIMEOUT) -run '$(E2E)' ./agenthosts
kind: $(PINNED_KIND)
$(PINNED_KIND):
	@sum='$(KIND_SHA256_$(ENVTEST_PLATFORM))'; \
	if [ -z "$$sum" ]; then echo "kind: no checksum for $(ENVTEST_PLATFORM)" >&2; exit 1; fi; \
	mkdir -p '$(@D)' && \
	curl --fail --silent --show-error --location --proto '=https' --retry 5 --output '$@.new' \
		"https://github.com/kubernetes-sigs/kind/releases/download/$(KIND_VERSION)/kind-$(subst _,-,$(ENVTEST_PLATFORM))" && \
	echo "$$sum  $@.new" | shasum -a 256 -c - && chmod +x '$@.new' && mv '$@.new' '$@'

# The chaos demo: one job with a list of outside actions, while the sandbox, the runner, awman
# and botcore are killed one after the other, beside a plain retry loop that dies at the same
# points. It does that on two threads: one of a plain agent, and one of aw with the journal. It
# ends with an error if an action of the job arrived twice, a turn ended twice, a turn with the
# journal isn't done or a sandbox is left. docs/chaos-demo.md says what it shows.
#
# On one machine, MODE is standin or kvm: kvm is the awman that Dockerfile.agent-host names, with
# real microVMs, and needs Linux on x86-64, a /dev/kvm and Docker; standin plays awman and the
# sandbox anywhere. Without MODE the machine decides.
#
# In a cluster, KUBE_CONTEXT names it, NAMESPACE is one that doesn't exist yet, which the demo
# makes and removes, and KVM_GID is the group of /dev/kvm on the nodes. The nodes have to get the
# two images of `make chaos-demo-images` under the names CHAOS_DEMO_BOTCORE_IMAGE and
# CHAOS_DEMO_HOST_IMAGE. It needs kubectl, Helm and Docker.
#
# CHAOS_DEMO_ARGS are more flags of awman/killtest/cmd/chaosdemo.
.PHONY: chaos-demo chaos-demo-programs chaos-demo-awman chaos-demo-guest chaos-demo-images
CHAOS_DEMO        = bin/chaos-demo
MODE             ?=
KUBE_CONTEXT     ?=
NAMESPACE        ?= chaos-demo
KVM_GID          ?=
HELM             ?= helm
KUBECTL          ?= kubectl
CHAOS_DEMO_ARGS  ?=
CHAOS_DEMO_GUEST         ?= botcore-chaos-demo-guest:latest
CHAOS_DEMO_GUEST_AW      ?= botcore-chaos-demo-guest-aw:latest
CHAOS_DEMO_BOTCORE_IMAGE ?= botcore-chaos-demo:dev
CHAOS_DEMO_HOST_IMAGE    ?= botcore-chaos-demo-host:dev
AWMAN_SHA256     := $(if $(wildcard Dockerfile.agent-host),$(shell sed -n 's/^ARG AWMAN_SHA256=//p' Dockerfile.agent-host))
CHAOS_DEMO_HAS_KVM := $(shell [ "$$(uname -sm)" = "Linux x86_64" ] && [ -r /dev/kvm ] && [ -w /dev/kvm ] && command -v docker >/dev/null && echo yes)
CHAOS_DEMO_REAL     = $(if $(KUBE_CONTEXT),,$(if $(filter standin,$(MODE)),,$(if $(MODE),yes,$(CHAOS_DEMO_HAS_KVM))))
CHAOS_DEMO_WHERE    = $(if $(KUBE_CONTEXT),-context '$(KUBE_CONTEXT)' -namespace '$(NAMESPACE)' -kvm-gid '$(or $(KVM_GID),0)' -helm '$(HELM)' -kubectl '$(KUBECTL)' \
	-botcore-image '$(CHAOS_DEMO_BOTCORE_IMAGE)' -host-image '$(CHAOS_DEMO_HOST_IMAGE)',$(if $(MODE),-mode $(MODE)))
chaos-demo: chaos-demo-programs $(if $(CHAOS_DEMO_REAL),chaos-demo-awman chaos-demo-guest) $(if $(KUBE_CONTEXT),chaos-demo-guest)
	$(CHAOS_DEMO)/chaosdemo -bin $(CHAOS_DEMO) -guest '$(CHAOS_DEMO_GUEST)' -guest-aw '$(CHAOS_DEMO_GUEST_AW)' $(CHAOS_DEMO_WHERE) $(CHAOS_DEMO_ARGS)
chaos-demo-programs:
	@mkdir -p $(CHAOS_DEMO)
	cd server && go build -o ../$(CHAOS_DEMO)/botcore ./cmd/botcore
	cd awman && go build -o ../$(CHAOS_DEMO)/ ./killtest/cmd/chaosdemo ./killtest/cmd/runner ./killtest/cmd/fakeawman ./killtest/cmd/fakeagent ./cmd/botcore-awman
# awman from its release, with the checksum that the image of the agent hosts has, or AWMAN_BINARY.
chaos-demo-awman:
	@mkdir -p $(CHAOS_DEMO)
	@if [ -n '$(AWMAN_BINARY)' ]; then \
		cp '$(AWMAN_BINARY)' $(CHAOS_DEMO)/awman.new && chmod +x $(CHAOS_DEMO)/awman.new && mv $(CHAOS_DEMO)/awman.new $(CHAOS_DEMO)/awman; \
	elif ! echo '$(AWMAN_SHA256)  $(CHAOS_DEMO)/awman' | shasum -a 256 -c - >/dev/null 2>&1; then \
		curl --fail --silent --show-error --location --proto '=https' --retry 5 --output $(CHAOS_DEMO)/awman.new \
			'https://github.com/prettysmartdev/awman/releases/download/$(AWMAN_VERSION)/awman-linux-amd64' && \
		echo '$(AWMAN_SHA256)  $(CHAOS_DEMO)/awman.new' | shasum -a 256 -c - && \
		chmod +x $(CHAOS_DEMO)/awman.new && mv $(CHAOS_DEMO)/awman.new $(CHAOS_DEMO)/awman; \
	fi
# The images of the guests: that of e2e/agenthosts, whose agent is a shell script, and one with aw
# and the components of the demo's manifest.
chaos-demo-guest:
	@mkdir -p $(CHAOS_DEMO)/guest $(CHAOS_DEMO)/guest-aw
	cd e2e && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o ../$(CHAOS_DEMO)/guest/hostkit ./cmd/hostkit
	cp e2e/agenthosts/guest/scripted $(CHAOS_DEMO)/guest/
	docker build --quiet --platform linux/amd64 --tag '$(CHAOS_DEMO_GUEST)' --file e2e/agenthosts/guest/Dockerfile $(CHAOS_DEMO)/guest
	cd awman && go run ./killtest/cmd/chaosdemo manifest > ../$(CHAOS_DEMO)/guest-aw/aw.toml
	docker build --quiet --platform linux/amd64 --tag '$(CHAOS_DEMO_GUEST_AW)' --file awman/killtest/cmd/chaosdemo/Dockerfile $(CHAOS_DEMO)/guest-aw
# The images for a cluster: botcore, and the agent hosts with the demo's program beside the
# runner. Nothing is pushed: the nodes get them by `k3s ctr images import`, or from a registry
# of yours under other names.
chaos-demo-images: chaos-demo-guest
	$(MAKE) image VERSION=v0.0.0-chaos-demo IMAGE_TAG='$(CHAOS_DEMO_BOTCORE_IMAGE)'
	$(MAKE) agent-host-image VERSION=v0.0.0-chaos-demo AGENT_HOST_IMAGE_TAG=botcore-chaos-demo-host-base:dev
	@mkdir -p $(CHAOS_DEMO)/image
	cd awman && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o ../$(CHAOS_DEMO)/image/chaosdemo ./killtest/cmd/chaosdemo
	printf 'FROM botcore-chaos-demo-host-base:dev\nCOPY chaosdemo /usr/local/bin/\n' | docker build --quiet --platform linux/amd64 --tag '$(CHAOS_DEMO_HOST_IMAGE)' --file - $(CHAOS_DEMO)/image

# From an empty directory to a first reply, as a developer has it, with what this
# copy builds in place of what a release publishes.
test-localrun: $(NPM_INSTALLED)
	node tools/localrun/localrun.mjs
