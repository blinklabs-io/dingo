# Determine root directory
ROOT_DIR=$(shell dirname $(realpath $(firstword $(MAKEFILE_LIST))))

# Gather all .go files for use in dependencies below. Exclude local git
# worktrees so sibling checkouts do not affect formatting or rebuild inputs.
GO_FILES=$(shell find $(ROOT_DIR) -path '$(ROOT_DIR)/.worktrees' -prune -o -name '*.go' -print)

# Gather every Go module directory. Nested modules have their own go.mod and
# are therefore outside the root module's ./..., so they need their own run.
GO_MODULE_DIRS=$(shell find $(ROOT_DIR) -path '$(ROOT_DIR)/.worktrees' -prune -o -path '$(ROOT_DIR)/.claude' -prune -o -path '$(ROOT_DIR)/.tools' -prune -o -name go.mod -print | xargs -n1 dirname)
NESTED_GO_MODULE_DIRS=$(filter-out $(ROOT_DIR),$(GO_MODULE_DIRS))

# Gather list of expected binaries
BINARIES=$(shell cd $(ROOT_DIR)/cmd && ls -1 | grep -v ^common)

# Extract Go module name from go.mod
GOMODULE=$(shell grep ^module $(ROOT_DIR)/go.mod | awk '{ print $$2 }')
TOOLS_BIN=$(ROOT_DIR)/.tools/bin
HOST_OS=$(shell uname -s | tr '[:upper:]' '[:lower:]')
HOST_ARCH=$(shell uname -m)
PROTOC_VERSION=32.1
PROTOC_OS=$(if $(filter darwin,$(HOST_OS)),osx,$(HOST_OS))
PROTOC_ARCH=$(if $(filter arm64 aarch64,$(HOST_ARCH)),aarch_64,$(if $(filter x86_64 amd64,$(HOST_ARCH)),x86_64,$(error unsupported HOST_ARCH $(HOST_ARCH); supported: x86_64/amd64, arm64/aarch64)))
PROTOC_DIR=$(ROOT_DIR)/.tools/protoc-$(PROTOC_VERSION)-$(PROTOC_OS)-$(PROTOC_ARCH)
PROTOC_ZIP=$(ROOT_DIR)/.tools/protoc-$(PROTOC_VERSION)-$(PROTOC_OS)-$(PROTOC_ARCH).zip
PROTOC=$(PROTOC_DIR)/bin/protoc
SQLC_VERSION=v1.31.1
SQLC_SUM=h1:+V+BjBJfFNPX/RFfL8eiZD9jk9lVJUEGGllWvnYNqbc=
SQLC_MODULE=github.com/sqlc-dev/sqlc
SQLC=go run $(SQLC_MODULE)/cmd/sqlc@$(SQLC_VERSION)
GOVULNCHECK_VERSION=v1.8.0
GOVULNCHECK_SUM=h1:clG4qBU6zH5VKjti8n5j8BBuYzoSha392xXMkXS351U=
GOVULNCHECK_MODULE=golang.org/x/vuln
GOVULNCHECK=go run $(GOVULNCHECK_MODULE)/cmd/govulncheck@$(GOVULNCHECK_VERSION)
PROTOC_SHA256_osx_aarch_64=a7b51b2113862690fa52c62f8891a6037bafb9db88d4f9924c486de9d9bb89d5
PROTOC_SHA256_osx_x86_64=f9caa5b4d0b537acffb0ffd7d53225511a5574ef903fca550ea9e7600987f13b
PROTOC_SHA256_linux_aarch_64=4a802ed23d70f7bad7eb19e5a3e724b3aa967250d572cadfd537c1ba939aee6a
PROTOC_SHA256_linux_x86_64=e9c129c176bb7df02546c4cd6185126ca53c89e7d2f09511e209319704b5dd7e
PROTOC_SHA256=$(PROTOC_SHA256_$(PROTOC_OS)_$(PROTOC_ARCH))

define VERIFY_GO_MODULE
	actual="$$(go mod download -json $(1)@$(2) | sed -n 's/^[[:space:]]*"Sum": "\(.*\)",/\1/p')"; \
		test "$$actual" = "$(3)"
endef

# Set version strings: use env vars if set, else git
VERSION ?= $(shell git describe --tags --exact-match 2>/dev/null)
# Slice exactly the first 7 chars of the full commit SHA. `git rev-parse
# --short=7` only sets a 7-char minimum and lengthens the abbreviation on an
# ambiguous prefix -- more likely under the release job's fetch-depth: 0 full
# history -- which would diverge from the Homebrew formula bump. The formula
# slices the first 7 of github.sha the same way, so both paths stamp an
# identical, deterministic version.CommitHash.
COMMIT_HASH ?= $(shell git rev-parse HEAD | cut -c1-7)
GO_LDFLAGS=-ldflags "-s -w -X '$(GOMODULE)/internal/version.Version=$(VERSION)' -X '$(GOMODULE)/internal/version.CommitHash=$(COMMIT_HASH)'"
BUILD_TAGS ?= dingo_extra_plugins
CGO_ENABLED ?= 0
BENCH_GATE_OUT ?= bench-gate.txt
BENCH_GATE_ROUNDS ?= 10
# EXTRA_BUILD_TAGS is empty for release builds. Test image builds set it to
# dingo_debug, which turns on the internal/check assertions.
EXTRA_BUILD_TAGS ?=
GO_TAG_FLAGS=$(if $(strip $(BUILD_TAGS) $(EXTRA_BUILD_TAGS)),-tags "$(strip $(BUILD_TAGS) $(EXTRA_BUILD_TAGS))",)
# Test targets add dingo_debug so the assertions run under make test.
TEST_TAG_FLAGS=-tags "$(strip $(BUILD_TAGS) dingo_debug)"
# The race detector remains enabled for modernc packages; only checkptr is
# disabled because translated C performs pointer arithmetic on every access.
RACE_GCFLAGS=-gcflags=modernc.org/...=-d=checkptr=0
# nilaway and modernize accept -tags but ignore it ("no effect"); their package
# loader reads build tags from GOFLAGS only, so pass them there or every
# BUILD_TAGS-gated file goes unanalyzed.
comma := ,
empty :=
space := $(empty) $(empty)
ANALYZER_GOFLAGS=$(strip $(GOFLAGS) $(if $(strip $(BUILD_TAGS)),-tags=$(subst $(space),$(comma),$(strip $(BUILD_TAGS))),))
# Cover all blinklabs-io modules dingo depends on (gouroboros, plutigo, bursa,
# bark, ouroboros-mock, ...) without descending into third-party/stdlib deps.
NILAWAY_FLAGS ?= -include-pkgs=github.com/blinklabs-io
# Generated sqlc and protobuf packages are validated by their generators;
# run modernize only against hand-written packages to avoid generator drift.
MODERNIZE_FLAGS ?=
MODERNIZE_PACKAGES=$(shell go list $(GO_TAG_FLAGS) -f '{{if .GoFiles}}{{.ImportPath}}{{end}}' ./... | grep -Ev '/database/plugin/(blob/(aws|gcs)|metadata/(mysql|postgres)|metadata/sqlstore/internal/query/(mysql|postgres|sqlite))$$|/midnight$$|/plugin/(pluginrpc|backuprpc)$$')

.PHONY: all build help install uninstall mod-tidy clean format golines lint nilaway modernize import-boundaries docs-parity config-parity proto sql sql-check govulncheck test test-live-lifecycle bench bench-storage-scale bench-ci bench-gate bench-leios-db bench-mempool bench-mempool-normal bench-mempool-degenerate bench-mempool-revalidation test-load test-load-log test-load-profile test-devnet

# Default target
all: format build ## Format and build (default)

help: ## Show this help
	@awk 'BEGIN {FS = ":.*?## "; printf "\nUsage:\n  make \033[36m<target>\033[0m\n\nTargets:\n"} /^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# Build target
build: mod-tidy $(BINARIES) ## Run mod-tidy, then build every command binary

# Builds and installs binary in ~/.local/bin
install: build ## Run build, then install the binaries to ~/.local/bin
	mkdir -p $(HOME)/.local/bin
	mv $(BINARIES) $(HOME)/.local/bin

uninstall: ## Remove installed binaries from ~/.local/bin
	rm -f $(addprefix $(HOME)/.local/bin/,$(BINARIES))

mod-tidy: ## Run go mod tidy
	# Needed to fetch new dependencies and add them to go.mod
	go mod tidy
	@for dir in $(NESTED_GO_MODULE_DIRS); do \
		(cd $$dir && go mod tidy) || exit 1; \
	done

clean: ## Remove compiled binaries
	rm -f $(BINARIES)

format: mod-tidy ## Run mod-tidy, then format code
	go fmt ./...
	gofmt -s -w $(GO_FILES)

golines: ## Enforce 80-character line limit
	golines -w --ignore-generated --chain-split-dots --max-len=80 --reformat-tags .

# golangci-lint covers one module per run. The loop reaches every nested
# module. CI runs the same scopes in the `check` job of
# .github/workflows/go-test.yml; internal/docsparity's
# TestLintCoversEveryGoModule fails until every go.mod has a step there.
lint: import-boundaries ## Run import-boundaries, golangci-lint, nilaway, and modernize
	@for dir in $(GO_MODULE_DIRS); do \
		echo "golangci-lint run ./... ($$dir)"; \
		(cd $$dir && golangci-lint run ./...) || exit 1; \
	done
	$(MAKE) nilaway modernize

# CI runs these same targets in the lint job.
#
# The analysis driver loads every package's test variants unless -test=false;
# -exclude-test-files only filters diagnostics, and loading them takes the peak
# past the 16 GB of a hosted runner. An unlimited run still peaks there without
# them, so GOMEMLIMIT holds it near 11 GB.
nilaway: export GOMEMLIMIT ?= 10GiB
nilaway: ## Fail on NilAway findings in production code
	# Test fixtures establish preconditions with testify assertions that nilaway
	# cannot track across calls; analyze production code here.
	GOFLAGS="$(ANALYZER_GOFLAGS)" nilaway $(NILAWAY_FLAGS) -test=false ./...

modernize: ## Fail on modernize findings in hand-written packages
	GOFLAGS="$(ANALYZER_GOFLAGS)" modernize $(MODERNIZE_FLAGS) $(MODERNIZE_PACKAGES)

import-boundaries: ## Check reviewed package import boundaries
	go test ./internal/architecture

docs-parity: ## Check docs against go.mod, the Makefile, and the DevNet compose file
	go test ./internal/docsparity

config-parity: ## Fail if the embedded network configs drift from docker-cardano-configs
	./bin/config-parity.sh

proto: $(PROTOC) ## Generate Go code from protobuf definitions
	go build -o $(TOOLS_BIN)/protoc-gen-go google.golang.org/protobuf/cmd/protoc-gen-go
	go build -o $(TOOLS_BIN)/protoc-gen-go-grpc google.golang.org/grpc/cmd/protoc-gen-go-grpc
	PATH="$(TOOLS_BIN):$$PATH" $(PROTOC) \
		-I $(ROOT_DIR) \
		--go_out=$(ROOT_DIR) \
		--go_opt=module=$(GOMODULE) \
		--go_opt=Mmidnight/proto/midnight_state.proto=$(GOMODULE)/midnight \
		--go-grpc_out=$(ROOT_DIR) \
		--go-grpc_opt=module=$(GOMODULE) \
		--go-grpc_opt=Mmidnight/proto/midnight_state.proto=$(GOMODULE)/midnight \
		$(ROOT_DIR)/midnight/proto/midnight_state.proto
	PATH="$(TOOLS_BIN):$$PATH" $(PROTOC) \
		-I $(ROOT_DIR) \
		--go_out=$(ROOT_DIR) \
		--go_opt=module=$(GOMODULE) \
		--go_opt=Msdk/plugin/proto/plugin.proto=$(GOMODULE)/plugin/pluginrpc \
		--go-grpc_out=$(ROOT_DIR) \
		--go-grpc_opt=module=$(GOMODULE) \
		--go-grpc_opt=Msdk/plugin/proto/plugin.proto=$(GOMODULE)/plugin/pluginrpc \
		$(ROOT_DIR)/sdk/plugin/proto/plugin.proto
	PATH="$(TOOLS_BIN):$$PATH" $(PROTOC) \
		-I $(ROOT_DIR) \
		--go_out=$(ROOT_DIR)/sdk \
		--go_opt=module=$(GOMODULE)/sdk \
		--go_opt=Msdk/plugin/proto/plugin.proto=$(GOMODULE)/sdk/plugin/internal/pluginrpc \
		--go-grpc_out=$(ROOT_DIR)/sdk \
		--go-grpc_opt=module=$(GOMODULE)/sdk \
		--go-grpc_opt=Msdk/plugin/proto/plugin.proto=$(GOMODULE)/sdk/plugin/internal/pluginrpc \
		$(ROOT_DIR)/sdk/plugin/proto/plugin.proto
	PATH="$(TOOLS_BIN):$$PATH" $(PROTOC) \
		-I $(ROOT_DIR) \
		--go_out=$(ROOT_DIR) \
		--go_opt=module=$(GOMODULE) \
		--go_opt=Msdk/plugin/proto/backup.proto=$(GOMODULE)/plugin/backuprpc \
		--go-grpc_out=$(ROOT_DIR) \
		--go-grpc_opt=module=$(GOMODULE) \
		--go-grpc_opt=Msdk/plugin/proto/backup.proto=$(GOMODULE)/plugin/backuprpc \
		$(ROOT_DIR)/sdk/plugin/proto/backup.proto
	PATH="$(TOOLS_BIN):$$PATH" $(PROTOC) \
		-I $(ROOT_DIR) \
		--go_out=$(ROOT_DIR)/sdk \
		--go_opt=module=$(GOMODULE)/sdk \
		--go_opt=Msdk/plugin/proto/backup.proto=$(GOMODULE)/sdk/storage/backup \
		--go-grpc_out=$(ROOT_DIR)/sdk \
		--go-grpc_opt=module=$(GOMODULE)/sdk \
		--go-grpc_opt=Msdk/plugin/proto/backup.proto=$(GOMODULE)/sdk/storage/backup \
		$(ROOT_DIR)/sdk/plugin/proto/backup.proto

sql: ## Generate typed database/sql queries with pinned sqlc
	$(call VERIFY_GO_MODULE,$(SQLC_MODULE),$(SQLC_VERSION),$(SQLC_SUM))
	$(SQLC) generate

sql-check: sql ## Run sql, then fail when checked-in sqlc output is stale
	git diff --exit-code -- database/plugin/metadata/sqlstore/internal/query

govulncheck: ## Fail on known vulnerabilities reachable from source, including the Go toolchain/stdlib
	$(call VERIFY_GO_MODULE,$(GOVULNCHECK_MODULE),$(GOVULNCHECK_VERSION),$(GOVULNCHECK_SUM))
	GOTOOLCHAIN=auto $(GOVULNCHECK) $(GO_TAG_FLAGS) ./...

$(PROTOC):
	mkdir -p $(TOOLS_BIN) $(PROTOC_DIR)
	test -n "$(PROTOC_SHA256)"
	curl -fL -o $(PROTOC_ZIP) https://github.com/protocolbuffers/protobuf/releases/download/v$(PROTOC_VERSION)/protoc-$(PROTOC_VERSION)-$(PROTOC_OS)-$(PROTOC_ARCH).zip
	if command -v sha256sum >/dev/null 2>&1; then \
		printf '%s  %s\n' "$(PROTOC_SHA256)" "$(PROTOC_ZIP)" | sha256sum -c -; \
	else \
		printf '%s  %s\n' "$(PROTOC_SHA256)" "$(PROTOC_ZIP)" | shasum -a 256 -c -; \
	fi
	unzip -q -o $(PROTOC_ZIP) -d $(PROTOC_DIR)

# CI's gate (race) job in go-test.yml runs the same suite, ./ledger alone
# first with a 40m -timeout and the rest with 60m. ./ledger alone runs 9-13
# minutes here.
test: mod-tidy ## Run mod-tidy, then all tests with race detection
	go test $(TEST_TAG_FLAGS) -v -race $(RACE_GCFLAGS) -timeout 60m ./...
	@for dir in $(NESTED_GO_MODULE_DIRS); do \
		echo "go test -race ./... ($$dir)"; \
		(cd $$dir && go test -v -race $(RACE_GCFLAGS) -timeout 60m ./...) || exit 1; \
	done

test-live-lifecycle: ## Run the live two-node lifecycle integration tests with race detection
	go test -tags "$(BUILD_TAGS) dingo_debug dingo_db_integration" -v -race $(RACE_GCFLAGS) -timeout 20m -count=1 -run '^TestLive.*UnderRealForgingAndNetworking$$' .

bench: mod-tidy ## Run mod-tidy, then benchmarks
	go test $(GO_TAG_FLAGS) -run=^$$ -bench=. -benchmem ./...

bench-storage-scale: ## Run the scale-parameterised storage benchmarks (DINGO_BENCH_SCALE, DINGO_BENCH_BLOCKS, see DATABASE.md)
	DINGO_BENCH_SCALE=$${DINGO_BENCH_SCALE:-1m} DINGO_BENCH_BLOCKS=$${DINGO_BENCH_BLOCKS:-100k} go test $(GO_TAG_FLAGS) -run=^$$ -bench='^BenchmarkStorageScale(Utxo|BlobBlocks)' -benchtime=100x -benchmem -timeout=0 ./internal/integration
	DINGO_BENCH_SCALE=$${DINGO_BENCH_SCALE:-1m} DINGO_BENCH_BLOCKS=$${DINGO_BENCH_BLOCKS:-100k} go test $(GO_TAG_FLAGS) -run=^$$ -bench='^BenchmarkStorageScaleSnapshotPause' -benchtime=1x -benchmem -timeout=0 ./internal/integration

.PHONY: bench-leios-db-cached

bench-leios-db: ## Run the LeiosDB latency benchmark against the default storage providers
	DINGO_BENCH_LEIOS_DB=1 go test $(GO_TAG_FLAGS) -run='^$$' -bench='^BenchmarkLeiosDBLatency$$' -benchtime=1x -benchmem -timeout=0 ./database -args $(LEIOS_DB_BENCH_ARGS)

bench-leios-db-cached: ## Run the LeiosDB latency benchmark with shared cached reads
	DINGO_BENCH_LEIOS_DB=1 go test $(GO_TAG_FLAGS) -run='^$$' -bench='^BenchmarkLeiosDBLatency$$' -benchtime=1x -benchmem -timeout=0 ./database -args -leiosdb.cached-reads $(LEIOS_DB_BENCH_ARGS)

bench-gate: ## Run the pull-request gate benchmark set on this checkout (BENCH_GATE_OUT, BENCH_GATE_ROUNDS)
	bash .github/scripts/bench-gate.sh --record . $(BENCH_GATE_OUT) $(BENCH_GATE_ROUNDS)

bench-ci: mod-tidy ## Run mod-tidy, then the curated CI benchmark suite (count=10) plus a GOMAXPROCS lock-contention sweep
	go test $(GO_TAG_FLAGS) -run=^$$ -bench='^Benchmark(BlockProcessingThroughput|BlockProcessingThroughputPredecoded|BlockBatchProcessingThroughput|RawBlockBatchProcessingThroughput|VerifyBlockHeader|TransactionValidation|ChainSyncFromGenesis|RealBlockProcessing|EraTransitionPerformanceRealData|TestLoad|BlockfetchNearTipThroughput|BlockfetchNearTipThroughputPredecoded|BlockfetchNearTipFlushOnlyPredecoded|BlockfetchNearTipQueuedHeaderPredecoded|BlockfetchVerifiedHeaderDispatch|BlockfetchClientBlockMetrics|UpdateConnectionMetrics|HasInboundPeerAddress|Reconcile|PublishSubscribers|BlockMemoryUsage|HotCacheGet|HotCachePut|HotCacheGetMiss|BlockLRUCacheGet|BlockLRUCachePut|TieredCacheHotHit|CachedBlockExtract|CborOffsetEncode|CborOffsetDecode|StorageModeIngest|StorageModeIngestSteadyState|ReadParamsRequest|UtxoLookupByAddressRealData|UtxoLookupByRefRealData|TransactionHistoryQueriesRealData|AccountLookupByStakeKeyRealData|PoolLookupByKeyHashRealData|DRepLookupByKeyHashRealData|DatumLookupByHashRealData|ProtocolParametersLookupByEpochRealData|BlockNonceLookupRealData|StakeRegistrationLookupsRealData|PoolRegistrationLookupsRealData)$$' -benchmem -count=10 -timeout=90m ./...
	go test $(GO_TAG_FLAGS) -run=^$$ -bench='^Benchmark(BlockLRUParallelReadHeavy|BlockLRUParallelBalanced|BlockLRUParallelReadOnly|HotCacheParallelGet|TryReserveInboundSlotParallel|ConcurrentQueries|TipSnapshotReadOnly|TipSnapshotReadUnderWriter)$$' -benchmem -count=10 -cpu=1,4,8,16 -timeout=30m ./...

bench-mempool-revalidation: ## Benchmark FIFO admission during normal and degenerate rebuilds
	go test $(GO_TAG_FLAGS) -run=^$$ -bench='^BenchmarkFIFO(AdmissionNoRevalidation|Revalidation)$$' -benchmem ./mempool

bench-mempool: ## Compare FIFO and DAG mempool providers under concurrent load
	go test $(GO_TAG_FLAGS) -run=^$$ -bench=^BenchmarkMempoolPlugins -benchmem ./mempool

bench-mempool-normal: ## Compare FIFO and DAG under the normal load matrix
	go test $(GO_TAG_FLAGS) -run=^$$ -bench=^BenchmarkMempoolPlugins$$ -benchmem ./mempool

bench-mempool-degenerate: ## Compare FIFO and DAG under degenerate workloads
	go test $(GO_TAG_FLAGS) -run=^$$ -bench=^BenchmarkMempoolPluginsDegenerate$$ -benchmem ./mempool

test-load: build ## Run build, then load test data into a fresh database
	rm -rf .dingo
	./internal/test/load/run-tests.sh

test-load-log: build ## Run build, then load test data and capture log output
	rm -rf .dingo dingo.log
	./dingo load database/immutable/testdata 2>&1 | tee dingo.log

test-load-profile: dingo ## Build Dingo, then load test data with CPU/memory profiling
	rm -rf .dingo
	./dingo --cpuprofile=cpu.prof --memprofile=mem.prof load database/immutable/testdata
	@echo "Profiling complete. Run 'go tool pprof cpu.prof' or 'go tool pprof mem.prof' to analyze"

test-devnet: ## Run the default all-Dingo DevNet integration tests
	./internal/test/devnet/run-tests.sh

# Every binary shares dingo's dependency tree, but Go's default -pgo=auto only
# applies a profile to the main package that owns default.pgo. Passing it
# explicitly keeps the tools on the same PGO-built packages instead of
# recompiling them. Empty when the file is absent, so such a tree still builds.
GO_PGO_FLAGS=$(addprefix -pgo=,$(wildcard $(ROOT_DIR)/cmd/dingo/default.pgo))

# Build our program binaries
# Depends on GO_FILES to determine when rebuild is needed
# This order-only prerequisite keeps mod-tidy ahead of direct binary builds
# without making the phony target force every binary to rebuild.
$(BINARIES): | mod-tidy

$(BINARIES): $(GO_FILES) go.mod go.sum $(wildcard $(ROOT_DIR)/cmd/*/default.pgo)
	CGO_ENABLED=$(CGO_ENABLED) \
	go build \
		$(GO_TAG_FLAGS) \
		$(GO_LDFLAGS) \
		$(GO_PGO_FLAGS) \
		-o $(@)$(if $(filter windows,$(GOOS)),.exe,)  \
		./cmd/$(@)
