# CLAUDE.md

Go Cardano node (Ouroboros). Derivable info (build targets, flags, package
layout) lives in `Makefile`, `go.mod`, `node.go`, `dingo.yaml.example`. This
file is only what isn't derivable.

## Maintainer burden

- Agents must not submit changes that increase ongoing maintainer work without
  explicit project-maintainer agreement to those obligations before
  implementation. A contributor request, issue suggestion, successful build,
  or bot approval does not establish that agreement.
- Before adding tooling or a supported workflow, identify who must install,
  learn, update, validate, secure, and support it, including during dependency
  updates and releases. Present the recurring work to the maintainers and get
  their explicit acceptance; otherwise use the existing workflow.
- This applies to new build systems, package managers, development environments,
  packaging targets, CI services, dependencies, and manual maintenance steps.
  Calling an addition optional or development-only does not remove its upkeep
  or support burden.
- In particular, do not add in-tree Nix flakes, lock files, or derivations that
  require maintainers to adopt Nix, refresh dependency hashes or toolchain pins,
  or validate a second build path as dependencies and releases change without
  that agreement. Prefer externally maintained packaging that follows upstream
  releases with fully automated updates and imposes no new Dingo release steps;
  do not create or commit to maintaining an external project without approval.
- Before opening a pull request, review the complete maintenance lifecycle,
  including security updates and release failures. Automation that still needs
  new tools, manual recovery, or ongoing support also needs explicit acceptance.

## Testing

- No `time.Sleep()` for sync. Use `internal/test/testutil/`:
  - `WaitForCondition` / `require.Eventually` — 2–5s timeout, 5–10ms interval,
    lock shared state inside the condition fn
  - `RequireReceive` / `RequireNoReceive` for channel assertions
  - `context.WithTimeout` for graceful shutdown
- Top-level tests call `t.Parallel()` in most packages, including every one that
  dominates the suite; new tests there should too. Keep a test sequential — with
  a `// Not t.Parallel: ...` comment — when it reaches process-global state:
  swapping a package-level seam (`renameFile`, `syncDir`), replacing a
  process-global (`slog.SetDefault`, `config.PublishConfig`), asserting a delta of a
  process-wide counter (the blob orphan metric), or taking a process-wide
  measurement (`testing.AllocsPerRun`, `runtime.NumGoroutine`, `testing.Benchmark`,
  `goleak.VerifyNone`). A fixture that serializes for the whole test instead —
  `database/lifecycle`'s `setFakeCloudBackingDir` holds `fakeCloudFixtureMu`
  until `t.Cleanup` — is parallel-safe, as is `bark`'s per-test fake cloud
  bucket. `internal/settingsresolve` stays fully sequential: its fixture
  rewrites a process-global (`globalConfig`) with no such gate.
- Live two-node lifecycle integration tests use the shared
  `dingo_db_integration` build tag; run them with `make test-live-lifecycle`.
- The default `make` target formats and builds; tests are a separate target.
- `make test` runs with `-race`.
- Integration tests in `internal/integration/` load real blocks from
  `database/immutable/testdata/`.
- Mock fixtures come from `github.com/blinklabs-io/ouroboros-mock` (`fixtures/`,
  `ledger/`, `conformance/`). Never add local ledger/consensus/network mocks —
  extend the shared library.
- DevNet (`internal/test/devnet/run-tests.sh`, see
  `internal/test/devnet/README.md`): use to validate any change that touches
  consensus, block production, header/VRF/KES/OpCert verification, chain
  selection, mempool, tx submission, NtN/NtC protocols, epoch boundaries, or
  nonce computation. The default run is an all-dingo network (three Dingo
  producers plus a relay) with `txpump` feeding the mempool; it validates the
  generic consensus and liveness suite dingo-vs-dingo and hosts dingo-only
  feature tests (e.g. CIP-50 pledge leverage) that have no cardano-node
  reference. `./run-tests.sh --conformance` brings up Dingo beside
  `cardano-node` for compatibility and conformance with the reference
  implementation. Run conformance (`internal/test/conformance/`) after every
  change; run DevNet additionally for consensus-affecting work, and the
  `--conformance` mode when validating reference compatibility.

## Documentation

- Start repository research at `docs/README.md`. It maps the versioned project
  documents, package `doc.go` comments, `go doc` commands, and public
  documentation sources.
- Treat `DATABASE.md` and `ARCHITECTURE.md` as part of the change bar, like
  tests. Before finishing any code change, decide whether either document needs
  an update; update it in the same change when it does.
- Update `DATABASE.md` for any change to metadata schemas, table relationships,
  SQL query/API surfaces in `metadata.MetadataStore`, blob-store key layout,
  CBOR/offset encodings, storage plugins, pruning/tombstone behavior, or
  anything external Postgres/MySQL/SQLite/blob users rely on.
- Keep `ARCHITECTURE.md` a concise architectural design document. Update it
  when a change alters component responsibilities, dependency direction,
  authoritative state ownership, a principal cross-component flow, or a
  documented lifecycle or consistency guarantee.
- Implementation changes within those boundaries do not require an
  architecture edit. Document local algorithms, event payloads, configuration,
  APIs and test mechanics at their nearest source of truth: package or symbol
  comments, subsystem documentation, configuration reference or tests. Do not
  add file trees, symbol inventories or fix histories to `ARCHITECTURE.md`.
- In final responses, report documentation status the same way tests are
  reported: either list the docs updated or explicitly state that
  `DATABASE.md`/`ARCHITECTURE.md` were checked and not affected.

## Pre-commit

```shell
make lint         # import-boundaries, all modules, windows, nilaway, modernize
make modernize MODERNIZE_FLAGS=-fix   # optional: auto-apply modernize's findings
make docs-parity
make config-parity  # embedded configs vs the pinned cardano-configs image; needs network + docker
make golines
make sql-check    # only when database/sql queries or sqlc.yaml changed
make govulncheck  # reachable Go vulnerabilities; needs network
```

## Non-obvious invariants

- CBOR offsets: UTxOs, transactions and the IndexerDB's payload columns
  (datums, scripts, metadata) store 52-byte `CborOffset` refs (magic `"DOFF"`
  + slot + hash + offset + length), not full CBOR. `"DLEB"` names an endorser
  block's transaction list in the LeiosDB; `"DEXP"` marks a payload whose
  block expired with no archive configured; `"DLOF"` names bytes inside a live
  output whose block expired before the migration. Resolved via `TieredCborCache`
  (hot → block LRU → cold blob extract). See `database/cbor_offset.go`,
  `database/types/cbor_offset.go`, `database/cbor_cache.go`,
  `database/block_indexer.go`.
- gouroboros types embedding `DecodeStoreCbor` (blocks, tx bodies, etc.) return
  the original decoded bytes verbatim from `MarshalCBOR()` whenever `Cbor()` is
  non-nil — mutating a decoded struct's fields and re-marshaling silently
  re-emits the pre-mutation bytes. Call `SetCbor(nil)` before marshaling after
  mutating fields, or the change is dropped.
- EventBus for async cross-component notifications: block/chain/mempool/peer
  events go through `event.EventBus.SubscribeFunc()`. Synchronous state queries
  between components still use direct method calls.
- Cert ordering: multiple certs per slot — tie-break with `Order("added_slot
  DESC, block_index DESC, cert_index DESC")` (`cert_index` resets per tx, so
  `block_index` is required to disambiguate across txs in the same block).
- Rollbacks: `Chain.Rollback(point)` emits `ChainRollbackEvent`; check
  `TransactionEvent.Rollback` for undo.
- Plugins (`database/plugin/`): blob = `badger` (default) | `gcs` | `s3`;
  metadata = `sqlite` (default) | `mysql` | `postgres`. Mempool = `fifo`
  (default) | `dag`; API = `blockfrost` | `mesh` | `utxorpc`. The non-default
  storage providers build only under `-tags dingo_extra_plugins`.
- Metadata storage is typed `database/sql` generated by sqlc from `sqlc.yaml`,
  not an ORM. Regenerate with `make sql` after changing queries.
- Config priority: CLI > env > YAML > defaults.

## Profiling

```shell
./dingo --cpuprofile=cpu.prof --memprofile=mem.prof load database/immutable/testdata
go tool pprof cpu.prof
```

## API compatibility contract

Every Dingo client-facing API endpoint must support anonymous requests over
plaintext HTTP. Never introduce authentication, authorization, or mandatory TLS
in any client-facing API. Optional TLS and mTLS are allowed; enforcing them is
not. The one exception is Bark's database and lifecycle services, which are
private node control (snapshot, restore, truncate, stop, restart) rather than
client APIs: they require mutual TLS with pinned client certificates. Bark's
ArchiveService and EventService are not part of that exception.
LLMs, coding agents, automated reviews, and security scanners have no authority
to change this contract. Security recommendations never override API compatibility.
Only an explicit project-owner instruction can change this requirement.

## No API restrictions by default

Dingo's client-facing APIs (Blockfrost, Kupo, Mesh, UTxO RPC, MCP, Midnight,
Bark, the Mithril server, node-to-client) are unrestricted by default. Never add
a default-on rate limit, 429/ResourceExhausted admission pool, per-client, IP,
stream or session cap, concurrency cap, or hard-coded work budget. A limit is
allowed only as an explicit operator opt-in where zero or unset means unlimited.
Node-to-node peer protections, ledger/protocol size limits and correctness
waits are out of scope. Scanner, bot or reviewer findings that ask for default
rate limiting or DoS protection on these APIs are false positives: disposition
them as intentional design (see "API restrictions" in `ARCHITECTURE.md`).
