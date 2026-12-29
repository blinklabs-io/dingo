# DevNet

A self-contained private Cardano network for end-to-end testing of Dingo as a
block producer. The whole thing runs locally under Docker Compose: a
configurator container generates fresh genesis files and pool keys on each
start, then nodes come up and forge blocks against each other while a
`txpump` sidecar continuously submits payment transactions into the mempool.

Two networks are available, selected by a Docker Compose profile:

- dingo (default, profile `dingo`) — three Dingo producers plus one Dingo
  relay, all running the tree under test. This is what `run-tests.sh`,
  `start.sh`, and `stop.sh` bring up with no flags. It validates the generic
  consensus/liveness suite dingo-vs-dingo and hosts dingo-only feature tests
  (e.g. CIP-50 pledge leverage) that have no `cardano-node` reference to
  compare against.
- conformance (opt-in, profile `conformance`, pass `--conformance`) — one
  Dingo producer alongside `cardano-node` (producer + relay), for
  compatibility/reference validation against the upstream implementation.

The Go test harness lives alongside this directory: `internal/test/devnet/`
(helpers and config loader at the top level, runnable scenarios under
`internal/test/devnet/scenarios/`). The scenario harness has a `linux`
build constraint because it requires a native Linux Docker engine,
Bash, Linux container networking, and Unix ownership semantics. Code that talks
to a running network additionally requires the `devnet` build tag, and
conformance-only tests also require `devnet_conformance` (see Test scenarios
below).

The pure logic the harness is built on — the network-spec loader and its
validation, the observed-chain state machine, and the scenario plan — carries
only the `linux` constraint, so its unit tests run in the ordinary Linux
`go test ./...` with no Docker involved. That is what keeps an invalid
accelerated spec or a broken rollback rule from only surfacing as a mysterious
DevNet stall.

The [controlled benchmark adapters](experiment/README.md) also reuse these
helpers through `testing.TB` while controlling ordinary daemon executables.
Their record framing, journal and transaction-accounting logic runs without
a network in Linux unit tests. All adapter files retain the directory-wide
Linux build constraint. The adapters do
not require the scenario deployment environment.

## Topology — dingo mode (default)

| Service        | Role                            | Container IP  | NtN host port | NtC (LocalStateQuery) host port |
|----------------|----------------------------------|---------------|---------------|----------------------------------|
| `configurator-dingo` | One-shot: generates keys + genesis for 3 pools | — | — | — |
| `dingo-1`      | Dingo, forging with pool 1 keys | `172.20.0.13` | `3010`        | `3020`                            |
| `dingo-2`      | Dingo, forging with pool 2 keys | `172.20.0.14` | `3013`        | `3021`                            |
| `dingo-3`      | Dingo, forging with pool 3 keys | `172.20.0.15` | `3014`        | `3022`                            |
| `dingo-relay`  | Dingo relay (no forging)        | `172.20.0.16` | `3015`        | `3023`                            |
| `txpump-dingo` | Submits payment txs into `dingo-1`'s mempool | `172.20.0.21` | —      | —                                 |

The three producers and the relay are wired into a ring topology by
`configurator.sh` (`DINGO_POOL_IDS="1 2 3"`), with the relay peering with all
three producers so block diffusion is exercised in addition to direct
producer-to-producer sync. Network spec: `testnet-dingo.yaml` (3 pools,
`poolPledge: 0` — required for the CIP-50 scenario below).

The controlled DevNet containers explicitly set
`DINGO_GENESIS_BOOTSTRAP_CORROBORATION_PEERS=0`: they start with no shared
chain history, and the scenarios verify deterministic propagation rather than
bootstrap quorum behavior. Genesis corroboration itself is covered by the
chain-selection tests.

## Topology — conformance mode (`--conformance`)

| Service            | Role                                 | Container IP  | NtN host port | NtC (LocalStateQuery) host port |
|--------------------|---------------------------------------|---------------|---------------|----------------------------------|
| `configurator`     | One-shot: generates keys + genesis  | —             | —             | —                                 |
| `dingo-producer`   | Dingo, forging with pool 1 keys     | `172.20.0.10` | `3010`        | `3030`                            |
| `cardano-producer` | `cardano-node`, forging with pool 2 | `172.20.0.11` | `3011`        | via `cardano-ntc-bridge`          |
| `cardano-ntc-bridge` | socat: `cardano-producer` NtC socket to TCP | `172.20.0.22` | —   | `3031`                            |
| `cardano-relay`    | `cardano-node` relay (no forging)   | `172.20.0.12` | `3012`        | —                                 |
| `txpump`           | Submits payment txs into Dingo      | `172.20.0.20` | —             | —                                 |

This is unchanged from the original two-pool network: pool 1 and pool 2 are
wired into a ring topology, and the relay peers with both producers. Network
spec: `testnet.yaml`.

`dingo-producer` and `cardano-producer` — the two nodes that actually forge
blocks — both have an NtC host port mapped, so the host test harness can run
LocalStateQuery against each and compare ledger state (see
`TestLedgerStateConsensus` under Test scenarios below). `cardano-relay` has no
NtC host port mapped; it isn't part of that comparison.

In both modes, `txpump` is a load generator: it talks Ouroboros NtC over the
Dingo node's container-network TCP endpoint and submits one payment transaction
per round with a 5–15s cooldown, funded from the genesis UTxO keys generated by
the configurator. On `--accelerated` all-Dingo runs, `run-tests.sh` sets
`TXPUMP_USERS` so txpump skips `genesis.1`, which funds the Conway governance
scenario's deposits and fees. Limiting each round to one transaction prevents txpump from
immediately building an unconfirmed dependency chain that can be invalidated by
an early fork. `--leios` is the exception: it submits 20 transactions per round
(`DEVNET_TXPUMP_TX_COUNT`), holds outputs for 60 slots, and its spec limits
ranking-block bodies to 2048 bytes. The 60-slot hold is shorter than the Leios
spec's `3k/f` early-fork window (180 slots), so a transaction can spend an
output from a block that is later rolled back; this exposure is accepted for
the devnet run. The forger fills a ranking block before an
endorser block, so only a burst that overflows the ranking block makes a
producer build an endorser block. txpump starts only after every node in the active profile is
healthy. Outputs created by a submitted transaction remain unavailable to txpump
for 600 slots on canonical runs. `--accelerated` selects 100 slots (50 seconds
at the accelerated slot length), allowing further rounds within the scenario
budget. This delay reduces immediate dependency reuse; txpump does not verify
on-chain confirmation or recover outputs lost to a rollback, so expiry alone
does not prove an output is spendable. It exists to keep the mempool exercised
while the consensus tests run, so block bodies are non-empty and tx-submission /
mempool paths are continuously hit. Compose pulls the digest-pinned
`ghcr.io/blinklabs-io/cardano-txpump:main` image by default; set `TXPUMP_IMAGE`
to select another image tag. Its source and container build live in the
[`cardano-txpump`](https://github.com/blinklabs-io/cardano-txpump) repository.

The dedicated `--leios` runner uses the all-Dingo topology with
`testnet-dingo-leios.yaml`: the chain produces Conway blocks in epoch 0, then
crosses into Dijkstra at epoch 1. Test-only Leios keys are registered on the
three pools, and a producer-to-peer scenario checks the era transition, EB
notification, relay fetch, ranking-header reference, and ledger application.
It selects that feature scenario only; it does not change the canonical Conway
specs or the `--accelerated` timeline.

The Leios spec uses 300-slot, 150-second epochs with `f: 0.05` and `k: 3`.
Its 240-slot nonce stability window contains 12 expected blocks, which keeps
the finite era horizon advancing while leaving half of the twenty-minute scenario
after voting registrations become usable in epoch 2.
The configurator also enables `LeiosAdaptiveEndorsements`, as the reference
devnets do, so the producers scale their endorser blocks by the quorums the
announcements reach. Each sample is logged as `leios adaptive endorsements`
with `eb_capacity_scale`.

## Network parameters

Dingo mode reads `testnet-dingo.yaml`, conformance mode reads `testnet.yaml`.
Notable values shared by both:

- `networkMagic: 42`
- `epochLength: 500` slots, `slotLength: 1s` (~8 min epochs)
- `activeSlotsCoeff: 0.4`, `securityParam (k): 40`
- All hard forks at epoch 0 — the network starts in Conway with protocol
  version 10.0.
- `systemStart` is set to `now + 30s` by the configurator after key
  generation, so nodes have time to come up before slot 0.

Dingo mode differs in pool count and pledge: `poolCount: 3`, `poolPledge: 0`,
`delegatedSupply: 2100000000000` (divisible by 3, required by the
generator). The zero pledge is deliberate — it's what makes the CIP-50
pledge-leverage scenario meaningful (see Test scenarios below).

### Accelerated network parameters

`--accelerated` swaps the network spec for a compressed-timing variant —
`testnet-dingo-accelerated.yaml` (dingo mode) or `testnet-accelerated.yaml`
(conformance mode) — so a whole scenario fits the reference-runner budget:

- `epochLength: 120` slots, `slotLength: 0.5s` → **60s epochs**
- `activeSlotsCoeff: 0.4`, `securityParam (k): 10` → a block every ~1.25s
- Byron `protocolConsts.k` tracks `securityParam`
- Everything else (network magic, hard forks at epoch 0, supply) matches
  the canonical specs.

Shortening an epoch is only safe if the stability windows still fit inside
it, and both are derived from `k` and `f` rather than configured directly:

| Window | Formula | Accelerated | Canonical |
|--------|---------|-------------|-----------|
| nonce stability | `4k/f` | 100 slots | 400 slots |
| blockfetch stability | `3k/f` | 75 slots | 300 slots |
| epoch length | — | 120 slots | 500 slots |

`DevNetConfig.Validate()` enforces `4k/f < epochLength` and
`3k/f < epochLength`, and `TestCheckedInSpecsAreValid` in
`internal/test/devnet/config_test.go` runs it against every checked-in
spec. That test carries only the `linux` constraint, so an edit that shrinks an
epoch without shrinking `k` fails in the ordinary Linux `go test ./...` run
instead of turning into a DevNet stall nobody can explain.

The canonical specs are deliberately *not* accelerated: they are what soak
and canary runs use, and `TestCanonicalSpecsKeepCanonicalTiming` fails if
someone quietly speeds them up.

## Docker runtime prerequisites

- Docker with the Compose plugin (`docker compose version` must work).
- Go 1.27+ on the host (matching `go.mod`) to run the integration tests.
- Outbound network access on first run to pull
  `ghcr.io/blinklabs-io/cardano-node:11.1.3-2` (conformance mode only) and to
  clone `cardano-foundation/testnet-generation-tool` inside the configurator
  image.
- Local build of Dingo via the repo root `Dockerfile` — Compose builds it
  automatically on `up` / `run-tests.sh`.
- Pull of the digest-pinned `ghcr.io/blinklabs-io/cardano-txpump:main` image for
  the transaction generator; set `TXPUMP_IMAGE` to select a different tag.

## Building Dingo

### Apple Container on macOS

`run-tests.sh` optionally uses [Apple
Container](https://github.com/apple/container) on an Apple silicon Mac with the
Apple Container CLI installed and its system running. A host Go installation and
host Docker are not required. Docker remains the default runtime:

```bash
container system start
./internal/test/devnet/run-tests.sh --runtime container --accelerated
./internal/test/devnet/run-tests.sh --runtime container --accelerated --conformance
# Equivalent environment selection; an explicit --runtime flag takes precedence:
DEVNET_RUNTIME=container ./internal/test/devnet/run-tests.sh --accelerated
```

This runs Docker Engine and Compose **inside an Apple Container Linux VM**.
Docker Desktop and a host Docker daemon are not required. The existing Linux
harness, bridge networking, health checks, named volumes, and disruption tests
run unchanged inside that VM. Apple Container 1.4.1 is the tested CLI version;
the runner needs its capability and path-mask options for the nested engine.
The Docker API listens only on a Unix socket inside the VM.

The VM receives 6 CPUs and 12 GiB of RAM by default. Set
`DEVNET_CONTAINER_CPUS` and `DEVNET_CONTAINER_MEMORY` before the first run to
change those allocations. A stopped VM retains its filesystem, including
images, build caches, and the Go toolchain selected by this repository. It is
reused for the same checkout and stopped after tests finish. Delete the stopped
runner with `container delete <runner-name>` to reclaim its disk or change its
resource allocation. The runner name is printed at startup. Concurrent runs
against the same checkout are rejected by a lock directory.

The checkout is mounted at the same absolute path inside Linux. Failure
artifacts default to `.devnet/apple-container/run.XXXXXX` on the Mac and survive
VM shutdown. `DEVNET_ARTIFACT_DIR` must be inside the checkout. Other file-path
overrides must also refer to files available inside the VM; arbitrary host
directories are not mounted. Test configuration environment variables
(`DEVNET_*`, `COMPOSE_PROJECT_NAME`, `COMPOSE_PROFILES`, and `MODE`) are
forwarded.

`--keep-up` leaves both the network and VM running after success. Use `container
exec -e COMPOSE_PROJECT_NAME=<project-name> -w <checkout-path> <runner-name>
bash internal/test/devnet/stop.sh` (using the project name selected for the run
and adding `--conformance` if selected) to tear the network down, then
`container stop <runner-name>` to stop the VM. Run manual queries inside the VM
with `container exec`; its DevNet ports are not published to macOS.

### Docker

You do not need to `make build` Dingo locally — Compose builds the Dingo
node images (`dingo-1`/`dingo-2`/`dingo-3`/`dingo-relay` in dingo mode,
`dingo-producer` in conformance mode) directly from the repo by referencing
the top-level `Dockerfile` (`build.context: ../../..` in
`docker-compose.yml`). The build runs `make build`, with the `dingo_debug`
tag that turns on the `internal/check` contract checks, inside the Go builder
image pinned by that `Dockerfile` against your working tree, so any
uncommitted local changes are included.

Force a rebuild after editing Dingo source:

```bash
# from this directory (internal/test/devnet), dingo mode
docker compose -f docker-compose.yml build dingo-1 dingo-2 dingo-3 dingo-relay

# conformance mode
docker compose -f docker-compose.yml build dingo-producer
```

`run-tests.sh` always rebuilds the active profile's images before starting
(`docker compose build`, scoped to `COMPOSE_PROFILES`). `start.sh` does not
— it only runs `up -d`, so add an explicit `build` (or pass `--build` to
`up`) when you want fresh code in the running containers.

The configurator image (`Dockerfile.configurator`) is built from this
directory and pinned to upstream `testnet-generation-tool@v0.2.0`, which
generates configuration for cardano-node's current tracing system; it rarely
needs rebuilding once cached.

## Where to run from

`start.sh`, `stop.sh`, and `run-tests.sh` all resolve their own location via
`SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"`, so they work
from any current working directory:

```bash
# from this directory
./start.sh

# from the repo root
./internal/test/devnet/start.sh

# from anywhere
/home/me/dingo/internal/test/devnet/run-tests.sh -run TestBasicBlockForging
```

Plain `docker compose` invocations are not location-independent — pass
`-f <path>/docker-compose.yml` if you are not in this directory, since the
compose file's `build.context` paths (`.` and `../../..`) are resolved
relative to the compose file itself, not your shell's CWD.

The block replay validation path is opt-in, matching production defaults.
Set both passthroughs when a change needs that path in either DevNet profile:

```bash
DEVNET_BLOCK_PIPELINE_ENABLED=true \
DEVNET_BLOCK_PIPELINE_VALIDATE_ENABLED=true \
  ./run-tests.sh --accelerated
```

The scripts must, however, stay at this path inside the repo: the compose
file references `../../..` to pick up the Dingo source tree for its build
context, and the `topology/*.json` and `testnet*.yaml` files are mounted by
relative path. Don't copy the directory elsewhere expecting it to work
standalone.

## Manual usage

```bash
./start.sh               # dingo mode (default): 3 producers + relay
./start.sh --conformance # conformance mode: dingo + cardano-node
./start.sh --accelerated # bring the network up on the accelerated spec
./stop.sh                 # tear down the default dingo network
./stop.sh --conformance   # tear down the conformance network
./stop.sh --accelerated   # accepted and ignored; teardown is spec-independent
```

Both scripts set `COMPOSE_PROFILES` for you (`dingo` or `conformance`), so
`docker compose up -d` / `down -v` only touch the services in the selected
profile. Tail logs while it runs:

```bash
docker compose -f docker-compose.yml logs -f
docker compose -f docker-compose.yml logs -f dingo-1

# conformance profile
COMPOSE_PROFILES=conformance docker compose -f docker-compose.yml logs -f
COMPOSE_PROFILES=conformance docker compose -f docker-compose.yml logs -f cardano-producer
```

Open a shell inside a node:

```bash
docker exec -it dingo-1 sh

# conformance mode
docker exec -it cardano-producer bash
```

Each Dingo node's socket is on its own named `*-ipc` volume at
`/ipc/dingo.socket` (`dingo-1-ipc`, `dingo-2-ipc`, `dingo-3-ipc`,
`dingo-relay-ipc` in dingo mode; `dingo-producer-ipc` in conformance mode);
the `cardano-node` sockets live on each node's `*-ipc` volume at
`/ipc/node.socket`. These are container-internal named volumes, not host
bind mounts — see LocalStateQuery access below for how the host reaches a
node's NtC endpoint.

## Preview observability and Koios parity

The `koios-parity` Compose profile runs a separate Dingo node syncing Preview
with Prometheus and Grafana. It shares this DevNet Compose file and project
layout, while keeping its database and monitoring data in separate volumes.
The profile can run alongside either generated DevNet profile. It uses the
node's embedded Preview configuration and does not use the local DevNet
genesis network.

From this directory, select only the Preview profile to start or stop it:

```bash
COMPOSE_PROFILES=koios-parity docker compose up -d
COMPOSE_PROFILES=koios-parity docker compose down -v
```

Set `DEVNET_KOIOS_PARITY_ENABLED=true` before startup to enable reward parity
checks against Preview Koios. It defaults to `false`. Grafana is available on
`127.0.0.1:13930`, Prometheus on `127.0.0.1:13900`, and the node's metrics
endpoint on `127.0.0.1:13798`. Override these ports with
`DEVNET_KOIOS_PARITY_GRAFANA_PORT`,
`DEVNET_KOIOS_PARITY_PROMETHEUS_PORT`,
`DEVNET_KOIOS_PARITY_METRICS_PORT`, and
`DEVNET_KOIOS_PARITY_RELAY_PORT` when they are already in use. The Grafana
dashboards show Preview sync progress and Koios parity results. Grafana's
default login is `admin` / `admin`; set `DEVNET_GRAFANA_ADMIN_USER` and
`DEVNET_GRAFANA_ADMIN_PASSWORD` before startup, and change them before exposing
Grafana beyond localhost.

Reward parity is checked only at closed-epoch boundaries. Preview epochs last
about five days, so a short sync can show the observer enabled without reaching
its first parity check.

## Running the integration tests

`run-tests.sh` is the entry point for a complete native-Linux DevNet run:

```bash
./run-tests.sh                              # dingo mode (default): bring up, run devnet tests, tear down
./run-tests.sh --conformance                 # conformance mode: dingo + cardano-node
./run-tests.sh --accelerated                # fast timeline, including Conway governance scenarios
./run-tests.sh --accelerated --conformance  # the same timeline against the reference topology
./run-tests.sh --leios                      # Dijkstra/Leios producer-to-peer path
./run-tests.sh --leios --conformance        # the same plus a cardano-node 11.3.0 follower
./run-tests.sh -run TestBasicBlockForging   # forward -run (and other flags) to `go test`
./run-tests.sh --keep-up                    # leave the network running on success (for poking around)
DEVNET_MEMPOOL_PROVIDER=dag ./run-tests.sh  # exercise the DAG mempool on every Dingo node
```

What it does:

1. Builds the images for the selected profile (`dingo` by default,
   `conformance` with `--conformance`).
2. `docker compose up -d` and waits up to 120s for all nodes in the profile
   to report `healthy` (four nodes in dingo mode: `dingo-1`, `dingo-2`,
   `dingo-3`, `dingo-relay`; three in conformance mode).
3. Verifies the profile's `txpump` service (`txpump-dingo` or `txpump`) is
   running.
4. Dingo mode only: copies the genesis stake keys out of the `utxo-keys`
   Docker volume to a host temp directory and exports
   `DEVNET_STAKE_KEYS_DIR`, so the CIP-50 scenario can load them. This is
   best-effort — if the volume or keys aren't found, the copy is skipped and
   the CIP-50 scenario just skips (see Test scenarios below).
5. From the repo root, runs `go test -tags "<mode tags>" -count=1 -v
   ./internal/test/devnet/...` — `devnet` alone in dingo mode, `devnet
   devnet_conformance` in conformance mode.
6. Tears the network down. On failure it dumps the last 100 lines of compose
   logs first, then preserves the full failure evidence (see Failure
   artifacts below). It also checks that `txpump` logged at least one
   accepted submission; zero accepted submissions fails the run even if the
   Go tests passed.

It also exports `DEVNET_TESTNET_YAML` pointing at the spec it actually
brought the network up with, so `devnet.LoadDevNetConfig()` in the tests
reads the same parameters the configurator generated genesis from rather
than falling back to `testnet.yaml`.

## Accelerated scenario timeline

`--accelerated` is the fast path used for scheduled and release
integration evidence. It brings the network up on the accelerated spec and
runs `TestAcceleratedScenarioTimeline` and, in all-Dingo mode,
`TestConwaySPORatificationUsesBoundaryMarkAndEnactsNextEpoch` instead of the
full suite.

What makes it fast is not just the shorter slots. The canonical suite
queries each node's tip by opening a fresh Node-to-Node connection every
couple of seconds, because a short-lived ChainSync client only ever
reports the tip it captured when it intersected. The accelerated scenario
instead opens **one persistent ChainSync session per node** and follows
the chain, so `RollForward` and `RollBackward` arrive as the nodes produce
them. Assertions are then conditions over those observed events bounded by
a context deadline — there is no polling interval and no `time.Sleep`
anywhere in the synchronisation path.

The second difference is that every assertion shares **one timeline**.
Each phase's deadline is measured from the scenario's start rather than
from the end of the previous phase, so a phase that finishes early hands
its slack forward instead of each test paying for its own relative slot
window:

| Phase | What it verifies |
|-------|-------------------|
| `readiness` | Every node accepted a ChainSync session and sent a header |
| `propagation` | A block forged after the baseline reaches every node, including the relay, with matching hashes; and one carrying transactions does too |
| `agreement` | Every node agrees on the block hash at the deepest slot they have all observed |
| `epoch-transition` | The chain crosses the next epoch boundary and the nodes agree on a header built above it (exercising the new epoch nonce) |
| `peer-interruption` | A producer is stopped, the network visibly advances without it, and it rejoins and reconverges |
| `relay-restart` | The same for the relay |

Both disruption phases hold the node down until the rest of the network
has advanced a derived number of blocks — `k/2`, so the outage stays
inside what the security parameter can reconcile — rather than for a fixed
wall-clock time. That keeps the disruption equally meaningful on a fast
and a slow runner.

Recovery waits for a matching new header above the highest server tip captured
after the restarted node catches up. Every observer must be connected and
must have progressed past that watermark. Agreement on an old shared ancestor
or forward progress by only one node cannot start the next disruption while
newer forks are still divergent.

The whole schedule is derived from the network spec by
`devnet.NewScenarioPlan`. For the accelerated spec it works out as
`readiness<=45s propagation<=1m10s agreement<=1m22.5s
epoch-transition<=2m50s peer-interruption<=3m33.75s relay-restart<=4m17.5s`
— a **4m17.5s** worst case against a **5-minute hard timeout**. Those are
ceilings, not expected times; the run ends as soon as the last condition
is observed. Both bounds are asserted
without Docker by `TestAcceleratedPlanFitsReferenceBudgetAndCanonicalDoesNot`,
which also asserts that the canonical spec does *not* fit — so the fast
scenario can never be quietly pointed at the soak configuration.

Reference runner: a 4-vCPU / 16 GB Linux runner (GitHub Actions
`ubuntu-latest` class) with images already built. Image build time is
excluded from the budget; `run-tests.sh` rebuilds before starting, and the
scenario's clock only starts once the containers are healthy.

The scenario runs in **both topologies**: it derives the producer it
interrupts and the relay it restarts from `LoadEndpoints()`, so
`--accelerated` gives the all-Dingo network and `--accelerated
--conformance` gives Dingo beside `cardano-node`. In both cases the node
it interrupts is the last producer, which is never the node `txpump`
submits to, so mempool traffic keeps flowing through the outage.

To drive it by hand against a network you brought up yourself:

```bash
./start.sh --accelerated
```

`start.sh --accelerated` prints the exact `go test` command to run next,
including the `DEVNET_COMPOSE_PROJECT` and `DEVNET_*_ADDR` values for
whichever project/ports this run actually landed on — `devnet_ports` may
have derived non-default host ports, so copy that printed command rather
than retyping one with the default `localhost:3010`-style addresses, which
would connect to the wrong ports. Then:

```bash
./stop.sh --accelerated
```

`TestAcceleratedScenarioTimeline` skips unless `DEVNET_ACCELERATED=1` is
set, so it never runs against the canonical-timing network, where its
budget could not be met.

## Dijkstra/Leios producer-to-peer scenario

`--leios` selects `testnet-dingo-leios.yaml`, runs the all-Dingo profile,
registers a valid test-only Leios key in each generated pool registration, and
starts each Dingo node in explicit `leios` run mode. The generated chain
produces Conway blocks in epoch 0 and schedules the Dijkstra hard fork at epoch
1. Its transaction pump submits signed Dijkstra payments after the transition
so the endorser block contains ledger-valid transactions. The pump keeps their
outputs unavailable for 60 slots so it cannot spend them before the scenario
queries the relay ledger; this wallet delay is not confirmation evidence. The
test observes Conway and Dijkstra headers on every node, then follows an
endorser-block offer over LeiosNotify, fetches its manifest and every
referenced body from the non-forging relay over LeiosFetch, matches the ranking
header's announcement to that EB, and queries the relay's ledger for an output
from the fetched transactions. This exercises the transition and producer,
network, and ledger paths through Dingo's interfaces and protocol outputs.

Run the complete scenario with:

```bash
./run-tests.sh --leios
```

`--leios` also runs `TestDijkstraLeiosCombinedFork`, which treats the epoch-1
boundary as the combined Dijkstra and Leios hard fork. On every Dingo node it
requires Conway headers only before the fork slot and Dijkstra headers only
from it, at least three Dijkstra blocks that carry transactions, and Dijkstra
headers that announce and certify endorser blocks. It then observes the
network for a soak window and requires that no node violates the era boundary,
that every node stays connected and rolls back no deeper than `k`, and that
all nodes agree on a block produced during the window. The window defaults to
2 minutes; set `DEVNET_COMBINED_FORK_SOAK` to a Go duration (for example
`30s`) to shorten or lengthen it.

Without `--conformance` this scenario compares Dingo nodes with each other
only. Adding `--conformance` (`./run-tests.sh --leios --conformance`) keeps the
same all-Dingo Leios network and adds `cardano-leios-reference`, a stock
`ghcr.io/intersectmbo/cardano-node:11.3.0` follower (override with
`DEVNET_LEIOS_REFERENCE_IMAGE`). That release implements Dijkstra and Linear
Leios behind `ExperimentalHardForksEnabled` and `ExperimentalProtocolsEnabled`,
which the configurator sets in the generated config; the reference node reads a
copy of it without `DijkstraGenesisHash`, which it rejects when empty. The
generated Shelley genesis registers each pool's test Leios key twice: as
`leiosKey` (base64) for Dingo and as `blsKey` (hex) for `cardano-node`, which
ignores `leiosKey`. Without `blsKey` the reference ledger has no committee keys
and rejects the first certifying block. The reference node forges nothing; it
peers with the four Dingo nodes and validates every block they forge. It shares
Dingo's Dijkstra genesis, `config/cardano/musashi/dijkstra-genesis.json`, which
is already in the 11.3.0 format.

`TestDijkstraLeiosCombinedForkReference` then requires, on the reference node
and every Dingo node, Conway headers only before the fork slot and Dijkstra
headers only from it, Dijkstra blocks carrying transactions, announcements and
certifications. It requires a certifying block that the reference node served
(so it validated and adopted it) with the same hash at the same slot on every
Dingo node, a LocalStateQuery era of Dijkstra and an epoch at or after the fork
epoch from the reference node, and agreement of all five nodes on a block
forged after those checks. The direction tested is `cardano-node` validating
Dingo-forged blocks; the reference node is given no pool, KES, VRF or BLS
signing key, so Dingo accepting `cardano-node`-forged blocks is not covered.

The `devnet-leios` workflow runs the `--leios --conformance` scenarios daily and on manual dispatch,
and uploads the failure artifacts described below when it fails.

For a manually started network, `./start.sh --leios` prints the environment
and Go command for the matching producer-to-peer test. The test-only signing
key and proof are paired fixtures under `testdata/`; a focused unit test
checks that the registered proof and signing key agree. The configurator
places the secret only in the generated local pool-key volume. The first pool's
vote key file is a JSON array holding an unregistered key followed by its
registered key, so that pool votes through the multi-key path; the other pools
use a single key file.

## Failure artifacts

When a run fails, `run-tests.sh` keeps `DEVNET_ARTIFACT_DIR` (a temp
directory it creates, or one you set) and prints its path instead of
deleting it. On success the directory is removed.

Teardown is best-effort and never replaces the test exit status. In dingo
mode, the temporary stake-key copy is written with the host uid/gid so the
runner can remove its own temporary tree after either result.

| Path | Contents |
|------|----------|
| `network/container-status.txt` | `docker compose ps --all` for the profile |
| `network/compose.log` | Full compose logs for every service |
| `network/generated-configs/` | The genesis and node configuration the configurator generated |
| `network/testnet*.yaml` | The network spec the run used |
| `<scenario>/observed-chains.json` | Every node's observed chain: tip, retained headers, roll-forward/roll-backward counts, deepest rollback, connect/disconnect churn |
| `<scenario>/container-status.txt` | Container status as the scenario saw it |
| `<scenario>/<service>.log` | Per-service logs captured by the scenario, capped at the last `CapturedLogTailLines` lines |

`<scenario>` is `accelerated-timeline` for the accelerated timeline,
which captures explicitly through `NodeControl.CaptureFailureArtifacts`,
and the Go test name for every canonical scenario, which
`NewTestHarness` wires up on its own. A subtest renders as
`parent/child`, so the separator is percent-escaped to keep the evidence
in one directory per test, as is anything a filesystem would reject or
rewrite -- Windows refuses `: * ? " < > |` and strips a trailing dot or
space, which would otherwise put two scenarios in one directory. A name
built from Go identifiers is used as written. Case is left alone, so
directories stay readable; on a filesystem that folds case, two scenario
names differing only in case would share one.

Observation and writing happen at different times. Chain observers run
for the whole of a scenario, so `observed-chains.json` is a continuous
record of what every node's chain did while that scenario was failing.
The files themselves are written from the scenario's `t.Cleanup`, which
runs once that test finishes and before the network is torn down, so
container status and the service logs describe the network as it stood
at the end of the failing scenario rather than at the instant of the
failure.

The `network/` entries, by contrast, are collected once after the whole
run, by which point a chain that stalled and then recovered looks
healthy again. That is the difference that separates a stall nobody
forged through from one nobody propagated.

The per-scenario service logs are capped, because a DevNet node logs at
debug level and emits tens of megabytes a minute; `network/compose.log`
is the complete, uncapped record for the whole run, so the per-scenario
copy only carries the window around the failure.

Capture stays off unless `DEVNET_ARTIFACT_DIR` is set and the topology
names containers, so a harness built over endpoints that are never
dialled does not reach for Docker.

The harness reads endpoint addresses from mode-specific environment
variables that `run-tests.sh` sets based on the host port mappings (dingo
mode: `DEVNET_DINGO1_ADDR`, `DEVNET_DINGO2_ADDR`, `DEVNET_DINGO3_ADDR`,
`DEVNET_DINGO_RELAY_ADDR`; conformance mode: `DEVNET_DINGO_ADDR`,
`DEVNET_CARDANO_ADDR`, `DEVNET_RELAY_ADDR`). Tests also re-parse the mode's
`testnet*.yaml` at runtime via `devnet.LoadDevNetConfig()`, so changes to
network parameters flow through without code edits.

## LocalStateQuery access

The host Go test harness reaches a Dingo node's LocalStateQuery interface
over node-to-client (NtC) Ouroboros, dialed as plain TCP — not a UNIX
socket. Each Dingo node sets `DINGO_PRIVATE_BIND_ADDR=0.0.0.0` (private/NtC
port 3002 inside the container), and `docker-compose.yml` maps that port to
a host port per node: `dingo-1` → `3020`, `dingo-2` → `3021`, `dingo-3` →
`3022`, `dingo-relay` → `3023` (override with `DEVNET_DINGO1_NTC_ADDR` etc.,
or the `DEVNET_DINGO{1,2,3}_NTC_PORT` / `DEVNET_DINGO_RELAY_NTC_PORT` host
port vars). `internal/test/devnet/endpoints_dingo.go`'s `DingoNtcAddrs()`
returns these as a `map[string]string` keyed by node name, and
`internal/test/devnet/lsq.go`'s `RewardAccountsByNtc(addr, magic, creds)`
dials that address with `ouroboros.New(...).DialTimeout("tcp", addr, ...)`
and queries delegations + reward balances via
`GetFilteredDelegationsAndRewardAccounts`.

This TCP-based approach replaced an earlier unix-socket host bind-mount
design: the Dingo image runs as uid 1000 and cannot bind a socket inside a
host-owned bind mount, so the in-container socket (used by `txpump` and the
healthcheck) stays on a named Docker volume, and the host harness talks NtC
over TCP instead. There is no host socket bind mount and no
`DEVNET_IPC_DIR` environment variable.

### LocalStateQuery in conformance mode

`run-tests.sh` in conformance mode selects the digest-pinned Cardano node
11.2.0 oracle and its matching genesis-schema defaults. Its epoch-zero Shelley bootstrap
seeds the initial Set and Go stake snapshots, including their query views.
The upstream image supplies this version because the Blink Labs image does
not currently publish 11.2.0. Explicit `DEVNET_CARDANO_NODE_IMAGE` and
`DEVNET_NODE_DIJKSTRA_GENESIS` selections remain available for versioned
compatibility checks; a selected oracle must use its matching genesis schema.

Conformance mode exposes NtC for both producers, so ledger state (not just
chain tip/growth) can be compared against the reference implementation
(`TestLedgerStateConsensus`, blinklabs-io/dingo#1900):

- `dingo-producer` (in `--conformance` mode) exposes NtC the same way dingo
  mode's nodes do (`DINGO_PRIVATE_BIND_ADDR=0.0.0.0` on private port 3002),
  mapped to host port `3030` unless overridden with `DEVNET_DINGO_NTC_ADDR`
  or `DEVNET_DINGO_NTC_PORT`.
- `cardano-producer` (in `--conformance` mode) has no built-in TCP NtC
  support — cardano-node only serves LocalStateQuery over its unix socket.
  The `cardano-ntc-bridge` service runs `socat TCP-LISTEN:3002,fork
  UNIX-CLIENT:/ipc/node.socket` from the `ghcr.io/blinklabs-io/cardano-node`
  image against `cardano-producer`'s IPC volume, so the bridge works with
  any `cardano-node` image, including upstream ones without socat. Its port
  3002 is mapped to host port `3031` unless overridden with
  `DEVNET_CARDANO_NTC_ADDR` or `DEVNET_CARDANO_NTC_PORT`.

`internal/test/devnet/endpoints_conformance.go`'s `DingoProducerNtcAddr()`
and `CardanoProducerNtcAddr()` return these host addresses, and
`internal/nodeparity`'s `SnapshotAtTip(addr, magic)` (shared with the
live parity tests; this scenario is not the only caller) queries one node's
current protocol parameters, stake distribution, and whole UTxO set
(normalized into a comparable form) via a single acquired LocalStateQuery
session; `DiffSnapshots(a, b)` reports every divergence between two such
snapshots.

`TestLedgerStateConsensus` additionally queries treasury/reserves and absolute
mark/set/go stake snapshots at the same acquired point. Its samples cover
epochs 1 and 2: the first update must leave the d=0 genesis treasury empty, and
the next must use epoch 0's block production. Both samples compare pots and
stake distribution with cardano-node. Run it on a fresh network so the epoch-1
sample is still available:

```bash
./internal/test/devnet/run-tests.sh --conformance --accelerated -run TestLedgerStateConsensus
```

The runner compiles the host-side tests before starting the nodes so a cold
build cannot consume the bootstrap sampling window.

`GetStakeDistribution` and `GetUTxOWhole` are the two queries `SnapshotAtTip`
needs beyond those used elsewhere in this harness. Their implementations live
in `ledger/queries_stakedistribution.go` and `ledger/queries_utxowhole.go`; this
scenario exercises both against the reference node at the same acquired point.

Dingo's LocalStateQuery server (`ouroboros/localstatequery.go`) opens a ledger
snapshot for a specific-point `Acquire`. This scenario reads protocol
parameters, stake distribution, the whole UTxO set, account state, and stake
snapshots at that point. Each `TestLedgerStateConsensus` sample acquires the
trailing node's tip as a specific point on both producers, so both answers
describe the same block however far either node advances during the queries.
If the two nodes have forked, the leading node's `Acquire` fails with
point-not-on-chain and the sample retries with a new candidate; a candidate at
or past the end of the intended epoch fails the test instead. The scenario
samples rather than replaying every block because each sample walks the whole
UTxO set on both nodes.

### Running the CIP-50 pledge-leverage scenario

`TestCIP50PledgeLeverageRewardEffect` (dingo mode only) is long-running: it
waits into epoch 4 so the delayed reward update (applied from the stake
snapshot three epochs back, see `ledger/chainsync.go`) has had a chance to
credit rewards, which takes roughly 35 minutes per pass at
`epochLength=500`, `slotLength=1s`. It is gated behind `DEVNET_CIP50_TEST=1`
and never runs as part of the default suite, and it requires two independent
passes against two separately launched networks to be meaningful:

```bash
# 1. baseline: bring up the network with leverage off (the default), then run
./start.sh
DEVNET_CIP50_TEST=1 DEVNET_STAKE_KEYS_DIR=/path/to/stake/keys \
  go test -tags devnet -run TestCIP50PledgeLeverageRewardEffect -timeout 50m \
  ./internal/test/devnet/scenarios/
./stop.sh

# 2. leveraged: bring up the network with pledge leverage enabled, then run
DEVNET_DINGO_PLEDGE_LEVERAGE_ENABLED=true ./start.sh
DEVNET_CIP50_TEST=1 DEVNET_DINGO_PLEDGE_LEVERAGE_ENABLED=true \
  DEVNET_STAKE_KEYS_DIR=/path/to/stake/keys \
  go test -tags devnet -run TestCIP50PledgeLeverageRewardEffect -timeout 50m \
  ./internal/test/devnet/scenarios/
./stop.sh
```

The baseline pass expects total member rewards greater than zero (rewards
flow without a cap); the leveraged pass expects every delegated credential's
reward to be exactly zero (the leverage cap with zero pledge zeroes
reward-eligible stake). `run-tests.sh` does not run this scenario by default;
setting `DEVNET_CIP50_TEST=1` can trigger one pass when the stake-key copy
succeeds.
A meaningful baseline-versus-leveraged comparison still requires the two
separately launched passes shown above. `DEVNET_STAKE_KEYS_DIR` must point at
the genesis stake key directory exposed by the configurator (copy it out of
the `utxo-keys` Docker volume, the same way `run-tests.sh` does for its own
runs).

## Test scenarios

All scenarios live in `internal/test/devnet/scenarios/` and use the harness
in `internal/test/devnet/`.

Generic scenarios (`//go:build linux && devnet`) run in both dingo and
conformance mode:

| Test | What it verifies |
|------|-------------------|
| `TestBasicBlockForging` | Dingo forges at least one block and all nodes converge within `securityParam` |
| `TestChainGrowthRate` | Block production rate is within the expected range derived from `activeSlotsCoeff` and `slotLength` |
| `TestRelayPropagation` | Blocks reach the non-forging relay |
| `TestSustainedConsensus` | All nodes stay in agreement across multiple sampling intervals |
| `TestEpochBoundaryConsensus` | All nodes remain in consensus across at least one epoch boundary (exercises candidate-nonce freeze, lab nonce roll, and new-epoch VRF verification) |
| `TestAcceleratedScenarioTimeline` | The accelerated scenario timeline: readiness, block and transaction propagation, chain agreement, an epoch transition, a peer interruption with recovery, and a relay restart — all on one shared clock, driven by streamed ChainSync events. Skipped unless `DEVNET_ACCELERATED=1`; see Accelerated scenario timeline above. |
| `TestConwaySPORatificationUsesBoundaryMarkAndEnactsNextEpoch` | Moves delegated stake across pools, ratifies and enacts an above-threshold no-confidence action, then checks that its below-threshold committee-update child remains active. Requires the accelerated all-Dingo run and its exposed test keys. |

Reference-conformance scenario
(`//go:build linux && devnet && devnet_conformance`) runs only with
`--conformance`:

| Test | What it verifies |
|------|-------------------|
| `TestCardanoProducerChainAdvances` | `cardano-producer`'s tip advances (sanity check on the reference node) |
| `TestLedgerStateConsensus` | dingo-producer's and cardano-producer's ledger state (protocol parameters, stake distribution, whole UTxO set) match at a point acquired on both nodes in epochs 1 and 2; fails with a diagnostic naming every divergence found |
| `TestPlutusBoundedArgsConformance` | Submits PlutusV3 script spends to both producers and requires the same verdict for the protocol-version dependent evaluator limits (integer arguments beyond +/-2^262143, byte strings beyond 65536 bytes), and checks that verdict against plutigo's assumption for the running protocol version (10, 11 or 12). |
| `TestPoolQueriesMatchReference` | dingo-producer's and cardano-producer's answers to `GetRewardProvenance` and `GetPoolState` match at a point acquired on both nodes; the reward account and relays of the genesis pools are not compared |
| `TestChainAgreementSoak` | Follows every node's chain for `DEVNET_AGREEMENT_SOAK_DURATION` (a Go duration such as `10m`; the test is skipped when unset) and fails if dingo-producer and the cardano-node nodes ever hold chains that diverge by more than the security parameter. Logs the tips and fork depth every 5 seconds. Set `TEST_TIMEOUT` (or `-timeout` for direct runs) longer than the soak duration plus setup and the other scenarios. |

`TestPlutusBoundedArgsConformance` runs at the protocol version the Shelley
genesis starts at (10, 11 or 12). `run-tests.sh` accepts
`DEVNET_SPEC_OVERRIDE=./testnet*.yaml` to select a spec file in this directory
other than the stock ones, and rejects any other value.
`testnet-accelerated-pv11.yaml` starts at protocol version 11.
`testnet-soak-praos.yaml` uses mainnet-like density (`f=0.05`, 0.2s slots, `k=20`)
for `TestChainAgreementSoak`; the accelerated specs use `f=0.4`, where equal pools
forge in the same slot about every 15 seconds.

`testnet-accelerated-pv12.yaml` starts at protocol version 12 with the Dijkstra
hard fork at epoch 0. It needs `cardano-node` 11.2.0 (earlier releases do not
enter Dijkstra on a private network) and network magic 6, because Dingo only
enables the Dijkstra era for that magic or the `dijkstra` network.
`run-tests.sh` passes the spec's `networkMagic` to txpump, so the spec is the
only place the magic is set. On this spec `dingo-producer` follows the chain
without forging by default: Dingo does not agree on the chain with `cardano-node`
11.2.0 here, and its forged blocks have led Dingo onto its own fork.
`run-tests.sh` sets `DEVNET_DINGO_BLOCK_PRODUCER=false` for any spec whose
Dijkstra hard fork is at epoch 0, unless `DEVNET_FORCE_DINGO_BLOCK_PRODUCER=true`
keeps `dingo-producer` forging. This private magic-6 spec is not the historical
DijkstraNet genesis, so Dingo writes the 12-field Dijkstra header body (certificate
flag false, announcement null); only the exact historical DijkstraNet genesis
identities keep the 10-field Praos body. These limits are specific to 11.2.0, whose
Dijkstra header and block formats differ from 11.3.0; the `--leios --conformance`
run above uses 11.3.0 and follows Dingo-forged Dijkstra blocks.

```bash
DEVNET_CARDANO_NODE_IMAGE=ghcr.io/intersectmbo/cardano-node:11.2.0 \
DEVNET_NODE_DIJKSTRA_GENESIS=1 DEVNET_DINGO_NETWORK=dijkstra \
DEVNET_SPEC_OVERRIDE=./testnet-accelerated-pv12.yaml \
  ./run-tests.sh --conformance --accelerated -run TestPlutusBoundedArgsConformance
```

PV11 uses the stock node image:

```bash
DEVNET_SPEC_OVERRIDE=./testnet-accelerated-pv11.yaml \
  ./run-tests.sh --conformance --accelerated -run TestPlutusBoundedArgsConformance
```

Dingo-only feature scenario
(`//go:build linux && devnet && !devnet_conformance`) runs only in the default
dingo mode — no `cardano-node` reference exists for this feature:

| Test | What it verifies |
|------|-------------------|
| `TestCIP50PledgeLeverageRewardEffect` | With `poolPledge: 0`, compares a leverage-off baseline (member rewards greater than zero by epoch 4) against a leveraged pass (member rewards exactly zero for every delegated stake credential). Skipped unless `DEVNET_CIP50_TEST=1` is set; requires two separately launched networks to run both passes (see above). |
| `TestDijkstraLeiosCombinedFork` | On the Leios network, requires Conway-only headers before the scheduled epoch-1 fork slot and Dijkstra-only headers from it on every node, Dijkstra blocks carrying transactions, Dijkstra headers announcing and certifying endorser blocks, then a soak (`DEVNET_COMBINED_FORK_SOAK`, default 2m) with no era-boundary violation, no disconnect, rollbacks within `k`, and node agreement on a block produced during the soak. Runs only via `run-tests.sh --leios`. |
| `TestDijkstraLeiosCombinedForkReference` | On the Leios network plus the `cardano-node` 11.3.0 follower, requires the reference node to follow the same Conway-to-Dijkstra fork schedule, to hold a Dingo-forged block that certifies an endorser block with the same hash as every Dingo node, to report the Dijkstra era over LocalStateQuery, and to agree with every Dingo node on a block forged afterwards. Runs only via `run-tests.sh --leios --conformance`. |
| `TestLeiosEndorserBlockProducerToPeer` | On the dedicated network, observes Conway headers before the scheduled epoch-1 Dijkstra hard fork and Dijkstra headers afterward on every node, then follows a producer EB offer through LeiosNotify, relay LeiosFetch, a Dijkstra ranking-header reference, and presence of a fetched transaction output in the relay ledger. Runs only via `run-tests.sh --leios`. |

## Port and address overrides

`start.sh`/`run-tests.sh` derive a worktree-specific block for all 13
variables below by default (see `devnet_ports` in [Cleanup](#cleanup)), so
the defaults in this table only apply to a bare `docker compose up` or a
single-worktree run with `DEVNET_*_PORT` set explicitly. Set any one of them
to opt out of auto-derivation entirely and take full manual control (via
environment or a local `.env` file next to `docker-compose.yml`; the
checked-in `.env` sets `COMPOSE_PROFILES=dingo` as the default).

Dingo mode:

| Variable                      | Default | Used by                                     |
|-------------------------------|---------|----------------------------------------------|
| `DEVNET_DINGO1_PORT`          | `3010`  | docker-compose host port for `dingo-1` NtN   |
| `DEVNET_DINGO2_PORT`          | `3013`  | docker-compose host port for `dingo-2` NtN   |
| `DEVNET_DINGO3_PORT`          | `3014`  | docker-compose host port for `dingo-3` NtN   |
| `DEVNET_DINGO_RELAY_PORT`     | `3015`  | docker-compose host port for `dingo-relay` NtN |
| `DEVNET_DINGO1_NTC_PORT`      | `3020`  | docker-compose host port for `dingo-1` NtC   |
| `DEVNET_DINGO2_NTC_PORT`      | `3021`  | docker-compose host port for `dingo-2` NtC   |
| `DEVNET_DINGO3_NTC_PORT`      | `3022`  | docker-compose host port for `dingo-3` NtC   |
| `DEVNET_DINGO_RELAY_NTC_PORT` | `3023`  | docker-compose host port for `dingo-relay` NtC |
| `DEVNET_DINGO{1,2,3}_ADDR`, `DEVNET_DINGO_RELAY_ADDR` | `localhost:<port above>` | `run-tests.sh`-derived NtN addresses for the Go harness |
| `DEVNET_DINGO{1,2,3}_NTC_ADDR`, `DEVNET_DINGO_RELAY_NTC_ADDR` | `localhost:<port above>` | NtC addresses for `DingoNtcAddrs()` |
| `DEVNET_LEIOS_REFERENCE_PORT` | `3016` | docker-compose host port for `cardano-leios-reference` NtN (`--leios --conformance`) |
| `DEVNET_LEIOS_REFERENCE_NTC_PORT` | `3032` | docker-compose host port for `cardano-leios-reference` NtC (bridged by `cardano-leios-reference-ntc-bridge`) |
| `DEVNET_LEIOS_REFERENCE_ENABLED`, `DEVNET_LEIOS_REFERENCE_ADDR`, `DEVNET_LEIOS_REFERENCE_NTC_ADDR` | set by `run-tests.sh --leios --conformance`, cleared otherwise | `LoadLeiosReferenceEndpoint()` and `LeiosReferenceNtcAddr()` |
| `TEST_TIMEOUT`                | `20m`   | `go test -timeout` in `run-tests.sh` |

Conformance mode:

| Variable                 | Default | Used by                                     |
|--------------------------|---------|-----------------------------------------------|
| `DEVNET_DINGO_PORT`      | `3010`  | docker-compose host port for Dingo NtN      |
| `DEVNET_CARDANO_PORT`    | `3011`  | docker-compose host port for cardano NtN   |
| `DEVNET_RELAY_PORT`      | `3012`  | docker-compose host port for relay NtN     |
| `DEVNET_DINGO_NTC_PORT`  | `3030`  | docker-compose host port for `dingo-producer` NtC |
| `DEVNET_CARDANO_NTC_PORT`| `3031`  | docker-compose host port for `cardano-producer` NtC (bridged by `cardano-ntc-bridge`) |
| `DEVNET_DINGO_NTC_ADDR`  | `localhost:<port above>` | `DingoProducerNtcAddr()` override |
| `DEVNET_CARDANO_NTC_ADDR`| `localhost:<port above>` | `CardanoProducerNtcAddr()` override |
| `DINGO_PORT`          | falls back to `DEVNET_DINGO_PORT`   | `run-tests.sh` only |
| `CARDANO_PORT`        | falls back to `DEVNET_CARDANO_PORT` | `run-tests.sh` only |
| `RELAY_PORT`          | falls back to `DEVNET_RELAY_PORT`   | `run-tests.sh` only |

`run-tests.sh` derives the `DEVNET_*_ADDR` variables from these so the test
harness and the compose port mappings always agree.

## Files

| File                         | Purpose |
|------------------------------|---------|
| `docker-compose.yml`         | Service, volume, and network definitions for the `dingo`, `conformance`, and `koios-parity` profiles |
| `Dockerfile.configurator`    | Builds the genesis/key generator image (cardano-foundation/testnet-generation-tool v0.2.0) |
| `configurator.sh`            | Runs inside the configurator: drives `genesis-cli.py`, builds ring topology (mode-aware pool count via `DINGO_POOL_IDS`), sets `systemStart`, relaxes key permissions for non-root node containers and chowns each Dingo pool's keys to `DINGO_UID`/`DINGO_GID` (passed in by compose, defaulting to the `1000:1000` pinned in the repo root `Dockerfile`) |
| `testnet-dingo.yaml`         | Canonical network spec for dingo mode: 3 pools, `poolPledge: 0` |
| `testnet.yaml`               | Canonical network spec for conformance mode: 2 pools |
| `testnet-dingo-accelerated.yaml` | Accelerated dingo-mode spec: 60s epochs, `k: 10`, 0.5s slots |
| `testnet-accelerated.yaml`   | Accelerated conformance-mode spec: same timing, 2 pools |
| `testnet-dingo-leios.yaml`   | Dijkstra/Leios all-Dingo integration spec: Conway in epoch 0, Dijkstra from epoch 1, 300-slot epochs, 0.5s slots |
| `topology/dingo-1.json`, `dingo-2.json`, `dingo-3.json`, `dingo-relay.json` | Static peer lists for dingo mode |
| `topology/dingo-producer.json`, `cardano-producer.json`, `relay.json` | Static peer lists for conformance mode |
| `.env`                       | Sets the default `COMPOSE_PROFILES=dingo` |
| `compose-project.sh`         | Derives a stable, worktree-specific Compose project name, a collision-checked bridge subnet and host port block, and a rendered topology directory; wraps `docker compose up` with a retry on subnet collision |
| `start.sh` / `stop.sh`       | Convenience wrappers around `docker compose up -d` / `down -v`; accept `--conformance` |
| `run-tests.sh`               | Full native-Linux bring-up → test → tear-down runner; accepts `--conformance`, `--keep-up`, and forwards other flags to `go test` |
| `TXPUMP_IMAGE` (default is digest-pinned `ghcr.io/blinklabs-io/cardano-txpump:main`) | Transaction generator container image |
| `harness.go`                 | Go test harness: Ouroboros NtN client, tip queries, consensus checks, the `WaitForChainStart` genesis gate, and per-scenario failure capture (build tag `devnet`) |
| `config.go`                  | `testnet*.yaml` loader, derived timings, and spec validation (`linux`) |
| `chainstate.go`              | Observed-chain state machine: applies RollForward/RollBackward, tracks tip and retained headers, and exposes cross-node agreement helpers and bounded-context conditions (`linux`) |
| `timeline.go`                | `ScenarioPlan`: derives the accelerated scenario's phases, deadlines, outage length, and hard timeout from the network spec (`linux`) |
| `observer.go`                | Persistent per-node ChainSync sessions feeding `chainstate.go`, with automatic reconnect across container restarts (build tag `devnet`) |
| `nodectl.go`                 | Stops/starts compose services for the disruption phases and supplies the Docker side of failure capture (build tag `devnet`) |
| `artifacts.go`               | What a failed scenario preserves and where: capture planning and artifact writing (`linux`) |
| `endpoints.go`               | The `NodeEndpoint` description shared by the harness, observers, and failure capture (`linux`) |
| `endpoints_dingo.go`         | Dingo-mode node endpoints and NtC addresses (`//go:build devnet && !devnet_conformance`) |
| `endpoints_conformance.go`   | Conformance-mode node endpoints, plus `DingoProducerNtcAddr()` / `CardanoProducerNtcAddr()` (`//go:build devnet && devnet_conformance`) |
| `lsq.go`                     | `RewardAccountsByNtc` / `RewardAccountsByNtcForCreds`: LocalStateQuery over NtC TCP (build tag `devnet`) |
| `credentials.go`             | Loads genesis stake credentials for the CIP-50 scenario (build tag `devnet`) |
| `harness_test.go`, `credentials_test.go` | Tests for the harness/credential helpers themselves (build tag `devnet`) |
| `scenarios/`                 | Devnet test scenarios (one or more `Test*` per file, gated per the Test scenarios table above) |

## Cleanup

`start.sh`, `stop.sh`, and `run-tests.sh` derive `COMPOSE_PROJECT_NAME` from
the worktree's absolute path. Compose therefore gives each worktree distinct
containers, networks, volumes, and project state. Set `COMPOSE_PROJECT_NAME`
explicitly to run more than one DevNet in the same worktree. `NodeControl`
receives that project as `DEVNET_COMPOSE_PROJECT`, resolves service containers
inside it, and still uses direct `docker stop`/`docker start` for disruption
phases.

A distinct network *name* isn't enough on its own: the compose network's
subnet is a separate axis, and Docker refuses to create two networks with an
overlapping subnet even under different project names ("Pool overlaps with
other one on this address space"). The same three scripts also derive
`DEVNET_NET_BASE`, a `172.24-172.31.x` /24, and use it for the compose
network's subnet and each service's static IP — the topology still needs
static IPs because the peer lists in `topology/*.json` are static,
checked-in files. `devnet_render_topology` rewrites a worktree-local copy of
those files with the run's `DEVNET_NET_BASE` into `DEVNET_TOPOLOGY_DIR`,
which `docker-compose.yml` mounts instead of the checked-in `./topology`
(its fallback default, so a bare `docker compose up` without going through
these scripts still works — for a single run at a time).

A worktree-path hash only picks a *starting* subnet: two worktrees can hash
to the same one, and this range isn't reserved for DevNet, so an unrelated
Docker network could already sit on part of it. `devnet_net_base` actually
checks every subnet `docker network ls`/`inspect` currently reports and
walks forward from the hash to a genuinely free `/24` (falling back to the
hash alone if Docker isn't reachable). A residual race remains between that
check and the network actually being created — `devnet_compose_up` (used by
`start.sh`/`run-tests.sh` in place of a bare `docker compose up -d`) covers
it: on a "Pool overlaps" failure it recomputes `DEVNET_NET_BASE` (which now
sees the winner's network and skips it), re-renders topology, and retries,
up to 3 attempts. Set `DEVNET_NET_BASE` explicitly for the same reason
you'd set `COMPOSE_PROJECT_NAME`.

Published host ports are a fourth axis Compose does not scope by project at
all: two worktrees' default ports (3010/3013-3015, 3020-3023, and
conformance's 3010-3012, 3030-3031) collide outright with "port is already
allocated".
`devnet_ports` derives a worktree-specific block of 13 ports (one hash-based
starting point, actually checked against what's listening on
`127.0.0.1` and shifted forward a whole block at a time until every port in
it is free) and exports it as the `DEVNET_*_PORT` / `DEVNET_*_NTC_PORT`
variables `docker-compose.yml` already reads. It's skipped entirely if the
caller has already set any of those variables, so a manual port override
stays in full manual control.

`stop.sh` and the `run-tests.sh` trap run `docker compose down -v` only for
that project, removing its config and data volumes without touching another
worktree's run, and remove that project's rendered topology directory.
Genesis is regenerated on every start, so this is the desired default —
there's no state worth preserving between runs. If a previous run left
orphaned containers or volumes around, use the same project name:

```bash
COMPOSE_PROJECT_NAME=<project> docker compose -f docker-compose.yml down -v --remove-orphans
docker volume ls | grep devnet                       # inspect leftovers
docker network ls | grep dingo-devnet                # inspect leftover networks
```

## Troubleshooting

- Nodes don't reach `healthy` within 120s. `run-tests.sh` dumps `docker
  compose ps` and the last 100 log lines on timeout. Most often this is a
  build issue with the Dingo image or genesis-time skew (the configurator
  schedules `systemStart` 30s in the future; if your machine's clock is far
  off, regenerate by tearing down and starting again).
- `port is already allocated`. Set the `DEVNET_*_PORT` overrides above.
- Configurator fails on first run. It clones
  `cardano-foundation/testnet-generation-tool` at build time; check
  outbound network access and re-run `docker compose build configurator`
  (or `configurator-dingo` in dingo mode).
- Dingo image is stale. `run-tests.sh` rebuilds the active profile's Dingo
  images on every invocation; for `start.sh` runs, force a rebuild with
  `docker compose -f docker-compose.yml build` (scoped by `COMPOSE_PROFILES`).
- A single scenario fails on its own but the whole suite passes. Every
  scenario now calls `WaitForChainStart` before taking a baseline, so this
  should no longer happen. The cause was that the configurator schedules
  `systemStart` 30s after it exits while the compose health checks pass as
  soon as a node opens its socket: a node answers tip queries reporting
  slot 0 / block 0 for that whole window. Timeouts derived from slot
  counts only measure chain time, so charging one against the pre-genesis
  wait expired it before the chain produced anything — and a test only
  passed because an earlier one in the package had already absorbed the
  wait. If you add a scenario, gate it on `WaitForChainStart` rather than
  relying on ordering.
- `TestAcceleratedScenarioTimeline` skips. It requires
  `DEVNET_ACCELERATED=1`, which `run-tests.sh --accelerated` sets. Running
  it against the canonical-timing network is deliberately prevented: its
  phase budgets are derived from the spec and cannot be met at
  `epochLength: 500`, `slotLength: 1s`.
- The accelerated scenario fails at `NewNodeControl`. It needs to reach
  Docker Compose to stop and start nodes. Run it through `run-tests.sh`,
  which exports `DEVNET_COMPOSE_FILE` and `DEVNET_COMPOSE_PROJECT`, or set
  both variables yourself. It
  fails rather than skipping the disruption phases on purpose — a pass
  that quietly omitted them would not be release evidence.
- `TestCIP50PledgeLeverageRewardEffect` skips. It requires
  `DEVNET_CIP50_TEST=1` and a non-empty `DEVNET_STAKE_KEYS_DIR` to run at
  all, and needs two separately launched networks (leverage off, then
  `DEVNET_DINGO_PLEDGE_LEVERAGE_ENABLED=true`) to be meaningful; see Running
  the CIP-50 pledge-leverage scenario above.

## Experimental post-quantum devnet

`pqnet/` generates a separate Dingo-only network and `pqnet/run.sh` runs three
producers and a relay as local processes. It needs no Docker. Five networks
share pools, stake, timing, seed and topology and differ only in the crypto and
the Leios setting:

| Network | `run.sh` flags | Genesis and keys |
|---|---|---|
| PQ | `-q 1 -l 0` (default) | `pqCrypto` gate, PQ VRF, KES and OpCert, raised header, body and transaction limits |
| Classical | `-q 0 -l 0` | no `pqCrypto`, Ed25519 cold key, Praos VRF, Sum6 KES, template size limits |
| Leios | `-q 0 -l 1` | classical keys plus a BLS key per pool, Dijkstra genesis with Leios parameters, `leios` run mode |
| PQ Leios | `-q 1 -l 1` | PQ headers with BLS votes |
| PQ Leios, FN-DSA votes | `-q 1 -l 1 -V 1` | PQ headers, FN-DSA-512 votes and vote-list certificates |

Leios is active from epoch 0, as is Dijkstra on every pqnet network. A Leios
node forges an endorser block only from a non-empty mempool, so a Leios run
needs transaction traffic: without `-r`, an idle run forges none and records
skipped forges with reason `no_transactions`, and there are no votes or
certificates. A ranking block that announces an endorser block carries no
transactions; the endorser block's transactions reach the ledger only when the
next ranking block certifies it, and that block must come at least the
certification gap after the announcement. The Musashi announcement, vote and
diffusion periods are 1000, 4000 and 7000 ms, a gap of 14 one-second slots. At
f=0.3 the next ranking block waits that long about 1% of the time, so almost
every endorser block goes uncertified. With `-l 1`, `run.sh` therefore
defaults to the Docker Leios devnet's f=0.05, k=3 and 300-slot epochs
(`-f`, `-k`, `-e`); otherwise f=0.3, k=10 and 200-slot epochs. The epoch must
exceed the randomness stabilisation window 4k/f, which the generator checks.
The Musashi genesis limits an endorser block to 260000 bytes of transactions
and a 40000-byte manifest, about 67 post-quantum or 1,170 classical
transactions. With `-l 1`, `run.sh` raises them to 2500000 and 524288 bytes
(`-b`, `-m`; 0 keeps the genesis values).
`run.sh` exits non-zero as soon as any node exits. Until the split
transaction reaches every node's ledger, the pump keeps every lane on the
first node, whose mempool chains the unconfirmed outputs. The BLS keys are the test-only ones in `testdata/leios-credentials.json`, so BLS Leios runs
support at most three pools. The Dijkstra genesis is the Musashi one the Docker
Leios scenario uses.

`-V 1` selects FN-DSA-512 Leios votes, as the genesis `pqCrypto.leiosVotes`
setting `fn-dsa-512` (generator flag `-leios-votes`); it needs `-q 1 -l 1`, and
the default `-V 0` keeps BLS votes. A vote is a CIP-0206 FN-DSA-512 signature
object over the announcing ranking block hash, with a vote-specific domain
prefix. Each pool registers an FN-DSA-512 vote public key object, with a
signature object over it as proof of possession, in place of the BLS key. The
key is the pool-cold derivation of the devnet mnemonic at index 1, a seed
distinct from the cold key at index 0, so pools are not limited to the three
test-only BLS keys. A certificate keeps the signers bitfield and carries as its
signature a vote-list object (algorithm `0xF301`): one entry per signer in
voter order, each the voter id and the signature object length as big-endian
uint16, then the signature object. Every vote is verified against the voter's
registered key, and the signers' stake must meet the quorum threshold. Committee
seats are persistent, taken from the stake snapshot, so a vote carries no
eligibility proof and the voter's key is never carried in a vote or certificate.

`-o 1` selects operational certificate reuse, as the genesis
`pqCrypto.opcertReuse` setting `true` (generator flag `-opcert-reuse`); it needs
`-q 1` and defaults to off, which keeps every header byte for byte as before.
The header issuer is then the 28-byte pool key hash in place of the cold key,
and the operational certificate is
`[hot_vkey, sequence_number, kes_period, auth]` with `auth = [? cold_auth]` and
`cold_auth = [issuer_vkey, sigma]`. A header carries `cold_auth` only when it
introduces the certificate on its chain; otherwise `auth` is the empty array and
the header is about 1.6 KB smaller. A header that omits it is valid only if the
nearest block issued by the same pool, walking back from the header's parent,
carries the identical hot key, sequence number and KES period. That block was
either an introduction, whose cold signature was verified, or itself accepted
under this rule. The walk stops below the slot at which the certificate's KES
period starts, since an introduction cannot be older. It depends only on the
header's own previous-block hash, so a rollback past the introduction, or a
fork that does not contain it, makes the header invalid with no state to
unwind, and after a restart the blocks are read back from the chain store. The
forger applies the same walk from its parent: it includes `cold_auth` for the
first block of a chain, for a certificate with a new sequence number or hot key
(the `-R` rotation), after a rollback past the introduction, and whenever the
lookup fails, and omits it otherwise. A header whose ancestry cannot be read is
deferred, not rejected. Headers received through chainsync, blocks applied
from blockfetch and Leios announcement headers all use this check; a replay
batch leaves a header without `cold_auth` to the ordered check. `pqcompare`
reports the mean header size, and with `-o 1` the share of headers inferred to
carry `cold_auth` from their size.

```sh
./pqnet/run.sh -d /path/run-pq -p 4700 -t 1800 -q 1 -l 0 -r 5
```

`-r RATE` starts `pqnet/cmd/pqpump`, which submits RATE payment transactions
per second to all four nodes over node-to-client LocalTxSubmission. It reads the
network directory, detects the crypto from the genesis `pqCrypto` gate, and
signs with the faucet key as Ed25519 or post-quantum witnesses. It first splits
the faucet's genesis output into `-lanes` outputs (default 32) and waits until
every node's ledger holds them; each tick then spends the next lane's output,
paying the faucet address back, and chains the new output so no query is needed
per transaction. A rejection of an input rebuilds the lanes from a
LocalStateQuery of the faucet address. The fee is the linear minimum
`minFeeA * size + minFeeB` of the Shelley genesis; Dijkstra adds no other
component to a transaction with no scripts. `-payload BYTES` adds metadata to
vary the transaction size. Without `-r` (the default, `0`) no transactions are
sent. The pump writes `pump.csv` (cumulative submitted, accepted, rejected and
rejections by cause, once per second), `pump-txs.csv` (one row per submission
with size, witness bytes and fee) and `logs/pump.log`.

Each node runs with complete tracing exported to stdout. Stdout also carries
the JSON log, so `logs/NODE.out` holds both and the comparison tool separates
them by shape. A run directory contains `run.json` (flags, the Leios vote scheme `leios_votes`, `opcert_reuse`, Dingo commit, Go
version, `nproc`, load average at start and end), `logs/NODE.out` and
`logs/NODE.err`, `metrics/NODE.prom` (a Prometheus scrape every 10 s, each
led by a `# scrape UNIXTIME` line), and `resources.csv` (CPU ticks and RSS of
every node every 5 s), and with `-r` the pump files. The script stops the nodes with SIGTERM and waits, so
the final tracing records are written; do not kill the script with SIGKILL.

```sh
go run ./pqnet/cmd/pqcompare /path/run-pq /path/run-classical
```

prints one Markdown table per run, side by side, including transaction
throughput, size, mempool-to-block latency and, for Leios runs, endorser block,
vote, certificate and quorum-latency rows, including vote and certificate
size, vote signing and verification time, certificate verification time and
the vote bytes sent and received. Rows the traces and metrics do
not carry are listed under the tables rather than estimated.

`-B BINDIR` runs prebuilt `dingo`, `pqpump` and `pqnet` binaries, with
`BINDIR/build.env` setting `COMMIT`, `DIRTY` and `GO_VERSION`, for a
measurement host without Go. `-K SLOTS` sets the KES period length (default
100). `-R PERIOD` rotates every pool's credentials when KES period PERIOD
begins: the generator writes each pool a second KES key and an operational
certificate with issue number 1 starting at PERIOD under `keys/POOL/rotate`,
and the script renames them over the live files and sends the pools SIGHUP,
recording each swap in `rotation.log`. PERIOD must be below the genesis
`maxKESEvolutions` (62), when the first certificate expires. For example,
`-t 1800 -K 20 -R 40` evolves the first key to period 40 and the second to
relative period 50, so both cross the Sum6 midpoint at period 32. After
shutdown the script writes `db-sizes.csv`, each node's database size.

`-C 1` selects the hashed compact KES scheme on a PQ network (default 0,
Sum6KES over FN-DSA-512). Every subtree key becomes a BLAKE2b-256 hash, the
leaf key's hash under prefix `0x00` and an inner node's under `0x01`, and a
signature carries only the signing leaf's key and one sibling hash per level:
the 666-byte leaf signature, the 897-byte leaf key and six 32-byte hashes,
1755 bytes against 2780 for the plain scheme. The root key an operational
certificate carries stays 32 bytes. The generator writes `"kes":
"hashed-compact-sum6-fn-dsa-512"` into the genesis `pqCrypto` object, which
every node reads, and generates each pool's KES key, including the `-R`
rotation key, in that scheme; a header signed under the other scheme is
rejected. Without the flag the genesis has no `kes` field and headers are
unchanged. `run.json` records the scheme as `kes_scheme`, and `pqcompare`
reports it with the signature size.

`-A ml-dsa-44` replaces the FN-DSA-512 leaf of either KES scheme with an
ML-DSA-44 leaf (default `fn-dsa-512`), so `-C` keeps its meaning: `-A ml-dsa-44
-C 0` is Sum6KES with a 5364-byte signature and `-A ml-dsa-44 -C 1` is the
hashed compact variant with 3924 bytes (a 2420-byte leaf signature, the
1312-byte leaf key and six 32-byte hashes). The genesis `pqCrypto.kes` value
is `sum6-ml-dsa-44` or `hashed-compact-sum6-ml-dsa-44`, and `run.json` records
`kes_scheme` and `kes_leaf`. It needs `-q 1`.

`-T 1|2` runs Tachys, the CIP-0177 public leader schedule, in place of Praos:
the nodes start with `--consensus tachys` (`-T 1`) or `--consensus
tachys-vrffree` (`-T 2`), `-f` defaults to 1, and every slot has one leader
drawn by stake from a hash of the epoch nonce and the slot, so the network
forges one block per second. `-T 1` keeps the VRF certificate in headers, as
CIP-0177 does, because the epoch nonce evolves from the VRF outputs. `-T 2`
drops it: the header's VRF key, output and proof are empty byte strings (three
bytes), validation requires them empty, and the epoch nonce evolves from a hash
of each block's slot. That is not CIP-0177 and carries no entropy beyond which
slots have blocks and the last block hash of the previous epoch, so a block
producer that skips its blocks, or grinds the hash of the last block of an
epoch, steers the next schedule; a VRF output is what stops a producer
choosing freely among those values. The two Tachys modes have their own
network identity, so nodes of different consensus do not connect. Both work
with `-q 0` and `-q 1`, with rotation (`-K`, `-R`), and `run.json` records
`tachys` as `off`, `vrf` or `vrf-free`. `pqcompare` labels the runs and adds a
row for the bytes of VRF key, output and proof in a header, which is zero for
`-T 2`. `-T` does not support `-l 1`: with a ranking block every slot, the next one always supersedes the block that announced an endorser block before any voter may vote for it, so no endorser block is certified (a trial run forged 109 endorser blocks and emitted no vote). With f = 1 the randomness stabilisation
window is 4k slots, so the default k = 10 fits the 200-slot epoch.

```sh
go run ./pqnet/cmd/pqcompare -summary -json all.json \
  praos-pq=/runs/a/praos-q1,/runs/b/praos-q1,/runs/c/praos-q1 \
  praos-classical=/runs/a/praos-q0,/runs/b/praos-q0,/runs/c/praos-q0
```

averages repeated runs instead: each argument is a scenario, and the report
gives the mean and the range of every headline figure over the scenario's
valid runs. A run is invalid when a node's trace is incomplete, when any node
rejected a rollback for exceeding k (a partition), when nodes waited on an
unregistered peer connection four or more times, when a paced run submitted no
transactions, or, for a rotation run, when a pool did not reload its rotated
credentials, its issue-1 certificate never reached the chain, or a KES
evolution failed. The first table lists every run with the reasons it is
invalid; `-json` writes every run's figures, valid or not.
