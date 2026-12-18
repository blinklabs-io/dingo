# Dingo Grafana Dashboards

Monitoring dashboards for [Dingo](https://github.com/blinklabs-io/dingo), the Go
Cardano node by Blink Labs.

## Dashboards

| Dashboard | File | Description |
|-----------|------|-------------|
| **Node Overview** | `node-overview.json` | At-a-glance header (epoch, slot, tip gap, density, blockfetch, mempool, KES, peers, storage, runtime), block height, epoch progress, forging stats, Mithril bootstrap (restore state, source decisions and fallbacks, sync progress, catch-up pipeline and batch commit time) |
| **Block Production** | `block-production.json` | Forge latency heatmap, block delay CDFs, forge rates, KES lifecycle, KES agent connection and signing, leader schedule, next leader slot, missed leader slots, leader checks and the last schedule computation |
| **Peer Health** | `peer-health.json` | Hot/warm/cold peers, connection types, peer state timeseries, promotions/demotions, network I/O |
| **Mempool** | `mempool.json` | Pending TXs, mempool size, TX lifecycle, CBOR cache, event bus |
| **Resource Usage** | `resources.json` | CPU, memory, GC heatmap, disk I/O, IOPS, PSI pressure, per-store database size and growth, SQL store panels (where an SQL metadata store is open), Badger, file descriptors, live UTxO set (apply rate, set/ledger disagreement counters, rebuilds and resumes), block hash index and rollback truncation, history expiry (cursor, retained history, held and expired blocks) |
| **Leios** | `leios.json` | Voting committee, block lanes (each RB's header arrival, time before the request, fetch and adoption beside each EB's arrival), endorser block lifecycle against the CIP-164 header, vote and diffusion periods, own votes not cast by reason, votes received and rejected, endorser block pipeline and stages, diffusion waits, endorser block forging, RB/EB timing, chainsync deferred headers and resyncs, ledger stage time, RB and EB detail tables |
| **Traces and Logs** | `traces-and-logs.json` | Block adoptions over one second, forged blocks, rollbacks and sync/bootstrap sessions from Tempo, and the Loki log lines of one trace. Needs Tempo and Loki datasources and a dingo exporting OTLP traces (and, for the log panel, logs) |

## Prerequisites

Before you begin, make sure you have:

- **Grafana 12+** (tested on 12.4) — [install
  guide](https://grafana.com/docs/grafana/latest/setup-grafana/installation/)
- **Prometheus** scraping your Dingo node on port `12798` (configured in step 2
  below)
- **Dingo** node with metrics enabled (default port `12798`, bound to loopback)
  — set `metricsBindAddr` to the interface used for remote scraping. Metrics
  requests do not require authentication.
- **[Business Text
  plugin](https://grafana.com/grafana/plugins/marcusolsson-dynamictext-panel/)**
  — required by every dashboard except Traces and Logs for the header panel
- **Grafana HTML sanitization enabled** — keep the default `[panels]`
  `disable_sanitize_html = false`. Business Text runs the dashboards' **After
  content ready** JavaScript independently of this setting, and the header HTML
  does not require the sanitizer bypass.
- **[prometheus-node-exporter](https://github.com/prometheus/node_exporter)** —
  required by the Resource Usage dashboard for host-level CPU, memory, and
  disk metrics, and by the header to recognise a Raspberry Pi host (see
  [Raspberry Pi header logo](#raspberry-pi-header-logo))

## Quick start

### 1. Install the Business Text plugin

Open a terminal on the machine running Grafana and run:

```bash
grafana-cli plugins install marcusolsson-dynamictext-panel
sudo systemctl restart grafana-server
```

If you are running Grafana in Docker or Kubernetes, set the environment variable
instead:

```text
GF_INSTALL_PLUGINS=marcusolsson-dynamictext-panel
```

### 2. Configure Prometheus scrape targets

Prometheus needs to know where to find your Dingo node. Add the following to
your `prometheus.yml` under `scrape_configs`:

```yaml
- job_name: dingo
  scrape_interval: 15s
  static_configs:
    - targets: ['localhost:12798']

# Optional: required for Resource Usage dashboard
- job_name: node
  scrape_interval: 15s
  static_configs:
    - targets: ['localhost:9100']
```

Then reload Prometheus to apply the change:

```bash
sudo systemctl reload prometheus
```

### 3. Import dashboards

There are two ways to get the dashboards into Grafana.

**Option A: Provisioning (recommended)**

Provisioning automatically loads dashboards from files on disk. Grafana will
pick them up on startup or within about 30 seconds if already running.

```bash
sudo cp docs/dashboards/provisioning.yaml /etc/grafana/provisioning/dashboards/dingo.yaml
sudo mkdir -p /var/lib/grafana/dashboards/dingo
sudo cp docs/dashboards/*.json /var/lib/grafana/dashboards/dingo/
sudo chown -R grafana:grafana /var/lib/grafana/dashboards/dingo/
sudo systemctl restart grafana-server
```

After restarting, go to **Dashboards → Browse** in the Grafana UI and search for
"Dingo". All seven dashboards appear in a **Dingo** folder automatically.

**Note:** `allowUiUpdates: true` lets you edit dashboards in the Grafana UI, but
changes will be overwritten on the next provision cycle (every 30 seconds). To
make permanent edits, modify the JSON files directly.

**Option B: Manual import**

1. Open Grafana in your browser
2. Go to **Dashboards → New → Import**
3. Upload each JSON file

Dashboards other than Traces and Logs open on your default Prometheus
datasource — see [Datasource](#datasource) below.

### 4. Alert rules (optional)

The alert rules file is ready to use as-is — no editing required.

To validate it after an edit:

```bash
promtool check rules docs/dashboards/alerts.yaml
cd docs/dashboards && promtool test rules alerts_test.yaml
```

`check rules` only proves the file parses and the PromQL is well-formed.
`test rules` replays synthetic series against the rules and asserts what
fires, which is the only way to catch a rule that is valid but wrong — a
counter pre-materialized at zero makes `rate() == 0` true from process
start, so a liveness rule can alert against a perfectly healthy run.

Copy the file to your Prometheus rules directory:

```bash
sudo cp docs/dashboards/alerts.yaml /etc/prometheus/rules/dingo.yaml
```

Then add it to `prometheus.yml`:

```yaml
rule_files:
  - /etc/prometheus/rules/dingo.yaml
```

Reload Prometheus:

```bash
sudo systemctl reload prometheus
```

## Datasource

All dashboards except Traces and Logs select their Prometheus datasource through
the `$datasource` variable. It starts on whichever Prometheus datasource is
marked default under **Connections → Data sources**; with more than one, pick
another from the **Prometheus** dropdown. Links between the dashboards keep the
selection.

## Template variables

All dashboards except Traces and Logs include these template variables:

| Variable | Query | Purpose |
|----------|-------|---------|
| `$datasource` | Prometheus datasources | Selects the Prometheus datasource every panel and variable queries. |
| `$network` | `label_values(dingo_build_info, network)` | Selects the Cardano network (`preview`, `preprod`, `mainnet`). |
| `$instance` | `label_values(dingo_build_info{network="$network"}, instance)` | Selects specific dingo instance(s). Multi-select with "All" default. |

`dingo_build_info` is a metric only dingo exposes (includes `network`,
`version`, `commit` labels). This ensures dropdowns show only dingo targets,
never Haskell cardano-node.

All panel queries use `{network="$network", instance=~"$instance"}` as their
selector.

The **Resource Usage** dashboard adds a third variable:

| Variable | Query | Purpose |
|----------|-------|---------|
| `$node_instance` | `label_values(node_uname_info, instance)` | Selects the node_exporter target for host-level metrics (CPU, memory, disk, network). node_exporter runs on a different port (default `9100`) from the dingo metrics port, so it needs its own instance dropdown. |

Set `$node_instance` to the hostname/port reported by your node_exporter scrape
target (typically `localhost:9100` or the host IP).

## Navigation

Each dashboard except Traces and Logs has a **Dingo** menu in the top bar. It
lists every loaded dashboard tagged `dingo`, including Traces and Logs and,
when they are installed, the dingo-operator and Bursa KES agent dashboards.
The menu keeps the selected time range and template variables; a variable
carries over only to a dashboard that defines one with the same name, such as
`$datasource`. Grafana lists the menu by title, so each title starts with a
number that orders the suite: the Dingo node dashboards 01 to 07, the
dingo-operator dashboards 08 to 10 and the Bursa KES agent dashboard 11.

## Raspberry Pi header logo

The header shows a Raspberry Pi variant of the Dingo logo when the selected
node runs on a Raspberry Pi. It reads `node_uname_info` from node_exporter and
matches a kernel `release` containing `raspi` (Ubuntu) or `rpi` (Raspberry Pi
OS).

The match is tied to the selected `$instance` by host: the port is stripped
from the `instance` label of `node_uname_info` and of `dingo_build_info`, and
the two must be equal. Scrape Dingo and node_exporter under the same host name
(for example `localhost:12798` and `localhost:9100`). Without node_exporter,
with a different host name, or on a kernel named otherwise, the header keeps
the standard logo.

## Header peer tiles

The `duplex` tile shows duplex connections out of all connections, with
the outbound (`out`, we dialed) and inbound (`in`, they dialed) counts below.
Its colour depends on the node's role, read from
`cardano_node_metrics_forging_enabled`:

| Role | Green | Orange | Red |
|------|-------|--------|-----|
| Block producer | 2 or more duplex connections | 1 | 0 |
| Relay | 15 or more connections | 5 to 14 | under 5 |

A block producer is judged on duplex connections, not on `in`: its relays
pull blocks over a duplex connection whichever side dialed it, so a
producer that dials every relay and accepts no connections is green with 0 in.
When the duplex count is not available, a block producer's tile stays
uncoloured.

Hovering the tile shows the rule in use and the current counts. The tiles to
its right follow peer selection from `known` through `cold` and `warm` to
`hot`, with established peers under `hot`.

## Dormant metrics

Some metrics only emit when their feature is active. Panels display "No data"
until activated:

| Metric | Activates when |
|--------|---------------|
| `cardano_node_metrics_blockNum_int`, `cardano_node_metrics_slotNum_int`, `cardano_node_metrics_epoch_int`, `cardano_node_metrics_slotInEpoch_int`, `cardano_node_metrics_density_real` | The ledger has loaded its tip at startup; absent rather than 0 before then, so `deriv()` and `rate()` over a restart do not see a drop to 0. The `DingoBlockStall` and `DingoSlotDrift` alerts read these series, so neither fires before the tip loads |
| `cardano_node_metrics_Forge_node_is_leader_int` | Forging is enabled |
| `cardano_node_metrics_Forge_adopted_int` | Block is forged and adopted |
| `dingo_metrics_blockForgingLatency_seconds_bucket` | Block is forged |
| `cardano_node_metrics_remainingKESPeriods_int` | KES key is configured |
| `dingo_forge_tip_gap_slots` | Forging is enabled |
| `dingo_forge_opcert_counter_loaded` | Block producer credentials are loaded |
| `dingo_forge_opcert_counter_onchain` | Block producer credentials are loaded; `NaN` until the ledger has applied a block carrying one of the pool's operational certificates. For a numeric value, the next certificate to issue carries this value plus one; when `NaN`, wait for a numeric on-chain value before calculating the next counter |
| `dingo_forge_slots_per_kes_period` | Block producer credentials are loaded |
| `dingo_forge_credentials_valid` | Block producer credentials are loaded; 0 when they could not sign at the current slot |
| `dingo_forge_missed_leader_slots_total` | Forging is enabled; increments for each slot confirmed by leader selection without an adopted block of the node's own; excludes KES and tip safety refusals before leader selection |
| `dingo_leader_scheduled_slots_elapsed_total` | Forging is enabled; increments for each scheduled leader slot the slot clock reaches, whether or not a block was forged (including slots skipped while syncing or at a stale tip). Slots before startup are not counted |
| `dingo_leader_schedule_epoch`, `dingo_leader_schedule_leader_slots` | Forging is enabled; the current epoch and its scheduled leader slots, set when a schedule is computed or loaded from the store. 0 until the first schedule is known; they hold the previous epoch's values until the current epoch's schedule is cached |
| `dingo_leader_next_slot` | Forging is enabled; absolute slot of the next scheduled leader slot, 0 when the cached schedules hold none |
| `dingo_forge_slot_battle_outcomes_total` | Forging is enabled; `result="won"` or `"lost"` when a slot battle settles, a security parameter of blocks after it was detected, for the pool that forged the block |
| `dingo_forge_remote_kes_signer_not_ready_total` | Forging is enabled; increments when the remote KES signer cannot be prepared ahead of a scheduled leader slot |
| `dingo_database_size_bytes` | Database stores are initialized; one series per `store`: `blob`, `metadata`, `utxoset`, `utxoset_checkpoint`, and `immutable` (the ImmutableDB files on local disk, 0 without them; absent on an IndexerDB, which has no ImmutableDB). The `utxoset` figure is Badger's LSM plus value-log size. The header's `chain` cell sums `blob` and `immutable`, `checkpoint` shows `utxoset_checkpoint`, and `ledger` sums the rest |
| `dingo_history_expiry_cursor_slot`, `dingo_history_expiry_blocks_expired_total`, `dingo_history_expiry_held_blocks` | History expiry is enabled. The slot the expiry scan has passed (every earlier block is expired or held), blocks expired since start, and blocks held back by a payload in use; absent when history expiry is off |
| `database_blob_*` | Badger blob store is active |
| `dingo_metrics_leios_*` other than `dingo_metrics_leios_eb_wait_*` | Leios is active: the network is Musashi, `runMode` is `leios`, or the node starts in the Dijkstra era. The `eb_wait` series exist on every node and stay at zero without Leios. The header's `vote key` signal is hidden without the `votes_not_emitted` series |
| `dingo_metrics_leios_forge_eb_*`, `dingo_forge_eb_*` | The node runs as a block producer. They exist at zero on every block producer, with or without Leios, and are absent on relays |
| `dingo_blockfetch_recent_block_slot`, `dingo_blockfetch_recent_block_kind`, `dingo_blockfetch_block_delay_seconds` | Blockfetch has delivered a block. `block_kind` is 0 for a block that neither announces nor certifies an endorser block, so it stays 0 without Leios. The Leios block lanes and endorser block lifecycle panels need `block_slot`; on a build without it they show "No per-block data" |
| `dingo_leios_recent_eb_*`, `dingo_leios_eb_arrival_delay_seconds` | Leios is active and an endorser block arrived at the tip; backfilled endorser blocks more than 5 minutes after their slot are not recorded |
| `dingo_chainsync_recent_header_*`, `dingo_chainsync_header_arrival_delay_seconds` | The node is at tip and a verified chainsync header arrived; the header-arrival ticks and the L_hdr counts on the Leios panels need them |
| `dingo_ledger_recent_adoption_*`, `dingo_ledger_block_adoption_delay_seconds` | The ledger adopted a block outside trusted replay |
| `dingo_chainsync_deferred_headers_total`, `dingo_chainsync_deferred_header_connections`, `dingo_chainsync_resyncs_total` | Always registered; the counters stay at zero until a header is parked or a resync is handled |
| `dingo_mempool_capacity_bytes` | The mempool is initialized |
| `dingo_utxo_set_*` | The live UTxO set is open, which every running node does. `missing_inputs_total` and `duplicate_outputs_total` stay at 0 while the set and the ledger agree; `checkpoints_skipped_total` counts checkpoints not written for lack of disk space. The header cell `utxo set` and the `DingoUtxoSetMissingInputs`, `DingoUtxoSetDuplicateOutputs` and `DingoUtxoSetCheckpointSkipped` alerts read them |
| `dingo_database_sql_*` | An SQL metadata store is open. An indexer database, which an API-mode node opens and so does a node with the datum index storage feature enabled, registers them with the `indexer_` name prefix and `role="indexer"`; releases before the ledger moved into the live UTxO set exposed them unprefixed. The SQL panels read both names and show n/a without them, and the header's `sql write` signal reads both and is hidden without them; the `DingoWritePoolContention` and `DingoWALBytesHigh` alerts read both names and do not fire without them |
| `dingo_mithril_snapshot_restore_state`, `dingo_mithril_source_decisions_total`, `dingo_mithril_fallbacks_total` | Always registered; the state is 0 (idle), 1 (restoring), 2 (stuck) or 3 (waiting on the Mithril source) |
| `dingo_mithril_chunks_downloaded_total`, `dingo_mithril_chunks_applied_total`, `dingo_mithril_window_chunks`, `dingo_mithril_stale_restarts_total` | Node-managed Mithril catch-up is configured (`mithril.enabled`): they are registered when the node builds its Mithril source, before any catch-up runs, and stay at 0 until a catch-up feed runs. A `dingo mithril sync` run serves the same series on its own metrics listener |
| `dingo_mithril_sync_*` | A `dingo mithril sync` run is serving its own metrics on the metrics port, labelled with the network it syncs. A node does not expose them |
| `dingo_kes_agent_*` | The node signs through a KES agent. The Block Production KES Agent panels read n/a otherwise |
| `dingo_metrics_leader_*` | Forging is enabled; the slot check counters move once the current epoch's schedule is cached, and the `last_*` gauges and duration histograms once a schedule is computed. On a node forging for more than one pool, these and the other series each pool's forger, leader election and KES agent client register carry a `pool_id` label, which the Block Production legends show; node-wide series such as `dingo_forge_credential_reloads_total` carry none |
| `dingo_database_block_hash_index_hits_total`, `dingo_database_block_hash_index_misses_total` | Database stores are initialized |
| `dingo_database_truncate_after_slot_duration_seconds` | Registered with the database; a `result` series appears after the first rollback sweep |
| `dingo_ledger_attip_recovery_prune_floor_clamped_total` | Always registered; counts at-tip recovery rewinds clamped to the ledger tip because the live UTxO set cannot roll back past its journal |

## File listing

```text
docs/dashboards/
  node-overview.json       Node Overview dashboard
  block-production.json    Block Production dashboard
  peer-health.json         Peer Health dashboard
  mempool.json             Mempool dashboard
  resources.json           Resource Usage dashboard
  leios.json               Leios dashboard
  traces-and-logs.json     Traces and Logs dashboard (Tempo and Loki)
  provisioning.yaml        Grafana provisioning config
  prometheus.yaml          Prometheus scrape config snippet
  alerts.yaml              Prometheus alert rules
  alerts_test.yaml         promtool test cases for alerts.yaml
  README.md                This file
```

## Troubleshooting

**Business Text plugin not found / panels show "Panel plugin not found:
marcusolsson-dynamictext-panel"** Install the plugin (step 1 above) and restart
Grafana. If running in a managed environment, add
`marcusolsson-dynamictext-panel` to your `GF_INSTALL_PLUGINS` list.

**Business Text header is visible but does not update** Re-import the dashboard
JSON so the panel includes its **After content ready** JavaScript. If the
dashboard is provisioned from files, replace the JSON in the provisioning
directory instead: a UI re-import does not change the provisioned source, and
the next provisioning update restores the old header. Do not set
`disable_sanitize_html = true` to troubleshoot this: the setting does not
enable that JavaScript. It disables HTML sanitization for the entire Grafana
instance, allowing dashboard content to inject scripts into viewers' browsers.

**Panels show "No data"** Check that Prometheus is scraping your Dingo node:
open Prometheus in the browser, go to **Status → Targets**, and confirm the
`dingo` job is up. Also verify the `$network` and `$instance` template variables
at the top of the dashboard are set to the correct values.

**Panels query the wrong Prometheus** With more than one Prometheus
datasource, the dashboards start on the one marked default. Pick the right one
from the **Prometheus** dropdown at the top of the dashboard, or mark it default
under **Connections → Data sources**.

**Dashboards not appearing after provisioning** Confirm
`/etc/grafana/provisioning/dashboards/dingo.yaml` references the correct path.
Grafana auto-reloads provisioned dashboards every 30 seconds; if it hasn't
appeared after a minute, check the Grafana log (`journalctl -u grafana-server`)
for errors.
