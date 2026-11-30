// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied. See the License for the specific language governing
// permissions and limitations under the License.

package mcp

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/blinklabs-io/dingo/ledger"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const dbsyncCheatsheetContent = `# Cardano db-sync to Dingo SQLite Schema Cheatsheet

These examples target Dingo's SQLite metadata schema, not cardano-db-sync's
PostgreSQL schema. SQLite WAL stores metadata; the configured blob provider
stores block/output CBOR. Core/API storage mode controls metadata coverage and
is independent of the metadata provider. Mithril core bootstrap does not
backfill all historical transaction metadata. Pruning also limits history.

## 1. Conceptual mappings

| Concept | cardano-db-sync | Dingo SQLite |
| :--- | :--- | :--- |
| Transactions | tx | "transaction": id, hash (every known transaction); applied_transaction: tx_id, block_id (block_identity.id; block_identity.hash is the block hash), slot, block_index, fee (applied transactions) |
| Outputs | tx_out, tx_in | utxo: tx_id (producer row id), output_idx, amount, deleted_slot, spent_at_tx_id |
| Stake accounts | stake_address and delegation/reward tables | account: staking_key, credential_tag, pool, drep, reward, active |
| Datums | datum | datum: hash, raw_datum (52-byte block offset of the CBOR, not the CBOR) |
| Native assets | multi_asset and output/mint relations | asset_identity: id, policy_id, name; asset_holding: utxo_id, asset_id, amount (output holdings) |
| Governance | gov_action_proposal, voting_procedure | governance_proposal, governance_vote, drep, committee_member |

## 2. Executable Dingo SQLite examples

Each example is a bounded read of retained data. An empty result can mean the
relevant history was not indexed or has been pruned.

### Recent retained transactions

~~~sql
SELECT hex(t.hash) AS tx_hash, hex(b.hash) AS block_hash,
       a.slot, a.block_index, a.fee AS fee_lovelace
FROM applied_transaction a
JOIN "transaction" t ON t.id = a.tx_id
LEFT JOIN block_identity b ON b.id = a.block_id
ORDER BY a.tx_id DESC
LIMIT 20;
~~~

"transaction" holds only the row id and hash of every transaction Dingo
knows, including a producer named only by an imported output;
applied_transaction holds the rows of transactions applied to the chain and
has no size or deposit column. Transaction hash and block hash are different
identities. utxo.tx_id is the row id of the producing transaction, the
collateral return included, and utxo.spent_at_tx_id the row id of the
spender; both refer to "transaction".id. To relate outputs to a transaction,
filter on utxo.tx_id; the unique (tx_id, output_idx) index leads with it.

### Unspent outputs

~~~sql
SELECT hex(t.hash) AS tx_hash, u.output_idx, u.amount AS lovelace,
       hex(pc.hash) AS payment_credential, u.payment_script,
       hex(sc.hash) AS stake_credential, u.credential_tag,
       hex(d.hash) AS datum_hash
FROM utxo u
JOIN "transaction" t ON t.id = u.tx_id
LEFT JOIN credential pc ON pc.id = u.payment_key_id
LEFT JOIN credential sc ON sc.id = u.staking_key_id
LEFT JOIN datum d ON d.id = u.datum_id
WHERE u.deleted_slot = 0
LIMIT 20;
~~~

Retained spent rows also exist: deleted_slot = 0 selects unspent outputs.
There is no utxo.address text column. utxo names its payment and stake
credentials by id in credential (payment_key_id, staking_key_id; the hash is
credential.hash) and its datum by id in datum (datum_id). A payment credential
filter deliberately searches across address forms sharing a credential; payment_script distinguishes key
from script payment credentials. For a complete Bech32 address, use get_utxos
with address_or_credential so Dingo verifies exact address bytes from output
CBOR. Matching payment/stake hashes alone does not establish full address identity.

### Registered stake accounts

~~~sql
SELECT hex(staking_key) AS stake_credential, credential_tag,
       hex(pool) AS pool_key_hash, hex(drep) AS drep_credential,
       drep_type, reward AS reward_lovelace, active
FROM account
WHERE active = 1
ORDER BY id DESC
LIMIT 20;
~~~

Stake identity is (credential_tag, staking_key): tag 0 is a key hash and tag 1
a script hash. Include both when filtering an account. pool and drep are binary
credentials, not numeric foreign-key IDs. Interpret drep with drep_type, which
also represents special delegation choices. active records account registration;
it is not a DRep voting-eligibility flag.

For get_account, a stake reward address (stake1... or stake_test1...) carries
its credential type. A raw 28-byte hexadecimal credential hash does not: pass
credential_type as "key" or "script" with a hexadecimal hash. Do not infer the
type from the hash bytes.

### Stored datums

~~~sql
SELECT hex(hash) AS datum_hash, hex(raw_datum) AS datum_offset_hex
FROM datum
WHERE LENGTH(raw_datum) > 0
ORDER BY id DESC
LIMIT 5;
~~~

raw_datum holds a 52-byte offset (magic "DOFF", then block slot, block hash,
byte offset and byte length) of the datum's CBOR in the block that carried it,
not the CBOR itself. The same holds for script.content,
applied_transaction.metadata, transaction_metadata_label.cbor_value,
pparam_update.cbor and the Midnight datum columns. A payload whose block
expired reads as a "DEXP" marker or fails with a history-expired error. SQL
cannot read the block: use resolve_datum_or_script with the datum or script
hash for the bytes and decoded content. An empty raw_datum marks a hash that an
output names and no transaction has revealed yet. Core storage mode does not
populate the API-mode datum, script, or redeemer detail indexes. Empty results from those
tables in core mode do not mean the chain has no such data. API mode indexes
details for transactions it processes, subject to available and retained
history; an existing core-mode database cannot be switched to API mode in
place. Use a separate API-mode database when those indexes are required.

## 3. Query guidance

- Transaction, block and datum hashes are 32-byte BLOBs; payment/stake credentials,
  pool key hashes and asset policy IDs are 28-byte BLOBs. Asset names are bytes.
- Display BLOBs with hex(...). Filter a BLOB using an SQLite X'...' literal with
  the complete hexadecimal bytes, not a quoted Bech32 identifier or hex string.
- Lovelace and asset quantities can be stored as decimal TEXT to preserve range.
  Do not cast to floating point for exact balances or assume SQLite integer SUM
  can represent every aggregate.
- Inspect dingo://schema/tables and dingo://schema/table/<table>, or use
  sqlite_table_schema, for the connected database's columns and DDL.
- Use sqlite_explain to check query plans. LIMIT bounds returned rows, not the
  total work needed for a scan or sort.
`

func sqliteTablesCatalog(ctx context.Context, db *sql.DB) (string, error) {
	const heading = "# Dingo SQLite Database Tables Catalog\n\n"
	if db == nil {
		return heading + "SQLite database is unavailable; live schema cannot be inspected.\n", nil
	}
	rows, err := db.QueryContext(ctx, `
SELECT m.name, p.name, p.type
FROM sqlite_master AS m
JOIN pragma_table_info(m.name) AS p
WHERE m.type = 'table' AND m.name NOT LIKE 'sqlite_%'
ORDER BY m.name, p.cid`)
	if err != nil {
		return "", fmt.Errorf("read SQLite table catalog: %w", err)
	}
	defer rows.Close()
	descriptions := map[string]string{
		"transaction":         "Retained transaction metadata",
		"utxo":                "Retained outputs; deleted_slot = 0 selects unspent outputs",
		"account":             "Stake accounts identified by credential_tag and staking_key",
		"asset_identity":      "Distinct native assets by policy_id and name",
		"asset_holding":       "Native asset quantity per utxo_id and asset_id",
		"datum":               "Datum hashes and the block offset of each datum CBOR",
		"block_nonce":         "Block hashes and nonces by slot",
		"drep":                "DRep registration state",
		"committee_member":    "Committee cold credentials and membership terms",
		"governance_proposal": "Governance actions identified by tx_hash and action_index",
		"governance_vote":     "Votes linked to governance_proposal by proposal_id",
		"node_settings":       "Storage mode and network settings",
	}
	var data [][]string
	for rows.Next() {
		var table, column, columnType string
		if err := rows.Scan(&table, &column, &columnType); err != nil {
			return "", err
		}
		data = append(data, []string{table, descriptions[table], column, columnType})
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	return heading + "Columns and declared types are read from the connected SQLite database. " +
		"Read dingo://schema/table/<table> for DDL, keys and constraints.\n\n" +
		FormatMarkdownTable(
			[]string{"Table", "Description", "Column", "Declared type"},
			data,
		), nil
}

const docsIdentityContent = `# How Dingo Identifies Itself and Its Blocks

This document explains how **Dingo** (a pure-Go Cardano node implementation by Blink Labs) identifies itself across the Cardano network, on-chain, and in node telemetry.

---

## 1. On-Chain Block Identification (Protocol Minor Version 69)

When Dingo is configured as an active Block Producer (` + "`--block-producer`" + `), every block it forges contains a distinct protocol version fingerprint in its header:

- **Protocol Major Version**: Matches the active ledger era (e.g., ` + "`9`" + ` or ` + "`10`" + ` in Conway). This guarantees ledger consensus and hard fork compatibility with the entire network.
- **Protocol Minor Version**: Defaults to **` + "`69`" + `** (` + "`BlockHeaderProtocolMinor = 69`" + ` in ` + "`internal/version/version.go`" + `).

### Why Minor Version 69?
Cardano's ledger rules use ` + "`ProtocolMajorVersion`" + ` to govern era transitions and hard forks. The ` + "`ProtocolMinorVersion`" + ` in the block header is an informational field that block-producing implementations use to signal software identity without altering consensus rules or causing network forks.

Whenever a block is inspected on-chain:
- Header: ` + "`{ \"proto_major\": 9, \"proto_minor\": 69 }`" + `
- A scheme-0 block with ` + "`(proto_minor & 255) == 69`" + ` self-reports **Dingo**. With CIP-0203 enabled, the upper payload bits encode the compiled release version; see docs/cip-0203.md.

---

## 2. Operational Certificates & Block Minting

When forging blocks, Dingo utilizes standard Cardano operational certificates:
- **Pool Cold Key**: Identifies the stake pool that won the slot lottery (` + "`PoolKeyHash`" + `).
- **Operational Certificate (` + "`OpCert`" + `)**: Binds the pool cold key to the current hot KES verification key and records the operational certificate sequence number (` + "`OpCertSequenceNumber`" + `).
- **VRF Key & Leader Proof**: Validates that the pool was elected leader for the exact slot under Praos consensus.

Dingo keeps each pool's latest operational certificate counter in the ledger state (the LedgerDB), where block validation checks it.

---

## 3. Durable Forge Fence (Double-Signing Prevention)

To prevent forging two blocks in the same slot across process crashes, restarts, or node migrations, Dingo implements a durable **Forge Fence**:
- The forge fence is block-store chain state under the key ` + "`chainstate/forge_fence:<pool_id>`" + `, written and synced before a header is signed. No SQL table holds it, and no MCP tool reads it.
- Format: JSON record storing the format version, the pool id and the last forged slot.
- A Dingo block producer will strictly refuse to start or forge if the current slot is less than or equal to the persisted fence.

---

## 4. Peer-to-Peer Network Identity

During Ouroboros network protocol handshakes:
- **Node User Agent**: Handshake identification strings use ` + "`dingo:<version> (<commit>)`" + `.
- **Node Version**: Displayed via ` + "`dingo version`" + ` or ` + "`version.GetVersionString()`" + `.

---

## 5. Telemetry & Metrics

Dingo exports Prometheus metrics with the ` + "`dingo_`" + ` prefix:
- ` + "`dingo_forge_blocks_forged_total`" + `: Total blocks successfully minted.
- ` + "`dingo_forge_slots_elected_total`" + `: Slots won in leader election.
- ` + "`dingo_ledger_leader_threshold_rejections_total`" + `: Headers rejected by finite E34 leader eligibility.
`

const docsFAQContent = `# Dingo Frequently Asked Questions (FAQ)

### Q1: What is Dingo?
**Dingo** is an independent, pure-Go modular implementation of the Cardano blockchain node developed by Blink Labs. It provides high performance, memory efficiency, and native queryability without requiring Haskell dependencies.

### Q2: How does Dingo identify blocks it forged on Cardano?
By default, Dingo sets the block header **Protocol Minor Version to ` + "`69`" + `** (` + "`BlockHeaderProtocolMinor = 69`" + `). While the major version indicates the protocol era (e.g. Conway 9 or 10), the minor version 69 identifies Dingo block producers on-chain. With CIP-0203 enabled, scheme 0 and the low byte (` + "`(proto_minor & 255) == 69`" + `) still identify Dingo, while the upper bits carry the release version.

### Q3: How does Dingo prevent slot double-signing?
Dingo records a durable **Forge Fence** in its block store (chain state ` + "`forge_fence:<pool_id>`" + `). It records the highest slot signed and fences against double-signing even across process restarts.

### Q4: What storage modes does Dingo support?
- **Core Mode (` + "`--storage-mode core`" + `)**: Keeps blocks in the block store (Badger by default) and the ImmutableDB, and the UTxO set and the rest of the ledger state in the LedgerDB. It opens no SQL store.
- **API Mode (` + "`--storage-mode api`" + `)**: Adds an IndexerDB (SQLite, PostgreSQL or MySQL) holding the indexes the APIs read.

### Q5: Can Dingo bootstrap quickly without full historical sync?
Yes! Dingo supports fast bootstrapping from **Mithril** certified snapshots. It verifies Mithril cryptographic multi-signatures, reconstructs the active UTxO set and stake distributions, and begins following the tip in minutes rather than days.

### Q6: How does the Dingo MCP server help AI agents?
Dingo provides a native Model Context Protocol (MCP) server over HTTP/SSE. AI assistants can:
- Check sync tip and peer status (` + "`get_cardano_tip`" + `)
- Retrieve node architecture & FAQs (` + "`get_node_info`" + `)
- Query pool delegation, performance, and rewards (` + "`get_pool_performance`" + `)
- Inspect Conway Voltaire governance state (` + "`get_governance_state`" + `)
- Resolve UTxOs and accounts (` + "`get_utxos`" + `, ` + "`get_account`" + `)
- Run safe, read-only SQL queries against the IndexerDB on a node that has one (` + "`sqlite_query`" + `, ` + "`sqlite_explain`" + `)
- Learn table structures and guides via passive resources (` + "`dingo://docs/identity`" + `, ` + "`dingo://docs/faq`" + `, ` + "`dingo://schema/tables`" + `, ` + "`dingo://dbsync/cheatsheet`" + `)

### Q7: Where can I find more documentation?
Read MCP resources:
- ` + "`dingo://docs/identity`" + `: How Dingo identifies itself and its blocks.
- ` + "`dingo://docs/faq`" + `: General FAQ.
- ` + "`dingo://docs/architecture`" + `: Internal components and storage subsystems.
- ` + "`dingo://dbsync/cheatsheet`" + `: Schema differences between cardano-db-sync and Dingo.
- ` + "`dingo://schema/tables`" + `: Database table definitions.
`

const docsArchitectureContent = `# Dingo Node Architecture

Dingo is a modular, high-performance Cardano node written in Go.

## Component Breakdown

1. **Ouroboros Protocol Engine**:
   - Implements Ouroboros Praos consensus and mini-protocols (Handshake, ChainSync, BlockFetch, TxSubmission, KeepAlive).
   - Manages inbound and outbound peer connections with dynamic peer governance.

2. **Ledger & Validation**:
   - Era-aware ledger supporting Byron, Shelley, Allegra, Mary, Alonzo, Babbage, and Conway.
   - Plutus Core V1/V2/V3 script evaluation engine for smart contracts.
   - Stake reward calculations, epoch boundaries, and Voltaire governance tallying.

3. **Block Forging & Leader Election**:
   - VRF-based slot lottery evaluation under Praos rules.
   - Key Evolving Signatures (KES) and Operational Certificates (OpCert).
   - Stamps identifier 69 on forged blocks, optionally including the CIP-0203 release-version payload.
   - Durable Forge Fence in the block store to prevent double-signing.

4. **Storage Subsystem**:
   - **Core Mode**: The block store (Badger by default) and the ImmutableDB for blocks, and the LedgerDB for the UTxO set and the rest of the ledger state; no SQL store.
   - **API Mode**: Core mode plus an IndexerDB (SQLite, PostgreSQL or MySQL) for the API indexes.
   - **Mithril Bootstrap**: Certified snapshot downloading and rapid ledger state reconstruction.

5. **Model Context Protocol (MCP)**:
   - Embedded JSON-RPC MCP server over HTTP/SSE.
   - Exposes tools, resources, and documentation for autonomous AI agents and operator interfaces.
`

// tableEnumerationTimeout is the minimum bound on the one-time construction
// query that lists tables for per-table schema resources.
const tableEnumerationTimeout = 30 * time.Second

// RegisterResources registers passive MCP resources for schema exploration and db-sync guidance.
// Registration problems are logged through slog.Default.
func RegisterResources(
	server *mcp.Server,
	db *sql.DB,
	ls *ledger.LedgerState,
	network string,
	timeouts ...time.Duration,
) {
	var queryTimeout time.Duration
	if len(timeouts) > 0 {
		queryTimeout = timeouts[0]
	}
	registerResources(
		context.Background(),
		server,
		db,
		ls,
		network,
		queryTimeout,
		tableEnumerationTimeout,
		slog.Default(),
	)
}

func registerResources(
	ctx context.Context,
	server *mcp.Server,
	db *sql.DB,
	ls *ledger.LedgerState,
	network string,
	queryTimeout time.Duration,
	enumerationFloor time.Duration,
	logger *slog.Logger,
) {
	if queryTimeout <= 0 {
		queryTimeout = defaultQueryTimeout
	}
	// Resource: dingo://docs/identity
	server.AddResource(&mcp.Resource{
		URI:         "dingo://docs/identity",
		Name:        "Dingo Node & Block Identification Guide",
		Description: "Detailed explanation of how Dingo identifies itself to peers, on-chain via block header minor version 69, and in telemetry",
		MIMEType:    "text/markdown",
	}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "text/markdown",
					Text:     docsIdentityContent,
				},
			},
		}, nil
	})

	// Resource: dingo://docs/faq
	server.AddResource(&mcp.Resource{
		URI:         "dingo://docs/faq",
		Name:        "Dingo Frequently Asked Questions (FAQ)",
		Description: "Comprehensive FAQ about Dingo architecture, storage modes, Mithril fast-sync, block production, and MCP usage",
		MIMEType:    "text/markdown",
	}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "text/markdown",
					Text:     docsFAQContent,
				},
			},
		}, nil
	})

	// Resource: dingo://docs/architecture
	server.AddResource(&mcp.Resource{
		URI:         "dingo://docs/architecture",
		Name:        "Dingo Node Architecture",
		Description: "Detailed overview of Dingo's consensus engine, ledger, storage subsystems, and block builder",
		MIMEType:    "text/markdown",
	}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "text/markdown",
					Text:     docsArchitectureContent,
				},
			},
		}, nil
	})

	// Resource: dingo://dbsync/cheatsheet
	server.AddResource(&mcp.Resource{
		URI:         "dingo://dbsync/cheatsheet",
		Name:        "Cardano db-sync to Dingo SQLite Cheatsheet",
		Description: "Conceptual guide and schema mapping for querying Dingo SQLite using cardano-db-sync mental models",
		MIMEType:    "text/markdown",
	}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "text/markdown",
					Text:     dbsyncCheatsheetContent,
				},
			},
		}, nil
	})

	// Resource: dingo://schema/tables
	server.AddResource(&mcp.Resource{
		URI:         "dingo://schema/tables",
		Name:        "Dingo SQLite Tables Catalog",
		Description: "Overview of all tables in Dingo's metadata SQLite store with descriptions and primary columns",
		MIMEType:    "text/markdown",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		ctx, cancel := context.WithTimeout(ctx, queryTimeout)
		defer cancel()
		content, err := sqliteTablesCatalog(ctx, db)
		if err != nil {
			return nil, err
		}
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "text/markdown",
					Text:     content,
				},
			},
		}, nil
	})

	// Resource: dingo://node/status
	server.AddResource(&mcp.Resource{
		URI:         "dingo://node/status",
		Name:        "Dingo Node & Chain Status",
		Description: "Current passive status of the Dingo node, configured network, and synchronization tip",
		MIMEType:    "text/markdown",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		ctx, cancel := context.WithTimeout(ctx, queryTimeout)
		defer cancel()
		var slot uint64
		var hashHex string
		var blockHeight uint64
		syncStatus := "unknown"

		if ls != nil {
			tip := ls.Tip()
			slot = tip.Point.Slot
			hashHex = hex.EncodeToString(tip.Point.Hash)
			blockHeight = tip.BlockNumber
			if head, err := ls.CurrentSlot(); err == nil {
				syncStatus = "in sync"
				if head > slot && head-slot > 100 {
					syncStatus = fmt.Sprintf(
						"syncing (%d slots behind)",
						head-slot,
					)
				}
			}
		} else if db != nil {
			var rawHash []byte
			err := db.QueryRowContext(ctx, `SELECT a.slot, b.hash FROM applied_transaction a LEFT JOIN block_identity b ON b.id = a.block_id ORDER BY a.slot DESC LIMIT 1`).Scan(&slot, &rawHash)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return nil, fmt.Errorf("read database tip: %w", err)
			}
			hashHex = hex.EncodeToString(rawHash)
		}

		statusMarkdown := fmt.Sprintf("# Dingo Node Status\n\n"+
			"- **Network**: `%s`\n"+
			"- **Tip Slot**: `%d`\n"+
			"- **Block Height**: `%d`\n"+
			"- **Block Hash**: `%s`\n"+
			"- **Sync Status**: `%s`\n",
			network, slot, blockHeight, hashHex, syncStatus)

		indexStatus, err := sqliteMaintenanceStatus(ctx, db)
		if err != nil {
			return nil, err
		}
		statusMarkdown += indexStatus

		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "text/markdown",
					Text:     statusMarkdown,
				},
			},
		}, nil
	})

	// Register dynamic resource for tables if db is available
	if db != nil {
		// Enumeration runs once at construction, so a short per-request
		// timeout must not bound it: a slow database would otherwise leave
		// the server permanently without per-table resources. A longer
		// configured query timeout still applies.
		ctx, cancel := context.WithTimeout(
			ctx,
			max(queryTimeout, enumerationFloor),
		)
		defer cancel()
		rows, err := db.QueryContext(ctx,
			"SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'",
		)
		if err != nil {
			logger.Warn(
				"MCP table schema resources not registered",
				"error", err,
			)
		} else {
			defer rows.Close()
			for rows.Next() {
				var tbl string
				if err := rows.Scan(&tbl); err == nil {
					tableName := tbl
					server.AddResource(&mcp.Resource{
						URI:         "dingo://schema/table/" + tableName,
						Name:        "Schema: " + tableName,
						Description: "SQLite schema and column definitions for " + tableName,
						MIMEType:    "text/markdown",
					}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
						ctx, cancel := context.WithTimeout(ctx, queryTimeout)
						defer cancel()
						var sqlDDL sql.NullString
						if err := db.QueryRowContext(ctx, "SELECT sql FROM sqlite_master WHERE name = ?", tableName).Scan(&sqlDDL); err != nil {
							return nil, fmt.Errorf("read table DDL: %w", err)
						}

						infoRows, qErr := db.QueryContext(
							ctx,
							"SELECT * FROM pragma_table_info(?)", tableName,
						)
						var cols []string
						var tableData [][]string
						if qErr != nil {
							return nil, fmt.Errorf(
								"read table columns: %w",
								qErr,
							)
						}
						if infoRows != nil {
							defer infoRows.Close()
							cols, qErr = infoRows.Columns()
							if qErr != nil {
								return nil, qErr
							}
							valPtrs := make([]any, len(cols))
							vals := make([]any, len(cols))
							for i := range vals {
								valPtrs[i] = &vals[i]
							}
							for infoRows.Next() {
								if err := infoRows.Scan(valPtrs...); err != nil {
									return nil, err
								} else {
									row := make([]string, len(cols))
									for i, v := range vals {
										row[i] = cellText(v)
									}
									tableData = append(tableData, row)
								}
							}
							if err := infoRows.Err(); err != nil {
								return nil, err
							}
						}

						content := fmt.Sprintf(
							"# Table Schema: `%s`\n\n```sql\n%s\n```\n\n### Columns\n\n%s",
							tableName,
							formatUntrustedInline(sqlDDL.String),
							FormatMarkdownTable(cols, tableData),
						)

						return &mcp.ReadResourceResult{
							Contents: []*mcp.ResourceContents{
								{
									URI:      req.Params.URI,
									MIMEType: "text/markdown",
									Text:     content,
								},
							},
						}, nil
					})
				}
			}
			if err := rows.Err(); err != nil {
				logger.Warn(
					"MCP table schema resource enumeration incomplete",
					"error", err,
				)
			}
		}
	}
}
