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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package mempool implements Dingo's transaction pool. It accepts
// transactions from local clients (N2C) and relayed txsubmission
// traffic (N2N), validates them against the current ledger state,
// and holds them until they are included in a block, evicted, or expired.
//
// Service is the backend-neutral node contract. FIFO is the default backend
// and orders transactions by successful admission: independent submissions
// retain arrival order, and a duplicate refresh does not move a transaction.
// DAG is the alternative backend. It indexes pending producers plus
// parent/child edges, and caches successful-admission order, which is
// topological because a pending parent must exist before a child can be
// admitted. DAG never watermark-evicts; network intake waits for admission
// headroom instead. Mempool remains the shared engine embedded by both backends
// for source compatibility.
//
// Both backends validate every submitted
// transaction through the ledger package — UTxO resolution, fees,
// ExUnit budgets, validity interval, size, and the full UTxO validation
// rules enforced by the ledger package — before admitting it. Transactions
// outside their validity interval relative to the current tip are rejected
// at submission time rather than held until expiry. From Conway on,
// admission first applies the all-inputs-spent check of the ledger's MEMPOOL
// rule: a transaction none of whose spending inputs is in the pool's UTxO
// view (the ledger's, less the inputs pending transactions spend, plus the
// outputs they create) is rejected with that check's failure alone, as the
// reference node reports it, rather than with the UTxO rules' failures. Below
// protocol version 11 the rule also rejects a vote by a committee hot
// credential that no elected member authorizes before the transaction; block
// validation accepts such a vote. Revalidation of pooled transactions and
// selection for a block apply this vote check with the ledger rules.
//
// Admission also records what a transaction counts against a block besides
// its bytes, as the reference mempool measures it: the execution units its
// redeemers declare and, from Conway on, the size of the reference scripts
// at its inputs and reference inputs. Both are fixed for the transaction's
// life in the pool, so they are measured once, from the outputs admission
// reads for its verdict.
//
// # Revalidation
//
// Chain updates revalidate the whole pool against one ledger snapshot, a
// burst of queued updates sharing one rebuild, and drop transactions that are
// confirmed, spend consumed inputs, or have left their validity interval. The
// chain announces a block before the ledger applies it, so that revalidation
// can overlap the application and find its snapshot superseded. When the
// validator implements TxValidationSettledProvider, as LedgerState does, the
// rebuild is retried as soon as the ledger publishes the new state, unless
// further updates are queued to rebuild, so a transaction the update
// invalidates leaves the pool (with a remove event) without waiting for the
// failure cooldown. A validator without it, and any other revalidation
// failure, waits out the cooldown, during which chain updates do not rebuild.
// A rebuild that commits before the ledger has applied the latest update is
// retried the same way while the pool holds transactions.
//
// If the ledger moves during admission, an API submission (WithAPISubmission)
// waits for a new state when the validator is a TxValidationSettledProvider.
// The five-second retry limit starts with the first validation, not while
// the submission waits for a slot. Work in progress can finish, but no new
// attempt starts after the limit. Peer and local submissions do not wait
// for a ledger publication.
//
// # Snapshots
//
// SnapshotTransactions and SnapshotHashes report the pool together with the
// applied ledger tip it was judged against, as LocalTxMonitor serves it. A
// chain update evicts the transactions its block confirmed at once, before the
// ledger applies the block; the snapshot from before the eviction is reported
// until a rebuild judges the pool against a ledger whose tip is the point of
// the latest update the pool has seen: a ledger past it may have switched to
// a fork without the confirming block, whose rollback the pool has yet to
// see. The reference mempool syncs with a new ledger state in one step, so
// the tip moves and the confirmed and invalidated transactions leave the
// snapshot in one change. An admission into a pool judged against an older
// tip than the ledger's applied one judges the pool again first, so every
// listed transaction was judged against the snapshot's tip. An empty pool
// reports the ledger's applied tip, and a validator that also implements
// TxValidationSettledProvider lets the pool signal each tip the ledger
// publishes as a snapshot change.
//
// # Eviction and watermarks
//
// FIFO uses a two-level watermark scheme:
//
//   - EvictionWatermark  — above this fill level, oldest pending txs are
//     evicted from the front of the queue; a value of 0
//     disables eviction entirely
//   - RejectionWatermark — above this fill level, a new submission does not
//     fit: a client's waits for room, any other is rejected
//
// Fill level charges each pending transaction its CBOR plus the CBOR of the
// decoded outputs the UTxO overlay keeps for it, since decoding copies them.
//
// When eviction is enabled, it is FIFO/oldest-first rather than priority-
// based. With the default configuration, Dingo instead applies backpressure at
// full mempool capacity and removes transactions only when they are confirmed,
// invalidated, or expired.
// DAG ignores EvictionWatermark, preserves admitted transactions, and exposes
// admission headroom so network intake pauses before the rejection watermark.
// A client submission (WithAPISubmission or WithClientSubmission) that does
// not fit waits for room, bounded only by its context, and is then validated,
// as cardano-node holds a LocalTxSubmission reply; it gives up its validation
// slot while it waits. The wait also ends when another submission admits the
// same transaction. A woken submission is translated again into the ledger's
// current era, and waits afresh for a moving ledger to settle. Only a transaction larger than the whole admission
// capacity is refused with MempoolFullError at once. Any other submission
// above the watermark receives MempoolFullError.
//
// # Events
//
//   - MempoolAddTxEventType    — a tx was admitted to the pool
//   - MempoolRemoveTxEventType — a tx was removed (included, evicted, or expired)
package mempool
