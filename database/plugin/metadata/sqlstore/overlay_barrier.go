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

package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/blinklabs-io/dingo/internal/sqlreadonly"
)

// barrierQueryer is the handle dbFromTxn returns for a transaction with an
// active batch UTxO overlay or a replay batch (replayQueue), whose queued
// spends it writes before any statement that names utxo_spend or
// reward_live_stake, and whose queued outputs before any statement that
// names utxo or a table keyed by an output's row id.
// With an overlay, before any statement that names a table
// readsOverlayTables lists it writes the overlay's pending rows and
// the ended blocks' stake deltas, so every reader -- known or not -- sees
// the tables as the per-row path would have them. The check sits on the
// handle rather than in the readers because a reader that skipped it would
// diverge silently.
type barrierQueryer struct {
	queryer
	store       *Store
	accumulator *transactionBatchAccumulator
}

func (q barrierQueryer) barrier(ctx context.Context, query string) error {
	if q.accumulator.overlay == nil {
		if q.accumulator.replay.appliedDirty() &&
			readsAppliedTransactions(query) {
			if err := q.store.writeQueuedApplied(
				ctx, q.queryer, q.accumulator,
			); err != nil {
				return err
			}
		}
		if q.accumulator.replay.outputsDirty() && namesOutputTables(query) {
			if err := q.store.writeReplayOutputs(
				ctx, q.queryer, q.accumulator,
			); err != nil {
				return err
			}
		}
		if q.accumulator.replay.edgesDirty() && namesEdgeTables(query) {
			if err := q.store.writeQueuedEdges(
				ctx, q.queryer, q.accumulator,
			); err != nil {
				return err
			}
		}
		if q.accumulator.replay.dirty() && readsSpendState(query) {
			return q.store.writeReplaySpends(ctx, q.queryer, q.accumulator)
		}
		return nil
	}
	if o := q.accumulator.overlay; o != nil && !o.flushing &&
		(readsOverlayTables(query) || containsIdentifier(query, "utxo_address") || readsAssetTables(query) ||
			(containsIdentifier(query, "account") && !deletesAccountRows(query))) {
		if err := sqlreadonly.ValidateSQLite(query); err != nil {
			if o.err == nil {
				o.err = fmt.Errorf(
					"external mutation inside API closure UTxO overlay: %w",
					err,
				)
			}
			return o.err
		}
	}
	if deletesAccountRows(query) {
		// The live-stake replay reads an account's existence once for
		// every block of the batch, which only holds while no account row
		// is deleted inside it.
		err := errOverlayAccountDelete
		if o := q.accumulator.overlay; o != nil && o.err == nil {
			o.err = err
		}
		return err
	}
	retainedRead := q.accumulator.overlay != nil &&
		(containsIdentifier(query, "utxo_address") || readsAssetTables(query))
	if !readsOverlayTables(query) && !retainedRead {
		return nil
	}
	return q.store.overlayBarrier(ctx, q.queryer, q.accumulator)
}

// readsAssetTables reports whether query names a table the overlay
// queues rows for: holdings, or the identities they resolve against.
func readsAssetTables(query string) bool {
	return containsIdentifier(query, "asset_holding") ||
		containsIdentifier(query, "asset_identity")
}

var errOverlayAccountDelete = errors.New(
	"account row deleted inside a batch UTxO overlay",
)

// accountDeletePattern matches a DELETE whose target table is account,
// after any leading comment lines.
var accountDeletePattern = regexp.MustCompile(
	"(?im)^\\s*DELETE\\s+FROM\\s+[\"`]?account[\"`]?(\\s|;|$)",
)

func deletesAccountRows(query string) bool {
	return accountDeletePattern.MatchString(query)
}

func (q barrierQueryer) ExecContext(
	ctx context.Context,
	query string,
	args ...any,
) (sql.Result, error) {
	if err := q.barrier(ctx, query); err != nil {
		return nil, err
	}
	return q.queryer.ExecContext(ctx, query, args...)
}

func (q barrierQueryer) QueryContext(
	ctx context.Context,
	query string,
	args ...any,
) (*sql.Rows, error) {
	if err := q.barrier(ctx, query); err != nil {
		return nil, err
	}
	return q.queryer.QueryContext(ctx, query, args...)
}

// QueryRowContext cannot return the barrier's error; the overlay records it
// and FlushBatch returns it, so the batch fails before commit. A read or
// write that fails earlier because the barrier did not write -- a missing
// row -- gets the recorded error joined to its own by the ledger, through
// the accumulator's BatchUtxoOverlayError.
func (q barrierQueryer) QueryRowContext(
	ctx context.Context,
	query string,
	args ...any,
) *sql.Row {
	_ = q.barrier(ctx, query)
	return q.queryer.QueryRowContext(ctx, query, args...)
}

// overlayReadBarrier runs db's barrier for query when db is, or wraps, a
// barrierQueryer. The cached-statement helpers call it because they resolve
// db to a *sql.Stmt and never reach its methods.
func overlayReadBarrier(ctx context.Context, db queryer, query string) error {
	for {
		switch v := db.(type) {
		case barrierQueryer:
			return v.barrier(ctx, query)
		case countingQueryer:
			db = v.queryer
		case dialectQueryer:
			db = v.queryer
		default:
			return nil
		}
	}
}

// overlayReadBarrierAll runs db's barrier unconditionally. A caller that
// derives a value from the queued stake deltas before its first read calls
// it first, so the value and the read agree.
func overlayReadBarrierAll(ctx context.Context, db queryer) error {
	return overlayReadBarrier(ctx, db, "SELECT 1 FROM reward_live_stake")
}

// readsSpendState reports whether query names a table queued batch spends
// change: utxo_spend, or reward_live_stake, whose readers net the queued
// stake deltas against the utxo table.
func readsSpendState(query string) bool {
	return containsIdentifier(query, "utxo_spend") ||
		containsIdentifier(query, "reward_live_stake")
}

// namesOutputTables reports whether query names utxo or a table keyed by an
// output's row id: utxo_spend, utxo_address and the other utxo_ tables, and
// asset_holding.
func namesOutputTables(query string) bool {
	return containsIdentifier(query, "utxo") ||
		containsIdentifierPrefix(query, "utxo_") ||
		containsIdentifier(query, "asset_holding")
}

// namesEdgeTables reports whether query names a collateral or reference
// edge table, whose rows a replay batch may hold queued.
func namesEdgeTables(query string) bool {
	return containsIdentifier(query, utxoCollateralEdgeTable) ||
		containsIdentifier(query, utxoReferenceEdgeTable)
}

// outputWritePattern matches an insert or update of utxo, after any leading
// comment lines.
var outputWritePattern = regexp.MustCompile(
	"(?im)^\\s*(INSERT\\s+INTO|UPDATE)\\s+[\"`]?utxo[\"`]?\\s",
)

// readsAppliedTransactions reports whether query reads applied_transaction
// rows a replay batch may hold queued. An insert or update of utxo reads
// only its producer's position, which replayQueue covers.
func readsAppliedTransactions(query string) bool {
	return containsIdentifier(query, "applied_transaction") &&
		!outputWritePattern.MatchString(query)
}

// readsOverlayTables reports whether query names utxo, utxo_spend,
// utxo_pointer, reward_live_stake, drep_voting_power or pool_live_stake as a
// whole identifier, so utxo_address and utxo_id do not match.
// drep_voting_power and pool_live_stake are derived from reward_live_stake,
// so they are stale until the overlay has been written.
func readsOverlayTables(query string) bool {
	return containsIdentifier(query, "utxo") ||
		containsIdentifier(query, "utxo_spend") ||
		containsIdentifier(query, "utxo_pointer") ||
		containsIdentifier(query, "reward_live_stake") ||
		containsIdentifier(query, "drep_voting_power") ||
		containsIdentifier(query, "pool_live_stake")
}

func containsIdentifier(query, name string) bool {
	for offset := 0; ; {
		i := strings.Index(query[offset:], name)
		if i < 0 {
			return false
		}
		start := offset + i
		end := start + len(name)
		if (start == 0 || !isIdentifierByte(query[start-1])) &&
			(end == len(query) || !isIdentifierByte(query[end])) {
			return true
		}
		offset = start + 1
	}
}

// containsIdentifierPrefix reports whether an identifier in query starts
// with prefix.
func containsIdentifierPrefix(query, prefix string) bool {
	for offset := 0; ; {
		i := strings.Index(query[offset:], prefix)
		if i < 0 {
			return false
		}
		start := offset + i
		if start == 0 || !isIdentifierByte(query[start-1]) {
			return true
		}
		offset = start + 1
	}
}

func isIdentifierByte(c byte) bool {
	return c == '_' || c >= '0' && c <= '9' ||
		c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}
