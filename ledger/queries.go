// Copyright 2025 Blink Labs Software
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

package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gshelley "github.com/blinklabs-io/gouroboros/ledger/shelley"
	protocol "github.com/blinklabs-io/gouroboros/protocol"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// QueryPoint pins a Query call to a specific historical block instead of
// live-right-now. The zero value (Slot 0, no Hash) means no pin -- the
// existing, default behavior of answering from whatever is live right now --
// matching the same "0 accepts the live/published value" convention
// SlotToTimeWithHorizonFrom's horizonAnchorSlot already uses elsewhere in this
// package.
//
// Hash is required whenever Slot is non-zero: identifying a historical
// point by slot alone is ambiguous across a rollback (a fork switch can
// leave a different block at the same slot than the one the caller
// acquired), so Query verifies Hash against this node's current chain
// before answering -- see verifyPointOnChain.
type QueryPoint struct {
	Slot uint64
	Hash []byte
}

// pinned reports whether p names a historical point rather than "live."
// Only the origin sentinel (Slot 0, empty Hash) is unpinned -- a slot-0
// point with a nonempty Hash is a real chain point, not the origin, and
// must still be validated rather than silently treated as "live."
func (p QueryPoint) pinned() bool {
	return p.Slot != 0 || len(p.Hash) != 0
}

// ErrHistoricalStateUnavailable indicates a caller pinned a Query to a point
// this node cannot answer historically -- either because retained history
// (a stake snapshot, a spent-UTxO row) has already been pruned past it, or
// because the requested field's historical reconstruction is not
// implemented for a point that far from the live tip.
// errors.Is distinguishes this from a generic query failure or
// ErrPointNotOnChain.
var ErrHistoricalStateUnavailable = errors.New(
	"historical ledger state unavailable for the requested point",
)

// ErrPointNotOnChain indicates a pinned Query's QueryPoint does not match
// what this node's current chain has at that slot: either the block was
// rolled back after the caller acquired it, or the point never existed on
// this node's view of the chain. Distinguished from
// ErrHistoricalStateUnavailable because the fix is different -- a caller
// seeing this should re-acquire a current point, not simply pick an older
// one.
var ErrPointNotOnChain = errors.New(
	"acquired point is not on the current chain",
)

// verifyPointOnChain confirms this node's current canonical chain has a
// block at at.Slot whose hash is at.Hash, so a pinned query can't silently
// reconstruct against a fork the caller never acquired.
// Only called when at.pinned().
//
// txn bounds both the tip read and the block lookup to one transaction, so
// the two describe the same moment: database.BlockBySlot on its own has no
// notion of "applied tip" at all -- it scans the blob store's slot-keyed
// block index directly, which can retain a block slotted ahead of what has
// actually been applied to ledger state (e.g. a header-ahead-of-ledger
// buffer entry). Without the tip bound, such a block could satisfy both the
// slot and hash check here while the ledger state this query is about to
// read from has not incorporated it at all. Rejecting at.Slot above the
// transaction-consistent tip closes that gap.
func (ls *LedgerState) verifyPointOnChain(
	txn ledgerdb.Txn,
	at QueryPoint,
) error {
	tip, err := ls.ledgerDB().GetTip(txn)
	if err != nil {
		return err
	}
	if at.Slot > tip.Point.Slot {
		return fmt.Errorf(
			"%w: point at slot %d is ahead of the current tip (slot %d)",
			ErrPointNotOnChain,
			at.Slot,
			tip.Point.Slot,
		)
	}
	block, err := database.BlockBySlotTxn(dbadapter.Unwrap(txn), at.Slot)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return fmt.Errorf(
				"%w: no block at slot %d on the current chain",
				ErrPointNotOnChain,
				at.Slot,
			)
		}
		return err
	}
	if !bytes.Equal(block.Hash, at.Hash) {
		return fmt.Errorf(
			"%w: block at slot %d has hash %x, acquired point named %x",
			ErrPointNotOnChain,
			at.Slot,
			block.Hash,
			at.Hash,
		)
	}
	return nil
}

// VerifyPointOnChain validates at against this node's current chain, the
// same way Query does for a pinned point, but callable at Acquire time
// rather than deferred to the first Query. An unpinned at (the live/no-pin zero
// value) always succeeds -- there is nothing to validate.
//
// Ordinary LocalStateQuery clients (a real cardano-node included) validate
// a specific-point Acquire synchronously, replying with a graceful
// AcquireFailure over the wire when the point is not (yet, or no longer) on
// the chain. Deferring this check to the first Query instead, as this
// node's Acquire handling used to, hits a real gap in that later stage:
// there is no equivalent graceful-failure path once Acquire has already
// signaled success, so a query-time rejection propagates as a fatal
// protocol error and the whole LocalStateQuery connection is torn down --
// observed live at close to 100% of the time for any client whose Acquire
// races dingo's own block application (extremely common at real block
// cadence, since dingo and the client's own reference node sync
// independently and rarely advance in lockstep). Callers should map the
// returned error's sentinel (ErrPointNotOnChain / ErrHistoricalStateUnavailable)
// to gouroboros's own olocalstatequery.ErrAcquireFailurePointNotOnChain /
// ErrAcquireFailurePointTooOld so the server replies gracefully instead of
// closing the connection.
func (ls *LedgerState) VerifyPointOnChain(ctx context.Context, at QueryPoint) error {
	if !at.pinned() {
		return nil
	}
	txn := ls.ledgerDB().Begin(ctx, false)
	defer txn.Release()
	return ls.verifyPointOnChain(txn, at)
}

// resolveAsOfEpoch resolves at to the epoch that governed it -- unpinned
// (at.pinned() false) means live, resolving the live tip's own epoch
// instead. Shared by every query handler that reconstructs epoch-keyed
// historical state -- PoolStakeDistribution,
// queryShelleyCurrentProtocolParams, queryShelleyEpochNo, queryHardFork,
// queryShelleyStakeDistribution -- so the live-vs-pinned epoch lookup is
// written once rather than once per handler.
//
// found is false only on the pinned path, when at.Slot has no covering
// epoch record at all: a pinned point whose slot genuinely falls outside
// every epoch record's range previously fell through to epoch 0 here, and
// a caller that then looked up epoch 0's row got a real, successful answer
// for the wrong epoch -- Byron/epoch-0 era, protocol params, or
// circulating supply, silently substituted for whatever epoch the point
// actually belonged to. Callers must reject with
// ErrHistoricalStateUnavailable when found is false rather than proceeding
// with epoch 0.
//
// The unpinned path's current == nil case is a different, legitimate
// convention (epochAtTip's own, matched here): a chain that has applied no
// blocks yet genuinely has no current epoch other than 0, so found is true
// there -- only the pinned path's "no covering row" case is the bug.
//
// Takes the whole QueryPoint, not a bare slot: a point pinned at slot 0
// (a real, validated chain point -- see QueryPoint.pinned()'s own doc
// comment on why slot 0 alone doesn't mean "live") must still resolve
// against that slot rather than falling through to the live branch the
// way comparing a bare uint64 against zero would.
func (ls *LedgerState) resolveAsOfEpoch(
	txn ledgerdb.Txn,
	at QueryPoint,
) (epoch uint64, found bool, err error) {
	if !at.pinned() {
		_, current, err := ls.epochAtTip(txn)
		if err != nil {
			return 0, false, err
		}
		if current == nil {
			return 0, true, nil
		}
		return current.EpochId, true, nil
	}
	epochRow, err := ls.ledgerDB().GetEpochBySlot(at.Slot, txn)
	if err != nil {
		return 0, false, err
	}
	if epochRow == nil {
		return 0, false, nil
	}
	return epochRow.EpochId, true, nil
}

// errEpochNotResolved is returned by resolveAsOfEpoch's callers when it
// reports found=false -- see that function's doc comment.
func errEpochNotResolved(at QueryPoint) error {
	return fmt.Errorf(
		"%w: no epoch record covers slot %d",
		ErrHistoricalStateUnavailable,
		at.Slot,
	)
}

// queryShelleyEpochNo answers GetEpochNo: the epoch containing at (unpinned
// = live, using the fast in-memory consensus snapshot rather than paying
// for a transaction on the common unpinned path). Safe to pin at any
// retained point, unlike stake distribution or protocol parameters: epoch
// records are never pruned and carry no other coupled state, so resolving
// which epoch covered a historical slot has no retention window to
// violate.
//
// Takes the whole QueryPoint, not a bare slot -- see resolveAsOfEpoch's
// doc comment for why a bare uint64 would silently mistreat a real point
// pinned at slot 0 as live.
//
// txn is Query's point-validation transaction, non-nil whenever at is
// pinned -- reusing it rather than opening a fresh one keeps this read
// inside the same snapshot verifyPointOnChain already validated at
// against, so a rollback landing between validation and this read cannot
// make the two disagree about which chain they're describing.
func (ls *LedgerState) queryShelleyEpochNo(ctx context.Context, at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	epoch, err := ls.shelleyEpochNo(ctx, at, txn)
	if err != nil {
		return nil, err
	}
	return []any{epoch}, nil
}

// shelleyEpochNo returns the epoch at the query point, by the same rules as
// queryShelleyEpochNo.
func (ls *LedgerState) shelleyEpochNo(ctx context.Context, at QueryPoint,
	txn ledgerdb.Txn,
) (uint64, error) {
	if !at.pinned() {
		row, err := ls.snapshotEpoch(txn, at)
		if err != nil {
			return 0, err
		}
		if row != nil {
			return row.EpochId, nil
		}
		return ls.loadConsensusSnapshot().currentEpoch.EpochId, nil
	}
	if txn == nil {
		txn = ls.ledgerDB().Begin(ctx, false)
		defer txn.Release()
	}
	epoch, found, err := ls.resolveAsOfEpoch(txn, at)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, errEpochNotResolved(at)
	}
	return epoch, nil
}

// VerifyPointQueryable checks that at, once Acquired, is guaranteed to be
// answerable by every point-aware query type below -- not just that it is
// still on this node's chain (verifyPointOnChain), but that it is not older
// than the strictest per-query-type retention floor (the live UTxO journal
// via liveUtxoView, the state journal the governance queries read through
// readSetAsOf via StateReachesSlot,
// stake and pool distribution via PoolStakeDistribution's own recency check,
// current protocol parameters
// via queryShelleyCurrentProtocolParams's persisted-row lookup, current era
// via queryHardFork's HardForkCurrentEraQuery case, which independently
// returns ErrHistoricalStateUnavailable and so must be covered here too).
//
// Called from the LocalStateQuery server's Acquire handler
// (ouroboros/localstatequery.go), not from Query itself: the Ouroboros
// LocalStateQuery wire protocol has no way to fail an individual query
// after a successful Acquire -- confirmed against gouroboros' own
// StateMap, whose Querying state has exactly one transition (Result) and
// no Failure transition at all, unlike Acquiring (which supports
// AcquireFailurePointTooOld/PointNotOnChain). A point Acquire allowed but
// a later query could not actually answer therefore has no protocol-legal
// way to report that: the connection simply drops ("protocol is shutting
// down" client-side) instead of returning a clean rejection, for any of
// the retention-bounded query types above, whenever their own floor is
// stricter than whatever check an earlier, successful call on the same
// connection happened to exercise.
//
// Real cardano-node never hits this: its own historical retention is one
// uniform window (the security parameter k) shared by every query type, so
// a successful Acquire there already guarantees every query answers.
// Checking every one of Dingo's independent, differently-sized retention
// windows here, upfront, gives Dingo that same guarantee instead of
// discovering the gap mid-query.
// The cost is symmetric: a connection that only ever intended to ask a
// genuinely unbounded query (queryShelleyEpochNo) at a point older than UTxO's
// or stake distribution's own floor is now also refused at Acquire, even
// though that specific query alone could have answered -- accepted
// deliberately, since the protocol gives no way to know in advance which query
// type a session will ask, and refusing a point upfront is a well-defined,
// protocol-legal AcquireFailure, unlike discovering the same gap mid-query.
//
// Unpinned (at.pinned() false) always succeeds: the live tip trivially
// satisfies every retention window.
//
// Snapshot guarantee: pass the read transaction a QueryView holds (as
// AcquireQueryView does) and this check and every later query in the session
// read one snapshot, so a retention prune or rollback committed after the
// check cannot make an acquired point stop answering. Called with a nil txn
// the check runs in its own transaction, which closes before the caller
// records the point, and proves nothing about later reads.
//
// Pruning itself still runs concurrently with the check. The caller pins the
// point with PinAcquiredPoint first; checkAnnouncedPruneFloors below then
// refuses a point a concurrent prune has already committed to removing, and a
// prune that announces after the pin lands sees the pin and retains the point.
// Protocol-parameter rows are not age-pruned at all -- only
// DeletePParamsAfterSlot removes them, on rollback, which verifyPointOnChain
// already covers.
func (ls *LedgerState) VerifyPointQueryable(
	ctx context.Context,
	txn ledgerdb.Txn,
	at QueryPoint,
) error {
	if !at.pinned() {
		return nil
	}
	if txn == nil {
		txn = ls.ledgerDB().Begin(ctx, false)
		defer txn.Release()
	}
	if err := ls.verifyPointOnChain(txn, at); err != nil {
		return err
	}
	if err := ls.checkMithrilTrustBoundary(at); err != nil {
		return err
	}
	utxoView, err := ls.liveUtxoView(at, txn)
	if err != nil {
		if errors.Is(err, ErrUtxoAsOfUnavailable) {
			return fmt.Errorf(
				"%w: live UTxO history does not reach slot %d: %w",
				ErrHistoricalStateUnavailable,
				at.Slot,
				err,
			)
		}
		return err
	}
	if utxoView != nil {
		utxoView.Close()
	}
	// A row load raises the state journal's floor without pruning the UTxO
	// journal, so the governance reads can be refused where UTxO reads are not.
	if h, ok := ls.readSet(txn).(StateHistory); ok {
		if err := h.StateReachesSlot(at.Slot); err != nil {
			return historicalAsOf(err, "the ledger state", at.Slot)
		}
	}
	if err := ls.verifyStakeDistributionRetentionOnly(txn, at); err != nil {
		return err
	}
	if _, err := ls.queryShelleyCurrentProtocolParams(ctx, at, txn); err != nil {
		return err
	}
	// GetStakeSnapshots needs the go snapshot two epochs before at's, one
	// epoch further back than verifyStakeDistributionRetentionOnly checks,
	// and GetAccountState needs a network_state row at or before at even
	// where totalCirculatingSupply would not read one.
	if _, _, err := ls.stakeSnapshotsAsOf(
		ls.loadConsensusSnapshot(), at, txn,
	); err != nil {
		return err
	}
	if _, err := ls.queryShelleyAccountState(ctx, at, txn); err != nil {
		return err
	}
	// queryHardFork's HardForkCurrentEraQuery case (GetCurrentEra) is
	// point-aware and returns ErrHistoricalStateUnavailable when
	// resolveAsOfEpoch can't resolve at to an epoch -- exercised here for
	// the same reason every other check above is: Querying has no Failure
	// transition, so a rejection surfacing from Query instead of here
	// drops the connection rather than returning a clean AcquireFailure.
	if _, err := ls.queryHardFork(ctx, &olocalstatequery.HardForkQuery{Query: &olocalstatequery.HardForkCurrentEraQuery{}},
		at, txn,
	); err != nil {
		return err
	}
	return ls.checkAnnouncedPruneFloors(txn, at)
}

// checkMithrilTrustBoundary rejects a point below the latest Mithril import's
// ledger slot. The import writes the snapshot's state, not the history that
// led to it: blocks below the slot carry no certificate, transaction or reward
// journal rows, and a catch-up import deactivates accounts the snapshot no
// longer holds without recording when. The snapshot slot itself is exact.
func (ls *LedgerState) checkMithrilTrustBoundary(at QueryPoint) error {
	boundary := ls.mithrilLedgerSlotSnapshot()
	if boundary == 0 || at.Slot >= boundary {
		return nil
	}
	return fmt.Errorf(
		"%w: pinned slot %d is below the Mithril snapshot slot %d this "+
			"database was imported at",
		ErrHistoricalStateUnavailable,
		at.Slot,
		boundary,
	)
}

// checkAnnouncedPruneFloors rejects at when a pruning path has already
// announced a floor above it. The persisted and epoch-relative checks above
// cover pruning that has finished; this covers a prune that announced its
// floor but whose delete has not committed, which those checks cannot yet see.
//
// It is only race-free when the caller registered its pin (PinAcquiredPoint)
// before calling VerifyPointQueryable: see acquiredPointPins.
func (ls *LedgerState) checkAnnouncedPruneFloors(
	txn ledgerdb.Txn,
	at QueryPoint,
) error {
	if floor := ls.announcedUtxoJournalPruneFloor(); at.Slot < floor {
		return fmt.Errorf(
			"%w: pinned slot %d is below the UTxO journal prune floor "+
				"(slot %d) a concurrent prune has already announced",
			ErrHistoricalStateUnavailable,
			at.Slot,
			floor,
		)
	}
	poolFloor := ls.announcedPoolSnapshotPruneFloor()
	if poolFloor > 0 {
		targetEpoch, found, err := ls.resolveAsOfEpoch(txn, at)
		if err != nil {
			return err
		}
		if !found {
			return errEpochNotResolved(at)
		}
		snap, err := ls.leaderStakeSnapshotEpochInTxn(txn, targetEpoch)
		if err != nil {
			return err
		}
		if snap < poolFloor {
			return fmt.Errorf(
				"%w: pinned slot %d needs the mark snapshot from epoch %d, "+
					"below the pool-snapshot prune floor (epoch %d) a "+
					"concurrent cleanup has already announced",
				ErrHistoricalStateUnavailable,
				at.Slot,
				snap,
				poolFloor,
			)
		}
	}
	return nil
}

// Query answers a decoded LocalStateQuery message against Dingo's live
// ledger state, or against the historical point at named by QueryPoint.
//
// When at is pinned, Query first verifies at against this node's current
// chain (verifyPointOnChain) before dispatching, so every point-sensitive
// query type below shares one fork-safety check rather than repeating it.
// at reaches every query type that reads ledger or consensus state, each of
// which answers as of at; queryShelleyLeaf's doc comment audits every case,
// and only genesis config is live by design.
//
// Query reads current state on every call, so successive calls may observe
// different blocks. A session that needs consistent reads across calls uses
// AcquireQueryView instead, which answers every query from one snapshot.
func (ls *LedgerState) Query(
	ctx context.Context,
	query any,
	at QueryPoint,
) (any, error) {
	return ls.query(ctx, query, at, 0)
}

// QueryWithProtocolVersion answers a LocalStateQuery using the negotiated
// node-to-client version when a result has version-dependent wire encoding.
// A zero version preserves the direct-call behavior used by non-network
// callers and selects the current result layout only where the result itself
// is constructed as such.
func (ls *LedgerState) QueryWithProtocolVersion(ctx context.Context, query any,
	at QueryPoint,
	protocolVersion uint16,
) (any, error) {
	return ls.query(ctx, query, at, protocolVersion)
}

// snapshotEpoch returns the epoch record covering the tip of the read
// transaction a QueryView holds, so an unpinned query answers for the epoch
// the view froze rather than the live one, which may have moved on since
// acquire. It returns nil when there is no held transaction, the point is
// pinned (those queries resolve their own epoch), or no record covers the tip;
// callers then answer from the live consensus snapshot.
func (ls *LedgerState) snapshotEpoch(
	txn ledgerdb.Txn,
	at QueryPoint,
) (*models.Epoch, error) {
	if txn == nil || at.pinned() {
		return nil, nil
	}
	_, epoch, err := ls.epochAtTip(txn)
	return epoch, err
}

// readTxn returns txn when the caller already holds a read transaction, such
// as a QueryView's snapshot, and otherwise opens one. The returned release
// is always safe to defer: it is a no-op for a transaction the caller owns.
func (ls *LedgerState) readTxn(
	ctx context.Context,
	txn ledgerdb.Txn,
) (ledgerdb.Txn, func()) {
	if txn != nil {
		return txn, func() {}
	}
	opened := ls.ledgerDB().Begin(ctx, false)
	return opened, opened.Release
}

func (ls *LedgerState) query(
	ctx context.Context,
	query any,
	at QueryPoint,
	protocolVersion uint16,
) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The latest boundary's mark snapshot and RATIFY marks may still be
	// written by its background job; answer ledger-state queries from the
	// state it decided, and before any pinned read opens.
	if _, ok := query.(*olocalstatequery.BlockQuery); ok {
		if err := ls.WaitEpochBoundaryJob(ctx); err != nil {
			return nil, err
		}
	}
	return ls.queryInTxn(ctx, query, at, protocolVersion, nil)
}

// queryInTxn dispatches query. txn is the read transaction every handler
// reads through: a QueryView passes the snapshot it holds, so all of a
// session's queries see one consistent state. When txn is nil (the direct,
// unacquired path) each handler falls back to opening its own transaction,
// except that a pinned point opens one here, reused for both
// verifyPointOnChain and whichever handler honors at, so the validated point
// and the historical read it guards come from the same snapshot: a rollback
// committing between the two cannot make the handler answer for a point that
// already left the canonical chain.
func (ls *LedgerState) queryInTxn(
	ctx context.Context,
	query any,
	at QueryPoint,
	protocolVersion uint16,
	txn ledgerdb.Txn,
) (any, error) {
	return ls.queryInTxnWithTransition(ctx, query, at, protocolVersion, txn, nil)
}

func (ls *LedgerState) queryInTxnWithTransition(
	ctx context.Context,
	query any,
	at QueryPoint,
	protocolVersion uint16,
	txn ledgerdb.Txn,
	transitionInfo *hardfork.TransitionInfo,
) (any, error) {
	if at.pinned() {
		var release func()
		txn, release = ls.readTxn(ctx, txn)
		defer release()
		if err := ls.verifyPointOnChain(txn, at); err != nil {
			return nil, err
		}
	}
	switch q := query.(type) {
	case *olocalstatequery.BlockQuery:
		return ls.queryBlock(ctx, q, at, txn, protocolVersion, transitionInfo)
	case *olocalstatequery.SystemStartQuery:
		return ls.querySystemStart(ctx)
	case *olocalstatequery.ChainBlockNoQuery:
		return ls.queryChainBlockNo(at, txn)
	case *olocalstatequery.ChainPointQuery:
		return ls.queryChainPoint(at, txn)
	case *olocalstatequery.DebugLedgerConfigQuery:
		return ls.queryDebugLedgerConfig(ctx)
	case *ChainDepNoncesQuery:
		return ls.queryChainDepNonces(ctx, at, txn)
	case *RewardsProvenanceQuery:
		return ls.queryRewardsProvenance(ctx, q, at, txn)
	case *DecodedUtxosQuery:
		return ls.queryDecodedUtxos(ctx, q, at, txn)
	default:
		return nil, fmt.Errorf("unsupported query type: %T", q)
	}
}

func (ls *LedgerState) queryBlock(ctx context.Context, query *olocalstatequery.BlockQuery,
	at QueryPoint,
	txn ledgerdb.Txn,
	protocolVersion uint16,
	transitionInfo *hardfork.TransitionInfo,
) (any, error) {
	switch q := query.Query.(type) {
	case *olocalstatequery.HardForkQuery:
		return ls.queryHardForkWithTransition(ctx, q, at, txn, transitionInfo)
	case *olocalstatequery.AnytimeQuery:
		return ls.queryAnytime(ctx, q, txn, transitionInfo)
	case *olocalstatequery.ShelleyQuery:
		return ls.queryShelley(ctx, q, at, txn, protocolVersion)
	default:
		return nil, fmt.Errorf("unsupported query type: %T", q)
	}
}

func (ls *LedgerState) querySystemStart(ctx context.Context) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	shelleyGenesis := ls.config.CardanoNodeConfig.ShelleyGenesis()
	if shelleyGenesis == nil {
		return nil, errors.New(
			"unable to get shelley era genesis for system start",
		)
	}
	// Picoseconds is the total elapsed time since midnight (start of the
	// day) in picoseconds.  time.Time.Nanosecond() returns only the
	// sub-second component, so we must include hours, minutes, and seconds.
	utc := shelleyGenesis.SystemStart.UTC()
	h, m, sec := utc.Clock()
	dayPicoseconds := (int64(h)*3600+
		int64(m)*60+
		int64(sec))*1_000_000_000_000 +
		int64(utc.Nanosecond())*1000
	ret := olocalstatequery.SystemStartResult{
		Year:        *big.NewInt(int64(utc.Year())),
		Day:         int64(utc.YearDay()),
		Picoseconds: *big.NewInt(dayPicoseconds),
	}
	return ret, nil
}

// queryDebugLedgerConfig answers the top-level Debug Ledger Config local
// state query with the hard fork combinator ledger config in cardano-node's
// encoding. The reply depends only on the node configuration, not on the
// acquired point.
func (ls *LedgerState) queryDebugLedgerConfig(
	ctx context.Context,
) (cbor.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ls.config.CardanoNodeConfig == nil {
		return nil, errors.New(
			"unable to answer debug ledger config without a node configuration",
		)
	}
	ret, err := ls.config.CardanoNodeConfig.DebugLedgerConfigCBOR()
	if err != nil {
		return nil, err
	}
	return cbor.RawMessage(ret), nil
}

func (ls *LedgerState) queryChainBlockNo(
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	tip, err := ls.queryTip(at, txn)
	if err != nil {
		return nil, err
	}
	// WithOrigin BlockNo: [0] at genesis, [1, blockNo] once a block exists.
	if len(tip.Point.Hash) == 0 {
		return []any{0}, nil
	}
	return []any{1, tip.BlockNumber}, nil
}

func (ls *LedgerState) queryChainPoint(
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	tip, err := ls.queryTip(at, txn)
	if err != nil {
		return nil, err
	}
	return tip.Point, nil
}

// queryTip returns the point a chain-tip query answers for. A pinned view
// reports its requested point; an unpinned view reports its snapshot tip; a
// direct unpinned query reports the live in-memory tip.
func (ls *LedgerState) queryTip(
	at QueryPoint,
	txn ledgerdb.Txn,
) (ochainsync.Tip, error) {
	if at.pinned() {
		metadata, err := database.BlockMetadataByPointLocalTxn(
			dbadapter.Unwrap(txn),
			ocommon.NewPoint(at.Slot, at.Hash),
		)
		if err != nil {
			return ochainsync.Tip{}, err
		}
		return ochainsync.Tip{
			Point:       ocommon.NewPoint(at.Slot, at.Hash),
			BlockNumber: metadata.Height,
		}, nil
	}
	if txn == nil {
		return cloneTip(ls.loadTipSnapshot().currentTip), nil
	}
	return ls.ledgerDB().GetTip(txn)
}

// queryShelleyLedgerTip answers GetLedgerTip: the acquired point when one is
// pinned (Query has already verified it is on the chain), otherwise the live
// tip.
func (ls *LedgerState) queryShelleyLedgerTip(at QueryPoint) (any, error) {
	if at.pinned() {
		return []any{ocommon.NewPoint(at.Slot, at.Hash)}, nil
	}
	return []any{cloneTip(ls.loadTipSnapshot().currentTip).Point}, nil
}

// queryHardFork answers HardFork queries. at is Query's pinned point
// (unpinned = live); only HardForkCurrentEraQuery honors it --
// HardForkEraHistoryQuery answers the whole era-boundary table as known up
// to the live tip, which is not itself a point-relative value the way a
// single era ID is.
//
// HardForkCurrentEraQuery previously always answered with dingo's live era
// regardless of at, a real point-pinning gap left open by the original
// scope decision (queryShelleyCurrentProtocolParams and friends, not this
// HardFork-mini-protocol query type). This mattered more than its own
// query type suggests: gouroboros's client-side GetCurrentProtocolParams
// (and several other era-dispatching client calls) queries
// HardForkCurrentEraQuery first specifically to decide which era-shaped
// struct to decode the *next* query's reply into. Even though
// queryShelleyCurrentProtocolParams itself correctly resolves and encodes
// the pinned point's own era-shaped parameters, a client told the wrong
// era by this handler picks the wrong decode target for that correct
// reply -- "cbor: cannot unmarshal array into Go value of type
// babbage.BabbageProtocolParameters (cannot decode CBOR array to struct
// with different number of elements)" when the pinned point's real era
// differs from dingo's live one -- e.g. pinning at genesis (slot 0)
// against a dingo instance already many eras past it
// (node-parity --from-genesis validation).
func (ls *LedgerState) queryHardFork(ctx context.Context, query *olocalstatequery.HardForkQuery,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	return ls.queryHardForkWithTransition(ctx, query, at, txn, nil)
}

func (ls *LedgerState) queryHardForkWithTransition(
	ctx context.Context,
	query *olocalstatequery.HardForkQuery,
	at QueryPoint,
	txn ledgerdb.Txn,
	transitionInfo *hardfork.TransitionInfo,
) (any, error) {
	switch q := query.Query.(type) {
	case *olocalstatequery.HardForkCurrentEraQuery:
		if !at.pinned() {
			row, err := ls.snapshotEpoch(txn, at)
			if err != nil {
				return nil, err
			}
			if row != nil {
				if era := eras.GetEraById(row.EraId); era != nil {
					return era.Id, nil
				}
			}
			return ls.loadConsensusSnapshot().currentEra.Id, nil
		}
		if txn == nil {
			txn = ls.ledgerDB().Begin(ctx, false)
			defer txn.Release()
		}
		targetEpoch, found, err := ls.resolveAsOfEpoch(txn, at)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, errEpochNotResolved(at)
		}
		epochRow, err := ls.ledgerDB().GetEpoch(targetEpoch, txn)
		if err != nil {
			return nil, err
		}
		if epochRow == nil {
			return nil, fmt.Errorf(
				"%w: current era at slot %d (epoch %d) cannot be "+
					"resolved -- no epoch record exists for epoch %d",
				ErrHistoricalStateUnavailable,
				at.Slot,
				targetEpoch,
				targetEpoch,
			)
		}
		era := eras.GetEraById(epochRow.EraId)
		if era == nil {
			return nil, fmt.Errorf(
				"%w: current era at slot %d (epoch %d) cannot be "+
					"resolved -- epoch %d names unknown era %d",
				ErrHistoricalStateUnavailable,
				at.Slot,
				targetEpoch,
				targetEpoch,
				epochRow.EraId,
			)
		}
		return era.Id, nil
	case *olocalstatequery.HardForkEraHistoryQuery:
		// The held snapshot answers pinned and unpinned queries alike, so the
		// table does not change within an acquired session.
		if transitionInfo != nil {
			return ls.queryHardForkEraHistory(ctx, txn, *transitionInfo)
		}
		return ls.queryHardForkEraHistory(ctx, txn)
	default:
		return nil, fmt.Errorf("unsupported query type: %T", q)
	}
}

// epochPicoseconds computes the duration of an epoch
// in picoseconds: slotLength * lengthInSlots * 1e9.
// It uses big.Int arithmetic to prevent overflow when
// the uint product would exceed math.MaxUint64.
func epochPicoseconds(
	slotLength, lengthInSlots uint,
) *big.Int {
	result := new(big.Int).SetUint64(uint64(slotLength))
	result.Mul(
		result,
		new(big.Int).SetUint64(uint64(lengthInSlots)),
	)
	result.Mul(result, big.NewInt(1_000_000_000))
	return result
}

// checkedSlotAdd adds startSlot + length with overflow
// detection. Returns an error if the result would
// exceed math.MaxUint64.
func checkedSlotAdd(
	startSlot, length uint64,
) (uint64, error) {
	if startSlot > math.MaxUint64-length {
		return 0, fmt.Errorf(
			"era history overflow: start slot %d + length %d",
			startSlot,
			length,
		)
	}
	return startSlot + length, nil
}

// eraBoundData captures the per-era bound info computed during the epoch
// walk. All three axes (relTime as picoseconds, slot, epoch) are tracked in
// the CBOR-output domain; hardfork.BuildSummary is used only to compute the
// current era's End under its TransitionInfo rules, then translated back.
type eraBoundData struct {
	epochs []models.Epoch
	start  []any // [picosecondsBigInt, slot, epoch] or nil if era is empty
	// end is either a bound tuple or nil for HFC EraUnbounded, which CBOR
	// encodes as null. An empty era is identified by a nil start instead.
	end any
}

// queryAnytime answers the hard-fork combinator's QueryAnytime, which asks
// about one era whatever the current one is. The era index must name an era
// the node knows: the reference node decodes it against its compiled era
// list, which holds Dijkstra whether or not the network has enabled it, and
// closes the connection for any other index, as for an era-tagged block
// query, so it is an error here rather than an era not yet entered.
func (ls *LedgerState) queryAnytime(
	ctx context.Context,
	query *olocalstatequery.AnytimeQuery,
	txn ledgerdb.Txn,
	transitionInfo *hardfork.TransitionInfo,
) (any, error) {
	if eras.GetEraById(query.Era) == nil {
		return nil, fmt.Errorf(
			"anytime query for era index %d, which is not in the era list",
			query.Era,
		)
	}
	switch q := query.Query.(type) {
	case *olocalstatequery.AnytimeEraStartQuery:
		return ls.queryEraStart(ctx, query.Era, txn, transitionInfo)
	default:
		return nil, fmt.Errorf("unsupported query type: %T", q)
	}
}

// queryEraStart answers GetEraStart, a Maybe Bound: Just the era's start, or
// Nothing for an era the chain has not entered and whose start is not yet
// known. Consensus encodes every Bound with its Peras round, which is zero
// before the Peras era.
func (ls *LedgerState) queryEraStart(
	ctx context.Context,
	era uint,
	txn ledgerdb.Txn,
	transitionInfo *hardfork.TransitionInfo,
) (any, error) {
	var acquired []hardfork.TransitionInfo
	if transitionInfo != nil {
		acquired = append(acquired, *transitionInfo)
	}
	perEra, currentIdx, err := ls.eraHistoryBounds(ctx, txn, acquired...)
	if err != nil {
		return nil, err
	}
	if era < uint(len(perEra)) && perEra[era].start != nil {
		rounds, _ := eraHistoryPerasRounds(ls.eraShape(), perEra)
		return []any{boundCBOR(perEra[era].start, rounds[era])}, nil
	}
	// An earlier era has a start, but this node may not hold its history,
	// as below a ledger state import, and Nothing would claim it never began.
	if era <= uint(currentIdx) { // #nosec G115 -- currentIdx is a slice index
		return nil, fmt.Errorf(
			"%w: start of era %d is not held", ErrHistoricalStateUnavailable, era,
		)
	}
	return []any{}, nil
}

func (ls *LedgerState) queryHardForkEraHistory(
	ctx context.Context,
	txn ledgerdb.Txn,
	acquiredTransition ...hardfork.TransitionInfo,
) (any, error) {
	perEra, _, err := ls.eraHistoryBounds(ctx, txn, acquiredTransition...)
	if err != nil {
		return nil, err
	}
	shape := ls.eraShape()
	startRounds, endRounds := eraHistoryPerasRounds(shape, perEra)
	retData := make([]any, 0, len(perEra))
	for i, data := range perEra {
		entry := shape.Eras[i]
		tmpParams := eraParamsCBOR(entry.Params)
		if data.start == nil {
			continue
		}
		end := data.end
		if bound, ok := data.end.([]any); ok {
			end = boundCBOR(bound, endRounds[i])
		}
		retData = append(retData, []any{
			boundCBOR(data.start, startRounds[i]), end, tmpParams,
		})
	}
	return cbor.IndefLengthList(retData), nil
}

// EraHistory returns the summaries of the eras up to the current one, bounded
// as the node-to-client HardForkEraHistory query bounds them: the current era
// ends where its safe zone or its announced transition puts it. Unlike the
// query it leaves out an announced next era.
func (ls *LedgerState) EraHistory(
	ctx context.Context,
) ([]hardfork.EraSummary, error) {
	if err := ls.WaitEpochBoundaryJob(ctx); err != nil {
		return nil, err
	}
	perEra, currentIdx, err := ls.eraHistoryBounds(ctx, nil)
	if err != nil {
		return nil, err
	}
	shape := ls.eraShape()
	ret := make([]hardfork.EraSummary, 0, currentIdx+1)
	for i, data := range perEra[:currentIdx+1] {
		if data.start == nil {
			continue
		}
		start, err := boundFromCBOR(data.start)
		if err != nil {
			return nil, fmt.Errorf("era %d start: %w", i, err)
		}
		summary := hardfork.EraSummary{
			EraID:  shape.Eras[i].EraID,
			Start:  start,
			Params: shape.Eras[i].Params,
		}
		if data.end != nil {
			tuple, ok := data.end.([]any)
			if !ok {
				return nil, fmt.Errorf("era %d end: unexpected %T", i, data.end)
			}
			end, err := boundFromCBOR(tuple)
			if err != nil {
				return nil, fmt.Errorf("era %d end: %w", i, err)
			}
			summary.End = &end
		}
		ret = append(ret, summary)
	}
	return ret, nil
}

// NextEraStart returns the era after the current one and the bound it starts
// at, once the ledger knows the transition into it, as the node-to-client
// era history lists it. ok is false while the transition is not known.
func (ls *LedgerState) NextEraStart(
	ctx context.Context,
) (eraID uint, start hardfork.Bound, ok bool, err error) {
	if err := ls.WaitEpochBoundaryJob(ctx); err != nil {
		return 0, hardfork.Bound{}, false, err
	}
	perEra, currentIdx, err := ls.eraHistoryBounds(ctx, nil)
	if err != nil {
		return 0, hardfork.Bound{}, false, err
	}
	next := currentIdx + 1
	if next >= len(perEra) || perEra[next].start == nil {
		return 0, hardfork.Bound{}, false, nil
	}
	start, err = boundFromCBOR(perEra[next].start)
	if err != nil {
		return 0, hardfork.Bound{}, false, fmt.Errorf(
			"era %d start: %w", next, err,
		)
	}
	return ls.eraShape().Eras[next].EraID, start, true, nil
}

// boundFromCBOR reads a [relTime in picoseconds, slot, epoch] bound of
// eraHistoryBounds.
func boundFromCBOR(bound []any) (hardfork.Bound, error) {
	if len(bound) != 3 {
		return hardfork.Bound{}, fmt.Errorf("bound has %d fields", len(bound))
	}
	relTime, timeOK := bound[0].(*big.Int)
	slot, slotOK := bound[1].(uint64)
	epoch, epochOK := bound[2].(uint64)
	if !timeOK || !slotOK || !epochOK {
		return hardfork.Bound{}, fmt.Errorf(
			"bound %v has unexpected types", bound,
		)
	}
	return hardfork.Bound{
		RelativeTime: picosecondsToDuration(relTime),
		Slot:         slot,
		Epoch:        epoch,
	}, nil
}

// eraHistoryBounds computes the bounds of each era up to the current one and,
// when its transition is known, its successor, indexed by era position in the
// shape. An era left with a nil start is not in the history. It also returns
// the current era's position.
func (ls *LedgerState) eraHistoryBounds(
	ctx context.Context,
	txn ledgerdb.Txn,
	acquiredTransition ...hardfork.TransitionInfo,
) ([]eraBoundData, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	// Read the tip, current era, and transition info from the lock-free
	// snapshots so this (potentially slow) DB-querying path never contends
	// with the ledger write lock.
	consensusState, tipState := ls.loadStateSnapshots()
	tipSlot := tipState.currentTip.Point.Slot
	currentEraId := consensusState.currentEra.Id
	transitionInfo := consensusState.transitionInfo
	if len(acquiredTransition) > 0 {
		transitionInfo = acquiredTransition[0]
	}
	if txn != nil {
		// A QueryView describes the tip and era it froze. The transition
		// forecast is captured by QueryView because it has no stored form.
		tip, err := ls.ledgerDB().GetTip(txn)
		if err != nil {
			return nil, 0, err
		}
		tipSlot = tip.Point.Slot
		row, err := ls.snapshotEpoch(txn, QueryPoint{})
		if err != nil {
			return nil, 0, err
		}
		if row != nil {
			currentEraId = row.EraId
		}
	}

	shape := ls.eraShape()
	if len(shape.Eras) == 0 {
		return nil, 0, errors.New("era history: shape unavailable")
	}
	activeEras := ls.eraList()
	if len(shape.Eras) != len(activeEras) {
		return nil, 0, fmt.Errorf(
			"era history: shape has %d eras, active era table has %d",
			len(shape.Eras), len(activeEras),
		)
	}

	currentIdx, ok := shape.EraIndex(currentEraId)
	if !ok {
		return nil, 0, fmt.Errorf(
			"era history: current era %d is absent from shape",
			currentEraId,
		)
	}
	hasKnownSuccessor := transitionInfo.State == hardfork.TransitionKnown &&
		currentIdx+1 < len(shape.Eras)
	perEraLen := currentIdx + 1
	if hasKnownSuccessor {
		perEraLen++
	}
	perEra := make([]eraBoundData, perEraLen)
	timespan := big.NewInt(0)

	// The rows are sparse across an empty epoch, so an era's epochs are
	// counted from its bounds and not from the rows alone: epochs between two
	// rows are priced at their era's geometry, and the boundary between eras is
	// the transition epoch, so that every End equals the next era's Start.
	allEpochs, dbErr := ls.ledgerDB().GetEpochs(txn)
	if dbErr != nil {
		return nil, 0, dbErr
	}
	eraEpochs := make([][]models.Epoch, currentIdx+1)
	for _, epoch := range allEpochs {
		if i, ok := shape.EraIndex(epoch.EraId); ok && i <= currentIdx {
			eraEpochs[i] = append(eraEpochs[i], epoch)
		}
	}
	var gapStart []any
	for i, entry := range shape.Eras[:currentIdx+1] {
		eraDesc := activeEras[i]
		epochs := eraEpochs[i]
		perEra[i].epochs = epochs
		if len(epochs) == 0 {
			continue
		}

		firstEp := epochs[0]
		perEra[i].start = []any{
			new(big.Int).Set(timespan),
			firstEp.StartSlot,
			firstEp.EpochId,
		}
		nextEpoch := firstEp.EpochId
		if gapStart != nil {
			perEra[i].start = gapStart
			nextEpoch = gapStart[2].(uint64)
			gapStart = nil
		}
		for _, ep := range epochs {
			epPc := epochPicoseconds(ep.SlotLength, ep.LengthInSlots)
			if ep.EpochId > nextEpoch {
				timespan.Add(timespan, new(big.Int).Mul(
					epPc, new(big.Int).SetUint64(ep.EpochId-nextEpoch),
				))
			}
			timespan.Add(timespan, epPc)
			nextEpoch = ep.EpochId + 1
		}

		if i == currentIdx {
			// Defer End to the BuildSummary step below.
			continue
		}

		// Past era: default End = (accumulated timespan, lastEp end, epoch+1).
		lastEp := epochs[len(epochs)-1]
		endSlot, slotErr := checkedSlotAdd(
			lastEp.StartSlot,
			uint64(lastEp.LengthInSlots),
		)
		if slotErr != nil {
			return nil, 0, fmt.Errorf(
				"epoch %d (start=%d, length=%d): %w",
				lastEp.EpochId, lastEp.StartSlot, lastEp.LengthInSlots, slotErr,
			)
		}
		perEra[i].end = []any{
			new(big.Int).Set(timespan),
			endSlot,
			lastEp.EpochId + 1,
		}
		// The next era's first row is not the epoch after this era's last, so
		// an epoch lies between them, and the boundary is the transition epoch.
		if next := firstNonEmptyAfter(eraEpochs, i); next != nil &&
			next[0].EpochId != lastEp.EpochId+1 {
			before := make([]models.Epoch, 0, len(allEpochs))
			for _, ep := range allEpochs {
				if ep.EpochId <= lastEp.EpochId {
					before = append(before, ep)
				}
			}
			transition, tErr := eraTransitionEpoch(shape, nil, before, next[0])
			if tErr != nil {
				return nil, 0, tErr
			}
			epPc := epochPicoseconds(lastEp.SlotLength, lastEp.LengthInSlots)
			timespan.Add(timespan, new(big.Int).Mul(
				epPc, new(big.Int).SetUint64(transition-lastEp.EpochId-1),
			))
			boundSlot := lastEp.StartSlot +
				(transition-lastEp.EpochId)*uint64(lastEp.LengthInSlots)
			perEra[i].end = []any{
				new(big.Int).Set(timespan), boundSlot, transition,
			}
			// An era between the two with no rows of its own is not zero-length
			// for want of rows: a jump across empty epochs stores only its
			// target, so the era runs to its own scheduled transition. One
			// without a scheduled epoch ends where it starts, as the boundary
			// that reached the next era translated through it at once.
			// Shelley-based eras share the next era's epoch geometry.
			cursorEpoch, cursorSlot := transition, boundSlot
			nextPc := epochPicoseconds(next[0].SlotLength, next[0].LengthInSlots)
			for k := i + 1; len(eraEpochs[k]) == 0; k++ {
				start := []any{new(big.Int).Set(timespan), cursorSlot, cursorEpoch}
				endEpoch := cursorEpoch
				if trigger := shape.Eras[k].NextEraTrigger; trigger.Kind ==
					hardfork.TriggerAtEpoch {
					endEpoch = min(max(trigger.Epoch, cursorEpoch), next[0].EpochId)
				}
				timespan.Add(timespan, new(big.Int).Mul(
					nextPc, new(big.Int).SetUint64(endEpoch-cursorEpoch),
				))
				cursorSlot += (endEpoch - cursorEpoch) * uint64(next[0].LengthInSlots)
				cursorEpoch = endEpoch
				perEra[k].start = start
				perEra[k].end = []any{
					new(big.Int).Set(timespan), cursorSlot, cursorEpoch,
				}
			}
			gapStart = []any{
				new(big.Int).Set(timespan), cursorSlot, cursorEpoch,
			}
			continue
		}

		// Transition-epoch detection: a past era whose last epoch's pparams
		// already carry a later-era protocol version is a TransitionKnown
		// window that completed. The confirmed boundary is at lastEp.StartSlot,
		// not lastEp.StartSlot + length; roll back timespan accordingly so the
		// next era's Start.relTime stays contiguous.
		//
		// A scheduled hard fork names its boundary epoch, so the parameters'
		// version says nothing about where the era ends: the era has run into
		// its transition only when it stores the scheduled epoch itself.
		if eraDesc.DecodePParamsFunc == nil {
			continue
		}
		if entry.NextEraTrigger.Kind == hardfork.TriggerAtEpoch {
			if lastEp.EpochId < entry.NextEraTrigger.Epoch {
				continue
			}
		} else {
			pp, ppErr := ls.loadPersistedProtocolParameters(
				lastEp.EpochId, eraDesc, txn,
			)
			if ppErr != nil {
				return nil, 0, fmt.Errorf(
					"getting pparams for epoch %d: %w", lastEp.EpochId, ppErr,
				)
			}
			if pp == nil {
				continue
			}
			ver, verErr := GetProtocolVersion(pp)
			if verErr != nil {
				return nil, 0, fmt.Errorf(
					"extracting protocol version for epoch %d: %w",
					lastEp.EpochId, verErr,
				)
			}
			pparamsEraId, ok := ls.eraForVersion(ver.Major)
			if !ok || pparamsEraId <= entry.EraID {
				continue
			}
		}
		epPc := epochPicoseconds(lastEp.SlotLength, lastEp.LengthInSlots)
		perEra[i].end = []any{
			new(big.Int).Sub(timespan, epPc),
			lastEp.StartSlot,
			lastEp.EpochId,
		}
		// In-place Sub so a later Add on timespan doesn't corrupt the value
		// already stored in perEra[i].end[0].
		timespan.Sub(timespan, epPc)
	}

	// Compute the current era's End via hardfork.BuildSummary, mirroring the
	// Haskell HFC TransitionKnown/Unknown/Impossible semantics.
	if perEra[currentIdx].start != nil {
		end, err := ls.currentEraEnd(
			shape, perEra[currentIdx], currentIdx, tipSlot, transitionInfo,
		)
		if err != nil {
			return nil, 0, err
		}
		perEra[currentIdx].end = end

		if hasKnownSuccessor {
			boundedEnd, ok := end.([]any)
			if !ok {
				return nil, 0, errors.New(
					"hardfork: known transition has unbounded current era",
				)
			}
			successor, err := eraHistorySuccessor(
				shape, currentIdx+1, boundedEnd, tipSlot,
			)
			if err != nil {
				return nil, 0, err
			}
			perEra[currentIdx+1] = successor
		}
	}

	fillZeroLengthEras(perEra[:currentIdx+1])
	return perEra, currentIdx, nil
}

// boundCBOR encodes a [relTime, slot, epoch] bound as consensus serialises
// Bound: [relTime, slot, epoch, perasRound], with perasRound the next Peras
// round at the bound. The reference decoder still accepts three fields, but
// the node writes four.
func boundCBOR(bound []any, perasRound uint64) []any {
	return append(slices.Clone(bound), perasRound)
}

// eraHistoryPerasRounds returns the next Peras round at the start and at the
// end of each era in perEra, as consensus counts it: zero before the first
// era with Peras, then advanced at each era end by the era's slots over its
// round length. An era without an end leaves the later rounds unset.
func eraHistoryPerasRounds(
	shape hardfork.Shape,
	perEra []eraBoundData,
) (start, end []uint64) {
	start = make([]uint64, len(perEra))
	end = make([]uint64, len(perEra))
	var round uint64
	for i, data := range perEra {
		start[i] = round
		bound, ok := data.end.([]any)
		if data.start == nil || !ok {
			end[i] = round
			continue
		}
		roundLength := shape.Eras[i].Params.PerasRoundLength
		startSlot, _ := data.start[1].(uint64)
		endSlot, _ := bound[1].(uint64)
		if roundLength > 0 && endSlot > startSlot {
			round += (endSlot - startSlot) / roundLength
		}
		end[i] = round
	}
	return start, end
}

// fillZeroLengthEras bounds each era without epoch rows that the chain went
// through in zero length, at the start of the next era with rows: the era
// history is positional, so clients read the n-th summary as era n, and the
// reference node reports a zero-length era with Start equal to End. An era
// between two eras with rows is left unbounded here only when those rows are
// contiguous, so it is always one. An era before the first era with
// rows is one only when that era starts the chain at epoch 0; otherwise the
// rows start after history this node does not hold, such as below a ledger
// state import, and the era is left out rather than given bounds it may not
// have had.
func fillZeroLengthEras(perEra []eraBoundData) {
	var next []any
	for i := len(perEra) - 1; i >= 0; i-- {
		if perEra[i].start != nil {
			next = perEra[i].start
			continue
		}
		if next == nil {
			continue
		}
		leading := true
		for _, earlier := range perEra[:i] {
			if earlier.start != nil {
				leading = false
				break
			}
		}
		if leading && next[2] != uint64(0) {
			continue
		}
		perEra[i].start = cloneEraBound(next)
		perEra[i].end = cloneEraBound(next)
	}
}

// cloneEraBound copies a [relTime, slot, epoch] bound so two summaries never
// share its relTime.
func cloneEraBound(bound []any) []any {
	out := slices.Clone(bound)
	if rel, ok := bound[0].(*big.Int); ok {
		out[0] = new(big.Int).Set(rel)
	}
	return out
}

// currentEraEnd computes the open era's End tuple (picosecondRelTime, slot,
// epoch) from the HFC Summary.
// firstNonEmptyAfter returns the first non-empty era's rows after index i.
func firstNonEmptyAfter(eraEpochs [][]models.Epoch, i int) []models.Epoch {
	for _, rows := range eraEpochs[i+1:] {
		if len(rows) > 0 {
			return rows
		}
	}
	return nil
}

func (ls *LedgerState) currentEraEnd(
	shape hardfork.Shape,
	era eraBoundData,
	idx int,
	tipSlot uint64,
	ti hardfork.TransitionInfo,
) (any, error) {
	firstEp := era.epochs[0]
	startRel, ok := era.start[0].(*big.Int)
	if !ok {
		return nil, fmt.Errorf(
			"current era start[0] has unexpected type %T", era.start[0],
		)
	}
	// BuildSummary cannot bound a TransitionImpossible era whose final
	// safe zone is zero. The confirmed epoch history still supplies a finite
	// end for the era reached so far.
	if ti.State == hardfork.TransitionImpossible &&
		shape.Eras[idx].Params.SafeZoneSlots == 0 {
		lastEp := era.epochs[len(era.epochs)-1]
		endSlot, err := checkedSlotAdd(
			lastEp.StartSlot,
			uint64(lastEp.LengthInSlots),
		)
		if err != nil {
			return nil, fmt.Errorf(
				"current era epoch %d (start=%d, length=%d): %w",
				lastEp.EpochId, lastEp.StartSlot, lastEp.LengthInSlots, err,
			)
		}
		// Priced from the slots the era spans rather than from its rows, which
		// omit any epoch that was empty.
		startSlot, _ := era.start[1].(uint64)
		endRel := new(big.Int).Mul(
			new(big.Int).SetUint64(endSlot-startSlot),
			new(big.Int).Mul(
				new(big.Int).SetUint64(uint64(lastEp.SlotLength)),
				big.NewInt(1_000_000_000),
			),
		)
		endRel.Add(endRel, startRel)
		return []any{endRel, endSlot, lastEp.EpochId + 1}, nil
	}

	curr := hardfork.EraSummary{
		EraID: shape.Eras[idx].EraID,
		Start: hardfork.Bound{
			RelativeTime: picosecondsToDuration(startRel),
			Slot:         firstEp.StartSlot,
			Epoch:        firstEp.EpochId,
		},
		Params: shape.Eras[idx].Params,
	}
	summ, err := hardfork.BuildSummary(shape, nil, curr, tipSlot, ti)
	if err != nil {
		return nil, err
	}
	endBound := summ.Eras[0].End
	if endBound == nil {
		return nil, nil
	}
	return []any{
		durationToPicoseconds(endBound.RelativeTime),
		endBound.Slot,
		endBound.Epoch,
	}, nil
}

func eraHistorySuccessor(
	shape hardfork.Shape,
	idx int,
	start []any,
	tipSlot uint64,
) (eraBoundData, error) {
	startRel, ok := start[0].(*big.Int)
	if !ok {
		return eraBoundData{}, fmt.Errorf(
			"successor era start[0] has unexpected type %T", start[0],
		)
	}
	startSlot, ok := start[1].(uint64)
	if !ok {
		return eraBoundData{}, fmt.Errorf(
			"successor era start[1] has unexpected type %T", start[1],
		)
	}
	startEpoch, ok := start[2].(uint64)
	if !ok {
		return eraBoundData{}, fmt.Errorf(
			"successor era start[2] has unexpected type %T", start[2],
		)
	}
	entry := shape.Eras[idx]
	startBound := hardfork.Bound{
		RelativeTime: picosecondsToDuration(startRel),
		Slot:         startSlot,
		Epoch:        startEpoch,
	}
	successor := hardfork.SuccessorEra(
		startBound,
		entry.EraID,
		entry.Params,
		tipSlot,
	)
	end := successor.End
	if end == nil {
		return eraBoundData{
			start: []any{new(big.Int).Set(startRel), startSlot, startEpoch},
		}, nil
	}
	return eraBoundData{
		start: []any{new(big.Int).Set(startRel), startSlot, startEpoch},
		end: []any{
			durationToPicoseconds(end.RelativeTime),
			end.Slot,
			end.Epoch,
		},
	}, nil
}

// eraParamsCBOR encodes p as consensus serialises EraParams:
// [epochSize, slotLengthMs, safeZone, genesisWindow], followed by the Peras
// round length for an era with Peras. A safe zone of n slots is
// StandardSafeZone, [0, n, [0]], whose trailing [0] is the retired
// safe-before-epoch field consensus still writes; zero slots is
// UnsafeIndefiniteSafeZone, [1].
func eraParamsCBOR(p hardfork.EraParams) []any {
	safeZone := []any{uint64(1)}
	if p.SafeZoneSlots > 0 {
		safeZone = []any{uint64(0), p.SafeZoneSlots, []any{uint64(0)}}
	}
	params := []any{
		uint(p.EpochSize),                     // #nosec G115
		uint(p.SlotLength / time.Millisecond), // #nosec G115
		safeZone,
		p.GenesisWindow,
	}
	if p.PerasRoundLength > 0 {
		params = append(params, p.PerasRoundLength)
	}
	return params
}

// durationToPicoseconds converts a time.Duration (ns) to picoseconds as a
// *big.Int, matching the CBOR relTime encoding used by callers.
func durationToPicoseconds(d time.Duration) *big.Int {
	return new(big.Int).Mul(big.NewInt(int64(d)), big.NewInt(1000))
}

// picosecondsToDuration converts a picosecond *big.Int to a time.Duration
// (ns). Loses no precision for inputs produced by epochPicoseconds (which
// are always multiples of 1_000 picoseconds).
func picosecondsToDuration(p *big.Int) time.Duration {
	ns := new(big.Int).Quo(p, big.NewInt(1000))
	return time.Duration(ns.Int64())
}

// queryShelley answers an era-specific query as the reference node's
// QueryIfCurrent does: only in the era of the ledger state at at, with the
// era mismatch for any other Shelley-based era, and with an error, which
// ends the connection, for an era index that has no Shelley-based query.
func (ls *LedgerState) queryShelley(ctx context.Context, query *olocalstatequery.ShelleyQuery,
	at QueryPoint,
	txn ledgerdb.Txn,
	protocolVersion uint16,
) (any, error) {
	queryEra := eras.GetEraById(query.Era)
	if queryEra == nil || queryEra.Id == eras.ByronEraDesc.Id {
		// The reference node has no Shelley-based query to decode at this
		// era index, so it fails the decode and closes the connection
		// rather than answer.
		return nil, fmt.Errorf(
			"shelley-based query for era index %d, which has none",
			query.Era,
		)
	}
	ledgerEra, err := ls.queryLedgerEra(ctx, at, txn)
	if err != nil {
		return nil, err
	}
	if queryEra.Id != ledgerEra.Id {
		return eraMismatchResult(queryEra, ledgerEra), nil
	}
	return ls.queryShelleyLeaf(
		withQueryEra(ctx, ledgerEra), query.Query, at, txn, protocolVersion,
	)
}

// errNoLedgerEra is queryLedgerEra's error for a ledger that has published no
// state, which has no era to report.
var errNoLedgerEra = errors.New("ledger era unavailable: no state published")

// queryLedgerEra is the era of the ledger state a query at at reads, the
// era GetCurrentEra reports for it.
func (ls *LedgerState) queryLedgerEra(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
) (*eras.EraDesc, error) {
	// GetCurrentEra falls back to the published consensus state when no
	// epoch record covers the tip; a ledger that has published none, which
	// only a bare test ledger lacks, has no era to report.
	if !at.pinned() && ls.loadConsensusSnapshot() == nil {
		row, err := ls.snapshotEpoch(txn, at)
		if err != nil {
			return nil, err
		}
		if row == nil {
			return nil, errNoLedgerEra
		}
	}
	current, err := ls.queryHardForkWithTransition(
		ctx,
		&olocalstatequery.HardForkQuery{
			Query: &olocalstatequery.HardForkCurrentEraQuery{},
		},
		at,
		txn,
		nil,
	)
	if err != nil {
		return nil, err
	}
	id, ok := current.(uint)
	if !ok {
		return nil, fmt.Errorf("current era has unexpected type %T", current)
	}
	era := eras.GetEraById(id)
	if era == nil {
		return nil, fmt.Errorf("current era %d is unknown", id)
	}
	return era, nil
}

// eraMismatchResult is the reference node's reply to an era-specific query
// whose era is not the ledger's: the Left of QueryIfCurrent's EitherMismatch,
// a two-element array of the query's era and the ledger's, each as
// [era index, era name]. An answer is the one-element Right instead, so a
// client tells the two apart by length.
func eraMismatchResult(queryEra, ledgerEra *eras.EraDesc) any {
	return []any{
		[]any{queryEra.Id, queryEra.Name},
		[]any{ledgerEra.Id, ledgerEra.Name},
	}
}

// queryShelleyLeaf dispatches a decoded Shelley block-query leaf and returns
// its result in the single-element MsgResult wire form (`[]any{value}`). It
// is shared by queryShelley and by the GetCBOR combinator handler, which
// re-runs the wrapped inner query through it. at is Query's pinned point
// (Slot 0 = live).
//
// Point-pinning coverage audit (every case below, classified):
//
// Honors at today: ShelleyStakeDistributionQuery and
// ShelleyStakeDistribution2Query (via liveStakeDistribution, reconstructing
// pool stake as of at.Slot, with a circulating-supply denominator resolved
// historically via GetNetworkStateAsOfSlot), ShelleyPoolDistrQuery and
// ShelleyPoolDistr2Query (via PoolStakeDistribution, resolving at to its
// epoch and reading that epoch's persisted mark snapshot), ShelleyCurrentProtocolParamsQuery
// (queryShelleyCurrentProtocolParams, answered from the live snapshot when
// at's epoch matches the live tip's, otherwise from that epoch's persisted
// pparams row when one was recorded -- see its doc comment),
// ShelleyEpochNoQuery (queryShelleyEpochNo, unconditionally safe: epoch
// records are never pruned and carry no other coupled state),
// ShelleyUtxoByTxinQuery (queryShelleyUtxoByTxIn, resolving each requested
// ref in the live UTxO set's view of at -- safe back to the set's journal
// floor, rejected with ErrUtxoAsOfUnavailable beyond it; the node-parity
// incremental mode is the real caller this closes a gap for), and
// ShelleyUtxoWholeQuery (queryShelleyUtxoWhole, same AddedSlot/DeletedSlot
// predicate as ShelleyUtxoByTxinQuery applied to the whole table via
// IterateUtxosAsOf instead of a bounded ref list, and the same
// journal floor -- unlike a per-ref lookup this has no indexed
// shortcut, so a pinned call costs a full-table scan; accepted deliberately,
// since node-parity's periodic full checks were reporting a spurious UTxO
// "divergence" on essentially every run that took long enough for the live tip
// to move during the walk before this closed the gap -- confirmed live against
// a real Preview cardano-node, every flagged row's own AddedSlot was strictly
// after the pinned slot), ShelleyUtxoByAddressQuery
// (queryShelleyUtxoByAddress, the live UTxO set's view as of at, read through
// its output index), ShelleyAccountStateQuery (queryShelleyAccountState,
// the network_state row in effect at at.Slot), ShelleyStakeSnapshotsQuery
// (queryShelleyStakeSnapshots, the mark/set/go rows of at's epoch, rejected
// once the go snapshot leaves the pool-snapshot retention window, with the
// PV11 zero-pool rule taken from that epoch's persisted protocol parameters),
// ShelleyStakePoolsQuery (queryShelleyStakePools, the pools active at
// at.Slot through GetActivePoolKeyHashesAtSlot), and
// ShelleyStakeDelegDepositsQuery (queryShelleyStakeDelegDeposits, each
// credential's latest registration event at or before at.Slot, or its
// snapshot import baseline when that is at least as new),
// ShelleyFilteredDelegationAndRewardAccountsQuery and
// ShelleyFilteredVoteDelegateesQuery (both through
// GetAccountsByCredentialAtSlot: the accounts registered at at.Slot with the
// pool, DRep and reward balance they held), ShelleyDRepStateQuery
// (queryShelleyDRepStateAt: the DReps registered at at.Slot with the anchor,
// expiry and deposit they had, from certificates and drep_expiry_history, and
// their delegators as GetAccountsByCredentialAtSlot reads accounts), and
// ShelleyGetProposalsQuery (the proposals and votes as at's epoch began, from
// the lifecycle and vote slots, a vote changed since read through the state
// journal), ShelleyDRepStakeDistrQuery and ShelleySPOStakeDistrQuery (read
// from the governance boundary snapshot of at's epoch as the chain stood at
// at.Slot), ShelleyStakePoolDefaultVoteQuery
// (the pool registration effective at at and the reward account as
// GetAccountsByCredentialAtSlot reads it), and
// ShelleyLeiosCommitteeQuery (queryShelleyLeiosCommittee: the committees of
// at's epoch and the next, each built from persisted per-epoch snapshots),
// ShelleyDebugChainDepStateQuery (queryShelleyDebugChainDepState: the epoch
// rows of at's epoch, the nonce fold stopped at at.Slot, the lab from the
// acquired block's parent hash, and the op-cert counters observed at or
// before at.Slot). Pool and stake certificate rows, the import baseline, the
// reward journal, DRep certificates and expiry history, proposal lifecycle
// slots, vote history, epoch rows and op-cert rows are removed only by
// rollback, so none of these needs a retention floor; for a point older than
// the three epochs of block nonce rows kept, the nonce fold recomputes from
// the stored blocks.
//
// Also honors at: ShelleyLedgerTipQuery (answers at itself when pinned),
// ShelleyProposedProtocolParamsUpdatesQuery (resolves at's era like
// HardForkCurrentEraQuery: an empty map from Conway on, refused earlier),
// ShelleyStakePoolParamsQuery (queryShelleyStakePoolParams) and
// ShelleyPoolStateQuery (queryShelleyPoolState): the pool registrations added
// at or before at.Slot in the epoch containing it, plus, for pool state, the
// retirements and deposits as of that slot. Pool registration and retirement
// rows are removed only by rollback, so neither needs a retention floor; a
// point no epoch record covers is refused with ErrHistoricalStateUnavailable.
//
// Intentionally live-only, not a gap: ShelleyGenesisConfigQuery
// (genesis is an immutable chain-wide constant with no historical variant),
// ShelleyRewardProvenanceQuery (a constant: the reference answers the
// ledger's default provenance whatever the state).
//
// Not point-aware, real gap: ShelleyStakePoolStateQuery reads live pool
// registration and delegation rows, and delegations carry no per-point
// history to read back.
//
// ShelleyNonMyopicMemberRewardsQuery and ShelleyRewardInfoPoolsQuery rank pools
// from the retained per-pool likelihood history and last boundary's reward
// state. They answer at the acquired point when that history is complete and
// fail with ErrQueryNotAnswered when it is not.
//
// Read as a rollback to at would leave the live UTxO set: ShelleyGovStateQuery
// (queryShelleyGovState), ShelleyConstitutionQuery, ShelleyGetRatifyStateQuery,
// ShelleyFuturePParamsQuery, ShelleyCommitteeMembersStateQuery and, when it
// lists every registered account, ShelleyDRepDelegationsQuery. The committee,
// constitution, enacted roots, DRep dormancy counter and accounts are read
// through the set's state journal (readSetAsOf), and a point the journal no
// longer reaches is refused with ErrHistoricalStateUnavailable. The proposals
// are read from their lifecycle slots and the votes as GetProposals reads
// them. At the current tip the live state answers. Before Conway,
// ShelleyGovStateQuery answers the Shelley governance state instead
// (queryClassicGovState), read from the stored update proposals and the
// protocol parameters at the point. ShelleyGetLedgerPeerSnapshotQuery
// (queryLedgerPeerSnapshot) reports at with the pools active at at.Slot, their
// registrations effective there and the pool distribution of at's epoch.
//
// Not answered, so the call fails with ErrQueryNotAnswered:
// ShelleyDebugEpochStateQuery and ShelleyDebugNewEpochStateQuery, which return
// the whole epoch state in the ledger's encoding; ShelleyGovStateQuery from
// Conway on when the DRep dormancy streak of its boundary is not known;
// ShelleySPOStakeDistrQuery, and ShelleyGovStateQuery from Conway on, when a
// proposal was pending at a boundary that did not record the pool
// distribution with its deposit; and the queries reading the
// governance boundary snapshot when the live UTxO set does not hold it. Also
// not answered, with an unsupported-query error: ShelleyStakePoolStateQuery on
// every network but the Leios prototype's
// (LedgerStateConfig.StakePoolStateQuery).
//
// Not applicable: ShelleyCborQuery (a combinator, not a leaf query --
// forwards at to whatever it wraps).
func (ls *LedgerState) queryShelleyLeaf(ctx context.Context, query any,
	at QueryPoint,
	txn ledgerdb.Txn,
	protocolVersion uint16,
) (any, error) {
	switch q := query.(type) {
	case *olocalstatequery.ShelleyCborQuery:
		return ls.queryShelleyCbor(ctx, q, at, txn, protocolVersion)
	case *olocalstatequery.ShelleyEpochNoQuery:
		return ls.queryShelleyEpochNo(ctx, at, txn)
	case *olocalstatequery.ShelleyCurrentProtocolParamsQuery:
		return ls.queryShelleyCurrentProtocolParams(ctx, at, txn)
	case *olocalstatequery.ShelleyGenesisConfigQuery:
		return ls.queryShelleyGenesisConfig(ctx, protocolVersion)
	case *olocalstatequery.ShelleyUtxoByAddressQuery:
		return ledgerMapsReply(ls.queryShelleyUtxoByAddress(q.Addrs, at, txn))
	case *olocalstatequery.ShelleyUtxoByTxinQuery:
		return ledgerMapsReply(ls.queryShelleyUtxoByTxIn(q.TxIns, at, txn))
	case *olocalstatequery.ShelleyFilteredDelegationAndRewardAccountsQuery:
		return ledgerFilteredDelegationsReply(
			ls.queryShelleyFilteredDelegationAndRewardAccounts(
				ctx,
				q.Creds.Items(),
				at,
				txn,
			),
		)
	case *olocalstatequery.ShelleyStakeDelegDepositsQuery:
		return ledgerCredentialMapReply[olocalstatequery.StakeDelegDepositsResult](
			ls.queryShelleyStakeDelegDeposits(ctx, q.Creds.Items(), at, txn),
		)
	case *olocalstatequery.ShelleyGetLedgerPeerSnapshotQuery:
		return ls.queryLedgerPeerSnapshot(ctx, q, at, txn)
	case *olocalstatequery.ShelleyStakePoolsQuery:
		return ls.queryShelleyStakePools(ctx, at, txn)
	case *olocalstatequery.ShelleyDRepStateQuery:
		return ledgerDRepStateReply(
			ls.queryShelleyDRepState(ctx, q.Credentials.Items(), at, txn),
		)
	case *olocalstatequery.ShelleyAccountStateQuery:
		return ls.queryShelleyAccountState(ctx, at, txn)
	case *olocalstatequery.ShelleyStakeSnapshotsQuery:
		return ledgerMapsReply(ls.queryShelleyStakeSnapshots(ctx, q, at, txn))
	case *olocalstatequery.ShelleyFilteredVoteDelegateesQuery:
		return ledgerCredentialMapReply[olocalstatequery.FilteredVoteDelegateesResult](
			ls.queryShelleyFilteredVoteDelegatees(
				ctx,
				q.Credentials.Items(),
				at,
				txn,
			),
		)
	case *olocalstatequery.ShelleyGetProposalsQuery:
		return ledgerProposalsReply(
			ls.queryShelleyGetProposals(ctx, q.ActionIds.Items(), at, txn),
		)
	case *olocalstatequery.ShelleyGovStateQuery:
		return ls.queryShelleyGovState(ctx, at, txn)
	case *olocalstatequery.ShelleyDebugChainDepStateQuery:
		return ls.queryShelleyDebugChainDepState(ctx, at, txn)
	case *olocalstatequery.ShelleyPoolDistr2Query:
		return ledgerMapsReply(ls.queryShelleyPoolDistr2(ctx, q, at, txn))
	case *olocalstatequery.ShelleyPoolDistrQuery:
		return ledgerMapsReply(ls.queryShelleyPoolDistr(ctx, q, at, txn))
	case *olocalstatequery.ShelleyStakeDistributionQuery:
		return ledgerMapsReply(ls.queryShelleyStakeDistribution(ctx, at, txn))
	case *olocalstatequery.ShelleyStakeDistribution2Query:
		return ledgerMapsReply(ls.queryShelleyStakeDistribution2(ctx, at, txn))
	case *olocalstatequery.ShelleyUtxoWholeQuery:
		return ls.queryShelleyUtxoWhole(ctx, at, txn)
	case *olocalstatequery.ShelleyLedgerTipQuery:
		return ls.queryShelleyLedgerTip(at)
	case *olocalstatequery.ShelleyProposedProtocolParamsUpdatesQuery:
		return ls.queryShelleyProposedProtocolParamsUpdates(ctx, q, at, txn)
	case *olocalstatequery.ShelleyStakePoolParamsQuery:
		return ledgerMapsReply(ls.queryShelleyStakePoolParams(
			ctx,
			q.PoolIds.Items(),
			at,
			txn,
		))
	case *olocalstatequery.ShelleyStakePoolStateQuery:
		// Only the Leios prototype answers GetStakePoolState; elsewhere it is
		// unsupported like any other query dingo does not implement.
		if !ls.config.StakePoolStateQuery {
			return nil, fmt.Errorf("unsupported query type: %T", q)
		}
		return ledgerMapsReply(
			ls.queryShelleyStakePoolState(ctx, q, at, txn),
		)
	case *olocalstatequery.ShelleyLeiosCommitteeQuery:
		// Only the Leios prototype answers GetLeiosCommittee; elsewhere it is
		// unsupported like any other query dingo does not implement.
		if ls.config.LeiosCommittee == nil {
			return nil, fmt.Errorf("unsupported query type: %T", q)
		}
		return ls.queryShelleyLeiosCommittee(ctx, at, txn)
	case *olocalstatequery.ShelleyRewardProvenanceQuery:
		return ls.queryShelleyRewardProvenance(ctx, at, txn)
	case *olocalstatequery.ShelleyPoolStateQuery:
		return ledgerMapsReply(ls.queryShelleyPoolState(ctx, q, at, txn))
	case *olocalstatequery.ShelleyNonMyopicMemberRewardsQuery:
		return ls.queryShelleyNonMyopicMemberRewards(ctx, q, at, txn)
	case *olocalstatequery.ShelleyRewardInfoPoolsQuery:
		return ledgerMapsReply(ls.queryShelleyRewardInfoPools(ctx, at, txn))
	case *olocalstatequery.ShelleyConstitutionQuery:
		return ls.queryShelleyConstitution(ctx, at, txn)
	case *olocalstatequery.ShelleyDRepStakeDistrQuery:
		return ls.queryShelleyDRepStakeDistr(ctx, q.DReps.Items(), at, txn)
	case *olocalstatequery.ShelleySPOStakeDistrQuery:
		return ls.queryShelleySPOStakeDistr(ctx, q.PoolIds.Items(), at, txn)
	case *olocalstatequery.ShelleyGetRatifyStateQuery:
		return ls.queryShelleyRatifyState(ctx, at, txn)
	case *olocalstatequery.ShelleyFuturePParamsQuery:
		return ls.queryShelleyFuturePParams(ctx, at, txn)
	case *olocalstatequery.ShelleyStakePoolDefaultVoteQuery:
		return ls.queryShelleyStakePoolDefaultVote(ctx, q.PoolId, at, txn)
	case *olocalstatequery.ShelleyMaxMajorProtocolVersionQuery:
		return ls.queryShelleyMaxMajorProtocolVersion()
	case *olocalstatequery.ShelleyCommitteeMembersStateQuery:
		return ls.queryShelleyCommitteeMembersState(ctx, q, at, txn)
	case *olocalstatequery.ShelleyDRepDelegationsQuery:
		return ls.queryShelleyDRepDelegations(ctx, q.DReps.Items(), at, txn)
	case *olocalstatequery.ShelleyDebugEpochStateQuery:
		return nil, queryNotAnswered("DebugEpochState", missingEpochState)
	case *olocalstatequery.ShelleyDebugNewEpochStateQuery:
		return nil, queryNotAnswered("DebugNewEpochState", missingEpochState)
	default:
		return nil, fmt.Errorf("unsupported query type: %T", q)
	}
}

// queryShelleyProposedProtocolParamsUpdates answers GetProposedPParamsUpdates
// with an empty map when the acquired point is in Conway or later: Conway
// replaced update proposals with governance actions, so the ledger holds none
// to report. Earlier eras do carry proposals, which this query does not read,
// so a point in one of them is refused.
func (ls *LedgerState) queryShelleyProposedProtocolParamsUpdates(
	ctx context.Context,
	q *olocalstatequery.ShelleyProposedProtocolParamsUpdatesQuery,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	eraID, err := ls.queryHardFork(
		ctx,
		&olocalstatequery.HardForkQuery{
			Query: &olocalstatequery.HardForkCurrentEraQuery{},
		},
		at,
		txn,
	)
	if err != nil {
		return nil, err
	}
	if id, ok := eraID.(uint); !ok || id < eras.ConwayEraDesc.Id {
		return nil, fmt.Errorf("unsupported query type: %T", q)
	}
	return []any{map[any]any{}}, nil
}

// queryShelleyCbor answers the GetCBOR query combinator. It runs the wrapped
// inner query and returns its result re-encoded as raw serialised CBOR
// (CBOR-in-CBOR, tag 24), matching cardano-node. cardano-cli wraps several
// queries this way (e.g. `query stake-snapshot`), so the whole class of
// GetCBOR-wrapped queries flows through here.
func (ls *LedgerState) queryShelleyCbor(ctx context.Context, q *olocalstatequery.ShelleyCborQuery,
	at QueryPoint,
	txn ledgerdb.Txn,
	protocolVersion uint16,
) (any, error) {
	inner, err := ls.queryShelleyLeaf(ctx, q.Query, at, txn, protocolVersion)
	if err != nil {
		return nil, err
	}
	if bounded, ok := inner.(*utxoWholeResult); ok {
		return []any{cbor.Tag{
			Number:  cbor.CborTagCbor,
			Content: bounded.bareResult(),
		}}, nil
	}
	// The snapshot handler answers with the bare snapshot, which the server
	// wraps for the direct reply, so it is already GetCBOR's tag-24 content.
	// The server's SRV-relay filter for NtC before v22 does not apply here:
	// consensus encodes a GetCBOR result at the newest NtC version.
	if snapshot, ok := inner.(olocalstatequery.LedgerPeerSnapshotResult); ok {
		encoded, err := cbor.Encode(snapshot)
		if err != nil {
			return nil, err
		}
		return []any{cbor.Tag{Number: cbor.CborTagCbor, Content: encoded}}, nil
	}
	// A handler's []any{value} is the one-element era result wrapper of the
	// direct reply; GetCBOR's tag-24 content is the bare result inside it,
	// so a single value is unwrapped. GetStakeSnapshots is pinned to
	// cardano-node wire bytes by TestQueryStakeSnapshotSpecificPool, and
	// GetPoolDistr2/GetStakeDistribution2 to the ledger PoolDistr layout,
	// [pool map, total active stake], by TestQueryShelleyPoolDistr2_ViaGetCBOR
	// and TestQueryShelleyStakeDistribution2_ViaGetCBORBytes. The legacy
	// GetStakeDistribution and GetPoolDistr both answer with the consensus
	// PoolDistr newtype, whose CBOR is the bare pool map, pinned by
	// TestQueryShelleyStakeDistribution_ViaGetCBOR and
	// TestQueryShelleyPoolDistr_ViaGetCBOR.
	values, ok := inner.([]any)
	if !ok || len(values) == 0 {
		return nil, fmt.Errorf(
			"unexpected inner query result shape for GetCBOR: %T",
			inner,
		)
	}
	var content any = values
	if len(values) == 1 {
		content = values[0]
	}
	encoded, err := cbor.Encode(content)
	if err != nil {
		return nil, err
	}
	return []any{cbor.Tag{Number: cbor.CborTagCbor, Content: encoded}}, nil
}

// queryShelleyStakeSnapshots answers GetStakeSnapshots. It returns the
// mark/set/go stake for each requested pool (or every pool with a snapshot
// when the query carries no pool filter) plus the mark/set/go totals.
//
// In Ouroboros the current epoch's boundary snapshot is "mark"; "set" is the
// previous epoch's snapshot and "go" the one before that. Set is the active
// stake used for the current epoch's leader election; go is the snapshot used
// for delayed reward calculation. dingo persists each boundary snapshot under
// type "mark" keyed by its epoch, so set/go for the current epoch are read
// from the mark snapshots at epoch-1 and epoch-2.
func (ls *LedgerState) queryShelleyStakeSnapshots(
	ctx context.Context,
	q *olocalstatequery.ShelleyStakeSnapshotsQuery,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	pools, all := q.PoolFilter()
	consensus := ls.loadConsensusSnapshot()
	epoch := consensus.currentEpoch.EpochId
	var pinnedPParams lcommon.ProtocolParameters
	var row *models.Epoch
	if at.pinned() {
		var release func()
		txn, release = ls.readTxn(ctx, txn)
		defer release()
		var err error
		epoch, pinnedPParams, err = ls.stakeSnapshotsAsOf(consensus, at, txn)
		if err != nil {
			return nil, err
		}
	} else {
		// Taken from the caller's own transaction, before readTxn
		// substitutes one: a QueryView reports the epoch it froze, while
		// the direct path keeps the live epoch.
		var err error
		row, err = ls.snapshotEpoch(txn, QueryPoint{})
		if err != nil {
			return nil, err
		}
		if row != nil {
			epoch = row.EpochId
		}
	}
	// The reference answers from the ledger state's own snapshots, which an
	// empty epoch leaves at the ledger epoch label: its mark is the one
	// captured at the label's boundary, however far the tip's epoch is past it.
	epoch = ledgerEpochLabelInCache(epoch, consensus.epochCache)
	setEpoch, hasSet := priorEpoch(epoch, 1)
	goEpoch, hasGo := priorEpoch(epoch, 2)

	// From protocol version 11, GetStakeSnapshots omits any pool whose
	// mark/set/go stake are all zero, regardless of the reason (unregistered,
	// no delegations, or zero stake) and regardless of whether the pool was
	// explicitly requested (cardano-ledger behavior). Below PV11 an
	// explicitly requested pool is always returned, even with zero stake.
	//
	// The protocol version is the frozen epoch's, so a QueryView that spans
	// a PV11 boundary keeps one pool filter for the whole session.
	omitZeroPools := false
	pparams := pinnedPParams
	if !at.pinned() {
		var err error
		pparams, err = ls.snapshotProtocolParameters(consensus, row, txn)
		if err != nil {
			return nil, err
		}
	}
	if pv, err := GetProtocolVersion(pparams); err == nil {
		omitZeroPools = pv.Major >= 11
	}

	// Read the mark/set/go snapshots under a single read transaction so all
	// three epochs come from one consistent view even if an epoch boundary
	// fires mid-query.
	txn, release := ls.readTxn(ctx, txn)
	defer release()

	// Genesis-seeded Set and Go positions keep reading mark[0] until rotation
	// replaces them, under the rule the reward basis reads them by.
	seeded, err := ls.engine().SeedsGenesisStakeSnapshots(txn)
	if err != nil {
		return nil, err
	}
	if seeded {
		if !hasSet {
			setEpoch, hasSet = 0, true
		}
		if !hasGo {
			goEpoch, hasGo = 0, true
		}
	}

	var poolSnapshots map[ledger.Blake2b224]*olocalstatequery.PoolStakeSnapshot
	if all {
		// Bulk-load each epoch's mark snapshot once (one read per epoch, not
		// one per pool) and report every pool that appears in any of the
		// three: a pool that has retired keeps historical set/go stake that
		// must still be returned, so the pool set is the union of all three
		// snapshots rather than the mark snapshot alone.
		mark, err := ls.markStakeByPool(epoch, true, txn)
		if err != nil {
			return nil, err
		}
		set, err := ls.markStakeByPool(setEpoch, hasSet, txn)
		if err != nil {
			return nil, err
		}
		snapshotGo, err := ls.markStakeByPool(goEpoch, hasGo, txn)
		if err != nil {
			return nil, err
		}
		poolSnapshots = make(
			map[ledger.Blake2b224]*olocalstatequery.PoolStakeSnapshot,
		)
		for _, byPool := range []map[string]uint64{mark, set, snapshotGo} {
			for hash := range byPool {
				key, err := lcommon.NewBlake2b224Checked([]byte(hash))
				if err != nil {
					return nil, fmt.Errorf("pool stake snapshot: %w", err)
				}
				if _, ok := poolSnapshots[key]; ok {
					continue
				}
				markStake, setStake, goStake := mark[hash], set[hash], snapshotGo[hash]
				if omitZeroPools && markStake == 0 && setStake == 0 &&
					goStake == 0 {
					continue
				}
				poolSnapshots[key] = &olocalstatequery.PoolStakeSnapshot{
					StakeMark: markStake,
					StakeSet:  setStake,
					StakeGo:   goStake,
				}
			}
		}
	} else {
		// Read each epoch's requested pools in one batch. This keeps database
		// round trips constant as the caller's filter grows.
		mark, err := ls.markStakeForPools(epoch, pools, txn)
		if err != nil {
			return nil, err
		}
		var set map[string]uint64
		if hasSet {
			set, err = ls.markStakeForPools(setEpoch, pools, txn)
			if err != nil {
				return nil, err
			}
		}
		var snapshotGo map[string]uint64
		if hasGo {
			snapshotGo, err = ls.markStakeForPools(goEpoch, pools, txn)
			if err != nil {
				return nil, err
			}
		}
		poolSnapshots = make(
			map[ledger.Blake2b224]*olocalstatequery.PoolStakeSnapshot,
			len(pools),
		)
		for _, pool := range pools {
			markStake := mark[string(pool[:])]
			setStake := set[string(pool[:])]
			goStake := snapshotGo[string(pool[:])]
			if omitZeroPools && markStake == 0 && setStake == 0 && goStake == 0 {
				continue
			}
			poolSnapshots[ledger.NewBlake2b224(pool[:])] = &olocalstatequery.PoolStakeSnapshot{
				StakeMark: markStake,
				StakeSet:  setStake,
				StakeGo:   goStake,
			}
		}
	}

	markTotal, err := ls.totalActiveStake(epoch, true, txn)
	if err != nil {
		return nil, err
	}
	setTotal, err := ls.totalActiveStake(setEpoch, hasSet, txn)
	if err != nil {
		return nil, err
	}
	goTotal, err := ls.totalActiveStake(goEpoch, hasGo, txn)
	if err != nil {
		return nil, err
	}

	result := olocalstatequery.StakeSnapshotsResult{
		PoolSnapshots:  poolSnapshots,
		TotalStakeMark: markTotal,
		TotalStakeSet:  setTotal,
		TotalStakeGo:   goTotal,
	}
	return []any{result}, nil
}

// stakeSnapshotsAsOf resolves the epoch a pinned GetStakeSnapshots answers
// for and the protocol parameters in force in it, which decide the PV11
// zero-pool rule. The query reads the mark rows of that epoch and the two
// before it, so the oldest of the three must still be inside the pool-snapshot
// retention window; checkAsOfEpochRecency only guarantees the one before.
func (ls *LedgerState) stakeSnapshotsAsOf(
	consensus *consensusSnapshot,
	at QueryPoint,
	txn ledgerdb.Txn,
) (uint64, lcommon.ProtocolParameters, error) {
	epoch, found, err := ls.resolveAsOfEpoch(txn, at)
	if err != nil {
		return 0, nil, err
	}
	if !found {
		return 0, nil, errEpochNotResolved(at)
	}
	liveEpoch, _, err := ls.resolveAsOfEpoch(txn, QueryPoint{})
	if err != nil {
		return 0, nil, err
	}
	if err := checkAsOfEpochRecency(epoch, liveEpoch); err != nil {
		return 0, nil, err
	}
	oldest := epoch
	if goEpoch, ok := priorEpoch(epoch, 2); ok {
		oldest = goEpoch
	} else if setEpoch, ok := priorEpoch(epoch, 1); ok {
		oldest = setEpoch
	}
	if liveEpoch >= stakeSnapshotRetentionEpochs &&
		oldest < liveEpoch-stakeSnapshotRetentionEpochs {
		return 0, nil, fmt.Errorf(
			"%w: GetStakeSnapshots as of epoch %d needs the snapshot of "+
				"epoch %d, below the retained pool-snapshot window "+
				"(rows below epoch %d have been pruned)",
			ErrHistoricalStateUnavailable,
			epoch,
			oldest,
			liveEpoch-stakeSnapshotRetentionEpochs,
		)
	}
	if epoch == consensus.currentEpoch.EpochId {
		return epoch, consensus.currentPParams, nil
	}
	result, err := ls.historicalProtocolParameters(consensus, epoch, at, txn)
	if err != nil {
		return 0, nil, err
	}
	if values, ok := result.([]any); ok && len(values) == 1 {
		if pparams, ok := values[0].(lcommon.ProtocolParameters); ok {
			return epoch, pparams, nil
		}
	}
	return 0, nil, fmt.Errorf(
		"unexpected protocol parameters result %T for epoch %d",
		result,
		epoch,
	)
}

// snapshotTypeMark is the physical snapshot type dingo persists at each
// epoch boundary; set/go are derived from earlier epochs' mark snapshots.
const snapshotTypeMark = "mark"

// priorEpoch returns epoch-n and true when that prior epoch exists, or
// (0, false) when it would underflow (epoch < n) — i.e. the chain does not
// yet have n epochs of snapshot history behind the current one.
func priorEpoch(epoch, n uint64) (uint64, bool) {
	if epoch < n {
		return 0, false
	}
	return epoch - n, true
}

// markStakeByPool bulk-loads the mark snapshot for the given epoch and indexes
// each pool's stake by pool key hash (string). It returns nil when the epoch
// does not exist (exists=false).
func (ls *LedgerState) markStakeByPool(
	epoch uint64,
	exists bool,
	txn ledgerdb.Txn,
) (map[string]uint64, error) {
	if !exists {
		return nil, nil
	}
	snapshots, err := ls.ledgerDB().GetPoolStakeSnapshotsByEpoch(
		epoch,
		snapshotTypeMark,
		txn,
	)
	if err != nil {
		return nil, err
	}
	return stakeByPoolSnapshots(snapshots), nil
}

func stakeByPoolSnapshots(
	snapshots []*models.PoolStakeSnapshot,
) map[string]uint64 {
	byPool := make(map[string]uint64, len(snapshots))
	for _, snapshot := range snapshots {
		byPool[string(snapshot.PoolKeyHash)] = uint64(snapshot.TotalStake)
	}
	return byPool
}

// markStakeForPools reads the mark snapshot for just the pools named, keyed by
// pool key hash the way markStakeByPool keys the whole snapshot.
//
// A pool with no row in the snapshot is left out rather than reported with zero
// stake. The two are different answers: the distribution describes the pools
// the snapshot holds, so a caller naming one it does not hold has to see it
// missing rather than be handed a fraction of zero for a pool the node will
// never elect.
//
// The rows come back in one bounded read rather than a query per pool. Both
// costs are worth avoiding here: reading the whole snapshot to discard most of
// it does work the request did not ask for, while a per-pool loop lets the
// caller's filter length decide how many round trips the node makes.
func (ls *LedgerState) markStakeForPools(
	epoch uint64,
	poolIds []ledger.PoolId,
	txn ledgerdb.Txn,
) (map[string]uint64, error) {
	hashes := make([][]byte, 0, len(poolIds))
	for _, poolId := range poolIds {
		hashes = append(hashes, lcommon.PoolKeyHash(poolId).Bytes())
	}
	snapshots, err := ls.ledgerDB().GetPoolStakeSnapshotsForPools(
		epoch,
		snapshotTypeMark,
		hashes,
		txn,
	)
	if err != nil {
		return nil, err
	}
	byPool := make(map[string]uint64, len(snapshots))
	for _, snapshot := range snapshots {
		byPool[string(snapshot.PoolKeyHash)] = uint64(snapshot.TotalStake)
	}
	return byPool, nil
}

// totalActiveStake returns the total mark-snapshot stake at the given epoch,
// clamped to a minimum of 1.
//
// The three StakeSnapshots totals are decoded by cardano clients as NonZero
// values: cardano-node emits 1 for an empty snapshot total (verified against
// cardano-node 11.0.1 on a fresh devnet, where every pool's set/go stake is 0
// yet the set/go totals are reported as 1). Emitting a literal 0 makes
// cardano-cli fail with "Encountered zero while trying to construct a NonZero
// value". Per-pool stakes are plain Coin and are left un-clamped.
func (ls *LedgerState) totalActiveStake(
	epoch uint64,
	exists bool,
	txn ledgerdb.Txn,
) (uint64, error) {
	if !exists {
		return 1, nil
	}
	total, err := ls.ledgerDB().
		GetTotalActiveStake(epoch, snapshotTypeMark, txn)
	if err != nil {
		return 0, err
	}
	if total == 0 {
		return 1, nil
	}
	return total, nil
}

// totalCirculatingSupply returns the total ADA in circulation, delegated or
// not: MaxLovelaceSupply minus the live reserves pot, clamped to a minimum of
// one for the same NonZero-decode reason totalActiveStake is (see its doc
// comment).
//
// This is a genuinely different total from totalActiveStake, not an
// alternative way to compute the same one. GetPoolDistr2's TotalActiveStake
// really is the sum of delegated stake -- confirmed against the real
// cardano-ledger source (calculatePoolDistr/SnapShot.ssTotalActiveStake,
// IntersectMBO/cardano-ledger) -- and Dingo already gets that right; an
// earlier attempt wrongly "fixed" GetPoolDistr2's
// total to use this instead, which was reverted.
//
// GetStakeDistribution is a different, older query, and a real cardano-node
// answers it with a genuinely different total: captured raw wire bytes
// (not just the decoded Go value) show cardano-node's GetStakeDistribution
// reply encoding each pool's StakeFraction as tag(30)[stake, circulation],
// not tag(30)[stake, sum-of-delegated] -- verified against a live cardano-node
// on a devnet whose genesis deliberately delegates only half its circulating
// supply (a staked and an unstaked genesis address per pool; see
// internal/test/devnet/testnet.yaml), where GetStakeSnapshots independently
// confirmed both nodes agree exactly on the underlying per-pool and
// sum-of-delegated numbers, isolating the divergence to this one query.
//
// Falls back to totalActiveStake's sum-of-delegated total when genesis
// config or live network state is unavailable to read circulation from --
// only true of a LedgerState a test builds by hand rather than one backing a
// running node, which always has both.
//
// asOfSlot, when non-nil, reads reserves as they stood at or before that
// slot (GetNetworkStateAsOfSlot) instead of the always-latest row
// (GetNetworkState) -- what a historical GetStakeDistribution answer needs,
// since network_state already carries one row per slot its reserves/treasury
// actually changed, not just the current value. nil (the live case) is not the
// same as a zero slot: a real historical caller who happens to name slot 0
// still passes a non-nil pointer to it, exactly the same "whole QueryPoint, not
// a bare uint64" caution resolveAsOfEpoch's doc comment explains for other
// pinned-point callers.
//
// circulatingSupplyGenesis (below) decides whether this function reads
// network_state at all -- shared with
// verifyStakeDistributionRetentionOnly's own network_state floor
// (ledger/pool_stake_distribution.go) so the two conditions cannot drift
// apart: an unconditional floor there would reject a point every one of
// this function's real callers would have answered just fine via the
// totalActiveStake fallback below.
func (ls *LedgerState) totalCirculatingSupply(
	epoch uint64,
	asOfSlot *uint64,
	exists bool,
	txn ledgerdb.Txn,
) (uint64, error) {
	fallback := func() (uint64, error) {
		return ls.totalActiveStake(epoch, exists, txn)
	}
	genesis := ls.circulatingSupplyGenesis()
	if genesis == nil {
		return fallback()
	}
	var state *models.NetworkState
	var err error
	if asOfSlot != nil {
		state, err = ls.ledgerDB().GetNetworkStateAsOfSlot(*asOfSlot, txn)
	} else {
		state, err = ls.ledgerDB().GetNetworkState(txn)
	}
	if err != nil {
		return 0, err
	}
	if state == nil {
		if asOfSlot != nil {
			// A pinned lookup found no network_state row at or before
			// asOfSlot: falling back to totalActiveStake here would
			// silently answer with a different, non-equivalent total (see
			// this function's doc comment on why the two are genuinely
			// different numbers) rather than admit the pinned point can't
			// be reconstructed. The live case's fallback below stays --
			// that covers a hand-built LedgerState with no network_state
			// history at all, not a real historical gap.
			return 0, fmt.Errorf(
				"%w: circulating supply as of slot %d cannot be "+
					"reconstructed -- no network_state row exists at or "+
					"before that slot",
				ErrHistoricalStateUnavailable,
				*asOfSlot,
			)
		}
		return fallback()
	}
	reserves := uint64(state.Reserves)
	if reserves > genesis.MaxLovelaceSupply {
		return fallback()
	}
	circulation := genesis.MaxLovelaceSupply - reserves
	if circulation == 0 {
		return 1, nil
	}
	return circulation, nil
}

// circulatingSupplyGenesis returns the genesis config totalCirculatingSupply
// needs to read network_state at all, or nil when it takes its
// totalActiveStake fallback instead -- no CardanoNodeConfig, no
// ShelleyGenesis, or a genesis with no MaxLovelaceSupply, matching only a
// hand-built LedgerState a test constructs rather than one backing a real
// node, which always has both. Shared with
// verifyStakeDistributionRetentionOnly (ledger/pool_stake_distribution.go)
// so its own network_state floor cannot silently drift stricter than what
// totalCirculatingSupply itself actually requires.
func (ls *LedgerState) circulatingSupplyGenesis() *gshelley.ShelleyGenesis {
	if ls.config.CardanoNodeConfig == nil {
		return nil
	}
	genesis := ls.config.CardanoNodeConfig.ShelleyGenesis()
	if genesis == nil || genesis.MaxLovelaceSupply == 0 {
		return nil
	}
	return genesis
}

func (ls *LedgerState) queryShelleyGenesisConfig(ctx context.Context, protocolVersion uint16,
) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	shelleyGenesis := ls.config.CardanoNodeConfig.ShelleyGenesis()
	if protocolVersion == 0 ||
		protocolVersion < 21+protocol.ProtocolVersionNtCOffset {
		return []any{shelleyGenesis}, nil
	}
	result, err := genesisConfigResult(shelleyGenesis)
	if err != nil {
		return nil, err
	}
	// Node-to-client versions 21 to 23 are the 15-field record with the
	// current 17-field protocol parameters and no extra config. Released
	// clients decode exactly that there (cardano-cli up to 11.0 and from
	// 11.2.3.0, Ogmios, cardano-wallet, db-sync, the Leios rc-2026w42 CLI):
	// ouroboros-consensus 4.0.0.0 to 4.2.0.1 sent a sixteenth field at these
	// versions, which upstream fixed as a regression in 4.2.1.0 (#2251,
	// #2258). The layout is set explicitly; Auto with no extra config would
	// select the legacy 18-field protocol parameters.
	//
	// From version 24 the record keeps its sixteenth field. Upstream's
	// compactGenesis clears sgExtraConfig, so ShelleyNodeToClientVersion16
	// writes that field as an empty StrictMaybe (0x80).
	if protocolVersion < 24+protocol.ProtocolVersionNtCOffset {
		result.Layout = olocalstatequery.GenesisConfigLayoutNoExtraConfig
		result.ExtraConfig = nil
	} else {
		result.Layout = olocalstatequery.GenesisConfigLayoutCurrent
		result.ExtraConfig = nil
	}
	return []any{result}, nil
}

// genesisConfigResult adapts Dingo's genesis model to the current
// node-to-client GetGenesisConfig result. The current codec is intentionally
// separate from ShelleyGenesis.MarshalCBOR: that method is the legacy layout,
// while version 21 compactGenesis omits ordinary initial funds and staking and
// retains the optional injection configuration.
func genesisConfigResult(
	genesis *gshelley.ShelleyGenesis,
) (olocalstatequery.GenesisConfigResult, error) {
	if genesis == nil {
		return olocalstatequery.GenesisConfigResult{}, errors.New(
			"unable to get shelley genesis config",
		)
	}
	legacyCBOR, err := genesis.MarshalCBOR()
	if err != nil {
		return olocalstatequery.GenesisConfigResult{}, err
	}
	var fields []cbor.RawMessage
	if _, err := cbor.Decode(legacyCBOR, &fields); err != nil {
		return olocalstatequery.GenesisConfigResult{}, err
	}
	if len(fields) != 15 {
		return olocalstatequery.GenesisConfigResult{}, fmt.Errorf(
			"legacy Shelley genesis: expected 15 fields, got %d", len(fields),
		)
	}
	var networkID uint8
	if _, err := cbor.Decode(fields[2], &networkID); err != nil {
		return olocalstatequery.GenesisConfigResult{}, fmt.Errorf(
			"decode genesis network id: %w", err,
		)
	}
	start := genesis.SystemStart.UTC()
	startPicoseconds := (int64(start.Hour())*3600+
		int64(start.Minute())*60+int64(start.Second()))*1_000_000_000_000 +
		int64(start.Nanosecond())*1000
	slotLength := new(big.Rat).Mul(genesis.SlotLength.Rat, big.NewRat(1_000_000, 1))
	if !slotLength.IsInt() || !slotLength.Num().IsInt64() {
		return olocalstatequery.GenesisConfigResult{}, fmt.Errorf(
			"genesis slot length is not an int64 number of microseconds: %s",
			slotLength.String(),
		)
	}
	if genesis.MaxLovelaceSupply > uint64(math.MaxInt64) {
		return olocalstatequery.GenesisConfigResult{}, fmt.Errorf(
			"genesis max lovelace supply exceeds int64: %d",
			genesis.MaxLovelaceSupply,
		)
	}
	pp := genesis.ProtocolParameters
	result := olocalstatequery.GenesisConfigResult{
		Start: olocalstatequery.SystemStartResult{
			Year: *big.NewInt(int64(start.Year())), Day: int64(start.YearDay()),
			Picoseconds: *big.NewInt(startPicoseconds),
		},
		NetworkMagic: int(genesis.NetworkMagic), NetworkId: networkID,
		ActiveSlotsCoeff: []any{genesis.ActiveSlotsCoeff.Num(), genesis.ActiveSlotsCoeff.Denom()},
		SecurityParam:    genesis.SecurityParam, EpochLength: genesis.EpochLength,
		SlotsPerKESPeriod: genesis.SlotsPerKESPeriod, MaxKESEvolutions: genesis.MaxKESEvolutions,
		SlotLength: int(slotLength.Num().Int64()), UpdateQuorum: genesis.UpdateQuorum,
		MaxLovelaceSupply: int64(genesis.MaxLovelaceSupply), // #nosec G115 -- checked above
		GenDelegs:         fields[12],
		ProtocolParams: olocalstatequery.GenesisConfigResultProtocolParameters{
			MinFeeA: int(pp.MinFeeA), MinFeeB: int(pp.MinFeeB),
			MaxBlockBodySize: int(pp.MaxBlockBodySize), MaxTxSize: int(pp.MaxTxSize),
			MaxBlockHeaderSize: int(pp.MaxBlockHeaderSize), KeyDeposit: int(pp.KeyDeposit),
			PoolDeposit: int(pp.PoolDeposit), EMax: int(pp.MaxEpoch), NOpt: int(pp.NOpt),
			A0:                    []int{int(pp.A0.Num().Int64()), int(pp.A0.Denom().Int64())},
			Rho:                   []int{int(pp.Rho.Num().Int64()), int(pp.Rho.Denom().Int64())},
			Tau:                   []int{int(pp.Tau.Num().Int64()), int(pp.Tau.Denom().Int64())},
			DecentralizationParam: []int{int(pp.Decentralization.Num().Int64()), int(pp.Decentralization.Denom().Int64())},
			ExtraEntropy:          pp.ExtraEntropy, ProtocolVersionMajor: int(pp.ProtocolVersion.Major),
			ProtocolVersionMinor: int(pp.ProtocolVersion.Minor), MinUTxOValue: int(pp.MinUtxoValue),
			MinPoolCost: int(pp.MinPoolCost),
		},
	}
	// The current ledger compactGenesis erases initial funds and staking to
	// empty maps: funds is a map, and staking a record of a pools map and a
	// stake map. The raw values stay available only through the legacy path.
	result.InitialFunds = cbor.RawMessage{0xa0}
	result.Staking = cbor.RawMessage{0x82, 0xa0, 0xa0}
	result.ExtraConfig, err = shelleyExtraConfigCBOR(genesis, networkID)
	if err != nil {
		return olocalstatequery.GenesisConfigResult{}, fmt.Errorf(
			"encode genesis extra config: %w", err,
		)
	}
	return result, nil
}

// queryShelleyStakePools answers GetStakePools: the set of currently
// registered (active, non-retired) stake pool IDs. cardano-cli issues this
// query unconditionally while balancing a transaction (e.g. `transaction
// build`), so leaving it unhandled tears down the local-state-query
// connection.
//
// A pinned at answers with the pools active at at.Slot, through the same
// GetActivePoolKeyHashesAtSlot the unpinned path runs at the tip. Pool
// registration and retirement rows are removed only by rollback, so no
// retention floor applies.
func (ls *LedgerState) queryShelleyStakePools(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	if !at.pinned() {
		keyHashes, err := ls.ledgerDB().GetActivePoolKeyHashes(ctx, txn)
		if err != nil {
			return nil, err
		}
		return stakePoolsResult(keyHashes)
	}
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	keyHashes, err := ls.ledgerDB().GetActivePoolKeyHashesAtSlot(at.Slot, txn)
	if errors.Is(err, types.ErrNoEpochData) {
		return nil, fmt.Errorf(
			"%w: stake pools as of slot %d: %w",
			ErrHistoricalStateUnavailable,
			at.Slot,
			err,
		)
	}
	if err != nil {
		return nil, err
	}
	return stakePoolsResult(keyHashes)
}

// queryShelleyDRepState answers GetDRepState: the registration state of the
// requested DReps, or of all DReps when the credential set is empty (matching
// the Haskell ledger's "empty set means all" semantics). cardano-cli issues
// this while balancing a transaction, so leaving it unhandled tears down the
// connection. The result is a bare CBOR map of stake credential -> {expiry
// epoch, optional anchor, deposit}. A malformed stored credential fails the
// whole query: returning a map that silently omits one active DRep would
// claim to be the complete state for this point.
//
// A pinned at answers as the DReps stood at at.Slot; see
// queryShelleyDRepStateAt.
func (ls *LedgerState) queryShelleyDRepState(
	ctx context.Context,
	creds []lcommon.Credential,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	return ls.drepState(ctx, creds, at, txn, true)
}

// drepState is queryShelleyDRepState. requireDeposit false reports 0 for a
// DRep with no recorded deposit instead of failing: the epoch boundary
// captures the DRep state for the governance snapshot, and failing it would
// halt epoch rollover over a field ratification never reads.
func (ls *LedgerState) drepState(
	ctx context.Context,
	creds []lcommon.Credential,
	at QueryPoint,
	txn ledgerdb.Txn,
	requireDeposit bool,
) (any, error) {
	if at.pinned() {
		return ls.queryShelleyDRepStateAt(ctx, creds, at.Slot, txn)
	}
	result := make(olocalstatequery.DRepStateResult)
	var dreps []*models.Drep
	var allDelegators map[string][]olocalstatequery.StakeCredential
	// Deposits recorded against the listed DReps' registrations, for the
	// unrestricted form. The restricted form reads them one at a time
	// below, bounded by the query item limit checked above.
	var allDeposits map[string]uint64
	if len(creds) == 0 {
		all, err := ls.ledgerDB().GetActiveDreps(ctx, txn)
		if err != nil {
			return nil, err
		}
		allDelegators, err = ls.drepDelegatorsOf(ctx, txn, all)
		if err != nil {
			return nil, err
		}
		allDeposits, err = ls.ledgerDB().
			GetDrepLastRegistrationDeposits(ctx, txn)
		if err != nil {
			return nil, err
		}
		dreps = all
	} else {
		for _, cred := range creds {
			credentialTag, err := models.CredentialTagFromUint(cred.CredType)
			if err != nil {
				return nil, err
			}
			drep, err := ls.ledgerDB().GetDrepByCredential(
				ctx,
				credentialTag,
				cred.Credential[:],
				false,
				txn,
			)
			if err != nil {
				if errors.Is(err, models.ErrDrepNotFound) {
					continue
				}
				return nil, err
			}
			dreps = append(dreps, drep)
		}
	}
	for _, drep := range dreps {
		if drep == nil {
			continue
		}
		// Report the deposit recorded against the DRep's own
		// registration, not the current dRepDeposit parameter. A DRep
		// locks the parameter as it stood when its registration
		// certificate was applied, and dRepDeposit is governable, so the
		// current value is wrong for every DRep that registered before
		// the last change to it. cardano-ledger stores the amount in
		// DRepState.drepDeposit and `query drep-state` serialises that
		// stored field; nothing on the reference query path consults
		// ppDRepDeposit.
		deposit, err := ls.drepRecordedDeposit(
			ctx, drep, allDeposits, txn, requireDeposit,
		)
		if err != nil {
			return nil, err
		}
		var delegators []olocalstatequery.StakeCredential
		if allDelegators != nil {
			delegators = allDelegators[models.StakeCredentialRef{
				Tag: drep.CredentialTag,
				Key: drep.Credential,
			}.MapKey()]
		} else {
			var err error
			delegators, err = ls.drepDelegators(ctx, drep, txn)
			if err != nil {
				return nil, err
			}
		}
		credential, err := lcommon.NewBlake2b224Checked(drep.Credential)
		if err != nil {
			return nil, fmt.Errorf("drep state: %w", err)
		}
		key := olocalstatequery.StakeCredential{
			Tag:   uint64(drep.CredentialTag),
			Bytes: credential,
		}
		anchor, err := drepAnchor(drep)
		if err != nil {
			return nil, err
		}
		result[key] = olocalstatequery.DRepStateEntry{
			Expiry:     drep.ExpiryEpoch,
			Anchor:     anchor,
			Deposit:    deposit,
			Delegators: delegators,
		}
	}
	// The result map is wrapped in the single-element result array cardano-cli
	// expects (verified against cardano-node: an empty result is the CBOR
	// `81 a0`, i.e. [ {} ]).
	return []any{result}, nil
}

// queryShelleyDRepStateAt is queryShelleyDRepState at a pinned slot: the
// DReps registered then, with the anchor, expiry and registration deposit they
// had and the stake credentials delegating to them. Certificates, the
// drep_expiry_history journal and the account history it reads are removed
// only by rollback, so no retention floor applies.
func (ls *LedgerState) queryShelleyDRepStateAt(
	ctx context.Context,
	creds []lcommon.Credential,
	slot uint64,
	txn ledgerdb.Txn,
) (any, error) {
	refs := make([]models.StakeCredentialRef, 0, len(creds))
	for _, cred := range creds {
		credentialTag, err := models.CredentialTagFromUint(cred.CredType)
		if err != nil {
			return nil, err
		}
		refs = append(refs, models.StakeCredentialRef{
			Tag: credentialTag,
			Key: cred.Credential[:],
		})
	}
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	dreps, err := ls.ledgerDB().GetDrepsAtSlot(ctx, refs, slot, txn)
	if err != nil {
		return nil, err
	}
	result := make(olocalstatequery.DRepStateResult)
	// An empty filter would mean every DRep, not none.
	if len(refs) > 0 && len(dreps) == 0 {
		return []any{result}, nil
	}
	var filter []models.StakeCredentialRef
	if len(refs) > 0 {
		filter = make([]models.StakeCredentialRef, 0, len(dreps))
		for _, drep := range dreps {
			filter = append(filter, models.StakeCredentialRef{
				Tag: drep.CredentialTag,
				Key: drep.Credential,
			})
		}
	}
	delegatorRefs, err := ls.ledgerDB().
		GetDRepDelegatorsAtSlot(ctx, filter, slot, txn)
	if err != nil {
		return nil, err
	}
	// An absent deposit fails the read, as drepRecordedDeposit does.
	deposits, err := ls.ledgerDB().
		GetDrepRegistrationDepositsAtSlot(ctx, filter, slot, txn)
	if err != nil {
		return nil, err
	}
	for _, drep := range dreps {
		deposit, ok := deposits[models.DrepDepositKey(
			drep.CredentialTag,
			drep.Credential,
		)]
		if !ok {
			return nil, registeredDepositMissing("drep", drep.Credential)
		}
		var delegators []olocalstatequery.StakeCredential
		for _, ref := range delegatorRefs[models.StakeCredentialRef{
			Tag: drep.CredentialTag,
			Key: drep.Credential,
		}.MapKey()] {
			credential, err := lcommon.NewBlake2b224Checked(ref.Key)
			if err != nil {
				return nil, fmt.Errorf("drep delegator: %w", err)
			}
			delegators = append(delegators, olocalstatequery.StakeCredential{
				Tag:   uint64(ref.Tag),
				Bytes: credential,
			})
		}
		credential, err := lcommon.NewBlake2b224Checked(drep.Credential)
		if err != nil {
			return nil, fmt.Errorf("drep state: %w", err)
		}
		anchor, err := drepAnchor(drep)
		if err != nil {
			return nil, err
		}
		result[olocalstatequery.StakeCredential{
			Tag:   uint64(drep.CredentialTag),
			Bytes: credential,
		}] = olocalstatequery.DRepStateEntry{
			Expiry:     drep.ExpiryEpoch,
			Anchor:     anchor,
			Deposit:    deposit,
			Delegators: delegators,
		}
	}
	return []any{result}, nil
}

// drepRecordedDeposit returns the deposit recorded against the DRep's most
// recent registration certificate, for the GetDRepState wire result.
//
// deposits is the batched read the unrestricted form makes; when it is nil
// the deposit is read for this DRep alone.
//
// DRepStateEntry.Deposit is a plain uint64 with no representation for an
// unknown amount, and cardano-ledger's DRepState carries a non-optional
// deposit, so a registered DRep without one is a state the reference cannot
// hold. The read fails with ErrRegisteredDepositMissing rather than report
// zero, which claims the DRep paid nothing, unless requireDeposit is false.
func (ls *LedgerState) drepRecordedDeposit(ctx context.Context, drep *models.Drep,
	deposits map[string]uint64,
	txn ledgerdb.Txn,
	requireDeposit bool,
) (uint64, error) {
	if deposits != nil {
		deposit, ok := deposits[models.DrepDepositKey(
			drep.CredentialTag,
			drep.Credential,
		)]
		if !ok && requireDeposit {
			return 0, registeredDepositMissing("drep", drep.Credential)
		}
		return deposit, nil
	}
	recorded, err := ls.ledgerDB().GetDrepLastRegistrationDeposit(
		ctx,
		drep.CredentialTag,
		drep.Credential,
		txn,
	)
	if err != nil {
		return 0, err
	}
	if recorded == nil {
		if requireDeposit {
			return 0, registeredDepositMissing("drep", drep.Credential)
		}
		return 0, nil
	}
	return *recorded, nil
}

// drepDelegatorsOf groups the voting delegations to dreps by DRep. When the
// set serves accounts it reads the accounts its DRep index names for dreps,
// and the staged ones, rather than every active account; otherwise it is
// allDRepDelegators.
func (ls *LedgerState) drepDelegatorsOf(
	ctx context.Context,
	txn ledgerdb.Txn,
	dreps []*models.Drep,
) (map[string][]olocalstatequery.StakeCredential, error) {
	if _, ok := ls.ledgerDB().(stagingLedgerDB); !ok {
		return ls.allDRepDelegators(ctx, txn)
	}
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	src, ok := ls.accountListSource(txn)
	if !ok {
		return ls.allDRepDelegators(ctx, txn)
	}
	return src.drepDelegatorsOf(dreps)
}

// allDRepDelegators groups the voting delegations of the active accounts by
// DRep. When the set serves accounts it reads each account once; otherwise it
// loads them in batches. This preserves the unrestricted empty GetDRepState
// form without issuing one database query for every active DRep.
// allDRepDelegatorsBatchSize bounds how many active account refs the batched
// path hydrates into full Account rows at once. GetAccountsByCredential's result
// map retains every hydrated row even though only Drep/DrepType are read
// here, so folding each batch down before hydrating the next caps retained
// memory at this batch size instead of growing with the active-account
// count on every empty GetDRepState request.
const allDRepDelegatorsBatchSize = 10_000

func (ls *LedgerState) allDRepDelegators(
	ctx context.Context,
	txn ledgerdb.Txn,
) (
	map[string][]olocalstatequery.StakeCredential,
	error,
) {
	return ls.allDRepDelegatorsBatched(ctx, txn, allDRepDelegatorsBatchSize)
}

func (ls *LedgerState) allDRepDelegatorsBatched(
	ctx context.Context,
	txn ledgerdb.Txn,
	batchSize int,
) (
	map[string][]olocalstatequery.StakeCredential,
	error,
) {
	if batchSize <= 0 {
		return nil, fmt.Errorf(
			"allDRepDelegators: batch size must be positive, got %d",
			batchSize,
		)
	}
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	ret := make(map[string][]olocalstatequery.StakeCredential)
	if _, ok := ls.ledgerDB().(stagingLedgerDB); ok {
		if src, ok := ls.accountListSource(txn); ok {
			// The set answers from its accounts and the staged changes in
			// one pass, loading each account once.
			err := src.eachActiveAccount(
				func(ref models.StakeCredentialRef, a *models.Account) error {
					return addDRepDelegator(ret, ref, a)
				},
			)
			if err != nil {
				return nil, err
			}
			sortDRepDelegators(ret)
			return ret, nil
		}
	}
	refs, err := ls.ledgerDB().GetActiveAccountCredentials(txn)
	if err != nil {
		return nil, err
	}
	for start := 0; start < len(refs); start += batchSize {
		end := min(start+batchSize, len(refs))
		batch := refs[start:end]
		accounts, err := ls.ledgerDB().
			GetAccountsByCredential(ctx, batch, false, txn)
		if err != nil {
			return nil, err
		}
		for _, ref := range batch {
			if err := addDRepDelegator(
				ret, ref, accounts[ref.MapKey()],
			); err != nil {
				return nil, err
			}
		}
	}
	sortDRepDelegators(ret)
	return ret, nil
}

// addDRepDelegator records account, the active account of ref, under the DRep
// it delegates its vote to. An account with no DRep credential adds nothing.
func addDRepDelegator(
	ret map[string][]olocalstatequery.StakeCredential,
	ref models.StakeCredentialRef,
	account *models.Account,
) error {
	if account == nil || len(account.Drep) == 0 ||
		account.DrepType > models.DrepTypeScriptHash {
		return nil
	}
	drepKey := models.StakeCredentialRef{
		Tag: uint8(account.DrepType),
		Key: account.Drep,
	}.MapKey()
	credential, err := lcommon.NewBlake2b224Checked(ref.Key)
	if err != nil {
		return fmt.Errorf("drep delegator: %w", err)
	}
	ret[drepKey] = append(
		ret[drepKey],
		olocalstatequery.StakeCredential{
			Tag:   uint64(ref.Tag),
			Bytes: credential,
		},
	)
	return nil
}

// sortDRepDelegators orders each DRep's delegators by credential tag, then
// hash.
func sortDRepDelegators(
	ret map[string][]olocalstatequery.StakeCredential,
) {
	for key := range ret {
		slices.SortFunc(
			ret[key],
			func(a, b olocalstatequery.StakeCredential) int {
				if a.Tag < b.Tag {
					return -1
				}
				if a.Tag > b.Tag {
					return 1
				}
				return bytes.Compare(a.Bytes[:], b.Bytes[:])
			},
		)
	}
}

// queryShelleyAccountState answers GetAccountState: the chain's treasury and
// reserves pots. cardano-cli issues this while balancing a transaction, so
// leaving it unhandled tears down the connection. The account state is wrapped
// in the single-element result array, so the wire shape is
// [ [treasury, reserves] ] (both are signed; a misconfigured network can drive
// reserves negative).
//
// A pinned at reads the network_state row in effect at at.Slot. Those rows
// are removed only by rollback, never by retention cleanup, so any point with
// a row at or before it is answerable. A pinned point older than every row is
// rejected rather than answered with the live path's zeros.
func (ls *LedgerState) queryShelleyAccountState(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	var state *models.NetworkState
	var err error
	if at.pinned() {
		state, err = ls.ledgerDB().GetNetworkStateAsOfSlot(at.Slot, txn)
		if err == nil && state == nil {
			return nil, fmt.Errorf(
				"%w: treasury and reserves as of slot %d cannot be "+
					"reconstructed -- no network_state row exists at or "+
					"before that slot",
				ErrHistoricalStateUnavailable,
				at.Slot,
			)
		}
	} else {
		state, err = ls.ledgerDB().GetNetworkState(txn)
	}
	if err != nil {
		return nil, err
	}
	var treasury, reserves int64
	if state != nil {
		var parseErr error
		treasury, parseErr = strconv.ParseInt(
			strconv.FormatUint(uint64(state.Treasury), 10),
			10,
			64,
		)
		if parseErr != nil {
			return nil, fmt.Errorf(
				"network state treasury exceeds signed account-state range: %w",
				parseErr,
			)
		}
		reserves, parseErr = strconv.ParseInt(
			strconv.FormatUint(uint64(state.Reserves), 10),
			10,
			64,
		)
		if parseErr != nil {
			return nil, fmt.Errorf(
				"network state reserves exceeds signed account-state range: %w",
				parseErr,
			)
		}
	}
	return []any{
		olocalstatequery.AccountState{
			Treasury: treasury,
			Reserves: reserves,
		},
	}, nil
}

// drepDelegators returns the stake credentials currently delegating their
// voting power to the given DRep, as the wire type. encodeDRepStateMap writes
// them in the ledger's Credential order.
func (ls *LedgerState) drepDelegators(
	ctx context.Context,
	drep *models.Drep,
	txn ledgerdb.Txn,
) ([]olocalstatequery.StakeCredential, error) {
	refs, err := ls.ledgerDB().GetDRepDelegators(
		ctx,
		drep.CredentialTag,
		drep.Credential,
		txn,
	)
	if err != nil {
		return nil, err
	}
	if len(refs) == 0 {
		return nil, nil
	}
	out := make([]olocalstatequery.StakeCredential, len(refs))
	for i, ref := range refs {
		credential, err := lcommon.NewBlake2b224Checked(ref.Key)
		if err != nil {
			return nil, fmt.Errorf("drep delegator: %w", err)
		}
		out[i] = olocalstatequery.StakeCredential{
			Tag:   uint64(ref.Tag),
			Bytes: credential,
		}
	}
	return out, nil
}

// drepAnchor maps a stored DRep's anchor metadata to the wire type, or nil
// when the DRep has no anchor.
func drepAnchor(drep *models.Drep) (*lcommon.GovAnchor, error) {
	if drep.AnchorURL == "" && len(drep.AnchorHash) == 0 {
		return nil, nil
	}
	dataHash, err := lcommon.NewBlake2b256Checked(drep.AnchorHash)
	if err != nil {
		return nil, fmt.Errorf("drep anchor: %w", err)
	}
	anchor := &lcommon.GovAnchor{
		Url:      drep.AnchorURL,
		DataHash: dataHash,
	}
	return anchor, nil
}

// stakePoolsResult builds the GetStakePools wire result from a list of pool
// key hashes: a CBOR set (tag 258) of pool IDs wrapped in the single-element
// array the query's StructAsArray result type decodes from. cardano-cli is
// strict about both: a plain (untagged) array fails to decode with "expected
// tag", and an unsorted set fails with "Canonicity violation while decoding
// Set". The hashes are therefore emitted in ascending byte order.
func stakePoolsResult(keyHashes [][]byte) ([]any, error) {
	slices.SortFunc(keyHashes, bytes.Compare)
	poolIds := make(cbor.Set, 0, len(keyHashes))
	for _, kh := range keyHashes {
		hash, err := lcommon.NewBlake2b224Checked(kh)
		if err != nil {
			return nil, fmt.Errorf("stake pool id: %w", err)
		}
		poolIds = append(poolIds, ledger.PoolId(hash))
	}
	return []any{poolIds}, nil
}

func (ls *LedgerState) queryShelleyUtxoByAddress(
	addrs []ledger.Address,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	utxos, err := ls.utxosByAddressAt(addrs, at, txn)
	if err != nil {
		return nil, err
	}
	return utxoMapReply(utxos)
}

// utxosByAddressAt returns the outputs that pay to one of addrs, live at the
// tip or at a pinned at.
func (ls *LedgerState) utxosByAddressAt(
	addrs []ledger.Address,
	at QueryPoint,
	txn ledgerdb.Txn,
) ([]lcommon.Utxo, error) {
	if len(addrs) == 0 {
		return nil, nil
	}
	addrs, err := dedupeAddresses(addrs)
	if err != nil {
		return nil, err
	}
	view, err := ls.liveUtxoView(at, txn)
	if err != nil {
		return nil, err
	}
	if view != nil {
		defer view.Close()
		return utxosByAddressInView(addrs, view)
	}
	if at.pinned() {
		return nil, ErrUtxoAsOfUnavailable
	}
	return ls.liveUtxosByAddress(addrs, txn)
}

// utxoMapReply is the GetUTxOByAddress and GetUTxOByTxIn reply holding utxos.
func utxoMapReply(utxos []lcommon.Utxo) (any, error) {
	ret := make(
		map[olocalstatequery.UtxoId]ledger.TransactionOutput,
		len(utxos),
	)
	for _, utxo := range utxos {
		txOut, err := localStateQueryTransactionOutput(utxo.Output)
		if err != nil {
			return nil, err
		}
		ret[olocalstatequery.UtxoId{
			Hash: utxo.Id.Id(),
			Idx:  int(utxo.Id.Index()),
		}] = txOut
	}
	return []any{ret}, nil
}

// dedupeAddresses drops repeated addresses, keyed by serialized bytes, so a
// repeated entry cannot multiply SQL branches or postfilter comparisons. The
// reply is a map keyed by UTxO id, so it is unchanged.
func dedupeAddresses(addrs []ledger.Address) ([]ledger.Address, error) {
	seen := make(map[string]struct{}, len(addrs))
	ret := make([]ledger.Address, 0, len(addrs))
	for _, addr := range addrs {
		b, err := addr.Bytes()
		if err != nil {
			return nil, fmt.Errorf("encode exact address: %w", err)
		}
		if _, dup := seen[string(b)]; dup {
			continue
		}
		seen[string(b)] = struct{}{}
		ret = append(ret, addr)
	}
	return ret, nil
}

// queryShelleyFilteredDelegationAndRewardAccounts answers
// GetFilteredDelegationsAndRewardAccounts: given a set of stake credentials,
// return their current pool delegations and reward balances.
//
// Wire shape: array(1)[array(2)[
//
//	map[StakeCredential]PoolId,    // delegations: only registered + delegated
//	map[StakeCredential]uint64,    // rewards: every registered cred from input
//
// ]]
//
// Semantics (matches Haskell ledger): only registered (active) accounts
// appear in either map. Unknown or deregistered credentials are silently
// filtered out. The delegations map only contains accounts whose `Pool`
// is currently set; an account that is registered but undelegated will
// appear in the rewards map only.
//
// A pinned at answers as the accounts stood at at.Slot. The certificate
// history, import baseline and reward journal it reads are removed only by
// rollback, so no retention floor applies.
func (ls *LedgerState) queryShelleyFilteredDelegationAndRewardAccounts(
	ctx context.Context,
	creds []olocalstatequery.StakeCredential,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	delegations := make(map[olocalstatequery.StakeCredential]ledger.Blake2b224)
	rewards := make(map[olocalstatequery.StakeCredential]uint64)
	if len(creds) == 0 {
		return []any{[]any{delegations, rewards}}, nil
	}
	stakeCreds := make([]models.StakeCredentialRef, 0, len(creds))
	seen := make(map[string]struct{}, len(creds))
	for _, cred := range creds {
		credentialTag, err := models.CredentialTagFromUint64(cred.Tag)
		if err != nil {
			return nil, err
		}
		ref := models.StakeCredentialRef{
			Tag: credentialTag,
			Key: cred.Bytes[:],
		}
		key := ref.MapKey()
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		stakeCreds = append(stakeCreds, ref)
	}
	pending := make(map[string]uint64)
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	accounts, err := ls.accountsByCredentialAt(ctx, stakeCreds, at, txn)
	if err != nil {
		return nil, err
	}
	// The as-of reward balance already carries the pending credits visible
	// at the slot.
	if !at.pinned() {
		for key, account := range accounts {
			amount, err := ls.pendingRewardCredit(
				txn, account.CredentialTag, account.StakingKey,
			)
			if err != nil {
				return nil, err
			}
			pending[key] = amount
		}
	}
	for _, cred := range creds {
		credentialTag, err := models.CredentialTagFromUint64(cred.Tag)
		if err != nil {
			return nil, err
		}
		mapKey := models.StakeCredentialRef{
			Tag: credentialTag,
			Key: cred.Bytes[:],
		}.MapKey()
		account, ok := accounts[mapKey]
		if !ok {
			continue
		}
		balance, overflow := epochengine.AddRewardUint64(
			uint64(account.Reward), pending[mapKey],
		)
		if overflow {
			return nil, errors.New("reward account balance overflow")
		}
		rewards[cred] = balance
		if len(account.Pool) > 0 {
			poolId, err := lcommon.NewBlake2b224Checked(account.Pool)
			if err != nil {
				return nil, fmt.Errorf("delegation pool id: %w", err)
			}
			delegations[cred] = poolId
		}
	}
	return []any{[]any{delegations, rewards}}, nil
}

// queryShelleyStakeDelegDeposits answers GetStakeDelegDeposits with the
// registration deposit currently locked by each requested active stake
// credential, or by every registered one for an empty set. The latest
// registration event carries the historical deposit actually paid, which may
// differ from the current protocol parameter.
//
// A pinned at reads the state at at.Slot instead. Certificate rows and the
// import baseline are removed only by rollback, so no retention floor
// applies.
func (ls *LedgerState) queryShelleyStakeDelegDeposits(
	ctx context.Context,
	creds []olocalstatequery.StakeCredential,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	ret := make(olocalstatequery.StakeDelegDepositsResult)
	if len(creds) == 0 {
		// The ledger's queryAccountsDeposits answers an empty set with
		// every account.
		refs, err := ls.accountCredentialsAt(at, txn)
		if err != nil {
			return nil, err
		}
		creds, err = stakeCredentialsOf(refs)
		if err != nil {
			return nil, err
		}
	}
	for _, cred := range creds {
		credentialTag, err := models.CredentialTagFromUint64(cred.Tag)
		if err != nil {
			return nil, err
		}
		registered, deposit, err := ls.stakeRegistrationAsOf(
			ctx,
			credentialTag,
			cred.Bytes[:],
			at,
			txn,
		)
		if err != nil {
			return nil, err
		}
		if !registered {
			continue
		}
		// StakeDelegDeposits has no representation for an unknown deposit.
		// A registered account always holds the deposit it paid, so its
		// absence fails the read rather than reporting a zero deposit.
		if deposit == nil {
			return nil, registeredDepositMissing("stake account", cred.Bytes[:])
		}
		ret[cred] = *deposit
	}
	return []any{ret}, nil
}

// stakeRegistrationAsOf reports whether a stake credential is registered,
// and with what deposit, at the tip or at a pinned at. The newest
// registration certificate decides, unless the credential's snapshot import
// baseline is newer, or as new and the certificate is not a deregistration:
// an imported credential has no certificate for the registration the
// snapshot carried.
func (ls *LedgerState) stakeRegistrationAsOf(
	ctx context.Context,
	credentialTag uint8,
	stakingKey []byte,
	at QueryPoint,
	txn ledgerdb.Txn,
) (bool, *uint64, error) {
	var latest *models.AccountRegistrationHistoryRow
	if at.pinned() {
		row, err := ls.ledgerDB().GetLatestAccountRegistrationAtOrBefore(
			ctx,
			credentialTag,
			stakingKey,
			at.Slot,
			txn,
		)
		if err != nil {
			return false, nil, err
		}
		latest = row
	} else {
		history, err := ls.ledgerDB().GetAccountRegistrationHistoryByCredential(
			ctx,
			credentialTag,
			stakingKey,
			1,
			0,
			"desc",
			txn,
		)
		if err != nil {
			return false, nil, err
		}
		if len(history) > 0 {
			latest = &history[0]
		}
	}
	imported, err := ls.ledgerDB().GetAccountImportRegistrationByCredential(
		ctx,
		credentialTag,
		stakingKey,
		txn,
	)
	if err != nil {
		return false, nil, err
	}
	// A certificate in the baseline's own slot supersedes it only when it is
	// a deregistration: DATABASE.md's account_import_baseline rule, which
	// LedgerView.StakeCredentialDeposit reaches through the live account
	// row's active flag instead.
	if imported != nil &&
		(!at.pinned() || imported.AddedSlot <= at.Slot) &&
		(latest == nil || imported.AddedSlot > latest.AddedSlot ||
			(imported.AddedSlot == latest.AddedSlot &&
				latest.Action == "registered")) {
		return true, imported.Deposit, nil
	}
	if latest == nil || latest.Action != "registered" {
		return false, nil, nil
	}
	return true, latest.Deposit, nil
}

// accountsByCredentialAt returns the registered accounts among refs, live or
// as they stood at a pinned at.
func (ls *LedgerState) accountsByCredentialAt(
	ctx context.Context,
	refs []models.StakeCredentialRef,
	at QueryPoint,
	txn ledgerdb.Txn,
) (map[string]*models.Account, error) {
	if at.pinned() {
		return ls.ledgerDB().
			GetAccountsByCredentialAtSlot(ctx, refs, at.Slot, txn)
	}
	return ls.ledgerDB().GetAccountsByCredential(ctx, refs, false, txn)
}

// queryShelleyFilteredVoteDelegatees returns the current DRep delegation for
// each requested active stake credential, or for every one for an empty set.
// Credentials without a vote delegation are omitted. A pinned at answers at
// at.Slot, as queryShelleyFilteredDelegationAndRewardAccounts does.
func (ls *LedgerState) queryShelleyFilteredVoteDelegatees(
	ctx context.Context,
	creds []lcommon.Credential,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	ret := make(olocalstatequery.FilteredVoteDelegateesResult)
	if len(creds) == 0 {
		// The ledger's queryDRepDelegatees answers an empty set with every
		// account.
		refs, err := ls.accountCredentialsAt(at, txn)
		if err != nil {
			return nil, err
		}
		creds = make([]lcommon.Credential, 0, len(refs))
		for _, ref := range refs {
			hash, err := lcommon.NewBlake2b224Checked(ref.Key)
			if err != nil {
				return nil, fmt.Errorf("stake credential: %w", err)
			}
			creds = append(creds, lcommon.Credential{
				CredType:   uint(ref.Tag),
				Credential: hash,
			})
		}
	}
	refs := make([]models.StakeCredentialRef, 0, len(creds))
	// Carried alongside creds so the second loop can reuse the tag each
	// credential decoded to here, instead of decoding it again.
	tags := make([]uint8, len(creds))
	seen := make(map[string]struct{}, len(creds))
	for i, cred := range creds {
		credentialTag, err := models.CredentialTagFromUint(cred.CredType)
		if err != nil {
			return nil, err
		}
		tags[i] = credentialTag
		ref := models.StakeCredentialRef{
			Tag: credentialTag,
			Key: cred.Credential[:],
		}
		key := ref.MapKey()
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		refs = append(refs, ref)
	}
	accounts, err := ls.accountsByCredentialAt(ctx, refs, at, txn)
	if err != nil {
		return nil, err
	}
	for i, cred := range creds {
		credentialTag := tags[i]
		account, ok := accounts[models.StakeCredentialRef{
			Tag: credentialTag,
			Key: cred.Credential[:],
		}.MapKey()]
		if !ok {
			continue
		}
		if account == nil ||
			(len(account.Drep) == 0 &&
				account.DrepType == models.DrepTypeAddrKeyHash) {
			continue
		}
		var drepType int
		switch account.DrepType {
		case models.DrepTypeAddrKeyHash:
			drepType = lcommon.DrepTypeAddrKeyHash
		case models.DrepTypeScriptHash:
			drepType = lcommon.DrepTypeScriptHash
		case models.DrepTypeAlwaysAbstain:
			drepType = lcommon.DrepTypeAbstain
		case models.DrepTypeAlwaysNoConfidence:
			drepType = lcommon.DrepTypeNoConfidence
		default:
			return nil, fmt.Errorf(
				"unsupported DRep delegation type: %d",
				account.DrepType,
			)
		}
		key := olocalstatequery.StakeCredential{
			Tag:   uint64(credentialTag),
			Bytes: ledger.NewBlake2b224(cred.Credential[:]),
		}
		ret[key] = lcommon.Drep{
			Type:       drepType,
			Credential: slices.Clone(account.Drep),
		}
	}
	return []any{ret}, nil
}

// queryShelleyUtxoByTxIn answers GetUTxOByTxIn: the live outputs named by
// the given transaction inputs.
//
// at is Query's pinned point (unpinned = live, answered exactly as before
// via UtxosByRefs). When pinned, each requested ref is answered as of
// at.Slot instead of live-right-now: a ref is live at at.Slot when its
// creating transaction is at-or-before at.Slot and it is either still
// unspent or was spent strictly after at.Slot. The live UTxO set's view of
// the point answers this exactly, not as an approximation.
//
// Before this existed, this handler ignored at entirely and always
// answered from live state: node-parity's incremental mode proved
// this live, both via a direct probe (acquire an older point, then query a
// ref created by a later block through the same still-acquired session --
// Dingo returned the newer output) and via a held-acquisition repro
// (querying again after further blocks were applied returned newly created
// outputs through the old acquisition). In practice this produced false
// "missing" divergences for any UTxO consumed and recreated at the same
// reference between an incremental check's per-block point and the next.
//
// A point the live UTxO set's journal no longer reaches is rejected with
// ErrUtxoAsOfUnavailable rather than answered "absent".
func (ls *LedgerState) queryShelleyUtxoByTxIn(
	txIns []ledger.ShelleyTransactionInput,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	utxos, err := ls.utxosByTxInAt(txIns, at, txn)
	if err != nil {
		return nil, err
	}
	return utxoMapReply(utxos)
}

// utxosByTxInAt returns the outputs txIns name that are live at the tip or at
// a pinned at.
func (ls *LedgerState) utxosByTxInAt(
	txIns []ledger.ShelleyTransactionInput,
	at QueryPoint,
	txn ledgerdb.Txn,
) ([]lcommon.Utxo, error) {
	if len(txIns) == 0 {
		return nil, nil
	}
	refs := make([]models.UtxoId, len(txIns))
	for i, txIn := range txIns {
		refs[i] = models.UtxoId{
			Hash: txIn.Id().Bytes(),
			Idx:  txIn.Index(),
		}
	}
	var utxos []models.Utxo
	view, err := ls.liveUtxoView(at, txn)
	if err != nil {
		return nil, err
	}
	if view != nil {
		defer view.Close()
		for _, ref := range refs {
			c, ok, err := view.Get(ref.Hash, ref.Idx)
			if err != nil {
				return nil, err
			}
			if ok {
				utxos = append(utxos, models.Utxo{
					TxId: ref.Hash, OutputIdx: ref.Idx, Cbor: c,
				})
			}
		}
	} else if at.pinned() {
		return nil, ErrUtxoAsOfUnavailable
	} else {
		utxos, err = ls.utxosByRefsForQuery(refs, txn)
	}
	if err != nil {
		return nil, err
	}
	ret := make([]lcommon.Utxo, 0, len(utxos))
	for i := range utxos {
		utxo, err := decodeLiveUtxo(&utxos[i])
		if err != nil {
			return nil, err
		}
		ret = append(ret, utxo)
	}
	return ret, nil
}
