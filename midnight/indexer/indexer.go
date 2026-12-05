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

// Package indexer subscribes to ledger block events and indexes
// Midnight-relevant transactions (cNIGHT creates/spends, mapping-validator
// registrations/deregistrations, Technical Committee / Council governance
// datums, Ariadne permissioned-candidate parameters, and committee-candidate
// UTxO snapshots) into the database.
package indexer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/big"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger"
	ouroborosledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	fxcbor "github.com/fxamacker/cbor/v2"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	midnightCheckpointPhase             = "midnight"
	midnightRegistrationCheckpointPhase = "midnight-registration-rebuild"
	midnightRegistrationFingerprintKey  = "midnight_registration_policy_fingerprint"
	midnightRegistrationPendingKey      = "midnight_registration_rebuild_pending"
)

// candidateRollbackDepth is the Cardano security parameter k: the maximum
// number of blocks that Ouroboros can roll back. Rollback journal rows older
// than this depth are pruned after each block to bound their size.
const candidateRollbackDepth = metadata.MidnightRollbackDepth

// SlotTimer converts a slot number to a wall-clock time.
type SlotTimer interface {
	SlotToTime(slot uint64) (time.Time, error)
}

// Config holds the Indexer configuration.
type Config struct {
	EventBus  *event.EventBus
	Metadata  metadata.MetadataStore
	SlotTimer SlotTimer
	Logger    *slog.Logger
	// PromRegistry registers the indexer's block/event counters. Nil is
	// safe -- the counters just never expose themselves to a registry.
	PromRegistry prometheus.Registerer
	// Midnight chain parameters
	CNightPolicyID          string
	CNightAssetName         string
	MappingValidatorAddress string
	// AuthTokenPolicyID and AuthTokenAssetName identify the auth token and
	// must be set together; New rejects one without the other.
	AuthTokenPolicyID  string
	AuthTokenAssetName string
	// BlockIterator iterates stored blocks in [startSlot, endSlot).
	// When non-nil, Start() runs a backfill pass before subscribing to live
	// events, processing any blocks whose slot is >= the last checkpoint slot.
	// Node wiring supplies canonical blocks through the applied startup point.
	BlockIterator func(startSlot, endSlot uint64, fn func(models.Block) error) error
	// CanonicalBlockIterator iterates the primary-chain index over
	// [startIndex, endIndex), skipping sparse imported IDs.
	CanonicalBlockIterator func(startIndex, endIndex uint64, fn func(models.Block) error) error
	// LedgerTipSlot reports the slot of the last block the ledger has applied
	// and committed, which is where backfill stops.
	//
	// The blob store can hold blocks well past that point: a Mithril bootstrap
	// imports raw blocks up to the certified immutable tip while leaving the
	// metadata ledger cursor at the (earlier) imported ledger state, and
	// LedgerState.Start then replays that whole suffix, publishing an Apply
	// BlockEvent for each block in chain order before any later block's event.
	// Sweeping the suffix here as well would index
	// every one of those blocks twice -- harmless for the rows themselves,
	// which insert idempotently, but a duplicated scan of the post-snapshot
	// range and a matching overcount on the event counters. Bounding the sweep
	// leaves the suffix to the ordinary catch-up path instead.
	//
	// Node.go provides this via database.Database.GetTip; LedgerState.Tip() is
	// not usable because the indexer starts before LedgerState.Start loads it.
	// Nil means "scan every stored block", which is what an embedder wiring
	// only BlockIterator gets.
	LedgerTipSlot func() (uint64, error)
	// LedgerTipBlock returns the applied tip block, or nil when the ledger is
	// at origin. It is required to validate a complete registration rebuild.
	LedgerTipBlock func() (*models.Block, error)
	// ResolveCommittedBlock returns a full block only when its exact point
	// belongs to the applied ledger chain. Inputs queued for later may omit
	// CBOR. When nil, the caller supplies committed blocks with their bodies.
	ResolveCommittedBlock func(models.Block) (*models.Block, error)
	// RetainDeferredBlockBodies keeps queued payloads when history expiry
	// can remove their bodies from storage before indexing catches up.
	RetainDeferredBlockBodies bool
	// BlockTransactions returns every transaction a stored block represents.
	// A Leios certifying ranking block carries no transactions of its own; the
	// ledger applies the endorser block its parent announced, so decoding the
	// ranking block alone would index nothing from it. Node wiring provides
	// LedgerState.BlockTransactions. Nil falls back to the block's own
	// transactions, which is correct for every pre-Leios era.
	BlockTransactions func(context.Context, models.Block) ([]lcommon.Transaction, error)
	blockDecoder      func(models.Block) ([]lcommon.Transaction, error)
	// BlockPayloads returns where the datums of the transactions
	// BlockTransactions yields for a block are stored, when that is not the
	// block's own CBOR, as for a certifying Leios ranking block, whose
	// transactions live in its closure's endorser block. Nil, or a nil
	// locator, means the block's own CBOR.
	BlockPayloads func(context.Context, models.Block) (types.PayloadLocator, error)
	// retryInterval backs up event-driven retries of deferred blocks.
	retryInterval time.Duration
	// FatalErrorFunc is called when the indexer encounters an error that
	// cannot be recovered without risking a checkpoint gap. Node wiring
	// should cancel the node context so the process exits cleanly.
	FatalErrorFunc func(error)
	// Governance/Ariadne/Candidate scanning
	TechnicalCommitteeAddress   string
	TechnicalCommitteePolicyID  string
	CouncilAddress              string
	CouncilPolicyID             string
	PermissionedCandidatePolicy string
	CommitteeCandidateAddress   string
	SlotToEpoch                 func(uint64) (uint64, error)
}

// utxoKey identifies a UTxO by tx-hash (hex) and output index.
type utxoKey struct {
	TxHash string
	Index  uint32
}

// cNightUTxO holds the on-chain data needed to write a spend row.
type cNightUTxO struct {
	Address  []byte
	Quantity uint64
}

// registrationUTxO holds the inline datum of a registration output.
type registrationUTxO struct {
	FullDatum []byte
	// FullDatumOffset is the CBOR offset of FullDatum in the block that
	// created the output, which a later deregistration row records.
	FullDatumOffset []byte
}

// candidateKey uniquely identifies a UTxO at the committee-candidate address.
type candidateKey struct {
	TxHash      [32]byte
	OutputIndex uint32
}

// CandidateEntry is one element of the epoch-candidate snapshot stored in
// MidnightEpochCandidates.CandidatesCbor. Exported so that MidnightState
// gRPC handlers (midnight/server) can decode the snapshot back into
// individual candidates.
type CandidateEntry struct {
	TxHash      []byte `cbor:"1,keyasint"`
	OutputIndex uint32 `cbor:"2,keyasint"`
	Datum       []byte `cbor:"3,keyasint"`
	// DatumOffset is the CBOR offset of Datum in its block. The indexer sets
	// it when it writes a snapshot, which records only the offset; readers
	// decode the snapshot with Datum resolved and DatumOffset empty.
	DatumOffset []byte `cbor:"4,keyasint,omitempty"`
}

// DecodeEpochCandidatesCbor decodes a MidnightEpochCandidates.CandidatesCbor
// blob back into its candidate entries.
//
// This (and DecodeCandidateInputsCbor below) uses fxamacker/cbor's
// package-level Unmarshal directly (bare defaults: 131,072 max
// array elements/map pairs, 32 max nested levels) rather than
// gouroboros's raised-limit wrapper. That is intentional: the data
// decoded here is never externally-supplied CBOR — it is the same
// node's own MidnightEpochCandidates.CandidatesCbor/TxInputsCbor
// blob, previously produced by EncodeCandidateInputsCbor/the
// snapshot-writing code in this file from committee-candidate
// registrations observed on-chain during a single epoch. That
// naturally bounds the entry count far below fxamacker's defaults,
// so no explicit larger limit is needed for this path.
func DecodeEpochCandidatesCbor(data []byte) ([]CandidateEntry, error) {
	var entries []CandidateEntry
	if err := fxcbor.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("decode epoch candidates cbor: %w", err)
	}
	return entries, nil
}

// CandidateInputRef identifies one UTxO consumed by the transaction that
// created a committee-candidate UTxO. Encoded into
// MidnightCommitteeCandidateRegistration.TxInputsCbor; exported so
// midnight/server can decode it back into the EpochCandidate.tx_inputs
// proto field.
type CandidateInputRef struct {
	TxHash []byte `cbor:"1,keyasint"`
	Index  uint32 `cbor:"2,keyasint"`
}

// EncodeCandidateInputsCbor encodes a transaction's inputs as the
// TxInputsCbor payload for MidnightCommitteeCandidateRegistration.
func EncodeCandidateInputsCbor(
	inputs []lcommon.TransactionInput,
) ([]byte, error) {
	refs := make([]CandidateInputRef, len(inputs))
	for i, inp := range inputs {
		refs[i] = CandidateInputRef{
			TxHash: inp.Id().Bytes(),
			Index:  inp.Index(),
		}
	}
	data, err := fxcbor.Marshal(refs)
	if err != nil {
		return nil, fmt.Errorf("encode candidate tx inputs cbor: %w", err)
	}
	return data, nil
}

// DecodeCandidateInputsCbor decodes a
// MidnightCommitteeCandidateRegistration.TxInputsCbor blob back into its
// input references.
func DecodeCandidateInputsCbor(data []byte) ([]CandidateInputRef, error) {
	var refs []CandidateInputRef
	if err := fxcbor.Unmarshal(data, &refs); err != nil {
		return nil, fmt.Errorf("decode candidate tx inputs cbor: %w", err)
	}
	return refs, nil
}

// Indexer scans blocks for Midnight-relevant transactions and writes rows
// to the midnight_* tables.
type Indexer struct {
	config  Config
	mu      sync.RWMutex
	metrics *indexerMetrics
	failed  bool
	// In-memory tracked UTxO sets; keyed by (tx_hash_hex, output_index).
	cNightUTxOs map[utxoKey]cNightUTxO
	regUTxOs    map[utxoKey]registrationUTxO
	// Parsed cNIGHT asset parameters; valid only when cnightEnabled is true.
	cnightPolicyID  lcommon.Blake2b224
	cnightAssetName []byte
	cnightEnabled   bool
	// Parsed auth token parameters; valid only when authEnabled is true.
	authPolicyID  lcommon.Blake2b224
	authAssetName []byte
	authEnabled   bool
	// checkpointSlot is the slot of the last block fully processed by
	// backfill or by a live event handler. Persisted via BackfillCheckpoint.
	checkpointSlot uint64
	subID          event.EventSubscriberId
	tipSubID       event.EventSubscriberId

	// eventMu serializes live block-event handling with the deferred-block
	// retry, so events are indexed in the order the ledger published them.
	eventMu sync.Mutex
	// deferred holds events, oldest first, behind a block awaiting ledger
	// commit or a certified endorser-block closure. Guarded by eventMu.
	deferred []ledger.BlockEvent
	// deferring is set while deferred is non-empty and logged once per
	// stall. Guarded by eventMu.
	deferring bool
	// retry fires the next attempt at the deferred head. Guarded by retryMu.
	retryMu sync.Mutex
	retry   *time.Timer
	stopped atomic.Bool

	// governance parsed config
	techCommitteeAddrBytes   []byte
	councilAddrBytes         []byte
	techCommitteePolicyBytes []byte
	councilPolicyBytes       []byte
	permCandidatePolicyBytes []byte
	candidateAddrBytes       []byte
	candidateAddr            lcommon.Address // parsed address for DB queries

	// governance state
	candidates       map[candidateKey][]byte
	lastAriadneDatum []byte
	// candidateOffsets and lastAriadneOffset hold the CBOR offsets of the
	// datums above, which rows written after the block that created them
	// record instead of a copy.
	candidateOffsets  map[candidateKey][]byte
	lastAriadneOffset []byte
	currentEpoch      uint64
	hasCurrentEpoch   bool
	snapshotEpoch     uint64
	hasSnapshotEpoch  bool
}

// New creates and initialises a new Indexer. It parses the configured policy
// IDs and asset names, then loads the existing unspent UTxO sets from the
// database so that spends arriving in the first block after restart are
// matched correctly.
func New(cfg Config) (*Indexer, error) {
	idx := &Indexer{
		config:      cfg,
		metrics:     newIndexerMetrics(cfg.PromRegistry),
		cNightUTxOs: make(map[utxoKey]cNightUTxO),
		regUTxOs:    make(map[utxoKey]registrationUTxO),
		candidates:  make(map[candidateKey][]byte),

		candidateOffsets: make(map[candidateKey][]byte),
	}

	if cfg.CNightPolicyID != "" && cfg.CNightAssetName != "" {
		policyBytes, err := hex.DecodeString(cfg.CNightPolicyID)
		if err != nil {
			return nil, fmt.Errorf("invalid cnight_policy_id: %w", err)
		}
		if len(policyBytes) != 28 {
			return nil, fmt.Errorf(
				"invalid cnight_policy_id: must be 56 hex characters (28 bytes), got %d bytes",
				len(policyBytes),
			)
		}
		assetNameBytes, err := hex.DecodeString(cfg.CNightAssetName)
		if err != nil {
			return nil, fmt.Errorf("invalid cnight_asset_name: %w", err)
		}
		idx.cnightPolicyID = lcommon.NewBlake2b224(policyBytes)
		idx.cnightAssetName = assetNameBytes
		idx.cnightEnabled = true
	}

	if (cfg.AuthTokenPolicyID == "") != (cfg.AuthTokenAssetName == "") {
		return nil, errors.New(
			"auth_token_policy_id and auth_token_asset_name must be set " +
				"together: an asset name alone matches any minting policy",
		)
	}
	if cfg.AuthTokenAssetName != "" {
		assetNameBytes, err := hex.DecodeString(cfg.AuthTokenAssetName)
		if err != nil {
			return nil, fmt.Errorf("invalid auth_token_asset_name: %w", err)
		}
		policyBytes, err := hex.DecodeString(cfg.AuthTokenPolicyID)
		if err != nil {
			return nil, fmt.Errorf("invalid auth_token_policy_id: %w", err)
		}
		if len(policyBytes) != 28 {
			return nil, fmt.Errorf(
				"invalid auth_token_policy_id: must be 56 hex characters (28 bytes), got %d bytes",
				len(policyBytes),
			)
		}
		idx.authAssetName = assetNameBytes
		idx.authPolicyID = lcommon.NewBlake2b224(policyBytes)
		idx.authEnabled = true
	}

	// Initialise governance state; parseGovernanceConfig populates the
	// address/policy byte slices.
	if err := idx.parseGovernanceConfig(); err != nil {
		return nil, err
	}

	if err := idx.loadTrackedUTxOs(); err != nil {
		return nil, fmt.Errorf(
			"midnight indexer: loading tracked utxos: %w",
			err,
		)
	}
	return idx, nil
}

// parseGovernanceConfig decodes bech32 addresses and hex policy IDs for the
// governance/Ariadne/candidate scanning paths.
func (idx *Indexer) parseGovernanceConfig() error {
	type addrField struct {
		name string
		val  string
		dst  *[]byte
	}
	addrFields := []addrField{
		{
			"technical_committee_address",
			idx.config.TechnicalCommitteeAddress,
			&idx.techCommitteeAddrBytes,
		},
		{"council_address", idx.config.CouncilAddress, &idx.councilAddrBytes},
		{
			"committee_candidate_address",
			idx.config.CommitteeCandidateAddress,
			&idx.candidateAddrBytes,
		},
	}
	for _, f := range addrFields {
		if f.val == "" {
			continue
		}
		addr, err := lcommon.NewAddress(f.val)
		if err != nil {
			return fmt.Errorf(
				"midnight indexer: parse %s %q: %w",
				f.name,
				f.val,
				err,
			)
		}
		b, err := addr.Bytes()
		if err != nil {
			return fmt.Errorf(
				"midnight indexer: encode %s %q: %w",
				f.name,
				f.val,
				err,
			)
		}
		*f.dst = b
		if f.name == "committee_candidate_address" {
			idx.candidateAddr = addr
		}
	}

	type policyField struct {
		name string
		val  string
		dst  *[]byte
	}
	policyFields := []policyField{
		{
			"technical_committee_policy_id",
			idx.config.TechnicalCommitteePolicyID,
			&idx.techCommitteePolicyBytes,
		},
		{
			"council_policy_id",
			idx.config.CouncilPolicyID,
			&idx.councilPolicyBytes,
		},
		{
			"permissioned_candidate_policy",
			idx.config.PermissionedCandidatePolicy,
			&idx.permCandidatePolicyBytes,
		},
	}
	for _, f := range policyFields {
		if f.val == "" {
			continue
		}
		b, err := hex.DecodeString(f.val)
		if err != nil {
			return fmt.Errorf(
				"midnight indexer: decode %s %q: %w",
				f.name,
				f.val,
				err,
			)
		}
		*f.dst = b
	}
	return nil
}

// loadTrackedUTxOs populates the in-memory UTxO sets from the database.
func (idx *Indexer) loadTrackedUTxOs() error {
	if idx.cnightEnabled {
		creates, err := idx.config.Metadata.FindUnspentMidnightAssetCreates()
		if err != nil {
			return fmt.Errorf("querying unspent cnight utxos: %w", err)
		}
		for _, c := range creates {
			key := utxoKey{
				TxHash: hex.EncodeToString(c.TxHash),
				Index:  c.OutputIndex,
			}
			idx.cNightUTxOs[key] = cNightUTxO{
				Address:  c.Address,
				Quantity: c.Quantity,
			}
		}
	}

	if idx.config.MappingValidatorAddress != "" {
		regs, err := idx.config.Metadata.FindUnspentMidnightRegistrations()
		if err != nil {
			return fmt.Errorf("querying unspent registrations: %w", err)
		}
		for _, r := range regs {
			key := utxoKey{
				TxHash: hex.EncodeToString(r.TxHash),
				Index:  r.OutputIndex,
			}
			idx.regUTxOs[key] = registrationUTxO{
				FullDatum:       r.FullDatum,
				FullDatumOffset: r.FullDatumOffset,
			}
		}
	}

	// Load candidate UTxOs from DB if the candidate address is configured.
	if idx.config.CommitteeCandidateAddress != "" {
		utxos, err := idx.config.Metadata.GetMidnightCandidates(
			idx.candidateAddr,
			nil,
		)
		if err != nil {
			return fmt.Errorf("querying midnight candidates: %w", err)
		}
		for _, utxo := range utxos {
			txHash, err := lcommon.NewBlake2b256Checked(utxo.TxId)
			if err != nil {
				return fmt.Errorf(
					"midnight candidate output %d: %w",
					utxo.OutputIdx,
					err,
				)
			}
			key := candidateKey{TxHash: txHash, OutputIndex: utxo.OutputIdx}
			idx.candidates[key] = bytes.Clone(utxo.Datum)
			idx.candidateOffsets[key] = bytes.Clone(utxo.DatumOffset)
		}
	}

	// Seed lastAriadneDatum so the first real Ariadne datum in a running
	// session is correctly deduplicated against historical data.
	if idx.config.PermissionedCandidatePolicy != "" {
		latest, err := idx.config.Metadata.GetLatestMidnightAriadneParams(nil)
		if err != nil {
			return fmt.Errorf("loading latest ariadne params: %w", err)
		}
		if latest != nil {
			idx.lastAriadneDatum = latest.Datum
			idx.lastAriadneOffset = latest.DatumOffset
		}
	}

	cp, err := idx.config.Metadata.GetBackfillCheckpoint(
		midnightCheckpointPhase,
		nil,
	)
	if err != nil {
		return fmt.Errorf("loading midnight checkpoint: %w", err)
	}
	if cp != nil {
		idx.checkpointSlot = cp.LastSlot
	}
	// Publish the resume point immediately: an indexer that never runs a
	// backfill (no BlockIterator) or that starts already caught up would
	// otherwise report slot 0 until its first live block.
	idx.metrics.setCheckpoint(idx.checkpointSlot)
	return nil
}

// Subscribe registers handlers for chain updates and durable ledger progress.
// It must be called before LedgerState.Start so that no event is missed.
// If Backfill is called before Subscribe, no ledger block producer should be
// running yet.
func (idx *Indexer) Subscribe() {
	idx.subID = idx.config.EventBus.SubscribeFuncWithBuffer(
		ledger.BlockEventType,
		event.EventQueueSize,
		idx.handleBlockEvent,
	)
	if idx.config.ResolveCommittedBlock != nil {
		idx.tipSubID = idx.config.EventBus.SubscribeFunc(
			ledger.TipEventType,
			func(event.Event) { idx.drainDeferredWithLock() },
		)
	}
}

// Backfill replays all stored blocks from the last checkpoint through the
// database. The configured slot resolvers must already be usable before this
// method is called.
func (idx *Indexer) Backfill() error {
	if idx.config.BlockIterator == nil {
		return nil
	}
	return idx.backfill()
}

// Start runs catch-up backfill and then subscribes to live events. Callers must
// ensure slot-to-epoch and slot-to-time conversion are ready and that ledger
// block processing has not started yet, so there is no overlap between
// backfill and live events.
func (idx *Indexer) Start() error {
	if err := idx.preflightRegistrationRebuildIfNeeded(); err != nil {
		return err
	}
	if err := idx.Backfill(); err != nil {
		return err
	}
	if err := idx.rebuildRegistrationStateIfNeeded(); err != nil {
		return err
	}
	if err := idx.loadTrackedUTxOs(); err != nil {
		return fmt.Errorf("midnight indexer: loading tracked utxos after backfill: %w", err)
	}
	idx.Subscribe()
	return nil
}

func (idx *Indexer) registrationFingerprint() string {
	data := []byte("v1\x00" + idx.config.AuthTokenPolicyID + "\x00" + idx.config.AuthTokenAssetName + "\x00" + idx.config.MappingValidatorAddress)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (idx *Indexer) rebuildRegistrationStateIfNeeded() error {
	fingerprint := idx.registrationFingerprint()
	completed, err := idx.config.Metadata.GetSyncState(
		midnightRegistrationFingerprintKey, nil,
	)
	if err != nil {
		return fmt.Errorf("midnight indexer: reading registration policy fingerprint: %w", err)
	}
	pending, err := idx.config.Metadata.GetSyncState(
		midnightRegistrationPendingKey, nil,
	)
	if err != nil {
		return fmt.Errorf("midnight indexer: reading registration rebuild marker: %w", err)
	}
	if completed == fingerprint && pending == "" {
		return nil
	}

	rowsExist, err := idx.config.Metadata.MidnightRegistrationStateExists(nil)
	if err != nil {
		return fmt.Errorf("midnight indexer: checking registration state: %w", err)
	}
	if idx.config.CanonicalBlockIterator == nil || idx.config.LedgerTipBlock == nil {
		if rowsExist || pending != "" {
			return errors.New("midnight indexer: cannot rebuild registration history without retained-block iterator and applied-tip resolver")
		}
		return idx.completeRegistrationRebuild(fingerprint, 0)
	}

	tip, last, err := idx.preflightRegistrationHistory()
	if err != nil {
		return fmt.Errorf("midnight indexer: registration rebuild preflight: %w", err)
	}
	if tip == nil && (rowsExist || pending != "") {
		return errors.New("midnight indexer: cannot rebuild existing registration state when the applied tip is at origin")
	}
	if tip != nil && (last == nil || last.Slot != tip.Slot || last.Number != tip.Number || !bytes.Equal(last.Hash, tip.Hash)) {
		return fmt.Errorf("midnight indexer: registration rebuild history ends at %v, applied tip is slot=%d number=%d hash=%x", last, tip.Slot, tip.Number, tip.Hash)
	}

	txn := idx.config.Metadata.Transaction(context.Background())
	if txn == nil {
		return errors.New("midnight indexer: starting registration rebuild transaction returned nil")
	}
	if err := idx.config.Metadata.ResetMidnightRegistrationState(txn); err != nil {
		_ = txn.Rollback()
		return fmt.Errorf("midnight indexer: clearing registration state: %w", err)
	}
	if err := idx.config.Metadata.SetSyncState(
		midnightRegistrationPendingKey, fingerprint, txn,
	); err != nil {
		_ = txn.Rollback()
		return fmt.Errorf("midnight indexer: marking registration rebuild pending: %w", err)
	}
	if err := idx.config.Metadata.SetBackfillCheckpoint(&models.BackfillCheckpoint{
		Phase: midnightRegistrationCheckpointPhase,
	}, txn); err != nil {
		_ = txn.Rollback()
		return fmt.Errorf("midnight indexer: resetting registration checkpoint: %w", err)
	}
	if err := txn.Commit(); err != nil {
		return fmt.Errorf("midnight indexer: committing registration rebuild start: %w", err)
	}

	idx.mu.Lock()
	clear(idx.regUTxOs)
	idx.mu.Unlock()
	lastSlot, err := idx.replayCanonicalRegistrationHistory(tip)
	if err != nil {
		return err
	}
	if last != nil && lastSlot != last.Slot {
		return fmt.Errorf("midnight indexer: registration rebuild replay stopped at slot %d, expected %d", lastSlot, last.Slot)
	}
	return idx.completeRegistrationRebuild(fingerprint, lastSlot)
}

// preflightRegistrationRebuildIfNeeded verifies retained canonical coverage
// before ordinary backfill can write any Midnight state. The migration repeats
// this check immediately before its destructive transaction.
func (idx *Indexer) preflightRegistrationRebuildIfNeeded() error {
	fingerprint, err := idx.config.Metadata.GetSyncState(midnightRegistrationFingerprintKey, nil)
	if err != nil {
		return fmt.Errorf("midnight indexer: reading registration policy fingerprint: %w", err)
	}
	pending, err := idx.config.Metadata.GetSyncState(midnightRegistrationPendingKey, nil)
	if err != nil {
		return fmt.Errorf("midnight indexer: reading registration rebuild marker: %w", err)
	}
	if fingerprint == idx.registrationFingerprint() && pending == "" {
		return nil
	}
	rowsExist, err := idx.config.Metadata.MidnightRegistrationStateExists(nil)
	if err != nil {
		return fmt.Errorf("midnight indexer: checking registration state: %w", err)
	}
	if idx.config.CanonicalBlockIterator == nil || idx.config.LedgerTipBlock == nil {
		if rowsExist || pending != "" {
			return errors.New("midnight indexer: cannot rebuild registration history without retained-block iterator and applied-tip resolver")
		}
		return nil
	}
	tip, last, err := idx.preflightRegistrationHistory()
	if err != nil {
		return fmt.Errorf("midnight indexer: registration rebuild preflight: %w", err)
	}
	if tip == nil && (rowsExist || pending != "") {
		return errors.New("midnight indexer: cannot rebuild existing registration state when the applied tip is at origin")
	}
	if tip != nil && (last == nil || last.Slot != tip.Slot || last.Number != tip.Number || !bytes.Equal(last.Hash, tip.Hash)) {
		return fmt.Errorf("midnight indexer: registration rebuild history ends at %v, applied tip is slot=%d number=%d hash=%x", last, tip.Slot, tip.Number, tip.Hash)
	}
	return nil
}

func (idx *Indexer) replayCanonicalRegistrationHistory(tip *models.Block) (uint64, error) {
	if tip == nil {
		return 0, nil
	}
	if tip.ID == math.MaxUint64 {
		return 0, errors.New("midnight indexer: applied tip index cannot be represented as an exclusive range end")
	}
	var last models.Block
	idx.metrics.beginBackfill()
	defer idx.metrics.endBackfill()
	err := idx.config.CanonicalBlockIterator(1, tip.ID+1, func(block models.Block) error {
		txs, err := idx.blockTransactions(block)
		if err != nil {
			return fmt.Errorf("midnight indexer: registration rebuild: decode block slot=%d number=%d: %w", block.Slot, block.Number, err)
		}
		timestamp, err := idx.blockTimestamp(block.Slot)
		if err != nil {
			return err
		}
		if err := idx.processRegistrationBlock(block, txs, timestamp); err != nil {
			return fmt.Errorf("midnight indexer: registration rebuild: process block slot=%d number=%d: %w", block.Slot, block.Number, err)
		}
		if err := idx.config.Metadata.SetBackfillCheckpoint(&models.BackfillCheckpoint{
			Phase: midnightRegistrationCheckpointPhase, LastSlot: block.Slot,
		}, nil); err != nil {
			return fmt.Errorf("midnight indexer: registration rebuild: checkpoint slot=%d number=%d: %w", block.Slot, block.Number, err)
		}
		last = block
		return nil
	})
	if err != nil {
		return 0, err
	}
	if last.ID != tip.ID || last.Slot != tip.Slot || last.Number != tip.Number || !bytes.Equal(last.Hash, tip.Hash) {
		return 0, fmt.Errorf("midnight indexer: registration replay ended at index=%d slot=%d number=%d hash=%x, want index=%d slot=%d number=%d hash=%x", last.ID, last.Slot, last.Number, last.Hash, tip.ID, tip.Slot, tip.Number, tip.Hash)
	}
	return last.Slot, nil
}

// bindPayloads makes the writes of txn record their datums as offsets into
// block. A block with no body binds nothing, so a write of a datum through
// txn fails unless the transaction already names a block.
func (idx *Indexer) bindPayloads(txn types.Txn, block models.Block) error {
	setter, ok := txn.(types.PayloadLocatorSetter)
	if !ok {
		return nil
	}
	var locator types.PayloadLocator
	var err error
	if idx.config.BlockPayloads != nil {
		locator, err = idx.config.BlockPayloads(context.Background(), block)
	}
	if err == nil && locator == nil && len(block.Cbor) != 0 {
		locator, err = types.NewBlockPayloadLocator(
			block.Slot, block.Hash, block.Cbor,
		)
	}
	if err == nil && locator == nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf(
			"midnight indexer: locate payloads of block %d: %w",
			block.Number, err,
		)
	}
	setter.SetPayloadLocator(locator)
	return nil
}

// locateDatumIn returns the offset of datum in the block txn writes, taken
// inside the CBOR of the output that carries it, so the offset names the output's own bytes
// and not an identical datum earlier in the block.
func locateDatumIn(txn types.Txn, datum, container []byte) ([]byte, error) {
	source, ok := txn.(types.PayloadLocatorSource)
	if !ok || source.PayloadLocator() == nil {
		return nil, types.ErrPayloadLocatorRequired
	}
	locator := source.PayloadLocator()
	if contained, ok := locator.(types.ContainedPayloadLocator); ok &&
		len(container) > 0 {
		return contained.LocatePayloadIn(datum, container)
	}
	return locator.LocatePayload(datum)
}

// processRegistrationBlock replays only the registration UTxO lifecycle.
// Historical rebuilds must not touch other Midnight tables or their in-memory
// state while replacing registration policy-derived rows.
func (idx *Indexer) processRegistrationBlock(
	block models.Block,
	txs []lcommon.Transaction,
	timestampMs uint64,
) error {
	txn := idx.config.Metadata.Transaction(context.Background())
	if txn == nil {
		return errors.New("midnight indexer: registration rebuild transaction returned nil")
	}
	defer txn.Rollback() //nolint:errcheck
	if err := idx.bindPayloads(txn, block); err != nil {
		return err
	}
	journal := newMapJournal[utxoKey, registrationUTxO]()
	committed := false
	defer func() {
		if committed {
			return
		}
		idx.mu.Lock()
		journal.undo(idx.regUTxOs)
		idx.mu.Unlock()
	}()

	for txIndex, tx := range txs {
		txHash := tx.Id().Bytes()
		for _, input := range tx.Consumed() {
			inputHash := input.Id().Bytes()
			key := utxoKey{TxHash: hex.EncodeToString(inputHash), Index: input.Index()}
			idx.mu.RLock()
			registration, found := idx.regUTxOs[key]
			idx.mu.RUnlock()
			if !found {
				continue
			}
			row := &models.MidnightDeregistration{
				FullDatum:       registration.FullDatum,
				FullDatumOffset: registration.FullDatumOffset,
				TxHash:          txHash, UtxoTxHash: inputHash, UtxoIndex: input.Index(),
				BlockNumber: block.Number, BlockHash: block.Hash,
				TxIndex: uint32(txIndex), BlockTimestampMs: timestampMs,
			}
			if err := idx.config.Metadata.CreateMidnightDeregistration(txn, row); err != nil {
				return fmt.Errorf("write deregistration tx=%s input=%s#%d: %w", hex.EncodeToString(txHash), key.TxHash, key.Index, err)
			}
			idx.mu.Lock()
			journal.record(idx.regUTxOs, key)
			delete(idx.regUTxOs, key)
			idx.mu.Unlock()
		}

		if idx.config.MappingValidatorAddress == "" {
			continue
		}
		for _, produced := range tx.Produced() {
			outputIndex := produced.Id.Index()
			output := produced.Output
			if output.Address().String() != idx.config.MappingValidatorAddress || !idx.hasAuthToken(output) {
				continue
			}
			datum := output.Datum()
			if datum == nil || len(datum.Cbor()) == 0 {
				continue
			}
			outIndex := uint32(outputIndex)
			datumCBOR := datum.Cbor()
			datumOffset, err := locateDatumIn(txn, datumCBOR, output.Cbor())
			if err != nil {
				return fmt.Errorf("locate registration datum tx=%s output=%d: %w", hex.EncodeToString(txHash), outIndex, err)
			}
			row := &models.MidnightRegistration{
				FullDatum: datumCBOR, FullDatumOffset: datumOffset, TxHash: txHash, OutputIndex: outIndex,
				BlockNumber: block.Number, BlockHash: block.Hash,
				TxIndex: uint32(txIndex), BlockTimestampMs: timestampMs,
			}
			if err := idx.config.Metadata.CreateMidnightRegistration(txn, row); err != nil {
				return fmt.Errorf("write registration tx=%s output=%d: %w", hex.EncodeToString(txHash), outIndex, err)
			}
			key := utxoKey{TxHash: hex.EncodeToString(txHash), Index: outIndex}
			idx.mu.Lock()
			journal.record(idx.regUTxOs, key)
			idx.regUTxOs[key] = registrationUTxO{
				FullDatum:       datumCBOR,
				FullDatumOffset: row.FullDatumOffset,
			}
			idx.mu.Unlock()
		}
	}
	if err := txn.Commit(); err != nil {
		return fmt.Errorf("commit registration rebuild block %d: %w", block.Number, err)
	}
	committed = true
	return nil
}

func (idx *Indexer) completeRegistrationRebuild(fingerprint string, lastSlot uint64) error {
	txn := idx.config.Metadata.Transaction(context.Background())
	if txn == nil {
		return errors.New("midnight indexer: starting registration rebuild completion transaction returned nil")
	}
	if err := idx.config.Metadata.SetSyncState(
		midnightRegistrationFingerprintKey, fingerprint, txn,
	); err != nil {
		_ = txn.Rollback()
		return fmt.Errorf("midnight indexer: saving registration policy fingerprint: %w", err)
	}
	if err := idx.config.Metadata.DeleteSyncState(midnightRegistrationPendingKey, txn); err != nil {
		_ = txn.Rollback()
		return fmt.Errorf("midnight indexer: clearing registration rebuild marker: %w", err)
	}
	if err := idx.config.Metadata.SetBackfillCheckpoint(&models.BackfillCheckpoint{
		Phase: midnightRegistrationCheckpointPhase, LastSlot: lastSlot, Completed: true,
	}, txn); err != nil {
		_ = txn.Rollback()
		return fmt.Errorf("midnight indexer: completing registration checkpoint: %w", err)
	}
	if err := txn.Commit(); err != nil {
		return fmt.Errorf("midnight indexer: committing registration rebuild completion: %w", err)
	}
	return nil
}

func (idx *Indexer) preflightRegistrationHistory() (*models.Block, *models.Block, error) {
	tip, err := idx.config.LedgerTipBlock()
	if err != nil {
		return nil, nil, fmt.Errorf("resolve applied tip: %w", err)
	}
	endIndex := uint64(1)
	if tip != nil {
		if tip.ID == math.MaxUint64 {
			return nil, nil, errors.New("applied tip index cannot be represented as an exclusive range end")
		}
		endIndex = tip.ID + 1
	}
	var previous, last *models.Block
	err = idx.config.CanonicalBlockIterator(1, endIndex, func(stored models.Block) error {
		if stored.ID == 0 {
			return errors.New("synthetic block encountered in canonical history")
		}
		decoded, err := stored.Decode()
		if err != nil {
			return fmt.Errorf("decode slot=%d: %w", stored.Slot, err)
		}
		if uint(decoded.Type()) != stored.Type || decoded.BlockNumber() != stored.Number || !bytes.Equal(decoded.Hash().Bytes(), stored.Hash) || !bytes.Equal(decoded.PrevHash().Bytes(), stored.PrevHash) {
			return fmt.Errorf("stored metadata disagrees with decoded block at slot=%d", stored.Slot)
		}
		if previous == nil {
			if decoded.BlockNumber() != 0 {
				return fmt.Errorf("retained history begins at block number %d, want 0", decoded.BlockNumber())
			}
		} else {
			if previous.Number == math.MaxUint64 {
				return errors.New("retained block number overflows uint64")
			}
			wantNumber := previous.Number + 1
			isEBB := decoded.Type() == ouroborosledger.BlockTypeByronEbb
			validNumber := decoded.BlockNumber() == wantNumber ||
				(isEBB && decoded.BlockNumber() == previous.Number)
			if stored.Slot <= previous.Slot || !validNumber || !bytes.Equal(decoded.PrevHash().Bytes(), previous.Hash) {
				return fmt.Errorf("retained history is discontinuous at slot=%d number=%d", stored.Slot, decoded.BlockNumber())
			}
		}
		copyOfBlock := stored
		previous = &copyOfBlock
		last = &copyOfBlock
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	if tip == nil && last != nil {
		return nil, nil, errors.New("retained blocks exist but applied tip is at origin")
	}
	return tip, last, nil
}

// blockTransactions returns the transactions a stored block represents, which
// for a Leios certifying ranking block are those of the endorser block it
// certifies rather than any carried in its own body.
func (idx *Indexer) blockTransactions(
	block models.Block,
) ([]lcommon.Transaction, error) {
	if idx.config.blockDecoder != nil {
		return idx.config.blockDecoder(block)
	}
	if idx.config.BlockTransactions != nil {
		return idx.config.BlockTransactions(context.Background(), block)
	}
	decoded, err := block.Decode()
	if err != nil {
		return nil, err
	}
	return decoded.Transactions(), nil
}

// backfillEndSlot resolves the exclusive upper bound of the catch-up sweep.
// It is one past the applied ledger tip, so the tip block itself is included
// and every later stored block is left to ledger replay. A nil resolver keeps
// the unbounded sweep; a failing one is fatal rather than silently falling
// back to it, because an unbounded sweep is precisely the behaviour the bound
// exists to prevent.
func (idx *Indexer) backfillEndSlot() (uint64, error) {
	if idx.config.LedgerTipSlot == nil {
		return math.MaxUint64, nil
	}
	tipSlot, err := idx.config.LedgerTipSlot()
	if err != nil {
		return 0, fmt.Errorf(
			"midnight indexer: backfill: resolving ledger tip: %w",
			err,
		)
	}
	if tipSlot == math.MaxUint64 {
		return math.MaxUint64, nil
	}
	return tipSlot + 1, nil
}

// backfill iterates the blocks stored in the database from the last checkpoint
// slot through the applied ledger tip and processes each one through the
// midnight indexer.
func (idx *Indexer) backfill() error {
	endSlot, err := idx.backfillEndSlot()
	if err != nil {
		return err
	}
	// endSlot is exclusive, so the last slot this sweep can reach is one
	// below it. Report that, not endSlot, so the logged target and the gauge
	// are both ledger-tip slots and comparable to checkpointSlot.
	bounded := endSlot != math.MaxUint64
	if bounded {
		idx.metrics.setBackfillTarget(endSlot - 1)
	}
	// A checkpoint at or past the exclusive end means the last processed
	// block already is the ledger tip: there is no gap to close.
	if idx.checkpointSlot >= endSlot {
		if idx.config.Logger != nil {
			idx.config.Logger.Info(
				"midnight indexer: backfill: already at ledger tip",
				"checkpoint_slot", idx.checkpointSlot,
			)
		}
		return nil
	}
	if idx.config.Logger != nil {
		if bounded {
			idx.config.Logger.Info(
				"midnight indexer: backfill: catching up to ledger tip",
				"checkpoint_slot", idx.checkpointSlot,
				"target_slot", endSlot-1,
				"slots_behind", endSlot-1-idx.checkpointSlot,
			)
		} else {
			// No resolver was configured, so there is no target to be behind
			// of; say so rather than reporting a gap against MaxUint64.
			idx.config.Logger.Info(
				"midnight indexer: backfill: scanning all stored blocks",
				"checkpoint_slot", idx.checkpointSlot,
			)
		}
	}
	idx.metrics.beginBackfill()
	defer idx.metrics.endBackfill()
	return idx.config.BlockIterator(
		idx.checkpointSlot,
		endSlot,
		func(block models.Block) error {
			txs, err := idx.blockTransactions(block)
			if err != nil {
				return fmt.Errorf(
					"midnight indexer: backfill: decode block slot=%d block=%d: %w",
					block.Slot,
					block.Number,
					err,
				)
			}
			timestampMs, err := idx.blockTimestamp(block.Slot)
			if err != nil {
				return err
			}
			if err := idx.processBlockCheckpointed(block, txs, timestampMs); err != nil {
				return fmt.Errorf(
					"midnight indexer: backfill: process block slot=%d block=%d: %w",
					block.Slot,
					block.Number,
					err,
				)
			}
			return nil
		},
	)
}

// Stop unsubscribes from block events, waiting for any in-flight handler
// until it finishes or ctx expires. A plain Unsubscribe only stops future
// deliveries, so a handler goroutine that already dequeued a block event
// could still be executing (writing to the database) when Stop returns --
// the live database restore/truncate path (node_lifecycle.go) calls Stop
// and then closes/reopens the node's storage while the process keeps
// running, so an in-flight write finishing after that point is a real
// use-after-close risk, not just a benign leak during a normal process
// shutdown. A non-nil return means the handler may still be using storage.
func (idx *Indexer) Stop(ctx context.Context) error {
	idx.stopped.Store(true)
	idx.retryMu.Lock()
	if idx.retry != nil {
		idx.retry.Stop()
		idx.retry = nil
	}
	idx.retryMu.Unlock()
	err := idx.config.EventBus.UnsubscribeAndWaitContext(
		ctx, ledger.BlockEventType, idx.subID,
	)
	if idx.tipSubID != 0 {
		err = errors.Join(err, idx.config.EventBus.UnsubscribeAndWaitContext(
			ctx, ledger.TipEventType, idx.tipSubID,
		))
	}
	// A retry already running on the timer's goroutine can still be writing to
	// storage; wait it out. It stops after its current event because stopped
	// is set.
	idle := make(chan struct{})
	go func() {
		idx.eventMu.Lock()
		idx.eventMu.Unlock() //nolint:staticcheck // empty section waits for the holder
		close(idle)
	}()
	select {
	case <-idle:
	case <-ctx.Done():
		if err == nil {
			err = ctx.Err()
		}
	}
	return err
}

func (idx *Indexer) blockTimestamp(slot uint64) (uint64, error) {
	if idx.config.SlotTimer == nil {
		return 0, errors.New("midnight indexer: slot timer unavailable")
	}
	t, err := idx.config.SlotTimer.SlotToTime(slot)
	if err != nil {
		return 0, fmt.Errorf("midnight indexer: timestamp for slot %d: %w", slot, err)
	}
	if t.UnixMilli() < 0 {
		return 0, fmt.Errorf("midnight indexer: negative timestamp for slot %d", slot)
	}
	return uint64(t.UnixMilli()), nil
}

// fatal logs err and forwards it to FatalErrorFunc (typically node cancel).
// Called when the indexer cannot continue without risking a checkpoint gap.
func (idx *Indexer) fatal(err error) {
	idx.mu.Lock()
	idx.failed = true
	idx.mu.Unlock()
	if idx.config.Logger != nil {
		idx.config.Logger.Error("midnight indexer fatal error", "error", err)
	}
	if idx.config.FatalErrorFunc != nil {
		idx.config.FatalErrorFunc(err)
	}
}

// defaultRetryInterval is how often a deferred block is retried when no
// later event retries it first.
const defaultRetryInterval = 2 * time.Second

// handleBlockEvent is the SubscribeFunc callback. Every event joins an ordered
// queue drained head first. A block awaiting ledger commit or its certified
// closure holds back the events behind it.
func (idx *Indexer) handleBlockEvent(evt event.Event) {
	blockEvt, ok := evt.Data.(ledger.BlockEvent)
	if !ok {
		return
	}
	idx.eventMu.Lock()
	defer idx.eventMu.Unlock()
	if idx.stopped.Load() || idx.hasFailed() {
		return
	}
	if blockEvt.Action == ledger.BlockActionUndo {
		if idx.dropDeferredApply(blockEvt.Block.Hash) &&
			(idx.config.BlockIterator == nil ||
				blockEvt.Block.Slot > idx.checkpointSlot) {
			// A deferred block at or below the persisted checkpoint can
			// already have rows from an earlier process.
			idx.drainDeferred()
			return
		}
	}
	if len(idx.deferred) != 0 && blockEvt.Action == ledger.BlockActionApply &&
		idx.canReloadDeferredBody() {
		blockEvt.Block.Cbor = nil
	}
	idx.deferred = append(idx.deferred, blockEvt)
	idx.drainDeferred()
}

func (idx *Indexer) canReloadDeferredBody() bool {
	return idx.config.ResolveCommittedBlock != nil &&
		!idx.config.RetainDeferredBlockBodies
}

func (idx *Indexer) logger() *slog.Logger {
	if idx.config.Logger != nil {
		return idx.config.Logger
	}
	return slog.Default()
}

func (idx *Indexer) hasFailed() bool {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.failed
}

// dropDeferredApply removes the queued Apply of the block with this hash and
// reports whether there was one. The caller holds eventMu.
func (idx *Indexer) dropDeferredApply(hash []byte) bool {
	for i, queued := range idx.deferred {
		if queued.Action == ledger.BlockActionApply &&
			bytes.Equal(queued.Block.Hash, hash) {
			idx.deferred = slices.Delete(idx.deferred, i, i+1)
			return true
		}
	}
	return false
}

// drainDeferred indexes queued events oldest first and schedules a retry when
// the head is blocked. The caller holds eventMu.
func (idx *Indexer) drainDeferred() {
	for len(idx.deferred) > 0 {
		if idx.stopped.Load() || idx.hasFailed() {
			return
		}
		queued := idx.deferred[0]
		if !idx.indexEvent(queued) {
			// Startup can announce the entire stored suffix before ledger
			// replay starts. Keep its points without retaining block bodies.
			if idx.canReloadDeferredBody() {
				idx.deferred[0].Block.Cbor = nil
			}
			idx.scheduleRetry()
			return
		}
		idx.deferred[0] = ledger.BlockEvent{}
		idx.deferred = idx.deferred[1:]
	}
	idx.deferred = nil
	if idx.deferring {
		idx.deferring = false
		idx.logger().Info(
			"midnight indexer: certified closure available, resumed indexing",
		)
	}
}

// scheduleRetry arms the retry timer unless one is already pending.
func (idx *Indexer) scheduleRetry() {
	idx.retryMu.Lock()
	defer idx.retryMu.Unlock()
	if idx.retry != nil || idx.stopped.Load() {
		return
	}
	interval := idx.config.retryInterval
	if interval <= 0 {
		interval = defaultRetryInterval
	}
	idx.retry = time.AfterFunc(interval, idx.retryDeferred)
}

func (idx *Indexer) retryDeferred() {
	idx.retryMu.Lock()
	idx.retry = nil
	idx.retryMu.Unlock()
	idx.drainDeferredWithLock()
}

func (idx *Indexer) drainDeferredWithLock() {
	idx.eventMu.Lock()
	defer idx.eventMu.Unlock()
	idx.drainDeferred()
}

// indexEvent returns false to keep an Apply queued while it awaits commit
// or its certified closure.
func (idx *Indexer) indexEvent(blockEvt ledger.BlockEvent) bool {
	switch blockEvt.Action {
	case ledger.BlockActionUndo:
		if err := idx.rollbackBlock(blockEvt.Block); err != nil {
			idx.fatal(err)
		}
	case ledger.BlockActionApply:
		return idx.indexApply(blockEvt.Block)
	}
	return true
}

func (idx *Indexer) committedBlock(block models.Block) (*models.Block, error) {
	if idx.config.ResolveCommittedBlock == nil {
		return &block, nil
	}
	return idx.config.ResolveCommittedBlock(block)
}

// indexApply waits for the ledger commit and any certified endorser-block
// closure before writing queryable rows.
func (idx *Indexer) indexApply(admitted models.Block) bool {
	block, err := idx.committedBlock(admitted)
	if err != nil {
		idx.fatal(fmt.Errorf(
			"midnight indexer: check ledger commit slot=%d block=%d: %w",
			admitted.Slot, admitted.Number, err,
		))
		return true
	}
	if block == nil {
		return false
	}
	txs, err := idx.blockTransactions(*block)
	if err != nil {
		if errors.Is(err, ledger.ErrCertifiedClosureUnavailable) {
			if !idx.deferring {
				idx.deferring = true
				idx.logger().Warn(
					"midnight indexer: deferring block until its certified closure is available",
					"slot", block.Slot,
					"block", block.Number,
					"error", err,
				)
			}
			return false
		}
		idx.fatal(fmt.Errorf(
			"midnight indexer: decode block slot=%d block=%d: %w",
			block.Slot, block.Number, err,
		))
		return true
	}
	timestampMs, err := idx.blockTimestamp(block.Slot)
	if err != nil {
		idx.fatal(err)
		return true
	}
	// Epoch resolution and advance happen inside processBlock (it must
	// also handle the backfill path, which calls processBlock directly),
	// so that the epoch-snapshot write it can trigger is covered by the
	// same block-scoped write transaction as every other row this block
	// produces, instead of committing separately beforehand.
	write := idx.processBlock
	if idx.config.BlockIterator != nil {
		write = idx.processBlockCheckpointed
	}
	if err := write(*block, txs, timestampMs); err != nil {
		idx.fatal(fmt.Errorf(
			"midnight indexer: process block slot=%d block=%d: %w",
			block.Slot, block.Number, err,
		))
	}
	return true
}

// errIncompleteRollback marks a rollback whose database changes committed but
// whose in-memory candidate set could not be fully restored, so the index no
// longer matches the chain.
var errIncompleteRollback = errors.New("midnight indexer: incomplete rollback")

// rollbackBlock undoes all midnight_* rows written for the given block and
// restores the in-memory tracking sets to their pre-block state. Every
// database change runs in one transaction and the in-memory changes are
// applied only after it commits, so a failure leaves both the database and
// memory exactly as they were. handleBlockEvent reports the failure through
// FatalErrorFunc, which stops the node; the consumed undo event is not
// automatically replayed after restart.
// Order: undo spends/deregistrations first (restore UTxOs), then undo
// creates/registrations (remove UTxOs), so a UTxO created and spent within
// the same block ends up correctly absent from memory after the rollback.
//
// A block that cannot be decoded cannot have the candidate outputs it created
// removed; the rest of the rollback still commits and the returned error wraps
// errIncompleteRollback.
//
// This deletes rows a prior, already-committed call to processBlock counted
// via recordBlockEvents. blocksIndexed/eventsTotal are intentionally not
// decremented here -- see newIndexerMetrics -- so a chain reorg leaves both
// counters ahead of the database's live row counts by however much this
// rollback just removed.
func (idx *Indexer) rollbackBlock(block models.Block) error {
	md := idx.config.Metadata
	// context.Background(): the rollback runs off an EventBus callback with no
	// context of its own, the same boundary processBlock documents.
	txn := md.Transaction(context.Background())
	defer txn.Rollback() //nolint:errcheck

	// memory collects the in-memory effects, applied under idx.mu once the
	// transaction has committed.
	var memory []func()
	fail := func(step string, err error) error {
		return fmt.Errorf(
			"midnight indexer: rollback %s block=%d: %w",
			step, block.Number, err,
		)
	}

	if idx.cnightEnabled {
		spends, err := md.DeleteMidnightAssetSpendsByBlock(txn, block.Number)
		if err != nil {
			return fail("asset spends", err)
		}
		creates, err := md.DeleteMidnightAssetCreatesByBlock(txn, block.Number)
		if err != nil {
			return fail("asset creates", err)
		}
		memory = append(memory, func() {
			for _, s := range spends {
				idx.cNightUTxOs[utxoKey{
					TxHash: hex.EncodeToString(s.UtxoTxHash),
					Index:  s.UtxoIndex,
				}] = cNightUTxO{Address: s.Address, Quantity: s.Quantity}
			}
			for _, c := range creates {
				delete(idx.cNightUTxOs, utxoKey{
					TxHash: hex.EncodeToString(c.TxHash),
					Index:  c.OutputIndex,
				})
			}
		})
	}

	if idx.config.MappingValidatorAddress != "" {
		deregs, err := md.DeleteMidnightDeregistrationsByBlock(
			txn,
			block.Number,
		)
		if err != nil {
			return fail("deregistrations", err)
		}
		regs, err := md.DeleteMidnightRegistrationsByBlock(txn, block.Number)
		if err != nil {
			return fail("registrations", err)
		}
		memory = append(memory, func() {
			for _, d := range deregs {
				idx.regUTxOs[utxoKey{
					TxHash: hex.EncodeToString(d.UtxoTxHash),
					Index:  d.UtxoIndex,
				}] = registrationUTxO{
					FullDatum:       d.FullDatum,
					FullDatumOffset: d.FullDatumOffset,
				}
			}
			for _, r := range regs {
				delete(idx.regUTxOs, utxoKey{
					TxHash: hex.EncodeToString(r.TxHash),
					Index:  r.OutputIndex,
				})
			}
		})
	}

	if len(idx.techCommitteeAddrBytes) > 0 || len(idx.councilAddrBytes) > 0 {
		if err := md.DeleteMidnightGovernanceDatumsByBlock(txn, block.Number); err != nil {
			return fail("governance datums", err)
		}
	}

	if len(idx.permCandidatePolicyBytes) > 0 {
		apply, err := idx.rollbackAriadne(txn, block.Number)
		if err != nil {
			return fail("ariadne params", err)
		}
		memory = append(memory, apply)
	}

	var incomplete error
	if len(idx.candidateAddrBytes) > 0 {
		apply, err := idx.rollbackCandidateSnapshots(txn, block)
		if err != nil {
			return fail("epoch candidate snapshots", err)
		}
		memory = append(memory, apply)
		apply, err = idx.rollbackCandidateSpends(txn, block.Number)
		if err != nil {
			return fail("candidate spends", err)
		}
		memory = append(memory, apply)
		txs, err := idx.blockTransactions(block)
		if err != nil {
			// The in-memory candidate outputs this block created cannot be
			// removed, so their MidnightCommitteeCandidateRegistration
			// provenance rows must be RETAINED, not deleted: a later epoch
			// snapshot may still serialize those candidates, and
			// GetEpochCandidates needs the provenance to fill in
			// tx_inputs/slot_number/tx_index/block_number.
			incomplete = fmt.Errorf(
				"%w: block=%d: decode block, created candidates not removed: %w",
				errIncompleteRollback,
				block.Number,
				err,
			)
		} else {
			memory = append(memory, func() { idx.removeCandidateCreates(txs) })
			// The created candidates leave the in-memory set, so their
			// provenance rows are deleted in lockstep, preserving the
			// invariant that every in-memory candidate has a registration row.
			if err := md.DeleteMidnightCommitteeCandidateRegistrationsByBlock(
				txn,
				block.Number,
			); err != nil {
				return fail("committee candidate registrations", err)
			}
		}
	}

	// Restore currentEpoch if this block caused an epoch advance. Without
	// this, a re-applied block at the same slot would see
	// epoch <= currentEpoch and be assigned the wrong (post-transition) epoch.
	apply, err := idx.rollbackEpochTransition(txn, block.Number)
	if err != nil {
		return fail("epoch transition", err)
	}
	memory = append(memory, apply)

	if err := txn.Commit(); err != nil {
		return fail("commit", err)
	}
	idx.mu.Lock()
	for _, apply := range memory {
		apply()
	}
	idx.mu.Unlock()
	return incomplete
}

// rollbackCandidateSnapshots deletes the epoch candidate snapshots written by
// the block. The returned function, run under idx.mu once txn has committed,
// clears the in-memory snapshot marker.
func (idx *Indexer) rollbackCandidateSnapshots(
	txn types.Txn,
	block models.Block,
) (func(), error) {
	if err := idx.config.Metadata.DeleteMidnightEpochCandidatesByBlock(
		txn,
		block.Number,
	); err != nil {
		return nil, err
	}
	return func() {
		idx.hasSnapshotEpoch = false
		idx.snapshotEpoch = 0
	}, nil
}

// rollbackAriadne restores the Ariadne rows the block upserted from its
// journal and consumes the journal. The returned function, run under idx.mu
// once txn has committed, refreshes the deduplication datum from the restored
// rows.
func (idx *Indexer) rollbackAriadne(
	txn types.Txn,
	blockNumber uint64,
) (func(), error) {
	md := idx.config.Metadata
	entries, err := md.FindMidnightAriadneRollbacksByBlock(txn, blockNumber)
	if err != nil {
		return nil, fmt.Errorf("load ariadne rollback journal: %w", err)
	}
	for _, entry := range entries {
		if entry.PreviousExists {
			err = md.UpsertMidnightAriadneParams(
				txn,
				&models.MidnightAriadneParams{
					Epoch:       entry.Epoch,
					Datum:       bytes.Clone(entry.PreviousDatum),
					DatumOffset: entry.PreviousDatumOffset,
				},
			)
		} else {
			err = md.DeleteMidnightAriadneParamsByEpoch(txn, entry.Epoch)
		}
		if err != nil {
			return nil, fmt.Errorf(
				"restore ariadne epoch %d: %w",
				entry.Epoch,
				err,
			)
		}
	}
	if err := md.DeleteMidnightAriadneRollbacksByBlock(txn, blockNumber); err != nil {
		return nil, fmt.Errorf("delete ariadne rollback journal: %w", err)
	}
	latest, err := md.GetLatestMidnightAriadneParams(txn)
	if err != nil {
		return nil, fmt.Errorf("refresh ariadne dedupe: %w", err)
	}
	return func() {
		if latest == nil {
			idx.lastAriadneDatum = nil
			idx.lastAriadneOffset = nil
		} else {
			idx.lastAriadneDatum = bytes.Clone(latest.Datum)
			idx.lastAriadneOffset = latest.DatumOffset
		}
	}, nil
}

// rollbackCandidateSpends reads and consumes the persisted journal of
// candidate UTxOs the block spent. The returned function, run under idx.mu
// once txn has committed, restores them to the in-memory candidate set. It
// does not require block decoding.
func (idx *Indexer) rollbackCandidateSpends(
	txn types.Txn,
	blockNumber uint64,
) (func(), error) {
	md := idx.config.Metadata
	removals, err := md.FindMidnightCandidateRemovalsByBlock(txn, blockNumber)
	if err != nil {
		return nil, fmt.Errorf("load candidate spend journal: %w", err)
	}
	restore := make(map[candidateKey][]byte, len(removals))
	restoreOffsets := make(map[candidateKey][]byte, len(removals))
	for _, removal := range removals {
		txHash, err := lcommon.NewBlake2b256Checked(removal.TxHash)
		if err != nil {
			return nil, fmt.Errorf(
				"candidate spend journal output %d: %w",
				removal.OutputIndex,
				err,
			)
		}
		key := candidateKey{TxHash: txHash, OutputIndex: removal.OutputIndex}
		restore[key] = bytes.Clone(removal.Datum)
		restoreOffsets[key] = removal.DatumOffset
	}
	if err := md.DeleteMidnightCandidateRemovalsByBlock(txn, blockNumber); err != nil {
		return nil, fmt.Errorf("delete candidate spend journal: %w", err)
	}
	return func() {
		maps.Copy(idx.candidates, restore)
		maps.Copy(idx.candidateOffsets, restoreOffsets)
	}, nil
}

// rollbackEpochTransition consumes the persisted epoch-transition journal
// entry for the block. The returned function, run under idx.mu once txn has
// committed, restores the epoch that preceded the block.
func (idx *Indexer) rollbackEpochTransition(
	txn types.Txn,
	blockNumber uint64,
) (func(), error) {
	md := idx.config.Metadata
	transition, err := md.GetMidnightEpochTransitionByBlock(txn, blockNumber)
	if err != nil {
		return nil, fmt.Errorf("load epoch transition journal: %w", err)
	}
	if transition == nil {
		return func() {}, nil
	}
	if err := md.DeleteMidnightEpochTransitionsByBlock(txn, blockNumber); err != nil {
		return nil, fmt.Errorf("delete epoch transition journal: %w", err)
	}
	return func() {
		idx.currentEpoch = transition.PreviousEpoch
		idx.hasCurrentEpoch = transition.PreviousExists
	}, nil
}

// removeCandidateCreates removes candidate UTxOs that were created by the
// rolled-back block from the in-memory set. idx.mu must be held.
func (idx *Indexer) removeCandidateCreates(txs []lcommon.Transaction) {
	for _, tx := range txs {
		txHashBytes := tx.Id().Bytes()
		for outIdx, out := range tx.Outputs() {
			addrBytes, _ := out.Address().Bytes()
			if bytes.Equal(addrBytes, idx.candidateAddrBytes) {
				var key candidateKey
				copy(key.TxHash[:], txHashBytes)
				key.OutputIndex = uint32(outIdx) //nolint:gosec
				delete(idx.candidates, key)
				delete(idx.candidateOffsets, key)
			}
		}
	}
}

// mapJournal records, for a single map, the pre-block value of every key
// that gets touched while processing a block — the first time each key is
// touched, not on every touch, so undo restores exactly the value the key
// had before this block started. Cost is proportional to the number of
// distinct keys this block mutates, not to the size of the live map.
type mapJournal[K comparable, V any] struct {
	before  map[K]V
	existed map[K]bool
}

func newMapJournal[K comparable, V any]() *mapJournal[K, V] {
	return &mapJournal[K, V]{before: make(map[K]V), existed: make(map[K]bool)}
}

// record captures m[key]'s current value and presence, if key has not
// already been recorded this block. Call before mutating m[key].
func (j *mapJournal[K, V]) record(m map[K]V, key K) {
	if _, seen := j.existed[key]; seen {
		return
	}
	v, ok := m[key]
	j.before[key] = v
	j.existed[key] = ok
}

// undo restores every key this journal recorded to its pre-block value, or
// deletes it if it did not exist before this block.
func (j *mapJournal[K, V]) undo(m map[K]V) {
	for key, existed := range j.existed {
		if existed {
			m[key] = j.before[key]
		} else {
			delete(m, key)
		}
	}
}

// blockMutationJournal records exactly the in-memory mutations
// processTx/processOutput (and the epoch-advance/candidate-snapshot/pruning
// steps around them) make while scanning one block, so a failed block's
// partial mutations can be undone in proportion to what this block changed
// rather than by cloning the indexer's entire live state on every block —
// cNightUTxOs, regUTxOs, and candidates hold all actively tracked UTxOs
// across the whole chain, so a full clone would cost O(total live state)
// per block instead of O(this block's changes).
//
// Without undoing these, a later write failing within the same block's
// transaction would roll back the DB while these mutations stood — memory
// and the database would disagree about whether the block's earlier rows
// exist.
type blockMutationJournal struct {
	cNightUTxOs *mapJournal[utxoKey, cNightUTxO]
	regUTxOs    *mapJournal[utxoKey, registrationUTxO]
	candidates  *mapJournal[candidateKey, []byte]

	candidateOffsets *mapJournal[candidateKey, []byte]
	// Scalars mutated at most a handful of times per block; recording the
	// single pre-block value is already O(1).
	lastAriadneDatumBefore  []byte
	lastAriadneOffsetBefore []byte
	currentEpochBefore      uint64
	hasCurrentEpochBefore   bool
	snapshotEpochBefore     uint64
	hasSnapshotEpochBefore  bool
}

// newBlockMutationJournal starts a journal for the block about to be
// processed, capturing the scalar fields' pre-block values. idx.mu must not
// be held by the caller.
func (idx *Indexer) newBlockMutationJournal() *blockMutationJournal {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	j := &blockMutationJournal{
		cNightUTxOs:             newMapJournal[utxoKey, cNightUTxO](),
		regUTxOs:                newMapJournal[utxoKey, registrationUTxO](),
		candidates:              newMapJournal[candidateKey, []byte](),
		candidateOffsets:        newMapJournal[candidateKey, []byte](),
		lastAriadneDatumBefore:  idx.lastAriadneDatum,
		lastAriadneOffsetBefore: idx.lastAriadneOffset,
		currentEpochBefore:      idx.currentEpoch,
		hasCurrentEpochBefore:   idx.hasCurrentEpoch,
		snapshotEpochBefore:     idx.snapshotEpoch,
		hasSnapshotEpochBefore:  idx.hasSnapshotEpoch,
	}
	return j
}

// undo reverts every mutation this journal recorded, restoring idx's
// in-memory state to exactly what it was before the block started. idx.mu
// must not be held by the caller.
func (idx *Indexer) undoBlockMutations(j *blockMutationJournal) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	j.cNightUTxOs.undo(idx.cNightUTxOs)
	j.regUTxOs.undo(idx.regUTxOs)
	j.candidates.undo(idx.candidates)
	j.candidateOffsets.undo(idx.candidateOffsets)

	idx.lastAriadneDatum = j.lastAriadneDatumBefore
	idx.lastAriadneOffset = j.lastAriadneOffsetBefore
	idx.currentEpoch = j.currentEpochBefore
	idx.hasCurrentEpoch = j.hasCurrentEpochBefore
	idx.snapshotEpoch = j.snapshotEpochBefore
	idx.hasSnapshotEpoch = j.hasSnapshotEpochBefore
}

// processBlock iterates the transactions in a block and calls processTx for
// each one. Exposed for direct use in tests.
func (idx *Indexer) processBlock(
	block models.Block,
	txs []lcommon.Transaction,
	timestampMs uint64,
) error {
	return idx.writeBlock(block, txs, timestampMs, false)
}

// processBlockCheckpointed is processBlock with the block's slot recorded as
// the checkpoint in the same transaction as its rows, so a crash can never
// leave rows above the persisted checkpoint.
func (idx *Indexer) processBlockCheckpointed(
	block models.Block,
	txs []lcommon.Transaction,
	timestampMs uint64,
) error {
	return idx.writeBlock(block, txs, timestampMs, true)
}

func (idx *Indexer) writeBlock(
	block models.Block,
	txs []lcommon.Transaction,
	timestampMs uint64,
	checkpoint bool,
) error {
	// All of this block's midnight_* writes share one transaction, so a
	// reader can never observe some but not all rows for a given
	// (block_number, tx_index) key: rows become visible all at once, on
	// commit, or not at all. Without this, a paginated reader that saw one
	// row for a key and advanced its cursor past it would permanently miss
	// a sibling row for that same key committed moments later.
	// context.Background(): processBlock runs off an EventBus subscriber
	// callback (handleBlockEvent) with no ctx of its own, and Indexer has
	// no stored lifecycle context to derive one from -- the same
	// propagation boundary documented on database.NewTxn, not a gap
	// within the metadata store itself. Giving Indexer its own
	// Start/Stop-scoped context is a separate change.
	txn := idx.config.Metadata.Transaction(context.Background())
	defer txn.Rollback() //nolint:errcheck
	if err := idx.bindPayloads(txn, block); err != nil {
		return err
	}

	// processTx/processOutput (and the epoch-advance/pruning steps below)
	// mutate idx's in-memory tracked-UTxO and governance state as they go,
	// ahead of txn's commit. If a later write in this same block fails, txn
	// rolls back but those earlier mutations would otherwise stand, leaving
	// memory ahead of the database. Journal each mutation's pre-block value
	// so a failure can undo exactly this block's changes, without cloning
	// the whole (chain-sized) live state on every block.
	journal := idx.newBlockMutationJournal()
	committed := false
	defer func() {
		if !committed {
			idx.undoBlockMutations(journal)
		}
	}()

	// Resolve the epoch for this block so Ariadne rows are keyed correctly
	// during both backfill and live processing.
	var govEpoch uint64
	if idx.config.SlotToEpoch != nil {
		epoch, err := idx.config.SlotToEpoch(block.Slot)
		if err != nil {
			// Ariadne and candidate-snapshot writes are keyed by epoch: writing
			// them under epoch 0 or a stale epoch would silently corrupt the
			// index. Return an error so the caller (backfill or fatal path)
			// can surface it rather than persisting incorrect data.
			if len(idx.permCandidatePolicyBytes) > 0 ||
				len(idx.candidateAddrBytes) > 0 {
				return fmt.Errorf(
					"midnight indexer: epoch resolution required for slot=%d but SlotToEpoch failed: %w",
					block.Slot,
					err,
				)
			}
			// Governance-only path: epoch is not a write key; fall back safely.
			idx.mu.RLock()
			govEpoch = idx.currentEpoch
			idx.mu.RUnlock()
		} else {
			idx.mu.Lock()
			err := idx.advanceEpochLocked(epoch, block.Number, txn)
			govEpoch = idx.currentEpoch
			idx.mu.Unlock()
			if err != nil {
				return err
			}
		}
	} else {
		idx.mu.RLock()
		govEpoch = idx.currentEpoch
		idx.mu.RUnlock()
	}

	// counts tallies this block's written events by type, applied to the
	// eventsTotal metric only after txn.Commit succeeds below -- a block
	// that fails and rolls back must not have already-incremented counts
	// for rows that never actually persisted.
	//
	// Each processTx/processOutput write site increments counts once per
	// successful Create* call, regardless of whether that call actually
	// inserted a new row or was a no-op against an existing one: the
	// CreateMidnight* methods are idempotent (ON CONFLICT DO NOTHING, see
	// DATABASE.md's Midnight Indexer section) so a crash-restart backfill
	// replaying a block already indexed before the last persisted checkpoint
	// returns success without inserting anything. counts (and so
	// eventsTotal) does not distinguish that case from a genuine new row --
	// doing so precisely would require CreateMidnight* to report whether it
	// actually inserted, which the metadata.MetadataStore interface does not
	// expose today. The overcount this can produce is bounded by how far
	// backfill's replay window can lag the true last-processed block, not by
	// total chain length.
	counts := make(map[string]int, 4)
	for i, tx := range txs {
		if err := idx.processTx(block, tx, uint32(i), timestampMs, govEpoch, txn, journal, counts); err != nil { //nolint:gosec
			return err
		}
	}

	// Prune rollback journals that are beyond the rollback window.
	// Ouroboros cannot roll back more than candidateRollbackDepth blocks, so
	// journal entries older than that depth will never be needed for rollback.
	// The deletes run in this block's transaction, so a failure undoes them
	// along with everything else.
	if block.Number > candidateRollbackDepth {
		pruneBelow := block.Number - candidateRollbackDepth
		if err := idx.config.Metadata.DeleteMidnightCandidateRemovalsBeforeBlock(
			txn,
			pruneBelow,
		); err != nil {
			return fmt.Errorf(
				"midnight indexer: prune candidate spend journal block=%d prune_below=%d: %w",
				block.Number,
				pruneBelow,
				err,
			)
		}
		if err := idx.config.Metadata.DeleteMidnightEpochTransitionsBeforeBlock(
			txn,
			pruneBelow,
		); err != nil {
			return fmt.Errorf(
				"midnight indexer: prune epoch transition journal block=%d prune_below=%d: %w",
				block.Number,
				pruneBelow,
				err,
			)
		}
		if len(idx.permCandidatePolicyBytes) > 0 {
			// Propagate the error (rather than log-and-continue) instead of
			// risking a Commit below on a backend where a failed statement
			// poisons the rest of the transaction (e.g. Postgres implicitly
			// rolls back a COMMIT issued after an aborted statement) — that
			// would silently discard this block's other, successful writes.
			if err := idx.config.Metadata.DeleteMidnightAriadneRollbacksBeforeBlock(txn, pruneBelow); err != nil {
				return fmt.Errorf(
					"midnight indexer: prune ariadne rollback journal block=%d prune_below=%d: %w",
					block.Number,
					pruneBelow,
					err,
				)
			}
		}
	}
	if checkpoint {
		cp := &models.BackfillCheckpoint{
			Phase:    midnightCheckpointPhase,
			LastSlot: block.Slot,
		}
		if err := idx.config.Metadata.SetBackfillCheckpoint(cp, txn); err != nil {
			return fmt.Errorf(
				"midnight indexer: checkpoint block=%d: %w",
				block.Number,
				err,
			)
		}
	}
	if err := txn.Commit(); err != nil {
		return fmt.Errorf(
			"midnight indexer: commit block=%d: %w",
			block.Number,
			err,
		)
	}
	committed = true
	if checkpoint {
		idx.checkpointSlot = block.Slot
		idx.metrics.setCheckpoint(block.Slot)
	}
	idx.metrics.recordBlockEvents(counts)
	return nil
}

// processTx scans a single transaction's inputs and outputs. txn is the
// block-scoped write transaction opened by processBlock; every row this
// function (and processOutput) writes uses it, so the block's rows become
// visible to readers atomically on processBlock's Commit. journal records
// this block's in-memory mutations so processBlock can undo them if a
// later write in the same block fails.
func (idx *Indexer) processTx(
	block models.Block,
	tx lcommon.Transaction,
	txIdx uint32,
	timestampMs uint64,
	govEpoch uint64,
	txn types.Txn,
	journal *blockMutationJournal,
	counts map[string]int,
) error {
	txHashBytes := tx.Id().Bytes()

	// Scan inputs for spends of tracked UTxOs.
	// We peek with a read-lock, write the DB row, then remove from memory
	// only on success so that a transient write failure leaves the in-memory
	// state intact and the UTxO reloadable from the DB on restart.
	for _, inp := range tx.Consumed() {
		inpHashBytes := inp.Id().Bytes()
		inpHashHex := hex.EncodeToString(inpHashBytes)
		inpIdx := inp.Index()
		key := utxoKey{TxHash: inpHashHex, Index: inpIdx}

		idx.mu.RLock()
		utxo, isCNight := idx.cNightUTxOs[key]
		reg, isReg := idx.regUTxOs[key]
		idx.mu.RUnlock()

		if isCNight {
			row := &models.MidnightAssetSpend{
				Address:          utxo.Address,
				Quantity:         utxo.Quantity,
				SpendingTxHash:   txHashBytes,
				UtxoTxHash:       inpHashBytes,
				UtxoIndex:        inpIdx,
				BlockNumber:      block.Number,
				BlockHash:        block.Hash,
				TxIndex:          txIdx,
				BlockTimestampMs: timestampMs,
			}
			if err := idx.config.Metadata.CreateMidnightAssetSpend(txn, row); err != nil {
				return fmt.Errorf(
					"write asset spend tx=%s input=%s#%d: %w",
					hex.EncodeToString(txHashBytes), inpHashHex, inpIdx, err,
				)
			}
			counts["spend"]++
			idx.mu.Lock()
			journal.cNightUTxOs.record(idx.cNightUTxOs, key)
			delete(idx.cNightUTxOs, key)
			idx.mu.Unlock()
		}

		if isReg {
			row := &models.MidnightDeregistration{
				FullDatum:        reg.FullDatum,
				FullDatumOffset:  reg.FullDatumOffset,
				TxHash:           txHashBytes,
				UtxoTxHash:       inpHashBytes,
				UtxoIndex:        inpIdx,
				BlockNumber:      block.Number,
				BlockHash:        block.Hash,
				TxIndex:          txIdx,
				BlockTimestampMs: timestampMs,
			}
			if err := idx.config.Metadata.CreateMidnightDeregistration(txn, row); err != nil {
				return fmt.Errorf(
					"write deregistration tx=%s input=%s#%d: %w",
					hex.EncodeToString(txHashBytes), inpHashHex, inpIdx, err,
				)
			}
			counts["deregistration"]++
			idx.mu.Lock()
			journal.regUTxOs.record(idx.regUTxOs, key)
			delete(idx.regUTxOs, key)
			idx.mu.Unlock()
		}

		// Always attempt to remove from candidate set (no-op if not tracked).
		if len(idx.candidateAddrBytes) > 0 {
			idx.mu.Lock()
			candidateKey, datum, datumOffset, removed := idx.removeCandidate(
				journal,
				inpHashBytes,
				inpIdx,
			)
			idx.mu.Unlock()
			if removed {
				if err := idx.config.Metadata.CreateMidnightCandidateRemoval(
					txn,
					&models.MidnightCandidateRemoval{
						BlockNumber: block.Number,
						TxHash:      candidateKey.TxHash[:],
						OutputIndex: candidateKey.OutputIndex,
						Datum:       datum,
						DatumOffset: datumOffset,
					},
				); err != nil {
					return fmt.Errorf(
						"write candidate spend journal tx=%s input=%s#%d: %w",
						hex.EncodeToString(
							txHashBytes,
						),
						inpHashHex,
						inpIdx,
						err,
					)
				}
			}
		}
	}

	// txInputsCborOnce lazily encodes the creating transaction's input
	// references the first time a candidate output actually needs them, and
	// caches the result so a tx with multiple candidate outputs doesn't
	// re-encode. Most transactions in a block never touch the candidate
	// address, so encoding eagerly for every transaction would waste work.
	var txInputsCbor []byte
	var txInputsCborComputed bool
	txInputsCborOnce := func() ([]byte, error) {
		if txInputsCborComputed {
			return txInputsCbor, nil
		}
		var err error
		txInputsCbor, err = EncodeCandidateInputsCbor(tx.Consumed())
		if err != nil {
			return nil, fmt.Errorf(
				"encode candidate tx inputs tx=%s: %w",
				hex.EncodeToString(txHashBytes), err,
			)
		}
		txInputsCborComputed = true
		return txInputsCbor, nil
	}

	// Scan outputs for cNIGHT creates, registration outputs, and governance.
	for _, produced := range tx.Produced() {
		if err := idx.processOutput(
			block,
			txHashBytes,
			produced.Id.Index(),
			txIdx,
			timestampMs,
			govEpoch,
			produced.Output,
			txn,
			journal,
			txInputsCborOnce,
			counts,
		); err != nil {
			return err
		}
	}
	return nil
}

// checkedCnightQuantity converts a cNIGHT asset amount to a uint64,
// rejecting a value that would silently wrap (delegating to
// models.CheckedUint64FromBigInt, the same arbitrary-precision-to-uint64
// domain check database/models already applies to every other indexed
// on-chain asset amount) and additionally rejecting anything above
// math.MaxInt64. midnight_asset_creates.quantity is a signed SQLite
// INTEGER column (sqlstore's own checkedInt64 guards the write), so a
// legitimate uint64 value with the top bit set would still fail
// CreateMidnightAssetCreate below even though it fits in a uint64.
// Rejecting it here keeps that failure on the same non-fatal,
// skip-and-log path as a true arbitrary-precision overflow, rather than
// letting it surface as a write error that reaches idx.fatal.
func checkedCnightQuantity(qty *big.Int) (uint64, error) {
	amount, err := models.CheckedUint64FromBigInt(qty)
	if err != nil {
		return 0, err
	}
	if amount > math.MaxInt64 {
		return 0, fmt.Errorf(
			"cNIGHT quantity %d exceeds midnight_asset_creates.quantity's signed 64-bit storage range",
			amount,
		)
	}
	return amount, nil
}

// processOutput checks a single transaction output for cNIGHT tokens,
// registration auth tokens, and governance/Ariadne/candidate data. txn is
// processBlock's block-scoped write transaction; journal records this
// block's in-memory mutations; see processTx.
func (idx *Indexer) processOutput(
	block models.Block,
	txHashBytes []byte,
	outIdx uint32,
	txIdx uint32,
	timestampMs uint64,
	govEpoch uint64,
	out lcommon.TransactionOutput,
	txn types.Txn,
	journal *blockMutationJournal,
	txInputsCborOnce func() ([]byte, error),
	counts map[string]int,
) error {
	txHashHex := hex.EncodeToString(txHashBytes)
	key := utxoKey{TxHash: txHashHex, Index: outIdx}

	// cNIGHT create scan.
	if idx.cnightEnabled {
		if assets := out.Assets(); assets != nil {
			qty := assets.Asset(idx.cnightPolicyID, idx.cnightAssetName)
			if qty != nil && qty.Cmp(new(big.Int)) > 0 {
				quantity, err := checkedCnightQuantity(qty)
				switch {
				case err != nil:
					// An out-of-domain quantity is a property of this
					// output's on-chain data, not a transient operational
					// failure like the write errors below: failing the
					// whole block would make the indexer -- an optional,
					// secondary subsystem (see ARCHITECTURE.md) -- re-fail
					// identically on every restart and take the entire
					// node down via idx.fatal over one malformed row.
					// Reject just this create (skip the row and the
					// in-memory track below, but keep scanning this output
					// for registration/governance data) and log loudly
					// instead, so the anomaly stays visible without an
					// unrecoverable outage.
					if idx.config.Logger != nil {
						idx.config.Logger.Error(
							"midnight indexer: cNIGHT quantity out of domain",
							"error", err,
							"tx", txHashHex,
							"output", outIdx,
							"block", block.Number,
						)
					}
				default:
					addrBytes, _ := out.Address().Bytes()
					row := &models.MidnightAssetCreate{
						Address:          addrBytes,
						Quantity:         quantity,
						TxHash:           txHashBytes,
						OutputIndex:      outIdx,
						BlockNumber:      block.Number,
						BlockHash:        block.Hash,
						TxIndex:          txIdx,
						BlockTimestampMs: timestampMs,
					}
					if err := idx.config.Metadata.CreateMidnightAssetCreate(txn, row); err != nil {
						return fmt.Errorf(
							"write asset create tx=%s output=%d: %w",
							txHashHex, outIdx, err,
						)
					}
					counts["create"]++
					idx.mu.Lock()
					journal.cNightUTxOs.record(idx.cNightUTxOs, key)
					idx.cNightUTxOs[key] = cNightUTxO{
						Address:  addrBytes,
						Quantity: quantity,
					}
					idx.mu.Unlock()
				}
			}
		}
	}

	// Registration scan: output at mapping_validator_address containing
	// an auth token with the configured asset name.
	if idx.config.MappingValidatorAddress != "" {
		addrStr := out.Address().String()
		if addrStr == idx.config.MappingValidatorAddress &&
			idx.hasAuthToken(out) {
			datum := out.Datum()
			if datum != nil {
				datumCbor := datum.Cbor()
				if len(datumCbor) > 0 {
					datumOffset, err := locateDatumIn(txn, datumCbor, out.Cbor())
					if err != nil {
						return fmt.Errorf(
							"locate registration datum tx=%s output=%d: %w",
							txHashHex, outIdx, err,
						)
					}
					row := &models.MidnightRegistration{
						FullDatum:        datumCbor,
						FullDatumOffset:  datumOffset,
						TxHash:           txHashBytes,
						OutputIndex:      outIdx,
						BlockNumber:      block.Number,
						BlockHash:        block.Hash,
						TxIndex:          txIdx,
						BlockTimestampMs: timestampMs,
					}
					if err := idx.config.Metadata.CreateMidnightRegistration(txn, row); err != nil {
						return fmt.Errorf(
							"write registration tx=%s output=%d: %w",
							txHashHex, outIdx, err,
						)
					}
					counts["registration"]++
					idx.mu.Lock()
					journal.regUTxOs.record(idx.regUTxOs, key)
					idx.regUTxOs[key] = registrationUTxO{
						FullDatum:       datumCbor,
						FullDatumOffset: row.FullDatumOffset,
					}
					idx.mu.Unlock()
				}
			}
		}
	}

	// Governance/Ariadne/Candidate scanning.
	if len(idx.techCommitteeAddrBytes) == 0 &&
		len(idx.councilAddrBytes) == 0 &&
		len(idx.permCandidatePolicyBytes) == 0 &&
		len(idx.candidateAddrBytes) == 0 {
		return nil
	}

	addrBytes, _ := out.Address().Bytes()

	datum := out.Datum()
	var datumCbor []byte
	if datum != nil {
		dc := datum.Cbor()
		if len(dc) > 0 {
			datumCbor = dc
		}
	}

	// Technical Committee governance scan.
	if len(idx.techCommitteeAddrBytes) > 0 &&
		bytes.Equal(addrBytes, idx.techCommitteeAddrBytes) &&
		idx.outputHasPolicy(out, idx.techCommitteePolicyBytes) &&
		datumCbor != nil {
		if err := idx.config.Metadata.InsertMidnightGovernanceDatum(
			txn,
			&models.MidnightGovernanceDatum{
				DatumType:   models.MidnightGovernanceDatumTypeTechnicalCommittee,
				TxHash:      txHashBytes,
				OutputIndex: outIdx,
				Datum:       datumCbor,
				BlockNumber: block.Number,
			},
		); err != nil {
			return fmt.Errorf(
				"write technical committee governance datum tx=%s output=%d block=%d: %w",
				txHashHex,
				outIdx,
				block.Number,
				err,
			)
		}
	}

	// Council governance scan.
	if len(idx.councilAddrBytes) > 0 &&
		bytes.Equal(addrBytes, idx.councilAddrBytes) &&
		idx.outputHasPolicy(out, idx.councilPolicyBytes) &&
		datumCbor != nil {
		if err := idx.config.Metadata.InsertMidnightGovernanceDatum(
			txn,
			&models.MidnightGovernanceDatum{
				DatumType:   models.MidnightGovernanceDatumTypeCouncil,
				TxHash:      txHashBytes,
				OutputIndex: outIdx,
				Datum:       datumCbor,
				BlockNumber: block.Number,
			},
		); err != nil {
			return fmt.Errorf(
				"write council governance datum tx=%s output=%d block=%d: %w",
				txHashHex, outIdx, block.Number, err,
			)
		}
	}

	// Ariadne params scan.
	if len(idx.permCandidatePolicyBytes) > 0 &&
		idx.outputHasPolicy(out, idx.permCandidatePolicyBytes) &&
		datumCbor != nil {
		idx.mu.RLock()
		isDup := bytes.Equal(datumCbor, idx.lastAriadneDatum)
		idx.mu.RUnlock()
		if !isDup {
			if err := idx.recordAriadneRollback(block.Number, govEpoch, txn); err != nil {
				return fmt.Errorf(
					"record ariadne rollback tx=%s output=%d epoch=%d: %w",
					txHashHex, outIdx, govEpoch, err,
				)
			}
			params := &models.MidnightAriadneParams{
				Epoch: govEpoch,
				Datum: datumCbor,
			}
			if err := idx.config.Metadata.UpsertMidnightAriadneParams(
				txn,
				params,
			); err != nil {
				return fmt.Errorf(
					"write ariadne params tx=%s output=%d epoch=%d: %w",
					txHashHex, outIdx, govEpoch, err,
				)
			} else {
				idx.mu.Lock()
				idx.lastAriadneDatum = datumCbor
				idx.lastAriadneOffset = params.DatumOffset
				idx.mu.Unlock()
			}
		}
	}

	// Committee-candidate tracking.
	if len(idx.candidateAddrBytes) > 0 &&
		bytes.Equal(addrBytes, idx.candidateAddrBytes) {
		txInputsCbor, err := txInputsCborOnce()
		if err != nil {
			return err
		}
		if err := idx.config.Metadata.InsertMidnightCommitteeCandidateRegistration(
			txn,
			&models.MidnightCommitteeCandidateRegistration{
				TxHash:       txHashBytes,
				OutputIndex:  outIdx,
				BlockNumber:  block.Number,
				SlotNumber:   block.Slot,
				TxIndex:      txIdx,
				TxInputsCbor: txInputsCbor,
			},
		); err != nil {
			return fmt.Errorf(
				"write committee candidate registration tx=%s output=%d block=%d: %w",
				txHashHex,
				outIdx,
				block.Number,
				err,
			)
		}
		var ckey candidateKey
		copy(ckey.TxHash[:], txHashBytes)
		ckey.OutputIndex = outIdx
		var datumOffset []byte
		if len(datumCbor) > 0 {
			var err error
			datumOffset, err = locateDatumIn(txn, datumCbor, out.Cbor())
			if err != nil {
				return fmt.Errorf(
					"locate candidate datum tx=%s output=%d block=%d: %w",
					txHashHex, outIdx, block.Number, err,
				)
			}
		}
		idx.mu.Lock()
		journal.candidates.record(idx.candidates, ckey)
		journal.candidateOffsets.record(idx.candidateOffsets, ckey)
		idx.candidates[ckey] = bytes.Clone(datumCbor)
		idx.candidateOffsets[ckey] = datumOffset
		idx.mu.Unlock()
	}

	return nil
}

func (idx *Indexer) recordAriadneRollback(
	blockNumber, epoch uint64,
	txn types.Txn,
) error {
	existing, err := idx.config.Metadata.GetMidnightAriadneParamsByEpoch(
		epoch,
		txn,
	)
	if err != nil {
		return err
	}

	entry := &models.MidnightAriadneRollback{
		BlockNumber: blockNumber,
		Epoch:       epoch,
	}
	if existing != nil {
		entry.PreviousExists = true
		entry.PreviousDatum = bytes.Clone(existing.Datum)
		entry.PreviousDatumOffset = existing.DatumOffset
	}
	return idx.config.Metadata.CreateMidnightAriadneRollback(txn, entry)
}

// hasAuthToken returns true if the output assets contain at least one unit of
// the configured auth token, matched by both policy ID and asset name.
func (idx *Indexer) hasAuthToken(out lcommon.TransactionOutput) bool {
	if !idx.authEnabled {
		return false
	}
	assets := out.Assets()
	if assets == nil {
		return false
	}
	qty := assets.Asset(idx.authPolicyID, idx.authAssetName)
	return qty != nil && qty.Cmp(new(big.Int)) > 0
}

// advanceEpochLocked snapshots all intermediate epochs between the current
// epoch and the new epoch, then sets currentEpoch = epoch.
// If hasCurrentEpoch is false (cold start), it skips snapshotting and just
// sets the current epoch. idx.mu must be held.
//
// Before advancing it persists the pre-advance epoch in txn, so rollbackBlock
// can restore it -- also after a restart -- and a block whose journal write
// fails is not applied.
func (idx *Indexer) advanceEpochLocked(
	epoch uint64,
	blockNumber uint64,
	txn types.Txn,
) error {
	if idx.hasCurrentEpoch && epoch <= idx.currentEpoch {
		return nil
	}
	if err := idx.config.Metadata.UpsertMidnightEpochTransition(
		txn,
		&models.MidnightEpochTransition{
			BlockNumber:    blockNumber,
			PreviousEpoch:  idx.currentEpoch,
			PreviousExists: idx.hasCurrentEpoch,
		},
	); err != nil {
		return fmt.Errorf(
			"midnight indexer: journal epoch transition block=%d: %w",
			blockNumber,
			err,
		)
	}
	if !idx.hasCurrentEpoch {
		idx.currentEpoch = epoch
		idx.hasCurrentEpoch = true
		return nil
	}
	for e := idx.currentEpoch; e < epoch; e++ {
		idx.snapshotEpochLocked(e, blockNumber, txn)
	}
	idx.currentEpoch = epoch
	return nil
}

// snapshotEpochLocked writes the current candidate set as the epoch snapshot.
// Skips if this epoch has already been snapshotted. idx.mu must be held.
func (idx *Indexer) snapshotEpochLocked(
	epoch uint64,
	blockNumber uint64,
	txn types.Txn,
) {
	if idx.hasSnapshotEpoch && epoch <= idx.snapshotEpoch {
		return
	}

	entries := make([]CandidateEntry, 0, len(idx.candidates))
	for k, datum := range idx.candidates {
		hashCopy := make([]byte, 32)
		copy(hashCopy, k.TxHash[:])
		entries = append(entries, CandidateEntry{
			TxHash:      hashCopy,
			OutputIndex: k.OutputIndex,
			Datum:       datum,
			DatumOffset: idx.candidateOffsets[k],
		})
	}
	sort.Slice(entries, func(i, j int) bool {
		if cmp := bytes.Compare(entries[i].TxHash, entries[j].TxHash); cmp != 0 {
			return cmp < 0
		}
		return entries[i].OutputIndex < entries[j].OutputIndex
	})
	snapshotCbor, err := fxcbor.Marshal(entries)
	if err != nil {
		if idx.config.Logger != nil {
			idx.config.Logger.Error(
				"midnight indexer: encode candidate snapshot",
				"epoch", epoch,
				"error", err,
			)
		}
		return
	}
	if err := idx.config.Metadata.UpsertMidnightEpochCandidates(
		txn,
		&models.MidnightEpochCandidates{
			Epoch:          epoch,
			BlockNumber:    blockNumber,
			CandidatesCbor: snapshotCbor,
		},
	); err != nil {
		if idx.config.Logger != nil {
			idx.config.Logger.Error(
				"midnight indexer: upsert epoch candidates",
				"epoch", epoch,
				"error", err,
			)
		}
	} else {
		idx.snapshotEpoch = epoch
		idx.hasSnapshotEpoch = true
	}
}

// removeCandidate removes a UTxO from the in-memory candidate set when it is
// consumed by a transaction. This is a no-op if the key is not in the set.
// idx.mu must be held by the caller.
func (idx *Indexer) removeCandidate(
	journal *blockMutationJournal,
	txHashBytes []byte,
	outputIndex uint32,
) (candidateKey, []byte, []byte, bool) {
	var key candidateKey
	copy(key.TxHash[:], txHashBytes)
	key.OutputIndex = outputIndex
	datum, ok := idx.candidates[key]
	if !ok {
		return key, nil, nil, false
	}
	journal.candidates.record(idx.candidates, key)
	journal.candidateOffsets.record(idx.candidateOffsets, key)
	offset := idx.candidateOffsets[key]
	delete(idx.candidates, key)
	delete(idx.candidateOffsets, key)
	return key, bytes.Clone(datum), offset, true
}

// outputHasPolicy reports whether output carries any asset under policyID.
func (idx *Indexer) outputHasPolicy(
	out lcommon.TransactionOutput,
	policyID []byte,
) bool {
	if len(policyID) == 0 {
		return false
	}
	assets := out.Assets()
	if assets == nil {
		return false
	}
	for _, p := range assets.Policies() {
		if bytes.Equal(p.Bytes(), policyID) {
			return true
		}
	}
	return false
}
