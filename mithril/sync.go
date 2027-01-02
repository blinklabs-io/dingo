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

package mithril

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/database/models"
	immplugin "github.com/blinklabs-io/dingo/database/plugin/immutable"
	"github.com/blinklabs-io/dingo/database/plugin/immutable/chunkfile"
	datatypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/node"
	internalplugins "github.com/blinklabs-io/dingo/internal/plugins"
	"github.com/blinklabs-io/dingo/ledgerstate"
	"github.com/blinklabs-io/dingo/plugin"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// Sync-status values stored under the "sync_status" key. A complete sync clears
// the key; "backfill" means servable-but-still-backfilling; "in_progress" means
// an incomplete sync that must be re-run before serving.
const (
	syncStatusInProgress = "in_progress"
	syncStatusBackfill   = "backfill"
)

func setStableMithrilLedgerTip(
	ctx context.Context,
	db *database.Database,
	slot uint64,
	hash []byte,
) error {
	point := ocommon.NewPoint(slot, hash)
	block, err := database.BlockByPoint(ctx, db, point)
	if err != nil {
		return fmt.Errorf(
			"stable ledger state point %d.%x is not present in certified ImmutableDB: %w",
			slot,
			hash,
			err,
		)
	}
	// Ledger snapshots do not carry the absolute block number. Populate it
	// from the same certified immutable block while keeping the tip at the
	// stable point; otherwise envelope validation would compare the first
	// replayed block against a synthetic block number zero.
	if err := db.SetTip(ochainsync.Tip{
		Point:       point,
		BlockNumber: block.Number,
	}, nil); err != nil {
		return fmt.Errorf(
			"recording stable Mithril anchor block number: %w",
			err,
		)
	}
	return nil
}

func verifyRewardRepairStateNotBehindStablePoint(
	db *database.Database,
	prepared *preparedLedgerStateImport,
) error {
	anchorSlotText, err := db.GetChainState(mithrilLedgerSlotSyncKey, nil)
	if err != nil {
		return fmt.Errorf("reading existing Mithril ledger slot: %w", err)
	}
	if anchorSlotText == "" {
		return nil
	}
	anchorSlot, err := strconv.ParseUint(anchorSlotText, 10, 64)
	if err != nil {
		return fmt.Errorf("parsing existing Mithril ledger slot: %w", err)
	}
	stateTip := prepared.state.Tip
	if stateTip.Slot < anchorSlot {
		return fmt.Errorf(
			"%w: selected state at slot %d is behind existing stable ledger point %d",
			ErrRewardStateRepairWaitingForSnapshot,
			stateTip.Slot,
			anchorSlot,
		)
	}
	return nil
}

// verifyRewardRepairSetReachesState refuses, before the repair's first write,
// a state the LedgerDB set cannot be rolled back to. The catch-up load rolls a
// set past the state back to it through the set's journal, which is what
// leaves the set holding no rows above the state's slot. A set whose journal
// stops above the state, such as one the v0.94.2 migration has just built at
// its tip, would refuse the load after the repair has pinned the artifact and
// begun writing, and every resume would stop there again. A later artifact
// whose state is at or past the set's tip needs no rollback, so the repair
// waits for one.
func verifyRewardRepairSetReachesState(
	set ledgerstate.CatchUpLoader,
	prepared *preparedLedgerStateImport,
) error {
	reaches, err := set.CatchUpReaches(prepared.point())
	if err != nil {
		return fmt.Errorf(
			"checking the LedgerDB set against the selected state: %w", err,
		)
	}
	if !reaches {
		return fmt.Errorf(
			"%w: the LedgerDB set's rollback journal does not reach the "+
				"selected state at slot %d",
			ErrRewardStateRepairWaitingForSnapshot,
			prepared.state.Tip.Slot,
		)
	}
	return nil
}

func verifyRewardRepairLocalTail(
	ctx context.Context,
	db *database.Database,
	localTip models.Block,
	prepared *preparedLedgerStateImport,
) (map[string]struct{}, error) {
	anchorSlotText, err := db.GetChainState(mithrilLedgerSlotSyncKey, nil)
	if err != nil {
		return nil, fmt.Errorf("reading existing Mithril ledger slot: %w", err)
	}
	anchorHashText, err := db.GetChainState(mithrilLedgerHashSyncKey, nil)
	if err != nil {
		return nil, fmt.Errorf("reading existing Mithril ledger hash: %w", err)
	}
	if anchorSlotText == "" {
		return nil, errors.New(
			"cannot repair local-ahead Mithril database without its existing stable ledger point",
		)
	}
	anchorSlot, err := strconv.ParseUint(anchorSlotText, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parsing existing Mithril ledger slot: %w", err)
	}
	var anchorHash []byte
	if anchorHashText == "" {
		anchorBlock, found, blockErr := localChainBlockAtSlot(
			ctx, db, localTip, anchorSlot,
		)
		if blockErr != nil {
			return nil, fmt.Errorf(
				"resolving existing Mithril ledger point at slot %d: %w",
				anchorSlot,
				blockErr,
			)
		}
		if !found {
			return nil, fmt.Errorf(
				"resolving existing Mithril ledger point at slot %d: no block on local chain",
				anchorSlot,
			)
		}
		anchorHash = anchorBlock.Hash
	} else {
		anchorHash, err = hex.DecodeString(anchorHashText)
		if err != nil || len(anchorHash) != 32 {
			return nil, errors.New(
				"existing Mithril ledger hash is not a 32-byte hexadecimal block hash",
			)
		}
	}
	anchorPoint := ocommon.NewPoint(anchorSlot, anchorHash)
	stateTip := prepared.state.Tip
	if stateTip.Slot < anchorSlot {
		return nil, fmt.Errorf(
			"%w: selected state at slot %d is behind existing stable ledger point %d.%x",
			ErrRewardStateRepairWaitingForSnapshot,
			stateTip.Slot,
			anchorSlot,
			anchorHash,
		)
	}
	oldAnchorOnLocalChain, err := localChainDescendsFromPoint(
		ctx,
		db,
		localTip,
		anchorPoint,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"validating existing Mithril ledger point: %w",
			err,
		)
	}
	if !oldAnchorOnLocalChain {
		return nil, fmt.Errorf(
			"existing Mithril ledger point %d.%x is not on the local chain tip %d.%x",
			anchorSlot,
			anchorHash,
			localTip.Slot,
			localTip.Hash,
		)
	}
	if stateTip.Slot > localTip.Slot {
		// The signed ancillary state itself covers the previous local tip, so
		// there is no locally stored tail beyond the new replay anchor to keep.
		return nil, nil
	}
	statePoint := ocommon.NewPoint(stateTip.Slot, stateTip.BlockHash)
	localTail, stateOnLocalChain, err := localChainBlockHashesAfterPoint(
		ctx, db, localTip, statePoint,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"validating reward-repair snapshot ancestry: %w",
			err,
		)
	}
	if !stateOnLocalChain {
		return nil, fmt.Errorf(
			"signed reward-repair state point %d.%x is not an ancestor of local chain tip %d.%x",
			stateTip.Slot,
			stateTip.BlockHash,
			localTip.Slot,
			localTip.Hash,
		)
	}
	return localTail, nil
}

// syncMode is the state-detected disposition of a Sync run, decided from the
// database alone (no artifact comparison). It selects between the existing
// bootstrap/resume paths and the catch-up path for an already-complete
// database.
type syncMode int

const (
	// syncModeBootstrap is a fresh database with no chain data: run a full
	// from-scratch bootstrap.
	syncModeBootstrap syncMode = iota
	// syncModeResume is an interrupted (in_progress), still-backfilling
	// (backfill), or otherwise non-empty/unknown sync_status: re-run the
	// existing bootstrap/backfill path rather than treating the database as
	// complete.
	syncModeResume
	// syncModeCatchUp is a complete database (chain data present, sync_status
	// clear): a candidate for advancing to a newer artifact. The advance vs.
	// up-to-date vs. divergent decision is made later by the intersection
	// check, not here.
	syncModeCatchUp
)

// determineSyncMode classifies the database state for Sync dispatch. It only
// reads sync_status and whether any blocks are present; it does not contact the
// aggregator or compare artifacts.
func determineSyncMode(
	ctx context.Context,
	db *database.Database,
) (syncMode, error) {
	status, err := db.GetChainState("sync_status", nil)
	if err != nil {
		return syncModeBootstrap, fmt.Errorf("reading sync_status: %w", err)
	}
	if status != "" {
		return syncModeResume, nil
	}
	// sync_status is clear: distinguish a fresh database (no blocks) from a
	// completed one (has blocks).
	recent, err := database.BlocksRecent(ctx, db, 1)
	if err != nil {
		return syncModeBootstrap, fmt.Errorf("reading chain tip: %w", err)
	}
	if len(recent) == 0 {
		return syncModeBootstrap, nil
	}
	return syncModeCatchUp, nil
}

// catchUpDecision is the resolved dispatch for a Sync run against a database
// that may need catch-up semantics (divergence check before mutation +
// reconcile of stale live rows).
type catchUpDecision struct {
	engage   bool   // run the import as a catch-up
	start    uint64 // first immutable file to download (0 = full range)
	upToDate bool   // marker already at/beyond the latest artifact: no-op
}

// validateExplicitArtifactPin rejects a user-selected artifact that conflicts
// with the durable identity recorded by an interrupted import. A missing
// durable pin is handled by the existing resume dispatch, which refuses to
// guess which artifact the partial rows came from.
func validateExplicitArtifactPin(
	explicit string,
	resumePin pinnedArtifact,
	hasResumePin bool,
) error {
	if explicit != "" && hasResumePin && explicit != resumePin.Digest {
		return fmt.Errorf(
			"explicit Mithril artifact pin %s conflicts with the interrupted "+
				"import pin %s",
			explicit, resumePin.Digest,
		)
	}
	return nil
}

func resumeArtifactIdentityValidationEnabled(pin pinnedArtifact) bool {
	return pin.Digest != ""
}

// decideCatchUp resolves whether this Sync run engages catch-up semantics.
func decideCatchUp(
	ctx context.Context,
	db *database.Database,
	mode syncMode,
	backend string,
	aggregatorURL string,
	allowInsecureHTTP bool,
	logger *slog.Logger,
) (catchUpDecision, error) {
	if backend != BackendV2 {
		return catchUpDecision{}, nil
	}

	marker, hasMarker, err := getImmutableImportMarker(db)
	if err != nil {
		return catchUpDecision{}, err
	}

	switch mode {
	case syncModeBootstrap:
		return catchUpDecision{}, nil
	case syncModeResume:
		if hasMarker {
			logger.Info(
				"resuming interrupted Mithril v2 catch-up",
				"component", "mithril",
				"from_immutable_file", marker,
			)
			return catchUpDecision{engage: true, start: marker}, nil
		}
		// A markerless catch-up writes no marker until completion; the active
		// flag is the only trace that the interrupted run was mutating a
		// previously-complete database and must reconcile on re-run.
		catchUpActive, activeErr := getCatchUpActive(db)
		if activeErr != nil {
			return catchUpDecision{}, activeErr
		}
		if catchUpActive {
			logger.Info(
				"resuming interrupted Mithril v2 catch-up "+
					"(no import marker; full artifact range)",
				"component", "mithril",
			)
			return catchUpDecision{engage: true}, nil
		}
		return catchUpDecision{}, nil
	case syncModeCatchUp:
		if !hasMarker {
			logger.Info(
				"complete database has no Mithril immutable-import marker "+
					"(bootstrapped before catch-up support); using "+
					"catch-up reconciliation over the full artifact range",
				"component", "mithril",
			)
			return catchUpDecision{engage: true}, nil
		}
		target, targetErr := newMithrilClient(aggregatorURL, allowInsecureHTTP).
			GetLatestCardanoDatabaseSnapshot(ctx)
		if targetErr != nil {
			return catchUpDecision{}, fmt.Errorf(
				"fetching latest artifact for catch-up: %w", targetErr,
			)
		}
		if marker >= target.Beacon.ImmutableFileNumber {
			logger.Info(
				"database already at or beyond the latest Mithril v2 "+
					"artifact; nothing to catch up",
				"component", "mithril",
				"local_immutable_file", marker,
				"target_immutable_file", target.Beacon.ImmutableFileNumber,
			)
			return catchUpDecision{upToDate: true}, nil
		}
		logger.Info(
			"advancing existing database to a newer Mithril v2 artifact "+
				"(catch-up)",
			"component", "mithril",
			"from_immutable_file", marker,
			"target_immutable_file", target.Beacon.ImmutableFileNumber,
		)
		return catchUpDecision{engage: true, start: marker}, nil
	default:
		return catchUpDecision{}, nil
	}
}

func repairCatchUpDecision(
	decision catchUpDecision,
	repairRewardState bool,
	marker uint64,
	hasMarker bool,
) catchUpDecision {
	if !repairRewardState || !decision.upToDate {
		return decision
	}
	decision.upToDate = false
	decision.engage = true
	if hasMarker {
		decision.start = marker
	}
	return decision
}

// SyncPhase identifies a stage of a Mithril bootstrap.
type SyncPhase string

const (
	PhaseBootstrap     SyncPhase = "bootstrap"
	PhaseLedgerImport  SyncPhase = "ledger_import"
	PhaseImmutableCopy SyncPhase = "immutable_copy"
	PhasePostLedger    SyncPhase = "post_ledger_state"
	PhaseComplete      SyncPhase = "complete"
)

// SyncProgress is a flat, dependency-free progress report emitted during Sync.
// It deliberately exposes no internal/node or ledgerstate types so external
// embedders can consume it without importing dingo internals.
type SyncProgress struct {
	Phase           SyncPhase
	Active          bool    // true while the phase is active (begin + every mid-phase tick); false only marks the phase end
	BytesDownloaded int64   // download phase
	TotalBytes      int64   // download phase
	BytesPerSecond  float64 // download/copy rate
	CurrentSlot     uint64
	TipSlot         uint64
	Percent         float64
	Count           int           // generic counter (blocks copied)
	Total           int           // Total complements Count for non-byte progress (e.g. ledger-import items).
	OutputsRestored int           // outputs restored during post-ledger chain-bytes fill
	Elapsed         time.Duration // elapsed time in the current phase
	Description     string        // free-form (era/stage label)
}

// SyncProgressFunc receives progress updates. It must be fast and non-blocking.
type SyncProgressFunc func(SyncProgress)

// SyncConfig is the input to a full Mithril bootstrap of a node database.
type SyncConfig struct {
	Network string // "mainnet" | "preprod" | "preview"
	DataDir string // node database path
	// IndexerLayout is "split" for an API node, whose IndexerDB the node fills
	// from the ledger database after the bootstrap, or empty. Such a bootstrap
	// fills the layout gate on a database that has no chain state yet, and
	// refuses to advance a database that is already complete: the IndexerDB
	// follows one ledger anchor.
	IndexerLayout string
	// ServerCoreNamespace keeps the derived consensus database selected
	// when a formerly API-mode server runs in core mode.
	ServerCoreNamespace    bool
	CardanoNodeConfig      *cardano.CardanoNodeConfig // genesis + Mithril verification keys; if nil, loaded from EmbeddedConfigFS for Network
	CardanoConfigPath      string                     // optional explicit config path (else the network's embedded config)
	Backend                string                     // Mithril artifact backend; same semantics as BootstrapConfig.Backend (empty selects v2)
	AggregatorURL          string                     // optional; defaults per-network
	AllowInsecureHTTP      bool                       // permit insecure/local destinations; local dev/test only
	DownloadDir            string                     // optional; defaults to <DataDir>/.mithril-cache
	DownloadIdleTimeout    string                     // optional; passed to BootstrapConfig
	DownloadMaxIdleRetries int                        // must be >= 0
	DownloadMaxBytes       int64                      // per compressed object; zero uses DefaultMaxDownloadBytes
	PinnedDigest           string                     // optional exact artifact identity for a fresh bootstrap (database hash)
	VerifyCertChain        bool
	CleanupAfterLoad       bool
	// KeepChunks moves the verified ImmutableDB chunk files into the
	// database's own ImmutableDB and indexes them in place instead of copying
	// every block body into the blob store. It applies only to a bootstrap of
	// an empty database, or the resume of one; a catch-up or reward repair
	// copies bodies. The ImmutableDB state is created even when it does not
	// apply.
	KeepChunks bool
	// RepairLegacyRewardState forces a same-chain Mithril reconciliation for
	// an existing database marked by the reward-pot migration. The node may
	// serve only after an artifact covers the local tip and the reconciliation
	// completes; a clean bootstrap is never selected for this path.
	RepairLegacyRewardState bool
	StoragePlugins          StoragePlugins
	RunMode                 string
	DatabaseWorkers         int
	Tracing                 bool             // OpenTelemetry tracing enabled; forwarded to the metadata pool
	Logger                  *slog.Logger     // optional; defaults to slog.Default()
	OnProgress              SyncProgressFunc // optional
	Metrics                 *PipelineMetrics // optional; records the immutable chunk downloads
	// UtxoSet is the LedgerDB set that receives the ledger state's UTxO set
	// and families; see ledgerstate.ImportConfig.UtxoSet.
	UtxoSet ledgerstate.CatchUpLoader
	// WindowChunks bounds the immutable files on disk while a catch-up reads
	// the files below the blocks the database holds, to restore imported
	// outputs' bytes, as ChunkFeedConfig.WindowChunks does; zero selects a
	// window of 64.
	WindowChunks int
	// DownloadWorkers is the number of concurrent downloads of those files,
	// as ChunkFeedConfig.Workers.
	DownloadWorkers int
	// ReplayLedger rebuilds the ledger of db by replaying the blocks of the
	// ImmutableDB in immutableDir from genesis, as an ImmutableDB load does.
	// A fresh bootstrap whose ancillary ledger state is refused as
	// ErrPreConwaySnapshotUnsupported calls it in place of the import and
	// the immutable copy, because the immutable files hold every block. Nil
	// leaves that refusal a failure. The ledger it builds must end at the
	// certified tip.
	//
	// imm is that ImmutableDB opened through the bootstrap's vetted directory
	// handle and checked against the certified file digests. The replay must
	// read its blocks from imm: immutableDir names the same directory, but a
	// file renamed over a verified one after the download is read by a
	// pathname open and refused only by imm.
	ReplayLedger func(
		ctx context.Context,
		db *database.Database,
		immutableDir string,
		imm *immutable.ImmutableDb,
	) error
}

// StoragePlugins contains canonical storage provider selections used during
// Mithril bootstrap. Empty provider names select Badger blob storage and
// SQLite metadata storage.
type StoragePlugins struct {
	Blob      plugin.Selection
	Immutable plugin.Selection
	Metadata  plugin.Selection
}

// SyncResult summarises a completed bootstrap.
type SyncResult struct {
	Snapshot   *SnapshotListItem
	LedgerSlot uint64
}

// emit calls cfg.OnProgress if set.
func (cfg SyncConfig) emit(p SyncProgress) {
	if cfg.OnProgress != nil {
		cfg.OnProgress(p)
	}
}

// pctOf returns cur/total*100, or 0 if total <= 0.
func pctOf(cur, total int64) float64 {
	if total <= 0 {
		return 0
	}
	return float64(cur) / float64(total) * 100
}

// errIndexerDBCatchUp refuses to advance a complete API node's database to a
// newer snapshot: the IndexerDB's rows belong to the anchor it was built at,
// and a catch-up import rewrites the ledger state under it.
var errIndexerDBCatchUp = errors.New(
	"mithril sync cannot advance a complete database that has an " +
		"IndexerDB: the IndexerDB follows the ledger from the anchor it " +
		"was built at; sync a new data directory instead",
)

// markSyncInProgress marks the database as an incomplete sync (so `dingo serve`
// refuses to start). It is
// called at the first actual write rather than before bootstrap, so a bootstrap
// that fails before writing anything leaves an existing healthy database
// untouched. Idempotent: safe to call more than once per sync.
func markSyncInProgress(
	db *database.Database,
	repairLegacyRewardState bool,
) error {
	if repairLegacyRewardState {
		if err := db.SetChainState(
			RewardStateRepairActiveKey, "1", nil,
		); err != nil {
			return fmt.Errorf(
				"marking reward-state repair in-progress: %w",
				err,
			)
		}
	}
	// Flushed before the caller's first write, so an unclean shutdown cannot
	// leave a part-written import on a database that reads as complete.
	if err := db.SetChainStateSynced(
		database.SyncStatusKey, syncStatusInProgress,
	); err != nil {
		return fmt.Errorf("marking sync in-progress: %w", err)
	}
	return nil
}

// Sync performs a full Mithril bootstrap of the database at cfg.DataDir:
// download + verify + extract a snapshot, import ledger state and immutable
// blocks, and mark the sync complete. The resulting database is servable by
// dingo.Node.Run.
func Sync(
	ctx context.Context,
	cfg SyncConfig,
) (syncResult SyncResult, syncErr error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.UtxoSet == nil {
		return SyncResult{}, errors.New("mithril sync requires the LedgerDB UTxO set")
	}
	cfg.Backend = normalizeBackend(cfg.Backend)

	network := cfg.Network

	// Load or reuse Cardano node config.
	nodeCfg, err := cfg.resolveNodeConfig()
	if err != nil {
		return SyncResult{}, err
	}

	aggregatorURL := cfg.AggregatorURL
	if aggregatorURL == "" {
		var err error
		aggregatorURL, err = AggregatorURLForNetwork(network)
		if err != nil {
			return SyncResult{}, fmt.Errorf(
				"resolving aggregator URL for network %s: %w",
				network, err,
			)
		}
	}

	// Default download directory to a deterministic path within
	// the database directory. This allows re-runs to find and
	// reuse previously downloaded/extracted snapshot data.
	downloadDir := cfg.DownloadDir
	if downloadDir == "" && cfg.DataDir != "" {
		downloadDir = filepath.Join(
			cfg.DataDir, ".mithril-cache",
		)
	}

	downloadIdleTimeout, err := parseOptionalDuration(
		"Mithril download idle timeout",
		cfg.DownloadIdleTimeout,
	)
	if err != nil {
		return SyncResult{}, err
	}
	if cfg.DownloadMaxIdleRetries < 0 {
		return SyncResult{}, fmt.Errorf(
			"invalid Mithril download max idle retries %d: must be >= 0",
			cfg.DownloadMaxIdleRetries,
		)
	}
	if err := (DownloadConfig{MaxBytes: cfg.DownloadMaxBytes}).Validate(); err != nil {
		return SyncResult{}, err
	}

	// Open the database before bootstrap so the immutable copy can overlap the
	// download: chunks are copied into the blob store in contiguous order as
	// they finish downloading, instead of waiting for the whole download.
	runtime, err := openDatabase(ctx, cfg, logger, cfg.DatabaseWorkers)
	if err != nil {
		return SyncResult{}, fmt.Errorf("opening database: %w", err)
	}
	if runtime == nil || runtime.Database == nil {
		return SyncResult{}, errors.New(
			"opening database: runtime did not provide a database",
		)
	}
	db := runtime.Database
	skipImmutableUtxoOffsets := db.StorageMode() == datatypes.StorageModeCore
	defer runtime.Close(context.Background()) //nolint:contextcheck
	// The import rewrites blocks and may roll the chain back, which a
	// promotion step sharing this database must not interleave with.
	unlockImmutable, err := db.LockImmutable(ctx)
	if err != nil {
		return SyncResult{}, fmt.Errorf("locking immutable database: %w", err)
	}
	defer unlockImmutable()
	// Catch-up dispatch. A complete database (chain data present, sync_status
	// clear) running against the v2 backend is advanced with
	// catch-up semantics instead of a blind re-bootstrap: the import first
	// checks for chain divergence and the ledger import reconciles stale live
	// rows. If an immutable-import marker exists, only the missing
	// archives are downloaded; markerless complete databases use the same
	// reconciliation path over the full artifact range.
	catchUp := false
	var catchUpStart uint64
	mode, modeErr := determineSyncMode(ctx, db)
	if modeErr != nil {
		return SyncResult{}, fmt.Errorf("determining sync mode: %w", modeErr)
	}
	if cfg.IndexerLayout == "split" && mode == syncModeCatchUp {
		return SyncResult{}, errIndexerDBCatchUp
	}
	pinnedDigest := cfg.PinnedDigest
	if cfg.RepairLegacyRewardState {
		repairPending, pendingErr := RewardStateRepairPending(db)
		if pendingErr != nil {
			return SyncResult{}, pendingErr
		}
		if !repairPending || mode == syncModeBootstrap {
			return SyncResult{}, errors.New(
				"mithril reward-state repair requires a pending repair marker " +
					"on an existing database",
			)
		}
		if mode == syncModeResume {
			repairActive, activeErr := RewardStateRepairActive(db)
			if activeErr != nil {
				return SyncResult{}, activeErr
			}
			if !repairActive {
				return SyncResult{}, errors.New(
					"cannot resume Mithril reward-state repair without its " +
						"in-progress marker",
				)
			}
		}
		// A configured pin selects a fresh bootstrap artifact. Repair must
		// catch up to the latest artifact instead. If an earlier repair run
		// was interrupted, the durable pin below still selects its exact
		// artifact; only the stale configuration pin is ignored.
		pinnedDigest = ""
	}
	if mode == syncModeCatchUp && pinnedDigest != "" {
		return SyncResult{}, errors.New(
			"explicit Mithril artifact pin requires a fresh database; " +
				"a complete database cannot select a bootstrap artifact",
		)
	}
	dec, decErr := decideCatchUp(
		ctx, db, mode, cfg.Backend, aggregatorURL,
		cfg.AllowInsecureHTTP, logger,
	)
	if decErr != nil {
		return SyncResult{}, decErr
	}
	if cfg.RepairLegacyRewardState && dec.upToDate {
		marker, hasMarker, markerErr := getImmutableImportMarker(db)
		if markerErr != nil {
			return SyncResult{}, markerErr
		}
		dec = repairCatchUpDecision(dec, true, marker, hasMarker)
	}
	if dec.upToDate && !cfg.RepairLegacyRewardState {
		return SyncResult{}, nil
	}
	catchUp = dec.engage || cfg.RepairLegacyRewardState
	catchUpStart = dec.start
	catchUpStart, err = resumeStartImmutable(db, mode, catchUpStart)
	if err != nil {
		return SyncResult{}, err
	}
	// Artifact pin. A run that was interrupted after it began mutating the
	// database must import the artifact those partial rows and ledger-state
	// phase checkpoints belong to. Re-selecting the aggregator's latest
	// artifact instead imports a second snapshot's live set over the first's
	// partially imported one, and the fresh-bootstrap import neither
	// reconciles nor diverges-checks, so both snapshots' UTxOs, accounts,
	// pools and DReps are left live.
	var resumePin pinnedArtifact
	if mode == syncModeResume {
		pin, hasPin, pinErr := getPinnedArtifact(db)
		if pinErr != nil {
			return SyncResult{}, pinErr
		}
		switch {
		case hasPin:
			if err := validateExplicitArtifactPin(
				pinnedDigest, pin, hasPin,
			); err != nil {
				return SyncResult{}, err
			}
			if err := pin.validateForRun(cfg.Backend, network); err != nil {
				return SyncResult{}, err
			}
			pinnedDigest = pin.Digest
			resumePin = pin
			logger.Info(
				"resuming interrupted Mithril sync against its pinned "+
					"artifact",
				"component", "mithril",
				"snapshot_hash", pin.Digest,
				"snapshot_epoch", pin.Epoch,
				"snapshot_immutable_file_number", pin.ImmutableFileNumber,
				"certified_tip_slot", pin.CertifiedTipSlot,
			)
		case catchUp:
			if pinnedDigest != "" {
				return SyncResult{}, errors.New(
					"explicit Mithril artifact pin requires a fresh database; " +
						"an interrupted catch-up cannot select a bootstrap artifact",
				)
			}
			// A catch-up import runs with Reconcile enabled: every live row
			// absent from the newly selected snapshot's live set is marked
			// inactive after the import pass, so selecting a newer artifact
			// cannot leave the interrupted artifact's rows behind. Interrupted
			// catch-ups from builds without artifact pinning therefore stay
			// resumable; this run records a pin for the next one.
			logger.Warn(
				"interrupted Mithril catch-up recorded no artifact pin; "+
					"selecting the latest artifact and reconciling",
				"component", "mithril",
			)
		default:
			return SyncResult{}, errNoArtifactPin
		}
	}

	// The sync-in-progress marker is NOT set here: setting it before
	// bootstrap would leave an existing healthy database permanently marked
	// incomplete (blocking `dingo serve`) if the bootstrap fails before
	// anything is written. It is set by markSyncInProgress at the first
	// actual write instead (the pipelined copy
	// below, and again before the post-bootstrap import as a backstop).

	// Pipelined copy consumer. Bootstrap invokes onChunkContiguous for each
	// immutable file number in contiguous order as it finishes downloading; we
	// copy that contiguous prefix into the blob store while later chunks are
	// still downloading. The bootstrap's chunk feed consumer calls it from a
	// single goroutine, in order, so the closure needs no locking.
	copyCm, err := chain.NewManager(ctx, db, nil)
	if err != nil {
		return SyncResult{}, fmt.Errorf("loading chain manager: %w", err)
	}
	copyChain := copyCm.PrimaryChain()
	if copyChain == nil {
		return SyncResult{}, errors.New("primary chain not available")
	}
	var pipeLastChunk uint64
	pipeCopied := false
	const pipelineCopyChunkStride = 64
	onChunkContiguous := func(chunk ContiguousChunk) error {
		// Throttle: copy every N contiguous chunks rather than on each one;
		// the post-bootstrap copy finishes whatever remainder is left.
		if pipeCopied && chunk.Num < pipeLastChunk+pipelineCopyChunkStride {
			return nil
		}
		// Opened per call, and only usable from inside this callback: it is
		// bound to the handle downloadImmutables's chunk feed holds open, which
		// is closed when the download returns, after the last call.
		// Nothing after Bootstrap may read it — the post-bootstrap copy opens
		// its own.
		//
		// Through the handle extraction is writing through, not through its
		// name: the copy has to be reading the chunks this process just wrote,
		// and only the handle says so. Verified against the same digests the
		// pool checked, because the handle settles the directory and not the
		// files in it.
		//
		// Bounded to the contiguous prefix, which is why it is rebuilt each
		// call rather than kept. The pool writes chunks above the prefix out
		// of order, so one of those may be present and half written; the bound
		// keeps the reader from opening it at all, rather than opening it and
		// refusing a file that is merely unfinished.
		//
		// The bound is the chunk's name rather than a count of chunks, and the
		// lookup below is by number rather than by position, because the two
		// coincide only for a range starting at chunk 0.
		pipeImm, nerr := immutable.NewFromRootVerified(
			chunk.Root, chunk.Digests, immutable.ChunkName(chunk.Num),
		)
		if nerr != nil {
			return fmt.Errorf(
				"opening immutable DB for pipelined copy: %w", nerr,
			)
		}
		maxSlot, ok, serr := pipeImm.LastSlotInChunk(chunk.Num)
		if serr != nil {
			return fmt.Errorf(
				"pipelined copy bound for chunk %d: %w", chunk.Num, serr,
			)
		}
		if !ok {
			return nil
		}
		// First blob write: mark the sync in-progress now (not before
		// bootstrap), so a bootstrap that fails before any write leaves an
		// existing healthy database untouched.
		if !pipeCopied {
			if merr := markSyncInProgress(
				db, cfg.RepairLegacyRewardState,
			); merr != nil {
				return merr
			}
		}
		copyImmutable := node.CopyImmutableBlobsBounded
		if skipImmutableUtxoOffsets {
			copyImmutable = node.CopyImmutableBlobsBoundedWithoutUtxoOffsets
		}
		if _, _, cerr := copyImmutable(
			ctx, logger, pipeImm, copyChain, maxSlot, nil,
		); cerr != nil {
			return fmt.Errorf(
				"pipelined copy to slot %d: %w", maxSlot, cerr,
			)
		}
		pipeLastChunk = chunk.Num
		pipeCopied = true
		if cfg.CleanupAfterLoad {
			// Chunk.Num is committed through its last block. Keep it as the
			// resume anchor and drop everything below, recording the bound
			// first so an interruption never leaves the marker behind the
			// deletions.
			if serr := db.Blob().Sync(); serr != nil {
				return fmt.Errorf(
					"syncing blob store before retiring chunks: %w", serr,
				)
			}
			if merr := setImmutableRetiredBelow(db, chunk.Num); merr != nil {
				return merr
			}
			if rerr := pipeImm.RemoveChunksBefore(chunk.Num); rerr != nil {
				return fmt.Errorf(
					"retiring pipelined chunks below %d: %w", chunk.Num, rerr,
				)
			}
		}
		return nil
	}

	// Catch-up disables the download<->copy pipeline: it downloads the bounded
	// [catchUpStart..N] range fully, then runs the divergence check before any
	// mutation. Verified Mithril bootstrap also waits for the ancillary
	// signature and ledger-state checks before allowing database mutation.
	//
	// Adopting the chunk files is not pipelined: it moves each chunk out of
	// the extracted tree, so it runs once the whole tree is verified.
	keepChunks := cfg.keepsChunks(catchUp)
	if keepChunks && resumePin.Digest != "" {
		// Adoption retires the source files before ledger import. If the
		// full range is already retired, fetch the certified tail again
		// so the bootstrap can still establish the artifact's tip.
		catchUpStart = min(catchUpStart, resumePin.ImmutableFileNumber)
	}
	chunkHook := onChunkContiguous
	if catchUp || cfg.VerifyCertChain || keepChunks {
		chunkHook = nil
	}

	var retainArchives func(uint64) bool
	if keepChunks &&
		immplugin.ProviderNameForBlob(cfg.StoragePlugins.Blob.Provider) ==
			chunkfile.ProviderName &&
		cfg.StoragePlugins.Immutable.Config["compression"] ==
			chunkfile.CompressionMithril {
		retainArchives = func(num uint64) bool {
			_, err := os.Lstat(
				filepath.Join(
					db.ImmutableDir(),
					immutable.ChunkName(num)+".chunk",
				),
			)
			return errors.Is(err, os.ErrNotExist)
		}
	}

	cfg.emit(SyncProgress{Phase: PhaseBootstrap, Active: true})
	bootCfg := BootstrapConfig{
		OnChunkContiguous:       chunkHook,
		retainImmutableArchives: retainArchives,
		OnArtifactSelected: func(sel SelectedArtifact) error {
			if resumeArtifactIdentityValidationEnabled(resumePin) {
				if (resumePin.Backend != "" &&
					normalizeBackend(sel.Backend) != resumePin.Backend) ||
					(resumePin.Network != "" && sel.Network != resumePin.Network) ||
					sel.Digest != resumePin.Digest ||
					sel.Beacon.Epoch != resumePin.Epoch ||
					sel.Beacon.ImmutableFileNumber != resumePin.ImmutableFileNumber ||
					(resumePin.CertificateHash != "" &&
						sel.CertificateHash != resumePin.CertificateHash) {
					return fmt.Errorf(
						"resuming pinned Mithril artifact %s: selected artifact changed",
						pinnedDigest,
					)
				}
			}
			return setPinnedArtifact(db, pinnedArtifact{
				Backend:             normalizeBackend(sel.Backend),
				Network:             sel.Network,
				Digest:              sel.Digest,
				Epoch:               sel.Beacon.Epoch,
				ImmutableFileNumber: sel.Beacon.ImmutableFileNumber,
				CertificateHash:     sel.CertificateHash,
				CertifiedTipSlot:    resumePin.CertifiedTipSlot,
				CertifiedTipSlotSet: resumePin.CertifiedTipSlotSet,
			})
		},
		PinnedDigest:           pinnedDigest,
		StartImmutable:         catchUpStart,
		Network:                network,
		Backend:                cfg.Backend,
		AggregatorURL:          aggregatorURL,
		AllowInsecureHTTP:      cfg.AllowInsecureHTTP,
		DownloadDir:            downloadDir,
		CleanupAfterLoad:       cfg.CleanupAfterLoad,
		VerifyCertificateChain: cfg.VerifyCertChain,
		GenesisVerificationKey: nodeCfg.MithrilGenesisVerificationKey,
		AncillaryVerificationKey: nodeCfg.
			MithrilGenesisAncillaryVerificationKey,
		Logger:                 logger,
		DownloadIdleTimeout:    downloadIdleTimeout,
		DownloadMaxIdleRetries: cfg.DownloadMaxIdleRetries,
		DownloadMaxBytes:       cfg.DownloadMaxBytes,
		Metrics:                cfg.Metrics,
		OnProgress: func() func(DownloadProgress) {
			const progressLogInterval = 10 * time.Second
			const progressLogPercentStep = 5.0

			lastLogTime := time.Time{}
			lastLoggedPercent := -progressLogPercentStep

			return func(p DownloadProgress) {
				cfg.emit(SyncProgress{
					Phase:           PhaseBootstrap,
					Active:          true,
					BytesDownloaded: p.BytesDownloaded,
					TotalBytes:      p.TotalBytes,
					BytesPerSecond:  p.BytesPerSecond,
					Percent:         pctOf(p.BytesDownloaded, p.TotalBytes),
				})
				if p.TotalBytes <= 0 {
					return
				}
				now := time.Now()
				if !lastLogTime.IsZero() &&
					now.Sub(lastLogTime) < progressLogInterval &&
					p.Percent < 100 &&
					(p.Percent-lastLoggedPercent) < progressLogPercentStep {
					return
				}
				artifact := p.Artifact
				if artifact == "" {
					artifact = "unknown"
				}
				logDownloadProgress(logger, network, artifact, p)
				lastLogTime = now
				lastLoggedPercent = p.Percent
			}
		}(),
	}
	bootstrapResult, err := Bootstrap(ctx, bootCfg)
	cfg.emit(SyncProgress{Phase: PhaseBootstrap, Active: false})
	if err != nil {
		return SyncResult{}, fmt.Errorf("mithril bootstrap failed: %w", err)
	}
	// A resumed run must have landed on the artifact it pinned. The aggregator
	// answering the pinned digest with different content (a republished
	// beacon) is a recovery decision for the operator, not something to import
	// over the partial rows.
	if resumeArtifactIdentityValidationEnabled(resumePin) {
		if err := resumePin.verifyResolved(
			bootstrapResult.Snapshot,
		); err != nil {
			return SyncResult{}, err
		}
	}

	// Every read of the bootstrapped ImmutableDB below goes through this one
	// handle-bound open. Bootstrap vetted the directory and held the handle
	// open; opening by pathname here would drop that, and read whatever holds
	// the name by now.
	//
	// Released on the way out whether or not the extracted tree is cleaned up:
	// a run that keeps the tree for a later sync still must not leak the
	// descriptors. This runs after both import phases return, which makes
	// clearing the fields safe against code that reads them.
	defer bootstrapResult.CloseHandles()
	cleanedUp := false
	certifiedImmutable, err := openBootstrappedImmutable(bootstrapResult)
	if err != nil {
		return SyncResult{}, err
	}
	certifiedTip, err := certifiedImmutable.GetTip()
	if err != nil {
		return SyncResult{}, fmt.Errorf(
			"reading certified ImmutableDB tip: %w", err,
		)
	}
	if certifiedTip == nil {
		return SyncResult{}, errors.New(
			"certified ImmutableDB has no chain tip",
		)
	}
	// The ImmutableDB this import builds ends at the last block of the signed
	// ancillary chunk, or at the certified tip when the artifact carries none.
	// Read before anything is written, so the ledger state can be selected
	// against it up front.
	var ancillaryBlocks []immutable.Block
	if bootstrapResult.Snapshot != nil {
		ancillaryBlocks, err = readAncillaryChunk(
			logger, bootstrapResult,
			bootstrapResult.Snapshot.Beacon.ImmutableFileNumber,
		)
		if err != nil {
			return SyncResult{}, err
		}
	}
	immutableTip := ancillaryTip(*certifiedTip, ancillaryBlocks)

	var preservedLocalTail map[string]struct{}
	var localTip models.Block

	// Catch-up: confirm the local chain is an ancestor of the target artifact
	// before mutating anything. A divergent database is left untouched and the
	// operator is told to perform a full resync. This runs before
	// markSyncInProgress so an aborted catch-up does not mark a healthy
	// database incomplete.
	if catchUp {
		recent, recentErr := database.BlocksRecent(ctx, db, 1)
		if recentErr != nil {
			return SyncResult{}, fmt.Errorf(
				"reading local chain tip: %w",
				recentErr,
			)
		}
		if len(recent) == 0 {
			return SyncResult{}, errors.New(
				"catch-up: local database has no chain tip",
			)
		}
		localTip = recent[0]
		targetImmutable := uint64(0)
		if bootstrapResult.Snapshot != nil {
			targetImmutable = bootstrapResult.Snapshot.Beacon.ImmutableFileNumber
		}
		// Interrupted syncs must complete their bookkeeping. Reward repair can
		// also continue after a verified local-ahead result, but only after the
		// selected ledger state passes the trust and ancestry checks below.
		upToDate, interErr := verifyCatchupBeforeImport(
			ctx,
			db, certifiedImmutable, targetImmutable,
			mode == syncModeResume || cfg.RepairLegacyRewardState,
			logger,
		)
		if interErr != nil {
			return SyncResult{}, interErr
		}
		if upToDate {
			if cfg.RepairLegacyRewardState {
				return SyncResult{}, fmt.Errorf(
					"%w; the existing database was left intact and the node must not serve it yet",
					ErrRewardStateRepairWaitingForSnapshot,
				)
			}
			if cfg.CleanupAfterLoad {
				bootstrapResult.Cleanup(logger)
			}
			// Nothing was imported and the database stays complete, so the pin
			// this run recorded before downloading has nothing to describe.
			// (verifyCatchupBeforeImport never reports up-to-date for a
			// resuming run, so this never drops a pin a later resume needs.)
			if err := clearPinnedArtifact(db); err != nil {
				return SyncResult{}, err
			}
			return SyncResult{}, nil
		}
	}

	// The ledger state is selected, verified and parsed before the first
	// write. A run refused here leaves no in-progress marker, so the next run
	// selects the aggregator's latest artifact instead of resuming this one.
	prepared, err := prepareLedgerStateImport(
		logger, bootstrapResult, immutableTip.Slot,
	)
	if err == nil {
		// Checked here, before the first write, so that a refusal replays.
		if gErr := requireGenesisDelegates(
			prepared.state, nodeCfg,
		); gErr != nil {
			prepared.Close()
			err = gErr
		}
	}
	if err != nil {
		if !cfg.replaysLedger(catchUp, err) {
			return SyncResult{}, fmt.Errorf("preparing ledger state: %w", err)
		}
		logger.Warn(
			"ancillary ledger state cannot be imported; rebuilding the "+
				"ledger by replaying the snapshot's immutable files",
			"component", "mithril",
			"error", err,
		)
		return syncByLedgerReplay(
			ctx, cfg, logger, db, bootstrapResult, certifiedImmutable,
			*certifiedTip, resumePin,
		)
	}
	defer prepared.Close()

	if catchUp {
		if cfg.RepairLegacyRewardState {
			if err := verifyRewardRepairStateNotBehindStablePoint(
				db, prepared,
			); err != nil {
				return SyncResult{}, err
			}
			if mode != syncModeResume {
				if err := verifyRewardRepairSetReachesState(
					cfg.UtxoSet, prepared,
				); err != nil {
					return SyncResult{}, err
				}
			}
			if localTip.Slot > certifiedTip.Slot {
				preservedLocalTail, err = verifyRewardRepairLocalTail(
					ctx, db, localTip, prepared,
				)
				if err != nil {
					return SyncResult{}, err
				}
				logger.Info(
					"reward repair will preserve the verified local chain tail for startup replay",
					"component", "mithril",
					"snapshot_slot", prepared.state.Tip.Slot,
					"local_tip_slot", localTip.Slot,
					"preserved_blocks", len(preservedLocalTail),
				)
			}
		}
		// The import is about to mutate the database. Record the catch-up so
		// an interrupted run resumes with catch-up semantics (reconcile)
		// instead of a plain bootstrap — a markerless catch-up leaves no
		// other trace. Deleted by completion cleanup.
		if err := setCatchUpActive(db); err != nil {
			return SyncResult{}, err
		}
	}

	// Backstop the in-progress marker for paths that did not pipeline a copy:
	// catch-up runs and runs with certificate-chain verification enabled, both
	// of which clear the chunk hook above. Idempotent when the pipelined copy
	// already set it. Set after a successful bootstrap and before any
	// post-bootstrap write or deferred-index drop.
	if err := markSyncInProgress(
		db, cfg.RepairLegacyRewardState,
	); err != nil {
		return SyncResult{}, err
	}

	// On error, log a message guiding the user to re-run.
	syncComplete := false
	defer func() {
		if !syncComplete {
			logger.Error(
				"sync did not complete; "+
					"re-run 'dingo mithril sync' to resume",
				"component", "mithril", "error", syncErr,
			)
		}
	}()

	// The Mithril certificate commits to the ImmutableDB content up to the
	// certified tip, and the ancillary signature to the chunk after it. A
	// ledger state is imported only at or below the last of those blocks,
	// and the blocks after the state go through ordinary ledger replay when
	// the node starts.
	// The certified tip is the artifact identity the ledger-state import
	// actually depends on: the extraction cache is reused across runs, so a
	// pinned artifact whose cache no longer yields the recorded tip must not
	// be imported on top of the rows the interrupted run wrote.
	if err := resumePin.verifyCertifiedTip(certifiedTip.Slot); err != nil {
		return SyncResult{}, err
	}
	if err := recordPinnedCertifiedTip(db, certifiedTip.Slot); err != nil {
		return SyncResult{}, err
	}

	// Copy blocks before importing the ledger state. Both phases write metadata:
	// block copy advances the chain and records its transaction metadata, while
	// the ledger import writes the snapshot state. Keeping the phases ordered
	// prevents independent SQLite write transactions from contending during a
	// bootstrap. Each phase is resumable if the later phase fails.
	var loadResult *node.LoadBlobsResult
	var ledgerStateSlot uint64
	var ledgerStateHash []byte

	importLedgerStatePhase := func() error {
		cfg.emit(SyncProgress{Phase: PhaseLedgerImport, Active: true})
		defer cfg.emit(SyncProgress{Phase: PhaseLedgerImport, Active: false})
		onLedger := func(p ledgerstate.ImportProgress) {
			cfg.emit(SyncProgress{
				Phase:       PhaseLedgerImport,
				Active:      true,
				Percent:     p.Percent,
				Count:       p.Current,
				Total:       p.Total,
				Description: p.Stage,
			})
		}
		// The state is loaded only once its block is in the ImmutableDB.
		importErr := requireStateInImmutableDB(
			ctx, db, immutableTip, prepared.point(),
		)
		var slot uint64
		var hash []byte
		if importErr == nil {
			slot, hash, importErr = importPreparedLedgerState(
				ctx,
				db,
				logger,
				nodeCfg,
				bootstrapResult,
				prepared,
				catchUp,
				cfg.UtxoSet,
				onLedger,
			)
		}
		if importErr != nil {
			return fmt.Errorf("importing ledger state: %w", importErr)
		}
		ledgerStateSlot = slot
		ledgerStateHash = hash
		if len(hash) > 0 {
			cfg.emit(
				SyncProgress{
					Phase:       PhaseLedgerImport,
					Active:      true,
					CurrentSlot: slot,
				},
			)
		}
		return nil
	}

	copyImmutablePhase := func() error {
		cfg.emit(SyncProgress{Phase: PhaseImmutableCopy, Active: true})
		defer cfg.emit(SyncProgress{Phase: PhaseImmutableCopy, Active: false})
		var loadErr error
		if keepChunks {
			logger.Info(
				"attempting ImmutableDB chunk adoption",
				"component", "mithril",
				"immutable_dir", bootstrapResult.ImmutableDir,
			)
			loadResult, loadErr = node.AdoptImmutableChunks(
				ctx, logger, db, node.AdoptChunksConfig{
					Source:  bootstrapResult.ImmutableRoot,
					Digests: bootstrapResult.ImmutableDigests,
					OnChunkCommitted: func(firstUnadopted uint64) error {
						return setImmutableRetiredBelow(db, firstUnadopted)
					},
					OnProgress: func(p node.LoadBlobsProgress) {
						cfg.emit(SyncProgress{
							Phase:          PhaseImmutableCopy,
							Active:         true,
							Count:          p.BlocksCopied,
							CurrentSlot:    p.CurrentSlot,
							TipSlot:        p.TipSlot,
							Percent:        p.Percent,
							BytesPerSecond: p.BlocksPerSecond,
						})
					},
				},
			)
			switch {
			case loadErr == nil:
				cfg.emit(SyncProgress{
					Phase:       PhaseImmutableCopy,
					Active:      true,
					Count:       loadResult.BlocksCopied,
					CurrentSlot: loadResult.ImmutableTipSlot,
					TipSlot:     loadResult.ImmutableTipSlot,
					Percent:     100,
				})
				return nil
			case errors.Is(loadErr, node.ErrAdoptUnavailable):
				logger.Warn(
					"database already holds block bodies; copying them "+
						"instead of keeping the chunk files",
					"component", "mithril",
				)
				loadResult = nil
			default:
				return fmt.Errorf("adopting ImmutableDB chunks: %w", loadErr)
			}
		}
		loadOptions := []node.LoadBlobsOption{
			node.WithImmutableDB(certifiedImmutable),
			node.WithLoadBlobsProgress(func(p node.LoadBlobsProgress) {
				cfg.emit(SyncProgress{
					Phase:          PhaseImmutableCopy,
					Active:         true,
					Count:          p.BlocksCopied,
					CurrentSlot:    p.CurrentSlot,
					TipSlot:        p.TipSlot,
					Percent:        p.Percent,
					BytesPerSecond: p.BlocksPerSecond,
				})
			}),
		}
		if cfg.CleanupAfterLoad {
			// The extracted tree is discarded after the load anyway, so each
			// chunk goes as soon as its blocks are committed rather than
			// holding a second copy of the chain until the end.
			loadOptions = append(
				loadOptions,
				node.WithChunkRetirement(func(firstKept uint64) error {
					return setImmutableRetiredBelow(db, firstKept)
				}),
			)
		}
		logger.Info(
			"loading ImmutableDB blocks into blob store",
			"component", "mithril",
			"immutable_dir", bootstrapResult.ImmutableDir,
		)
		loadResult, loadErr = node.LoadBlobsWithDB(
			ctx, nil, logger, bootstrapResult.ImmutableDir, db,
			loadOptions...,
		)
		if loadErr != nil {
			return fmt.Errorf("loading ImmutableDB: %w", loadErr)
		}
		if loadResult != nil {
			cfg.emit(SyncProgress{
				Phase:       PhaseImmutableCopy,
				Active:      true,
				Count:       loadResult.BlocksCopied,
				CurrentSlot: loadResult.ImmutableTipSlot,
				TipSlot:     loadResult.ImmutableTipSlot,
				Percent:     100,
			})
		}
		return nil
	}

	if err := copyImmutablePhase(); err != nil {
		return SyncResult{}, err
	}
	landed, err := landAncillaryChunk(ctx, db, ancillaryBlocks)
	if err != nil {
		return SyncResult{}, fmt.Errorf(
			"storing signed ancillary chunk: %w", err,
		)
	}
	if len(preservedLocalTail) > 0 {
		// The signed chunk can run past the old local tip. The blocks it
		// appended continue the verified tail, so replay needs them too.
		for _, block := range ancillaryBlocks {
			preservedLocalTail[string(block.Hash)] = struct{}{}
		}
	}
	if loadResult == nil {
		loadResult = &node.LoadBlobsResult{}
	}
	loadResult.BlocksCopied += landed
	loadResult.ImmutableTipSlot = immutableTip.Slot
	if len(ancillaryBlocks) > 0 {
		logger.Info(
			"signed ancillary chunk stored in ImmutableDB",
			"component", "mithril",
			"blocks", len(ancillaryBlocks),
			"blocks_stored", landed,
			"immutable_tip_slot", immutableTip.Slot,
		)
	}
	if err := importLedgerStatePhase(); err != nil {
		return SyncResult{}, err
	}
	// A bootstrap has stored every block from the chain's first, with or
	// without history expiry, which removes old blocks only once the node
	// runs. A catch-up's database may lack the oldest ones, which the
	// artifact it imported certifies.
	var source certifiedSource
	if catchUp {
		source = func(ctx context.Context) (*certifiedFiles, error) {
			return openCertifiedFiles(
				ctx, chainBytesBootstrapConfig(bootCfg),
				bootstrapResult.Snapshot.Digest,
				bootstrapResult.ImmutableDigests,
				cfg.WindowChunks, cfg.DownloadWorkers,
			)
		}
	}
	if err := restoreImportedChainBytes(
		ctx, db, cfg.UtxoSet, ledgerStateSlot, source, cfg.emit, logger,
	); err != nil {
		return SyncResult{}, fmt.Errorf(
			"restoring imported outputs' chain bytes: %w", err,
		)
	}
	// The pipelined copy stores produced-UTxO offsets per block but does not
	// advance the offsets-complete marker, and the post-bootstrap copy only
	// marks it when it copied at least one block (so it is skipped when the
	// pipeline already copied the entire immutable DB). Record it explicitly
	// for the full immutable tip so a later resume does not
	// redo offset work the copy already performed. Idempotent.
	if loadResult != nil && !skipImmutableUtxoOffsets {
		if err := node.MarkImmutableUtxoOffsetsComplete(
			db, loadResult.ImmutableTipSlot,
		); err != nil {
			return SyncResult{}, fmt.Errorf(
				"recording immutable UTxO offsets complete: %w", err,
			)
		}
	}

	// The imported ledger state is at or behind the ImmutableDB tip. Blocks
	// after it are left for ordinary node-startup replay.
	recentBlocks, err := database.BlocksRecent(ctx, db, 1)
	if err != nil {
		return SyncResult{}, fmt.Errorf("reading chain tip: %w", err)
	}
	immutableTipSlot := uint64(0)
	if loadResult != nil {
		immutableTipSlot = loadResult.ImmutableTipSlot
	}
	if cfg.RepairLegacyRewardState &&
		ledgerStateSlot < immutableTipSlot &&
		len(preservedLocalTail) > 0 {
		// The selected state can precede the certified tip. Keep the verified
		// local chain after that point, including certified blocks, and remove
		// same-range fork blobs before ordinary ledger replay sees them.
		if cleanupErr := deleteBlobBlocksAboveSlotExcept(
			ctx, db, ledgerStateSlot, preservedLocalTail,
		); cleanupErr != nil {
			return SyncResult{}, fmt.Errorf(
				"removing non-canonical blocks above reward-repair state slot %d: %w",
				ledgerStateSlot, cleanupErr,
			)
		}
		recentBlocks, err = database.BlocksRecent(ctx, db, 1)
		if err != nil {
			return SyncResult{}, fmt.Errorf(
				"reading chain tip after reward-repair tail cleanup: %w",
				err,
			)
		}
	}
	// Volatile blocks from a prior run can sit above a ledger state taken at
	// the ImmutableDB tip. Drop them so the chain ends at the state's block.
	if len(recentBlocks) > 0 &&
		recentBlocks[0].Slot > immutableTipSlot &&
		immutableTipSlot == ledgerStateSlot {
		logger.Info(
			"removing stale volatile blocks above ledger state tip",
			"component", "mithril",
			"stored_tip_slot", recentBlocks[0].Slot,
			"ledger_state_slot", ledgerStateSlot,
		)
		if cleanupErr := deleteBlobBlocksAboveSlotExcept(
			ctx,
			db, immutableTipSlot,
			preservedLocalTail,
		); cleanupErr != nil {
			return SyncResult{}, fmt.Errorf(
				"removing stale volatile blocks above slot %d: %w",
				immutableTipSlot, cleanupErr,
			)
		}
	}
	// Ledger snapshots do not carry the absolute block number, so it is read
	// from the state's block in the ImmutableDB.
	if err := setStableMithrilLedgerTip(
		ctx,
		db,
		ledgerStateSlot,
		ledgerStateHash,
	); err != nil {
		return SyncResult{}, err
	}
	if err := updateMithrilReadyState(
		db, logger, loadResult, ledgerStateSlot, ledgerStateHash,
	); err != nil {
		return SyncResult{}, err
	}
	syncComplete = true

	// Record the highest imported immutable file number so a later catch-up can
	// skip already-present archives and anchor its intersection check. Written
	// after updateMithrilReadyState clears sync_state, so it survives. Set on
	// both bootstrap and catch-up. Non-fatal.
	if bootstrapResult.Snapshot != nil {
		if markerErr := setImmutableImportMarker(
			db, bootstrapResult.Snapshot.Beacon.ImmutableFileNumber,
		); markerErr != nil {
			logger.Warn(
				"failed to record Mithril immutable-import marker",
				"component", "mithril",
				"error", markerErr,
			)
		}
	}
	cfg.emit(SyncProgress{Phase: PhaseComplete, Active: true})

	// Clean up temporary files after a successful complete load.
	if cfg.CleanupAfterLoad && !cleanedUp {
		if serr := syncBlobBeforeCleanup(db); serr != nil {
			return SyncResult{}, serr
		}
		bootstrapResult.Cleanup(logger)
	}

	logger.Info(
		"Mithril bootstrap complete",
		"component",
		"mithril",
		"epoch",
		bootstrapResult.Snapshot.Beacon.Epoch,
		"immutable_file_number",
		bootstrapResult.Snapshot.Beacon.ImmutableFileNumber,
	)

	return SyncResult{
		Snapshot:   bootstrapResult.Snapshot,
		LedgerSlot: ledgerStateSlot,
	}, nil
}

// NeedsSync reports whether the database at cfg.DataDir requires a (re)sync —
// i.e. it is empty or its sync_status indicates an incomplete sync.
func NeedsSync(cfg SyncConfig) (bool, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	runtime, err := openDatabase(context.Background(), cfg, logger, 1)
	if err != nil {
		return false, fmt.Errorf("opening database: %w", err)
	}
	if runtime == nil || runtime.Database == nil {
		return false, errors.New(
			"opening database: runtime did not provide a database",
		)
	}
	db := runtime.Database
	defer runtime.Close(context.Background())
	val, err := db.GetChainState("sync_status", nil)
	if err != nil {
		return false, fmt.Errorf("checking sync state: %w", err)
	}
	if val == "" {
		// An empty sync_status is ambiguous: a brand-new database that has
		// never been synced and a database whose sync completed (which clears
		// the key) both report "". Distinguish them by chain presence — a
		// completed sync has stored blocks while a fresh database has none, so
		// an empty database still needs a sync.
		recent, err := database.BlocksRecent(context.Background(), db, 1)
		if err != nil {
			return false, fmt.Errorf("checking chain data: %w", err)
		}
		return len(recent) == 0, nil
	}
	return val != syncStatusBackfill, nil
}

// resolveNodeConfig returns the configured Cardano node config, loading the
// network's own when none was supplied.
func (cfg SyncConfig) resolveNodeConfig() (*cardano.CardanoNodeConfig, error) {
	if cfg.CardanoNodeConfig != nil {
		return cfg.CardanoNodeConfig, nil
	}
	path := cfg.CardanoConfigPath
	if path == "" {
		path = cardano.EmbeddedConfigPath(cfg.Network)
	}
	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		path, cfg.Network, cardano.EmbeddedConfigFS,
	)
	if err != nil {
		return nil, fmt.Errorf("loading cardano node config: %w", err)
	}
	return nodeCfg, nil
}

// immutableConfig is the ImmutableDB configuration the sync opens its database
// with: the network's chunk geometry when chunk files are kept, otherwise none.
func (cfg SyncConfig) immutableConfig() (database.ImmutableConfig, error) {
	if !cfg.KeepChunks {
		return database.ImmutableConfig{}, nil
	}
	switch provider := cfg.StoragePlugins.Blob.Provider; provider {
	case "", "badger", immplugin.S3ProviderName, immplugin.GCSProviderName:
	default:
		return database.ImmutableConfig{}, fmt.Errorf(
			"blob provider %q does not support Mithril chunk adoption", provider,
		)
	}
	nodeCfg, err := cfg.resolveNodeConfig()
	if err != nil {
		return database.ImmutableConfig{}, err
	}
	slots, ebb, err := nodeCfg.ImmutableChunkGeometry()
	if err != nil {
		return database.ImmutableConfig{}, fmt.Errorf(
			"deriving ImmutableDB chunk geometry: %w", err,
		)
	}
	return database.ImmutableConfig{
		Enabled: true, ChunkSlots: slots, CanContainEBB: ebb,
	}, nil
}

// keepsChunks reports whether this run adopts the chunk files. A catch-up or
// reward repair joins onto blocks already in the blob store, which chunk files
// cannot be joined onto.
func (cfg SyncConfig) keepsChunks(catchUp bool) bool {
	return cfg.KeepChunks && !catchUp && !cfg.RepairLegacyRewardState
}

// replaysLedger reports whether a refused ledger-state import is replaced by a
// ledger replay: only a pre-Conway state Dingo cannot import (Shelley through
// Alonzo, or a Babbage one with a pending protocol-parameter update, pending
// instantaneous rewards or genesis delegation, re-delegated genesis keys, or
// a state that cannot be read). The era is read after the import's own preparation checked a signed
// tree's signature, and the replay trusts nothing from the state. Any other
// refusal (an unsafe path, a signature mismatch, a state past the ImmutableDB
// tip that is not pre-Conway, no state at all) stays a failure, or planted
// ancillary content could choose to skip its own verification. A catch-up or
// reward repair joins onto a ledger that already exists, which a replay from
// genesis would not.
func (cfg SyncConfig) replaysLedger(catchUp bool, importErr error) bool {
	return cfg.ReplayLedger != nil &&
		!catchUp && !cfg.RepairLegacyRewardState &&
		errors.Is(importErr, ledgerstate.ErrPreConwaySnapshotUnsupported)
}

// syncByLedgerReplay completes a bootstrap whose ledger state cannot be
// imported. The ledger is rebuilt from the downloaded immutable files, which
// also stores their blocks, so the database ends as one an ImmutableDB load
// makes: no imported-state boundary, and a ledger tip at the certified tip.
func syncByLedgerReplay(
	ctx context.Context,
	cfg SyncConfig,
	logger *slog.Logger,
	db *database.Database,
	result *BootstrapResult,
	certifiedImmutable *immutable.ImmutableDb,
	certifiedTip ocommon.Point,
	resumePin pinnedArtifact,
) (_ SyncResult, err error) {
	if err := markSyncInProgress(db, false); err != nil {
		return SyncResult{}, err
	}
	defer func() {
		if err != nil {
			logger.Error(
				"sync did not complete; "+
					"re-run 'dingo mithril sync' to resume",
				"component", "mithril", "error", err,
			)
		}
	}()
	if err := resumePin.verifyCertifiedTip(certifiedTip.Slot); err != nil {
		return SyncResult{}, err
	}
	if err := recordPinnedCertifiedTip(db, certifiedTip.Slot); err != nil {
		return SyncResult{}, err
	}
	cfg.emit(SyncProgress{
		Phase: PhaseLedgerImport, Active: true,
		Description: "replaying immutable files",
	})
	replayErr := cfg.ReplayLedger(
		ctx, db, result.ImmutableDir, certifiedImmutable,
	)
	cfg.emit(SyncProgress{Phase: PhaseLedgerImport, Active: false})
	if replayErr != nil {
		return SyncResult{}, fmt.Errorf(
			"replaying ledger from immutable files: %w", replayErr,
		)
	}
	tip, err := db.GetTip(nil)
	if err != nil {
		return SyncResult{}, fmt.Errorf("reading replayed ledger tip: %w", err)
	}
	// The slot alone does not identify the block. The replay reads the
	// immutable files again, and only the certified tip hash ties the chain
	// it built, block by block, to the certified one.
	if tip.Point.Slot != certifiedTip.Slot ||
		!bytes.Equal(tip.Point.Hash, certifiedTip.Hash) {
		return SyncResult{}, fmt.Errorf(
			"replayed ledger tip is slot %d hash %x, not the certified "+
				"ImmutableDB tip slot %d hash %x",
			tip.Point.Slot, tip.Point.Hash,
			certifiedTip.Slot, certifiedTip.Hash,
		)
	}
	if err := completeReplayProgress(db); err != nil {
		return SyncResult{}, err
	}
	if result.Snapshot != nil {
		if markerErr := setImmutableImportMarker(
			db, result.Snapshot.Beacon.ImmutableFileNumber,
		); markerErr != nil {
			logger.Warn(
				"failed to record Mithril immutable-import marker",
				"component", "mithril",
				"error", markerErr,
			)
		}
	}
	cfg.emit(SyncProgress{Phase: PhaseComplete, Active: true})
	if cfg.CleanupAfterLoad {
		if serr := syncBlobBeforeCleanup(db); serr != nil {
			return SyncResult{}, serr
		}
		result.Cleanup(logger)
	}
	logger.Info(
		"Mithril bootstrap complete; ledger rebuilt by replay",
		"component", "mithril",
		"ledger_slot", tip.Point.Slot,
	)
	return SyncResult{
		Snapshot:   result.Snapshot,
		LedgerSlot: tip.Point.Slot,
	}, nil
}

func openDatabase(
	ctx context.Context,
	cfg SyncConfig,
	logger *slog.Logger,
	maxConnections int,
) (*internalplugins.DatabaseRuntime, error) {
	genesisStakingEmpty, err := internalplugins.ResolveGenesisStakingEmpty(
		cfg.CardanoNodeConfig, cfg.CardanoConfigPath, cfg.Network, 0,
	)
	if err != nil {
		return nil, fmt.Errorf("loading cardano node config: %w", err)
	}
	immutableCfg, err := cfg.immutableConfig()
	if err != nil {
		return nil, err
	}
	storagePlugins := cfg.StoragePlugins
	if storagePlugins.Blob.Provider == "" {
		storagePlugins.Blob.Provider = "badger"
	}
	if storagePlugins.Metadata.Provider == "" {
		storagePlugins.Metadata.Provider = "sqlite"
	}
	return internalplugins.OpenDatabase(
		ctx,
		&database.Config{
			DataDir: cfg.DataDir, Logger: logger,
			StorageMode: datatypes.StorageModeCore, Network: cfg.Network,
			IndexerLayout: cfg.IndexerLayout,
			AlonzoLovelacePerUtxoWord: cardano.AlonzoLovelacePerUtxoWord(
				cfg.CardanoNodeConfig, cfg.CardanoConfigPath, cfg.Network,
			),
			Immutable: immutableCfg,
		},
		internalplugins.StorageSelections{
			Blob:      storagePlugins.Blob,
			Immutable: storagePlugins.Immutable,
			Metadata:  storagePlugins.Metadata,
			IndexerDB: cfg.IndexerLayout == "split" || cfg.ServerCoreNamespace,
		},
		internalplugins.StorageDependencies{
			GenesisStakingEmpty: genesisStakingEmpty,
			DataDir:             cfg.DataDir, RunMode: cfg.RunMode,
			StorageMode: datatypes.StorageModeCore, MaxConnections: maxConnections,
			Logger: logger, TracingEnabled: cfg.Tracing,
		},
	)
}

// parseOptionalDuration parses an optional duration string.
// Returns (0, nil) when value is empty.
func parseOptionalDuration(
	name string,
	value string,
) (time.Duration, error) {
	if value == "" {
		return 0, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", name, value, err)
	}
	return duration, nil
}

// syncBlobBeforeCleanup flushes the blob store before the extracted immutable
// tree is deleted. Blob-only batch commits are not fsynced, and a rerun that
// finds nothing left to copy never reaches the copy loop's own flush, so the
// tree must not be removed until the blocks it holds are durable.
func syncBlobBeforeCleanup(db *database.Database) error {
	store := db.Blob()
	if store == nil {
		return fmt.Errorf(
			"syncing blob store before cleanup: %w",
			datatypes.ErrBlobStoreUnavailable,
		)
	}
	if err := store.Sync(); err != nil {
		return fmt.Errorf("syncing blob store before cleanup: %w", err)
	}
	return nil
}
