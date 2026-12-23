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

package dingo

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/leios"
	hostplugin "github.com/blinklabs-io/dingo/plugin"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// errOuroborosNotStarted is returned by ledger callbacks that run before the
// node has created its Ouroboros networking. The ledger starts, and replays
// any stored blocks it has not applied, ahead of that, so these callbacks must
// report "unavailable" for the ledger's normal retry path to handle.
var errOuroborosNotStarted = errors.New("ouroboros networking is not started")

func (n *Node) chainsyncSyncTarget(
	update chainselection.PeerTipUpdateEvent,
) (ochainsync.Tip, bool) {
	if n.chainSelector == nil {
		return update.ObservedTip, update.ObservedTip.Point.Slot != 0 ||
			update.ObservedTip.BlockNumber != 0
	}
	return n.chainSelector.SyncTargetForPeerTipUpdate(update)
}

// ledgerStateConfig builds the ledger.LedgerStateConfig for this node.
//
// This is the single construction site for that config. Run() uses it at
// startup and reinitializeCoreStorage uses it when a live Restore or
// Truncate rebuilds the ledger, so a field added here reaches both paths.
// The two were previously written out separately, and every divergence
// silently disabled operator-configured behavior until the process
// restarted: the CIP-23/CIP-50/CIP-0163 reward flags, then the block
// pipeline flags, then GenesisSelectionStateFunc, which left
// a restored or truncated node resolving deep forks by Praos length alone
// with Ouroboros Genesis density selection switched off. Building the
// config once makes that class of drift structurally impossible rather
// than something each new field has to remember.
//
// Callers must assign n.chainManager and n.db before calling: those two
// fields are read here, not resolved lazily.
//
// Every callback is a closure over n rather than a method value, because
// n.ouroboros, n.chainsyncState, n.connManager, n.ledgerState and
// n.chainSelector are all replaced by a live rebuild -- a method value
// would pin the rebuilt ledger to the outgoing instance.
func (n *Node) ledgerStateConfig() ledger.LedgerStateConfig {
	cfg := n.ledgerStateConfigBase()
	// Assigned only when open: a nil *utxoset.Set in the interface field
	// would read as configured, where NewLedgerState refuses a nil one.
	if n.utxoSet != nil {
		cfg.UtxoSet = n.utxoSet
	}
	return cfg
}

func (n *Node) ledgerStateConfigBase() ledger.LedgerStateConfig {
	healthGeneration := n.health.currentGeneration()
	return ledger.LedgerStateConfig{
		Consensus:      n.selectedConsensusProvider(),
		CIP0203Enabled: n.config.cip0203Enabled,
		ConsensusStateRestoredFunc: func() {
			if ref := n.leaderSchedulerRef.Load(); ref != nil &&
				ref.scheduler != nil {
				ref.scheduler.ConsensusStateRestored()
			}
		},
		ChainManager:      n.chainManager,
		Database:          n.db,
		EventBus:          n.eventBus,
		Logger:            n.config.logger,
		CardanoNodeConfig: n.config.cardanoNodeConfig,
		Network:           n.config.network,
		DijkstraBlsProofDomain: cardano.DijkstraPoolBlsProofDomain(
			n.config.cardanoNodeConfig,
			n.config.network,
			n.config.networkMagic,
		),
		DijkstraBlsKeyEncoding: cardano.DijkstraPoolBlsKeyEncoding(
			n.config.cardanoNodeConfig,
			n.config.network,
			n.config.networkMagic,
		),
		DijkstraHeaderHashEncoding: cardano.DijkstraBlockHeaderHashEncoding(
			n.config.cardanoNodeConfig,
			n.config.network,
			n.config.networkMagic,
		),
		PromRegistry:       n.config.promRegistry,
		ValidateHistorical: n.config.validateHistorical,
		// The configured capacity, which a quorum-gated Leios mempool can
		// grow to.
		MempoolCapacity: pluginInt64(
			n.config.pluginSelections[hostplugin.CapabilityMempool].Config["capacity"],
		),
		EnableDijkstra:  n.config.experimentalDijkstraEnabled(),
		LeiosStorage:    n.config.leiosRuntimeEnabled(),
		StartInDijkstra: n.config.startEra.IsDijkstra(),
		// Parallel block-decode pipeline for the chainsync replay loop
		// (phase 1 of the pipeline). Not consensus-affecting; off by default.
		BlockPipelineEnabled: n.config.blockPipelineEnabled,
		// Parallel VRF/KES validate stage for the same pipeline (phase 3).
		// Off by default; requires BlockPipelineEnabled.
		BlockPipelineValidateEnabled: n.config.blockPipelineValidateEnabled,
		// Prefetch the next block's input UTxOs while the current block
		// applies. Not consensus-affecting; on by default.
		LedgerPrefetchAheadEnabled: n.config.ledgerPrefetchAheadEnabled,
		// Verify validated blocks' witness signatures ahead of the apply
		// loop. Not consensus-affecting; on by default.
		LedgerValidateAheadEnabled: n.config.ledgerValidateAheadEnabled,
		// Start blockfetch at one range of queued headers while far from
		// the peer tip. Not consensus-affecting; off by default.
		BlockfetchLowWatermarkEnabled: n.config.blockfetchLowWatermarkEnabled,
		// Supplies fetched Leios endorser-block transactions so the ledger
		// can apply them when their referencing Dijkstra ranking block is
		// processed (completing the UTxO set for endorser-resident outputs).
		// Closure, not a method value: at startup n.ouroboros does not
		// exist yet, and a live rebuild replaces it, so this resolves it
		// when the callback fires. Same for EndorserBlockFetcher and
		// BlockfetchRequestRangeFunc below.
		EndorserBlockProvider: func(
			ebHash []byte,
			ebSlot uint64,
		) ([]cbor.RawMessage, bool) {
			o := n.ouroboros()
			if o == nil {
				return nil, false
			}
			return o.EndorserBlockTxsByHash(ebHash, ebSlot)
		},
		EndorserBlockDataProvider: func(
			ebHash []byte,
			ebSlot uint64,
		) ([]byte, []cbor.RawMessage, bool) {
			o := n.ouroboros()
			if o == nil {
				return nil, nil, false
			}
			return o.EndorserBlockDataByHash(ebHash, ebSlot)
		},
		EndorserBlockValidation: func(
			ebHash []byte,
			ebSlot uint64,
			basis []byte,
		) ledger.EndorserBlockValidationStatus {
			o := n.ouroboros()
			if o == nil {
				return ledger.EndorserBlockValidationUnknown
			}
			return o.EndorserBlockValidation(ebHash, ebSlot, basis)
		},
		// Actively fetches a referenced endorser block by point and caches
		// it. Used during historical catch-up: the prototype relay serves
		// any endorser block by point on demand, so a from-scratch sync can
		// backfill older ranking blocks' endorser-resident outputs and build
		// a complete UTxO set instead of trusting the chain.
		EndorserBlockFetcher: func(
			ctx context.Context,
			ebSlot uint64,
			ebHash []byte,
		) error {
			o := n.ouroboros()
			if o == nil {
				return fmt.Errorf(
					"%w: %w",
					ledger.ErrEndorserBlockFetchNoPeer,
					errOuroborosNotStarted,
				)
			}
			return o.FetchEndorserBlockByPoint(
				ctx,
				ebSlot,
				ebHash,
			)
		},
		ValidateLeiosAnnouncement: func(
			ctx context.Context,
			header lcommon.BlockHeader,
		) error {
			o := n.ouroboros()
			if o == nil {
				return errOuroborosNotStarted
			}
			return o.ValidateLeiosEndorserBlockForHeader(
				ctx,
				header,
				ledger.LeiosEndorserBlockBasisHash(header),
			)
		},
		ValidateAvailableLeiosAnnouncement: func(
			ctx context.Context,
			header lcommon.BlockHeader,
		) error {
			o := n.ouroboros()
			if o == nil {
				return errOuroborosNotStarted
			}
			return o.ValidateAvailableLeiosEndorserBlockForHeader(
				ctx,
				header,
				ledger.LeiosEndorserBlockBasisHash(header),
			)
		},
		LeiosAnnouncementAtTip: func(lcommon.BlockHeader) {
			if o := n.ouroboros(); o != nil {
				o.RetryLeiosEndorserBlockValidations()
			}
		},
		// Wait, at the tip, for a ranking block's referenced endorser block
		// to arrive before applying it. Sourced from the pipeline timing
		// (CIP-0164-tracking, override-able via WithLeiosPipelineTiming)
		// rather than a hardcoded duration. We use CertifyByDeadlineSlots,
		// not DiffuseWindowSlots: by the time a ranking block references an
		// EB, that EB has already been certified, and measurement shows the
		// prototype relay's tx-offer delay (~3s) plus the fetch (~3s, incl.
		// the still-diffusing tail) exceeds the diffusion window — so the
		// certify deadline is the bound that matches when the EB is actually
		// available to fetch.
		EndorserBlockWaitSlots: n.leiosPipelineTiming().CertifyByDeadlineSlots,
		ValidateLeiosCertificate: func(
			epoch uint64,
			announcingBlockHash []byte,
			signers []byte,
			aggregatedSignature []byte,
		) error {
			voteManager := n.leiosCertificateVerifier.Load()
			if voteManager == nil {
				return errors.New("leios vote manager is unavailable")
			}
			messages := leios.PrototypeCertificateMessages(
				lcommon.Blake2b256(announcingBlockHash),
			)
			err := voteManager.ValidateDijkstraCertificate(
				epoch,
				signers,
				aggregatedSignature,
				messages...,
			)
			if errors.Is(err, leios.ErrInvalidCertificate) {
				return fmt.Errorf(
					"%w: %w",
					ledger.ErrLeiosInvalidCertificate,
					err,
				)
			}
			return err
		},
		// GetStakePoolState is answered only on the Leios prototype network,
		// identified strictly.
		StakePoolStateQuery: n.config.musashiPrototypeIdentity(),
		// GetLeiosCommittee is answered only on the Leios prototype network
		// and only while a vote manager is running.
		LeiosCommittee: n.leiosCommitteeQuery(),
		// The Leios prototype's Dijkstra era runs Praos2, whose chain-dependent
		// state has a ninth field. Gated on the strict prototype identity,
		// never on the era or a run mode alone: a released node runs Dijkstra
		// on plain Praos.
		Praos2ChainDepState: n.config.musashiPrototypeIdentity(),
		// CIP-23 minimum pool margin (minimum variable fee). Operator-set,
		// off by default (0), effective only in Dijkstra and later.
		MinPoolMargin: n.config.minPoolMargin,
		// CIP-50 pledge-leverage reward cap. Operator-set (not derived from
		// the network) and off by default; enable only where every node
		// also enables it.
		PledgeLeverageEnabled: n.config.pledgeLeverageEnabled,
		PledgeLeverage:        n.config.pledgeLeverage,
		// CIP-0163 full-pot reward distribution. Operator-set (not derived
		// from the network) and off by default; enable only where every node
		// also enables it.
		FullPotRewardsEnabled: n.config.fullPotRewardsEnabled,
		// CIP-0163 reward-account inactivity expiry (operator-set)
		DelegatorInactivityEnabled: n.config.delegatorInactivityEnabled,
		DelegatorInactivity:        n.config.delegatorInactivity,
		BlockfetchRequestRangeFunc: func(
			connId ouroboros.ConnectionId,
			start ocommon.Point,
			end ocommon.Point,
		) (uint64, error) {
			if override := n.blockfetchRangeOverride.Load(); override != nil {
				return (*override)(connId, start, end)
			}
			o := n.ouroboros()
			if o == nil {
				return 0, errOuroborosNotStarted
			}
			return o.BlockfetchClientRequestRange(connId, start, end)
		},
		RejectBlockDecodeCacheFunc: func(blockType uint, raw []byte) {
			if o := n.ouroboros(); o != nil {
				o.InvalidateBlockDecodeCache(blockType, raw)
			}
		},
		SelectBlockfetchPeerFunc: func(
			origin ouroboros.ConnectionId,
			rangeEnd ocommon.Point,
		) ouroboros.ConnectionId {
			selected := origin
			n.withLiveChainsyncState(func(state *chainsync.State) {
				selected = state.SelectBlockfetchPeer(origin, rangeEnd)
			})
			return selected
		},
		SelectBlockfetchRetryPeerFunc: func(
			excluded []ouroboros.ConnectionId,
			rangeEnd ocommon.Point,
			timeoutPenalty time.Duration,
		) (ouroboros.ConnectionId, bool, bool) {
			var selected ouroboros.ConnectionId
			found := false
			available := n.withLiveChainsyncState(func(state *chainsync.State) {
				if timeoutPenalty > 0 && len(excluded) > 0 {
					state.RecordBlockfetchLatency(excluded[0], timeoutPenalty)
				}
				selected, found = state.SelectBlockfetchRetryPeer(
					excluded,
					rangeEnd,
				)
			})
			return selected, found, available
		},
		MarkBlockfetchPeersFailedFunc: func(
			connIds []ouroboros.ConnectionId,
		) bool {
			return n.withLiveChainsyncState(func(state *chainsync.State) {
				for _, connId := range connIds {
					state.MarkClientFailed(connId)
				}
			})
		},
		RecordBlockfetchLatencyFunc: func(
			connId ouroboros.ConnectionId,
			latency time.Duration,
		) {
			n.withLiveChainsyncState(func(state *chainsync.State) {
				state.RecordBlockfetchLatency(
					connId,
					latency,
				)
			})
		},
		RecordBlockfetchThroughputFunc: func(
			connId ouroboros.ConnectionId,
			bytes uint64,
			elapsed time.Duration,
		) {
			n.withLiveChainsyncState(func(state *chainsync.State) {
				state.RecordBlockfetchThroughput(connId, bytes, elapsed)
			})
		},
		DatabaseWorkerPoolConfig: n.config.DatabaseWorkerPoolConfig,
		GetActiveConnectionFunc: func() *ouroboros.ConnectionId {
			// Return the current best peer for rollback filtering and
			// blockfetch fallback. Headers can arrive from any eligible
			// peer, but rollbacks and retry selection still need a
			// current best connection.
			var active *ouroboros.ConnectionId
			n.withLiveChainsyncState(func(state *chainsync.State) {
				active = state.GetClientConnId()
			})
			return active
		},
		GetPeerObservedTipFunc: func(
			connId ouroboros.ConnectionId,
		) (ochainsync.Tip, bool) {
			if n.chainSelector == nil {
				return ochainsync.Tip{}, false
			}
			peerTip := n.chainSelector.GetPeerTip(connId)
			if peerTip == nil {
				return ochainsync.Tip{}, false
			}
			return peerTip.SelectionTip(), true
		},
		GetPeerSyncTargetFunc: func(
			connId ouroboros.ConnectionId,
		) (ochainsync.Tip, bool) {
			if n.chainSelector == nil {
				return ochainsync.Tip{}, false
			}
			return n.chainSelector.GetPeerSyncTarget(connId)
		},
		ConnectionLiveFunc: func(connId ouroboros.ConnectionId) bool {
			return n.connManager != nil &&
				n.connManager.GetConnectionById(connId) != nil
		},
		NetworkIngestHoldTracker: n.networkIngestHold(),
		ConnectionSwitchFunc: func() {
			// Retain older seen-header history so a switched peer
			// can replay only the post-tip segment from the local
			// intersect point without re-delivering older headers.
			n.withLiveChainsyncState(func(state *chainsync.State) {
				if n.ledgerState == nil {
					return
				}
				state.ClearSeenHeadersFrom(
					n.ledgerState.Tip().Point.Slot,
				)
			})
		},
		ClearSeenHeadersFromFunc: func(fromSlot uint64) {
			n.withLiveChainsyncState(func(state *chainsync.State) {
				state.ClearSeenHeadersFrom(fromSlot)
			})
		},
		PeerHeaderLookupFunc: func(
			connId ouroboros.ConnectionId,
			hash []byte,
		) (ledger.ChainsyncEvent, []byte, bool) {
			var (
				h        chainsync.ObservedHeader
				prevHash []byte
				ok       bool
			)
			n.withLiveChainsyncState(func(state *chainsync.State) {
				h, prevHash, ok = state.LookupObservedHeader(connId, hash)
			})
			if !ok {
				return ledger.ChainsyncEvent{}, nil, false
			}
			return ledger.ChainsyncEvent{
				ConnectionId: h.ConnectionId,
				HeaderCryptoVerificationGeneration: h.
					HeaderCryptoVerificationGeneration,
				BlockHeader: h.BlockHeader,
				ArrivalTime: h.ArrivalTime,
				Point:       h.Point,
				Tip:         h.Tip,
				BlockNumber: h.BlockNumber,
				Type:        h.Type,
				Rollback:    h.Rollback,
			}, prevHash, true
		},
		GenesisSelectionStateFunc: func() (bool, uint64) {
			if n.chainSelector == nil {
				return false, 0
			}
			return n.chainSelector.GenesisSelectionState()
		},
		// Feeds the node's readiness probe (internal/health) the same
		// wall-clock-to-tip gap the dingo_tip_gap_slots gauge carries, so
		// /readyz needs neither the Prometheus listener nor a live
		// n.ledgerState pointer. A closure over n, not a method value on
		// n.ledgerState, so a live rebuild keeps reporting.
		ReportTipGapFunc: func(gapSlots uint64) {
			n.health.recordTipGap(healthGeneration, gapSlots)
		},
		ReportSlotClockAliveFunc: func() {
			n.health.recordSlotClockAlive(healthGeneration)
		},
		FatalErrorFunc: func(err error) {
			n.config.logger.Error(
				"fatal ledger error, initiating shutdown",
				"error", err,
			)
			n.cancelForFatal(err)
		},
	}
}

// networkIngestHold returns the node's ingest hold, created on first use. It
// outlives every ledger and chainsync state a live restore rebuilds.
func (n *Node) networkIngestHold() *chainsync.IngestHold {
	n.ingestHoldOnce.Do(func() {
		n.ingestHold = &chainsync.IngestHold{}
	})
	return n.ingestHold
}

// publishChainsyncState installs state as the node's chainsync state and
// attaches the ingest hold to it. A nil state is the gap while a live
// restore rebuilds it.
func (n *Node) publishChainsyncState(state *chainsync.State) {
	n.chainsyncState = state
	n.selectorChainsyncState.Store(state)
	n.networkIngestHold().Attach(state)
}

// leiosCommitteeQueryError marks a committee that cannot be built because its
// stake snapshot has no pools as ledger.ErrLeiosCommitteeNotYetAvailable, the
// one failure the query answers by leaving the next committee out. Any other
// error is returned unchanged and fails the query.
func leiosCommitteeQueryError(err error) error {
	if errors.Is(err, leios.ErrEmptyStakeDistribution) ||
		errors.Is(err, leios.ErrZeroTotalActiveStake) {
		return fmt.Errorf(
			"%w: %w",
			ledger.ErrLeiosCommitteeNotYetAvailable,
			err,
		)
	}
	return err
}

// leiosCommitteeQuery returns the LedgerStateConfig.LeiosCommittee callback,
// or nil off the Leios prototype network, where the query is unsupported.
func (n *Node) leiosCommitteeQuery() func(
	uint64,
) ([]olocalstatequery.LeiosCommitteeSeat, error) {
	if !n.config.musashiPrototypeIdentity() {
		return nil
	}
	return func(epoch uint64) ([]olocalstatequery.LeiosCommitteeSeat, error) {
		voteManager := n.leiosCertificateVerifier.Load()
		if voteManager == nil {
			return nil, errors.New("leios vote manager is unavailable")
		}
		seats, err := voteManager.CommitteeSeatsForEpoch(epoch)
		if err != nil {
			return nil, leiosCommitteeQueryError(err)
		}
		return leiosCommitteeReplySeats(seats), nil
	}
}

// leiosCommitteeReplySeats maps the manager's seats to the query reply. A seat
// with no resolved key keeps a nil VKey, which encodes as StrictMaybe Nothing;
// an empty byte string would be rejected as a key of the wrong size.
func leiosCommitteeReplySeats(
	seats []leios.CommitteeSeat,
) []olocalstatequery.LeiosCommitteeSeat {
	// Never nil, so a committee with no seats is not read as absent.
	out := make([]olocalstatequery.LeiosCommitteeSeat, 0, len(seats))
	for _, seat := range seats {
		var vkey []byte
		if len(seat.PublicKey) > 0 {
			vkey = seat.PublicKey
		}
		out = append(out, olocalstatequery.LeiosCommitteeSeat{
			Weight: seat.Weight,
			VKey:   vkey,
			PoolId: seat.PoolKeyHash,
		})
	}
	return out
}
