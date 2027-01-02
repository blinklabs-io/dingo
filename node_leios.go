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
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/ledger/governance"
	"github.com/blinklabs-io/dingo/ledger/leios"
	ouroborosPkg "github.com/blinklabs-io/dingo/ouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

func validateLeiosPersistenceRetention(
	retention, securityParam uint64,
	activeSlotCoeff *big.Rat,
) error {
	if retention == 0 {
		return nil
	}
	minimum := chainselection.GenesisWindowSlotsForParams(
		securityParam,
		activeSlotCoeff,
	)
	if minimum == 0 {
		return errors.New(
			"leios persistence retention requires known stability parameters",
		)
	}
	if retention < minimum {
		return fmt.Errorf(
			"leios persistence retention %d slots is below the stability window of %d slots",
			retention,
			minimum,
		)
	}
	return nil
}

// leiosStakeDistributionAdapter adapts ledger.LedgerState to
// leios.StakeDistributionProvider, reusing the same txn-scoped ledger
// view as Praos leader election so the Leios committee derives from the
// identical stake snapshot rotation.
type leiosStakeDistributionAdapter struct {
	inner stakeDistributionAdapter
}

func (a *leiosStakeDistributionAdapter) GetStakeDistribution(
	epoch uint64,
) (map[string]uint64, uint64, error) {
	dist, err := a.inner.getStakeDistribution(epoch)
	if err != nil {
		return nil, 0, err
	}
	if dist == nil {
		return nil, 0, nil
	}
	return dist.PoolStakes, dist.TotalStake, nil
}

// leiosKeyProviderAdapter adapts ledger.LedgerState to leios.LeiosKeyProvider,
// resolving registered Leios keys for exactly the pools the caller names
// (the same set VoteManager already fetched a stake distribution for). It
// returns raw (unverified) keys -- VoteManager itself checks proof of
// possession before trusting one. Keys come from the same historical Mark
// snapshot as the committee stake.
type leiosKeyProviderAdapter struct {
	ledgerState *ledger.LedgerState
}

func (a *leiosKeyProviderAdapter) GetLeiosKeys(
	snapshotEpoch uint64,
	poolKeyHashesHex []string,
) (_ map[string]*lcommon.LeiosKey, err error) {
	if a.ledgerState == nil {
		return nil, errors.New("ledger state unavailable")
	}
	if len(poolKeyHashesHex) == 0 {
		return map[string]*lcommon.LeiosKey{}, nil
	}
	poolKeyHashes := make([]lcommon.PoolKeyHash, 0, len(poolKeyHashesHex))
	for _, poolHashHex := range poolKeyHashesHex {
		raw, decodeErr := hex.DecodeString(poolHashHex)
		if decodeErr != nil || len(raw) != len(lcommon.PoolKeyHash{}) {
			continue
		}
		poolKeyHashes = append(poolKeyHashes, lcommon.PoolKeyHash(raw))
	}
	db := a.ledgerState.Database()
	if db == nil {
		return nil, errors.New("database unavailable")
	}
	txn := db.MetadataTxn(context.Background(), false)
	if txn == nil {
		return nil, errors.New("metadata transaction unavailable")
	}
	defer func() {
		if rollbackErr := txn.Rollback(); rollbackErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf(
					"release leios key transaction: %w",
					rollbackErr,
				),
			)
		}
	}()
	return a.ledgerState.NewView(dbadapter.Txn(txn)).GetLeiosKeys(
		snapshotEpoch,
		poolKeyHashes,
	)
}

// leiosCommitteeParamsAdapter adapts the Dijkstra parameters in LedgerState's
// metadata store to leios.CommitteeParamsProvider. The committee size is read
// at the snapshot epoch and the quorum threshold at the certificate epoch.
type leiosCommitteeParamsAdapter struct {
	ledgerState *ledger.LedgerState
}

func (a *leiosCommitteeParamsAdapter) LeiosCommitteeSize(
	snapshotEpoch uint64,
) (uint16, error) {
	pparams, err := a.dijkstraPParams(snapshotEpoch)
	if err != nil {
		return 0, err
	}
	return leiosCommitteeSizeFromPParams(pparams)
}

func (a *leiosCommitteeParamsAdapter) LeiosQuorumThreshold(
	epoch uint64,
) (*big.Rat, error) {
	pparams, err := a.dijkstraPParams(epoch)
	if err != nil {
		return nil, err
	}
	return leiosQuorumThresholdFromPParams(pparams)
}

func (a *leiosCommitteeParamsAdapter) LeiosVotingParameters(
	epoch uint64,
) (time.Duration, time.Duration, error) {
	pparams, err := a.dijkstraPParams(epoch)
	if err != nil {
		return 0, 0, err
	}
	return leiosVotingPeriodsFromPParams(epoch, pparams)
}

func (a *leiosCommitteeParamsAdapter) dijkstraPParams(
	epoch uint64,
) (_ *gdijkstra.DijkstraProtocolParameters, err error) {
	if a.ledgerState == nil {
		return nil, errors.New("ledger state unavailable")
	}
	db := a.ledgerState.Database()
	if db == nil {
		return nil, errors.New("database unavailable")
	}
	txn := db.MetadataTxn(context.Background(), false)
	if txn == nil {
		return nil, errors.New("metadata transaction unavailable")
	}
	defer func() {
		if rollbackErr := txn.Rollback(); rollbackErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf(
					"release leios parameter transaction: %w",
					rollbackErr,
				),
			)
		}
	}()
	return leiosDijkstraPParamsForEpoch(
		a.ledgerState.LedgerDB(),
		a.ledgerState.CardanoNodeConfig(),
		epoch,
		dbadapter.Txn(txn),
	)
}

// leiosVotingPeriodsFromPParams returns the CIP-164 header and vote periods,
// L_hdr and L_vote, from the announcement and vote period lengths, both in
// milliseconds. Local voting opens three header periods after the announcing
// slot begins, the wait that lets a competing header for the slot appear, and
// closes one vote period later.
func leiosVotingPeriodsFromPParams(
	epoch uint64,
	pparams *gdijkstra.DijkstraProtocolParameters,
) (time.Duration, time.Duration, error) {
	if pparams == nil {
		return 0, 0, fmt.Errorf(
			"leios voting parameters for epoch %d are unavailable",
			epoch,
		)
	}
	headerPeriod := time.Duration(
		pparams.LeiosAnnouncementPeriodLength,
	) * time.Millisecond
	votePeriod := time.Duration(
		pparams.LeiosVotePeriodLength,
	) * time.Millisecond
	if headerPeriod <= 0 || votePeriod <= 0 {
		return 0, 0, fmt.Errorf(
			"invalid Leios voting periods for epoch %d: header %s, vote %s",
			epoch,
			headerPeriod,
			votePeriod,
		)
	}
	return headerPeriod, votePeriod, nil
}

// leiosDijkstraPParamsForEpoch returns the Dijkstra parameters in force in
// epoch, completed from nodeCfg's Dijkstra genesis as every other reader of a
// stored row does.
func leiosDijkstraPParamsForEpoch(
	db ledgerdb.LedgerDB,
	nodeCfg *cardano.CardanoNodeConfig,
	epoch uint64,
	txn ledgerdb.Txn,
) (*gdijkstra.DijkstraProtocolParameters, error) {
	decode := func(raw []byte) (lcommon.ProtocolParameters, error) {
		var decoded gdijkstra.DijkstraProtocolParameters
		if err := decoded.UnmarshalCBOR(raw); err != nil {
			return nil, err
		}
		return &decoded, nil
	}
	rowEpoch := epoch
	pparams, err := db.GetPParams(
		epoch,
		uint(gdijkstra.EraIdDijkstra),
		decode,
		txn,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"load Dijkstra parameters for Leios epoch %d: %w",
			epoch,
			err,
		)
	}
	if pparams == nil {
		// At the Dijkstra transition, a preceding Mark snapshot can predate
		// the first Dijkstra row. Use the era's initial parameter set.
		rows, listErr := db.ListPParamsForEra(
			uint(gdijkstra.EraIdDijkstra),
			txn,
		)
		if listErr != nil {
			return nil, fmt.Errorf(
				"list Dijkstra parameters for Leios epoch %d: %w",
				epoch,
				listErr,
			)
		}
		if len(rows) == 0 {
			return nil, fmt.Errorf(
				"leios epoch %d has no Dijkstra parameter rows",
				epoch,
			)
		}
		decoded, decodeErr := decode(rows[0].Cbor)
		if decodeErr != nil {
			return nil, fmt.Errorf(
				"decode initial Dijkstra parameters for Leios epoch %d: %w",
				epoch,
				decodeErr,
			)
		}
		pparams = decoded
		rowEpoch = rows[0].Epoch
	}
	pparams, err = governance.RehydratePersistedPParams(
		context.Background(), db, txn, nodeCfg, rowEpoch, pparams,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"restore Dijkstra parameters for Leios epoch %d: %w",
			epoch,
			err,
		)
	}
	dijkstraPParams, ok := pparams.(*gdijkstra.DijkstraProtocolParameters)
	if !ok || dijkstraPParams == nil {
		return nil, fmt.Errorf(
			"leios epoch %d has no Dijkstra protocol parameters",
			epoch,
		)
	}
	return dijkstraPParams, nil
}

// leiosCommitteeSizeFromPParams extracts the Dijkstra committee size, which
// must be present in the historical parameters captured for the committee's
// mark snapshot.
func leiosCommitteeSizeFromPParams(
	dijkstraPParams *gdijkstra.DijkstraProtocolParameters,
) (uint16, error) {
	if dijkstraPParams == nil {
		return 0, errors.New("nil Dijkstra protocol parameters")
	}
	if dijkstraPParams.LeiosCommitteeSize == 0 {
		return 0, errors.New("leios committee size is zero")
	}
	return dijkstraPParams.LeiosCommitteeSize, nil
}

// leiosQuorumThresholdFromPParams extracts the Dijkstra quorum stake
// threshold from the parameters in force in the epoch it is applied to.
func leiosQuorumThresholdFromPParams(
	dijkstraPParams *gdijkstra.DijkstraProtocolParameters,
) (*big.Rat, error) {
	if dijkstraPParams == nil {
		return nil, errors.New("nil Dijkstra protocol parameters")
	}
	if dijkstraPParams.LeiosQuorumStakeThreshold == nil ||
		dijkstraPParams.LeiosQuorumStakeThreshold.Rat == nil {
		return nil, errors.New("leios quorum stake threshold is missing")
	}
	tau := dijkstraPParams.LeiosQuorumStakeThreshold.Rat
	if tau.Sign() < 0 || tau.Cmp(big.NewRat(1, 1)) > 0 {
		return nil, leios.ErrInvalidQuorumStakeThreshold
	}
	return new(big.Rat).Set(tau), nil
}

// initLeiosVoteManager builds and starts the Leios vote manager and wires
// it into the ouroboros component's protocol handlers. The ledger key provider
// is authoritative; production composition does not install a static registry.
func (n *Node) initLeiosVoteManager(ctx context.Context) error {
	stakeAdapter := &leiosStakeDistributionAdapter{
		inner: stakeDistributionAdapter{
			ledgerState: n.ledgerState,
		},
	}
	paramsAdapter := &leiosCommitteeParamsAdapter{
		ledgerState: n.ledgerState,
	}
	signingState, err := n.newLeiosSigningState(ctx)
	if err != nil {
		return fmt.Errorf("configure leios signing state: %w", err)
	}
	mgr, err := leios.NewVoteManager(leios.VoteManagerConfig{
		LocalVoteSafety: signingState,
		Logger:          n.config.logger,
		EventBus:        n.eventBus,
		StakeProvider:   stakeAdapter,
		KeyProvider: &leiosKeyProviderAdapter{
			ledgerState: n.ledgerState,
		},
		KeyProofDomain: cardano.DijkstraPoolBlsProofDomain(
			n.config.cardanoNodeConfig,
			n.config.network,
			n.config.networkMagic,
		),
		EpochProvider: &epochInfoAdapter{
			ledgerState: n.ledgerState,
		},
		ParamsProvider:       paramsAdapter,
		VotingParamsProvider: paramsAdapter,
		// LedgerState satisfies leios.SlotProvider directly; the slot
		// window keeps fabricated far-past/future votes away from
		// committee computation and the stake snapshot queries behind
		// it.
		SlotProvider: n.ledgerState,
		// Relayed votes remain useful until the pipeline certification
		// deadline. Local voting uses the Dijkstra wall-clock periods above.
		CertifyByDeadlineSlots: n.leiosPipelineTiming().CertifyByDeadlineSlots,
		CertificationGap:       n.ledgerState.LeiosCertificationGap,
		PromRegistry:           n.config.promRegistry,
	})
	if err != nil {
		return fmt.Errorf("create leios vote manager: %w", err)
	}
	if err := mgr.Start(ctx); err != nil {
		return fmt.Errorf("start leios vote manager: %w", err)
	}
	n.leiosVoteManager = mgr
	n.leiosCertificateVerifier.Store(mgr)
	// Deliberately not wired into ouroboros here. Run initializes the Leios
	// managers before it constructs Ouroboros, so reaching for the instance
	// at this point dereferences a nil pointer. attachLeiosHandlers installs
	// them once an instance exists, on both the startup and live-restore
	// paths.
	// Captured (not discarded) so quiesceForLiveLifecycleOp can unsubscribe
	// this handler before a live database restore/truncate rebuilds
	// leiosVoteManager and calls initLeiosVoteManager again -- the
	// EventBus itself is retained across that cycle, so without this a
	// stale subscription from every earlier cycle stays permanently
	// active alongside the new one, and a single emitted vote gets
	// enqueued (and diffused to peers) once per accumulated subscription.
	n.leiosVoteEmittedSubId = n.subscribeRequiredEvent(
		leios.VoteEmittedEventType,
		func(evt event.Event) {
			data, ok := evt.Data.(leios.VoteEmittedEvent)
			if !ok {
				return
			}
			n.ouroboros().EnqueueLeiosPrototypeVote(
				data.Vote,
				data.RelayUntil,
			)
		},
	)
	// Received votes are re-diffused the same way locally emitted ones are.
	// Without this, a relay stores a peer's vote for its own tally but never
	// forwards it, so a block producer behind that relay never observes
	// quorum. Tracked and unsubscribed alongside leiosVoteEmittedSubId for
	// the same live-lifecycle-reinit reason.
	n.leiosVoteReceivedSubId = n.subscribeRequiredEvent(
		leios.VoteReceivedEventType,
		func(evt event.Event) {
			data, ok := evt.Data.(leios.VoteReceivedEvent)
			if !ok {
				return
			}
			n.ouroboros().EnqueueLeiosPrototypeVoteFromPeer(
				data.Vote,
				data.OriginConnKey,
				data.RelayUntil,
			)
		},
	)
	if n.config.leiosVoteSigningKeyFile != "" && !n.config.blockProducer {
		n.config.logger.Warn(
			"leios vote signing key configured without block producer mode; voting disabled",
			"component",
			"node",
		)
	}
	return nil
}

// leiosPipelineTiming keeps explicit overrides in slots and converts the
// one-second reference defaults to the configured Shelley slot duration.
func (n *Node) leiosPipelineTiming() leios.PipelineTiming {
	if n.config.leiosPipelineTiming != nil {
		return *n.config.leiosPipelineTiming
	}
	defaults := leios.DefaultPipelineTiming()
	if n.config.cardanoNodeConfig == nil {
		return defaults
	}
	genesis := n.config.cardanoNodeConfig.ShelleyGenesis()
	if genesis == nil || genesis.SlotLength.Rat == nil ||
		genesis.SlotLength.Sign() <= 0 {
		return defaults
	}
	timing := defaults
	for _, window := range []*uint64{
		&timing.ProduceWindowSlots,
		&timing.DiffuseWindowSlots,
		&timing.VoteWindowSlots,
		&timing.CertifyByDeadlineSlots,
		&timing.RbInclusionWindowSlots,
		&timing.InstanceTTLSlots,
	} {
		slots := new(big.Rat).Quo(
			new(big.Rat).SetUint64(*window),
			genesis.SlotLength.Rat,
		)
		var rounded, remainder big.Int
		rounded.QuoRem(slots.Num(), slots.Denom(), &remainder)
		if remainder.Sign() != 0 {
			rounded.Add(&rounded, big.NewInt(1))
		}
		if !rounded.IsUint64() {
			return defaults
		}
		*window = rounded.Uint64()
	}
	return timing
}

// initLeiosPipelineManager builds and starts the Leios pipeline manager and
// wires it into the ouroboros component so received endorser blocks are
// tracked through the pipeline. It reuses the same epoch and slot adapters
// as the vote manager.
func (n *Node) initLeiosPipelineManager(ctx context.Context) error {
	mgr, err := leios.NewPipelineManager(leios.PipelineManagerConfig{
		Logger:   n.config.logger,
		EventBus: n.eventBus,
		// LedgerState satisfies leios.SlotProvider directly via
		// CurrentOrTipSlot; pipeline window decisions are slot-driven.
		SlotProvider: n.ledgerState,
		EpochProvider: &epochInfoAdapter{
			ledgerState: n.ledgerState,
		},
		Timing:           n.leiosPipelineTiming(),
		CertificationGap: n.ledgerState.LeiosCertificationGap,
		PromRegistry:     n.config.promRegistry,
	})
	if err != nil {
		return fmt.Errorf("create leios pipeline manager: %w", err)
	}
	if err := mgr.Start(ctx); err != nil {
		return fmt.Errorf("start leios pipeline manager: %w", err)
	}
	n.leiosPipelineManager = mgr
	// See initLeiosVoteManager: attachLeiosHandlers does the wiring, once an
	// Ouroboros instance exists.
	return nil
}

// enableLeiosVoting enables vote emission for the block producer, using the
// operator-configured BLS signing keys. A file with one key binds it to the
// producer's pool and checks it against the pool's on-chain registration; a
// file with several keys votes for every committee seat they hold. A producer
// started without a key runs as a non-voting relay: upstream removed the
// insecure pool-derived key shortcut, so there is no fallback that lets a
// pool vote without a real registered key.
func (n *Node) enableLeiosVoting(creds *forging.PoolCredentials) error {
	if n.leiosVoteManager == nil {
		return nil
	}
	if creds == nil {
		return errors.New("nil pool credentials")
	}
	if n.config.leiosVoteSigningKeyFile == "" {
		// Info: every block producer reaches this, most on chains that have
		// not reached Dijkstra.
		n.config.logger.Info(
			"no leios vote signing key configured; running as a non-voting relay",
			"component",
			"node",
		)
		return nil
	}
	poolID := creds.GetPoolID()
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], poolID[:])
	keys, err := leios.LoadVoteSigningKeysFile(
		n.config.leiosVoteSigningKeyFile,
	)
	if err != nil {
		return fmt.Errorf("load leios vote signing key: %w", err)
	}
	switch len(keys) {
	case 0:
		n.config.logger.Warn(
			"leios vote signing key file holds no keys; running as a non-voting relay",
			"component",
			"node",
		)
		return nil
	case 1:
	default:
		// Several keys are matched to committee seats by registered key, so
		// none is tied to this producer's pool: a rotation pair spans the
		// epoch in which its registered key changes, and a bundle votes for
		// every seat it covers.
		if err := n.leiosVoteManager.ConfigureVotingKeys(keys); err != nil {
			return fmt.Errorf("configure leios vote signing keys: %w", err)
		}
		n.config.logger.Info(
			"leios voting keys configured",
			"component", "node",
			"pool_id", poolID.String(),
			"keys", len(keys),
		)
		return nil
	}
	key := keys[0]
	status, err := n.leiosVoteManager.ConfigureVoting(poolKeyHash, key)
	if err != nil {
		return fmt.Errorf("validate configured leios vote signing key: %w", err)
	}
	switch status {
	case leios.VotingConfigurationEnabled:
		n.config.logger.Info(
			"leios voting enabled",
			"component", "node",
			"pool_id", poolID.String(),
		)
	case leios.VotingConfigurationAwaitingKey:
		n.config.logger.Info(
			"leios voting deferred until the configured key is available in the on-chain snapshot",
			"component",
			"node",
			"pool_id",
			poolID.String(),
		)
	case leios.VotingConfigurationRetryPending:
		n.config.logger.Warn(
			"leios voting activation preparation failed; voting remains disabled until the next epoch-transition retry",
			"component",
			"node",
			"pool_id",
			poolID.String(),
		)
	case leios.VotingConfigurationSuperseded:
		n.config.logger.Info(
			"leios voting configuration was superseded by a newer configuration or retry",
			"component",
			"node",
			"pool_id",
			poolID.String(),
		)
	case leios.VotingConfigurationFailed:
		return errors.New(
			"leios voting configuration failed without an error",
		)
	default:
		return fmt.Errorf(
			"unexpected leios voting configuration status: %d",
			status,
		)
	}
	return nil
}

// attachLeiosHandlers installs the optional Leios prototype handlers onto an
// Ouroboros instance.
//
// They are not OuroborosConfig fields because their managers start on their
// own path, which runs before Ouroboros is constructed during startup and
// again before Ouroboros is replaced during a live restore. Both paths call
// this immediately after they have an instance, which is the only safe point:
// earlier there is nothing to wire, and later protocol traffic could already
// be arriving unhandled.
//
// A nil manager means Leios is disabled, and is skipped rather than an error.
func (n *Node) attachLeiosHandlers(o *ouroborosPkg.Ouroboros) error {
	if o == nil {
		return errors.New("cannot attach leios handlers: ouroboros is nil")
	}
	if n.leiosVoteManager != nil {
		if err := o.SetLeiosVotes(n.leiosVoteManager); err != nil {
			return fmt.Errorf("wire leios vote manager: %w", err)
		}
	}
	if n.leiosPipelineManager != nil {
		if err := o.SetLeiosPipeline(n.leiosPipelineManager); err != nil {
			return fmt.Errorf("wire leios pipeline manager: %w", err)
		}
	}
	return nil
}

// leiosAdaptiveEbConfig returns the adaptive-endorsement parameters of the
// node configuration and whether the section is enabled.
func (n *Node) leiosAdaptiveEbConfig() (leios.AdaptiveEbConfig, bool) {
	decrease, increase, minScale, enabled := n.config.cardanoNodeConfig.LeiosAdaptiveEndorsementsSettings()
	return leios.AdaptiveEbConfig{
		Decrease: decrease,
		Increase: increase,
		MinScale: minScale,
	}, enabled
}

// leiosAdaptiveCaughtUp reports whether the node follows the tip of the chain:
// the selector's Genesis state machine is caught up, the reference's CaughtUp
// state that the adaptive controller is gated on in every consensus mode. A
// node that syncs past old announcements has none of their votes.
func leiosAdaptiveCaughtUp(cs *chainselection.ChainSelector) bool {
	return cs != nil && cs.CaughtUp()
}

// initLeiosAdaptiveEndorsements starts the controller that scales the
// endorser blocks this node forges down after announcements miss their quorum
// and back up as they make it. It runs only where the scale is used, on a
// block producer that forges endorser blocks, and only when the node
// configuration enables LeiosAdaptiveEndorsements. It needs the vote manager,
// the ledger state and the chain selector, so it runs after them and again
// after a live restore replaces them; a start always begins with the whole
// capacity.
func (n *Node) initLeiosAdaptiveEndorsements(ctx context.Context) error {
	if n.leiosAdaptiveEb != nil {
		_ = n.leiosAdaptiveEb.Stop()
		n.leiosAdaptiveEb = nil
	}
	cfg, enabled := n.leiosAdaptiveEbConfig()
	if !enabled || !n.config.blockProducer ||
		!n.config.leiosForgingEnabled() ||
		n.leiosVoteManager == nil {
		return nil
	}
	chainSelector := n.chainSelector
	chainManager := n.chainManager
	controller, err := leios.NewAdaptiveEbController(
		leios.AdaptiveEbControllerConfig{
			Logger:           n.config.logger,
			EventBus:         n.eventBus,
			Config:           cfg,
			Votes:            n.leiosVoteManager,
			CertificationGap: n.ledgerState.LeiosCertificationGap,
			CaughtUp: func() bool {
				return leiosAdaptiveCaughtUp(chainSelector)
			},
			ChainTip: func() ocommon.Point {
				if chainManager == nil {
					return ocommon.Point{}
				}
				return chainManager.PrimaryChain().Tip().Point
			},
		},
	)
	if err != nil {
		return fmt.Errorf("create leios adaptive endorsements: %w", err)
	}
	if err := controller.Start(ctx); err != nil {
		return fmt.Errorf("start leios adaptive endorsements: %w", err)
	}
	n.leiosAdaptiveEb = controller
	return nil
}

// applyLeiosAdaptiveTuning hands the forger the scale to forge with. A node
// without the controller forges with the whole protocol capacity.
func (n *Node) applyLeiosAdaptiveTuning(fc *forging.ForgerConfig) {
	if controller := n.leiosAdaptiveEb; controller != nil {
		fc.LeiosEBCapacityScale = controller.Scale
	}
}
