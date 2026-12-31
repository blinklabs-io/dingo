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
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/ledger/leios"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type occurrencePipelineClock struct{}

func (occurrencePipelineClock) CurrentOrTipSlot() uint64 { return 101 }

func (occurrencePipelineClock) CurrentEpoch() uint64 { return 1 }

func (occurrencePipelineClock) EpochForSlot(
	slot uint64,
) (uint64, error) {
	return slot / 100, nil
}

func TestLeiosPipelineAdapterEmbedsSelectedOccurrence(t *testing.T) {
	bus := event.NewEventBus(nil, nil)
	defer bus.Stop()
	mgr, err := leios.NewPipelineManager(leios.PipelineManagerConfig{
		EventBus: bus, SlotProvider: occurrencePipelineClock{}, EpochProvider: occurrencePipelineClock{}, Timing: leios.DefaultPipelineTiming(),
	})
	require.NoError(t, err)
	require.NoError(t, mgr.Start(t.Context()))
	defer func() { require.NoError(t, mgr.Stop()) }()
	hash := lcommon.NewBlake2b256([]byte("same-content"))
	for _, slot := range []uint64{100, 101} {
		mgr.ObserveEndorserBlock(slot, hash)
		bus.Publish(
			leios.EbQuorumEventType,
			event.NewEvent(leios.EbQuorumEventType, leios.EbQuorumEvent{
				SlotNo: slot, EndorserBlockHash: hash, Certificate: &lcommon.LeiosEbCertificate{},
			}),
		)
	}
	testutil.WaitForCondition(
		t,
		func() bool { return len(mgr.EligibleCertifiedEbs()) == 2 },
		2*time.Second,
		"both occurrences certified",
	)
	adapter := &leiosPipelineAdapter{mgr: mgr}
	adapter.MarkEndorserBlockEmbedded(hash, 100)
	eligible := adapter.EligibleCertifiedEndorserBlocks()
	require.Len(t, eligible, 1)
	require.Equal(t, uint64(101), eligible[0].SlotNo)
}

type startupLeiosStakeProvider struct{}

func (startupLeiosStakeProvider) GetStakeDistribution(
	uint64,
) (map[string]uint64, uint64, error) {
	return map[string]uint64{}, 0, nil
}

type startupLeiosEpochProvider struct{}

func (startupLeiosEpochProvider) CurrentEpoch() uint64 {
	return 5
}

func (startupLeiosEpochProvider) EpochForSlot(uint64) (uint64, error) {
	return 5, nil
}

type startupLeiosSlotProvider uint64

func (p startupLeiosSlotProvider) CurrentOrTipSlot() uint64 {
	return uint64(p)
}

type startupLeiosParamsProvider struct{}

func (startupLeiosParamsProvider) LeiosCommitteeSize(
	uint64,
) (uint16, error) {
	return 900, nil
}

func (startupLeiosParamsProvider) LeiosQuorumThreshold(
	uint64,
) (*big.Rat, error) {
	return big.NewRat(3, 4), nil
}

type startupLeiosKeyProvider struct{}

func (startupLeiosKeyProvider) GetLeiosKeys(
	uint64,
	[]string,
) (map[string]*lcommon.LeiosKey, error) {
	return map[string]*lcommon.LeiosKey{}, nil
}

type startupBlockingFirstLeiosKeyProvider struct {
	entered     chan struct{}
	release     chan struct{}
	enteredOnce sync.Once
	releaseOnce sync.Once
	mu          sync.Mutex
	calls       int
}

func newStartupBlockingFirstLeiosKeyProvider() *startupBlockingFirstLeiosKeyProvider {
	return &startupBlockingFirstLeiosKeyProvider{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (p *startupBlockingFirstLeiosKeyProvider) GetLeiosKeys(
	uint64,
	[]string,
) (map[string]*lcommon.LeiosKey, error) {
	p.mu.Lock()
	p.calls++
	first := p.calls == 1
	p.mu.Unlock()
	if first {
		p.enteredOnce.Do(func() { close(p.entered) })
		<-p.release
	}
	return map[string]*lcommon.LeiosKey{}, nil
}

func (p *startupBlockingFirstLeiosKeyProvider) releaseFirstLookup() {
	p.releaseOnce.Do(func() { close(p.release) })
}

type startupLeiosReplayProvider struct {
	mu        sync.Mutex
	recovered bool
	keyCalls  int
	poolHash  string
	key       *lcommon.LeiosKey
	slotOnset time.Time
}

func (p *startupLeiosReplayProvider) GetStakeDistribution(
	uint64,
) (map[string]uint64, uint64, error) {
	return map[string]uint64{p.poolHash: 100}, 100, nil
}

func (p *startupLeiosReplayProvider) LeiosCommitteeSize(
	uint64,
) (uint16, error) {
	return 1, nil
}

func (p *startupLeiosReplayProvider) LeiosQuorumThreshold(
	uint64,
) (*big.Rat, error) {
	return big.NewRat(3, 4), nil
}

func (*startupLeiosReplayProvider) CurrentOrTipSlot() uint64 {
	return 501
}

func (p *startupLeiosReplayProvider) SlotToTime(uint64) (time.Time, error) {
	return p.slotOnset, nil
}

func (*startupLeiosReplayProvider) LeiosVotingParameters(uint64) (time.Duration, time.Duration, error) {
	return 100 * time.Millisecond, 5 * time.Second, nil
}

func (p *startupLeiosReplayProvider) GetLeiosKeys(
	uint64,
	[]string,
) (map[string]*lcommon.LeiosKey, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.keyCalls++
	if !p.recovered && p.keyCalls > 1 {
		return nil, errors.New("committee keys temporarily unavailable")
	}
	return map[string]*lcommon.LeiosKey{p.poolHash: p.key}, nil
}

func (p *startupLeiosReplayProvider) recover() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recovered = true
}

func TestLeiosCommitteeParamsFromPParamsUsesDijkstraFields(t *testing.T) {
	t.Parallel()

	pp := &gdijkstra.DijkstraProtocolParameters{
		LeiosCommitteeSize:        900,
		LeiosQuorumStakeThreshold: &cbor.Rat{Rat: big.NewRat(3, 4)},
	}
	size, err := leiosCommitteeSizeFromPParams(pp)
	require.NoError(t, err)
	assert.Equal(t, uint16(900), size)
	tau, err := leiosQuorumThresholdFromPParams(pp)
	require.NoError(t, err)
	assert.Equal(t, 0, tau.Cmp(big.NewRat(3, 4)))
}

func TestLeiosVotingPeriodsFromPParamsUsesMilliseconds(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		announcementMs, voteMs uint32
		header, vote           time.Duration
	}{
		{1250, 4750, 1250 * time.Millisecond, 4750 * time.Millisecond},
		{1000, 4000, time.Second, 4 * time.Second},
		{2500, 6000, 2500 * time.Millisecond, 6 * time.Second},
	} {
		header, vote, err := leiosVotingPeriodsFromPParams(
			42,
			&gdijkstra.DijkstraProtocolParameters{
				LeiosAnnouncementPeriodLength: tc.announcementMs,
				LeiosVotePeriodLength:         tc.voteMs,
			},
		)
		require.NoError(t, err)
		assert.Equal(t, tc.header, header)
		assert.Equal(t, tc.vote, vote)
	}
}

func TestLeiosVotingPeriodsFromPParamsRejectsMissingPeriods(t *testing.T) {
	t.Parallel()

	_, _, err := leiosVotingPeriodsFromPParams(42, nil)
	require.ErrorContains(t, err, "unavailable")
	for name, pp := range map[string]*gdijkstra.DijkstraProtocolParameters{
		"both zero":         {},
		"zero announcement": {LeiosVotePeriodLength: 4000},
		"zero vote":         {LeiosAnnouncementPeriodLength: 1000},
	} {
		_, _, err := leiosVotingPeriodsFromPParams(42, pp)
		require.ErrorContains(t, err, "invalid Leios voting periods", name)
	}
}

func TestLeiosDijkstraPParamsFallbackUsesFirstEraRow(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	set := livesettest.OpenLedgerDB(t, db)
	for _, committeeSize := range []uint16{17, 23} {
		poolThreshold := testLeiosPParamRat()
		drepThreshold := testLeiosPParamRat()
		pp := &gdijkstra.DijkstraProtocolParameters{
			ConwayProtocolParameters: conway.ConwayProtocolParameters{
				A0:                         &cbor.Rat{Rat: big.NewRat(0, 1)},
				Rho:                        &cbor.Rat{Rat: big.NewRat(1, 10)},
				Tau:                        &cbor.Rat{Rat: big.NewRat(1, 10)},
				MinFeeRefScriptCostPerByte: &cbor.Rat{Rat: big.NewRat(1, 1)},
				PoolVotingThresholds: conway.PoolVotingThresholds{
					MotionNoConfidence:    poolThreshold,
					CommitteeNormal:       poolThreshold,
					CommitteeNoConfidence: poolThreshold,
					HardForkInitiation:    poolThreshold,
					PpSecurityGroup:       poolThreshold,
				},
				DRepVotingThresholds: conway.DRepVotingThresholds{
					MotionNoConfidence:    drepThreshold,
					CommitteeNormal:       drepThreshold,
					CommitteeNoConfidence: drepThreshold,
					UpdateToConstitution:  drepThreshold,
					HardForkInitiation:    drepThreshold,
					PpNetworkGroup:        drepThreshold,
					PpEconomicGroup:       drepThreshold,
					PpTechnicalGroup:      drepThreshold,
					PpGovGroup:            drepThreshold,
					TreasuryWithdrawal:    drepThreshold,
				},
			},
			RefScriptCostMultiplier:   &cbor.Rat{Rat: big.NewRat(1, 1)},
			MaxPledgeLeverage:         &cbor.Rat{Rat: big.NewRat(1, 1)},
			MinPoolMargin:             &cbor.Rat{Rat: big.NewRat(0, 1)},
			LeiosCommitteeSize:        committeeSize,
			LeiosQuorumStakeThreshold: &cbor.Rat{Rat: big.NewRat(3, 4)},
			CommitteeStakeCoverage:    &cbor.Rat{Rat: big.NewRat(1, 1)},
			QuorumStakeThreshold:      &cbor.Rat{Rat: big.NewRat(1, 1)},
		}
		raw, marshalErr := pp.MarshalCBOR()
		require.NoError(t, marshalErr)
		require.NoError(t, set.ApplyLedgerChanges(nil, ledger.LedgerChanges{
			PParams: []models.PParams{{
				Cbor:      raw,
				AddedSlot: uint64(committeeSize),
				Epoch:     uint64(committeeSize),
				EraId:     uint(gdijkstra.EraIdDijkstra),
			}},
		}))
	}
	// A node's ledger gives its database the set's protocol parameters; this
	// one has no ledger.
	db.SetPParamsSource(set)
	txn := db.MetadataTxn(context.Background(), false)
	defer txn.Rollback()

	pp, err := leiosDijkstraPParamsForEpoch(
		dbadapter.New(db), nil, 9, dbadapter.Txn(txn),
	)
	require.NoError(t, err)
	assert.Equal(t, uint16(17), pp.LeiosCommitteeSize)

	pp, err = leiosDijkstraPParamsForEpoch(
		dbadapter.New(db), nil, 23, dbadapter.Txn(txn),
	)
	require.NoError(t, err)
	assert.Equal(t, uint16(23), pp.LeiosCommitteeSize)
}

// A node that entered Dijkstra before its release carried the network's
// Dijkstra genesis stored a row with no Leios parameters. Once it has the
// genesis, the committee parameters of every epoch that row covers resolve.
func TestLeiosCommitteeParamsFromGenesislessRow(t *testing.T) {
	t.Parallel()

	n, stop := bootSetNode(t, t.TempDir(), "preview")
	defer stop()
	conwayParams := mockledger.NewMockConwayProtocolParams()
	pp, err := eras.HardForkDijkstra(nil, &conwayParams)
	require.NoError(t, err)
	raw, err := cbor.Encode(pp)
	require.NoError(t, err)
	require.NoError(t, n.utxoSet.ApplyLedgerChanges(nil, ledger.LedgerChanges{
		PParams: []models.PParams{{
			Cbor:      raw,
			AddedSlot: 131760000,
			Epoch:     1525,
			EraId:     uint(gdijkstra.EraIdDijkstra),
		}},
	}))
	adapter := &leiosCommitteeParamsAdapter{ledgerState: n.ledgerState}

	// 1527 resolves the row; 1524 precedes it and takes the fallback.
	for _, epoch := range []uint64{1527, 1524} {
		size, err := adapter.LeiosCommitteeSize(epoch)
		require.NoError(t, err)
		assert.Equal(t, uint16(600), size)
		tau, err := adapter.LeiosQuorumThreshold(epoch)
		require.NoError(t, err)
		assert.Zero(t, tau.Cmp(big.NewRat(3, 4)))
		header, vote, err := adapter.LeiosVotingParameters(epoch)
		require.NoError(t, err)
		assert.Equal(t, time.Second, header)
		assert.Equal(t, 4*time.Second, vote)
	}
}

// A zero enacted on a row that took no Dijkstra genesis leaves the row's bytes
// unchanged. A node that serves governance from its set still reads it as zero.
func TestLeiosPParamsKeepZeroEnactedOnGenesislessRow(t *testing.T) {
	t.Parallel()

	n, stop := bootSetNode(t, t.TempDir(), "preview")
	defer stop()
	conwayParams := mockledger.NewMockConwayProtocolParams()
	pp, err := eras.HardForkDijkstra(nil, &conwayParams)
	require.NoError(t, err)
	raw, err := cbor.Encode(pp)
	require.NoError(t, err)
	zero := uint32(0)
	action, err := cbor.Encode(&gdijkstra.DijkstraParameterChangeGovAction{
		Type: uint(lcommon.GovActionTypeParameterChange),
		ParamUpdate: gdijkstra.DijkstraProtocolParameterUpdate{
			MaxEndorserBlockTxsSize: &zero,
		},
		PolicyHash: bytes.Repeat([]byte{0xaa}, lcommon.Blake2b224Size),
	})
	require.NoError(t, err)
	ratifiedEpoch, ratifiedSlot := uint64(1526), uint64(131846400)
	enactedEpoch, enactedSlot := uint64(1527), uint64(131932800)
	row := func(epoch, slot uint64) models.PParams {
		return models.PParams{
			Cbor:      raw,
			AddedSlot: slot,
			Epoch:     epoch,
			EraId:     uint(gdijkstra.EraIdDijkstra),
		}
	}
	require.NoError(t, n.utxoSet.ApplyLedgerChanges(nil, ledger.LedgerChanges{
		PParams: []models.PParams{
			row(1525, 131760000),
			row(enactedEpoch, enactedSlot),
		},
		Proposals: []ledger.ProposalChange{{
			Slot: enactedSlot,
			Proposal: models.GovernanceProposal{
				ID:            1,
				TxHash:        bytes.Repeat([]byte{0xe1}, 32),
				ActionType:    uint8(lcommon.GovActionTypeParameterChange),
				ProposedEpoch: 1525,
				ExpiresEpoch:  1555,
				GovActionCbor: action,
				RatifiedEpoch: &ratifiedEpoch,
				RatifiedSlot:  &ratifiedSlot,
				EnactedEpoch:  &enactedEpoch,
				EnactedSlot:   &enactedSlot,
				AddedSlot:     131760100,
				AnchorURL:     "https://example.invalid/zero",
				AnchorHash:    bytes.Repeat([]byte{0xe2}, 32),
				ReturnAddress: bytes.Repeat([]byte{0xe3}, 29),
			},
		}},
	}))
	adapter := &leiosCommitteeParamsAdapter{ledgerState: n.ledgerState}

	before, err := adapter.dijkstraPParams(1526)
	require.NoError(t, err)
	assert.Equal(t, uint32(260000), before.MaxEndorserBlockTxsSize)

	after, err := adapter.dijkstraPParams(enactedEpoch)
	require.NoError(t, err)
	assert.Zero(t, after.MaxEndorserBlockTxsSize)
	assert.Equal(t, uint16(600), after.LeiosCommitteeSize)
}

func testLeiosPParamRat() cbor.Rat {
	return cbor.Rat{Rat: big.NewRat(1, 2)}
}

func TestLeiosCommitteeParamsFromPParamsRejectsMissingValues(t *testing.T) {
	t.Parallel()

	_, err := leiosCommitteeSizeFromPParams(
		&gdijkstra.DijkstraProtocolParameters{},
	)
	require.ErrorContains(t, err, "committee size")
	_, err = leiosQuorumThresholdFromPParams(
		&gdijkstra.DijkstraProtocolParameters{
			LeiosCommitteeSize: 900,
		},
	)
	require.ErrorContains(t, err, "quorum stake threshold is missing")
}

func TestLeiosCommitteeParamsFromPParamsRejectsInvalidQuorum(t *testing.T) {
	t.Parallel()

	for _, threshold := range []*big.Rat{
		big.NewRat(-1, 10),
		big.NewRat(11, 10),
	} {
		_, err := leiosQuorumThresholdFromPParams(
			&gdijkstra.DijkstraProtocolParameters{
				LeiosCommitteeSize:        900,
				LeiosQuorumStakeThreshold: &cbor.Rat{Rat: threshold},
			},
		)
		require.ErrorIs(t, err, leios.ErrInvalidQuorumStakeThreshold)
	}
}

func TestEnableLeiosVotingDefersUntilOnChainKeyAvailable(t *testing.T) {
	t.Parallel()

	vrfPath, kesPath, opcertPath := devnetCredPaths(t)
	creds := forging.NewPoolCredentials()
	require.NoError(
		t,
		creds.LoadFromFiles(vrfPath, kesPath, opcertPath),
	)

	voteKeyPath := filepath.Join(t.TempDir(), "leios-vote.skey")
	require.NoError(
		t,
		os.WriteFile(
			voteKeyPath,
			[]byte(
				"0000000000000000000000000000000000000000000000000000000000000001",
			),
			0o600,
		),
	)

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	eventBus := event.NewEventBus(nil, logger)
	voteManager, err := leios.NewVoteManager(leios.VoteManagerConfig{
		Logger:         logger,
		EventBus:       eventBus,
		StakeProvider:  startupLeiosStakeProvider{},
		EpochProvider:  startupLeiosEpochProvider{},
		ParamsProvider: startupLeiosParamsProvider{},
		KeyProvider:    startupLeiosKeyProvider{},
		SlotProvider:   startupLeiosSlotProvider(501),
	})
	require.NoError(t, err)

	n := &Node{
		config: Config{
			logger:                  logger,
			blockProducer:           true,
			leiosVoteSigningKeyFile: voteKeyPath,
		},
		leiosVoteManager: voteManager,
	}

	require.NoError(
		t,
		n.enableLeiosVoting(creds),
		"startup must continue while the on-chain registration is behind the local tip",
	)
	assert.Contains(
		t,
		logs.String(),
		"leios voting deferred until the configured key is available in the on-chain snapshot",
	)
	assert.NotContains(
		t,
		logs.String(),
		"leios voting activation preparation failed",
	)
}

func leiosVoteKeyEnvelopeJSON(scalar byte) string {
	return fmt.Sprintf(
		`{"type":"BLS12-381 Signing Key","description":"Leios BLS signing key","cborHex":"5820%064x"}`,
		scalar,
	)
}

// startLeiosVotingWithKeyFile runs enableLeiosVoting for a producer whose key
// file holds content and returns the node log it produced and the vote
// manager that was configured.
func startLeiosVotingWithKeyFile(
	t *testing.T,
	content string,
) (string, *leios.VoteManager) {
	t.Helper()

	vrfPath, kesPath, opcertPath := devnetCredPaths(t)
	creds := forging.NewPoolCredentials()
	require.NoError(t, creds.LoadFromFiles(vrfPath, kesPath, opcertPath))

	voteKeyPath := filepath.Join(t.TempDir(), "leios-vote.skey")
	require.NoError(t, os.WriteFile(voteKeyPath, []byte(content), 0o600))

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	voteManager, err := leios.NewVoteManager(leios.VoteManagerConfig{
		Logger:         logger,
		EventBus:       event.NewEventBus(nil, logger),
		StakeProvider:  startupLeiosStakeProvider{},
		EpochProvider:  startupLeiosEpochProvider{},
		ParamsProvider: startupLeiosParamsProvider{},
		KeyProvider:    startupLeiosKeyProvider{},
		SlotProvider:   startupLeiosSlotProvider(501),
	})
	require.NoError(t, err)

	n := &Node{
		config: Config{
			logger:                  logger,
			blockProducer:           true,
			leiosVoteSigningKeyFile: voteKeyPath,
		},
		leiosVoteManager: voteManager,
	}
	require.NoError(t, n.enableLeiosVoting(creds))
	return logs.String(), voteManager
}

func TestEnableLeiosVotingAcceptsAKeyBundleFile(t *testing.T) {
	t.Parallel()

	logs, voteManager := startLeiosVotingWithKeyFile(
		t,
		"["+leiosVoteKeyEnvelopeJSON(1)+","+leiosVoteKeyEnvelopeJSON(2)+"]",
	)
	assert.Contains(t, logs, "leios voting keys configured")
	assert.Equal(t, 2, voteManager.VotingKeyCount())
}

func TestEnableLeiosVotingRoutesOneKeyArrayLikeASingleKey(t *testing.T) {
	t.Parallel()

	logs, voteManager := startLeiosVotingWithKeyFile(
		t,
		"["+leiosVoteKeyEnvelopeJSON(1)+"]",
	)
	assert.Zero(t, voteManager.VotingKeyCount())
	assert.Contains(
		t,
		logs,
		"leios voting deferred until the configured key is available in the on-chain snapshot",
	)
	assert.NotContains(t, logs, "leios voting keys configured")
}

func TestEnableLeiosVotingEmptyKeyFileRunsAsNonVotingRelay(t *testing.T) {
	t.Parallel()

	logs, voteManager := startLeiosVotingWithKeyFile(t, "[]")
	assert.Contains(t, logs, "non-voting relay")
	assert.Zero(t, voteManager.VotingKeyCount())
}

func TestEnableLeiosVotingReportsSupersededConfiguration(t *testing.T) {
	t.Parallel()

	vrfPath, kesPath, opcertPath := devnetCredPaths(t)
	creds := forging.NewPoolCredentials()
	require.NoError(
		t,
		creds.LoadFromFiles(vrfPath, kesPath, opcertPath),
	)

	voteKeyPath := filepath.Join(t.TempDir(), "leios-vote.skey")
	require.NoError(
		t,
		os.WriteFile(
			voteKeyPath,
			[]byte(
				"0000000000000000000000000000000000000000000000000000000000000001",
			),
			0o600,
		),
	)
	keys, err := leios.LoadVoteSigningKeysFile(voteKeyPath)
	require.NoError(t, err)
	require.Len(t, keys, 1)
	key := keys[0]

	provider := newStartupBlockingFirstLeiosKeyProvider()
	defer provider.releaseFirstLookup()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	voteManager, err := leios.NewVoteManager(leios.VoteManagerConfig{
		Logger:         logger,
		EventBus:       event.NewEventBus(nil, logger),
		StakeProvider:  startupLeiosStakeProvider{},
		EpochProvider:  startupLeiosEpochProvider{},
		ParamsProvider: startupLeiosParamsProvider{},
		KeyProvider:    provider,
		SlotProvider:   startupLeiosSlotProvider(501),
	})
	require.NoError(t, err)

	n := &Node{
		config: Config{
			logger:                  logger,
			blockProducer:           true,
			leiosVoteSigningKeyFile: voteKeyPath,
		},
		leiosVoteManager: voteManager,
	}
	startupResultCh := make(chan error, 1)
	go func() {
		startupResultCh <- n.enableLeiosVoting(creds)
	}()
	testutil.RequireReceive(
		t,
		provider.entered,
		2*time.Second,
		"startup voting key lookup",
	)

	poolID := creds.GetPoolID()
	var replacementPool lcommon.PoolKeyHash
	replacementPool[0] = 0xff
	require.NotEqual(t, poolID[:], replacementPool[:])
	replacementStatus, err := voteManager.ConfigureVoting(replacementPool, key)
	require.NoError(t, err)
	require.Equal(t, leios.VotingConfigurationAwaitingKey, replacementStatus)

	provider.releaseFirstLookup()
	require.NoError(
		t,
		testutil.RequireReceive(
			t,
			startupResultCh,
			2*time.Second,
			"superseded startup voting configuration",
		),
	)
	assert.Contains(
		t,
		logs.String(),
		"leios voting configuration was superseded by a newer configuration or retry",
	)
	assert.NotContains(
		t,
		logs.String(),
		"deferred until the configured key is available",
	)
}

func TestEnableLeiosVotingRetriesFailedImmediateReplay(t *testing.T) {
	t.Parallel()

	vrfPath, kesPath, opcertPath := devnetCredPaths(t)
	creds := forging.NewPoolCredentials()
	require.NoError(
		t,
		creds.LoadFromFiles(vrfPath, kesPath, opcertPath),
	)

	voteKeyPath := filepath.Join(t.TempDir(), "leios-vote.skey")
	require.NoError(
		t,
		os.WriteFile(
			voteKeyPath,
			[]byte(
				"0000000000000000000000000000000000000000000000000000000000000001",
			),
			0o600,
		),
	)
	keys, err := leios.LoadVoteSigningKeysFile(voteKeyPath)
	require.NoError(t, err)
	require.Len(t, keys, 1)
	key := keys[0]
	proof, err := leios.SignLeiosKeyProofOfPossession(key)
	require.NoError(t, err)

	poolID := creds.GetPoolID()
	provider := &startupLeiosReplayProvider{
		poolHash: hex.EncodeToString(poolID[:]),
		key: &lcommon.LeiosKey{
			PublicKey:       key.PublicKeyBytes(),
			PossessionProof: proof,
		},
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	eventBus := event.NewEventBus(nil, logger)
	voteManager, err := leios.NewVoteManager(leios.VoteManagerConfig{
		Logger:               logger,
		EventBus:             eventBus,
		StakeProvider:        provider,
		EpochProvider:        startupLeiosEpochProvider{},
		ParamsProvider:       provider,
		KeyProvider:          provider,
		SlotProvider:         provider,
		VotingParamsProvider: provider,
	})
	require.NoError(t, err)
	require.NoError(t, voteManager.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, voteManager.Stop()) })

	subID, emittedCh := eventBus.Subscribe(leios.VoteEmittedEventType)
	defer eventBus.Unsubscribe(leios.VoteEmittedEventType, subID)
	ebHash := lcommon.NewBlake2b256([]byte("startup-replay-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("startup-replay-rb"))
	provider.slotOnset = time.Now()
	voteManager.HandleValidatedEndorserBlock(501, rbHash, ebHash)
	voteManager.ObserveAnnouncement(501, rbHash, ebHash)

	n := &Node{
		config: Config{
			logger:                  logger,
			blockProducer:           true,
			leiosVoteSigningKeyFile: voteKeyPath,
		},
		leiosVoteManager: voteManager,
	}
	require.NoError(
		t,
		n.enableLeiosVoting(creds),
		"transient replay preparation must not abort node startup",
	)
	assert.Contains(
		t,
		logs.String(),
		"leios voting activation preparation failed",
	)
	assert.NotContains(
		t,
		logs.String(),
		"deferred until the configured key is available",
	)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		100*time.Millisecond,
		"voting must remain disabled after replay preparation fails",
	)

	provider.recover()
	eventBus.Publish(
		event.EpochTransitionEventType,
		event.NewEvent(
			event.EpochTransitionEventType,
			event.EpochTransitionEvent{NewEpoch: 5},
		),
	)
	emittedEvent := testutil.RequireReceive(
		t,
		emittedCh,
		2*time.Second,
		"announcement replay after startup provider recovery",
	)
	emitted, ok := emittedEvent.Data.(leios.VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, rbHash, emitted.Vote.AnnouncingRbHash)
	testutil.RequireNoReceive(
		t,
		emittedCh,
		100*time.Millisecond,
		"recovered announcement must be replayed exactly once",
	)
}

// TestInitLeiosVoteManagerUnsubscribesAcrossLiveLifecycleCycles guards a
// real bug: initLeiosVoteManager's VoteEmittedEventType subscription used
// to discard its subscriber ID, and this function runs again on every live
// database Restore/Truncate reinit for a Dijkstra/Leios-enabled node — but
// the EventBus itself is never recreated across that cycle. Without
// unsubscribing the previous cycle's handler first (mirroring the three
// other Node subscriber-ID fields this exact quiesce function already
// tracks for the identical reason), each cycle left one more permanently
// active subscription behind, so a single emitted vote got enqueued (and
// would be diffused to peers) once per accumulated cycle instead of once.
//
// Runs initLeiosVoteManager, then the real quiesceForLiveLifecycleOp
// (which now unsubscribes leiosVoteEmittedSubId), three times in a row —
// simulating three live Restore/Truncate cycles — then publishes exactly
// one VoteEmittedEvent and asserts exactly one vote is queued for
// diffusion, not three.
func TestInitLeiosVoteManagerUnsubscribesAcrossLiveLifecycleCycles(
	t *testing.T,
) {
	t.Parallel()

	n, _ := newLiveLifecycleTestNode(t, 1)

	const cycles = 3
	for range cycles {
		require.NoError(t, n.initLeiosVoteManager(context.Background()))
		require.NoError(t, n.quiesceForLiveLifecycleOp(context.Background()))
	}
	// The last cycle's quiesce stopped leiosVoteManager without a
	// subsequent reinit rebuilding it; re-create it once more so a
	// handler is actually live to receive the event published below,
	// matching the shape of a real live-lifecycle op (quiesce always
	// pairs with a reinit that calls initLeiosVoteManager again).
	require.NoError(t, n.initLeiosVoteManager(context.Background()))

	require.Zero(t, n.ouroboros().LeiosVoteEnqueueCount())
	n.eventBus.Publish(leios.VoteEmittedEventType, event.NewEvent(
		leios.VoteEmittedEventType,
		leios.VoteEmittedEvent{Vote: lcommon.LeiosPrototypeVote{}},
	))

	// Eventually returns at the first observation, so on its own it cannot
	// see a duplicate delivery from a stale subscription that lands a moment
	// later. Wait for the first vote, then require the count to stay at one.
	require.Eventually(t, func() bool {
		return n.ouroboros().LeiosVoteEnqueueCount() >= 1
	}, 2*time.Second, 10*time.Millisecond,
		"the published event must enqueue a vote")
	require.Never(t, func() bool {
		return n.ouroboros().LeiosVoteEnqueueCount() != 1
	}, 250*time.Millisecond, 10*time.Millisecond,
		"exactly one vote must be enqueued for the single published event, "+
			"not once per accumulated live-lifecycle cycle")
}

// The node hands a vote's relay deadline to the outbound queue: a vote whose
// event is handled only after it is not queued.
func TestLeiosVoteSubscribersPassRelayDeadline(t *testing.T) {
	t.Parallel()
	for name, publish := range map[string]func(*event.EventBus, time.Time){
		"emitted": func(bus *event.EventBus, relayUntil time.Time) {
			bus.Publish(leios.VoteEmittedEventType, event.NewEvent(
				leios.VoteEmittedEventType,
				leios.VoteEmittedEvent{RelayUntil: relayUntil},
			))
		},
		"received": func(bus *event.EventBus, relayUntil time.Time) {
			bus.Publish(leios.VoteReceivedEventType, event.NewEvent(
				leios.VoteReceivedEventType,
				leios.VoteReceivedEvent{RelayUntil: relayUntil},
			))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n, _ := newLiveLifecycleTestNode(t, 1)
			require.NoError(t, n.initLeiosVoteManager(context.Background()))
			publish(n.eventBus, time.Now().Add(-time.Second))
			publish(n.eventBus, time.Time{})
			require.Eventually(t, func() bool {
				return n.ouroboros().LeiosVoteEnqueueCount() >= 1
			}, 2*time.Second, 10*time.Millisecond, "the live vote is queued")
			require.Never(t, func() bool {
				return n.ouroboros().LeiosVoteEnqueueCount() != 1
			}, 250*time.Millisecond, 10*time.Millisecond,
				"the expired vote is not queued")
		})
	}
}

func TestLeiosPersistenceRetentionRequiresStabilityWindow(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		retention uint64
		coeff     *big.Rat
		valid     bool
	}{
		{"disabled", 0, nil, true},
		{"below rollback window", 129599, big.NewRat(1, 20), false},
		{"at rollback window", 129600, big.NewRat(1, 20), true},
		{"above rollback window", 129601, big.NewRat(1, 20), true},
		{"unknown coefficient", 1, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateLeiosPersistenceRetention(
				tc.retention,
				2160,
				tc.coeff,
			)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

// The ledger starts its block-processing goroutine before initLeiosVoteManager
// runs, both at startup and after a live restore/truncate, so a certifying
// block already in the local chain reaches the certificate callback while the
// vote manager is being installed. Run under -race.
func TestLedgerCertificateCallbackReadsVoteManagerSafely(t *testing.T) {
	t.Parallel()

	n, _ := newLiveLifecycleTestNode(t, 1)
	validate := n.ledgerStateConfig().ValidateLeiosCertificate
	require.NotNil(t, validate)

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
				_ = validate(0, make([]byte, 32), nil, nil)
			}
		}
	})
	var stopOnce sync.Once
	stopWorker := func() {
		stopOnce.Do(func() { close(done) })
		wg.Wait()
	}
	t.Cleanup(func() {
		stopWorker()
		if n.leiosVoteManager != nil {
			_ = n.leiosVoteManager.Stop()
		}
	})
	require.NoError(t, n.initLeiosVoteManager(t.Context()))
	stopWorker()

	err := validate(0, make([]byte, 32), nil, nil)
	assert.NotContains(t, fmt.Sprint(err), "vote manager is unavailable",
		"the callback must see the installed vote manager")
}

func TestLeiosDefaultTimingAcceptsSubsecondCertificate(t *testing.T) {
	t.Parallel()
	cfg := newNodeTestCardanoNodeCfg(t)
	cfg.ShelleyGenesis().SlotLength = lcommon.NewGenesisRat(1, 2)
	n := &Node{config: NewConfig(WithCardanoNodeConfig(cfg))}
	bus := event.NewEventBus(nil, nil)
	defer bus.Stop()
	mgr, err := leios.NewPipelineManager(leios.PipelineManagerConfig{
		EventBus: bus, SlotProvider: occurrencePipelineClock{},
		EpochProvider: startupLeiosEpochProvider{}, Timing: n.leiosPipelineTiming(),
	})
	require.NoError(t, err)
	require.NoError(t, mgr.Start(t.Context()))
	defer func() { require.NoError(t, mgr.Stop()) }()
	// The clock is at slot 101: this certificate arrives after 15 seconds,
	// within the default 20-second certification deadline.
	const announcingSlot uint64 = 71
	hash := lcommon.NewBlake2b256([]byte("subsecond-certificate"))
	mgr.ObserveEndorserBlock(announcingSlot, hash)
	bus.Publish(leios.EbQuorumEventType, event.NewEvent(
		leios.EbQuorumEventType,
		leios.EbQuorumEvent{
			SlotNo: announcingSlot, Epoch: 5, EndorserBlockHash: hash,
			Certificate: &lcommon.LeiosEbCertificate{},
		},
	))
	adapter := &leiosPipelineAdapter{mgr: mgr}
	testutil.WaitForCondition(t, func() bool {
		eligible := adapter.EligibleCertifiedEndorserBlocks()
		return len(eligible) == 1 && eligible[0].SlotNo == announcingSlot
	}, 2*time.Second, "certificate expired within its default wall-clock window")
}

func TestLeiosDefaultTimingPreservesWallClockWindows(t *testing.T) {
	t.Parallel()
	for _, slot := range []struct{ numerator, denominator int64 }{{1, 1}, {1, 2}, {1, 5}, {3, 2}} {
		t.Run(
			fmt.Sprintf("%d/%d", slot.numerator, slot.denominator),
			func(t *testing.T) {
				cfg := newNodeTestCardanoNodeCfg(t)
				cfg.ShelleyGenesis().SlotLength = lcommon.NewGenesisRat(
					slot.numerator,
					slot.denominator,
				)
				n := &Node{config: NewConfig(WithCardanoNodeConfig(cfg))}
				timing, defaults := n.leiosPipelineTiming(), leios.DefaultPipelineTiming()
				require.NoError(t, timing.Validate())
				for _, windows := range [][2]uint64{
					{timing.ProduceWindowSlots, defaults.ProduceWindowSlots},
					{timing.DiffuseWindowSlots, defaults.DiffuseWindowSlots},
					{timing.VoteWindowSlots, defaults.VoteWindowSlots},
					{timing.CertifyByDeadlineSlots, defaults.CertifyByDeadlineSlots},
					{timing.RbInclusionWindowSlots, defaults.RbInclusionWindowSlots},
					{timing.InstanceTTLSlots, defaults.InstanceTTLSlots},
				} {
					actual := new(
						big.Rat,
					).Mul(new(big.Rat).SetUint64(windows[0]), cfg.ShelleyGenesis().SlotLength.Rat)
					minimum := new(big.Rat).SetUint64(windows[1])
					require.GreaterOrEqual(
						t,
						actual.Cmp(minimum),
						0,
						"default window must not expire early",
					)
					prior := new(
						big.Rat,
					).Sub(actual, cfg.ShelleyGenesis().SlotLength.Rat)
					require.Less(
						t,
						prior.Cmp(minimum),
						0,
						"round up by at most one slot",
					)
				}
			},
		)
	}
}

func TestLeiosTimingOverrideRetainsSlotCounts(t *testing.T) {
	t.Parallel()
	cfg := newNodeTestCardanoNodeCfg(t)
	cfg.ShelleyGenesis().SlotLength = lcommon.NewGenesisRat(1, 2)
	explicit := leios.DefaultPipelineTiming()
	n := &Node{
		config: NewConfig(
			WithCardanoNodeConfig(cfg),
			WithLeiosPipelineTiming(explicit),
		),
	}
	require.Equal(t, explicit, n.leiosPipelineTiming())
	missing := &Node{config: NewConfig()}
	require.Equal(t, explicit, missing.leiosPipelineTiming())
	cfg.ShelleyGenesis().SlotLength = lcommon.GenesisRat{}
	n = &Node{config: NewConfig(WithCardanoNodeConfig(cfg))}
	require.Equal(t, explicit, n.leiosPipelineTiming())
}
