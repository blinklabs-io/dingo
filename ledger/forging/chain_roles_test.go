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

package forging

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"

	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// recordingConsensusRole is an sdk/chain consensus role that leads every slot
// and records what the forger asked of it.
type recordingConsensusRole struct {
	mu          sync.Mutex
	leaderSlots []uint64
	validated   []sdkchain.Block
	observed    []uint64
	validateErr error
}

func (r *recordingConsensusRole) Compare(
	_, _ sdkchain.Tip,
) sdkchain.Comparison {
	return sdkchain.ComparisonEqual
}

func (r *recordingConsensusRole) ShouldProduceBlock(slot uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.leaderSlots = append(r.leaderSlots, slot)
	return true
}

func (r *recordingConsensusRole) NextLeaderSlot(from uint64) (uint64, bool) {
	return from, true
}

func (r *recordingConsensusRole) ValidateForgedBlock(
	_ context.Context,
	block sdkchain.Block,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.validated = append(r.validated, block)
	return r.validateErr
}

// observingConsensusRole is a consensus role that is also a SlotObserver.
type observingConsensusRole struct {
	recordingConsensusRole
}

func (r *observingConsensusRole) ObserveSlot(slot uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.observed = append(r.observed, slot)
}

type recordingNetworkRole struct {
	mu        sync.Mutex
	published []sdkchain.Block
}

func (r *recordingNetworkRole) Broadcast(
	_ context.Context,
	block sdkchain.Block,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.published = append(r.published, block)
	return nil
}

func newRoleForger(
	t *testing.T,
	clock SlotClockProvider,
	consensus sdkchain.Consensus,
	network sdkchain.Network,
	builder *forgerTestBuilder,
	legacy *forgerTestBroadcaster,
) *BlockForger {
	t.Helper()
	forger, err := NewBlockForger(ForgerConfig{
		Mode:             ModeProduction,
		Logger:           slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Credentials:      setupTestCredentials(t),
		ConsensusRole:    consensus,
		NetworkRole:      network,
		BlockBuilder:     builder,
		BlockBroadcaster: legacy,
		SlotClock:        clock,
		PromRegistry:     prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	return forger
}

// requireSignedPayload checks that a payload handed to a role carries the
// forged block itself and the exact bytes the builder signed.
func requireSignedPayload(
	t *testing.T,
	payload sdkchain.Block,
	block ledger.Block,
	signed []byte,
) {
	t.Helper()
	native, ok := sdkchain.NativeOf[ledger.Block](payload)
	require.True(t, ok, "the payload must carry the decoded block")
	require.Same(t, block, native)
	raw, err := payload.Bytes()
	require.NoError(t, err)
	require.Equal(t, signed, raw)
	require.Equal(t, block.SlotNumber(), payload.View().Slot)
	require.Equal(t, block.BlockNumber(), payload.View().Number)
}

// A forger configured only with chain roles leads, validates and publishes
// through them. The block retains no encoding of its own, as a freshly
// assembled block does not, so the roles must receive the builder's signed
// bytes rather than a re-encoding.
func TestForgerProducesThroughChainRoles(t *testing.T) {
	t.Parallel()
	block := newForgerTestBlock(300, 2)
	signed := []byte{0x82, 0x01, 0x02}
	block.cbor = nil
	builder := &forgerTestBuilder{block: block, cbor: signed}
	consensus := &recordingConsensusRole{}
	network := &recordingNetworkRole{}
	forger := newRoleForger(t, forgerTestSlotClock{
		currentSlot:       300,
		chainTipSlot:      299,
		slotsPerKESPeriod: 100,
	}, consensus, network, builder, nil)

	require.NoError(t, forger.checkAndForgeProduction(context.Background()))

	require.Equal(t, 1, builder.calls)
	require.Equal(t, []uint64{300}, consensus.leaderSlots)
	require.Len(t, consensus.validated, 1)
	requireSignedPayload(t, consensus.validated[0], block, signed)
	require.Len(t, network.published, 1)
	requireSignedPayload(t, network.published[0], block, signed)
}

// A role that rejects the forged block keeps it from being published, as a
// failing BlockValidator does.
func TestForgerDropsABlockTheConsensusRoleRejects(t *testing.T) {
	t.Parallel()
	block := newForgerTestBlock(300, 2)
	builder := &forgerTestBuilder{block: block, cbor: block.cbor}
	consensus := &recordingConsensusRole{
		validateErr: errors.New("invalid forged block"),
	}
	network := &recordingNetworkRole{}
	forger := newRoleForger(t, forgerTestSlotClock{
		currentSlot:       300,
		chainTipSlot:      299,
		slotsPerKESPeriod: 100,
	}, consensus, network, builder, nil)

	_ = forger.checkAndForgeProduction(context.Background())

	require.Len(t, consensus.validated, 1)
	require.Empty(t, network.published)
	require.Equal(
		t,
		float64(1),
		testutil.ToFloat64(forger.metrics.forgeValidationFailed),
	)
}

// The roles replace the legacy dependencies rather than running beside them.
func TestForgerChainRolesTakePrecedenceOverLegacyBroadcaster(t *testing.T) {
	t.Parallel()
	block := newForgerTestBlock(300, 2)
	builder := &forgerTestBuilder{block: block, cbor: block.cbor}
	network := &recordingNetworkRole{}
	legacy := &forgerTestBroadcaster{}
	forger := newRoleForger(t, forgerTestSlotClock{
		currentSlot:       300,
		chainTipSlot:      299,
		slotsPerKESPeriod: 100,
	}, &recordingConsensusRole{}, network, builder, legacy)

	require.NoError(t, forger.checkAndForgeProduction(context.Background()))

	require.Len(t, network.published, 1)
	require.Zero(t, legacy.calls)
}

// A consensus role that observes slots still sees a slot the forger refuses
// before leader selection, as a LeaderChecker that observes slots does.
func TestForgerReportsSkippedSlotsToAnObservingConsensusRole(t *testing.T) {
	t.Parallel()
	consensus := &observingConsensusRole{}
	block := newForgerTestBlock(300, 2)
	builder := &forgerTestBuilder{block: block, cbor: block.cbor}
	forger := newRoleForger(t, forgerTestSlotClock{
		currentSlot:       114220801,
		chainTipSlot:      114220600,
		upstreamTipSlot:   114220800,
		slotsPerKESPeriod: 114220801,
	}, consensus, &recordingNetworkRole{}, builder, nil)

	require.NoError(t, forger.checkAndForgeProduction(context.Background()))

	require.Zero(t, builder.calls)
	require.Equal(t, []uint64{114220801}, consensus.observed)
	require.Empty(t, consensus.leaderSlots)
}

// fixedTipLedgerRole is an sdk/chain ledger role reporting one applied tip.
type fixedTipLedgerRole struct {
	tip sdkchain.Tip
}

func (r fixedTipLedgerRole) SecurityParam() int           { return 2160 }
func (r fixedTipLedgerRole) Tip() sdkchain.Tip            { return r.tip }
func (r fixedTipLedgerRole) ValidateTx(sdkchain.Tx) error { return nil }

// The forger reads the applied tip from the ledger role when one is set. The
// slot clock here still reports a rival block at the slot, so only a forger
// reading the role sees that the applied block is the one it forged.
func TestForgerReadsTheAppliedTipFromTheLedgerRole(t *testing.T) {
	t.Parallel()
	forgedHash := bytes.Repeat([]byte{0xaa}, 32)
	rivalHash := bytes.Repeat([]byte{0xbb}, 32)
	forger, err := NewBlockForger(ForgerConfig{
		Mode:          ModeProduction,
		Logger:        slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Credentials:   setupTestCredentials(t),
		ConsensusRole: &recordingConsensusRole{},
		NetworkRole:   &recordingNetworkRole{},
		LedgerRole: fixedTipLedgerRole{tip: sdkchain.Tip{
			Point:       sdkchain.Point{Slot: 300, Hash: forgedHash},
			BlockNumber: 2,
		}},
		BlockBuilder: &forgerTestBuilder{},
		SlotClock: forgerTestSlotClock{
			currentSlot:       301,
			chainTipSlot:      300,
			chainTipHash:      rivalHash,
			slotsPerKESPeriod: 100,
		},
		PromRegistry: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	forger.slotTracker.RecordForgedBlock(300, forgedHash)

	ownership, _, tipHash := forger.tipBlockOwnership(300)

	require.Equal(t, tipOwnershipOurs, ownership)
	require.Equal(t, forgedHash, tipHash)
}
