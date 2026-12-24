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

package ouroboros

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/ledger"
	sdkcardano "github.com/blinklabs-io/dingo/sdk/cardano"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	gouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

var _ ProtocolLedger = (*ledger.LedgerState)(nil)
var _ interface {
	LedgerState() *ledger.LedgerState
} = (*Ouroboros)(nil)

type sdkLedgerStub struct {
	securityParam int
	tip           sdkchain.Tip
}

func (s sdkLedgerStub) SecurityParam() int { return s.securityParam }
func (s sdkLedgerStub) Tip() sdkchain.Tip  { return s.tip }
func (sdkLedgerStub) ValidateTx(sdkchain.Tx) error {
	return nil
}

type testTipBlockLedger struct {
	sdkchain.Ledger
	tipBlock func() (uint64, uint64)
}

func (s testTipBlockLedger) Tip() sdkchain.Tip {
	tip := s.Ledger.Tip()
	tip.BlockNumber, _ = s.tipBlock()
	return tip
}

func (s testTipBlockLedger) SecurityParam() int {
	_, k := s.tipBlock()
	return int(k) //nolint:gosec // small fixture constants
}

func setTestLocalTipBlock(o *Ouroboros, tipBlock func() (uint64, uint64)) {
	base := o.chainLedger
	if base == nil {
		base = sdkLedgerStub{}
	}
	o.chainLedger = testTipBlockLedger{Ledger: base, tipBlock: tipBlock}
}

func TestOuroborosReadsSDKLedgerRole(t *testing.T) {
	t.Parallel()

	state := newTestLedgerState(t)
	wantTip := sdkchain.Tip{
		Point:       sdkchain.Point{Slot: 27, Hash: []byte{0xaa, 0xbb}},
		BlockNumber: 19,
	}
	o := newOuroboros(OuroborosConfig{
		LedgerState: state,
		ChainLedger: sdkLedgerStub{securityParam: 7, tip: wantTip},
	})

	if got := o.ledgerSecurityParam(); got != 7 {
		t.Fatalf("SDK ledger role security parameter = %d, want 7", got)
	}
	require.Equal(t, wantTip.Point.Slot, o.ledgerTip().Point.Slot)
	require.Equal(t, wantTip.Point.Hash, o.ledgerTip().Point.Hash)
	require.Equal(t, wantTip.BlockNumber, o.ledgerTip().BlockNumber)
}

func newTestChainLedgerRole(
	t testing.TB,
	state *ledger.LedgerState,
) sdkchain.Ledger {
	t.Helper()
	role, err := sdkcardano.NewLedgerRole(state)
	require.NoError(t, err)
	return role
}

// testHeaderCryptoLedger scripts verifier outcomes at the same ledger role
// the protocol uses. Fixtures without storage still model an origin chain
// with no slot clock or ingest hold.
type testHeaderCryptoLedger struct {
	ProtocolLedger
	shouldVerify func(ocommon.Point) bool
	verify       func(gouroboros.ConnectionId, gledger.BlockHeader) (uint64, error)
}

func testHeaderCrypto(o *Ouroboros) *testHeaderCryptoLedger {
	if existing, ok := o.ledgerState.(*testHeaderCryptoLedger); ok {
		return existing
	}
	role := &testHeaderCryptoLedger{ProtocolLedger: o.ledgerState}
	if o.ledgerState != nil {
		role.shouldVerify = o.ledgerState.ShouldVerifyChainSelectionHeaderCrypto
		role.verify = o.ledgerState.ValidatePeerChainSelectionHeaderCryptoWithGeneration
	}
	if o.chainLedger == nil {
		o.chainLedger = sdkLedgerStub{}
	}
	o.ledgerState = role
	return role
}

func (s *testHeaderCryptoLedger) ShouldVerifyChainSelectionHeaderCrypto(
	point ocommon.Point,
) bool {
	return s.shouldVerify != nil && s.shouldVerify(point)
}

func (s *testHeaderCryptoLedger) ValidatePeerChainSelectionHeaderCryptoWithGeneration(
	conn gouroboros.ConnectionId,
	header gledger.BlockHeader,
) (uint64, error) {
	return s.verify(conn, header)
}

func (s *testHeaderCryptoLedger) Chain() *chain.Chain {
	if s.ProtocolLedger == nil {
		return nil
	}
	return s.ProtocolLedger.Chain()
}

func (s *testHeaderCryptoLedger) NetworkIngestHeld() bool {
	return s.ProtocolLedger != nil && s.ProtocolLedger.NetworkIngestHeld()
}

func (s *testHeaderCryptoLedger) SlotToTime(slot uint64) (time.Time, error) {
	if s.ProtocolLedger == nil {
		return time.Time{}, errors.New("test ledger has no slot clock")
	}
	return s.ProtocolLedger.SlotToTime(slot)
}

func (s *testHeaderCryptoLedger) IntersectPoints(ctx context.Context, count int) ([]ocommon.Point, error) {
	if s.ProtocolLedger == nil {
		return nil, errors.New("ledger state not available")
	}
	return s.ProtocolLedger.IntersectPoints(ctx, count)
}

func (s *testHeaderCryptoLedger) LedgerTipIntersectPoints(ctx context.Context, count int) ([]ocommon.Point, error) {
	if s.ProtocolLedger == nil {
		return nil, errors.New("ledger state not available")
	}
	return s.ProtocolLedger.LedgerTipIntersectPoints(ctx, count)
}

func unwrapTestHeaderCrypto(role ProtocolLedger) ProtocolLedger {
	if decorated, ok := role.(*testHeaderCryptoLedger); ok {
		return decorated.ProtocolLedger
	}
	return role
}

func installTestLedger(o *Ouroboros, state *ledger.LedgerState) {
	role, err := sdkcardano.NewLedgerRole(state)
	if err != nil {
		panic("test ledger role: " + err.Error())
	}
	// Install the fixture's chain view without changing the verification
	// outcomes already configured for this protocol instance.
	testHeaderCrypto(o).ProtocolLedger = state
	o.chainLedger = role
}

// appendTestChainTip stores a fetched block without advancing the applied
// ledger state. Its body is opaque to these tests.
func appendTestChainTip(t *testing.T, c *chain.Chain, tip ochainsync.Tip) {
	t.Helper()
	require.NoError(t, c.AddRawBlocks(t.Context(), []chain.RawBlock{{
		Slot:        tip.Point.Slot,
		BlockNumber: tip.BlockNumber,
		Hash:        tip.Point.Hash,
		PrevHash:    c.Tip().Point.Hash,
		Type:        gledger.BlockTypeByronMain,
		Cbor:        []byte{0x80},
	}}))
}

func installTestQueuedChainParent(
	t *testing.T,
	o *Ouroboros,
	parent gledger.Blake2b256,
) {
	t.Helper()
	state := newTestLedgerState(t)
	installTestLedger(o, state)
	anchor := gledger.Blake2b256{0xa0}
	appendTestChainTip(t, state.Chain(), testChainTip(100, 0, anchor))
	require.NoError(t, state.Chain().AddBlockHeader(t.Context(), &testBlockHeader{
		hash: parent, prevHash: anchor, slotNumber: 200, blockNumber: 1,
	}))
}

func testChainTip(slot, block uint64, hash gledger.Blake2b256) ochainsync.Tip {
	return ochainsync.Tip{
		Point:       ocommon.NewPoint(slot, hash.Bytes()),
		BlockNumber: block,
	}
}

func concreteLedgerState(
	t testing.TB,
	role ProtocolLedger,
) *ledger.LedgerState {
	t.Helper()
	state, ok := unwrapTestHeaderCrypto(role).(*ledger.LedgerState)
	require.True(t, ok, "test requires the built-in ledger role")
	return state
}

func testLedgerState(t testing.TB, o *Ouroboros) *ledger.LedgerState {
	t.Helper()
	return concreteLedgerState(t, o.ledgerState)
}

func builtInLedgerState(role ProtocolLedger) *ledger.LedgerState {
	state, ok := unwrapTestHeaderCrypto(role).(*ledger.LedgerState)
	if !ok {
		panic("test requires the built-in ledger role")
	}
	return state
}
