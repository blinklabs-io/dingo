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

package ledger

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

func TestCompactStakeCheckpointMatchesRollover(t *testing.T) {
	t.Parallel()
	f := newEpochBoundaryBenchFixture(t, smallEpochBoundaryBenchShape(), "")
	tip, err := f.db.GetTip(nil)
	require.NoError(t, err)
	tip.Point.Slot = epochBoundaryBenchStart(epochBoundaryBenchEndedEpoch) + 1
	tip.Point.Hash = bytes.Repeat([]byte{7}, 32)
	require.NoError(t, f.db.SetTip(tip, nil))
	setTestLedgerTip(f.ls, tip)
	var state, again, blocks, link bytes.Buffer
	ctx := t.Context()
	p, digest, err := f.ls.WriteCompactStakeCheckpoint(ctx, &state)
	require.NoError(t, err)
	require.Equal(t, epochBoundaryBenchEndedEpoch+1, p.Target)
	_, second, err := f.ls.WriteCompactStakeCheckpoint(ctx, &again)
	require.NoError(t, err)
	require.Equal(t, digest, second)
	// Removing this account between capture and SNAP must also remove its
	// share of rewards. The frozen stake input remains in the checkpoint.
	key := epochBoundaryBenchHash(0x30, 1)
	reward := epochBoundaryBenchStake(0) / 200
	body := map[uint]any{
		0: []any{}, 1: []any{}, 2: reward,
		4: []any{[]any{1, []any{0, key}}},
		5: map[cbor.ByteString]uint64{
			cbor.NewByteString(append([]byte{0xe0}, key...)): reward,
		},
	}
	raw, err := cbor.Encode([]any{body, map[uint]any{}, true, nil})
	require.NoError(t, err)
	tx, err := gledger.NewTransactionFromCbor(gledger.TxTypeConway, raw)
	require.NoError(t, err)
	last, err := fixtures.NewBlockBuilder(conway.EraConway).
		WithSlot(p.Start + p.Length - 1).
		WithPreviousHash(p.Header).
		WithBlockNumber(tip.BlockNumber + 1).
		WithTransactions(tx).Build()
	require.NoError(t, err)
	require.NoError(t, stakeproof.WriteBlock(&blocks, last.Cbor()))
	block, err := fixtures.NewBlockBuilder(conway.EraConway).
		WithSlot(p.Start + p.Length + 1).
		WithPreviousHash(last.Hash()).
		WithBlockNumber(tip.BlockNumber + 2).Build()
	require.NoError(t, err)
	require.NoError(t, stakeproof.WriteBlock(&blocks, block.Cbor()))
	require.NoError(
		t,
		stakeproof.WriteCompactLink(ctx, &link, &blocks, p, block.Hash()),
	)
	d, err := stakeproof.VerifyCompact(
		ctx,
		bytes.NewReader(state.Bytes()),
		digest,
		block.Hash(),
		&link,
	)
	require.NoError(t, err)
	fxDeregisterStake(t, f.db, key, last.SlotNumber())
	tip.Point.Slot = last.SlotNumber()
	hash := last.Hash()
	tip.Point.Hash = hash[:]
	tip.BlockNumber++
	require.NoError(t, f.db.SetTip(tip, nil))
	setTestLedgerTip(f.ls, tip)
	f.rollover(t)
	f.ls.waitEpochBoundaryBenchBackground()
	want, err := f.ls.MarkDistribution(ctx, p.Target)
	require.NoError(t, err)
	require.NotEmpty(t, want.Entries)
	require.Equal(t, want, d)
	t.Logf(
		"%d pools, %d checkpoint bytes, %d lovelace",
		len(d.Entries),
		state.Len(),
		d.Total,
	)
}
