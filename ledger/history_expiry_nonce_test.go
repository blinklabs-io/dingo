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
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger/eras"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

// historyExpiryNonceFixture stores Conway blocks for the epoch [1000, 2000)
// whose bodies cannot be decoded, so any fold that reads a body fails. Slots
// 1100, 1500 and 1900 lie before the candidate cutoff (4k/f = 60 slots before
// the epoch's end, so 1940); 1950 lies after it. Every block has a block_nonce
// row. Blocks in expire are tombstoned through Database.PruneBlock, the path
// the history-expiry pruner takes.
type historyExpiryNonceFixture struct {
	ls     *LedgerState
	nonces map[uint64][]byte
}

const (
	historyExpiryEpochStart  uint64 = 1000
	historyExpiryEpochLength uint64 = 1000
)

func newHistoryExpiryNonceFixture(
	t *testing.T,
	nonceRows bool,
	expire ...uint64,
) historyExpiryNonceFixture {
	t.Helper()
	db := newTestDB(t)
	fix := historyExpiryNonceFixture{nonces: map[uint64][]byte{}}
	hashes := map[uint64][]byte{}
	prev := bytes.Repeat([]byte{0x01}, 32)
	for i, slot := range []uint64{1100, 1500, 1900, 1950} {
		hash := bytes.Repeat([]byte{byte(0x10 + i)}, 32)
		hashes[slot] = hash
		nonce := bytes.Repeat([]byte{byte(0x20 + i)}, 32)
		fix.nonces[slot] = nonce
		require.NoError(t, db.BlockCreate(models.Block{
			Slot:     slot,
			Hash:     hash,
			PrevHash: prev,
			Cbor:     []byte{0xff, 0xff, 0xff, 0xff},
			Number:   uint64(i + 1), //nolint:gosec
			Type:     conway.BlockTypeConway,
		}, nil))
		if nonceRows {
			require.NoError(
				t, seedBlockNonce(t, db, hash, slot, nonce, false, nil),
			)
		}
		prev = hash
	}
	for _, slot := range expire {
		_, _, err := db.PruneBlock(context.Background(), slot, hashes[slot])
		require.NoError(t, err)
		_, err = database.BlockByPoint(
			context.Background(), db, ocommon.NewPoint(slot, hashes[slot]),
		)
		require.ErrorIs(t, err, types.ErrHistoryExpired)
	}
	fix.ls = &LedgerState{
		db: db,
		config: LedgerStateConfig{
			CardanoNodeConfig: newConwayBootstrapStabilityCfg(t),
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	attachTestLiveSet(t, fix.ls)
	return fix
}

func (f historyExpiryNonceFixture) computeBoundary() ([]byte, []byte, error) {
	return f.ls.computeCandidateNonce(
		context.Background(),
		nil, // non-transactional, as the epoch rollover calls it
		eras.ConwayEraDesc.Id,
		bytes.Repeat([]byte{0x61}, 32),
		bytes.Repeat([]byte{0x62}, 32),
		historyExpiryEpochStart,
		historyExpiryEpochLength,
	)
}

// TestComputeCandidateNonceReadsNonceRowsOfExpiredBlocks: the boundary
// computation needs only the slot and hash of the last block before the
// candidate cutoff, because the nonce itself is read from the block_nonce
// row. Expiring that block's body must not push the computation onto the
// CBOR fold, which cannot read an expired body.
func TestComputeCandidateNonceReadsNonceRowsOfExpiredBlocks(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		expire []uint64
	}{
		{"cutoff block and older expired", []uint64{1100, 1500, 1900}},
		{"every block expired", []uint64{1100, 1500, 1900, 1950}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fix := newHistoryExpiryNonceFixture(t, true, tc.expire...)
			candidate, evolving, err := fix.computeBoundary()
			require.NoError(t, err)
			require.Equal(t, fix.nonces[1900], candidate,
				"candidate is the nonce of the last block before the cutoff")
			require.Equal(t, fix.nonces[1950], evolving,
				"evolving is the nonce of the epoch's last block")
		})
	}
}

// TestComputeCandidateNonceExpiredBodyStillFailsWithoutNonceRow: the CBOR fold
// genuinely needs the body when the block_nonce row is absent, so an expired
// body must still fail loudly instead of yielding a nonce.
func TestComputeCandidateNonceExpiredBodyStillFailsWithoutNonceRow(
	t *testing.T,
) {
	t.Parallel()

	// No block_nonce rows: the fast path reports them missing and the fold
	// has to read the expired bodies.
	fix := newHistoryExpiryNonceFixture(t, false, 1100, 1500, 1900)
	_, _, err := fix.computeBoundary()
	require.ErrorIs(t, err, types.ErrHistoryExpired)
}

// TestEpochLabNonceUsesPrevHashOfExpiredBoundaryBlock: the lab nonce is the
// boundary block's retained PrevHash. The canonical-chain lookup must resolve
// the boundary block when its body, and that of its ancestors, has expired.
func TestEpochLabNonceUsesPrevHashOfExpiredBoundaryBlock(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	cm, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	primary := cm.PrimaryChain()
	blocks, err := fixtures.GenerateConwayChain(
		1, lcommon.Blake2b256{}, 10, 10, 4,
	)
	require.NoError(t, err)
	require.Len(t, blocks, 4)
	for _, blk := range blocks {
		require.NoError(t, primary.AddBlock(context.Background(), blk, nil))
	}
	for _, blk := range blocks {
		_, _, err := db.PruneBlock(
			context.Background(), blk.SlotNumber(), blk.Hash().Bytes(),
		)
		require.NoError(t, err)
	}
	ls := &LedgerState{db: db, chain: primary}
	attachTestLiveSet(t, ls)
	lab, err := ls.epochLabNonce(
		context.Background(), nil, 0, blocks[3].SlotNumber()+1, nil,
	)
	require.NoError(t, err)
	require.Equal(t, blocks[2].Hash().Bytes(), lab,
		"lab nonce is the last block's PrevHash, read from retained metadata")
}

// TestEpochLabNonceWithoutChainReadsExpiredBoundaryBlock: with no chain
// attached the lab lookup falls back to the blob store outside a transaction,
// and must still resolve an expired boundary block from its metadata.
func TestEpochLabNonceWithoutChainReadsExpiredBoundaryBlock(t *testing.T) {
	t.Parallel()

	fix := newHistoryExpiryNonceFixture(t, true, 1100, 1500, 1900, 1950)
	require.Nil(t, fix.ls.chain)
	lab, err := fix.ls.epochLabNonce(
		context.Background(), nil,
		historyExpiryEpochStart,
		historyExpiryEpochStart+historyExpiryEpochLength,
		bytes.Repeat([]byte{0x63}, 32),
	)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0x12}, 32), lab,
		"lab nonce is the PrevHash of the block at slot 1950")
}

// TestEpochLabNonceExpiredBoundaryBlockWithoutPrevHashFails: an expired block
// whose metadata has no PrevHash leaves no body to decode it from, so the lab
// lookup must fail rather than carry the previous lab forward.
func TestEpochLabNonceExpiredBoundaryBlockWithoutPrevHashFails(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	hash := bytes.Repeat([]byte{0x31}, 32)
	require.NoError(t, db.BlockCreate(models.Block{
		Slot:   1500,
		Hash:   hash,
		Cbor:   []byte{0xff, 0xff, 0xff, 0xff},
		Number: 1,
		Type:   conway.BlockTypeConway,
	}, nil))
	_, _, err := db.PruneBlock(context.Background(), 1500, hash)
	require.NoError(t, err)
	ls := &LedgerState{db: db}
	attachTestLiveSet(t, ls)
	carried := bytes.Repeat([]byte{0x63}, 32)
	lab, err := ls.epochLabNonce(
		context.Background(), nil,
		historyExpiryEpochStart,
		historyExpiryEpochStart+historyExpiryEpochLength,
		carried,
	)
	require.Error(t, err)
	require.Nil(t, lab)
}

// TestComputeCandidateNonceSkipsExpiredGenesisBlob: on a store whose first
// block lies past the candidate cutoff, as after a snapshot restore late in
// an epoch, the lookup below the cutoff reaches only the genesis blob. Once
// history expiry has expired that blob it must still read as no block, so
// the candidate carries over, instead of failing on the expiry.
func TestComputeCandidateNonceSkipsExpiredGenesisBlob(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ctx := context.Background()
	genesis := bytes.Repeat([]byte{0x41}, 32)
	require.NoError(t, db.SetGenesisCbor(0, genesis, []byte{0x80}, nil))
	_, _, err := db.PruneBlock(ctx, 0, genesis)
	require.NoError(t, err)
	hash := bytes.Repeat([]byte{0x42}, 32)
	nonce := bytes.Repeat([]byte{0x43}, 32)
	require.NoError(t, db.BlockCreate(models.Block{
		Slot:     1950,
		Hash:     hash,
		PrevHash: bytes.Repeat([]byte{0x44}, 32),
		Cbor:     []byte{0xff, 0xff, 0xff, 0xff},
		Number:   1,
		Type:     conway.BlockTypeConway,
	}, nil))
	require.NoError(t, seedBlockNonce(t, db, hash, 1950, nonce, false, nil))
	fix := historyExpiryNonceFixture{ls: &LedgerState{
		db: db,
		config: LedgerStateConfig{
			CardanoNodeConfig: newConwayBootstrapStabilityCfg(t),
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}}
	attachTestLiveSet(t, fix.ls)
	candidate, evolving, err := fix.computeBoundary()
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0x62}, 32), candidate,
		"no block before the cutoff: the candidate carries over")
	require.Equal(t, nonce, evolving)
}
