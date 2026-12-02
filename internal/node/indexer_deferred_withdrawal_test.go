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

package node

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/indexer"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

// extendedSource is a chain source whose chain is the stored chain followed by
// the first n of extra, blocks the stored chain never held.
type extendedSource struct {
	indexer.ChainSource
	tail  models.Block
	extra []models.Block
	n     int
}

func (s *extendedSource) tip() models.Block {
	if s.n == 0 {
		return s.tail
	}
	return s.extra[s.n-1]
}

func (s *extendedSource) LedgerTip(ctx context.Context) (ochainsync.Tip, error) {
	if s.n == 0 {
		return s.ChainSource.LedgerTip(ctx)
	}
	t := s.tip()
	return ochainsync.Tip{
		Point:       ocommon.Point{Slot: t.Slot, Hash: t.Hash},
		BlockNumber: t.Number,
	}, nil
}

func (s *extendedSource) position(hash []byte) int {
	return slices.IndexFunc(s.extra, func(b models.Block) bool {
		return string(b.Hash) == string(hash)
	})
}

func (s *extendedSource) BlocksAfter(
	ctx context.Context,
	after indexerdb.Tip,
	throughSlot uint64,
	limit int,
) ([]models.Block, error) {
	var out []models.Block
	next := 0
	if i := s.position(after.Hash); !after.IsZero() && i >= 0 {
		next = i + 1
	} else {
		var err error
		out, err = s.ChainSource.BlocksAfter(ctx, after, throughSlot, limit)
		if err != nil {
			return nil, err
		}
		last := after.Hash
		if len(out) > 0 {
			last = out[len(out)-1].Hash
		}
		if string(last) != string(s.tail.Hash) {
			return out, nil
		}
	}
	for _, b := range s.extra[next:s.n] {
		if len(out) >= limit || b.Slot > throughSlot {
			break
		}
		out = append(out, b)
	}
	return out, nil
}

func (s *extendedSource) IsCanonical(ctx context.Context, hash []byte) (bool, error) {
	if i := s.position(hash); i >= 0 {
		return i < s.n, nil
	}
	return s.ChainSource.IsCanonical(ctx, hash)
}

func (s *extendedSource) BlockByHash(ctx context.Context, hash []byte) (models.Block, error) {
	if i := s.position(hash); i >= 0 {
		return s.extra[i], nil
	}
	return s.ChainSource.BlockByHash(ctx, hash)
}

func (s *extendedSource) FromGenesis(ctx context.Context) (bool, error) {
	return s.ChainSource.(indexer.GenesisChain).FromGenesis(ctx)
}

// withdrawalBlocks builds one Conway block per amount, chained after tail,
// each holding a transaction that withdraws the amount from key's reward
// account.
func withdrawalBlocks(
	t *testing.T,
	tail models.Block,
	key []byte,
	amounts ...uint64,
) []models.Block {
	t.Helper()
	address, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeNoneKey, lcommon.AddressNetworkTestnet, nil, key,
	)
	require.NoError(t, err)
	var prev lcommon.Blake2b256
	copy(prev[:], tail.Hash)
	var out []models.Block
	for i, amount := range amounts {
		inputHash := lcommon.Blake2b256{byte(0xd0 + i)}
		outAddress, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeKeyNone, lcommon.AddressNetworkTestnet,
			slices.Repeat([]byte{byte(0xe0 + i)}, 28), nil,
		)
		require.NoError(t, err)
		body := conway.ConwayTransactionBody{
			TxInputs: conway.NewConwayTransactionInputSet(
				[]shelley.ShelleyTransactionInput{{TxId: inputHash}},
			),
			TxOutputs: []babbage.BabbageTransactionOutput{{
				OutputAddress: outAddress,
				OutputAmount: mary.MaryTransactionOutputValue{
					Amount: 1_000_000,
				},
			}},
			TxFee:         1,
			TxWithdrawals: map[*lcommon.Address]uint64{&address: amount},
		}
		block, err := mockfixtures.NewBlockBuilder(gledger.GetEraById(6)).
			WithBlockNumber(tail.Number + uint64(i) + 1).
			WithSlot(tail.Slot + uint64(i)*10 + 10).
			WithPreviousHash(prev).
			WithTransactions(&conway.ConwayTransaction{
				Body: body, TxIsValid: true,
			}).Build()
		require.NoError(t, err)
		prev = block.Hash()
		out = append(out, models.Block{
			Slot: block.SlotNumber(), Hash: block.Hash().Bytes(),
			PrevHash: block.PrevHash().Bytes(), Number: block.BlockNumber(),
			Type: uint(block.Type()), Cbor: block.Cbor(),
		})
	}
	return out
}

// journalOf is the credential's reward journal rows and every withdrawal row.
func journalOf(t *testing.T, raw *sql.DB, key []byte) []string {
	t.Helper()
	var rows []string
	for _, line := range dumpNamedTables(
		t, raw, []string{"account_reward_delta"},
	)["account_reward_delta"] {
		if strings.Contains(line, fmt.Sprintf("staking_key=%v|", key)) {
			rows = append(rows, line)
		}
	}
	slices.Sort(rows)
	return rows
}

// A credential holding an unfolded credit withdraws part of its balance in one
// block and the rest in the next; both blocks are rolled back and applied
// again. The expected balance is the reward the ledger computed for the
// credential: the withdrawing block's credit is folded onto the account first,
// the balance falls by each withdrawal, and the rollback restores it. The
// journal holds one withdrawal row for each applied withdrawal, with its
// amount.
func TestDeferredCreditsSurviveWithdrawalsAndRollback(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	consensus := chainStoreTemplate.openEquivalence(t)
	creds := rewardCredentials(t)
	src := indexer.NewDatabaseSource(consensus)
	tip, err := consensus.GetTip(nil)
	require.NoError(t, err)
	tail, err := src.BlockByHash(ctx, tip.Point.Hash)
	require.NoError(t, err)

	idx, raw := newEquivalenceIndexer(t, consensus)
	registerRewardAccounts(t, idx, creds)
	ext := &extendedSource{ChainSource: src, tail: tail}
	run := func() {
		store, bf, d := deriveParts(t, idx)
		require.NoError(t, deriveWriterOver(
			store, ext, bf, bf, d, 700,
		).CatchUp(ctx))
	}
	run()

	require.Len(t, creds, 1)
	key, balance := creds[0], ledgerRewardTotals(t, tip.Point.Slot)
	require.Positive(t, balance)
	require.Positive(t, unfoldedRewardRows(t, raw),
		"the credit must be unfolded when the withdrawal arrives")
	part := balance / 3
	amountOf := regexp.MustCompile(`\|amount=(\d+)\|`)
	wantRows := []string{
		strconv.FormatUint(part, 10), strconv.FormatUint(balance-part, 10),
	}
	ext.extra = withdrawalBlocks(t, tail, key, part, balance-part)

	check := func(label string, n int, wantBalance uint64) {
		ext.n = n
		run()
		snap := readRewardSnapshot(t, idx, raw, creds)
		require.Equal(t, wantBalance, snap.balances[string(key)], label)
		require.Equal(t, wantBalance, snap.drep[2], label+" DRep power")
		var got []string
		for _, row := range journalOf(t, raw, key) {
			if strings.Contains(row, "|withdrawal=1|") {
				got = append(got, amountOf.FindStringSubmatch(row)[1])
			}
		}
		require.ElementsMatch(t, wantRows[:n], got, label+" withdrawal rows")
	}
	check("partial withdrawal", 1, balance-part)
	check("full withdrawal", 2, 0)
	check("rollback", 0, balance)
	check("reapplied", 2, 0)
}
