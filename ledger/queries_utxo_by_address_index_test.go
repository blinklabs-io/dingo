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
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// scanCountingSet passes a live set through, counting the walks of every
// output that the views it opens make. With notIndexed set, its views report
// an output index that is not built yet.
type scanCountingSet struct {
	UtxoSetWriter
	scans      *atomic.Int32
	notIndexed bool
}

func (s scanCountingSet) UtxoSetAt(point ocommon.Point) (UtxoSetView, error) {
	h, ok := s.UtxoSetWriter.(UtxoSetHistory)
	if !ok {
		return nil, ErrUtxoAsOfUnavailable
	}
	v, err := h.UtxoSetAt(point)
	if err != nil {
		return nil, err
	}
	return scanCountingView{
		UtxoSetView: v,
		scans:       s.scans,
		notIndexed:  s.notIndexed,
	}, nil
}

type scanCountingView struct {
	UtxoSetView
	scans      *atomic.Int32
	notIndexed bool
}

func (v scanCountingView) EachUtxo(
	fn func(txID []byte, index uint32, cbor []byte) error,
) error {
	v.scans.Add(1)
	return v.UtxoSetView.EachUtxo(fn)
}

func (v scanCountingView) EachIndexedUtxo(
	bodies [][]byte,
	fn func(txID []byte, index uint32, cbor []byte) error,
) error {
	idx, ok := v.UtxoSetView.(UtxoSetIndexedView)
	if !ok || v.notIndexed {
		return fmt.Errorf("index build pending: %w", ErrUtxoSetNotIndexed)
	}
	return idx.EachIndexedUtxo(bodies, fn)
}

// A query pinned to an acquired point, the tip included, reads the outputs of
// the addresses it names through the live set's output index, not by walking
// every output the set held at that point.
func TestQueryShelleyUtxoByAddress_PinnedReadsTheOutputIndex(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(1_000, repeatedBytes(32, 0x0B)),
	}, nil))
	baseAddr := func(payment, stake byte) lcommon.Address {
		addr, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeKeyKey,
			lcommon.AddressNetworkTestnet,
			bytes.Repeat([]byte{payment}, lcommon.AddressHashSize),
			bytes.Repeat([]byte{stake}, lcommon.AddressHashSize),
		)
		require.NoError(t, err)
		return addr
	}
	wallet := baseAddr(0xB1, 0xC1)
	// Shares the wallet's payment credential, so the index files it under the
	// same body; the exact address still tells them apart.
	sibling := baseAddr(0xB1, 0xC2)
	other := baseAddr(0xB2, 0xC1)

	held := seedAddressUtxoAt(t, db, wallet, 0x11, 1_000_000)
	siblings := seedAddressUtxoAt(t, db, sibling, 0x12, 2_000_000)
	others := seedAddressUtxoAt(t, db, other, 0x13, 3_000_000)
	spentLater := seedAddressUtxoAt(t, db, wallet, 0x14, 4_000_000)
	createdLater := seedAddressUtxoAt(t, db, wallet, 0x15, 5_000_000)
	added := func(txIDs ...[]byte) []UtxoOutput {
		outs := make([]UtxoOutput, 0, len(txIDs))
		for _, txID := range txIDs {
			outs = append(outs, UtxoOutput{
				Ref:  models.UtxoId{Hash: txID},
				Cbor: queryTestOutputCBOR(t, db, txID, 0),
			})
		}
		return outs
	}
	set := attachQueryUtxoHistory(t, ls, map[uint64][]UtxoEvent{
		100: {{Added: added(held, siblings, others, spentLater)}},
		500: {{Removed: []models.UtxoId{{Hash: spentLater}}}},
		600: {{Added: added(createdLater)}},
	})
	var scans atomic.Int32
	ls.config.UtxoSet = scanCountingSet{UtxoSetWriter: set, scans: &scans}
	t.Cleanup(func() { ls.config.UtxoSet = set })

	require.ElementsMatch(
		t,
		[]uint64{1_000_000, 4_000_000},
		utxoByAddressAmounts(t, ls, wallet, QueryPoint{Slot: 300}),
		"at slot 300 the wallet holds the output spent at 500 and not the "+
			"one created at 600; the sibling and other outputs are not its",
	)
	require.ElementsMatch(
		t,
		[]uint64{1_000_000, 5_000_000},
		utxoByAddressAmounts(t, ls, wallet, QueryPoint{Slot: 700}),
	)
	require.Empty(t, utxoByAddressAmounts(
		t, ls, baseAddr(0xB3, 0xC3), QueryPoint{Slot: 300},
	))
	require.Zero(
		t, scans.Load(),
		"a pinned address query walked the whole live UTxO set",
	)
}

// A set whose output index is still being built answers a pinned address
// query by walking the view, with the same outputs.
func TestQueryShelleyUtxoByAddress_PinnedWithoutIndexWalksTheView(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(1_000, repeatedBytes(32, 0x0B)),
	}, nil))
	addr := func(payment byte) lcommon.Address {
		a, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeKeyNone,
			lcommon.AddressNetworkTestnet,
			bytes.Repeat([]byte{payment}, lcommon.AddressHashSize),
			nil,
		)
		require.NoError(t, err)
		return a
	}
	wallet := addr(0xB1)
	held := seedAddressUtxoAt(t, db, wallet, 0x21, 1_000_000)
	other := seedAddressUtxoAt(t, db, addr(0xB2), 0x22, 2_000_000)
	set := attachQueryUtxoHistory(t, ls, map[uint64][]UtxoEvent{
		100: {{Added: []UtxoOutput{
			{
				Ref:  models.UtxoId{Hash: held},
				Cbor: queryTestOutputCBOR(t, db, held, 0),
			},
			{
				Ref:  models.UtxoId{Hash: other},
				Cbor: queryTestOutputCBOR(t, db, other, 0),
			},
		}}},
	})
	var scans atomic.Int32
	ls.config.UtxoSet = scanCountingSet{
		UtxoSetWriter: set,
		scans:         &scans,
		notIndexed:    true,
	}
	t.Cleanup(func() { ls.config.UtxoSet = set })

	require.Equal(
		t,
		[]uint64{1_000_000},
		utxoByAddressAmounts(t, ls, wallet, QueryPoint{Slot: 300}),
	)
	require.Equal(t, int32(1), scans.Load())
}
