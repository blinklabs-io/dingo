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
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// scanCountingSet passes a live set through, counting the walks of every
// output that the views it opens make and, when bodyReads is set, the index
// bodies their indexed reads open. With notIndexed set, its views report an
// output index that is not built yet.
type scanCountingSet struct {
	UtxoSetWriter
	scans      *atomic.Int32
	bodyReads  *atomic.Int32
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
		bodyReads:   s.bodyReads,
		notIndexed:  s.notIndexed,
	}, nil
}

type scanCountingView struct {
	UtxoSetView
	scans      *atomic.Int32
	bodyReads  *atomic.Int32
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
	if v.bodyReads != nil {
		v.bodyReads.Add(int32(len(bodies)))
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
	// The set's last commit is the configured tip, so a query acquired at
	// the tip reads the set's current snapshot and its index rows as they are.
	tip := ocommon.NewPoint(1_000, repeatedBytes(32, 0x0B))
	createdAtTip := seedAddressUtxoAt(t, db, wallet, 0x16, 6_000_000)
	require.NoError(t, set.ApplyUtxoChanges(&tip, []UtxoEvent{{
		Point: tip,
		Added: added(createdAtTip),
	}}))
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
	require.ElementsMatch(
		t,
		[]uint64{1_000_000, 5_000_000, 6_000_000},
		utxoByAddressAmounts(
			t, ls, wallet, QueryPoint{Slot: tip.Slot, Hash: tip.Hash},
		),
		"a query acquired at the tip sees the output created there",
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

// Distinct addresses can share an index body: base addresses with one payment
// credential and different stake credentials are filed under the same one. A
// pinned query naming several of them reads that body's index rows once.
func TestQueryShelleyUtxoByAddress_PinnedReadsASharedBodyOnce(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(1_000, repeatedBytes(32, 0x0B)),
	}, nil))
	baseAddr := func(stake byte) lcommon.Address {
		addr, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeKeyKey,
			lcommon.AddressNetworkTestnet,
			bytes.Repeat([]byte{0xB1}, lcommon.AddressHashSize),
			bytes.Repeat([]byte{stake}, lcommon.AddressHashSize),
		)
		require.NoError(t, err)
		return addr
	}
	wallet, sibling, unnamed := baseAddr(0xC1), baseAddr(0xC2), baseAddr(0xC3)
	var outs []UtxoOutput
	for i, a := range []lcommon.Address{wallet, sibling, unnamed} {
		txID := seedAddressUtxoAt(t, db, a, byte(0x31+i), uint64(i+1)*1_000_000)
		outs = append(outs, UtxoOutput{
			Ref:  models.UtxoId{Hash: txID},
			Cbor: queryTestOutputCBOR(t, db, txID, 0),
		})
	}
	set := attachQueryUtxoHistory(t, ls, map[uint64][]UtxoEvent{
		100: {{Added: outs}},
	})
	var scans, bodyReads atomic.Int32
	ls.config.UtxoSet = scanCountingSet{
		UtxoSetWriter: set,
		scans:         &scans,
		bodyReads:     &bodyReads,
	}
	t.Cleanup(func() { ls.config.UtxoSet = set })

	result, err := ls.queryShelleyUtxoByAddress(
		[]ledger.Address{wallet, sibling, wallet}, QueryPoint{Slot: 300}, nil,
	)
	require.NoError(t, err)
	m, ok := result.([]any)[0].(map[olocalstatequery.UtxoId]ledger.TransactionOutput)
	require.True(t, ok)
	amounts := make([]uint64, 0, len(m))
	for _, out := range m {
		amounts = append(amounts, out.Amount().Uint64())
	}
	require.ElementsMatch(t, []uint64{1_000_000, 2_000_000}, amounts)
	require.Equal(
		t, int32(1), bodyReads.Load(),
		"addresses sharing one index body read its rows once",
	)
	// The reply is a map, so check the outputs read for it directly.
	view, err := ls.liveUtxoView(QueryPoint{Slot: 300}, nil)
	require.NoError(t, err)
	defer view.Close()
	utxos, err := utxosByAddressInView(
		[]ledger.Address{wallet, sibling, wallet}, view,
	)
	require.NoError(t, err)
	require.Len(t, utxos, 2, "each output is returned once")
	require.Zero(t, scans.Load())
}

// bodyCountingIndex passes a live set's output index through, counting the
// index bodies its indexed reads open.
type bodyCountingIndex struct {
	UtxoSetWriter
	bodyReads *atomic.Int32
}

func (s bodyCountingIndex) AddressIndexed() (bool, error) {
	return s.UtxoSetWriter.(UtxoSetIndex).AddressIndexed()
}

func (s bodyCountingIndex) EachIndexedUtxo(
	bodies [][]byte,
	after *models.UtxoId,
	fn func(txID []byte, index uint32, cbor []byte) (bool, error),
) error {
	s.bodyReads.Add(int32(len(bodies)))
	return s.UtxoSetWriter.(UtxoSetIndex).EachIndexedUtxo(bodies, after, fn)
}

func (s bodyCountingIndex) EachUtxoAfter(
	after *models.UtxoId,
	fn func(txID []byte, index uint32, cbor []byte) (bool, error),
) error {
	return s.UtxoSetWriter.(UtxoSetIndex).EachUtxoAfter(after, fn)
}

// Address patterns that resolve to one index body, here two exact base
// addresses and their shared payment credential, read its rows once.
func TestUtxosByAddressBoundedPage_ReadsASharedBodyOnce(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	payment := bytes.Repeat([]byte{0xB1}, lcommon.AddressHashSize)
	baseAddr := func(stake byte) lcommon.Address {
		addr, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeKeyKey,
			lcommon.AddressNetworkTestnet,
			payment,
			bytes.Repeat([]byte{stake}, lcommon.AddressHashSize),
		)
		require.NoError(t, err)
		return addr
	}
	addrs := []lcommon.Address{baseAddr(0xC1), baseAddr(0xC2), baseAddr(0xC3)}
	var outs []UtxoOutput
	for i, a := range addrs {
		txID := seedAddressUtxoAt(t, db, a, byte(0x41+i), uint64(i+1)*1_000_000)
		outs = append(outs, UtxoOutput{
			Ref:  models.UtxoId{Hash: txID},
			Cbor: queryTestOutputCBOR(t, db, txID, 0),
		})
	}
	set := attachQueryUtxoHistory(t, ls, map[uint64][]UtxoEvent{
		100: {{Added: outs}},
	})
	var bodyReads atomic.Int32
	ls.config.UtxoSet = bodyCountingIndex{UtxoSetWriter: set, bodyReads: &bodyReads}
	t.Cleanup(func() { ls.config.UtxoSet = set })

	var patterns []models.UtxoAddressPattern
	for _, a := range addrs[:2] {
		p, err := models.ExactUtxoAddressPattern(a)
		require.NoError(t, err)
		patterns = append(patterns, p)
	}
	patterns = append(patterns, models.UtxoAddressPattern{PaymentPart: payment})
	page, err := ls.UtxosByAddressBoundedPage(
		t.Context(),
		&models.UtxoWithOrderingQuery{AddressPatterns: patterns, Limit: 10},
		0, 0,
	)
	require.NoError(t, err)
	require.Len(t, page.Utxos, 3, "each output is returned once")
	require.Equal(
		t, int32(1), bodyReads.Load(),
		"patterns sharing one index body read its rows once",
	)
}

// liveScanCountingSet passes a live set through, counting the walks of every
// live output and the index bodies indexed reads open. With notIndexed set,
// it reports an output index that is not built yet.
type liveScanCountingSet struct {
	UtxoSetWriter
	scans      *atomic.Int32
	bodyReads  *atomic.Int32
	notIndexed bool
}

func (s liveScanCountingSet) EachUtxo(
	fn func(txID []byte, index uint32, cbor []byte) error,
) error {
	s.scans.Add(1)
	return s.UtxoSetWriter.(UtxoSetIterator).EachUtxo(fn)
}

func (s liveScanCountingSet) AddressIndexed() (bool, error) {
	if s.notIndexed {
		return false, nil
	}
	return s.UtxoSetWriter.(UtxoSetIndex).AddressIndexed()
}

func (s liveScanCountingSet) EachIndexedUtxo(
	bodies [][]byte,
	after *models.UtxoId,
	fn func(txID []byte, index uint32, cbor []byte) (bool, error),
) error {
	s.bodyReads.Add(int32(len(bodies)))
	return s.UtxoSetWriter.(UtxoSetIndex).EachIndexedUtxo(bodies, after, fn)
}

func (s liveScanCountingSet) EachUtxoAfter(
	after *models.UtxoId,
	fn func(txID []byte, index uint32, cbor []byte) (bool, error),
) error {
	s.scans.Add(1)
	return s.UtxoSetWriter.(UtxoSetIndex).EachUtxoAfter(after, fn)
}

func (s liveScanCountingSet) UtxoSetAt(
	point ocommon.Point,
) (UtxoSetView, error) {
	return s.UtxoSetWriter.(UtxoSetHistory).UtxoSetAt(point)
}

// unpinnedAddressFixture seeds a live set holding outputs of a wallet, of a
// sibling sharing its payment credential, and of an unrelated address, and
// returns the ledger, the set and the wallet.
func unpinnedAddressFixture(
	t *testing.T,
) (*LedgerState, UtxoSetWriter, lcommon.Address, func(byte, uint64)) {
	t.Helper()
	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	tip := ocommon.NewPoint(1_000, repeatedBytes(32, 0x0B))
	require.NoError(t, db.SetTip(ochainsync.Tip{Point: tip}, nil))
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
	var outs []UtxoOutput
	for i, a := range []lcommon.Address{
		wallet, baseAddr(0xB1, 0xC2), baseAddr(0xB2, 0xC1), wallet,
	} {
		txID := seedAddressUtxoAt(
			t, db, a, byte(0x51+i), uint64(i+1)*1_000_000,
		)
		outs = append(outs, UtxoOutput{
			Ref:  models.UtxoId{Hash: txID},
			Cbor: queryTestOutputCBOR(t, db, txID, 0),
		})
	}
	set := attachQueryUtxoHistory(t, ls, map[uint64][]UtxoEvent{
		100: {{Added: outs}},
	})
	pay := func(txByte byte, amount uint64) {
		txID := seedAddressUtxoAt(t, db, wallet, txByte, amount)
		require.NoError(t, set.ApplyUtxoChanges(&tip, []UtxoEvent{{
			Point: tip,
			Added: []UtxoOutput{{
				Ref:  models.UtxoId{Hash: txID},
				Cbor: queryTestOutputCBOR(t, db, txID, 0),
			}},
		}}))
	}
	return ls, set, wallet, pay
}

// A query acquired at the volatile tip, with no point, reads the outputs of
// the addresses it names through the live set's output index, not by walking
// every live output, and a view answers from the snapshot it acquired.
func TestQueryShelleyUtxoByAddress_UnpinnedReadsTheOutputIndex(
	t *testing.T,
) {
	t.Parallel()

	ls, set, wallet, pay := unpinnedAddressFixture(t)
	view, err := ls.AcquireQueryView(t.Context(), QueryPoint{})
	require.NoError(t, err)
	t.Cleanup(view.Close)
	var scans, bodyReads atomic.Int32
	count := func(s UtxoSetWriter) UtxoSetWriter {
		return liveScanCountingSet{
			UtxoSetWriter: s,
			scans:         &scans,
			bodyReads:     &bodyReads,
		}
	}
	ls.utxoSetMu.Lock()
	pin := ls.utxoSetPins[view.txn]
	require.NotNil(t, pin)
	pin.set = count(pin.set)
	ls.utxoSetMu.Unlock()
	ls.config.UtxoSet = count(set)
	t.Cleanup(func() { ls.config.UtxoSet = set })

	require.ElementsMatch(
		t,
		[]uint64{1_000_000, 4_000_000},
		utxoByAddressAmounts(t, ls, wallet, QueryPoint{}),
		"the sibling sharing the wallet's index body is not the wallet's",
	)
	pay(0x5F, 5_000_000)
	result, err := ls.queryShelleyUtxoByAddress(
		[]ledger.Address{wallet}, QueryPoint{}, view.txn,
	)
	require.NoError(t, err)
	m, ok := result.([]any)[0].(map[olocalstatequery.UtxoId]ledger.
		TransactionOutput)
	require.True(t, ok)
	require.Len(
		t, m, 2,
		"the view does not see an output created after it was acquired",
	)
	require.ElementsMatch(
		t,
		[]uint64{1_000_000, 4_000_000, 5_000_000},
		utxoByAddressAmounts(t, ls, wallet, QueryPoint{}),
	)
	require.Zero(
		t, scans.Load(),
		"an unpinned address query walked the whole live UTxO set",
	)
	require.Equal(t, int32(3), bodyReads.Load())
}

// A set whose output index is still being built answers an unpinned address
// query by walking the set, with the same outputs.
func TestQueryShelleyUtxoByAddress_UnpinnedWithoutIndexWalksTheSet(
	t *testing.T,
) {
	t.Parallel()

	ls, set, wallet, _ := unpinnedAddressFixture(t)
	var scans, bodyReads atomic.Int32
	ls.config.UtxoSet = liveScanCountingSet{
		UtxoSetWriter: set,
		scans:         &scans,
		bodyReads:     &bodyReads,
		notIndexed:    true,
	}
	t.Cleanup(func() { ls.config.UtxoSet = set })

	require.ElementsMatch(
		t,
		[]uint64{1_000_000, 4_000_000},
		utxoByAddressAmounts(t, ls, wallet, QueryPoint{}),
	)
	require.Equal(t, int32(1), scans.Load())
	require.Zero(t, bodyReads.Load())
}
