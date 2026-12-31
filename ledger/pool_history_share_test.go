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
	"math/big"
	"slices"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// countingPoolHistoryReader serves a committed pool history it holds by
// pointer, so a test can change it, and counts the reads of each pool.
type countingPoolHistoryReader struct {
	mu        *sync.Mutex
	committed map[string][]PoolEvent
	pools     *[][]byte
	reads     map[string]int
	listReads int
}

func newCountingPoolHistoryReader() *countingPoolHistoryReader {
	return &countingPoolHistoryReader{
		mu:        &sync.Mutex{},
		committed: map[string][]PoolEvent{},
		pools:     &[][]byte{},
		reads:     map[string]int{},
	}
}

func (*countingPoolHistoryReader) PoolHistoryLoaded() (bool, error) {
	return true, nil
}

func (r *countingPoolHistoryReader) PoolHistory(
	pool []byte,
) ([]PoolEvent, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads[string(pool)]++
	return slices.Clone(r.committed[string(pool)]), nil
}

func (r *countingPoolHistoryReader) PoolHistoryPools() ([][]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.listReads++
	return slices.Clone(*r.pools), nil
}

func (r *countingPoolHistoryReader) add(pool []byte, events ...PoolEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.committed[string(pool)]; !ok {
		*r.pools = append(*r.pools, bytes.Clone(pool))
	}
	r.committed[string(pool)] = append(r.committed[string(pool)], events...)
	slices.SortFunc(r.committed[string(pool)], comparePoolEvents)
}

func (r *countingPoolHistoryReader) readsOf(pool []byte) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reads[string(pool)]
}

// poolEventApplier is a live set that applies the pool events of a batch to
// a countingPoolHistoryReader.
type poolEventApplier struct {
	r *countingPoolHistoryReader
}

func (poolEventApplier) ApplyUtxoChanges(
	*ocommon.Point,
	[]UtxoEvent,
) error {
	return nil
}

func (a poolEventApplier) ApplyLedgerChanges(
	_ *ocommon.Point,
	lc LedgerChanges,
) error {
	for _, c := range lc.PoolEvents {
		a.r.add(c.Pool, c.Event)
	}
	return nil
}

// TestPoolBookShareReadsCommittedHistoryOnce models one transaction's
// validation of a re-registration of a pool with 3000 committed and 500
// staged registrations, as Musashi's endorser block at slot 3705062 carried:
// the pool's state, its registration in effect, its deposit and the VRF and
// BLS key checks each read the pool book. Each read used to read and decode
// the pool's whole committed history, so a 3023-transaction block took
// sixteen minutes to apply. The reads of one view now read it once, and
// each returns what a book that reads the set alone returns, also after
// more events are staged between the reads.
func TestPoolBookShareReadsCommittedHistoryOnce(t *testing.T) {
	t.Parallel()
	const (
		committed  = 3000
		staged     = 500
		otherPools = 200
		reads      = 8
	)
	hot := testPoolKey(0)
	r := newCountingPoolHistoryReader()
	for i := range committed {
		n := uint64(i) //nolint:gosec // i >= 0
		r.add(hot, PoolEvent{
			Slot:         100 + n/50,
			Position:     PoolEventPosition(uint32(n%50), 0),
			Registration: testPoolRegistration(0xaa, n),
		})
	}
	for i := 1; i <= otherPools; i++ {
		n := uint64(i) //nolint:gosec // i > 0
		r.add(testPoolKey(i), PoolEvent{
			Slot: n, Registration: testPoolRegistration(1, n),
		})
	}
	txn := &overlayTxn{}
	batch := &utxoSetBatch{txn: txn, seq: 1}
	ls := &LedgerState{
		utxoSetBatches: map[ledgerdb.Txn]*utxoSetBatch{txn: batch},
	}
	stage := func(n uint64) {
		ls.stagePoolEvent(txn, hot, PoolEvent{
			Slot:         10_000 + n/50,
			Position:     PoolEventPosition(uint32(n%50), 0),
			Registration: testPoolRegistration(0xaa, committed+n),
		})
	}
	for i := range staged {
		stage(uint64(i)) //nolint:gosec // i >= 0
	}
	share := newPoolHistoryShare(txn)
	shared := func() *poolBook {
		return &poolBook{ls: ls, txn: txn, hist: r, lister: r, share: share}
	}
	alone := func() *poolBook {
		return &poolBook{ls: ls, txn: txn, hist: r, lister: r}
	}
	all := func(b *poolBook) map[string][]PoolEvent {
		out := map[string][]PoolEvent{}
		require.NoError(t, b.withEvents(
			func(pool []byte, events []PoolEvent) error {
				out[string(pool)] = events
				return nil
			},
		))
		return out
	}
	for i := range reads {
		if i == reads/2 {
			stage(staged)
		}
		got, err := shared().events(hot)
		require.NoError(t, err)
		want, err := alone().events(hot)
		require.NoError(t, err)
		require.Equal(t, want, got, "read %d", i)
		require.Equal(t, all(alone()), all(shared()), "read %d", i)
	}
	// The staged registrations and the one staged halfway.
	want := committed + staged + 1
	events, err := shared().events(hot)
	require.NoError(t, err)
	require.Len(t, events, want)
	// The books that read alone read it twice per round; the shared ones
	// read it once in all.
	require.Equal(t, 2*reads+1, r.readsOf(hot),
		"the shared books read the committed history once")
}

// TestPoolBookShareSeesABatchAppliedBetweenReads requires a read after a
// batch is applied to the set and dropped from the staged batches to see its
// events: the history kept from before the apply holds neither them nor
// does the later read's staged batches.
func TestPoolBookShareSeesABatchAppliedBetweenReads(t *testing.T) {
	t.Parallel()
	hot := testPoolKey(0)
	r := newCountingPoolHistoryReader()
	r.add(
		hot,
		PoolEvent{Slot: 100, Registration: testPoolRegistration(0xaa, 0)},
	)
	txn := &overlayTxn{}
	batch := &utxoSetBatch{txn: txn, seq: 1}
	ls := &LedgerState{
		utxoSetBatches: map[ledgerdb.Txn]*utxoSetBatch{txn: batch},
		config: LedgerStateConfig{
			UtxoSet: poolEventApplier{r: r},
			Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	ls.stagePoolEvent(txn, hot, PoolEvent{
		Slot: 200, Registration: testPoolRegistration(0xbb, 1),
	})
	share := newPoolHistoryShare(txn)
	book := func() *poolBook {
		return &poolBook{ls: ls, txn: txn, hist: r, lister: r, share: share}
	}
	events, err := book().events(hot)
	require.NoError(t, err)
	require.Len(t, events, 2, "the staged registration over the committed one")

	require.Nil(t, ls.applyAndForgetUtxoSet(batch))
	require.Empty(t, ls.utxoSetBatches, "the apply drops the batch")

	events, err = book().events(hot)
	require.NoError(t, err)
	require.Len(t, events, 2, "the applied registration is committed now")
	require.Equal(t, uint64(200), events[1].Slot)
	require.Equal(t, 2, r.readsOf(hot), "the apply makes the share read again")
}

// TestLedgerViewPoolReadsShareCommittedHistory requires the pool reads a
// LedgerView makes through the ledger's LedgerDB, as the era rules make them
// for a pool registration, to share one committed history read, and to
// answer as a fresh view does.
func TestLedgerViewPoolReadsShareCommittedHistory(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	ls := &LedgerState{
		db: db,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)

	poolKeyHash := lcommon.PoolKeyHash(
		lcommon.NewBlake2b224(bytes.Repeat([]byte{0xc1}, 28)),
	)
	registrationCert := func(seed byte) *lcommon.PoolRegistrationCertificate {
		return &lcommon.PoolRegistrationCertificate{
			CertType: uint(lcommon.CertificateTypePoolRegistration),
			Operator: poolKeyHash,
			VrfKeyHash: lcommon.VrfKeyHash(
				lcommon.NewBlake2b256([]byte{seed, 0x02}),
			),
			Pledge: 1_000_000,
			Cost:   340_000_000,
			Margin: cbor.Rat{Rat: big.NewRat(1, 20)},
			RewardAccount: lcommon.AddrKeyHash(
				lcommon.NewBlake2b224([]byte{seed, 0x03}),
			),
		}
	}
	for i := byte(1); i <= 4; i++ {
		input, err := mockledger.NewSimpleTransactionInput(
			bytes.Repeat([]byte{i}, lcommon.Blake2b256Size), 0,
		)
		require.NoError(t, err)
		output, err := mockledger.NewTransactionOutputBuilder().
			WithAddress("addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd").
			WithLovelace(1_000_000).
			Build()
		require.NoError(t, err)
		txBuilder := mockledger.NewTransactionBuilder()
		txBuilder.WithId(bytes.Repeat([]byte{i}, lcommon.Blake2b256Size))
		txBuilder.WithType(gledger.TxTypeDijkstra)
		txBuilder.WithValid(true)
		txBuilder.WithInputs(input)
		txBuilder.WithOutputs(output)
		txBuilder.WithCertificates(registrationCert(i))
		tx, err := txBuilder.Build()
		require.NoError(t, err)
		fxApplyTx(t, db, tx, ocommon.Point{
			Slot: uint64(i),
			Hash: bytes.Repeat([]byte{i}, lcommon.Blake2b256Size),
		}, 0, map[int]uint64{0: 500_000_000})
	}

	read := func(lv *LedgerView) (*lcommon.PoolRegistrationCertificate, bool) {
		reg, _, err := lv.PoolCurrentState(poolKeyHash)
		require.NoError(t, err)
		_, _, err = lv.PoolCurrentState(poolKeyHash)
		require.NoError(t, err)
		inUse, owner, err := lv.IsVrfKeyInUse(
			lcommon.NewBlake2b256([]byte{4, 0x02}),
		)
		require.NoError(t, err)
		require.True(t, inUse)
		require.Equal(t, poolKeyHash, owner)
		return reg, inUse
	}
	lv := (&LedgerView{ls: ls}).sharePoolHistory()
	reg, _ := read(lv)
	require.NotNil(t, reg)
	require.NotNil(t, lv.poolShare, "the view's reads keep a share")
	lv.poolShare.mu.Lock()
	kept, ok := lv.poolShare.pools[string(poolKeyHash[:])]
	lv.poolShare.mu.Unlock()
	require.True(t, ok, "the pool book reads took the view's share")
	require.Len(t, kept, 4, "the four committed registrations")

	alone := &LedgerView{ls: ls}
	fresh, _ := read(alone)
	require.Equal(t, fresh, reg)
	require.Nil(t, alone.poolShare, "a view shares only when asked to")
}

// TestEndorserBlockValidationSharesPoolHistory requires the view each
// endorser block transaction is validated against to share its pool
// histories, as the 3023-transaction Musashi block needed.
func TestEndorserBlockValidationSharesPoolHistory(t *testing.T) {
	t.Parallel()
	ls, db := newLeiosApplyTestLedger(t)
	var views, sharing int
	validate := func(
		_ lcommon.Transaction,
		_ uint64,
		state lcommon.LedgerState,
		_ lcommon.ProtocolParameters,
	) error {
		views++
		if lv, ok := state.(*LedgerView); ok && lv.poolShare != nil {
			sharing++
		}
		return nil
	}
	ls.currentEra.ValidateTxFunc = validate
	ls.activeEras[0].ValidateTxFunc = validate
	ls.publishSnapshotsLocked()
	raw, _ := leiosApplyTestProducerTx(t, 0xe1)
	applied, err := leiosApplyTestApplyEndorserBlock(
		t, ls, db, leiosApplyTestRankingPoint(0x41), 1, 930,
		leiosApplyTestEbHash(0xe2), raw,
	)
	require.NoError(t, err)
	require.Equal(t, 1, applied)
	require.Equal(t, 1, views)
	require.Equal(t, 1, sharing, "the transaction's view shares pool histories")
}

func TestPoolBookShareCachesNamesAndRefreshesScope(t *testing.T) {
	t.Parallel()
	r := newCountingPoolHistoryReader()
	first := testPoolKey(1)
	second := testPoolKey(2)
	r.add(first)
	txn := &overlayTxn{}
	batch := &utxoSetBatch{txn: txn, seq: 1}
	ls := &LedgerState{
		utxoSetBatches: map[ledgerdb.Txn]*utxoSetBatch{txn: batch},
		config: LedgerStateConfig{
			UtxoSet: poolEventApplier{r: r},
			Logger:  slog.New(slog.DiscardHandler),
		},
	}
	share := newPoolHistoryShare(txn)
	book := func() *poolBook { return &poolBook{ls: ls, txn: txn, hist: r, lister: r, share: share} }
	names, err := book().pools()
	require.NoError(t, err)
	require.Equal(t, [][]byte{first}, names)
	names[0][0] ^= 0xff
	ls.stagePoolEvent(
		txn,
		second,
		PoolEvent{Slot: 200, Registration: testPoolRegistration(0xbb, 1)},
	)
	names, err = book().pools()
	require.NoError(t, err)
	require.Equal(t, [][]byte{first, second}, names)
	require.Equal(t, 1, r.listReads)
	require.Nil(t, ls.applyAndForgetUtxoSet(batch))
	names, err = book().pools()
	require.NoError(t, err)
	require.Equal(t, [][]byte{first, second}, names)
	require.Equal(t, 2, r.listReads)
	other := newCountingPoolHistoryReader()
	other.add(second)
	names, err = (&poolBook{ls: ls, txn: txn, hist: other, lister: other, share: share}).pools()
	require.NoError(t, err)
	require.Equal(t, [][]byte{second}, names)
	require.Equal(t, 1, other.listReads)
}

func TestReusableValidationSessionSharesPoolHistory(t *testing.T) {
	t.Parallel()
	ls := newValiditySlotTestLedger(t)
	var seen []*poolHistoryShare
	ls.currentEra.ValidateTxFunc = func(_ lcommon.Transaction, _ uint64, state lcommon.LedgerState, _ lcommon.ProtocolParameters) error {
		view, ok := state.(*LedgerView)
		require.True(t, ok)
		require.NotNil(t, view.poolShare)
		require.Equal(t, view.txn, view.poolShare.txn)
		seen = append(seen, view.poolShare)
		return nil
	}
	ls.publishSnapshotsLocked()
	for range 2 {
		require.NoError(
			t,
			ls.WithMempoolTxValidationSession(
				context.Background(),
				func(validate func(lcommon.Transaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo, *utxoref.StateOverlay) error, _ func() bool, _ func(func() error) (bool, error)) error {
					for range 2 {
						if err := validate(validitySlotTestTx(0, 0), nil, nil, nil); err != nil {
							return err
						}
					}
					return nil
				},
			),
		)
	}
	require.Len(t, seen, 4)
	require.Same(t, seen[0], seen[1])
	require.Same(t, seen[2], seen[3])
	require.NotSame(t, seen[0], seen[2])
}
