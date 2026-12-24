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
	"errors"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/eras"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// commitDuringReadSet is a live UTxO set, and every snapshot of it, that
// runs onRead once, when armed, as a read of its outputs starts: the ledger
// committing a block while a query is reading.
type commitDuringReadSet struct {
	*querySnapshotSet
	mu     *sync.Mutex
	armed  *atomic.Bool
	onRead *func()
}

func newCommitDuringReadSet(outputs committedUtxoSet) *commitDuringReadSet {
	return &commitDuringReadSet{
		querySnapshotSet: &querySnapshotSet{
			committedUtxoSet: outputs,
			epochs: []models.Epoch{{
				EraId:         eras.ConwayEraDesc.Id,
				SlotLength:    1000,
				LengthInSlots: 1000,
			}},
			releases: &atomic.Int64{},
		},
		mu:     &sync.Mutex{},
		armed:  &atomic.Bool{},
		onRead: new(func()),
	}
}

func (s *commitDuringReadSet) read() {
	if s.armed.CompareAndSwap(true, false) {
		(*s.onRead)()
	}
}

func (s *commitDuringReadSet) outputs() committedUtxoSet {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.committedUtxoSet)
}

func (s *commitDuringReadSet) Get(
	txID []byte,
	index uint32,
) ([]byte, bool, error) {
	outputs := s.outputs()
	s.read()
	c, ok := outputs[string(txID)+string(rune(index))]
	return c, ok, nil
}

func (s *commitDuringReadSet) ApplyUtxoChanges(
	tip *ocommon.Point,
	changes []UtxoEvent,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.querySnapshotSet.ApplyUtxoChanges(tip, changes)
}

func (s *commitDuringReadSet) SnapshotUtxoSet() (UtxoSetWriter, func(), error) {
	s.mu.Lock()
	view, release, err := s.querySnapshotSet.SnapshotUtxoSet()
	s.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	snap, ok := view.(*querySnapshotSet)
	if !ok {
		return nil, nil, errors.New("snapshot is not a querySnapshotSet")
	}
	return &commitDuringReadSet{
		querySnapshotSet: snap,
		mu:               &sync.Mutex{},
		armed:            s.armed,
		onRead:           s.onRead,
	}, release, nil
}

func (*commitDuringReadSet) AddressIndexed() (bool, error) { return true, nil }

func (s *commitDuringReadSet) EachIndexedUtxo(
	_ [][]byte,
	after *models.UtxoId,
	fn func([]byte, uint32, []byte) (bool, error),
) error {
	return s.EachUtxoAfter(after, fn)
}

// EachUtxoAfter walks the outputs as they stood when the walk started, as a
// store iterator over one snapshot does.
func (s *commitDuringReadSet) EachUtxoAfter(
	after *models.UtxoId,
	fn func([]byte, uint32, []byte) (bool, error),
) error {
	outputs := s.outputs()
	s.read()
	for key, c := range outputs {
		id := []byte(key[:32])
		idx := uint32(key[32])
		if !overlayAfter(utxoSetKey(id, idx), after) {
			continue
		}
		if stop, err := fn(id, idx, c); err != nil || stop {
			return err
		}
	}
	return nil
}

// A block the ledger commits while a UTxO RPC read of the live set is under
// way must be in both the outputs and the tip returned, or in neither: the
// tip names the state the outputs were read from.
func TestLiveUtxoReadsReturnTheTipOfTheirState(t *testing.T) {
	t.Parallel()
	reads := map[string]func(
		context.Context, *LedgerState, []byte,
	) (bool, ochainsync.Tip, error){
		"UtxosByRefsBounded": func(
			ctx context.Context, ls *LedgerState, id []byte,
		) (bool, ochainsync.Tip, error) {
			utxos, tip, err := ls.UtxosByRefsBounded(
				ctx, []models.UtxoId{{Hash: id, Idx: 0}}, 0,
			)
			return len(utxos) == 1, tip, err
		},
		"UtxosByAddressBoundedPageAtTip": func(
			ctx context.Context, ls *LedgerState, id []byte,
		) (bool, ochainsync.Tip, error) {
			page, tip, err := ls.UtxosByAddressBoundedPageAtTip(
				ctx,
				&models.UtxoWithOrderingQuery{MatchAllAddresses: true, Limit: 10},
				0, 0,
			)
			for _, u := range page.Utxos {
				if bytes.Equal(u.TxId, id) {
					return true, tip, err
				}
			}
			return false, tip, err
		},
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ls, db := newDiskTestLedger(t)
			id := seedBabbageUtxo(
				t, db, 0x73, 0, queryViewTestAddress(t), 2_000_000,
			)
			row, err := ls.UtxoByRef(id, 0)
			require.NoError(t, err)
			set := newCommitDuringReadSet(committedUtxoSet{
				string(id) + string(rune(0)): bytes.Clone(row.Cbor),
			})
			ls.config.UtxoSet = set

			oldTip := ochainsync.Tip{
				Point:       ocommon.NewPoint(100, bytes.Repeat([]byte{0xaa}, 32)),
				BlockNumber: 10,
			}
			newTip := ochainsync.Tip{
				Point:       ocommon.NewPoint(101, bytes.Repeat([]byte{0xbb}, 32)),
				BlockNumber: 11,
			}
			// commitTip commits a block's tip, and the removal of the output
			// when spend is set, then publishes it as block processing does.
			commitTip := func(tip ochainsync.Tip, spend bool, committed func()) error {
				err := db.Transaction(context.Background(), true).Do(
					func(txn *database.Txn) error {
						if committed != nil {
							txn.AfterCommit(committed)
						}
						if err := ls.ledgerDB().SetTip(tip, txn); err != nil {
							return err
						}
						if spend {
							ls.stageUtxoSet(txn, &tip.Point, UtxoEvent{
								Removed: []models.UtxoId{{Hash: id, Idx: 0}},
							})
						}
						return nil
					},
				)
				return err
			}
			publish := func(tip ochainsync.Tip) {
				ls.Lock()
				ls.currentTip = tip
				ls.publishSnapshotsLocked()
				ls.Unlock()
			}
			require.NoError(t, commitTip(oldTip, false, nil))
			publish(oldTip)

			done := make(chan error, 1)
			*set.onRead = func() {
				published := make(chan struct{})
				go func() {
					done <- commitTip(newTip, true, func() {
						publish(newTip)
						close(published)
					})
				}()
				testutil.RequireReceive(
					t, published, 5*time.Second, "block committed",
				)
			}
			set.armed.Store(true)

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			holds, tip, err := read(ctx, ls, id)
			require.NoError(t, err)
			require.False(t, set.armed.Load(), "the block was not committed")
			require.NoError(t, testutil.RequireReceive(
				t, done, 5*time.Second, "block commit",
			))
			if holds {
				require.Equal(
					t, oldTip, tip,
					"the tip names a block whose spend the outputs do not show",
				)
			} else {
				require.Equal(t, newTip, tip)
			}

			holds, tip, err = read(ctx, ls, id)
			require.NoError(t, err)
			require.False(t, holds, "the committed block spent the output")
			require.Equal(t, newTip, tip)
		})
	}
}

// A block committed after a live UTxO read opened its snapshot, and before it
// reads a ref the block spends, must not reach the outputs: the tip returned
// names the state before the block, so the outputs must show that state too.
func TestLiveUtxoReadsDoNotSeeABlockCommittedAfterTheirTip(t *testing.T) {
	t.Parallel()
	ls, db := newDiskTestLedger(t)
	first := seedBabbageUtxo(
		t, db, 0x74, 0, queryViewTestAddress(t), 2_000_000,
	)
	second := seedBabbageUtxo(
		t, db, 0x75, 0, queryViewTestAddress(t), 3_000_000,
	)
	outputs := committedUtxoSet{}
	for _, id := range [][]byte{first, second} {
		row, err := ls.UtxoByRef(id, 0)
		require.NoError(t, err)
		outputs[string(id)+string(rune(0))] = bytes.Clone(row.Cbor)
	}
	set := newCommitDuringReadSet(outputs)
	ls.config.UtxoSet = set

	oldTip := ochainsync.Tip{
		Point:       ocommon.NewPoint(100, bytes.Repeat([]byte{0xaa}, 32)),
		BlockNumber: 10,
	}
	newTip := ochainsync.Tip{
		Point:       ocommon.NewPoint(101, bytes.Repeat([]byte{0xbb}, 32)),
		BlockNumber: 11,
	}
	commitTip := func(tip ochainsync.Tip, spend bool, committed func()) error {
		return db.Transaction(context.Background(), true).Do(
			func(txn *database.Txn) error {
				if committed != nil {
					txn.AfterCommit(committed)
				}
				if err := ls.ledgerDB().SetTip(tip, txn); err != nil {
					return err
				}
				if spend {
					ls.stageUtxoSet(txn, &tip.Point, UtxoEvent{
						Removed: []models.UtxoId{{Hash: second, Idx: 0}},
					})
				}
				return nil
			},
		)
	}
	publish := func(tip ochainsync.Tip) {
		ls.Lock()
		ls.currentTip = tip
		ls.publishSnapshotsLocked()
		ls.Unlock()
	}
	require.NoError(t, commitTip(oldTip, false, nil))
	publish(oldTip)

	// The block commits while the first ref is read, so the second ref is
	// read after it.
	done := make(chan error, 1)
	*set.onRead = func() {
		published := make(chan struct{})
		go func() {
			done <- commitTip(newTip, true, func() {
				publish(newTip)
				close(published)
			})
		}()
		testutil.RequireReceive(t, published, 5*time.Second, "block committed")
	}
	set.armed.Store(true)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	refs := []models.UtxoId{{Hash: first, Idx: 0}, {Hash: second, Idx: 0}}
	utxos, tip, err := ls.UtxosByRefsBounded(ctx, refs, 0)
	require.NoError(t, err)
	require.False(t, set.armed.Load(), "the block was not committed")
	require.NoError(t, testutil.RequireReceive(
		t, done, 5*time.Second, "block commit",
	))
	if len(utxos) == len(refs) {
		require.Equal(t, oldTip, tip)
	} else {
		require.Equal(
			t, newTip, tip,
			"the outputs show the spend of a block the tip does not name",
		)
	}
}
