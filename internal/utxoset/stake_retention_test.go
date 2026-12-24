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

package utxoset_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/stakeproof"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestRetainStakeDistributions(t *testing.T) {
	t.Parallel()
	for _, retain := range []bool{false, true} {
		cfg := utxoset.Config{
			Dir:                      t.TempDir(),
			RetainStakeDistributions: retain,
		}
		s, err := utxoset.Open(cfg)
		require.NoError(t, err)
		apply := func(slot uint64, ops ...ledger.SnapshotChange) {
			pt := common.NewPoint(slot, bytes.Repeat([]byte{byte(slot)}, 32))
			require.NoError(
				t,
				s.ApplyLedgerChanges(&pt, ledger.LedgerChanges{Snapshots: ops}),
			)
		}
		save := ledger.SnapshotChange{
			Kind: ledger.SnapshotSave,
			Snapshot: &models.PoolStakeSnapshot{
				PoolKeyHash: bytes.Repeat(
					[]byte{1},
					28,
				), Epoch: 9, SnapshotType: "mark", TotalStake: 2,
			},
		}
		apply(100, save)
		apply(
			101,
			ledger.SnapshotChange{
				Kind:  ledger.SnapshotDeleteBeforeEpoch,
				Epoch: 100,
			},
		)
		require.NoError(t, s.Close())
		s, err = utxoset.Open(cfg)
		require.NoError(t, err)
		rows, err := s.PoolStakeSnapshots(9, "mark", 0)
		require.NoError(t, err)
		require.Equal(t, retain, len(rows) == 1)
		apply(
			102,
			ledger.SnapshotChange{
				Kind:  ledger.SnapshotDeleteForEpoch,
				Epoch: 9,
				Type:  "mark",
			},
		)
		rows, err = s.PoolStakeSnapshots(9, "mark", 0)
		require.NoError(t, err)
		require.Empty(t, rows)
		require.NoError(t, s.Close())
	}
}

func stakeMark(b *testing.B) stakeproof.Distribution {
	path := os.Getenv("DINGO_STAKE_MARK")
	if path == "" {
		b.Skip("set DINGO_STAKE_MARK to the JSON distribution")
	}
	raw, err := os.ReadFile(path)
	require.NoError(b, err)
	var mark stakeproof.Distribution
	require.NoError(b, json.Unmarshal(raw, &mark))
	require.NoError(b, mark.Verify(mark.Root))
	return mark
}

func poolChanges(mark stakeproof.Distribution) []ledger.SnapshotChange {
	ops := make([]ledger.SnapshotChange, len(mark.Entries))
	for i, e := range mark.Entries {
		ops[i] = ledger.SnapshotChange{
			Kind: ledger.SnapshotSave,
			Snapshot: &models.PoolStakeSnapshot{
				PoolKeyHash:        e.Pool[:],
				TotalStake:         types.Uint64(e.Stake),
				SnapshotType:       "mark",
				CalculationVersion: models.RewardStakeCalculationVersion,
			},
		}
	}
	return ops
}

// BenchmarkStakeRetention reuses the captured pool sizes and balances to
// isolate the commit and prune work, without networking or block validation.
func BenchmarkStakeRetention(b *testing.B) {
	mark := stakeMark(b)
	for _, keep := range []bool{false, true} {
		b.Run(fmt.Sprintf("retain=%t", keep), func(b *testing.B) {
			dir := b.TempDir()
			cfg := utxoset.Config{Dir: dir, RetainStakeDistributions: keep}
			s, err := utxoset.Open(cfg)
			require.NoError(b, err)
			ops := poolChanges(mark)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				epoch := mark.Epoch + uint64(i)
				slot := mark.Boundary + uint64(i)*432000
				for _, o := range ops {
					o.Snapshot.Epoch = epoch
					o.Snapshot.CapturedSlot = slot - 1
				}
				pt := common.NewPoint(slot, bytes.Repeat([]byte{byte(i)}, 32))
				require.NoError(
					b,
					s.ApplyLedgerChanges(
						&pt,
						ledger.LedgerChanges{Snapshots: ops},
					),
				)
				require.NoError(
					b,
					s.ApplyLedgerChanges(nil, ledger.LedgerChanges{
						Snapshots: []ledger.SnapshotChange{
							{
								Kind:  ledger.SnapshotDeleteBeforeEpoch,
								Epoch: epoch - 3,
							},
						},
					}),
				)
			}
			b.StopTimer()
			require.NoError(b, s.Close())
			s, err = utxoset.Open(cfg)
			require.NoError(b, err)
			defer s.Close()
			rows, err := s.PoolStakeSnapshots(mark.Epoch, "mark", 0)
			require.NoError(b, err)
			require.Equal(b, keep || b.N <= 4, len(rows) == len(ops))
			var total int64
			var count int
			require.NoError(b, s.WithStore(func(store *badgerutxo.Store) error {
				return store.EachSnapshot(
					func(row badgerutxo.SnapshotRow) error {
						// tag + epoch + type length + type + pool hash
						total += int64(
							10 + len(row.Type) + len(row.Pool) + len(row.Value),
						)
						count++
						return nil
					},
				)
			}))
			b.ReportMetric(float64(total), "live-B")
			b.ReportMetric(float64(count), "rows")
		})
	}
}

func TestRetainedSnapshotsFollowRollback(t *testing.T) {
	t.Parallel()
	set, err := utxoset.Open(utxoset.Config{
		Dir: t.TempDir(), RetainStakeDistributions: true,
	})
	require.NoError(t, err)
	defer set.Close()
	for _, epoch := range []uint64{9, 10} {
		pt := slotPoint(epoch * 100)
		require.NoError(t, set.ApplyLedgerChanges(&pt, ledger.LedgerChanges{
			Epochs: []models.Epoch{
				{EpochId: epoch, StartSlot: pt.Slot, LengthInSlots: 100},
			},
			Snapshots: []ledger.SnapshotChange{
				{Kind: ledger.SnapshotSave, Snapshot: &models.PoolStakeSnapshot{
					PoolKeyHash: bytes.Repeat(
						[]byte{1},
						28,
					), Epoch: epoch, SnapshotType: "mark",
					TotalStake: 2, CapturedSlot: pt.Slot - 1,
				}},
			},
		}))
	}
	require.NoError(t, set.RollbackTo(slotPoint(900)))
	rows, err := set.PoolStakeSnapshots(10, "mark", 0)
	require.NoError(t, err)
	require.Empty(t, rows)
	rows, err = set.PoolStakeSnapshots(9, "mark", 0)
	require.NoError(t, err)
	require.Len(t, rows, 1)
}

// BenchmarkStakeSync measures the store side of replay, one commit per
// block. The pre-Shelley UTxO set is unavailable, so omit spends of those
// outputs. Both runs start with an identical snapshot due for cleanup.
func BenchmarkStakeSync(b *testing.B) {
	mark := stakeMark(b)
	require.Equal(b, uint64(209), mark.Epoch)
	dir := os.Getenv("DINGO_STAKE_DATA")
	if dir == "" {
		b.Skip("set DINGO_STAKE_DATA to the mainnet corpus directory")
	}
	f, err := os.Open(filepath.Join(dir, "208.bin"))
	require.NoError(b, err)
	defer f.Close()
	type ref struct {
		tx    stakeproof.Hash
		index uint32
	}
	live := make(map[ref]bool)
	var blocks [][]ledger.UtxoEvent
	var tip common.Point
	for {
		var n uint32
		require.NoError(b, binary.Read(f, binary.BigEndian, &n))
		require.LessOrEqual(b, n, uint32(2<<20))
		raw := make([]byte, n)
		_, err := io.ReadFull(f, raw)
		require.NoError(b, err)
		block, err := gledger.NewBlockFromCbor(gledger.BlockTypeShelley, raw)
		require.NoError(b, err)
		tip = common.NewPoint(block.SlotNumber(), block.Hash().Bytes())
		if tip.Slot >= mark.Boundary {
			break
		}
		var events []ledger.UtxoEvent
		for i, tx := range block.Transactions() {
			evt := ledger.UtxoEvent{
				Point: tip, Cause: ledger.UtxoChangeTransaction, TxIndex: uint32(i),
			}
			for _, in := range tx.Consumed() {
				key := ref{in.Id(), in.Index()}
				if live[key] {
					delete(live, key)
					evt.Removed = append(evt.Removed, models.UtxoId{
						Hash: key.tx.Bytes(), Idx: key.index,
					})
				}
			}
			for _, out := range tx.Produced() {
				key := ref{out.Id.Id(), out.Id.Index()}
				live[key] = true
				evt.Added = append(evt.Added, ledger.UtxoOutput{
					Ref:  models.UtxoId{Hash: key.tx.Bytes(), Idx: key.index},
					Cbor: out.Output.Cbor(),
				})
			}
			events = append(events, evt)
		}
		if len(events) == 0 {
			events = append(events, ledger.UtxoEvent{Point: tip})
		}
		blocks = append(blocks, events)
	}
	require.Len(b, blocks, 21556)
	old, current := poolChanges(mark), poolChanges(mark)
	for i := range old {
		old[i].Snapshot.Epoch = mark.Epoch - 4
		current[i].Snapshot.Epoch = mark.Epoch
		current[i].Snapshot.CapturedSlot = mark.Boundary - 1
	}
	prune := ledger.LedgerChanges{Snapshots: []ledger.SnapshotChange{{
		Kind: ledger.SnapshotDeleteBeforeEpoch, Epoch: mark.Epoch - 3,
	}}}
	for _, keep := range []bool{false, true} {
		b.Run(fmt.Sprintf("retain=%t", keep), func(b *testing.B) {
			b.ReportAllocs()
			b.StopTimer()
			for range b.N {
				s, err := utxoset.Open(utxoset.Config{
					Dir: b.TempDir(), RetainStakeDistributions: keep,
				})
				require.NoError(b, err)
				require.NoError(
					b,
					s.ApplyLedgerChanges(
						nil,
						ledger.LedgerChanges{Snapshots: old},
					),
				)
				b.StartTimer()
				for _, events := range blocks {
					if err := s.ApplyUtxoChanges(&events[0].Point, events); err != nil {
						b.Fatal(err)
					}
				}
				require.NoError(
					b,
					s.ApplyLedgerChanges(
						&tip,
						ledger.LedgerChanges{Snapshots: current},
					),
				)
				require.NoError(b, s.ApplyLedgerChanges(nil, prune))
				b.StopTimer()
				rows, err := s.PoolStakeSnapshots(mark.Epoch-4, "mark", 0)
				require.NoError(b, err)
				require.Equal(b, keep, len(rows) == len(old))
				require.NoError(b, s.Close())
			}
			b.ReportMetric(float64(len(blocks)), "blocks/op")
		})
	}
}
