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

package stakeproof

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	"github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

type interval struct {
	file                 string
	startSlot, endSlot   uint64
	start, end, checksum string
}

var shelley = interval{
	"208.bin", 4492800, 4924800,
	"aa83acbf5904c0edfe4d79b3689d3d00fcfc553cf360fd2229b98d464c28e9de",
	"cf8c63a909d91776e27f7d05457e823a9dba606a7ab499ac435e7904ee70d7c8",
	"32c4a53e17f1689af7a21d290680549e885e6141756bc02ef3b99c9be9f43be7",
}

var conwayRange = interval{
	"555.bin", 154396838, 154828819,
	"ecac82aefcbb0cd76277e92b976f11a04abfab66ccd4cca24194dc141cba5725",
	"efa3fce1c866777e7f5b42236e1b0a03ed3a6204d4aa23db54f669f67aaa8acd",
	"37e0710cfa7a05524ee2ac07ebcb7ffe0080bea622ed2a0fa4ccceb4bc4f1b81",
}

func digest(t testing.TB, s string) Hash {
	t.Helper()
	var h Hash
	require.NoError(t, h.UnmarshalText([]byte(s)))
	return h
}

func fixturePath(t testing.TB, i interval) string {
	t.Helper()
	dir := os.Getenv("DINGO_STAKE_DATA")
	if dir == "" {
		t.Skip("set DINGO_STAKE_DATA to a local mainnet corpus")
	}
	return filepath.Join(dir, i.file)
}

func corpus(t testing.TB, i interval) *os.File {
	t.Helper()
	f, err := os.Open(fixturePath(t, i))
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	sum := sha256.New()
	_, err = io.Copy(sum, f)
	require.NoError(t, err)
	require.Equal(t, i.checksum, hex.EncodeToString(sum.Sum(nil)))
	rewind(t, f)
	return f
}

// TestFetchMainnet is an explicit one-time benchmark fixture download.
// Peers can end a batch after k blocks. Resume inclusively at the last
// hash and skip the overlap.
func TestFetchMainnet(t *testing.T) {
	t.Parallel()
	fetchIntervals(t, shelley, conwayRange)
}

func fetchIntervals(t *testing.T, intervals ...interval) {
	t.Helper()
	peer := os.Getenv("DINGO_STAKE_PEER")
	if peer == "" {
		t.Skip("set DINGO_STAKE_PEER to a mainnet relay host:port")
	}
	for _, i := range intervals {
		path := fixturePath(t, i)
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if os.IsExist(err) {
			corpus(t, i)
			continue
		}
		require.NoError(t, err)
		complete := false
		t.Cleanup(func() {
			_ = f.Close()
			if !complete {
				_ = os.Remove(path)
			}
		})
		start := common.NewPoint(i.startSlot, digest(t, i.start).Bytes())
		end := common.NewPoint(i.endSlot, digest(t, i.end).Bytes())
		for !bytes.Equal(start.Hash, end.Hash) {
			start = fetchBatch(
				t,
				f,
				peer,
				start,
				end,
				start.Slot != i.startSlot,
			)
		}
		require.NoError(t, f.Close())
		corpus(t, i)
		complete = true
	}
}

func fetchBatch(
	t *testing.T,
	w io.Writer,
	peer string,
	start, end common.Point,
	skip bool,
) common.Point {
	t.Helper()
	last := start
	done := make(chan struct{}, 1)
	cfg, err := blockfetch.NewConfig(
		blockfetch.WithBlockRawFunc(
			func(_ blockfetch.CallbackContext, typ uint, raw []byte) error {
				block, err := ledger.NewBlockFromCbor(typ, raw)
				if err != nil {
					return err
				}
				if skip && bytes.Equal(start.Hash, block.Hash().Bytes()) {
					return nil
				}
				if err := WriteBlock(w, raw); err != nil {
					return err
				}
				last = common.NewPoint(block.SlotNumber(), block.Hash().Bytes())
				return nil
			},
		),
		blockfetch.WithBatchDoneFunc(
			func(blockfetch.CallbackContext) error {
				done <- struct{}{}
				return nil
			},
		),
	)
	require.NoError(t, err)
	conn, err := ouroboros.New(
		ouroboros.WithNetworkMagic(mainnet),
		ouroboros.WithNodeToNode(true),
		ouroboros.WithBlockFetchConfig(cfg),
	)
	require.NoError(t, err)
	if err := conn.Dial("tcp", peer); err != nil {
		_ = conn.Close(context.Background())
		t.Fatal(err)
	}
	err = conn.BlockFetch().Client.GetBlockRange(start, end)
	if err == nil {
		select {
		case <-done:
		case err = <-conn.ErrorChan():
		case <-t.Context().Done():
			err = t.Context().Err()
		}
	}
	// A relay may disconnect partway through a long range. Wait for
	// callbacks to stop before inspecting the last complete frame.
	_ = conn.Close(context.Background())
	require.Greater(t, last.Slot, start.Slot, "BlockFetch stalled: %v", err)
	return last
}

func byron(t testing.TB) *Bootstrap {
	return &Bootstrap{
		Point: Point{
			Target: 209,
			Slot:   firstSlot - 1,
			Header: digest(
				t,
				"f8084c61b6a238acec985b59310b6ecec49c0ab8352249afd7268da5cff2a457",
			),
		},
	}
}

func rewind(t testing.TB, f *os.File) {
	t.Helper()
	_, err := f.Seek(0, io.SeekStart)
	require.NoError(t, err)
}

func TestMainnetMark209(t *testing.T) {
	t.Parallel()
	f := corpus(t, shelley)
	var proof bytes.Buffer
	end := digest(t, shelley.end)
	d, err := Generate(f, byron(t), end, &proof)
	require.NoError(t, err)
	trusted := digest(
		t,
		"a5c5f9096d50d51cde4589c271eafbf0ba19a7511e8da3e72c511a7c6c0c5f2f",
	)
	got, err := VerifyTransition(&proof, trusted, end)
	require.NoError(t, err)
	require.Equal(t, d, got)
	require.Len(t, d.Entries, 737)
	// Epoch 210 active stake cross-checked against Koios pool_history
	// for the first, middle and last pool in raw key order.
	require.Equal(t, uint64(82132469662024), d.Entries[0].Stake)
	require.Equal(t, uint64(8267207389126), d.Entries[368].Stake)
	require.Equal(t, uint64(10931722727834), d.Entries[736].Stake)
	require.Equal(t, uint64(6057875150904311), d.Total)
	require.Equal(
		t,
		"50600486dc6df75791abfa091d64ad9360ffa2412ea242cc231c1636c51b3270",
		d.Root.String(),
	)
}

func BenchmarkMainnetTransition(b *testing.B) {
	f := corpus(b, shelley)
	boot, end := byron(b), digest(b, shelley.end)
	trusted, err := boot.Checkpoint()
	require.NoError(b, err)
	var wire bytes.Buffer
	d, err := Generate(f, boot, end, &wire)
	require.NoError(b, err)
	b.Run("generate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rewind(b, f)
			_, err := Generate(f, boot, end, io.Discard)
			require.NoError(b, err)
		}
		b.ReportMetric(float64(wire.Len()), "proof-B")
	})
	b.Run("verify", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, err := VerifyTransition(
				bytes.NewReader(wire.Bytes()),
				trusted,
				end,
			)
			require.NoError(b, err)
		}
	})
	id := d.Entries[len(d.Entries)/2].Pool
	p, err := d.Prove(id)
	require.NoError(b, err)
	b.Run("regenerate-opening", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			mark, err := Commit(d.Mark, d.Entries)
			require.NoError(b, err)
			_, err = mark.Prove(id)
			require.NoError(b, err)
		}
		raw, err := json.Marshal(p)
		require.NoError(b, err)
		b.ReportMetric(float64(len(raw)), "json-B")
	})
	b.Run("verify-opening", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := p.Verify(d.Root, id); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// This measures only the authenticated block evidence. No Conway stake
// checkpoint is inferred from the transaction stream.
func BenchmarkMainnetConwayBlocks(b *testing.B) {
	f := corpus(b, conwayRange)
	first, err := readFrame(f)
	require.NoError(b, err)
	start := Point{
		Target: 556,
		Slot:   conwayRange.startSlot,
		Header: digest(b, conwayRange.start),
	}
	end := digest(b, conwayRange.end)
	compact, err := os.CreateTemp(b.TempDir(), "compact")
	require.NoError(b, err)
	defer compact.Close()
	source := func() *bufio.Reader {
		_, err := f.Seek(int64(4+len(first)), io.SeekStart)
		require.NoError(b, err)
		return bufio.NewReader(f)
	}
	dst := bufio.NewWriter(compact)
	require.NoError(b, walk(source(), start, end, false, dst, nil))
	require.NoError(b, dst.Flush())
	info, err := compact.Stat()
	require.NoError(b, err)
	b.Run("package", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			require.NoError(
				b,
				walk(source(), start, end, false, io.Discard, nil),
			)
		}
		b.ReportMetric(float64(info.Size()), "evidence-B")
	})
	for _, name := range []string{"zstd", "detached"} {
		b.Run(name, func(b *testing.B) {
			var data, headers bytes.Buffer
			enc := Encoding{Zstd: true}
			for b.Loop() {
				data.Reset()
				headers.Reset()
				w, err := enc.writer(&data)
				require.NoError(b, err)
				stream := blockStream{out: w}
				var side io.WriteCloser
				if name == "detached" {
					side, err = enc.writer(&headers)
					require.NoError(b, err)
					stream.headersOut = side
				}
				require.NoError(b, stream.walk(source(), start, end))
				require.NoError(b, w.Close())
				if side != nil {
					require.NoError(b, side.Close())
				}
			}
			b.ReportMetric(float64(data.Len()), "evidence-B")
			b.ReportMetric(float64(headers.Len()), "headers-B")
			r, closeBody, err := openStream(&data)
			require.NoError(b, err)
			defer closeBody()
			verify := blockStream{compact: true}
			if name == "detached" {
				h, closeHeaders, err := openStream(&headers)
				require.NoError(b, err)
				defer closeHeaders()
				verify.headersIn = h
			}
			require.NoError(b, verify.walk(r, start, end))
			require.NoError(b, endOfFile(r))
			if verify.headersIn != nil {
				require.NoError(b, endOfFile(verify.headersIn))
			}
		})
	}
	b.Run("authenticate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rewind(b, compact)
			require.NoError(
				b,
				walk(bufio.NewReader(compact), start, end, true, nil, nil),
			)
		}
	})
}

// splitShelley reconstructs a nonempty ledger beneath the bundled mainnet
// checkpoint at height 4494000. This is before the first MIR or pointer.
func splitShelley(t testing.TB, f *os.File) (*Bootstrap, *io.SectionReader) {
	t.Helper()
	cp, err := byron(t).prepare()
	require.NoError(t, err)
	_, m, err := cp.point.profile()
	require.NoError(t, err)
	state := newReplay(cp, m)
	b := &Bootstrap{Point: cp.point}
	for range 3490 {
		raw, err := readFrame(f)
		require.NoError(t, err)
		block, err := ledger.NewBlockFromCbor(ledger.BlockTypeShelley, raw)
		require.NoError(t, err)
		require.Equal(t, b.Header, block.PrevHash())
		for i, tx := range block.Transactions() {
			require.NoError(
				t,
				state.apply(block.SlotNumber(), uint64(i), tx.Id(), tx, false),
			)
		}
		b.Header = block.Hash()
		b.Slot = block.SlotNumber()
	}
	require.Equal(
		t,
		"2670f5a18a329f9535a7573bca6ee4a7953cb9691ba40d68457dc0177c9c1164",
		b.Header.String(),
	)
	require.Empty(t, state.mir)
	for pool := range state.pools {
		b.Pools = append(b.Pools, pool)
	}
	for key, a := range state.accounts {
		if a.delegated {
			b.Accounts = append(b.Accounts, Account{Owner: key, Pool: &a.pool})
		}
	}
	for k, o := range state.created {
		require.Nil(t, o.pointer)
		b.Outputs = append(
			b.Outputs,
			Output{Tx: k.tx, Index: k.index, Owner: o.owner, Coin: o.coin},
		)
	}
	offset, err := f.Seek(0, io.SeekCurrent)
	require.NoError(t, err)
	info, err := f.Stat()
	require.NoError(t, err)
	return b, io.NewSectionReader(f, offset, info.Size()-offset)
}

func BenchmarkMainnetRegeneration(b *testing.B) {
	f := corpus(b, shelley)
	boot, src := splitShelley(b, f)
	start, err := boot.Checkpoint()
	require.NoError(b, err)
	end := digest(b, shelley.end)
	var wire bytes.Buffer
	d, err := Generate(src, boot, end, &wire)
	require.NoError(b, err)
	require.Equal(
		b,
		"50600486dc6df75791abfa091d64ad9360ffa2412ea242cc231c1636c51b3270",
		d.Root.String(),
	)
	b.Logf(
		"%d pools, %d delegations, %d outputs, slot %d, checkpoint %s",
		len(boot.Pools),
		len(boot.Accounts),
		len(boot.Outputs),
		boot.Slot,
		start,
	)
	r := bytes.NewReader(wire.Bytes()[len(domain):])
	_, err = readCheckpoint(r, start)
	require.NoError(b, err)
	checkpointSize := wire.Len() - r.Len()
	b.Run("regenerate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, err := src.Seek(0, io.SeekStart)
			require.NoError(b, err)
			_, err = Generate(src, boot, end, io.Discard)
			require.NoError(b, err)
		}
		b.ReportMetric(float64(wire.Len()), "proof-B")
		b.ReportMetric(float64(checkpointSize), "checkpoint-B")
	})
	b.Run("verify", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			got, err := VerifyTransition(
				bytes.NewReader(wire.Bytes()),
				start,
				end,
			)
			require.NoError(b, err)
			require.Equal(b, d.Root, got.Root)
		}
	})
}
