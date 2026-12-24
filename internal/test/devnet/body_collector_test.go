//go:build linux && devnet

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

package devnet

import (
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/blinklabs-io/ouroboros-mock/peer"
	"github.com/stretchr/testify/require"
)

func TestBodyCollectorFetchesActualProtocolBodiesIntoDurableArtifacts(
	t *testing.T,
) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	blocks, err := fixtures.GenerateConwayChainWithTransactions(
		1,
		common.Blake2b256{},
		100,
		10,
		3,
	)
	require.NoError(t, err)
	selected := blocks
	address := startBodyCollectorUpstream(t, ctx, selected)

	directory := t.TempDir()
	j, file, err := experiment.OpenJournal(
		filepath.Join(directory, "execution.jsonl"),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	endpoint := NodeEndpoint{Name: "node", Address: address}
	got := make(chan FetchedBody, len(blocks))
	failures := make(chan error, 1)
	collector, err := StartBodyCollector(
		ctx,
		[]NodeEndpoint{endpoint},
		42,
		directory,
		16,
		j,
		func(b FetchedBody) error { got <- b; return nil },
		func(err error) {
			select {
			case failures <- err:
			default:
			}
		},
		BodyCollectionSources{},
	)
	require.NoError(t, err)
	observers := StartObservers(
		ctx,
		[]NodeEndpoint{endpoint},
		42,
		t.Logf,
		WithObservationJournal(j),
		WithChainEvidenceSink(collector.Enqueue),
	)
	t.Cleanup(func() {
		observers.Stop()
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, collector.Finish(stop))
	})
	for _, want := range selected {
		select {
		case b := <-got:
			require.Equal(
				t,
				want.Hash().String(),
				hex.EncodeToString(b.Header.Hash),
			)
			require.Equal(
				t,
				want.PrevHash().String(),
				hex.EncodeToString(b.Header.PrevHash),
			)
			require.Len(t, b.Transactions, len(want.Transactions()))
			require.GreaterOrEqual(t, b.FetchNS, int64(0))
			require.Positive(t, b.HeaderToFetchNS)
		case err := <-failures:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	observers.Stop()
	require.NoError(t, observers.Err())
	require.NoError(t, collector.Finish(ctx))
	require.NoError(t, experiment.FinishRecording(j, file, directory, nil, nil))
	replayed := 0
	require.NoError(
		t,
		experiment.ReadCompletedBodies(
			directory,
			func(_ experiment.Record, e experiment.BodyEvidence) error {
				require.Less(t, replayed, len(selected))
				require.Equal(t, selected[replayed].Cbor(), e.CBOR)
				require.Equal(t, "measured-node", e.Body.Source)
				require.Len(t, e.Body.Transactions, 1)
				replayed++
				return nil
			},
		),
	)
	require.Equal(t, len(selected), replayed)
	raw, err := os.Open(filepath.Join(directory, "node.bodies.cbor.gz"))
	require.NoError(t, err)
	defer raw.Close() //nolint:errcheck
	z, err := gzip.NewReader(raw)
	require.NoError(t, err)
	defer z.Close() //nolint:errcheck
	for _, want := range selected {
		var size [8]byte
		_, err = io.ReadFull(z, size[:])
		require.NoError(t, err)
		require.EqualValues(
			t,
			len(want.Cbor()),
			binary.BigEndian.Uint64(size[:]),
		)
		body := make([]byte, len(want.Cbor()))
		_, err = io.ReadFull(z, body)
		require.NoError(t, err)
		require.Equal(
			t,
			want.Cbor(),
			body,
			"the artifact retains exact body bytes, not only decoded identities",
		)
	}
	var tail [1]byte
	_, err = z.Read(tail[:])
	require.ErrorIs(t, err, io.EOF)
	index, err := os.Open(file.Name())
	require.NoError(t, err)
	defer index.Close() //nolint:errcheck
	require.NoError(t, experiment.ReadJournal(index, nil))
}

func startBodyCollectorUpstream(
	t *testing.T,
	ctx context.Context,
	blocks []gledger.Block,
) string {
	t.Helper()
	up, err := peer.NewUpstream(
		peer.UpstreamConfig{NetworkMagic: 42, Blocks: blocks},
	)
	require.NoError(t, err)
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for range up.Events() {
		}
	}()
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			5*time.Second,
		)
		defer cancel()
		_, err := up.Finish(stop)
		require.NoError(t, err)
		<-drained
	})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, up.AcceptContext(ctx, listener))
	return listener.Addr().String()
}

func TestBodyCollectionRetainsWinningBranchAfterNoBlocks(t *testing.T) {
	t.Parallel()
	for _, setup := range []struct{ archive, rewind bool }{{true, true}, {false, true}, {true, false}} {
		t.Run(fmt.Sprint(setup), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			old, err := fixtures.GenerateConwayChainWithTransactions(
				1,
				common.Blake2b256{},
				100,
				10,
				1,
			)
			require.NoError(t, err)
			winning, err := fixtures.GenerateConwayChainWithTransactions(
				1,
				common.Blake2b256{},
				101,
				10,
				1,
			)
			require.NoError(t, err)
			address := startBodyCollectorUpstream(t, ctx, winning)
			directory := t.TempDir()
			var entries []experiment.BlockArtifact
			if setup.archive {
				path := filepath.Join(directory, "retained.cbor")
				require.NoError(t, os.WriteFile(path, old[0].Cbor(), 0o600))
				digest, err := experiment.FileSHA256(path)
				require.NoError(t, err)
				entries = append(
					entries,
					experiment.BlockArtifact{
						Path:   path,
						SHA256: digest,
						Hash:   old[0].Hash().String(),
						Type:   gledger.BlockTypeConway,
					},
				)
			}
			archive, err := experiment.OpenBodyArchive(entries)
			require.NoError(t, err)
			var state experiment.TransactionAccounting
			got := make(chan FetchedBody, 2)
			collector, err := StartBodyCollector(
				ctx,
				[]NodeEndpoint{{Name: "node", Address: address}},
				42,
				directory,
				8,
				experiment.NewJournal(io.Discard),
				func(b FetchedBody) error { got <- b; return nil },
				nil,
				BodyCollectionSources{
					Archive:     archive,
					IsCanonical: state.IsCanonical,
				},
			)
			require.NoError(t, err)
			t.Cleanup(func() {
				stop, cancel := context.WithTimeout(
					context.WithoutCancel(ctx),
					5*time.Second,
				)
				defer cancel()
				_ = collector.Finish(stop)
			})
			feed := func(block gledger.Block) {
				h := ObservedHeader{
					Hash:        block.Hash().Bytes(),
					PrevHash:    block.PrevHash().Bytes(),
					Slot:        block.SlotNumber(),
					BlockNumber: block.BlockNumber(),
				}
				require.NoError(
					t,
					state.Header(
						"node",
						experiment.HeaderFact{
							Hash:   block.Hash().String(),
							Parent: block.PrevHash().String(),
							Slot:   h.Slot,
							Number: h.BlockNumber,
						},
					),
				)
				require.NoError(
					t,
					collector.Enqueue(
						ChainObservation{
							Node:    "node",
							Session: 1,
							Kind:    "roll_forward",
							Header:  &h,
							At:      time.Now(),
						},
					),
				)
			}
			feed(old[0])
			if setup.rewind {
				require.NoError(t, state.Rewind("node", "", 0))
				feed(winning[0])
			}
			want := 1
			if setup.archive && setup.rewind {
				want = 2
			}
			seenWinning := false
			for range want {
				select {
				case body := <-got:
					if body.Source == "measured-node" {
						seenWinning = true
						require.Equal(
							t,
							winning[0].Hash().String(),
							hex.EncodeToString(body.Header.Hash),
						)
					} else {
						require.Equal(t, "corpus-archive", body.Source)
						require.Zero(t, body.FetchSession)
						require.Zero(t, body.Request)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			err = collector.Finish(ctx)
			if setup.rewind {
				require.True(t, seenWinning)
			}
			if !setup.archive {
				require.ErrorContains(t, err, "missing body")
			} else if !setup.rewind {
				require.ErrorContains(t, err, "current-branch")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestDisruptionCannotCancelAnUndrainedCollectorRequest(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	connection, disconnect := context.WithCancel(ctx)
	defer disconnect()
	ready := make(chan struct{})
	close(ready)
	active := make(chan struct{})
	cancellations := 0
	source := &bodySource{
		generation:        1,
		ready:             ready,
		active:            active,
		connectionContext: connection,
		cancelConnection:  func() { cancellations++; disconnect() },
	}
	collector := &BodyCollector{
		ctx:     ctx,
		sources: map[string]*bodySource{"node": source},
		journal: experiment.NewJournal(io.Discard),
	}
	expired, expire := context.WithCancel(ctx)
	expire()
	_, err := collector.BeginDisruption(expired, "node")
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, cancellations)
	require.NoError(t, connection.Err())
	collector.endSourceWork(source, active)
	generation, err := collector.BeginDisruption(ctx, "node")
	require.NoError(t, err)
	require.Equal(t, uint64(2), generation)
	require.Equal(t, 1, cancellations)
	require.NoError(t, collector.EndDisruption("node", generation))
	got, newConnection, work, err := collector.beginSourceWork(ctx, source)
	require.NoError(t, err)
	require.Equal(t, generation, got)
	require.NoError(t, newConnection.Err())
	collector.endSourceWork(source, work)
	source.cancelConnection()
}
