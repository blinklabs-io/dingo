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
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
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
	up, err := peer.NewUpstream(
		peer.UpstreamConfig{NetworkMagic: 42, Blocks: selected},
	)
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, up.AcceptContext(ctx, listener))
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for range up.Events() {
		}
	}()
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := up.Finish(stop)
		require.NoError(t, err)
		<-drained
	})
	directory := t.TempDir()
	j, file, err := experiment.OpenJournal(
		filepath.Join(directory, "events.jsonl"),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	endpoint := NodeEndpoint{Name: "node", Address: listener.Addr().String()}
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
		case err := <-failures:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	observers.Stop()
	require.NoError(t, observers.Err())
	require.NoError(t, collector.Finish(ctx))
	require.NoError(t, j.Finish(nil))
	require.NoError(t, file.Sync())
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
