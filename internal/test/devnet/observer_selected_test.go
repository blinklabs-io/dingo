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
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/protocol/chainsync"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

func TestSelectedChainObserverRetainsEveryNtCBlockAndItsOriginalCBOR(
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
		8,
	)
	require.NoError(t, err)
	// The devnet runner's TMPDIR can already exceed sun_path's pathname budget.
	socketDirectory, err := os.MkdirTemp("/tmp", "dingo-selected-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(socketDirectory)) })
	socket := filepath.Join(socketDirectory, "s")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	serverDone := make(chan error, 1)
	var mu sync.Mutex
	next := 0
	last := blocks[len(blocks)-1]
	tip := chainsync.Tip{
		Point:       pcommon.NewPoint(last.SlotNumber(), last.Hash().Bytes()),
		BlockNumber: last.BlockNumber(),
	}
	go func() {
		wire, err := listener.Accept()
		if err != nil {
			serverDone <- err
			return
		}
		server, err := ouroboros.NewConnection(
			ouroboros.WithConnection(
				wire,
			),
			ouroboros.WithNetworkMagic(42),
			ouroboros.WithNodeToNode(false),
			ouroboros.WithServer(true),
			ouroboros.WithChainSyncConfig(mustChainSyncConfig(t,
				chainsync.WithFindIntersectFunc(
					func(_ chainsync.CallbackContext, _ []pcommon.Point) (pcommon.Point, chainsync.Tip, error) {
						return pcommon.NewPointOrigin(), tip, nil
					},
				),
				chainsync.WithRequestNextFunc(
					func(c chainsync.CallbackContext) error {
						mu.Lock()
						defer mu.Unlock()
						if next == len(blocks) {
							return c.Server.AwaitReply()
						}
						block := blocks[next]
						next++
						return c.Server.RollForward(
							uint(block.Type()),
							block.Cbor(),
							tip,
						)
					},
				),
			)),
		)
		if err != nil {
			serverDone <- err
			return
		}
		<-ctx.Done()
		serverDone <- server.Close(context.WithoutCancel(ctx))
	}()
	directory := t.TempDir()
	journal, file, err := experiment.OpenJournal(
		filepath.Join(directory, "execution.jsonl"),
	)
	require.NoError(t, err)
	observer := StartObservers(
		ctx,
		[]NodeEndpoint{{Name: "reference", Address: socket, IsReference: true}},
		42,
		t.Logf,
		WithSelectedChainProtocol(),
		WithObservationJournal(journal),
	)
	t.Cleanup(
		func() { cancel(); observer.Stop(); _ = file.Close(); <-serverDone },
	)
	require.NoError(t, observer.AwaitSelectedReady(ctx))
	for _, block := range blocks {
		err = observer.Group().
			Chain("reference").
			Await(ctx, "all selected NtC blocks", func(state ChainSnapshot) bool {
				for _, h := range state.Headers {
					if bytes.Equal(h.Hash, block.Hash().Bytes()) {
						return true
					}
				}
				return false
			})
		require.NoError(t, err)
	}
	observer.Stop()
	require.NoError(t, observer.Err())
	require.NoError(t, journal.Finish(nil))
	require.NoError(t, file.Sync())
	require.NoError(t, file.Close())
	input, err := os.Open(filepath.Join(directory, "execution.jsonl"))
	require.NoError(t, err)
	defer input.Close()
	count := 0
	require.NoError(
		t,
		experiment.ReadJournal(input, func(row experiment.Record) error {
			require.Equal(t, "reference.selected_chain", row.Source)
			if row.Kind != "chain.roll_forward" {
				return nil
			}
			var body struct {
				Header ObservedHeader `json:"header"`
				Type   uint           `json:"block_type"`
				CBOR   []byte         `json:"block_cbor"`
			}
			require.NoError(t, json.Unmarshal(row.Data, &body))
			require.Less(t, count, len(blocks))
			require.EqualValues(t, blocks[count].Type(), body.Type)
			require.Equal(t, blocks[count].Cbor(), body.CBOR)
			require.Equal(t, blocks[count].Hash().Bytes(), body.Header.Hash)
			count++
			return nil
		}),
	)
	require.Equal(t, len(blocks), count)
}

func TestSelectedChainObserverWithoutMembersIsReady(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	selected := StartObservers(ctx, nil, 42, nil, WithSelectedChainProtocol())
	defer selected.Stop()
	require.NoError(t, selected.AwaitSelectedReady(ctx))
	headers := StartObservers(ctx, nil, 42, nil)
	defer headers.Stop()
	require.ErrorContains(t, headers.AwaitSelectedReady(ctx), "NtC mode")
}

func mustChainSyncConfig(
	t *testing.T,
	options ...chainsync.ChainSyncOptionFunc,
) chainsync.Config {
	t.Helper()
	config, err := chainsync.NewConfig(options...)
	require.NoError(t, err)
	return config
}
