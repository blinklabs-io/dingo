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

package utxorpc

import (
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
	alphasync "github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync/syncconnect"
	betasync "github.com/utxorpc/go-codegen/utxorpc/v1beta/sync"
)

// mixedEraChain is a Byron epoch boundary block, a Byron main block, a
// Babbage block and a Conway block, so every native_bytes test sees each
// hard-fork era tag form: the two Byron tags and two post-Byron ones.
func mixedEraChain(t *testing.T) []models.Block {
	t.Helper()
	ebb, err := mockfixtures.NewBlockBuilder(gledger.GetEraById(0)).
		WithBlockNumber(0).
		WithSlot(0).
		Build()
	require.NoError(t, err)
	byronMain, err := mockfixtures.NewBlockBuilder(gledger.GetEraById(0)).
		WithByronMainBlock().
		WithBlockNumber(1).
		WithSlot(1).
		WithPreviousHash(ebb.Hash()).
		Build()
	require.NoError(t, err)
	babbage, err := mockfixtures.NewBlockBuilder(gledger.GetEraById(5)).
		WithBlockNumber(2).
		WithSlot(100).
		WithPreviousHash(byronMain.Hash()).
		Build()
	require.NoError(t, err)
	conway, err := mockfixtures.NewBlockBuilder(gledger.GetEraById(6)).
		WithBlockNumber(3).
		WithSlot(200).
		WithPreviousHash(babbage.Hash()).
		Build()
	require.NoError(t, err)
	blocks := modelBlocksFromLedgerBlocks(
		[]gledger.Block{ebb, byronMain, babbage, conway},
	)
	require.Equal(t, []uint{
		gledger.BlockTypeByronEbb,
		gledger.BlockTypeByronMain,
		gledger.BlockTypeBabbage,
		gledger.BlockTypeConway,
	}, []uint{blocks[0].Type, blocks[1].Type, blocks[2].Type, blocks[3].Type})
	return blocks
}

func newMixedEraTestEnv(t *testing.T) *betaTestEnv {
	t.Helper()
	blocks := mixedEraChain(t)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{blocks: blocks})
	srv := httptest.NewUnstartedServer(h.U.newServeMux())
	srv.Config.Protocols = unencryptedHTTP2Protocols()
	srv.Start()
	t.Cleanup(srv.Close)
	return &betaTestEnv{h: h, blocks: blocks, url: srv.URL}
}

// requireNativeBlockEnvelope asserts native is the hard-fork combinator
// envelope [era tag, block] that cardano-node and Dolos return: the era tag is
// the stored block type and the block is the stored CBOR, embedded verbatim.
func requireNativeBlockEnvelope(
	t *testing.T,
	want models.Block,
	native []byte,
) {
	t.Helper()
	var envelope []cbor.RawMessage
	_, err := cbor.Decode(native, &envelope)
	require.NoError(t, err, "native_bytes is not a CBOR array")
	require.Len(t, envelope, 2, "native_bytes is not [era, block]")
	var tag uint64
	_, err = cbor.Decode(envelope[0], &tag)
	require.NoError(t, err, "era tag is not an unsigned integer")
	require.Equal(t, uint64(want.Type), tag, "era tag")
	require.Equal(t, want.Cbor, []byte(envelope[1]), "embedded block bytes")
	require.Equal(
		t, len(want.Cbor)+len(envelope[0])+1, len(native),
		"native_bytes holds bytes beyond the envelope",
	)
}

func TestNativeBytesFetchBlockEraEnvelope(t *testing.T) {
	t.Parallel()
	env := newMixedEraTestEnv(t)

	t.Run("v1alpha", func(t *testing.T) {
		t.Parallel()
		refs := make([]*alphasync.BlockRef, 0, len(env.blocks))
		for _, b := range env.blocks {
			refs = append(refs, &alphasync.BlockRef{Slot: b.Slot, Hash: b.Hash})
		}
		out, err := syncconnect.NewSyncServiceClient(
			env.h.Client, env.url, connect.WithGRPC(),
		).FetchBlock(betaCtx(t), connect.NewRequest(
			&alphasync.FetchBlockRequest{Ref: refs},
		))
		require.NoError(t, err)
		require.Len(t, out.Msg.GetBlock(), len(env.blocks))
		for i, b := range out.Msg.GetBlock() {
			requireNativeBlockEnvelope(t, env.blocks[i], b.GetNativeBytes())
		}
	})

	t.Run("v1beta", func(t *testing.T) {
		t.Parallel()
		refs := make([]*betasync.BlockRef, 0, len(env.blocks))
		for _, b := range env.blocks {
			refs = append(refs, &betasync.BlockRef{Slot: b.Slot, Hash: b.Hash})
		}
		out, err := env.betaSync().FetchBlock(betaCtx(t), connect.NewRequest(
			&betasync.FetchBlockRequest{Ref: refs},
		))
		require.NoError(t, err)
		require.Len(t, out.Msg.GetBlock(), len(env.blocks))
		for i, b := range out.Msg.GetBlock() {
			requireNativeBlockEnvelope(t, env.blocks[i], b.GetNativeBytes())
		}
	})
}

func TestNativeBytesDumpHistoryEraEnvelope(t *testing.T) {
	t.Parallel()
	env := newMixedEraTestEnv(t)
	out, err := syncconnect.NewSyncServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	).DumpHistory(betaCtx(t), connect.NewRequest(
		&alphasync.DumpHistoryRequest{
			StartToken: &alphasync.BlockRef{
				Slot:   env.blocks[0].Slot,
				Hash:   env.blocks[0].Hash,
				Height: env.blocks[0].Number,
			},
			MaxItems: 10,
		},
	))
	require.NoError(t, err)
	// start_token is exclusive.
	require.Len(t, out.Msg.GetBlock(), len(env.blocks)-1)
	for i, b := range out.Msg.GetBlock() {
		requireNativeBlockEnvelope(t, env.blocks[i+1], b.GetNativeBytes())
	}
}

func TestNativeBytesFollowTipEraEnvelope(t *testing.T) {
	t.Parallel()
	env := newMixedEraTestEnv(t)
	stream, err := syncconnect.NewSyncServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	).FollowTip(betaCtx(t), connect.NewRequest(&alphasync.FollowTipRequest{
		Intersect: []*alphasync.BlockRef{{
			Slot:   env.blocks[0].Slot,
			Hash:   env.blocks[0].Hash,
			Height: env.blocks[0].Number,
		}},
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = stream.Close() })
	for _, want := range env.blocks[1:] {
		var apply *alphasync.AnyChainBlock
		for apply == nil {
			require.True(t, stream.Receive(), "stream error: %v", stream.Err())
			apply = stream.Msg().GetApply()
		}
		requireNativeBlockEnvelope(t, want, apply.GetNativeBytes())
	}
}

// The envelope is part of the payload, so the opt-in response budget charges
// it: a limit that holds the bare blocks exactly is now two bytes per block
// short.
func TestNativeBytesFetchBlockBudgetChargesEnvelope(t *testing.T) {
	t.Parallel()
	env := newMixedEraTestEnv(t)
	blocks := env.blocks[2:]
	refs := make([]*alphasync.BlockRef, 0, len(blocks))
	bare := 0
	for _, b := range blocks {
		refs = append(refs, &alphasync.BlockRef{Slot: b.Slot, Hash: b.Hash})
		bare += len(b.Cbor)
	}
	envelope := bare + 2*len(blocks)
	cli := syncconnect.NewSyncServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	)
	fetch := func(limit int) error {
		env.h.U.config.MaxResponseBytes = int64(limit)
		_, err := cli.FetchBlock(betaCtx(t), connect.NewRequest(
			&alphasync.FetchBlockRequest{Ref: refs},
		))
		return err
	}
	require.NoError(t, fetch(envelope))
	err := fetch(envelope - 1)
	require.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(err))

	// v1beta charges the stored bytes twice (original_cbor repeats them) and
	// the envelope header once, since original_cbor does not include it.
	betaRefs := make([]*betasync.BlockRef, 0, len(blocks))
	for _, b := range blocks {
		betaRefs = append(betaRefs, &betasync.BlockRef{Slot: b.Slot, Hash: b.Hash})
	}
	betaLimit := 2*bare + 2*len(blocks)
	betaFetch := func(limit int) error {
		env.h.U.config.MaxResponseBytes = int64(limit)
		_, err := env.betaSync().FetchBlock(betaCtx(t), connect.NewRequest(
			&betasync.FetchBlockRequest{Ref: betaRefs},
		))
		return err
	}
	require.NoError(t, betaFetch(betaLimit))
	err = betaFetch(betaLimit - 1)
	require.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(err))
}
