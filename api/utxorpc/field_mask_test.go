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
	"context"
	"math/big"
	"testing"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
	alphasubmit "github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit"
	alphasync "github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync/syncconnect"
	alphawatch "github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch"
	betacardano "github.com/utxorpc/go-codegen/utxorpc/v1beta/cardano"
	betaquery "github.com/utxorpc/go-codegen/utxorpc/v1beta/query"
	betaqueryconnect "github.com/utxorpc/go-codegen/utxorpc/v1beta/query/queryconnect"
	betasync "github.com/utxorpc/go-codegen/utxorpc/v1beta/sync"
	betawatch "github.com/utxorpc/go-codegen/utxorpc/v1beta/watch"
	betawatchconnect "github.com/utxorpc/go-codegen/utxorpc/v1beta/watch/watchconnect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func maskOf(paths ...string) *fieldmaskpb.FieldMask {
	return &fieldmaskpb.FieldMask{Paths: paths}
}

func (e *betaTestEnv) betaQuery() betaqueryconnect.QueryServiceClient {
	return betaqueryconnect.NewQueryServiceClient(
		e.h.Client, e.url, connect.WithGRPC(),
	)
}

func (e *betaTestEnv) alphaQuery() queryconnect.QueryServiceClient {
	return queryconnect.NewQueryServiceClient(
		e.h.Client, e.url, connect.WithGRPC(),
	)
}

func TestFieldMaskReadGenesisTopLevel(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	resp, err := env.betaQuery().ReadGenesis(
		betaCtx(t),
		connect.NewRequest(&betaquery.ReadGenesisRequest{
			FieldMask: maskOf("caip2"),
		}),
	)
	require.NoError(t, err)
	require.Equal(t, "cardano:preview", resp.Msg.GetCaip2())
	require.Empty(t, resp.Msg.GetGenesis())
	require.Nil(t, resp.Msg.GetCardano())
}

func TestFieldMaskReadParamsTopLevel(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	full, err := env.betaQuery().ReadParams(
		betaCtx(t),
		connect.NewRequest(&betaquery.ReadParamsRequest{}),
	)
	require.NoError(t, err)
	require.NotNil(t, full.Msg.GetValues().GetCardano())
	require.NotNil(t, full.Msg.GetLedgerTip())

	// The proto field name and its JSON (camelCase) spelling select the same
	// field.
	for _, path := range []string{"ledger_tip", "ledgerTip"} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			resp, err := env.betaQuery().ReadParams(
				betaCtx(t),
				connect.NewRequest(&betaquery.ReadParamsRequest{
					FieldMask: maskOf(path),
				}),
			)
			require.NoError(t, err)
			require.Nil(t, resp.Msg.GetValues())
			require.True(t, proto.Equal(
				full.Msg.GetLedgerTip(), resp.Msg.GetLedgerTip(),
			))
		})
	}

	t.Run("nested", func(t *testing.T) {
		t.Parallel()
		resp, err := env.betaQuery().ReadParams(
			betaCtx(t),
			connect.NewRequest(&betaquery.ReadParamsRequest{
				FieldMask: maskOf("values.cardano.min_fee_coefficient"),
			}),
		)
		require.NoError(t, err)
		require.Nil(t, resp.Msg.GetLedgerTip())
		want := &betaquery.ReadParamsResponse{
			Values: &betaquery.AnyChainParams{
				Params: &betaquery.AnyChainParams_Cardano{
					Cardano: &betacardano.PParams{
						MinFeeCoefficient: full.Msg.GetValues().GetCardano().
							GetMinFeeCoefficient(),
					},
				},
			},
		}
		require.NotNil(t, want.GetValues().GetCardano().GetMinFeeCoefficient())
		require.True(t, proto.Equal(want, resp.Msg), "got %v", resp.Msg)
	})
}

// EraSummaries has a single repeated field, so every valid mask selects the
// whole response; an invalid one is refused.
func TestFieldMaskReadEraSummary(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	full, err := env.betaQuery().ReadEraSummary(
		betaCtx(t),
		connect.NewRequest(&betaquery.ReadEraSummaryRequest{}),
	)
	require.NoError(t, err)
	require.NotEmpty(t, full.Msg.GetCardano().GetSummaries())

	masked, err := env.betaQuery().ReadEraSummary(
		betaCtx(t),
		connect.NewRequest(&betaquery.ReadEraSummaryRequest{
			FieldMask: maskOf("cardano.summaries"),
		}),
	)
	require.NoError(t, err)
	require.True(t, proto.Equal(full.Msg, masked.Msg))

	_, err = env.betaQuery().ReadEraSummary(
		betaCtx(t),
		connect.NewRequest(&betaquery.ReadEraSummaryRequest{
			FieldMask: maskOf("summaries"),
		}),
	)
	require.Equal(
		t,
		connect.CodeInvalidArgument,
		connect.CodeOf(err),
		"%v",
		err,
	)
}

// FetchBlock's mask selects fields of each block, so native_bytes returns
// only the stored block bytes, in both API versions.
func TestFieldMaskFetchBlockNativeBytes(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	for _, path := range []string{"native_bytes", "nativeBytes"} {
		t.Run("v1beta/"+path, func(t *testing.T) {
			t.Parallel()
			resp, err := env.betaSync().FetchBlock(
				betaCtx(t),
				connect.NewRequest(&betasync.FetchBlockRequest{
					Ref: []*betasync.BlockRef{
						{Slot: env.blocks[0].Slot, Hash: env.blocks[0].Hash},
						{Slot: env.blocks[1].Slot, Hash: env.blocks[1].Hash},
					},
					FieldMask: maskOf(path),
				}),
			)
			require.NoError(t, err)
			require.Len(t, resp.Msg.GetBlock(), 2)
			for i, block := range resp.Msg.GetBlock() {
				require.True(t, proto.Equal(
					&betasync.AnyChainBlock{NativeBytes: maskTestNativeBytes(t, env.blocks[i])},
					block,
				), "block %d: %v", i, block)
			}
		})
		t.Run("v1alpha/"+path, func(t *testing.T) {
			t.Parallel()
			resp, err := syncconnect.NewSyncServiceClient(
				env.h.Client, env.url, connect.WithGRPC(),
			).FetchBlock(
				betaCtx(t),
				connect.NewRequest(&alphasync.FetchBlockRequest{
					Ref: []*alphasync.BlockRef{
						{Slot: env.blocks[1].Slot, Hash: env.blocks[1].Hash},
					},
					FieldMask: maskOf(path),
				}),
			)
			require.NoError(t, err)
			require.Len(t, resp.Msg.GetBlock(), 1)
			require.True(t, proto.Equal(
				&alphasync.AnyChainBlock{NativeBytes: maskTestNativeBytes(t, env.blocks[1])},
				resp.Msg.GetBlock()[0],
			), "%v", resp.Msg.GetBlock()[0])
		})
	}
}

func TestFieldMaskEmptyReturnsFullResponse(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	ref := []*betasync.BlockRef{
		{Slot: env.blocks[1].Slot, Hash: env.blocks[1].Hash},
	}
	plain, err := env.betaSync().FetchBlock(
		betaCtx(t),
		connect.NewRequest(&betasync.FetchBlockRequest{Ref: ref}),
	)
	require.NoError(t, err)
	empty, err := env.betaSync().FetchBlock(
		betaCtx(t),
		connect.NewRequest(&betasync.FetchBlockRequest{
			Ref: ref, FieldMask: maskOf(),
		}),
	)
	require.NoError(t, err)
	require.NotNil(t, plain.Msg.GetBlock()[0].GetCardano())
	require.True(t, proto.Equal(plain.Msg, empty.Msg))
}

// A path names a field of the message the method's mask applies to, and only
// its last element may be a repeated field. Anything else is refused rather
// than silently answered with the full or an empty message.
func TestFieldMaskInvalidPathIsInvalidArgument(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	ref := []*betasync.BlockRef{
		{Slot: env.blocks[1].Slot, Hash: env.blocks[1].Hash},
	}
	for _, path := range []string{
		"nope",
		"",
		"cardano..header",
		// Relative to the response, not to each block.
		"block.native_bytes",
		// Through a repeated field.
		"cardano.body.tx.hash",
		// Below a scalar.
		"native_bytes.x",
	} {
		t.Run("FetchBlock/"+path, func(t *testing.T) {
			t.Parallel()
			_, err := env.betaSync().FetchBlock(
				betaCtx(t),
				connect.NewRequest(&betasync.FetchBlockRequest{
					Ref: ref, FieldMask: maskOf("native_bytes", path),
				}),
			)
			require.Equal(
				t,
				connect.CodeInvalidArgument,
				connect.CodeOf(err),
				"%v",
				err,
			)
		})
	}
	t.Run("FollowTip", func(t *testing.T) {
		t.Parallel()
		stream, err := env.betaSync().FollowTip(
			betaCtx(t),
			connect.NewRequest(&betasync.FollowTipRequest{
				FieldMask: maskOf("tip"),
			}),
		)
		require.NoError(t, err)
		require.False(t, stream.Receive(), "got %v", stream.Msg())
		require.Equal(
			t,
			connect.CodeInvalidArgument,
			connect.CodeOf(stream.Err()),
			"%v",
			stream.Err(),
		)
	})
}

// A path may name a field only v1beta defines; the v1alpha schema has no such
// field, so the same path is invalid there.
func TestFieldMaskReadUtxosBetaOnlyField(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	keys := []*betaquery.TxoRef{{Hash: env.richTx.Hash().Bytes(), Index: 0}}
	resp, err := env.betaQuery().ReadUtxos(
		betaCtx(t),
		connect.NewRequest(&betaquery.ReadUtxosRequest{
			Keys:      keys,
			FieldMask: maskOf("cardano.original_cbor"),
		}),
	)
	require.NoError(t, err)
	require.Len(t, resp.Msg.GetItems(), 1)
	want := env.richTx.Outputs()[0].Cbor()
	require.NotEmpty(t, want)
	require.True(t, proto.Equal(
		&betaquery.AnyUtxoData{
			ParsedState: &betaquery.AnyUtxoData_Cardano{
				Cardano: &betacardano.TxOutput{OriginalCbor: want},
			},
		},
		resp.Msg.GetItems()[0],
	), "%v", resp.Msg.GetItems()[0])
	// The mask selects fields of each item; the ledger tip is not one.
	require.NotNil(t, resp.Msg.GetLedgerTip())

	_, err = env.alphaQuery().ReadUtxos(
		betaCtx(t),
		connect.NewRequest(&query.ReadUtxosRequest{
			Keys:      []*query.TxoRef{{Hash: env.richTx.Hash().Bytes()}},
			FieldMask: maskOf("cardano.original_cbor"),
		}),
	)
	require.Equal(
		t,
		connect.CodeInvalidArgument,
		connect.CodeOf(err),
		"%v",
		err,
	)
}

func TestFieldMaskSearchUtxosKeepsNextToken(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	resp, err := env.alphaQuery().SearchUtxos(
		betaCtx(t),
		connect.NewRequest(&query.SearchUtxosRequest{
			MaxItems:  1,
			FieldMask: maskOf("txo_ref"),
		}),
	)
	require.NoError(t, err)
	require.Len(t, resp.Msg.GetItems(), 1)
	item := resp.Msg.GetItems()[0]
	require.NotEmpty(t, item.GetTxoRef().GetHash())
	require.Empty(t, item.GetNativeBytes())
	require.Nil(t, item.GetCardano())
	require.NotEmpty(t, resp.Msg.GetNextToken())
	require.NotNil(t, resp.Msg.GetLedgerTip())
}

func TestFieldMaskDumpHistoryKeepsNextToken(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	resp, err := env.betaSync().DumpHistory(
		betaCtx(t),
		connect.NewRequest(&betasync.DumpHistoryRequest{
			MaxItems:  1,
			FieldMask: maskOf("native_bytes"),
		}),
	)
	require.NoError(t, err)
	require.Len(t, resp.Msg.GetBlock(), 1)
	require.True(t, proto.Equal(
		&betasync.AnyChainBlock{NativeBytes: maskTestNativeBytes(t, env.blocks[0])},
		resp.Msg.GetBlock()[0],
	), "%v", resp.Msg.GetBlock()[0])
	require.Equal(t, env.blocks[1].Hash, resp.Msg.GetNextToken().GetHash())
}

// ReadTx returns one transaction, so its mask is relative to the response.
func TestFieldMaskReadTxTopLevel(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	resp, err := env.betaQuery().ReadTx(
		betaCtx(t),
		connect.NewRequest(&betaquery.ReadTxRequest{
			Hash:      env.richTx.Hash().Bytes(),
			FieldMask: maskOf("tx.native_bytes"),
		}),
	)
	require.NoError(t, err)
	require.Nil(t, resp.Msg.GetLedgerTip())
	require.True(t, proto.Equal(
		&betaquery.AnyChainTx{NativeBytes: env.richTx.Cbor()},
		resp.Msg.GetTx(),
	), "%v", resp.Msg.GetTx())
}

// FollowTip's mask selects fields of each block; the reset and the tip that
// carry the stream's position are never masked.
func TestFieldMaskFollowTipKeepsStreamControl(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	stream, err := env.betaSync().FollowTip(
		betaCtx(t),
		connect.NewRequest(&betasync.FollowTipRequest{
			Intersect: []*betasync.BlockRef{{
				Slot:   env.blocks[0].Slot,
				Hash:   env.blocks[0].Hash,
				Height: env.blocks[0].Number,
			}},
			FieldMask: maskOf("native_bytes"),
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = stream.Close() })
	require.True(t, stream.Receive(), "stream error: %v", stream.Err())
	reset := stream.Msg().GetReset_()
	require.NotNil(t, reset, "expected the opening reset: %v", stream.Msg())
	require.Equal(t, env.blocks[0].Hash, reset.GetHash())
	require.NotNil(t, stream.Msg().GetTip())

	require.True(t, stream.Receive(), "stream error: %v", stream.Err())
	require.True(t, proto.Equal(
		&betasync.AnyChainBlock{NativeBytes: maskTestNativeBytes(t, env.blocks[1])},
		stream.Msg().GetApply(),
	), "%v", stream.Msg())
	require.Equal(t, env.blocks[1].Hash, stream.Msg().GetTip().GetHash())
}

// WatchTx's mask selects fields of each transaction, including the v1beta-only
// fields carried beside the v1alpha message.
func TestFieldMaskWatchTxPerTransaction(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	richHash := env.richTx.Hash().Bytes()
	for _, tc := range []struct {
		path  string
		check func(*testing.T, *betacardano.Tx)
	}{
		{"cardano.hash", func(t *testing.T, tx *betacardano.Tx) {
			require.True(t, proto.Equal(&betacardano.Tx{Hash: richHash}, tx), "%v", tx)
		}},
		{"cardano.votes", func(t *testing.T, tx *betacardano.Tx) {
			require.Empty(t, tx.GetHash())
			require.Empty(t, tx.GetOutputs())
			require.Len(t, tx.GetVotes(), 1)
		}},
	} {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()
			stream, err := betawatchconnect.NewWatchServiceClient(
				env.h.Client, env.url, connect.WithGRPC(),
			).WatchTx(
				betaCtx(t),
				connect.NewRequest(&betawatch.WatchTxRequest{
					Intersect: []*betawatch.BlockRef{{
						Slot:   env.blocks[0].Slot,
						Hash:   env.blocks[0].Hash,
						Height: env.blocks[0].Number,
					}},
					FieldMask: maskOf(tc.path),
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = stream.Close() })
			require.True(t, stream.Receive(), "stream error: %v", stream.Err())
			apply := stream.Msg().GetApply()
			require.NotNil(t, apply, "%v", stream.Msg())
			require.Nil(t, apply.GetBlock())
			tx := apply.GetCardano()
			require.NotNil(t, tx)
			tc.check(t, tx)
		})
	}
}

// The containing block is a field of each WatchTx transaction, so a mask can
// select it like any other field.
func TestFieldMaskWatchTxSelectsContainingBlock(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	stream, err := betawatchconnect.NewWatchServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	).WatchTx(
		betaCtx(t),
		connect.NewRequest(&betawatch.WatchTxRequest{
			Intersect: []*betawatch.BlockRef{{
				Slot:   env.blocks[0].Slot,
				Hash:   env.blocks[0].Hash,
				Height: env.blocks[0].Number,
			}},
			FieldMask: maskOf("block.native_bytes"),
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = stream.Close() })
	require.True(t, stream.Receive(), "stream error: %v", stream.Err())
	require.True(t, proto.Equal(
		&betawatch.AnyChainTx{Block: &betawatch.AnyChainBlock{
			NativeBytes: maskTestNativeBytes(t, env.blocks[1]),
		}},
		stream.Msg().GetApply(),
	), "%v", stream.Msg())
}

func TestFieldMaskReadStateTopLevel(t *testing.T) {
	t.Parallel()
	stub := &readStateLedgerStub{
		block: models.Block{Slot: 1234, Hash: []byte{0xDE, 0xAD}, Number: 77},
		dist: &ledger.PoolStakeDistribution{
			Tip: ochainsync.Tip{
				Point:       ocommon.NewPoint(1234, []byte{0xDE, 0xAD}),
				BlockNumber: 77,
			},
			Pools: []ledger.PoolStakeShare{{
				PoolKeyHash:   testPoolKeyHash(0xAA),
				Stake:         1,
				StakeFraction: &cbor.Rat{Rat: big.NewRat(1, 1)},
				VrfKeyHash:    testVrfKeyHash(0x01),
			}},
		},
	}
	srv := newReadStateServer(t, stub)
	req := stakePoolDistributionRequest()
	req.Msg.FieldMask = maskOf("ledger_tip")
	resp, err := srv.ReadState(context.Background(), req)
	require.NoError(t, err)
	require.Nil(t, resp.Msg.GetResult())
	require.Equal(t, uint64(1234), resp.Msg.GetLedgerTip().GetSlot())

	req = stakePoolDistributionRequest()
	req.Msg.FieldMask = maskOf("pools")
	_, err = srv.ReadState(context.Background(), req)
	require.Equal(
		t,
		connect.CodeInvalidArgument,
		connect.CodeOf(err),
		"%v",
		err,
	)
}

// A mask resolved against a v1beta message prunes the v1alpha message the
// response is built from, matching fields by number. That holds for every
// message a path can pass through: below a repeated field a path keeps
// everything, so only singular message fields need matching numbers.
func TestFieldMaskBetaPathsMatchAlphaFieldNumbers(t *testing.T) {
	t.Parallel()
	targets := []proto.Message{
		&query.ReadParamsResponse{},
		&query.ReadGenesisResponse{},
		&query.ReadEraSummaryResponse{},
		&query.ReadTxResponse{},
		&query.AnyUtxoData{},
		&query.AnyChainDatum{},
		&alphasync.AnyChainBlock{},
		&alphawatch.AnyChainTx{},
		&alphasubmit.TxInMempool{},
	}
	var walk func(alpha, beta protoreflect.MessageDescriptor, seen map[protoreflect.FullName]bool)
	walk = func(alpha, beta protoreflect.MessageDescriptor, seen map[protoreflect.FullName]bool) {
		if seen[beta.FullName()] {
			return
		}
		seen[beta.FullName()] = true
		for i := range beta.Fields().Len() {
			bfd := beta.Fields().Get(i)
			afd := alpha.Fields().ByNumber(bfd.Number())
			if afd == nil {
				// v1beta-only, carried as unknown fields and kept whole.
				require.True(
					t,
					bfd.IsList() || bfd.Message() == nil,
					"%s: v1beta-only singular message", bfd.FullName(),
				)
				continue
			}
			require.Equal(t, bfd.Kind(), afd.Kind(), "%s", bfd.FullName())
			require.Equal(t, bfd.IsList(), afd.IsList(), "%s", bfd.FullName())
			require.Equal(t, bfd.IsMap(), afd.IsMap(), "%s", bfd.FullName())
			if bfd.Message() != nil && !bfd.IsList() && !bfd.IsMap() {
				walk(afd.Message(), bfd.Message(), seen)
			}
		}
	}
	for _, target := range targets {
		alpha := target.ProtoReflect().Descriptor()
		beta, err := betaDescriptor(alpha)
		require.NoError(t, err)
		require.NotEqual(t, alpha.FullName(), beta.FullName())
		walk(alpha, beta, map[protoreflect.FullName]bool{})
	}
}

// maskTestNativeBytes is the native_bytes a block response carries for b.
func maskTestNativeBytes(t *testing.T, b models.Block) []byte {
	t.Helper()
	native, err := nativeBlockBytes(b.Type, b.Cbor)
	require.NoError(t, err)
	return native
}
