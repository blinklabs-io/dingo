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
	"bytes"
	"context"
	"encoding/hex"
	"math/big"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
	alphasync "github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync/syncconnect"
	betacardano "github.com/utxorpc/go-codegen/utxorpc/v1beta/cardano"
	betaquery "github.com/utxorpc/go-codegen/utxorpc/v1beta/query"
	betaqueryconnect "github.com/utxorpc/go-codegen/utxorpc/v1beta/query/queryconnect"
	betasubmit "github.com/utxorpc/go-codegen/utxorpc/v1beta/submit"
	betasubmitconnect "github.com/utxorpc/go-codegen/utxorpc/v1beta/submit/submitconnect"
	betasync "github.com/utxorpc/go-codegen/utxorpc/v1beta/sync"
	betasyncconnect "github.com/utxorpc/go-codegen/utxorpc/v1beta/sync/syncconnect"
	betawatch "github.com/utxorpc/go-codegen/utxorpc/v1beta/watch"
	betawatchconnect "github.com/utxorpc/go-codegen/utxorpc/v1beta/watch/watchconnect"
	"google.golang.org/protobuf/proto"
)

var (
	betaTestPolicy   = lcommon.Blake2b224{0x11, 0x22, 0x33}
	betaTestMintName = []byte("MINT")
	betaTestBurnName = []byte("BURN")
	betaTestOutName  = []byte("OUT")
	betaTestDRep     = [28]byte{0xd1}
	betaTestVoteTx   = [32]byte{0xaa, 0xbb}
)

// richConwayTx builds a Conway transaction through gouroboros that carries
// every field the v1beta schema defines beyond v1alpha: a mint and a burn,
// an info-action proposal, a DRep vote, spend and mint redeemers and a
// bootstrap witness.
func richConwayTx(t *testing.T) *conway.ConwayTransaction {
	t.Helper()
	addrBytes := append([]byte{lcommon.AddressTypeKeyNone << 4}, make([]byte, 28)...)
	addrBytes[1] = 0x77
	address, err := lcommon.NewAddressFromBytes(addrBytes)
	require.NoError(t, err)
	rewardBytes := append([]byte{0xe0}, make([]byte, 28)...)
	rewardAccount, err := lcommon.NewAddressFromBytes(rewardBytes)
	require.NoError(t, err)
	mint := lcommon.NewMultiAsset[lcommon.MultiAssetTypeMint](
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeMint{
			betaTestPolicy: {
				cbor.NewByteString(betaTestMintName): big.NewInt(5000000000),
				cbor.NewByteString(betaTestBurnName): big.NewInt(-3),
			},
		},
	)
	outAssets := lcommon.NewMultiAsset[lcommon.MultiAssetTypeOutput](
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeOutput{
			betaTestPolicy: {cbor.NewByteString(betaTestOutName): big.NewInt(77)},
		},
	)
	voter := &lcommon.Voter{Type: lcommon.VoterTypeDRepKeyHash, Hash: betaTestDRep}
	return &conway.ConwayTransaction{
		Body: conway.ConwayTransactionBody{
			TxInputs: conway.NewConwayTransactionInputSet(
				[]shelley.ShelleyTransactionInput{{
					TxId: lcommon.Blake2b256{0x01},
				}},
			),
			TxOutputs: []babbage.BabbageTransactionOutput{{
				OutputAddress: address,
				OutputAmount: mary.MaryTransactionOutputValue{
					Amount: 2_000_000,
					Assets: &outAssets,
				},
			}},
			TxFee:  1,
			TxMint: &mint,
			TxVotingProcedures: lcommon.VotingProcedures{
				voter: {
					&lcommon.GovActionId{
						TransactionId: betaTestVoteTx,
						GovActionIdx:  1,
					}: lcommon.VotingProcedure{
						Vote: lcommon.GovVoteYes,
						Anchor: &lcommon.GovAnchor{
							Url:      "https://example.invalid/vote",
							DataHash: [32]byte{0x0a},
						},
					},
				},
			},
			TxProposalProcedures: []conway.ConwayProposalProcedure{{
				PPDeposit:       1,
				PPRewardAccount: rewardAccount,
				PPGovAction: conway.ConwayGovAction{
					Type: uint(lcommon.GovActionTypeInfo),
					Action: &lcommon.InfoGovAction{
						Type: uint(lcommon.GovActionTypeInfo),
					},
				},
				PPAnchor: lcommon.GovAnchor{
					Url:      "https://example.invalid/info",
					DataHash: [32]byte{0x0b},
				},
			}},
		},
		WitnessSet: conway.ConwayTransactionWitnessSet{
			BootstrapWitnesses: cbor.NewSetType(
				[]lcommon.BootstrapWitness{{
					PublicKey:  bytes.Repeat([]byte{0x01}, 32),
					Signature:  bytes.Repeat([]byte{0x02}, 64),
					ChainCode:  bytes.Repeat([]byte{0x03}, 32),
					Attributes: []byte{0xa0},
				}},
				false,
			),
			WsRedeemers: conway.ConwayRedeemers{
				Redeemers: map[lcommon.RedeemerKey]lcommon.RedeemerValue{
					{Tag: lcommon.RedeemerTagSpend, Index: 0}: {
						Data:    lcommon.Datum{Data: data.NewInteger(big.NewInt(42))},
						ExUnits: lcommon.ExUnits{Memory: 100, Steps: 200},
					},
					{Tag: lcommon.RedeemerTagMint, Index: 0}: {
						Data:    lcommon.Datum{Data: data.NewInteger(big.NewInt(7))},
						ExUnits: lcommon.ExUnits{Memory: 300, Steps: 400},
					},
				},
			},
		},
		TxIsValid: true,
	}
}

// richChain returns a fixture block followed by a block holding richConwayTx.
func richChain(t *testing.T) []models.Block {
	t.Helper()
	first, err := mockfixtures.GenerateConwayChainWithTransactions(
		1, lcommon.Blake2b256{}, 2, 20, 1,
	)
	require.NoError(t, err)
	rich, err := mockfixtures.NewBlockBuilder(gledger.GetEraById(6)).
		WithBlockNumber(2).
		WithSlot(22).
		WithPreviousHash(first[0].Hash()).
		WithTransactions(richConwayTx(t)).
		Build()
	require.NoError(t, err)
	return modelBlocksFromLedgerBlocks([]gledger.Block{first[0], rich})
}

type betaTestEnv struct {
	h      *utxorpcConnectHarness
	blocks []models.Block
	// richTx is the decoded transaction of the second block.
	richTx lcommon.Transaction
	url    string
	client *connect.Client[betasync.FetchBlockRequest, betasync.FetchBlockResponse]
}

func newBetaTestEnv(t *testing.T) *betaTestEnv {
	t.Helper()
	blocks := richChain(t)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{blocks: blocks})
	// The harness routes are a reconstruction; serve the production table.
	srv := httptest.NewUnstartedServer(h.U.newServeMux())
	srv.Config.Protocols = unencryptedHTTP2Protocols()
	srv.Start()
	t.Cleanup(srv.Close)
	h.Server = srv
	decoded, err := gledger.NewBlockFromCbor(blocks[1].Type, blocks[1].Cbor)
	require.NoError(t, err)
	require.Len(t, decoded.Transactions(), 1)
	return &betaTestEnv{
		h:      h,
		blocks: blocks,
		richTx: decoded.Transactions()[0],
		url:    srv.URL,
	}
}

func betaCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func (e *betaTestEnv) betaSync(opts ...connect.ClientOption) betasyncconnect.SyncServiceClient {
	return betasyncconnect.NewSyncServiceClient(
		e.h.Client, e.url, append([]connect.ClientOption{connect.WithGRPC()}, opts...)...,
	)
}

// requireRichBetaTx asserts every v1beta-only field of richConwayTx. The
// expected values are the constants the transaction was built from.
func requireRichBetaTx(t *testing.T, tx *betacardano.Tx, env *betaTestEnv) {
	t.Helper()

	t.Run("info_action", func(t *testing.T) {
		require.Len(t, tx.GetProposals(), 1)
		require.NotNil(t, tx.GetProposals()[0].GetGovAction().GetInfoAction())
	})
	t.Run("mint_and_burn_quantity", func(t *testing.T) {
		require.Len(t, tx.GetMint(), 1)
		quantities := map[string]int64{}
		for _, asset := range tx.GetMint()[0].GetAssets() {
			require.NotNil(t, asset.GetQuantity(), "asset %s", asset.GetName())
			quantities[string(asset.GetName())] = asset.GetQuantity().GetInt()
		}
		require.Equal(t, map[string]int64{
			string(betaTestMintName): 5000000000,
			string(betaTestBurnName): -3,
		}, quantities)
	})
	t.Run("output_asset_quantity", func(t *testing.T) {
		require.Len(t, tx.GetOutputs(), 1)
		groups := tx.GetOutputs()[0].GetAssets()
		require.Len(t, groups, 1)
		require.Len(t, groups[0].GetAssets(), 1)
		asset := groups[0].GetAssets()[0]
		require.Equal(t, betaTestOutName, asset.GetName())
		require.Equal(t, int64(77), asset.GetQuantity().GetInt())
	})
	t.Run("votes", func(t *testing.T) {
		require.Len(t, tx.GetVotes(), 1)
		vote := tx.GetVotes()[0]
		require.Equal(t, betaTestDRep[:], vote.GetDrep().GetAddrKeyHash())
		require.Len(t, vote.GetVotes(), 1)
		item := vote.GetVotes()[0]
		require.Equal(t, betaTestVoteTx[:], item.GetGovActionId().GetTransactionId())
		require.Equal(t, uint32(1), item.GetGovActionId().GetGovernanceActionIndex())
		require.Equal(t, betacardano.Vote_VOTE_YES, item.GetVote())
		require.Equal(t, "https://example.invalid/vote", item.GetAnchor().GetUrl())
	})
	t.Run("redeemers", func(t *testing.T) {
		redeemers := tx.GetWitnesses().GetRedeemers()
		require.Len(t, redeemers, 2)
		require.Equal(t, betacardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND, redeemers[0].GetPurpose())
		require.Equal(t, uint64(100), redeemers[0].GetExUnits().GetMemory())
		require.Equal(t, uint64(200), redeemers[0].GetExUnits().GetSteps())
		require.Equal(t, int64(42), redeemers[0].GetPayload().GetBigInt().GetInt())
		require.NotEmpty(t, redeemers[0].GetOriginalCbor())
		require.Equal(t, betacardano.RedeemerPurpose_REDEEMER_PURPOSE_MINT, redeemers[1].GetPurpose())
	})
	t.Run("bootstrap_witnesses", func(t *testing.T) {
		bootstrap := tx.GetWitnesses().GetBootstrapWitnesses()
		require.Len(t, bootstrap, 1)
		require.Equal(t, bytes.Repeat([]byte{0x01}, 32), bootstrap[0].GetVkey())
		require.Equal(t, bytes.Repeat([]byte{0x02}, 64), bootstrap[0].GetSignature())
		require.Equal(t, bytes.Repeat([]byte{0x03}, 32), bootstrap[0].GetChainCode())
		require.Equal(t, []byte{0xa0}, bootstrap[0].GetAttributes())
	})
	t.Run("original_cbor", func(t *testing.T) {
		// The stored output encoding, verbatim, as found inside the block.
		require.Len(t, tx.GetOutputs(), 1)
		want := env.richTx.Outputs()[0].Cbor()
		require.NotEmpty(t, want)
		require.True(t, bytes.Contains(env.blocks[1].Cbor, want))
		require.Equal(t, want, tx.GetOutputs()[0].GetOriginalCbor())
	})
}

func TestBetaFetchBlockEncodesBetaFields(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	resp, err := env.betaSync().FetchBlock(
		betaCtx(t),
		connect.NewRequest(&betasync.FetchBlockRequest{
			Ref: []*betasync.BlockRef{{
				Slot: env.blocks[1].Slot, Hash: env.blocks[1].Hash,
			}},
		}),
	)
	require.NoError(t, err)
	require.Len(t, resp.Msg.GetBlock(), 1)
	txs := resp.Msg.GetBlock()[0].GetCardano().GetBody().GetTx()
	require.Len(t, txs, 1)
	requireRichBetaTx(t, txs[0], env)
}

func TestBetaFetchBlockJSON(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	resp, err := env.betaSync(connect.WithProtoJSON()).FetchBlock(
		betaCtx(t),
		connect.NewRequest(&betasync.FetchBlockRequest{
			Ref: []*betasync.BlockRef{{
				Slot: env.blocks[1].Slot, Hash: env.blocks[1].Hash,
			}},
		}),
	)
	require.NoError(t, err)
	txs := resp.Msg.GetBlock()[0].GetCardano().GetBody().GetTx()
	require.Len(t, txs, 1)
	requireRichBetaTx(t, txs[0], env)
}

func TestBetaDumpHistoryEncodesBetaFields(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	resp, err := env.betaSync().DumpHistory(
		betaCtx(t),
		connect.NewRequest(&betasync.DumpHistoryRequest{
			StartToken: &betasync.BlockRef{
				Slot:   env.blocks[0].Slot,
				Hash:   env.blocks[0].Hash,
				Height: env.blocks[0].Number,
			},
			MaxItems: 5,
		}),
	)
	require.NoError(t, err)
	var found bool
	for _, b := range resp.Msg.GetBlock() {
		for _, tx := range b.GetCardano().GetBody().GetTx() {
			if len(tx.GetVotes()) > 0 {
				requireRichBetaTx(t, tx, env)
				found = true
			}
		}
	}
	require.True(t, found, "rich transaction not in DumpHistory page")
}

func TestBetaFollowTipEncodesBetaFields(t *testing.T) {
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
		}),
	)
	require.NoError(t, err)
	require.True(t, stream.Receive(), "stream error: %v", stream.Err())
	if stream.Msg().GetReset_() != nil {
		// The opening reset to the intersection.
		require.True(t, stream.Receive(), "stream error: %v", stream.Err())
	}
	apply := stream.Msg().GetApply()
	require.NotNil(t, apply, "expected an apply action: %v", stream.Msg())
	txs := apply.GetCardano().GetBody().GetTx()
	require.Len(t, txs, 1)
	requireRichBetaTx(t, txs[0], env)
}

func TestBetaWatchTxEncodesBetaFields(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	cli := betawatchconnect.NewWatchServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	)
	stream, err := cli.WatchTx(
		betaCtx(t),
		connect.NewRequest(&betawatch.WatchTxRequest{
			Intersect: []*betawatch.BlockRef{{
				Slot:   env.blocks[0].Slot,
				Hash:   env.blocks[0].Hash,
				Height: env.blocks[0].Number,
			}},
		}),
	)
	require.NoError(t, err)
	richHash := env.richTx.Hash().Bytes()
	for stream.Receive() {
		tx := stream.Msg().GetApply().GetCardano()
		if tx == nil || !bytes.Equal(tx.GetHash(), richHash) {
			continue
		}
		requireRichBetaTx(t, tx, env)
		return
	}
	t.Fatalf("stream ended before the rich transaction: %v", stream.Err())
}

// A v1beta WatchTx Apply carries its containing block as a v1beta block.
func TestBetaWatchTxApplyCarriesContainingBlock(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	ctx := betaCtx(t)
	stored, err := env.h.LS.BlockByHash(ctx, env.blocks[1].Hash)
	require.NoError(t, err)
	cli := betawatchconnect.NewWatchServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	)
	stream, err := cli.WatchTx(
		ctx,
		connect.NewRequest(&betawatch.WatchTxRequest{
			Intersect: []*betawatch.BlockRef{{
				Slot:   env.blocks[0].Slot,
				Hash:   env.blocks[0].Hash,
				Height: env.blocks[0].Number,
			}},
		}),
	)
	require.NoError(t, err)
	require.True(t, stream.Receive(), "WatchTx stream ended: %v", stream.Err())
	apply := stream.Msg().GetApply()
	require.NotNil(t, apply, "expected Apply, got %T", stream.Msg().Action)
	require.Equal(
		t,
		env.richTx.Hash().Bytes(),
		apply.GetCardano().GetHash(),
	)
	block := apply.GetBlock()
	require.NotNil(t, block, "transaction carries no containing block")
	require.NotEmpty(t, stored.Cbor)
	requireNativeBlockEnvelope(t, stored, block.GetNativeBytes())
	header := block.GetCardano().GetHeader()
	require.NotNil(t, header, "containing block has no header")
	require.Equal(t, stored.Slot, header.GetSlot())
	require.Equal(t, stored.Hash, header.GetHash())
	require.Equal(t, stored.Number, header.GetHeight())
	require.Equal(
		t,
		previewSlotMillis(t, stored.Slot),
		block.GetCardano().GetTimestamp(),
		"containing block timestamp",
	)
}

// A v1beta submit service builds mempool items with the v1beta-only fields,
// as the sync, query and watch services build blocks and transactions.
func TestBetaMempoolItemEncodesBetaFields(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	srv := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{Logger: discardLogger()}),
		version: wireV1Beta,
	}
	record := srv.mempoolTxRecord(
		hex.EncodeToString(env.richTx.Hash().Bytes()),
		uint(env.richTx.Type()),
		env.richTx.Cbor(),
		env.richTx,
	)
	converted, err := alphaToBetaMessage(record)
	require.NoError(t, err)
	item, ok := converted.(*betasubmit.TxInMempool)
	require.True(t, ok, "converted to %T", converted)
	require.NotNil(t, item.GetCardano())
	requireRichBetaTx(t, item.GetCardano(), env)
}

func TestBetaReadMempoolEncodesBetaFields(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	ctx := betaCtx(t)
	require.NoError(t, env.h.MP.AddTransaction(
		ctx,
		uint(env.richTx.Type()),
		env.richTx.Cbor(),
	))
	cli := betasubmitconnect.NewSubmitServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	)
	resp, err := cli.ReadMempool(
		ctx,
		connect.NewRequest(&betasubmit.ReadMempoolRequest{}),
	)
	require.NoError(t, err)
	require.Len(t, resp.Msg.GetItems(), 1)
	require.NotNil(t, resp.Msg.GetItems()[0].GetCardano())
	requireRichBetaTx(t, resp.Msg.GetItems()[0].GetCardano(), env)
}

func TestBetaReadTxEncodesBetaFields(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	cli := betaqueryconnect.NewQueryServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	)
	resp, err := cli.ReadTx(
		betaCtx(t),
		connect.NewRequest(&betaquery.ReadTxRequest{
			Hash: env.richTx.Hash().Bytes(),
		}),
	)
	require.NoError(t, err)
	requireRichBetaTx(t, resp.Msg.GetTx().GetCardano(), env)
}

func TestBetaReadUtxosEncodesOriginalCbor(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	cli := betaqueryconnect.NewQueryServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	)
	resp, err := cli.ReadUtxos(
		betaCtx(t),
		connect.NewRequest(&betaquery.ReadUtxosRequest{
			Keys: []*betaquery.TxoRef{{
				Hash:  env.richTx.Hash().Bytes(),
				Index: 0,
			}},
		}),
	)
	require.NoError(t, err)
	require.Len(t, resp.Msg.GetItems(), 1)
	item := resp.Msg.GetItems()[0]
	want := env.richTx.Outputs()[0].Cbor()
	require.NotEmpty(t, want)
	require.Equal(t, want, item.GetNativeBytes())
	require.Equal(t, want, item.GetCardano().GetOriginalCbor())
}

func TestBetaSearchUtxosEncodesOriginalCbor(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	out := env.richTx.Outputs()[0]
	addr, err := out.Address().Bytes()
	require.NoError(t, err)
	cli := betaqueryconnect.NewQueryServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	)
	resp, err := cli.SearchUtxos(
		betaCtx(t),
		connect.NewRequest(&betaquery.SearchUtxosRequest{
			Predicate: &betaquery.UtxoPredicate{
				Match: &betaquery.AnyUtxoPattern{
					UtxoPattern: &betaquery.AnyUtxoPattern_Cardano{
						Cardano: &betacardano.TxOutputPattern{
							Address: &betacardano.AddressPattern{
								ExactAddress: addr,
							},
						},
					},
				},
			},
		}),
	)
	require.NoError(t, err)
	require.Len(t, resp.Msg.GetItems(), 1)
	want := out.Cbor()
	require.NotEmpty(t, want)
	require.Equal(t, want, resp.Msg.GetItems()[0].GetCardano().GetOriginalCbor())
}

// v1alpha responses are unchanged: no v1beta-only fields, and the v1alpha
// encodings of info_action and the mint quantity.
func TestAlphaResponsesUnchangedByBetaSupport(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	cli := syncconnect.NewSyncServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	)
	resp, err := cli.FetchBlock(
		betaCtx(t),
		connect.NewRequest(&alphasync.FetchBlockRequest{
			Ref: []*alphasync.BlockRef{{
				Slot: env.blocks[1].Slot, Hash: env.blocks[1].Hash,
			}},
		}),
	)
	require.NoError(t, err)
	require.Len(t, resp.Msg.GetBlock(), 1)

	ledgerBlock, err := gledger.NewBlockFromCbor(env.blocks[1].Type, env.blocks[1].Cbor)
	require.NoError(t, err)
	// The response before v1beta support: gouroboros' conversion with the
	// canonical asset order and the block's slot time, built without the
	// wire-version builders.
	want, err := ledgerBlock.Utxorpc()
	require.NoError(t, err)
	canonicalizeBlockAssets(want)
	want.Timestamp = previewSlotMillis(t, env.blocks[1].Slot)
	require.True(t, proto.Equal(want, resp.Msg.GetBlock()[0].GetCardano()))

	tx := resp.Msg.GetBlock()[0].GetCardano().GetBody().GetTx()[0]
	require.Equal(t, uint32(lcommon.GovActionTypeInfo), tx.GetProposals()[0].GetGovAction().GetInfoAction())
	require.Empty(t, tx.ProtoReflect().GetUnknown())
	require.Empty(t, tx.GetOutputs()[0].ProtoReflect().GetUnknown())
	require.Empty(t, tx.GetWitnesses().ProtoReflect().GetUnknown())
	var minted int
	for _, asset := range tx.GetMint()[0].GetAssets() {
		require.NotNil(t, asset.GetMintCoin())
		minted++
	}
	require.Equal(t, 2, minted)
}

// A v1beta response carries the stored bytes twice, so MaxResponseBytes
// charges them twice: a limit that holds the v1alpha response exactly is
// exceeded by the v1beta one.
func TestBetaResponseLimitChargesOriginalCbor(t *testing.T) {
	t.Parallel()

	t.Run("FetchBlock", func(t *testing.T) {
		t.Parallel()
		env := newBetaTestEnv(t)
		// Two bytes per block for the [era, block] envelope.
		env.h.U.config.MaxResponseBytes = int64(
			len(env.blocks[0].Cbor) + len(env.blocks[1].Cbor) + 4,
		)
		alpha, err := syncconnect.NewSyncServiceClient(
			env.h.Client, env.url, connect.WithGRPC(),
		).FetchBlock(betaCtx(t), connect.NewRequest(&alphasync.FetchBlockRequest{
			Ref: []*alphasync.BlockRef{
				{Slot: env.blocks[0].Slot, Hash: env.blocks[0].Hash},
				{Slot: env.blocks[1].Slot, Hash: env.blocks[1].Hash},
			},
		}))
		require.NoError(t, err)
		require.Len(t, alpha.Msg.GetBlock(), 2)

		_, err = env.betaSync().FetchBlock(
			betaCtx(t),
			connect.NewRequest(&betasync.FetchBlockRequest{
				Ref: []*betasync.BlockRef{
					{Slot: env.blocks[0].Slot, Hash: env.blocks[0].Hash},
					{Slot: env.blocks[1].Slot, Hash: env.blocks[1].Hash},
				},
			}),
		)
		require.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(err))
	})

	t.Run("ReadUtxos", func(t *testing.T) {
		t.Parallel()
		env := newBetaTestEnv(t)
		out := env.richTx.Outputs()[0].Cbor()
		require.NotEmpty(t, out)
		hash := env.richTx.Hash().Bytes()
		// A repeated key names one output, so the second item is an output
		// of the first block.
		first, err := gledger.NewBlockFromCbor(
			env.blocks[0].Type, env.blocks[0].Cbor,
		)
		require.NoError(t, err)
		firstTx := first.Transactions()[0]
		other := firstTx.Hash().Bytes()
		otherOut := firstTx.Outputs()[0].Cbor()
		require.NotEmpty(t, otherOut)
		env.h.U.config.MaxResponseBytes = int64(len(out) + len(otherOut))

		alpha, err := queryconnect.NewQueryServiceClient(
			env.h.Client, env.url, connect.WithGRPC(),
		).ReadUtxos(betaCtx(t), connect.NewRequest(&query.ReadUtxosRequest{
			Keys: []*query.TxoRef{{Hash: hash}, {Hash: other}},
		}))
		require.NoError(t, err)
		require.Len(t, alpha.Msg.GetItems(), 2)

		_, err = betaqueryconnect.NewQueryServiceClient(
			env.h.Client, env.url, connect.WithGRPC(),
		).ReadUtxos(betaCtx(t), connect.NewRequest(&betaquery.ReadUtxosRequest{
			Keys: []*betaquery.TxoRef{{Hash: hash}, {Hash: other}},
		}))
		require.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(err))
	})
}

// A v1alpha Query response never carries original_cbor either.
func TestAlphaReadUtxosHasNoOriginalCbor(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	cli := queryconnect.NewQueryServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	)
	resp, err := cli.ReadUtxos(
		betaCtx(t),
		connect.NewRequest(&query.ReadUtxosRequest{
			Keys: []*query.TxoRef{{Hash: env.richTx.Hash().Bytes(), Index: 0}},
		}),
	)
	require.NoError(t, err)
	require.Len(t, resp.Msg.GetItems(), 1)
	require.Empty(t, resp.Msg.GetItems()[0].GetCardano().ProtoReflect().GetUnknown())
}

func TestBetaCodecPassesThroughNonAlphaMessages(t *testing.T) {
	t.Parallel()
	codec := &betaCodec{name: "proto"}
	in := &betacardano.Tx{Fee: &betacardano.BigInt{BigInt: &betacardano.BigInt_Int{Int: 9}}}
	raw, err := codec.Marshal(in)
	require.NoError(t, err)
	var out betacardano.Tx
	require.NoError(t, codec.Unmarshal(raw, &out))
	require.True(t, proto.Equal(in, &out))

	_, err = codec.Marshal("not a message")
	require.Error(t, err)
}
