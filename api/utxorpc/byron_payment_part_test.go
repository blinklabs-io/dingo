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
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	query "github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
	betacardano "github.com/utxorpc/go-codegen/utxorpc/v1beta/cardano"
	betaquery "github.com/utxorpc/go-codegen/utxorpc/v1beta/query"
	betaqueryconnect "github.com/utxorpc/go-codegen/utxorpc/v1beta/query/queryconnect"
	"google.golang.org/protobuf/proto"
)

// byronTestAddress is a preview Byron address whose root gOuroboros reports
// as its payment key hash.
const byronTestAddress = "FHnt4NL7yPXn3KvXHXnucT1Q1K394szEFSHWwsMagzfEPiw7dqX4DTPm9gdWeMc"

func byronTestAddr(t *testing.T) (common.Address, []byte, []byte) {
	t.Helper()
	addr, err := common.NewAddress(byronTestAddress)
	require.NoError(t, err)
	require.Equal(t, uint8(common.AddressTypeByron), addr.Type())
	raw, err := addr.Bytes()
	require.NoError(t, err)
	root := addr.PaymentKeyHash().Bytes()
	require.Len(t, root, common.AddressHashSize)
	return addr, raw, root
}

// CIP-19 gives a Byron address no payment part, so a PaymentPart pattern never
// matches one, even when it names the address root. The exact address still
// matches, and the delegation part never did.
func TestAddressPatternPaymentPartNeverMatchesByron(t *testing.T) {
	t.Parallel()
	addr, raw, root := byronTestAddr(t)
	u := txPatternTestUtxorpc(t)
	out := &txPatternTestOutput{addr: addr}

	require.Equal(t, predNoMatch, u.addressPatternMatchesOutput(
		out, &cardano.AddressPattern{PaymentPart: root},
	))
	require.Equal(t, predNoMatch, u.addressPatternMatchesOutput(
		out, &cardano.AddressPattern{DelegationPart: root},
	))
	require.Equal(t, predMatch, u.addressPatternMatchesOutput(
		out, &cardano.AddressPattern{ExactAddress: raw},
	))

	tx := &txPatternTestTx{outs: []common.TransactionOutput{out}}
	require.Equal(t, predNoMatch, u.matchesTxPattern(tx, &cardano.TxPattern{
		Produces: &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{PaymentPart: root},
		},
	}))
	require.Equal(t, predNoMatch, u.matchesTxPattern(tx, &cardano.TxPattern{
		HasAddress: &cardano.AddressPattern{PaymentPart: root},
	}))
	require.Equal(t, predMatch, u.matchesTxPattern(tx, &cardano.TxPattern{
		Produces: &cardano.TxOutputPattern{
			Address: &cardano.AddressPattern{ExactAddress: raw},
		},
	}))
}

// The IndexerDB's payment index keys a Byron output by its root, which serves
// exact-address reads of Byron addresses. A SearchUtxos PaymentPart read
// still must not return Byron outputs, on either API version, and paging over
// the candidates it skips still ends.
func TestSearchUtxosPaymentPartSkipsByronOutputs(t *testing.T) {
	t.Parallel()
	const maxHistoryItems = 3
	core := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks:       20,
		maxHistoryItems: maxHistoryItems,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	addr, raw, root := byronTestAddr(t)
	const outputs = 2 * (maxHistoryItems + 1)
	rows := indexSearchTestOutputs(ctx, t, core, addr, 0x30, outputs)
	for _, row := range rows {
		require.Equal(t, root, row.PaymentKey,
			"the premise: the index keys the output by its root")
	}

	require.Zero(t, alphaSearchCount(ctx, t, core,
		&cardano.AddressPattern{PaymentPart: root}))
	require.Equal(t, outputs, alphaSearchCount(ctx, t, core,
		&cardano.AddressPattern{ExactAddress: raw}))
	require.Zero(t, betaSearchCount(ctx, t, core,
		&betacardano.AddressPattern{PaymentPart: root}))
	require.Equal(t, outputs, betaSearchCount(ctx, t, core,
		&betacardano.AddressPattern{ExactAddress: raw}))
}

// A SearchUtxos delegation part of zeros returns no Byron or enterprise
// output on either API version, though both report zeros as their stake key
// hash: neither carries a stake credential.
func TestSearchUtxosDelegationPartSkipsOutputsWithoutStakeCredential(
	t *testing.T,
) {
	t.Parallel()
	core := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks:       20,
		maxHistoryItems: 3,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	byron, _, _ := byronTestAddr(t)
	enterprise, err := common.NewAddressFromParts(
		common.AddressTypeKeyNone,
		common.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x11}, common.AddressHashSize),
		nil,
	)
	require.NoError(t, err)
	enterpriseRaw, err := enterprise.Bytes()
	require.NoError(t, err)
	const outputs = 3
	indexSearchTestOutputs(ctx, t, core, byron, 0x31, outputs)
	indexSearchTestOutputs(ctx, t, core, enterprise, 0x32, outputs)

	zero := make([]byte, common.AddressHashSize)
	require.Zero(t, alphaSearchCount(ctx, t, core,
		&cardano.AddressPattern{DelegationPart: zero}))
	require.Zero(t, betaSearchCount(ctx, t, core,
		&betacardano.AddressPattern{DelegationPart: zero}))
	require.Equal(t, outputs, alphaSearchCount(ctx, t, core,
		&cardano.AddressPattern{ExactAddress: enterpriseRaw}))
	require.Equal(t, outputs, betaSearchCount(ctx, t, core,
		&betacardano.AddressPattern{ExactAddress: enterpriseRaw}))
}

// indexSearchTestOutputs stores n outputs at addr in the IndexerDB, under a
// transaction id filled with txFill, and returns their rows.
func indexSearchTestOutputs(
	ctx context.Context,
	t *testing.T,
	core *utxorpcConnectHarness,
	addr common.Address,
	txFill byte,
	n int,
) []models.Utxo {
	t.Helper()
	outCbor := predicateTestOutput(t, addr)
	out, err := gledger.NewTransactionOutputFromCbor(outCbor)
	require.NoError(t, err)
	rows := make([]models.Utxo, 0, n)
	for i := range n {
		row, err := models.UtxoLedgerToModel(common.Utxo{
			Id: &txPatternTestInput{
				id:  common.NewBlake2b256(bytes.Repeat([]byte{txFill}, 32)),
				idx: uint32(i), //nolint:gosec // small test value
			},
			Output: out,
		}, 1)
		require.NoError(t, err)
		require.NoError(t, core.IndexerDB.Transaction(ctx, true).Do(
			func(txn *database.Txn) error {
				if err := core.IndexerDB.CreateUtxo(ctx, txn, &row); err != nil {
					return err
				}
				return txn.BlobStore().SetUtxo(
					txn.Blob(), row.TxId, row.OutputIdx, outCbor,
				)
			},
		))
		rows = append(rows, row)
	}
	return rows
}

// alphaSearchCount pages a v1alpha SearchUtxos address search two items at
// a time and returns how many outputs it found.
func alphaSearchCount(
	ctx context.Context,
	t *testing.T,
	core *utxorpcConnectHarness,
	p *cardano.AddressPattern,
) int {
	t.Helper()
	client := queryconnect.NewQueryServiceClient(
		core.Client, core.Server.URL, connect.WithGRPC(),
	)
	n := 0
	token := ""
	for pages := 0; ; pages++ {
		require.Less(t, pages, 50, "paging did not end")
		res, err := client.SearchUtxos(ctx, connect.NewRequest(
			&query.SearchUtxosRequest{
				Predicate: addressPredicate(p), MaxItems: 2,
				StartToken: token,
			},
		))
		require.NoError(t, err)
		n += len(res.Msg.GetItems())
		token = res.Msg.GetNextToken()
		if token == "" {
			return n
		}
	}
}

// betaSearchCount is alphaSearchCount for v1beta.
func betaSearchCount(
	ctx context.Context,
	t *testing.T,
	core *utxorpcConnectHarness,
	p *betacardano.AddressPattern,
) int {
	t.Helper()
	client := betaqueryconnect.NewQueryServiceClient(
		core.Client, core.Server.URL, connect.WithGRPC(),
	)
	n := 0
	token := ""
	for pages := 0; ; pages++ {
		require.Less(t, pages, 50, "paging did not end")
		req := &betaquery.SearchUtxosRequest{
			Predicate: &betaquery.UtxoPredicate{
				Match: &betaquery.AnyUtxoPattern{
					UtxoPattern: &betaquery.AnyUtxoPattern_Cardano{
						Cardano: &betacardano.TxOutputPattern{Address: p},
					},
				},
			},
			MaxItems: proto.Int32(2),
		}
		if token != "" {
			req.StartToken = new(token)
		}
		res, err := client.SearchUtxos(ctx, connect.NewRequest(req))
		require.NoError(t, err)
		n += len(res.Msg.GetItems())
		token = res.Msg.GetNextToken()
		if token == "" {
			return n
		}
	}
}

// An address without a stake credential reports 28 zero bytes as its stake
// key hash, so a delegation part of zeros must not match it: Byron,
// enterprise and pointer addresses carry no delegation credential.
func TestAddressPatternDelegationPartNeedsStakeCredential(t *testing.T) {
	t.Parallel()
	byron, _, _ := byronTestAddr(t)
	payment := bytes.Repeat([]byte{0x11}, common.AddressHashSize)
	enterprise, err := common.NewAddressFromParts(
		common.AddressTypeKeyNone,
		common.AddressNetworkTestnet,
		payment,
		nil,
	)
	require.NoError(t, err)
	zero := make([]byte, common.AddressHashSize)
	u := txPatternTestUtxorpc(t)
	for name, addr := range map[string]common.Address{
		"byron":      byron,
		"enterprise": enterprise,
	} {
		out := &txPatternTestOutput{addr: addr}
		require.Equal(t, predNoMatch, u.addressPatternMatchesOutput(
			out, &cardano.AddressPattern{DelegationPart: zero},
		), name)
	}
}
