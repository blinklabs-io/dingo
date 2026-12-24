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
	"testing"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
)

func seedDatumIndex(t *testing.T) (*database.Database, []byte) {
	t.Helper()
	core, err := dbtest.NewDatabase(t, &database.Config{})
	require.NoError(t, err)
	index, err := dbtest.NewIndexerDatabase(t, core, dbtest.IndexerOptions{})
	require.NoError(t, err)
	indexed := []byte{0x01}
	archive := testutil.NewPayloadArchive()
	index.Metadata().(types.PayloadResolverSetter).SetPayloadResolver(archive)
	require.NoError(t, index.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			txn.Metadata().(types.PayloadLocatorSetter).SetPayloadLocator(
				archive,
			)
			return index.SetDatum(indexed, 1, txn)
		},
	))
	return index, lcommon.Blake2b256Hash(indexed).Bytes()
}

// A rollback can invalidate the independent datum index while the ledger
// supplies an inline datum missing from that index.
func TestReadDataRefusesAnInvalidatedDatumIndex(t *testing.T) {
	t.Parallel()
	index, indexedHash := seedDatumIndex(t)
	inline := []byte{0x02}
	hash := lcommon.Blake2b256Hash(inline).Bytes()
	ledger := &datumFallbackLedger{datums: map[string]*models.Datum{
		string(hash): {Hash: hash, RawDatum: inline},
	}}
	ready := func(ReadinessKind) (bool, error) {
		return len(ledger.requested) == 0, nil
	}
	srv := newQuerySrv(NewFeatureLedgerQueryDatabase(
		ledger, index, stableDatumGeneration, false, ready,
	))
	resp, err := srv.ReadData(t.Context(), connect.NewRequest(
		&query.ReadDataRequest{Keys: [][]byte{indexedHash, hash}},
	))
	require.Equal(t, [][]byte{hash}, ledger.requested)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.Nil(t, resp)
}

func TestReadDataIndexedSnapshot(t *testing.T) {
	t.Parallel()
	index, indexedHash := seedDatumIndex(t)
	inline := []byte{0x02}
	inlineHash := lcommon.Blake2b256Hash(inline).Bytes()
	before := ochainsync.Tip{
		Point:       ocommon.NewPoint(10, bytes.Repeat([]byte{0xaa}, 32)),
		BlockNumber: 5,
	}
	fork, moved, height := before, before, before
	fork.Point.Hash = bytes.Repeat([]byte{0xbb}, 32)
	moved.Point.Slot++
	height.BlockNumber++
	for _, tc := range []struct {
		name            string
		after           ochainsync.Tip
		invalidate      bool
		wantUnavailable bool
	}{
		{name: "stable", after: before},
		{name: "same slot fork", after: fork, wantUnavailable: true},
		{name: "changed slot", after: moved, wantUnavailable: true},
		{name: "changed height", after: height, wantUnavailable: true},
		{name: "index invalidated", after: before, invalidate: true, wantUnavailable: true},
	} {
		for _, source := range []string{"indexed", "mixed"} {
			t.Run(source+"/"+tc.name, func(t *testing.T) {
				tip := before
				ledger := &datumFallbackLedger{
					datums: map[string]*models.Datum{
						string(inlineHash): {
							Hash:     inlineHash,
							RawDatum: inline,
						},
					},
					tip: func() ochainsync.Tip {
						current := tip
						tip = tc.after
						return current
					},
				}
				keys := [][]byte{indexedHash}
				if source == "mixed" {
					keys = append(keys, inlineHash)
				}
				checks := 0
				ready := func(kind ReadinessKind) (bool, error) {
					require.Equal(t, ReadinessDatumIndex, kind)
					checks++
					return checks == 1 || !tc.invalidate, nil
				}
				srv := newQuerySrv(NewFeatureLedgerQueryDatabase(
					ledger, index, stableDatumGeneration, false, ready,
				))
				resp, err := srv.ReadData(t.Context(), connect.NewRequest(
					&query.ReadDataRequest{Keys: keys},
				))
				if tc.wantUnavailable {
					require.Equal(
						t,
						connect.CodeUnavailable,
						connect.CodeOf(err),
					)
					require.Nil(t, resp)
				} else {
					require.NoError(t, err)
					require.Equal(t, before.Point.Hash, resp.Msg.GetLedgerTip().GetHash())
					require.Len(t, resp.Msg.GetValues(), len(keys))
					for i, value := range resp.Msg.GetValues() {
						require.Equal(t, keys[i], value.GetKey())
					}
				}
				if source == "indexed" {
					require.Zero(t, ledger.inlineReads)
				} else {
					require.Equal(t, [][]byte{inlineHash}, ledger.requested)
				}
			})
		}
	}
}
