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

package node

import (
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

// The IndexerDB derives its own epoch boundaries, which move the ended
// epoch's recorded donations into the treasury, so indexing a block must
// record its donation the way the ledger does.
func TestIndexerRecordsTreasuryDonations(t *testing.T) {
	t.Parallel()
	addressBytes := make([]byte, 1+common.AddressHashSize)
	addressBytes[0] = common.AddressTypeKeyNone << 4
	addressBytes[1] = 0xd0
	address, err := common.NewAddressFromBytes(addressBytes)
	require.NoError(t, err)
	donating := func(seed byte, donation uint64) *conway.ConwayTransaction {
		tx := stakedPayment(t, seed, address, 2_000_000, "")
		tx.Body.TxDonation = donation
		return tx
	}
	db := indexTransactionBlocks(t, []*conway.ConwayTransaction{
		donating(1, 347_814),
		donating(2, 0),
		donating(3, 1_000_000),
	})

	var donations []models.NetworkDonation
	txn := db.Transaction(context.Background(), false)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		var err error
		donations, err = db.Metadata().ListNetworkDonations(txn.Metadata())
		return err
	}))
	// indexTransactionBlocks puts block i at slot 100+i.
	require.Len(t, donations, 2, "a block without a donation records none")
	require.Equal(t, uint64(100), donations[0].Slot)
	require.Equal(t, uint64(347_814), donations[0].Amount)
	require.Equal(t, uint64(102), donations[1].Slot)
	require.Equal(t, uint64(1_000_000), donations[1].Amount)
}
