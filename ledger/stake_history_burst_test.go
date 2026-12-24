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

package ledger

import (
	"encoding/binary"
	"slices"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// stagedStakeHistoryReader serves a fixed committed stake history.
type stagedStakeHistoryReader struct {
	committed map[string][]StakeEvent
}

func (stagedStakeHistoryReader) RegistrationHistoryLoaded() (bool, error) {
	return true, nil
}

func (r stagedStakeHistoryReader) StakeHistory(
	ref models.StakeCredentialRef,
) ([]StakeEvent, error) {
	return slices.Clone(r.committed[ref.MapKey()]), nil
}

func (stagedStakeHistoryReader) StakeCredentialsInRange(
	_, _ uint64,
) ([]models.StakeCredentialRef, error) {
	return nil, nil
}

func (stagedStakeHistoryReader) DRepDeposit(
	uint8,
	[]byte,
) (*uint64, error) {
	return nil, nil
}

func (stagedStakeHistoryReader) DRepDepositAt(
	uint8,
	[]byte,
	uint64,
) (*uint64, error) {
	return nil, nil
}

func testStakeRef(i int) models.StakeCredentialRef {
	k := make([]byte, 28)
	//nolint:gosec // a small test index
	binary.BigEndian.PutUint32(k, uint32(i))
	return models.NewStakeCredentialRef(0, k)
}

// TestStakeHistoryReRegistrationBurstStaysFast stages, in one apply
// transaction, 3000 alternating registrations and deregistrations of one
// stake credential among 500 other credentials' registrations. After each
// certificate it reads the credential's history, as validating the next
// certificate of it does (StakeCredentialDeposit and StakeRegistration in
// ledger/view.go). Each read used to copy every staged batch and, for each
// staged event of the credential, run a delete over all of its events, so a
// read cost the square of the credential's staged events and the chunk their
// cube. It does not run in parallel with the package's other tests, so they
// do not eat its budget.
func TestStakeHistoryReRegistrationBurstStaysFast(t *testing.T) {
	testutil.SkipUnderRace(t, "single-goroutine timing of the stake history "+
		"reads; TestStagedStakeHistoryViewMatchesSequentialApply covers "+
		"their result")
	const (
		otherCreds = 500
		certs      = 3000
		budget     = 10 * time.Second
	)
	hot := testStakeRef(0)
	r := stagedStakeHistoryReader{committed: map[string][]StakeEvent{}}
	r.committed[hot.MapKey()] = []StakeEvent{{
		Slot: 100, Registered: true, Class: StakeClassLegacy,
	}}
	txn := &overlayTxn{}
	batch := &utxoSetBatch{txn: txn, seq: 1}
	ls := &LedgerState{
		utxoSetBatches: map[ledgerdb.Txn]*utxoSetBatch{txn: batch},
	}
	for i := 1; i <= otherCreds; i++ {
		n := uint64(i) //nolint:gosec // i > 0
		ls.stageStakeEvent(txn, testStakeRef(i), StakeEvent{
			Slot: 500, Position: n << 32, Registered: true,
		})
	}
	start := time.Now()
	for i := range certs {
		n := uint64(i) //nolint:gosec // i >= 0
		ls.stageStakeEvent(txn, hot, StakeEvent{
			Slot:       1000 + n/50,
			Position:   (n % 50) << 32,
			Registered: i%2 == 1,
			Class:      StakeClassOther,
		})
		events, err := ls.stakeHistoryView(r, txn, hot)
		require.NoError(t, err)
		require.Len(t, events, i+2)
		require.Equal(t, i%2 == 1, events[len(events)-1].Registered)
		if elapsed := time.Since(start); elapsed > budget {
			t.Fatalf(
				"stake history reads took %s for %d of %d certificates",
				elapsed, i+1, certs,
			)
		}
	}
	t.Logf("%d certificates read in %s", certs, time.Since(start))
}
