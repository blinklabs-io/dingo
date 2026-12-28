// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ledger

import (
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

// An evaluation request names no era, so the API decodes a transaction of a
// Babbage ledger as Conway.
func TestEvaluateTxReadsAGuessedEraInTheLedgerEra(t *testing.T) {
	t.Parallel()
	guessed := func(t *testing.T, body map[uint]any) gledger.Transaction {
		t.Helper()
		raw, err := cbor.Encode([]any{body, map[uint]any{}, true, nil})
		require.NoError(t, err)
		tx, err := conway.NewConwayTransactionFromCbor(raw)
		require.NoError(t, err)
		return tx
	}
	var evaluated []int
	ls := newFakeEraLedgerState(newStorageFaultTestDB(t), nil, nil)
	ls.currentEra = eras.EraDesc{
		Id: babbage.EraIdBabbage,
		EvaluateTxFunc: func(
			tx lcommon.Transaction,
			_ lcommon.LedgerState,
			_ lcommon.ProtocolParameters,
		) (
			uint64,
			lcommon.ExUnits,
			map[lcommon.RedeemerKey]lcommon.ExUnits,
			error,
		) {
			evaluated = append(evaluated, tx.Type())
			return 0, lcommon.ExUnits{}, nil, nil
		},
	}
	ls.currentPParams = &babbage.BabbageProtocolParameters{}
	ls.publishSnapshotsLocked()
	body := map[uint]any{0: []any{}, 1: []any{}, 2: uint64(0)}

	_, _, _, err := ls.EvaluateTx(guessed(t, body))
	require.NoError(t, err)

	body[22] = uint64(1) // a donation, which Babbage does not have
	_, _, _, err = ls.EvaluateTx(guessed(t, body))
	var mismatch *gledger.EraMismatch
	require.ErrorAs(t, err, &mismatch)
	require.Equal(t, []int{babbage.EraIdBabbage}, evaluated)
}
