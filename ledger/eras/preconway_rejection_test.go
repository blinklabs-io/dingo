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

package eras

import (
	"testing"

	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/stretchr/testify/require"
)

// TestPreConwayRuleFailureDetailTypedNilParams checks that a typed-nil
// protocol-parameter pointer, which satisfies the validators' type
// assertions, leaves a rule failure without detail instead of panicking.
func TestPreConwayRuleFailureDetailTypedNilParams(t *testing.T) {
	t.Parallel()
	tx := &alonzo.AlonzoTransaction{}
	params := map[string]lcommon.ProtocolParameters{
		"alonzo":  (*alonzo.AlonzoProtocolParameters)(nil),
		"babbage": (*babbage.BabbageProtocolParameters)(nil),
	}
	failures := map[string]error{
		"missing cost model": lcommon.MissingCostModelError{Version: 1},
		"output too big": mary.OutputTooBigUtxoError{
			Outputs: []lcommon.TransactionOutput{&alonzo.AlonzoTransactionOutput{}},
		},
	}
	for paramsName, pp := range params {
		for failureName, failure := range failures {
			t.Run(paramsName+"/"+failureName, func(t *testing.T) {
				t.Parallel()
				var got error
				require.NotPanics(t, func() {
					got = preConwayRuleFailureDetail(failure, tx, 0, nil, pp)
				})
				require.Equal(t, failure, got)
			})
		}
	}
}

// TestPreConwayValidateTxTypedNilParams checks that the Alonzo and Babbage
// validators reject a typed-nil protocol-parameter pointer as incompatible.
func TestPreConwayValidateTxTypedNilParams(t *testing.T) {
	t.Parallel()
	tx := &alonzo.AlonzoTransaction{}
	var alonzoErr, babbageErr error
	require.NotPanics(t, func() {
		alonzoErr = ValidateTxAlonzo(tx, 0, nil, (*alonzo.AlonzoProtocolParameters)(nil))
	})
	require.ErrorIs(t, alonzoErr, ErrIncompatibleProtocolParams)
	require.NotPanics(t, func() {
		babbageErr = ValidateTxBabbage(tx, 0, nil, (*babbage.BabbageProtocolParameters)(nil))
	})
	require.ErrorIs(t, babbageErr, ErrIncompatibleProtocolParams)
}
