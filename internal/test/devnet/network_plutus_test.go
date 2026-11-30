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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	cardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
)

func TestIndependentBudgetsMatchEveryRedeemerAndTotal(t *testing.T) {
	t.Parallel()
	reference := []byte(
		`[{"scriptHash":"` + strings.Repeat(
			"01",
			28,
		) + `","executionUnits":{"memory":3,"steps":5},"lovelaceCost":1},{"scriptHash":"` + strings.Repeat(
			"02",
			28,
		) + `","executionUnits":{"memory":5,"steps":7},"lovelaceCost":2}]`,
	)
	result := &cardano.TxEval{
		ExUnits: &cardano.ExUnits{Memory: 8, Steps: 12},
		Redeemers: []*cardano.Redeemer{
			{
				Purpose: cardano.RedeemerPurpose_REDEEMER_PURPOSE_MINT,
				Index:   0,
				ExUnits: &cardano.ExUnits{Memory: 5, Steps: 7},
			},
			{
				Purpose: cardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND,
				Index:   1,
				ExUnits: &cardano.ExUnits{Memory: 3, Steps: 5},
			},
		},
	}
	require.NoError(t, compareReferenceBudgets(reference, result))
	result.Redeemers[0].ExUnits.Steps++
	require.ErrorContains(
		t,
		compareReferenceBudgets(reference, result),
		"budget differs",
	)
	result.Redeemers[0].ExUnits.Steps--
	result.ExUnits.Memory++
	require.ErrorContains(
		t,
		compareReferenceBudgets(reference, result),
		"total execution",
	)
	result.ExUnits.Memory--
	result.Errors = []*cardano.EvalError{{Msg: "script failed"}}
	require.ErrorContains(
		t,
		compareReferenceBudgets(reference, result),
		"verdict",
	)
	result.Errors = nil
	missing := []byte(
		strings.Replace(string(reference), `"steps":5`, `"other":5`, 1),
	)
	require.ErrorContains(
		t,
		compareReferenceBudgets(missing, result),
		"reference budget",
	)
}
