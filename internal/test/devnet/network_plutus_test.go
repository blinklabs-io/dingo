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
	"math/big"
	"strings"
	"testing"
	"time"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
	cardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
)

func TestIndependentBudgetsMatchEveryRedeemerAndTotal(t *testing.T) {
	t.Parallel()
	reference := []byte(
		`[{"scriptHash":"` + strings.Repeat(
			"01",
			28,
		) + `","executionUnits":{"memory":5,"steps":7},"lovelaceCost":2},{"scriptHash":"` + strings.Repeat(
			"02",
			28,
		) + `","executionUnits":{"memory":3,"steps":5},"lovelaceCost":1}]`,
	)
	keys := []lcommon.RedeemerKey{
		{Tag: lcommon.RedeemerTagSpend, Index: 1},
		{Tag: lcommon.RedeemerTagMint, Index: 0},
	}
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
	require.NoError(t, compareReferenceBudgets(reference, result, keys))
	result.Redeemers[0].Purpose = cardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND
	result.Redeemers[0].Index = 2
	require.NoError(
		t,
		compareReferenceBudgets(reference, result, []lcommon.RedeemerKey{
			{Tag: lcommon.RedeemerTagSpend, Index: 1},
			{Tag: lcommon.RedeemerTagSpend, Index: 2},
		}),
	)
	result.Redeemers[0].Purpose = cardano.RedeemerPurpose_REDEEMER_PURPOSE_MINT
	result.Redeemers[0].Index = 0
	result.Redeemers[1].Index = 0
	require.ErrorContains(
		t,
		compareReferenceBudgets(reference, result, keys),
		"redeemer identity",
	)
	result.Redeemers[1].Index = 1
	result.Redeemers[0].ExUnits.Steps++
	require.ErrorContains(
		t,
		compareReferenceBudgets(reference, result, keys),
		"budget differs",
	)
	result.Redeemers[0].ExUnits.Steps--
	result.ExUnits.Memory++
	require.ErrorContains(
		t,
		compareReferenceBudgets(reference, result, keys),
		"total execution",
	)
	result.ExUnits.Memory--
	result.Errors = []*cardano.EvalError{{Msg: "script failed"}}
	require.ErrorContains(
		t,
		compareReferenceBudgets(reference, result, keys),
		"verdict",
	)
	result.Errors = nil
	missing := []byte(
		strings.Replace(string(reference), `"steps":5`, `"other":5`, 1),
	)
	require.ErrorContains(
		t,
		compareReferenceBudgets(missing, result, keys),
		"reference budget",
	)
}

func TestEvaluationSystemStartMatchesExactNetworkInstant(t *testing.T) {
	t.Parallel()
	declared := time.Date(2026, time.April, 1, 10, 12, 24, 123456789, time.UTC)
	actual := &localstatequery.SystemStartResult{
		Year:        *big.NewInt(2026),
		Day:         91,
		Picoseconds: *big.NewInt(36_744_123_456_789_000),
	}
	require.NoError(t, verifyDeclaredSystemStart(declared, actual))
	require.NoError(
		t,
		verifyDeclaredSystemStart(
			declared.In(time.FixedZone("offset", 3600)),
			actual,
		),
	)
	require.Error(t, verifyDeclaredSystemStart(declared.Add(time.Hour), actual))
	actual.Picoseconds.Add(&actual.Picoseconds, big.NewInt(1))
	require.Error(t, verifyDeclaredSystemStart(declared, actual))
	require.Error(t, verifyDeclaredSystemStart(declared, nil))
}

func TestOracleSystemStartNormalizesOnlyRepresentableInstants(t *testing.T) {
	t.Parallel()
	for _, value := range []string{"2026-11-30T02:00:00+01:00", "2026-11-30T01:00:00.000000000000Z"} {
		got, err := referenceCLISystemStart(value)
		require.NoError(t, err)
		require.Equal(t, "2026-11-30T01:00:00Z", got)
	}
	for _, value := range []string{"2026-11-30T01:00:00.1Z", "2026-11-30T01:00:00.00000000001Z"} {
		_, err := referenceCLISystemStart(value)
		require.ErrorContains(t, err, "fractional")
	}
}
