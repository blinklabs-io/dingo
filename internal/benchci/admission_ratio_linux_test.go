//go:build linux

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

package benchci

import (
	"encoding/json"
	"math"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
)

func ratioRow(
	seq uint64,
	processed, rejected uint64,
	location string,
) AdmissionWindowRow {
	return AdmissionWindowRow{
		Source:      "oracle",
		Sequence:    seq,
		Complete:    true,
		Processed:   processed,
		NotAccepted: rejected,
		Accepted:    processed - rejected,
		Membership:  HostMembership{Location: location},
	}
}

func ratioRational(value AdmissionRatioFraction) *big.Rat {
	return new(
		big.Rat,
	).SetFrac(new(big.Int).SetUint64(value.NotAccepted), new(big.Int).SetUint64(value.Processed))
}

func TestAdmissionRatioKeepsBoundaryBatchesAtomic(t *testing.T) {
	t.Parallel()
	rows := []AdmissionWindowRow{
		ratioRow(1, 10, 5, "inside"),
		ratioRow(2, 8, 2, "boundary"),
		ratioRow(3, 3, 3, "boundary"),
		ratioRow(4, 100, 0, "before"),
		ratioRow(5, 100, 100, "after"),
	}
	result, err := BoundAdmissionRatio(rows, true)
	require.NoError(t, err)
	require.EqualValues(t, 10, result.ProcessedLower)
	require.EqualValues(t, 21, *result.ProcessedUpper)
	require.EqualValues(t, 7, result.Lower.NotAccepted)
	require.EqualValues(t, 18, result.Lower.Processed)
	require.EqualValues(t, 8, result.Upper.NotAccepted)
	require.EqualValues(t, 13, result.Upper.Processed)
	require.Equal(t, []string{`"oracle"/""/2`}, result.Lower.BoundaryMembers)
	require.Equal(t, []string{`"oracle"/""/3`}, result.Upper.BoundaryMembers)
	require.Empty(t, result.Unavailable)
	raw, err := json.Marshal(result)
	require.NoError(t, err)
	var decoded AdmissionRatioBounds
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, result, decoded)
}

func TestAdmissionRatioBoundsMatchIndependentOptionalSubsetEnumeration(
	t *testing.T,
) {
	t.Parallel()
	types := [][2]uint64{{0, 0}, {1, 0}, {1, 1}, {2, 1}, {3, 3}}
	for required := uint64(1); required <= 3; required++ {
		for rejected := uint64(0); rejected <= required; rejected++ {
			for count := 0; count <= 4; count++ {
				combinations := 1
				for range count {
					combinations *= len(types)
				}
				for encoding := 0; encoding < combinations; encoding++ {
					rows := []AdmissionWindowRow{
						ratioRow(1, required, rejected, "inside"),
					}
					value := encoding
					for i := 0; i < count; i++ {
						pair := types[value%len(types)]
						value /= len(types)
						rows = append(
							rows,
							ratioRow(uint64(i+2), pair[0], pair[1], "boundary"),
						)
					}
					var low, high *big.Rat
					for mask := 0; mask < (1 << count); mask++ {
						p, r := required, rejected
						for i, row := range rows[1:] {
							if mask&(1<<i) != 0 {
								p += row.Processed
								r += row.NotAccepted
							}
						}
						ratio := new(
							big.Rat,
						).SetFrac(new(big.Int).SetUint64(r), new(big.Int).SetUint64(p))
						if low == nil || ratio.Cmp(low) < 0 {
							low = ratio
						}
						if high == nil || ratio.Cmp(high) > 0 {
							high = ratio
						}
					}
					actual, err := BoundAdmissionRatio(rows, true)
					require.NoError(t, err)
					require.Zero(t, ratioRational(*actual.Lower).Cmp(low))
					require.Zero(t, ratioRational(*actual.Upper).Cmp(high))
				}
			}
		}
	}
}

func TestAdmissionRatioPreservesEmptyAndIncompletePopulations(t *testing.T) {
	t.Parallel()
	for _, rows := range [][]AdmissionWindowRow{nil, {ratioRow(1, 0, 0, "inside")}, {ratioRow(1, 3, 2, "boundary")}} {
		result, err := BoundAdmissionRatio(rows, true)
		require.NoError(t, err)
		require.Nil(t, result.Lower)
		require.Nil(t, result.Upper)
		require.NotNil(t, result.ProcessedUpper)
		require.NotEmpty(t, result.Unavailable)
	}
	for _, incomplete := range []AdmissionWindowRow{{Complete: false}, ratioRow(2, 4, 3, "unqualified")} {
		rows := []AdmissionWindowRow{ratioRow(1, 2, 1, "inside"), incomplete}
		result, err := BoundAdmissionRatio(rows, true)
		require.NoError(t, err)
		require.EqualValues(t, 2, result.ProcessedLower)
		require.Nil(t, result.ProcessedUpper)
		require.Nil(t, result.Lower)
		require.Nil(t, result.Upper)
		require.Contains(t, result.Unavailable, "incomplete")
	}
	result, err := BoundAdmissionRatio(
		[]AdmissionWindowRow{ratioRow(1, 2, 1, "inside")},
		false,
	)
	require.NoError(t, err)
	require.Nil(t, result.ProcessedUpper)
	require.Nil(t, result.Lower)
}

func TestAdmissionRatioUsesExactWideCrossProductsAndChecksOverflow(
	t *testing.T,
) {
	t.Parallel()
	a := AdmissionRatioFraction{
		Processed:   math.MaxUint64,
		NotAccepted: math.MaxUint64 / 2,
	}
	b := AdmissionRatioFraction{
		Processed:   math.MaxUint64,
		NotAccepted: math.MaxUint64/2 + 1,
	}
	require.Negative(t, compareAdmissionFraction(a, b))
	require.Positive(t, compareAdmissionFraction(b, a))
	result, err := BoundAdmissionRatio(
		[]AdmissionWindowRow{ratioRow(1, a.Processed, a.NotAccepted, "inside")},
		true,
	)
	require.NoError(t, err)
	require.Equal(t, a, *result.Lower)
	require.Equal(t, a, *result.Upper)
	_, err = BoundAdmissionRatio(
		[]AdmissionWindowRow{
			ratioRow(1, math.MaxUint64, 0, "inside"),
			ratioRow(2, 1, 1, "boundary"),
		},
		true,
	)
	require.ErrorContains(t, err, "overflows")
}

func TestAdmissionRatioRejectsContradictoryCountsIdentitiesAndMembership(
	t *testing.T,
) {
	t.Parallel()
	for _, mutate := range []func(*[]AdmissionWindowRow){
		func(rows *[]AdmissionWindowRow) { (*rows)[0].Accepted = 3 },
		func(rows *[]AdmissionWindowRow) { (*rows)[0].NotAccepted = 0 },
		func(rows *[]AdmissionWindowRow) { (*rows)[0].Source = "" },
		func(rows *[]AdmissionWindowRow) { (*rows)[0].Sequence = 0 },
		func(rows *[]AdmissionWindowRow) { *rows = append(*rows, (*rows)[0]) },
		func(rows *[]AdmissionWindowRow) { (*rows)[0].Membership.Location = "other" },
	} {
		rows := []AdmissionWindowRow{ratioRow(1, 2, 1, "inside")}
		mutate(&rows)
		_, err := BoundAdmissionRatio(rows, true)
		require.Error(t, err)
	}
}
