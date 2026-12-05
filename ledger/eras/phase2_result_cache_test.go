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
	"math/big"
	"slices"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

// cachingPreprodLedgerState is a preprod ledger state that provides a
// Phase2ResultCache, as ledger.LedgerView does.
type cachingPreprodLedgerState struct {
	preprodLedgerState
	cache *Phase2ResultCache
}

func (s cachingPreprodLedgerState) Phase2ResultCache() *Phase2ResultCache {
	return s.cache
}

// preprodValidationProtocolParams extends the fixture parameters, which carry
// only what script evaluation reads, with preprod's values for the phase-1
// rules ValidateTxConway runs first.
func preprodValidationProtocolParams(
	t testing.TB,
) *conway.ConwayProtocolParameters {
	t.Helper()
	pp := preprodFixtureProtocolParams(t)
	pp.MinFeeA = 44
	pp.MinFeeB = 155381
	pp.MaxBlockBodySize = 90112
	pp.MaxTxSize = 16384
	pp.MaxBlockHeaderSize = 1100
	pp.KeyDeposit = 2000000
	pp.PoolDeposit = 500000000
	pp.MaxEpoch = 18
	pp.AdaPerUtxoByte = 4310
	pp.ExecutionCosts = lcommon.ExUnitPrice{
		MemPrice:  &cbor.Rat{Rat: big.NewRat(577, 10000)},
		StepPrice: &cbor.Rat{Rat: big.NewRat(721, 10000000)},
	}
	pp.MaxBlockExUnits = lcommon.ExUnits{
		Memory: 62000000,
		Steps:  20000000000,
	}
	pp.MaxValueSize = 5000
	pp.CollateralPercentage = 150
	pp.MaxCollateralInputs = 3
	pp.GovActionDeposit = 100000000000
	pp.DRepDeposit = 500000000
	pp.MinFeeRefScriptCostPerByte = &cbor.Rat{Rat: big.NewRat(15, 1)}
	return pp
}

type preprodPhase2Case struct {
	tx     lcommon.Transaction
	slot   uint64
	ls     preprodLedgerState
	inputs []lcommon.Utxo
}

func loadPreprodPhase2Case(
	t testing.TB,
	fixture preprodPlutusFixture,
) preprodPhase2Case {
	t.Helper()
	blk, err := gledger.NewBlockFromCbor(
		gledger.BlockTypeConway,
		readErasFixture(t, fixture.blockFile),
	)
	require.NoError(t, err)
	var tx lcommon.Transaction
	for _, candidate := range blk.Transactions() {
		if candidate.Hash().String() == fixture.txId {
			tx = candidate
		}
	}
	require.NotNil(t, tx)
	var inputTxBytes [][]byte
	_, err = cbor.Decode(readErasFixture(t, fixture.inputsFile), &inputTxBytes)
	require.NoError(t, err)
	ls := preprodLedgerState{mockLedgerState: newMockLedgerState()}
	ls.networkId = uint(lcommon.AddressNetworkTestnet)
	for _, raw := range inputTxBytes {
		inputTx, err := conway.NewConwayTransactionFromCbor(raw)
		require.NoError(t, err)
		for idx, output := range inputTx.Outputs() {
			ls.addUtxo(
				shelley.MustNewShelleyTransactionInput(
					inputTx.Hash().String(),
					idx,
				),
				output,
			)
		}
	}
	var inputs []lcommon.Utxo
	for _, input := range slices.Concat(tx.Inputs(), tx.ReferenceInputs()) {
		utxo, err := ls.UtxoById(input)
		require.NoError(t, err)
		inputs = append(inputs, utxo)
	}
	return preprodPhase2Case{
		tx:     tx,
		slot:   blk.SlotNumber(),
		ls:     ls,
		inputs: inputs,
	}
}

func countSlotTimeReads(
	ls *mockLedgerState,
	validate func() error,
) (int, error) {
	before := ls.slotToTimeCalls
	err := validate()
	return ls.slotToTimeCalls - before, err
}

func TestPhase2ResultCacheSkipsRepeatedEvaluation(t *testing.T) {
	t.Parallel()
	pp := preprodValidationProtocolParams(t)
	for _, fixture := range preprodPlutusFixtures {
		t.Run(fixture.name, func(t *testing.T) {
			c := loadPreprodPhase2Case(t, fixture)
			ls := cachingPreprodLedgerState{
				preprodLedgerState: c.ls,
				cache:              NewPhase2ResultCache(),
			}
			validate := func(state lcommon.LedgerState) (int, error) {
				return countSlotTimeReads(c.ls.mockLedgerState, func() error {
					return ValidateTxConway(c.tx, c.slot, state, pp)
				})
			}
			reads, err := validate(ls)
			require.NoError(t, err)
			// Phase 1, the result key, and TxInfo each convert the TTL.
			require.Equal(t, 3, reads)
			require.Len(t, ls.cache.current, 1)
			for range 2 {
				reads, err := validate(ls)
				require.NoError(t, err)
				require.Equal(
					t, 2, reads, "cache hits skip TxInfo construction",
				)
			}

			// Without a cache there is no key conversion, but every
			// validation still builds TxInfo.
			for range 2 {
				reads, err := validate(c.ls)
				require.NoError(t, err)
				require.Equal(t, 2, reads)
			}
		})
	}
}

func TestPhase2ResultCacheDoesNotCacheFailure(t *testing.T) {
	t.Parallel()
	pp := preprodValidationProtocolParams(t)
	c := loadPreprodPhase2Case(t, preprodPlutusFixtures[1])
	// Midgard's oracle script rejects the validity time when the era clock
	// is a second ahead. The original signed transaction passes phase 1.
	c.ls.clockShift = time.Second
	ls := cachingPreprodLedgerState{
		preprodLedgerState: c.ls,
		cache:              NewPhase2ResultCache(),
	}
	for range 2 {
		reads, err := countSlotTimeReads(c.ls.mockLedgerState, func() error {
			return ValidateTxConway(c.tx, c.slot, ls, pp)
		})
		var failure conway.PlutusScriptFailedError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, lcommon.RedeemerTagMint, failure.Tag)
		require.ErrorContains(t, failure.Err, "error explicitly called")
		require.Equal(t, 3, reads, "failed scripts must be re-evaluated")
	}
	require.Empty(t, ls.cache.current)
	require.Empty(t, ls.cache.previous)
}

func TestConwayPhase2ResultKeyCoversEvaluationInputs(t *testing.T) {
	t.Parallel()
	pp := preprodFixtureProtocolParams(t)
	c := loadPreprodPhase2Case(t, preprodPlutusFixtures[0])
	key := func(
		ls lcommon.LedgerState,
		pp *conway.ConwayProtocolParameters,
		inputs []lcommon.Utxo,
		synthetic bool,
	) phase2ResultKey {
		t.Helper()
		k, ok := conwayPhase2ResultKey(c.tx, ls, pp, inputs, synthetic)
		require.True(t, ok)
		return k
	}
	base := key(c.ls, pp, c.inputs, false)
	require.Equal(t, base, key(c.ls, pp, c.inputs, false), "key must be stable")

	clonePP := func() *conway.ConwayProtocolParameters {
		p := *pp
		p.CostModels = make(map[uint][]int64, len(pp.CostModels))
		for language, params := range pp.CostModels {
			p.CostModels[language] = slices.Clone(params)
		}
		return &p
	}
	otherOutput := c.inputs[1].Output
	changedInputs := make([]lcommon.Utxo, len(c.inputs))
	copy(changedInputs, c.inputs)
	changedInputs[0].Output = otherOutput

	shifted := c.ls
	shifted.clockShift = time.Second
	variants := map[string]phase2ResultKey{
		"synthetic V2 cost model": key(c.ls, pp, c.inputs, true),
		"resolved output":         key(c.ls, pp, changedInputs, false),
		"fewer inputs":            key(c.ls, pp, c.inputs[1:], false),
		"slot to time":            key(shifted, pp, c.inputs, false),
		"protocol major": key(c.ls, func() *conway.ConwayProtocolParameters {
			p := clonePP()
			p.ProtocolVersion.Major++
			return p
		}(), c.inputs, false),
		"protocol minor": key(c.ls, func() *conway.ConwayProtocolParameters {
			p := clonePP()
			p.ProtocolVersion.Minor++
			return p
		}(), c.inputs, false),
		"max tx execution units": key(c.ls, func() *conway.ConwayProtocolParameters {
			p := clonePP()
			p.MaxTxExUnits.Steps++
			return p
		}(), c.inputs, false),
		"cost model parameter": key(c.ls, func() *conway.ConwayProtocolParameters {
			p := clonePP()
			p.CostModels[2][0]++
			return p
		}(), c.inputs, false),
		"cost model length": key(c.ls, func() *conway.ConwayProtocolParameters {
			p := clonePP()
			p.CostModels[2] = append(p.CostModels[2], 0)
			return p
		}(), c.inputs, false),
		"another language": key(c.ls, func() *conway.ConwayProtocolParameters {
			p := clonePP()
			p.CostModels[1] = slices.Clone(p.CostModels[2])
			return p
		}(), c.inputs, false),
	}
	for name, k := range variants {
		require.NotEqual(t, base, k, "%s must change the key", name)
	}

	other := loadPreprodPhase2Case(t, preprodPlutusFixtures[1])
	otherKey, ok := conwayPhase2ResultKey(other.tx, c.ls, pp, c.inputs, false)
	require.True(t, ok)
	require.NotEqual(t, base, otherKey, "the transaction must change the key")
}

func TestPhase2ResultCacheKeepsRecentKeys(t *testing.T) {
	t.Parallel()
	c := NewPhase2ResultCache()
	keyOf := func(i int) phase2ResultKey {
		var k phase2ResultKey
		k[0], k[1], k[2] = byte(i), byte(i>>8), byte(i>>16)
		return k
	}
	// Fill one generation, then keep key 0 in use while filling another.
	for i := range phase2ResultCacheGeneration {
		c.add(keyOf(i))
	}
	for i := phase2ResultCacheGeneration; i < 2*phase2ResultCacheGeneration-1; i++ {
		c.add(keyOf(i))
		if i == phase2ResultCacheGeneration {
			require.True(t, c.contains(keyOf(0)))
		}
	}
	// Admitting one more key starts a third generation and drops the first,
	// except key 0, which the lookup moved forward.
	c.add(keyOf(2 * phase2ResultCacheGeneration))
	require.True(t, c.contains(keyOf(0)))
	require.False(t, c.contains(keyOf(1)))
	require.True(t, c.contains(keyOf(2*phase2ResultCacheGeneration-2)))
	require.True(t, c.contains(keyOf(2*phase2ResultCacheGeneration)))
}

// BenchmarkValidateTxConwayPhase2Cache measures validating a transaction the
// node has already validated, with and without the phase-2 result cache.
func BenchmarkValidateTxConwayPhase2Cache(b *testing.B) {
	pp := preprodValidationProtocolParams(b)
	for _, fixture := range preprodPlutusFixtures {
		c := loadPreprodPhase2Case(b, fixture)
		// Production validation reuses evaluation contexts, and with them
		// the pooled machines that evaluate scripts.
		c.ls.plutusEvalContextCache = NewPlutusEvalContextCache()
		for _, cached := range []bool{false, true} {
			name := fixture.name + "/uncached"
			var ls lcommon.LedgerState = c.ls
			if cached {
				name = fixture.name + "/cached"
				ls = cachingPreprodLedgerState{
					preprodLedgerState: c.ls,
					cache:              NewPhase2ResultCache(),
				}
			}
			b.Run(name, func(b *testing.B) {
				require.NoError(b, ValidateTxConway(c.tx, c.slot, ls, pp))
				b.ReportAllocs()
				for b.Loop() {
					if err := ValidateTxConway(c.tx, c.slot, ls, pp); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func TestPhase2ResultCacheReAddKeepsOlderGeneration(t *testing.T) {
	t.Parallel()
	c := NewPhase2ResultCache()
	keyOf := func(i int) phase2ResultKey {
		var k phase2ResultKey
		k[0], k[1], k[2] = byte(i), byte(i>>8), 0x5a
		return k
	}
	for i := range 2 * phase2ResultCacheGeneration {
		c.add(keyOf(i))
	}
	// The newer generation is full. Adding a key it already holds must not
	// start another generation and drop the older one.
	c.add(keyOf(2*phase2ResultCacheGeneration - 1))
	require.True(t, c.contains(keyOf(0)))
}
