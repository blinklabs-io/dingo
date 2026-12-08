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
	"sync"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/plutigo/cek"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/blinklabs-io/plutigo/syn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPlutusEvalContextCacheSharesContextConcurrently(t *testing.T) {
	t.Parallel()
	cache := NewPlutusEvalContextCache()
	costModel := []int64{1, 2, 3, 4, 5}
	protoVersion := cek.ProtoVersion{Major: 10, Minor: 0}

	const goroutines = 32
	results := make([]*cek.EvalContext, goroutines)
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := range goroutines {
		go func(i int) {
			defer wg.Done()
			ctx, err := cache.get(
				lang.LanguageVersionV2,
				protoVersion,
				costModel,
				false,
			)
			assert.NoError(t, err)
			results[i] = ctx
		}(i)
	}
	wg.Wait()

	for i, ctx := range results {
		require.NotNil(t, ctx, "goroutine %d got a nil EvalContext", i)
		require.Same(
			t,
			results[0],
			ctx,
			"every caller sharing a key must observe the same *cek.EvalContext",
		)
	}
}

func TestPlutusEvalContextCacheKeyCoversEveryComponent(t *testing.T) {
	t.Parallel()
	cache := NewPlutusEvalContextCache()
	baseCostModel := []int64{7, 8, 9}
	baseProto := cek.ProtoVersion{Major: 9, Minor: 0}
	get := func(
		version lang.LanguageVersion,
		proto cek.ProtoVersion,
		params []int64,
		syntheticV2 bool,
	) *cek.EvalContext {
		t.Helper()
		ctx, err := cache.get(version, proto, params, syntheticV2)
		require.NoError(t, err)
		require.NotNil(t, ctx)
		return ctx
	}

	v1 := lang.LanguageVersionV1
	v2 := lang.LanguageVersionV2
	base := get(v1, baseProto, baseCostModel, false)
	require.NotSame(t, base, get(v2, baseProto, baseCostModel, false))
	require.NotSame(t, base,
		get(v1, cek.ProtoVersion{Major: 10}, baseCostModel, false),
	)
	require.NotSame(t, base, get(v1, baseProto, []int64{7, 8, 10}, false))
	require.NotSame(t, base, get(v1, baseProto, baseCostModel, true))
	require.Len(t, cache.entries, 5)
	require.Same(t, base, get(v1, baseProto, baseCostModel, false))

	// Identical concatenated digits and zero extensions represent distinct
	// cost models.
	for _, pair := range [][2][]int64{
		{{1, 23}, {12, 3}},
		{{1, 2}, {1, 2, 0}},
	} {
		ctxA := get(v2, baseProto, pair[0], false)
		ctxB := get(v2, baseProto, pair[1], false)
		require.NotSame(t, ctxA, ctxB)
	}
}

func TestPlutusEvalContextFallsBackWithoutProvider(t *testing.T) {
	t.Parallel()
	protoVersion := cek.ProtoVersion{Major: 10, Minor: 0}
	costModel := []int64{1, 2, 3}
	ls := newMockLedgerState()
	for _, state := range []lcommon.LedgerState{
		ls,
		struct{ lcommon.LedgerState }{ls},
	} {
		first, err := plutusEvalContext(
			state, lang.LanguageVersionV1, protoVersion, costModel, false,
		)
		require.NoError(t, err)
		second, err := plutusEvalContext(
			state, lang.LanguageVersionV1, protoVersion, costModel, false,
		)
		require.NoError(t, err)
		require.NotNil(t, first)
		require.NotNil(t, second)
		require.NotSame(t, first, second)
	}
}

func TestPlutusEvalContextUsesProviderCache(t *testing.T) {
	t.Parallel()
	protoVersion := cek.ProtoVersion{Major: 10, Minor: 0}
	costModel := []int64{1, 2, 3}
	ls := newMockLedgerState()
	ls.plutusEvalContextCache = NewPlutusEvalContextCache()
	first, err := plutusEvalContext(
		ls, lang.LanguageVersionV1, protoVersion, costModel, false,
	)
	require.NoError(t, err)
	require.NotNil(t, first)
	for range 4 {
		ctx, err := plutusEvalContext(
			ls, lang.LanguageVersionV1, protoVersion, costModel, false,
		)
		require.NoError(t, err)
		require.Same(t, first, ctx)
	}
}

// buildMintingV1Script returns a trivial always-succeeding PlutusV1 script
// (a two-argument constant function, matching the shape a minting policy
// evaluates: redeemer and script context) along with its hash.
func buildMintingV1Script(
	t testing.TB,
) (lcommon.PlutusV1Script, lcommon.ScriptHash) {
	t.Helper()
	program := &syn.Program[syn.DeBruijn]{
		Version: lang.LanguageVersionV1,
		Term: &syn.Lambda[syn.DeBruijn]{
			Body: &syn.Lambda[syn.DeBruijn]{
				Body: &syn.Constant{Con: &syn.Unit{}},
			},
		},
	}
	flatProgram, err := syn.Encode(program)
	require.NoError(t, err)
	scriptBytes, err := cbor.Encode(flatProgram)
	require.NoError(t, err)
	plutusScript := lcommon.PlutusV1Script(scriptBytes)
	return plutusScript, plutusScript.Hash()
}

// Not parallel because the phase-1 rule tables are replaced.
func TestConwayEvalContextCacheReusedAcrossValidateAndEvaluate(t *testing.T) {
	plutusScript, scriptHash := buildMintingV1Script(t)
	assetMint := lcommon.NewMultiAsset[lcommon.MultiAssetTypeMint](
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeMint{
			lcommon.Blake2b224(scriptHash): {
				cbor.NewByteString([]byte("asset")): big.NewInt(1),
			},
		},
	)
	tx := &mockConwayFeeTx{
		mockFeeTx: mockFeeTx{
			txType: txTypeAlonzo,
			witnesses: &mockWitnessSet{
				plutusV1Scripts: []lcommon.PlutusV1Script{plutusScript},
				redeemers: &mockRedeemers{
					entries: []struct {
						key lcommon.RedeemerKey
						val lcommon.RedeemerValue
					}{
						{
							key: lcommon.RedeemerKey{
								Tag:   lcommon.RedeemerTagMint,
								Index: 0,
							},
							val: lcommon.RedeemerValue{
								// Generous declared budget: the point of
								// this test is cache reuse, not budget
								// comparison, so both the restrictive and
								// exact evaluation paths must succeed
								// cleanly.
								ExUnits: lcommon.ExUnits{
									Steps:  1_000_000,
									Memory: 1_000_000,
								},
							},
						},
					},
				},
			},
		},
		assetMint: &assetMint,
	}

	origAll := conwayUtxoValidationRules
	origPhase1 := conwayPhase1UtxoValidationRules
	t.Cleanup(func() {
		conwayUtxoValidationRules = origAll
		conwayPhase1UtxoValidationRules = origPhase1
	})
	conwayUtxoValidationRules = nil
	conwayPhase1UtxoValidationRules = nil

	ls := newMockLedgerState()
	ls.plutusEvalContextCache = NewPlutusEvalContextCache()
	pp := &conway.ConwayProtocolParameters{
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
			Major: 9,
		},
		MaxTxExUnits: lcommon.ExUnits{
			Steps:  1_000_000,
			Memory: 1_000_000,
		},
		CostModels: map[uint][]int64{
			0: defaultMachineCostModel(t, lang.LanguageVersionV1),
		},
	}

	err := ValidateTxConway(tx, 0, ls, pp)
	require.NoError(t, err)

	requireEvalContextReuse(t, ls.plutusEvalContextCache, func() error {
		_, _, _, err := EvaluateTxConway(tx, ls, pp)
		return err
	})
}

// Not parallel because the phase-1 rule tables are replaced.
func TestConwayEvalContextCacheNotSharedAcrossDifferentProtocolParams(
	t *testing.T,
) {
	plutusScript, scriptHash := buildMintingV1Script(t)
	assetMint := lcommon.NewMultiAsset[lcommon.MultiAssetTypeMint](
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeMint{
			lcommon.Blake2b224(scriptHash): {
				cbor.NewByteString([]byte("asset")): big.NewInt(1),
			},
		},
	)
	newTx := func() *mockConwayFeeTx {
		return &mockConwayFeeTx{
			mockFeeTx: mockFeeTx{
				txType: txTypeAlonzo,
				witnesses: &mockWitnessSet{
					plutusV1Scripts: []lcommon.PlutusV1Script{plutusScript},
					redeemers: &mockRedeemers{
						entries: []struct {
							key lcommon.RedeemerKey
							val lcommon.RedeemerValue
						}{
							{
								key: lcommon.RedeemerKey{
									Tag:   lcommon.RedeemerTagMint,
									Index: 0,
								},
								val: lcommon.RedeemerValue{
									ExUnits: lcommon.ExUnits{
										Steps:  1_000_000,
										Memory: 1_000_000,
									},
								},
							},
						},
					},
				},
			},
			assetMint: &assetMint,
		}
	}

	origAll := conwayUtxoValidationRules
	origPhase1 := conwayPhase1UtxoValidationRules
	t.Cleanup(func() {
		conwayUtxoValidationRules = origAll
		conwayPhase1UtxoValidationRules = origPhase1
	})
	conwayUtxoValidationRules = nil
	conwayPhase1UtxoValidationRules = nil

	ls := newMockLedgerState()
	ls.plutusEvalContextCache = NewPlutusEvalContextCache()

	// currentEraPParams: protocol major 9, one cost model.
	currentEraPParams := &conway.ConwayProtocolParameters{
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{Major: 9},
		MaxTxExUnits: lcommon.ExUnits{
			Steps:  1_000_000,
			Memory: 1_000_000,
		},
		CostModels: map[uint][]int64{
			0: defaultMachineCostModel(t, lang.LanguageVersionV1),
		},
	}
	// prevEraPParams: same major version, but a different cost model, as a
	// governance-enacted cost-model change at the era boundary would produce.
	prevEraCostModel := append(
		[]int64(nil),
		defaultMachineCostModel(t, lang.LanguageVersionV1)...,
	)
	prevEraCostModel[0]++
	prevEraPParams := &conway.ConwayProtocolParameters{
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{Major: 9},
		MaxTxExUnits: lcommon.ExUnits{
			Steps:  1_000_000,
			Memory: 1_000_000,
		},
		CostModels: map[uint][]int64{
			0: prevEraCostModel,
		},
	}

	cache := ls.plutusEvalContextCache
	contextKey := func(pp *conway.ConwayProtocolParameters) string {
		return string(appendPlutusEvalContextKey(
			nil, lang.LanguageVersionV1, pp.ProtocolVersion.Major,
			false, pp.CostModels[0],
		))
	}
	currentKey := contextKey(currentEraPParams)
	previousKey := contextKey(prevEraPParams)

	require.NoError(t, ValidateTxConway(newTx(), 0, ls, currentEraPParams))
	current := cache.entries[currentKey]
	require.NotNil(t, current)
	require.NotNil(t, current.ctx)
	original, lastUsed := current.ctx, current.lastUsed

	require.NoError(t, ValidateTxConway(newTx(), 0, ls, prevEraPParams))
	require.Len(t, cache.entries, 2)
	previous := cache.entries[previousKey]
	require.NotNil(t, previous)
	require.NotNil(t, previous.ctx)
	require.NotSame(t, original, previous.ctx)
	require.Equal(t, lastUsed, current.lastUsed)

	require.NoError(t, ValidateTxConway(newTx(), 0, ls, currentEraPParams))
	require.Len(t, cache.entries, 2)
	require.Same(t, current, cache.entries[currentKey])
	require.Same(t, original, current.ctx)
	require.Greater(t, current.lastUsed, lastUsed)
}

// Not parallel because the phase-1 rule tables are replaced.
func TestAlonzoBabbageEvalContextCacheReusedAcrossValidateAndEvaluate(
	t *testing.T,
) {
	disablePhase1RulesForTest(t)
	origAlonzo := alonzoUtxoValidationRules
	t.Cleanup(func() { alonzoUtxoValidationRules = origAlonzo })
	alonzoUtxoValidationRules = nil

	exUnits := lcommon.ExUnits{Steps: 10_000_000, Memory: 10_000_000}
	testCases := []struct {
		name     string
		version  lang.LanguageVersion
		validate func(lcommon.Transaction, lcommon.LedgerState) error
		evaluate func(lcommon.Transaction, lcommon.LedgerState) error
	}{
		{
			name:    "alonzo v1",
			version: lang.LanguageVersionV1,
			validate: func(tx lcommon.Transaction, ls lcommon.LedgerState) error {
				return ValidateTxAlonzo(
					tx,
					0,
					ls,
					&alonzo.AlonzoProtocolParameters{
						ProtocolMajor: 6,
						MaxTxExUnits:  exUnits,
						CostModels: map[uint][]int64{
							0: defaultMachineCostModel(
								t,
								lang.LanguageVersionV1,
							),
						},
					},
				)
			},
			evaluate: func(tx lcommon.Transaction, ls lcommon.LedgerState) error {
				_, _, _, err := EvaluateTxAlonzo(
					tx,
					ls,
					&alonzo.AlonzoProtocolParameters{
						ProtocolMajor: 6,
						MaxTxExUnits:  exUnits,
						CostModels: map[uint][]int64{
							0: defaultMachineCostModel(
								t,
								lang.LanguageVersionV1,
							),
						},
					},
				)
				return err
			},
		},
		{
			name:    "babbage v1",
			version: lang.LanguageVersionV1,
		},
		{
			name:    "babbage v2",
			version: lang.LanguageVersionV2,
		},
	}
	babbagePParams := func() *babbage.BabbageProtocolParameters {
		return &babbage.BabbageProtocolParameters{
			ProtocolMajor: 7,
			MaxTxExUnits:  exUnits,
			CostModels: map[uint][]int64{
				0: defaultMachineCostModel(t, lang.LanguageVersionV1),
				1: defaultMachineCostModel(t, lang.LanguageVersionV2),
			},
		}
	}
	for i := range testCases {
		if testCases[i].validate != nil {
			continue
		}
		testCases[i].validate = func(tx lcommon.Transaction, ls lcommon.LedgerState) error {
			return ValidateTxBabbage(tx, 0, ls, babbagePParams())
		}
		testCases[i].evaluate = func(tx lcommon.Transaction, ls lcommon.LedgerState) error {
			_, _, _, err := EvaluateTxBabbage(tx, ls, babbagePParams())
			return err
		}
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ls := newMockLedgerState()
			ls.plutusEvalContextCache = NewPlutusEvalContextCache()
			tx := newConwayValidityOutcomeTx(
				t,
				true,
				tc.version,
				false,
				exUnits,
			)

			require.NoError(t, tc.validate(tx, ls))
			requireEvalContextReuse(t, ls.plutusEvalContextCache, func() error {
				return tc.evaluate(tx, ls)
			})
		})
	}
}

// The preceding validation must populate the cache. The next call must
// update the same entry's recency, which would not happen on cache bypass.
func requireEvalContextReuse(
	t *testing.T,
	cache *PlutusEvalContextCache,
	use func() error,
) {
	t.Helper()
	require.Len(t, cache.entries, 1)
	for key, entry := range cache.entries {
		original, lastUsed := entry.ctx, entry.lastUsed
		require.NotNil(t, original)
		require.NoError(t, use())
		require.Len(t, cache.entries, 1)
		require.Same(t, entry, cache.entries[key])
		require.Same(t, original, entry.ctx)
		require.Greater(t, entry.lastUsed, lastUsed)
		return
	}
}

func TestPlutusEvalContextCacheEntryAfterPanicReturnsError(t *testing.T) {
	t.Parallel()
	cache := NewPlutusEvalContextCache()
	version := lang.LanguageVersionV1
	protoVersion := cek.ProtoVersion{Major: 10, Minor: 0}
	costModel := []int64{1, 2, 3}
	key := appendPlutusEvalContextKey(
		nil, version, protoVersion.Major, false, costModel,
	)
	entry := cache.entryForKey(key)

	// sync.Once marks a panicking build as done without a context.
	require.Panics(t, func() {
		entry.once.Do(func() { panic("construction failed") })
	})
	ctx, err := cache.get(version, protoVersion, costModel, false)
	require.ErrorIs(t, err, errPlutusEvalContextBuildPanicked)
	require.Nil(t, ctx)
}

// evalContextCacheTestCostModel returns a cost-model list unique to i, so
// each i is a distinct cache key.
func evalContextCacheTestCostModel(i int) []int64 {
	return []int64{1, 2, 3, int64(i)}
}

func evalContextCacheLen(c *PlutusEvalContextCache) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// TestPlutusEvalContextCacheBoundsEntries proves a stream of distinct keys,
// such as successive governance cost-model updates, cannot grow the cache
// past plutusEvalContextCacheMaxEntries.
func TestPlutusEvalContextCacheBoundsEntries(t *testing.T) {
	t.Parallel()
	cache := NewPlutusEvalContextCache()
	protoVersion := cek.ProtoVersion{Major: 10, Minor: 0}
	for i := range plutusEvalContextCacheMaxEntries * 3 {
		ctx, err := cache.get(
			lang.LanguageVersionV2,
			protoVersion,
			evalContextCacheTestCostModel(i),
			false,
		)
		require.NoError(t, err)
		require.NotNil(t, ctx)
		require.LessOrEqual(
			t,
			evalContextCacheLen(cache),
			plutusEvalContextCacheMaxEntries,
		)
	}
	require.Equal(
		t,
		plutusEvalContextCacheMaxEntries,
		evalContextCacheLen(cache),
	)
}

// TestPlutusEvalContextCacheEvictsLeastRecentlyUsed proves admission to a
// full cache evicts the least recently used key, not a key still in use, and
// that an evicted key is rebuilt on its next lookup.
func TestPlutusEvalContextCacheEvictsLeastRecentlyUsed(t *testing.T) {
	t.Parallel()
	cache := NewPlutusEvalContextCache()
	protoVersion := cek.ProtoVersion{Major: 10, Minor: 0}
	get := func(i int) *cek.EvalContext {
		t.Helper()
		ctx, err := cache.get(
			lang.LanguageVersionV2,
			protoVersion,
			evalContextCacheTestCostModel(i),
			false,
		)
		require.NoError(t, err)
		require.NotNil(t, ctx)
		return ctx
	}
	first := make([]*cek.EvalContext, plutusEvalContextCacheMaxEntries)
	for i := range plutusEvalContextCacheMaxEntries {
		first[i] = get(i)
	}
	// Key 0 is the oldest insertion but the most recent use, so key 1 is the
	// least recently used when the new key is admitted.
	require.Same(t, first[0], get(0))
	get(plutusEvalContextCacheMaxEntries)

	require.Same(t, first[0], get(0), "a recently used key must survive")

	rebuilt := get(1)
	require.NotSame(t, first[1], rebuilt)
}

// BenchmarkPlutusEvalContextPerBlock measures EvalContext construction for
// one block's worth of same-version PlutusV3 redeemers. The cached case
// starts every block from an empty cache, so it pays one build per block and
// never benefits from reuse across blocks.
func BenchmarkPlutusEvalContextPerBlock(b *testing.B) {
	const redeemersPerBlock = 16
	costModel := defaultMachineCostModel(b, lang.LanguageVersionV3)
	protoVersion := cek.ProtoVersion{Major: 10}

	b.Run("uncached", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			for range redeemersPerBlock {
				if _, err := cek.NewEvalContext(
					lang.LanguageVersionV3,
					protoVersion,
					costModel,
				); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("cached", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			cache := NewPlutusEvalContextCache()
			for range redeemersPerBlock {
				if _, err := cache.get(
					lang.LanguageVersionV3,
					protoVersion,
					costModel,
					false,
				); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
