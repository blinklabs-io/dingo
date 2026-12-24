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

package database

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/stretchr/testify/require"
)

func babbageTestDecode(data []byte) (any, error) {
	var update babbage.BabbageProtocolParameterUpdate
	_, err := cbor.Decode(data, &update)
	return update, err
}

func babbageTestApply(
	current lcommon.ProtocolParameters,
	update any,
) (lcommon.ProtocolParameters, error) {
	pp := current.(*babbage.BabbageProtocolParameters)
	u := update.(babbage.BabbageProtocolParameterUpdate)
	pp.Update(&u)
	return pp, nil
}

func babbageTestClone(
	current lcommon.ProtocolParameters,
) (lcommon.ProtocolParameters, error) {
	pp := *current.(*babbage.BabbageProtocolParameters)
	return &pp, nil
}

func alonzoTestDecode(data []byte) (any, error) {
	var update alonzo.AlonzoProtocolParameterUpdate
	_, err := cbor.Decode(data, &update)
	return update, err
}

func alonzoTestApply(
	current lcommon.ProtocolParameters,
	update any,
) (lcommon.ProtocolParameters, error) {
	pp := current.(*alonzo.AlonzoProtocolParameters)
	u := update.(alonzo.AlonzoProtocolParameterUpdate)
	pp.Update(&u)
	return pp, nil
}

func alonzoTestClone(
	current lcommon.ProtocolParameters,
) (lcommon.ProtocolParameters, error) {
	pp := *current.(*alonzo.AlonzoProtocolParameters)
	return &pp, nil
}

// classicTestEra is the update system of the submission epoch's era.
type classicTestEra struct {
	id     uint
	decode func([]byte) (any, error)
	apply  func(
		lcommon.ProtocolParameters,
		any,
	) (lcommon.ProtocolParameters, error)
	clone   func(lcommon.ProtocolParameters) (lcommon.ProtocolParameters, error)
	current func() lcommon.ProtocolParameters
}

var (
	classicTestAlonzo = classicTestEra{
		id:     alonzo.EraIdAlonzo,
		decode: alonzoTestDecode,
		apply:  alonzoTestApply,
		clone:  alonzoTestClone,
		current: func() lcommon.ProtocolParameters {
			return &alonzo.AlonzoProtocolParameters{
				MinFeeA:            44,
				MaxBlockBodySize:   65536,
				MaxTxSize:          16384,
				MaxBlockHeaderSize: 1100,
				ProtocolMajor:      5,
			}
		},
	}
	classicTestBabbage = classicTestEra{
		id:     babbage.EraIdBabbage,
		decode: babbageTestDecode,
		apply:  babbageTestApply,
		clone:  babbageTestClone,
		current: func() lcommon.ProtocolParameters {
			return &babbage.BabbageProtocolParameters{
				MinFeeA:            44,
				MaxBlockBodySize:   65536,
				MaxTxSize:          16384,
				MaxBlockHeaderSize: 1100,
				ProtocolMajor:      7,
				AdaPerUtxoByte:     4000,
			}
		},
	}
)

// runEraEnactment stores proposals in order, with epoch 2 in prevEra and the
// submission epoch 3 in era, and returns the parameters that
// ComputeAndApplyPParamUpdates, ForecastPParamUpdates and ApplyPParamUpdates
// produce for the boundary into epoch 4, after checking that all three agree.
func runEraEnactment(
	t *testing.T,
	prevEra uint,
	era classicTestEra,
	proposals []classicTestProposal,
) lcommon.ProtocolParameters {
	t.Helper()
	db, err := newIndexerTestDatabase(t)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	results := make([]lcommon.ProtocolParameters, 0, 3)
	for _, mode := range []string{"compute", "forecast", "apply"} {
		txn := db.Transaction(context.Background(), true)
		bindTestPayloads(t, db, txn)
		require.NoError(t, db.SetEpoch(
			classicTestEpochStart-100, classicTestSubmissionEpoch-1,
			nil, nil, nil, nil, prevEra, 1, 100, txn,
		))
		require.NoError(t, db.SetEpoch(
			classicTestEpochStart, classicTestSubmissionEpoch,
			nil, nil, nil, nil, era.id, 1, 100, txn,
		))
		for _, p := range proposals {
			require.NoError(t, db.SetPParamUpdate(
				[]byte{p.genesis}, p.cbor, p.slot, p.epoch, txn,
			))
		}
		result := era.current()
		switch mode {
		case "compute":
			result, _, err = db.ComputeAndApplyPParamUpdates(
				context.Background(),
				classicTestEpochStart+100,
				classicTestEnactEpoch,
				era.id,
				2,
				result,
				era.decode,
				era.apply,
				nil,
				txn,
			)
		case "forecast":
			result, err = db.ForecastPParamUpdates(
				classicTestEnactEpoch, 2, result,
				era.decode, era.apply, era.clone, txn,
			)
		case "apply":
			err = db.ApplyPParamUpdates(
				context.Background(),
				classicTestEpochStart+100, classicTestEnactEpoch,
				era.id, 2,
				&result, era.decode, era.apply, txn,
			)
		}
		require.NoError(t, err, mode)
		require.NoError(t, txn.Rollback())
		txn.Release()
		results = append(results, result)
	}
	require.Equal(t, results[0], results[1], "forecast disagrees with rollover")
	require.Equal(t, results[0], results[2], "apply disagrees with rollover")
	return results[0]
}

// An update proposed in the last Alonzo epoch for the first Babbage epoch is
// held as the reference's Babbage upgradePParamsUpdate translates it: without
// d (key 12) and extraEntropy (key 13), and with coinsPerUTxOWord (key 17)
// turned into coinsPerUTxOByte by integer division by 8.
func TestClassicPParamCarriedIntoBabbageIsTranslated(t *testing.T) {
	t.Parallel()
	perWord := map[uint64]any{17: uint64(34482)}
	perByte := map[uint64]any{17: uint64(4310)}
	alonzoShape := map[uint64]any{
		0:  uint64(200),
		12: cbor.RawMessage{0xd8, 0x1e, 0x82, 0x01, 0x02},
		13: cbor.RawMessage{0x81, 0x00},
		17: uint64(34482),
	}
	for _, tc := range []struct {
		name      string
		prevEra   uint
		proposals func(t *testing.T) []classicTestProposal
		wantFee   uint
		wantByte  uint64
	}{
		{
			name:    "carried from Alonzo is divided by 8",
			prevEra: alonzo.EraIdAlonzo,
			proposals: func(t *testing.T) []classicTestProposal {
				return []classicTestProposal{
					classicProposal(t, 1, 250, perWord),
					classicProposal(t, 2, 260, perWord),
				}
			},
			wantFee:  44,
			wantByte: 4310,
		},
		{
			name:    "carried from Alonzo drops d and extraEntropy",
			prevEra: alonzo.EraIdAlonzo,
			proposals: func(t *testing.T) []classicTestProposal {
				return []classicTestProposal{
					classicProposal(t, 1, 250, alonzoShape),
					classicProposal(t, 2, 260, alonzoShape),
				}
			},
			wantFee:  200,
			wantByte: 4310,
		},
		{
			name:    "carried from Alonzo votes with the same Babbage value",
			prevEra: alonzo.EraIdAlonzo,
			proposals: func(t *testing.T) []classicTestProposal {
				return []classicTestProposal{
					classicProposal(t, 1, 250, perWord),
					classicProposal(t, 2, 310, perByte),
				}
			},
			wantFee:  44,
			wantByte: 4310,
		},
		{
			name:    "made in Babbage is not translated",
			prevEra: alonzo.EraIdAlonzo,
			proposals: func(t *testing.T) []classicTestProposal {
				return []classicTestProposal{
					classicProposal(t, 1, 310, perWord),
					classicProposal(t, 2, 320, perWord),
				}
			},
			wantFee:  44,
			wantByte: 34482,
		},
		{
			name:    "carried within Babbage is not translated",
			prevEra: babbage.EraIdBabbage,
			proposals: func(t *testing.T) []classicTestProposal {
				return []classicTestProposal{
					classicProposal(t, 1, 250, perWord),
					classicProposal(t, 2, 260, perWord),
				}
			},
			wantFee:  44,
			wantByte: 34482,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := runEraEnactment(
				t, tc.prevEra, classicTestBabbage, tc.proposals(t),
			).(*babbage.BabbageProtocolParameters)
			require.Equal(t, tc.wantFee, got.MinFeeA, "enacted minFeeA")
			require.Equal(
				t, tc.wantByte, got.AdaPerUtxoByte,
				"enacted coinsPerUTxOByte",
			)
		})
	}
}

// An update proposed in the last Mary epoch for the first Alonzo epoch is held
// as the reference's Alonzo upgradePParamsUpdate translates it: without
// minUTxOValue (key 15).
func TestClassicPParamCarriedIntoAlonzoIsTranslated(t *testing.T) {
	t.Parallel()
	maryShape := map[uint64]any{0: uint64(200), 15: uint64(1000000)}
	got := runEraEnactment(
		t, mary.EraIdMary, classicTestAlonzo,
		[]classicTestProposal{
			classicProposal(t, 1, 250, maryShape),
			classicProposal(t, 2, 260, maryShape),
		},
	).(*alonzo.AlonzoProtocolParameters)
	require.Equal(t, uint(200), got.MinFeeA, "enacted minFeeA")
}

// Translating into the highest era identifier ends: the era walk must not
// wrap past it.
func TestTranslateClassicUpdateToMaxEra(t *testing.T) {
	t.Parallel()
	raw := classicUpdate(t, map[uint64]any{15: uint64(1), 17: uint64(34482)})
	type result struct {
		out []byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		out, err := TranslateClassicUpdate(raw, mary.EraIdMary, math.MaxUint)
		done <- result{out, err}
	}()
	select {
	case r := <-done:
		require.NoError(t, r.err)
		require.Equal(
			t,
			classicUpdate(t, map[uint64]any{17: uint64(4310)}),
			r.out,
		)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "translation into the highest era did not end")
	}
}
