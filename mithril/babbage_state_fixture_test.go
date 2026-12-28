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

package mithril

import (
	"bytes"
	"encoding/hex"
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lbabbage "github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

var (
	babbageGenesisKey = bytes.Repeat([]byte{0xa1}, 28)
	babbageDelegate   = bytes.Repeat([]byte{0xd1}, 28)
	babbageVRF        = bytes.Repeat([]byte{0xe1}, 32)
)

// babbageGenesisDelegatesJSON is the genesis file's genDelegs entry that
// matches a state holding babbageGenesisKey delegated to babbageDelegate.
func babbageGenesisDelegatesJSON() map[string]any {
	return map[string]any{
		hex.EncodeToString(babbageGenesisKey): map[string]any{
			"delegate": hex.EncodeToString(babbageDelegate),
			"vrf":      hex.EncodeToString(babbageVRF),
		},
	}
}

func babbageTestPParams() *lbabbage.BabbageProtocolParameters {
	return &lbabbage.BabbageProtocolParameters{
		MinFeeA:            44,
		MinFeeB:            155381,
		MaxBlockBodySize:   65536,
		MaxTxSize:          16384,
		MaxBlockHeaderSize: 1100,
		KeyDeposit:         2000000,
		PoolDeposit:        500000000,
		MaxEpoch:           18,
		NOpt:               500,
		A0:                 &cbor.Rat{Rat: big.NewRat(3, 10)},
		Rho:                &cbor.Rat{Rat: big.NewRat(3, 1000)},
		Tau:                &cbor.Rat{Rat: big.NewRat(1, 5)},
		ProtocolMajor:      8,
		MinPoolCost:        340000000,
		AdaPerUtxoByte:     4310,
		CostModels:         map[uint][]int64{1: {0}},
		ExecutionCosts: lcommon.ExUnitPrice{
			MemPrice:  &cbor.Rat{Rat: big.NewRat(577, 10000)},
			StepPrice: &cbor.Rat{Rat: big.NewRat(721, 10000000)},
		},
		MaxTxExUnits: lcommon.ExUnits{
			Memory: 10000000, Steps: 10000000000,
		},
		MaxBlockExUnits: lcommon.ExUnits{
			Memory: 50000000, Steps: 40000000000,
		},
		MaxValueSize:         5000,
		CollateralPercentage: 150,
		MaxCollateralInputs:  3,
	}
}

// babbageLedgerState is a clean Babbage ledger state taken at slot, in epoch 0
// of an era that starts at slot 0, with no pending protocol-parameter update,
// instantaneous reward or genesis delegation. withGenDelegs records the
// delegation of babbageGenesisKey; otherwise the state has none.
func babbageLedgerState(
	t *testing.T,
	slot uint64,
	hash []byte,
	withGenDelegs bool,
) []byte {
	t.Helper()
	return babbageLedgerStateWith(t, slot, hash, withGenDelegs, nil)
}

// babbageLedgerStateWith is babbageLedgerState with the given accounts UMap;
// nil is an empty one.
func babbageLedgerStateWith(
	t *testing.T,
	slot uint64,
	hash []byte,
	withGenDelegs bool,
	accounts any,
) []byte {
	t.Helper()
	emptyMap := map[uint64]uint64{}
	if accounts == nil {
		accounts = []any{emptyMap, emptyMap}
	}
	var genDelegs any = emptyMap
	if withGenDelegs {
		key, err := cbor.Encode(babbageGenesisKey)
		require.NoError(t, err)
		val, err := cbor.Encode([]any{babbageDelegate, babbageVRF})
		require.NoError(t, err)
		entry := append(append([]byte{0xa1}, key...), val...)
		genDelegs = cbor.RawMessage(entry)
	}
	dState, err := cbor.Encode([]any{
		accounts,
		emptyMap,
		genDelegs,
		[]any{emptyMap, emptyMap, uint64(0), uint64(0)},
	})
	require.NoError(t, err)
	pState, err := cbor.Encode([]any{emptyMap, emptyMap, emptyMap, emptyMap})
	require.NoError(t, err)
	certState, err := cbor.Encode([]any{
		cbor.RawMessage(pState), cbor.RawMessage(dState),
	})
	require.NoError(t, err)
	pp, err := cbor.Encode(babbageTestPParams())
	require.NoError(t, err)
	govState, err := cbor.Encode([]any{
		emptyMap, emptyMap,
		cbor.RawMessage(pp), cbor.RawMessage(pp),
		[]any{uint64(0)},
	})
	require.NoError(t, err)

	tip := []any{[]any{slot, uint64(7), hash}}
	utxoState := []any{
		emptyMap, uint64(2_000_000), uint64(0),
		cbor.RawMessage(govState), emptyMap,
	}
	epochState := []any{
		[]any{uint64(10), uint64(20)},
		[]any{cbor.RawMessage(certState), utxoState},
		[]any{
			[]any{emptyMap, emptyMap},
			[]any{emptyMap, emptyMap},
			[]any{emptyMap, emptyMap},
		},
		[]any{emptyMap, uint64(0)},
	}
	nes := []any{uint64(0), emptyMap, emptyMap, epochState}
	bound := []any{uint64(0), uint64(0), uint64(0)}
	current := []any{bound, []any{tip, nes, []any{}}}
	neutral := []any{uint64(0)}
	praos := []any{
		slot, emptyMap,
		neutral, neutral, neutral, neutral, neutral, neutral,
	}
	telescope := func(cur any) []any {
		flat := []any{cur}
		for range 5 {
			flat = append([]any{[]any{bound, bound}}, flat...)
		}
		return flat
	}
	data, err := cbor.Encode([]any{
		telescope(current),
		[]any{[]any{}, telescope([]any{bound, praos})},
	})
	require.NoError(t, err)
	return data
}
