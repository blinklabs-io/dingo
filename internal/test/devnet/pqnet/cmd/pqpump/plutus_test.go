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

package main

import (
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/plutigo/cek"
	"github.com/stretchr/testify/require"
)

func TestPlutusCheckSpendsVerifyOnlyTheSignedMessage(t *testing.T) {
	t.Parallel()
	s, _, _ := testSigners(t)
	costModel := make([]int64, 350)
	for i := range costModel {
		costModel[i] = 1
	}
	pp := &dijkstra.DijkstraProtocolParameters{}
	pp.ProtocolVersion.Major = 12
	pp.MinFeeA, pp.MinFeeB = 44, 155381
	pp.CollateralPercentage = 150
	pp.CostModels = map[uint][]int64{plutusV3CostModelKey: costModel}
	pp.MaxTxExUnits = lcommon.ExUnits{
		Memory: cek.DefaultExBudget.Mem, Steps: cek.DefaultExBudget.Cpu,
	}

	check, err := newPlutusCheck()
	require.NoError(t, err)
	faucet := append([]byte{0x60}, make([]byte, 28)...)
	lock, _, _, err := withFee(pp, func(fee uint64) (*dijkstra.DijkstraTransaction, []byte, error) {
		return check.buildLock(s, utxo{value: 1_000_000_000}, faucet, fee)
	})
	require.NoError(t, err)
	lockID := [32]byte(lock.Hash())
	for _, tc := range []struct {
		name     string
		redeemer []byte
		valid    bool
	}{
		{"signed", check.valid, true},
		{"wrong signature", check.wrong, false},
		{"malformed signature", check.malformed, false},
	} {
		tx, _, err := check.buildSpendCheck(
			s, pp, lockID, faucet, tc.redeemer, pp.MaxTxExUnits, 500_000,
		)
		require.NoError(t, err, tc.name)
		units, err := evaluate(tx, lock, lockID, pp)
		if tc.valid {
			require.NoError(t, err, tc.name)
			require.Positive(t, units.Steps)
			continue
		}
		require.ErrorContains(t, err, "plutus script failed", tc.name)
	}
}
