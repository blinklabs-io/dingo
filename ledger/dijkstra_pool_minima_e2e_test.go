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

package ledger

import (
	"errors"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

func dijkstraTestBlockHeader(
	blockNumber, slot uint64,
	prevHash lcommon.Blake2b256,
	bodyHash lcommon.Blake2b256,
	bodySize uint64,
) *gdijkstra.DijkstraBlockHeader {
	return &gdijkstra.DijkstraBlockHeader{
		BabbageBlockHeader: babbage.BabbageBlockHeader{
			Body: babbage.BabbageBlockHeaderBody{
				BlockNumber:   blockNumber,
				Slot:          slot,
				PrevHash:      prevHash,
				BlockBodyHash: bodyHash,
				BlockBodySize: bodySize,
				VrfKey:        make([]byte, 32),
				VrfResult: lcommon.VrfResult{
					Output: make([]byte, 64),
					Proof:  make([]byte, 80),
				},
				OpCert: babbage.BabbageOpCert{
					HotVkey:   make([]byte, 32),
					Signature: make([]byte, 64),
				},
				ProtoVersion: babbage.BabbageProtoVersion{
					Major: gdijkstra.MinProtocolVersionDijkstra,
				},
			},
			Signature: make([]byte, 448),
		},
	}
}

// dijkstraPoolCertTx builds a real *gdijkstra.DijkstraTransaction carrying a
// single pool registration certificate with a zero cost and the given margin,
// for exercising the pool certificate rules end to end.
func dijkstraPoolCertTx(
	marginNum, marginDen int64,
) *gdijkstra.DijkstraTransaction {
	cert := &lcommon.PoolRegistrationCertificate{
		CertType: uint(lcommon.CertificateTypePoolRegistration),
		Margin:   lcommon.GenesisRat{Rat: big.NewRat(marginNum, marginDen)},
	}
	return &gdijkstra.DijkstraTransaction{
		TxIsValid: true,
		Body: gdijkstra.DijkstraTransactionBody{
			TxFee: 200_000,
			TxCertificates: []lcommon.CertificateWrapper{
				{
					Type:        uint(lcommon.CertificateTypePoolRegistration),
					Certificate: cert,
				},
			},
		},
	}
}

func dijkstraTestProtocolParameters() *gdijkstra.DijkstraProtocolParameters {
	return &gdijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
				Major: gdijkstra.MinProtocolVersionDijkstra,
			},
			MaxTxSize:            16_384,
			MaxValueSize:         5_000,
			CollateralPercentage: 150,
			MaxCollateralInputs:  3,
		},
		// A certified closure is held to the endorser-block bounds, and a
		// zero bound admits nothing.
		MaxEndorserBlockReferencesSize: 100_000,
		MaxEndorserBlockTxsSize:        1_000_000,
		MaxEndorserBlockExUnits: lcommon.ExUnits{
			Memory: 50_000_000, Steps: 50_000_000,
		},
		MaxRefScriptSizePerEndorserBlock: 1_000_000,
		PerasHealingFactor: &cbor.Rat{
			Rat: new(big.Rat).SetFrac(
				big.NewInt(1),
				new(big.Int).Exp(big.NewInt(10), big.NewInt(19), nil),
			),
		},
		PerasQuorumThresholdSafetyMargin: &cbor.Rat{Rat: big.NewRat(0, 1)},
	}
}

// requireNoPoolMinimaRejection fails when err carries a rejection of a pool
// registration for a cost or margin below the enacted minimum. Other rules may
// also reject the deliberately minimal transaction; ValidateTxDijkstra joins
// every rule error, so only the minima are asserted on.
func requireNoPoolMinimaRejection(t *testing.T, err error) {
	t.Helper()
	var costErr shelley.StakePoolCostTooLowError
	require.False(t, errors.As(err, &costErr), "cost rejected: %v", err)
	if err != nil {
		require.NotContains(t, err.Error(), "below minimum pool margin")
	}
}

// dijkstraPoolMinimaParameters returns Dijkstra parameters enacting a nonzero
// minimum pool cost and margin.
func dijkstraPoolMinimaParameters() *gdijkstra.DijkstraProtocolParameters {
	pp := dijkstraTestProtocolParameters()
	pp.MinPoolCost = 340_000_000
	pp.MinPoolMargin = &cbor.Rat{Rat: big.NewRat(150, 10_000)}
	return pp
}

// A Dijkstra pool registration below the enacted minima draws no minima
// rejection through the *LedgerView that validation receives at runtime.
// Full acceptance is asserted in ledger/eras on a valid transaction.
func TestValidateTxDijkstraDoesNotRejectPoolMinimaThroughLedgerView(
	t *testing.T,
) {
	t.Parallel()

	ls, _ := newRewardCalculationTestLedger(t)
	lv := &LedgerView{ls: ls}

	// Zero cost and a 0.1% margin, both below the enacted minima.
	err := eras.ValidateTxDijkstra(
		dijkstraPoolCertTx(1, 1000), 0, lv, dijkstraPoolMinimaParameters(),
	)
	requireNoPoolMinimaRejection(t, err)
}

// The same holds for the state a validation sees while earlier pending
// transactions are layered over the view.
func TestValidateTxDijkstraDoesNotRejectPoolMinimaWithPendingState(
	t *testing.T,
) {
	t.Parallel()

	ls, _ := newRewardCalculationTestLedger(t)
	pending := utxoref.NewStateOverlay()
	pending.Apply(dijkstraPoolCertTx(2, 100))
	require.Equal(t, 1, pending.Len())
	pp := dijkstraPoolMinimaParameters()
	lv := &LedgerView{ls: ls, pendingState: pending}
	state, err := lv.validationState(
		func(lcommon.Transaction) (lcommon.ProtocolParameters, error) {
			return pp, nil
		},
		1,
	)
	require.NoError(t, err)
	_, layered := state.(*LedgerView)
	require.False(
		t,
		layered,
		"the pending transaction must be layered over the view",
	)

	err = eras.ValidateTxDijkstra(dijkstraPoolCertTx(1, 1000), 0, state, pp)
	requireNoPoolMinimaRejection(t, err)
}

// TestValidateTxDijkstraRejectsBelowFloorPoolMarginThroughLedgerView is the
// end-to-end regression test for the CIP-23 pool-margin-floor certificate
// rule through the exact link used at runtime: a real *ledger.LedgerView
// (built from a *LedgerState whose config.MinPoolMargin is nonzero) passed to
// eras.ValidateTxDijkstra as the lcommon.LedgerState argument. This is the
// path that depends on *LedgerView satisfying eras.MinPoolMarginProvider —
// the compile-time assertion guards the interface signature, but only
// this test proves the value actually reaches checkPoolMarginFloor at
// runtime. Other Dijkstra UTxO validation rules may also error on this
// deliberately minimal transaction; that's fine, since ValidateTxDijkstra
// joins all rule errors and this test only asserts on the CIP-23 substring.
func TestValidateTxDijkstraRejectsBelowFloorPoolMarginThroughLedgerView(
	t *testing.T,
) {
	t.Parallel()

	ls, _ := newRewardCalculationTestLedger(t)
	ls.config.MinPoolMargin = 150 // 1.5%
	lv := &LedgerView{ls: ls}

	tx := dijkstraPoolCertTx(1, 1000) // 0.1%, below the 1.5% floor
	err := eras.ValidateTxDijkstra(tx, 0, lv, dijkstraTestProtocolParameters())
	require.Error(t, err)
	require.Contains(t, err.Error(), "below minimum pool margin")
}

// TestValidateTxDijkstraRejectsBelowFloorPoolMarginWithPendingState runs the
// same rule against the state a validation sees while earlier pending
// transactions are layered over the view. The layered state must still
// expose the view's minimum pool margin, or the floor reads as disabled.
func TestValidateTxDijkstraRejectsBelowFloorPoolMarginWithPendingState(
	t *testing.T,
) {
	t.Parallel()

	ls, _ := newRewardCalculationTestLedger(t)
	ls.config.MinPoolMargin = 150 // 1.5%
	pending := utxoref.NewStateOverlay()
	pending.Apply(dijkstraPoolCertTx(2, 100))
	require.Equal(t, 1, pending.Len())
	pp := dijkstraTestProtocolParameters()
	lv := &LedgerView{ls: ls, pendingState: pending}
	state, err := lv.validationState(
		func(lcommon.Transaction) (lcommon.ProtocolParameters, error) {
			return pp, nil
		},
		1,
	)
	require.NoError(t, err)
	_, layered := state.(*LedgerView)
	require.False(
		t,
		layered,
		"the pending transaction must be layered over the view",
	)

	err = eras.ValidateTxDijkstra(dijkstraPoolCertTx(1, 1000), 0, state, pp)
	require.Error(t, err)
	require.Contains(t, err.Error(), "below minimum pool margin")
}

func TestValidateTxDijkstraSkipsPoolMarginFloorForInvalidTransaction(
	t *testing.T,
) {
	t.Parallel()

	ls, _ := newRewardCalculationTestLedger(t)
	ls.config.MinPoolMargin = 150
	lv := &LedgerView{ls: ls}
	tx := dijkstraPoolCertTx(1, 1000)
	tx.TxIsValid = false

	err := eras.ValidateTxDijkstra(tx, 0, lv, dijkstraTestProtocolParameters())
	require.Error(t, err)
	var inputSetEmptyErr shelley.InputSetEmptyUtxoError
	require.ErrorAs(t, err, &inputSetEmptyErr)
	require.NotContains(t, err.Error(), "below minimum pool margin")
}

// TestValidateTxDijkstraAcceptsAtOrAboveFloorPoolMarginThroughLedgerView is
// the companion negative assertion: a certificate at (or above, or under a
// disabled floor) the configured minimum must never trip the CIP-23 rule
// through the same real *LedgerView path.
func TestValidateTxDijkstraAcceptsAtOrAboveFloorPoolMarginThroughLedgerView(
	t *testing.T,
) {
	t.Parallel()

	t.Run("at floor", func(t *testing.T) {
		ls, _ := newRewardCalculationTestLedger(t)
		ls.config.MinPoolMargin = 150 // 1.5%
		lv := &LedgerView{ls: ls}

		tx := dijkstraPoolCertTx(150, 10_000) // exactly 1.5%
		err := eras.ValidateTxDijkstra(
			tx,
			0,
			lv,
			dijkstraTestProtocolParameters(),
		)
		if err != nil {
			require.NotContains(t, err.Error(), "below minimum pool margin")
		}
	})

	t.Run("above floor", func(t *testing.T) {
		ls, _ := newRewardCalculationTestLedger(t)
		ls.config.MinPoolMargin = 150 // 1.5%
		lv := &LedgerView{ls: ls}

		tx := dijkstraPoolCertTx(5, 100) // 5%
		err := eras.ValidateTxDijkstra(
			tx,
			0,
			lv,
			dijkstraTestProtocolParameters(),
		)
		if err != nil {
			require.NotContains(t, err.Error(), "below minimum pool margin")
		}
	})

	t.Run("floor disabled", func(t *testing.T) {
		ls, _ := newRewardCalculationTestLedger(t)
		ls.config.MinPoolMargin = 0
		lv := &LedgerView{ls: ls}

		// Even a zero margin cert must not trip the rule when the floor is
		// disabled (config.MinPoolMargin == 0 -> MinPoolMargin() returns nil).
		tx := dijkstraPoolCertTx(0, 1)
		err := eras.ValidateTxDijkstra(
			tx,
			0,
			lv,
			dijkstraTestProtocolParameters(),
		)
		if err != nil {
			require.NotContains(t, err.Error(), "below minimum pool margin")
		}
	})
}
