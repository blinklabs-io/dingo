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

package ouroboros

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
)

func dijkstraTestAccount(header, fill byte) ([]byte, lcommon.Credential) {
	hash := bytes.Repeat([]byte{fill}, lcommon.AddressHashSize)
	credType := uint(lcommon.CredentialTypeAddrKeyHash)
	if header&0x10 != 0 {
		credType = lcommon.CredentialTypeScriptHash
	}
	return append([]byte{header}, hash...), lcommon.Credential{
		CredType:   credType,
		Credential: lcommon.NewBlake2b224(hash),
	}
}

// dijkstraRuleError wraps a rule failure as ValidateTxDijkstra reports it.
func dijkstraRuleError(err error) error {
	return errors.Join(fmt.Errorf("dijkstra utxo validation rule 7: %w", err))
}

// TestLocalTxSubmissionDijkstraEntitiesWire pins the ENTITIES account
// failures cardano-node 11.3.0 returns on a PV12 network: mempool
// LedgerFailure 1, LEDGER EntitiesFailure 2, then the ENTITIES constructor
// (Dijkstra/Rules/{Mempool,Ledger,Entities}.hs).
func TestLocalTxSubmissionDijkstraEntitiesWire(t *testing.T) {
	t.Parallel()
	account, credential := dijkstraTestAccount(0xe0, 0x11)
	accountHex := hex.EncodeToString(account)
	exact := uint64(1)
	lower := uint64(0)
	for name, tc := range map[string]struct {
		err      error
		expected string
	}{
		"direct deposit to an unregistered account": {
			err: &eras.DijkstraAccountsFailureError{
				Accounts: []eras.DijkstraAccountEntry{{
					Account: account, Coin: 5_000_000,
				}},
				Err: gdijkstra.DirectDepositAccountsMissingError{
					Credentials: []lcommon.Credential{credential},
				},
			},
			// [7,[[1,[2,[7,{account:5000000}]]]]]
			expected: "81820781820182028207a1581d" + accountHex +
				"1a004c4b40",
		},
		"balance outside its interval": {
			err: &eras.DijkstraAccountsFailureError{
				Accounts: []eras.DijkstraAccountEntry{{
					Account:  account,
					Coin:     7_522_263_436,
					Interval: &gdijkstra.DijkstraAccountBalanceInterval{Exact: &exact},
				}},
				Err: gdijkstra.BalancesOutsideAccountBalanceIntervalsError{
					Mismatches: []gdijkstra.AccountBalanceIntervalMismatch{{
						Credential: credential,
						Balance:    7_522_263_436,
						Interval:   gdijkstra.DijkstraAccountBalanceInterval{Exact: &exact},
					}},
				},
			},
			// [7,[[1,[2,[10,{account:[7522263436,1]}]]]]]
			expected: "8182078182018202820aa1581d" + accountHex +
				"821b00000001c05ca18c01",
		},
		"balance interval on an unregistered account": {
			err: &eras.DijkstraAccountsFailureError{
				Accounts: []eras.DijkstraAccountEntry{{
					Account:  account,
					Interval: &gdijkstra.DijkstraAccountBalanceInterval{LowerBound: &lower},
				}},
				Err: gdijkstra.MissingAccountsInBalanceIntervalsError{
					Credentials: []lcommon.Credential{credential},
				},
			},
			// [7,[[1,[2,[9,{account:[0,null]}]]]]]
			expected: "81820781820182028209a1581d" + accountHex +
				"8200f6",
		},
		"starting balance interval on an unregistered account": {
			err: &eras.DijkstraAccountsFailureError{
				Accounts: []eras.DijkstraAccountEntry{{
					Account:  account,
					Interval: &gdijkstra.DijkstraAccountBalanceInterval{LowerBound: &lower},
				}},
				Err: gdijkstra.MissingAccountsInBalanceIntervalsError{
					Credentials: []lcommon.Credential{credential},
					Starting:    true,
				},
			},
			expected: "8182078182018202820ca1581d" + accountHex +
				"8200f6",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			wire := conwayRejectionTestReply(
				t, gledger.EraIdDijkstra, dijkstraRuleError(tc.err),
			)
			require.Equal(t, tc.expected, hex.EncodeToString(wire))
		})
	}
}

// TestLocalTxSubmissionDijkstraAccountsMapOrder pins AccountAddress map
// order: the derived Ord puts script credentials before key credentials,
// which is not serialized-byte order.
func TestLocalTxSubmissionDijkstraAccountsMapOrder(t *testing.T) {
	t.Parallel()
	keyAccount, keyCred := dijkstraTestAccount(0xe0, 0x01)
	scriptAccount, scriptCred := dijkstraTestAccount(0xf0, 0x02)
	err := &eras.DijkstraAccountsFailureError{
		Accounts: []eras.DijkstraAccountEntry{
			{Account: keyAccount, Coin: 1},
			{Account: scriptAccount, Coin: 2},
		},
		Err: gdijkstra.DirectDepositAccountsMissingError{
			Credentials: []lcommon.Credential{keyCred, scriptCred},
		},
	}
	wire := conwayRejectionTestReply(
		t, gledger.EraIdDijkstra, dijkstraRuleError(err),
	)
	expected := "81820781820182028207a2" +
		"581d" + hex.EncodeToString(scriptAccount) + "02" +
		"581d" + hex.EncodeToString(keyAccount) + "01"
	require.Equal(t, expected, hex.EncodeToString(wire))
}

// TestLocalTxSubmissionDijkstraConwayShapedWire pins causes whose encoding
// Dijkstra shares with Conway, renumbers or nests
// (Dijkstra/Rules/{Utxo,Ledger}.hs).
func TestLocalTxSubmissionDijkstraConwayShapedWire(t *testing.T) {
	t.Parallel()
	input := shelley.MustNewShelleyTransactionInput(
		"d228b482a1aae768e4a796380f49e021d9c21f70d3c12cb186b188dedfc0ee22",
		1,
	)
	utxo := func(failure ...any) []any {
		return []any{1, []any{1, []any{0, failure}}}
	}
	inputSet := cbor.NewSetType(
		[]any{[]any{input.Id().Bytes(), uint64(1)}}, true,
	)
	for name, tc := range map[string]struct {
		err     error
		failure any
	}{
		"bad inputs keep their constructor": {
			err:     shelley.BadInputsUtxoError{Inputs: []lcommon.TransactionInput{input}},
			failure: utxo(1, &inputSet),
		},
		"fee too small nests its Mismatch, supplied first": {
			err: shelley.FeeTooSmallUtxoError{
				Provided: big.NewInt(100), Min: big.NewInt(200),
			},
			failure: utxo(5, []any{100, 200}),
		},
		"insufficient collateral moves down one constructor": {
			err:     alonzo.InsufficientCollateralError{Provided: 1, Required: 2},
			failure: utxo(11, 1, 2),
		},
		"treasury value mismatch is LEDGER constructor 4": {
			err: lcommon.CurrentTreasuryValueMismatchError{
				Supplied: big.NewInt(7), Expected: 9,
			},
			failure: []any{1, []any{4, []any{7, 9}}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			expected, err := cbor.Encode(
				[]any{[]any{gledger.EraIdDijkstra, []any{tc.failure}}},
			)
			require.NoError(t, err)
			wire := conwayRejectionTestReply(
				t, gledger.EraIdDijkstra, dijkstraRuleError(tc.err),
			)
			require.Equal(t, hex.EncodeToString(expected), hex.EncodeToString(wire))
		})
	}
}

// TestLocalTxSubmissionDijkstraUnmappedCausesKeepText pins the mempool text
// failure for a cause with no exact Dijkstra encoding: one whose level is
// unknown, one Dijkstra dropped, and the first of a set cardano-ledger
// reports whole (Dijkstra/Rules/Utxow.hs) where the Dijkstra rule stops at
// the first failing native script, missing script or extraneous script.
func TestLocalTxSubmissionDijkstraUnmappedCausesKeepText(t *testing.T) {
	t.Parallel()
	var hash lcommon.ScriptHash
	copy(hash[:], bytes.Repeat([]byte{0xab}, len(hash)))
	for name, cause := range map[string]error{
		"first failing native script": conway.NativeScriptFailedError{
			ScriptHash: hash,
		},
		"first missing script": lcommon.MissingScriptWitnessesError{
			ScriptHash: hash,
		},
		"first extraneous script": lcommon.ExtraneousScriptWitnessesError{
			ScriptHash: hash,
		},
		"sub-transaction level unknown": &eras.SubTransactionLevelFailureError{
			Err: shelley.BadInputsUtxoError{},
		},
		"output too small has no Dijkstra constructor": shelley.OutputTooSmallUtxoError{},
		"sub-transaction script failure": gdijkstra.PlutusScriptLevelFailedError{
			SubTransactionIndex: new(uint32),
			Err: lcommon.PlutusScriptFailedError{
				Err: testPlutusExecutionFailure{
					err:            errors.New("execution budget exhausted"),
					reconstruction: []byte("cGx1dHVzLWNvbnRleHQ="),
				},
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			wire := conwayRejectionTestReply(
				t, gledger.EraIdDijkstra, dijkstraRuleError(cause),
			)
			var decoded []any
			_, err := cbor.Decode(wire, &decoded)
			require.NoError(t, err)
			failures := decoded[0].([]any)[1].([]any)
			require.Len(t, failures, 1)
			require.Equal(t, uint64(dijkstraMempoolFailure), failures[0].([]any)[0])
		})
	}
}

// TestLocalTxSubmissionDijkstraScriptFailureWire pins the UTXOS
// ValidationTagMismatch, constructor 0 of the Dijkstra UTXO failure: mempool
// LedgerFailure 1, LEDGER UtxowFailure 1, UTXOW UtxoFailure 0, UTXO
// UtxosFailure 0 (Dijkstra/Rules/{Mempool,Ledger,Utxow,Utxo,Utxos}.hs).
func TestLocalTxSubmissionDijkstraScriptFailureWire(t *testing.T) {
	t.Parallel()
	reconstruction := []byte("cGx1dHVzLWNvbnRleHQ=")
	// The error gOuroboros attaches to a failed script evaluation.
	evaluationErr := lcommon.NewPlutusEvaluationError(
		errors.New("execution budget exhausted"),
		gdijkstra.MinProtocolVersionDijkstra,
		3,
		[]byte{0x41, 0x00},
		nil,
		data.NewConstr(0),
		data.NewConstr(0),
		lcommon.ExUnits{Memory: 10, Steps: 20},
		[]int64{1, 2, 3},
	)
	evaluationReconstruction, err := evaluationErr.PlutusFailureReconstruction()
	require.NoError(t, err)
	for name, tc := range map[string]struct {
		err      error
		mismatch []any
	}{
		"script failed": {
			err: gdijkstra.PlutusScriptLevelFailedError{
				Err: lcommon.PlutusScriptFailedError{
					Err: testPlutusExecutionFailure{
						err:            errors.New("execution budget exhausted"),
						reconstruction: reconstruction,
					},
				},
			},
			// ValidationTagMismatch (IsValid True) (FailedUnexpectedly
			// [PlutusFailure message reconstruction])
			mismatch: []any{0, true, []any{1, []any{[]any{
				1, "execution budget exhausted", reconstruction,
			}}}},
		},
		"script failed, gOuroboros evaluation error": {
			err: gdijkstra.PlutusScriptLevelFailedError{
				Err: lcommon.PlutusScriptFailedError{Err: evaluationErr},
			},
			mismatch: []any{0, true, []any{1, []any{[]any{
				1, "execution budget exhausted", evaluationReconstruction,
			}}}},
		},
		"scripts succeeded unexpectedly": {
			err: lcommon.UnexpectedPlutusScriptSuccessError{},
			// ValidationTagMismatch (IsValid False) PassedUnexpectedly
			mismatch: []any{0, false, []any{0}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			expected, err := cbor.Encode([]any{[]any{
				gledger.EraIdDijkstra,
				[]any{[]any{1, []any{1, []any{0, []any{0, tc.mismatch}}}}},
			}})
			require.NoError(t, err)
			wire := conwayRejectionTestReply(t, gledger.EraIdDijkstra, tc.err)
			require.Equal(t, hex.EncodeToString(expected), hex.EncodeToString(wire))

			decoded, err := gledger.NewTxSubmitErrorFromCbor(wire)
			require.NoError(t, err)
			validation, ok := decoded.(*gledger.ShelleyTxValidationError)
			require.True(t, ok, "decoded %T", decoded)
			require.Len(t, validation.Err.Failures, 1)
			utxo := requireConwayUtxoFailure(t, validation.Err.Failures[0])
			require.IsType(t, &gledger.UtxosFailure{}, utxo.Err)
		})
	}
}
