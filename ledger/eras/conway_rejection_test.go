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
	"bytes"
	"errors"
	"maps"
	"math/big"
	"slices"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func rejectionTestHash28(b byte) lcommon.Blake2b224 {
	return lcommon.NewBlake2b224(bytes.Repeat([]byte{b}, 28))
}

func rejectionTestInput(b byte) shelley.ShelleyTransactionInput {
	return shelley.ShelleyTransactionInput{
		TxId:        lcommon.NewBlake2b256(bytes.Repeat([]byte{b}, 32)),
		OutputIndex: 0,
	}
}

// rejectionTestOutputCbor encodes a legacy-format output to an enterprise key
// address, with multi-assets when assets is non-nil.
func rejectionTestOutputCbor(
	t *testing.T,
	keyHash lcommon.Blake2b224,
	coin uint64,
	assets map[lcommon.Blake2b224]map[string]int64,
) []byte {
	t.Helper()
	addr := append([]byte{0x60}, keyHash[:]...)
	var value any = coin
	if assets != nil {
		multi := map[cbor.ByteString]map[cbor.ByteString]int64{}
		for policy, names := range assets {
			inner := map[cbor.ByteString]int64{}
			for name, qty := range names {
				inner[cbor.NewByteString([]byte(name))] = qty
			}
			multi[cbor.NewByteString(policy[:])] = inner
		}
		value = []any{coin, multi}
	}
	raw, err := cbor.Encode([]any{addr, value})
	require.NoError(t, err)
	return raw
}

func rejectionTestOutput(
	t *testing.T,
	keyHash lcommon.Blake2b224,
	coin uint64,
	assets map[lcommon.Blake2b224]map[string]int64,
) *babbage.BabbageTransactionOutput {
	t.Helper()
	out, err := babbage.NewBabbageTransactionOutputFromCbor(
		rejectionTestOutputCbor(t, keyHash, coin, assets),
	)
	require.NoError(t, err)
	return out
}

// rejectionTestTx decodes a Conway transaction from a body map and an
// optional list of vkey witness public keys.
func rejectionTestTx(
	t *testing.T,
	body map[uint]any,
	vkeys ...[]byte,
) *conway.ConwayTransaction {
	t.Helper()
	witnesses := map[uint]any{}
	if len(vkeys) > 0 {
		vkeyWitnesses := make([]any, 0, len(vkeys))
		for _, vkey := range vkeys {
			vkeyWitnesses = append(
				vkeyWitnesses,
				[]any{vkey, bytes.Repeat([]byte{0x99}, 64)},
			)
		}
		witnesses[0] = vkeyWitnesses
	}
	raw, err := cbor.Encode([]any{body, witnesses, true, nil})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	return tx
}

func rejectionTestInputSet(inputs ...shelley.ShelleyTransactionInput) any {
	return cbor.NewSetType(inputs, true)
}

func TestConwayRuleFailureDetail_ValueNotConserved(t *testing.T) {
	t.Parallel()
	policy := rejectionTestHash28(0x33)
	owner := rejectionTestHash28(0x44)
	spent := rejectionTestInput(0x01)
	ls := newMockLedgerState()
	ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000,
		map[lcommon.Blake2b224]map[string]int64{policy: {"tok": 5}}))
	tx := rejectionTestTx(t, map[uint]any{
		0: rejectionTestInputSet(spent),
		1: []any{cbor.RawMessage(rejectionTestOutputCbor(t, owner, 12_000_000,
			map[lcommon.Blake2b224]map[string]int64{
				policy: {"tok": 3, "two": 3},
			}))},
		2: uint64(200_000),
		// Mint three of "two" and burn two of "tok".
		9: map[cbor.ByteString]map[cbor.ByteString]int64{
			cbor.NewByteString(policy[:]): {
				cbor.NewByteString([]byte("two")): 3,
				cbor.NewByteString([]byte("tok")): -2,
			},
		},
	})
	cause := shelley.ValueNotConservedUtxoError{
		Consumed: big.NewInt(10_000_000),
		Produced: big.NewInt(12_200_000),
	}

	detail := conwayRuleFailureDetail(
		cause, tx, 0, ls, &conway.ConwayProtocolParameters{},
	)
	var value *ValueNotConservedError
	require.ErrorAs(t, detail, &value)
	require.ErrorIs(t, detail, cause)
	assert.Equal(t, big.NewInt(10_000_000), value.Consumed.Coin)
	assert.Equal(t, big.NewInt(12_200_000), value.Produced.Coin)
	// The ledger counts minted tokens as consumed and burned ones as
	// produced.
	require.NotNil(t, value.Consumed.Assets)
	require.NotNil(t, value.Produced.Assets)
	assert.Equal(t, big.NewInt(5),
		value.Consumed.Assets.Asset(policy, []byte("tok")))
	assert.Equal(t, big.NewInt(3),
		value.Consumed.Assets.Asset(policy, []byte("two")))
	assert.Equal(t, big.NewInt(5),
		value.Produced.Assets.Asset(policy, []byte("tok")))
	assert.Equal(t, big.NewInt(3),
		value.Produced.Assets.Asset(policy, []byte("two")))

	t.Run("lovelace only", func(t *testing.T) {
		t.Parallel()
		ls := newMockLedgerState()
		ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000, nil))
		tx := rejectionTestTx(t, map[uint]any{
			0: rejectionTestInputSet(spent),
			1: []any{cbor.RawMessage(
				rejectionTestOutputCbor(t, owner, 12_000_000, nil),
			)},
			2: uint64(200_000),
		})
		detail := conwayRuleFailureDetail(
			cause, tx, 0, ls, &conway.ConwayProtocolParameters{},
		)
		var value *ValueNotConservedError
		require.ErrorAs(t, detail, &value)
		assert.Nil(t, value.Consumed.Assets)
		assert.Nil(t, value.Produced.Assets)
	})

	// An unbalanced token makes the rule report that token's quantities
	// rather than lovelace, so both values are rebuilt from the
	// transaction with Conway's own terms.
	t.Run("unbalanced asset", func(t *testing.T) {
		t.Parallel()
		ls := newMockLedgerState()
		ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000,
			map[lcommon.Blake2b224]map[string]int64{policy: {"tok": 5}}))
		tx := rejectionTestTx(t, map[uint]any{
			0: rejectionTestInputSet(spent),
			1: []any{
				cbor.RawMessage(rejectionTestOutputCbor(
					t,
					owner,
					9_800_000,
					map[lcommon.Blake2b224]map[string]int64{
						policy: {"tok": 4},
					},
				)),
			},
			2: uint64(200_000),
		})
		tokenCause := shelley.ValueNotConservedUtxoError{
			Consumed: big.NewInt(5),
			Produced: big.NewInt(4),
		}
		detail := conwayRuleFailureDetail(
			tokenCause, tx, 0, ls, &conway.ConwayProtocolParameters{},
		)
		var value *ValueNotConservedError
		require.ErrorAs(t, detail, &value)
		require.ErrorIs(t, detail, tokenCause)
		assert.Equal(t, big.NewInt(10_000_000), value.Consumed.Coin)
		assert.Equal(t, big.NewInt(10_000_000), value.Produced.Coin)
		assert.Equal(t, big.NewInt(5),
			value.Consumed.Assets.Asset(policy, []byte("tok")))
		assert.Equal(t, big.NewInt(4),
			value.Produced.Assets.Asset(policy, []byte("tok")))
	})

	// Without Conway parameters the deposits cannot be priced, so the
	// failure stays as the rule reported it.
	t.Run("unbalanced asset without parameters", func(t *testing.T) {
		t.Parallel()
		ls := newMockLedgerState()
		ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000,
			map[lcommon.Blake2b224]map[string]int64{policy: {"tok": 5}}))
		tokenCause := shelley.ValueNotConservedUtxoError{
			Consumed: big.NewInt(5),
			Produced: big.NewInt(4),
		}
		var pp *conway.ConwayProtocolParameters
		detail := conwayRuleFailureDetail(
			tokenCause, rejectionTestTx(t, map[uint]any{
				0: rejectionTestInputSet(spent),
				1: []any{},
				2: uint64(200_000),
			}), 0, ls, pp,
		)
		assert.Equal(t, tokenCause, detail)
	})

	// Conway's consumed and produced lovelace beyond the Shelley terms:
	// DRep refunds, DRep and stake deposits, and the treasury donation
	// (Conway/TxCert.hs, Conway/UTxO.hs, cardano-ledger-conway 1.24.0.2).
	t.Run("unbalanced asset with Conway terms", func(t *testing.T) {
		t.Parallel()
		ls := newMockLedgerState()
		ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000,
			map[lcommon.Blake2b224]map[string]int64{policy: {"tok": 5}}))
		tx := rejectionTestTx(t, map[uint]any{
			0: rejectionTestInputSet(spent),
			1: []any{cbor.RawMessage(rejectionTestOutputCbor(
				t,
				owner,
				4_000_000,
				map[lcommon.Blake2b224]map[string]int64{policy: {"tok": 4}},
			))},
			2: uint64(200_000),
			4: []any{
				// DRep registration (deposit from the parameters), DRep
				// deregistration (refund from the certificate), stake
				// registration (deposit from the parameters).
				[]any{16, []any{0, owner.Bytes()}, uint64(1), nil},
				[]any{17, []any{0, owner.Bytes()}, uint64(700_000)},
				[]any{7, []any{0, owner.Bytes()}, uint64(1)},
			},
			22: uint64(300_000),
		})
		pp := &conway.ConwayProtocolParameters{
			KeyDeposit:  2_000_000,
			DRepDeposit: 500_000,
		}
		tokenCause := shelley.ValueNotConservedUtxoError{
			Consumed: big.NewInt(5),
			Produced: big.NewInt(4),
		}
		detail := conwayRuleFailureDetail(tokenCause, tx, 0, ls, pp)
		var value *ValueNotConservedError
		require.ErrorAs(t, detail, &value)
		// 10000000 spent + 700000 DRep refund.
		assert.Equal(t, big.NewInt(10_700_000), value.Consumed.Coin)
		// 4000000 out + 200000 fee + 500000 DRep deposit + 2000000 stake
		// deposit + 300000 donation.
		assert.Equal(t, big.NewInt(7_000_000), value.Produced.Coin)
	})
}

func TestConwayRuleFailureDetail_OutputTooSmall(t *testing.T) {
	t.Parallel()
	owner := rejectionTestHash28(0x44)
	out := rejectionTestOutput(t, owner, 900_000, nil)
	tx := rejectionTestTx(t, map[uint]any{
		0: rejectionTestInputSet(rejectionTestInput(0x01)),
		1: []any{cbor.RawMessage(out.Cbor())},
		2: uint64(200_000),
	})
	cause := shelley.OutputTooSmallUtxoError{
		Outputs: []lcommon.TransactionOutput{out},
	}
	detail := conwayRuleFailureDetail(
		cause, tx, 0, newMockLedgerState(),
		&conway.ConwayProtocolParameters{AdaPerUtxoByte: 4_310},
	)
	var small *OutputTooSmallError
	require.ErrorAs(t, detail, &small)
	require.Len(t, small.Outputs, 1)
	assert.Equal(t, out, small.Outputs[0].Output)
	// (160 + 37 serialized bytes) * 4310 lovelace per byte.
	assert.Equal(t, uint64(849_070), small.Outputs[0].MinCoin)
}

func TestConwayRuleFailureDetail_OutsideValidityInterval(t *testing.T) {
	t.Parallel()
	body := map[uint]any{
		0: rejectionTestInputSet(rejectionTestInput(0x01)),
		1: []any{},
		2: uint64(200_000),
		3: uint64(700),
		8: uint64(500),
	}
	tx := rejectionTestTx(t, body)
	detail := conwayRuleFailureDetail(
		allegra.OutsideValidityIntervalUpperBoundUtxoError{End: 700, Slot: 800},
		tx, 800, newMockLedgerState(), &conway.ConwayProtocolParameters{},
	)
	var interval *OutsideValidityIntervalError
	require.ErrorAs(t, detail, &interval)
	require.NotNil(t, interval.InvalidBefore)
	require.NotNil(t, interval.InvalidHereafter)
	assert.Equal(t, uint64(500), *interval.InvalidBefore)
	assert.Equal(t, uint64(700), *interval.InvalidHereafter)
	assert.Equal(t, uint64(800), interval.Slot)

	delete(body, 3)
	tx = rejectionTestTx(t, body)
	detail = conwayRuleFailureDetail(
		allegra.OutsideValidityIntervalUtxoError{
			ValidityIntervalStart: 500,
			Slot:                  400,
		},
		tx, 400, newMockLedgerState(), &conway.ConwayProtocolParameters{},
	)
	require.ErrorAs(t, detail, &interval)
	require.NotNil(t, interval.InvalidBefore)
	assert.Equal(t, uint64(500), *interval.InvalidBefore)
	assert.Nil(t, interval.InvalidHereafter)
	assert.Equal(t, uint64(400), interval.Slot)
}

func TestConwayRuleFailureDetail_MissingVKeyWitnesses(t *testing.T) {
	t.Parallel()
	providedVkey := bytes.Repeat([]byte{0x77}, 32)
	provided := lcommon.Blake2b224Hash(providedVkey)
	signerMissing := rejectionTestHash28(0x05)
	inputOwner := rejectionTestHash28(0x03)
	withdrawer := rejectionTestHash28(0x04)
	deregistered := rejectionTestHash28(0x02)
	registered := rejectionTestHash28(0x06)
	spent := rejectionTestInput(0x01)
	ls := newMockLedgerState()
	ls.addUtxo(spent, rejectionTestOutput(t, inputOwner, 5_000_000, nil))
	tx := rejectionTestTx(t, map[uint]any{
		0: rejectionTestInputSet(spent),
		1: []any{},
		2: uint64(200_000),
		// A deregistration needs the credential's witness; a deposit-free
		// registration does not.
		4: []any{
			[]any{1, []any{0, deregistered[:]}},
			[]any{0, []any{0, registered[:]}},
		},
		5: map[cbor.ByteString]uint64{
			cbor.NewByteString(append([]byte{0xe0}, withdrawer[:]...)): 0,
		},
		14: cbor.NewSetType(
			[]lcommon.Blake2b224{signerMissing, provided},
			true,
		),
	}, providedVkey)

	causes := []error{
		lcommon.MissingRequiredVKeyWitnessForSignerError{Signer: signerMissing},
		lcommon.NewValidationError(
			lcommon.ValidationErrorTypeTransaction,
			"missing vkey witness for input",
			map[string]any{"keyhash": inputOwner.String()},
			nil,
		),
	}
	for _, cause := range causes {
		detail := conwayRuleFailureDetail(
			cause, tx, 0, ls, &conway.ConwayProtocolParameters{},
		)
		var missing *MissingVKeyWitnessesError
		require.ErrorAs(t, detail, &missing)
		require.ErrorIs(t, detail, cause)
		assert.Equal(t, []lcommon.Blake2b224{
			deregistered,
			inputOwner,
			withdrawer,
			signerMissing,
		}, missing.KeyHashes)
	}

	unrelated := errors.New("unrelated rule failure")
	assert.Equal(t, unrelated, conwayRuleFailureDetail(
		unrelated, tx, 0, ls, &conway.ConwayProtocolParameters{},
	))
}

func TestValidateTxConwayAttachesValueNotConservedDetail(t *testing.T) {
	t.Parallel()
	owner := rejectionTestHash28(0x44)
	spent := rejectionTestInput(0x01)
	ls := newMockLedgerState()
	ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000, nil))
	tx := rejectionTestTx(t, map[uint]any{
		0: rejectionTestInputSet(spent),
		1: []any{cbor.RawMessage(
			rejectionTestOutputCbor(t, owner, 12_000_000, nil),
		)},
		2: uint64(200_000),
	})
	err := ValidateTxConway(tx, 0, ls, &conway.ConwayProtocolParameters{})
	var value *ValueNotConservedError
	require.ErrorAs(t, err, &value)
	assert.Equal(t, big.NewInt(10_000_000), value.Consumed.Coin)
	assert.Equal(t, big.NewInt(12_200_000), value.Produced.Coin)
}

func TestValidateTxConwayAttachesScriptIntegrityPreimage(t *testing.T) {
	t.Parallel()
	owner := rejectionTestHash28(0x44)
	spent := rejectionTestInput(0x01)
	ls := newMockLedgerState()
	ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000, nil))
	// A witness datum with no redeemers: the preimage is the empty redeemer
	// map, the datum list as submitted, and an empty language-view map.
	datums := []byte{0x81, 0x18, 0x2a}
	raw, err := cbor.Encode([]any{
		map[uint]any{
			0: rejectionTestInputSet(spent),
			1: []any{cbor.RawMessage(
				rejectionTestOutputCbor(t, owner, 9_800_000, nil),
			)},
			2:  uint64(200_000),
			11: bytes.Repeat([]byte{0x11}, 32),
		},
		map[uint]any{4: cbor.RawMessage(datums)},
		true,
		nil,
	})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	pp := &conway.ConwayProtocolParameters{}
	pp.ProtocolVersion.Major = 11
	err = ValidateTxConway(tx, 0, ls, pp)
	var mismatch lcommon.ScriptDataHashMismatchError
	require.ErrorAs(t, err, &mismatch)
	var detail *ScriptIntegrityHashMismatchError
	require.ErrorAs(t, err, &detail)
	assert.Equal(t, uint(11), detail.ProtocolMajor)
	expected := slices.Concat([]byte{0xa0}, datums, []byte{0xa0})
	assert.Equal(t, expected, detail.Preimage)
	assert.Equal(t, mismatch.Computed, lcommon.Blake2b256Hash(detail.Preimage))
}

func TestConwayRuleFailureDetail_DepositProtocolVersion(t *testing.T) {
	t.Parallel()
	tx := rejectionTestTx(t, map[uint]any{
		0: rejectionTestInputSet(rejectionTestInput(0x01)),
		1: []any{},
		2: uint64(200_000),
	})
	pp := &conway.ConwayProtocolParameters{}
	pp.ProtocolVersion.Major = 11
	for _, cause := range []error{
		conway.CertificateDepositIncorrectError{
			CertificateType: lcommon.CertificateTypeRegistration,
		},
		conway.CertificateRefundIncorrectError{
			CertificateType: lcommon.CertificateTypeDeregistration,
		},
	} {
		detail := conwayRuleFailureDetail(cause, tx, 0, newMockLedgerState(), pp)
		var versioned *ProtocolVersionError
		require.ErrorAs(t, detail, &versioned)
		require.ErrorIs(t, detail, cause)
		assert.Equal(t, uint(11), versioned.Major)
	}
}

func TestConwayRuleFailureDetail_Withdrawals(t *testing.T) {
	t.Parallel()
	registered := rejectionTestHash28(0x01)
	unregistered := rejectionTestHash28(0x02)
	drained := rejectionTestHash28(0x03)
	ls := newMockLedgerState()
	ls.networkId = 0
	ls.stakeRegistered = map[lcommon.Blake2b224]bool{
		registered: true,
		drained:    true,
	}
	ls.rewardBalances = map[lcommon.Blake2b224]uint64{
		registered: 500_000_000,
		drained:    7,
	}
	account := func(header byte, hash lcommon.Blake2b224) []byte {
		return append([]byte{header}, hash[:]...)
	}
	tx := rejectionTestTx(t, map[uint]any{
		0: rejectionTestInputSet(rejectionTestInput(0x01)),
		1: []any{},
		2: uint64(200_000),
		5: map[cbor.ByteString]uint64{
			cbor.NewByteString(account(0xe0, registered)):   1,
			cbor.NewByteString(account(0xe1, registered)):   500_000_000,
			cbor.NewByteString(account(0xe0, unregistered)): 2,
			cbor.NewByteString(account(0xe0, drained)):      7,
		},
	})
	pp := &conway.ConwayProtocolParameters{}
	pp.ProtocolVersion.Major = 11
	causes := map[string]error{
		"incorrect amount":     shelley.IncorrectWithdrawalAmountError{},
		"unregistered account": shelley.WithdrawalFromUnregisteredRewardAccountError{},
	}
	for name, cause := range causes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			detail := conwayRuleFailureDetail(cause, tx, 0, ls, pp)
			var withdrawals *WithdrawalsError
			require.ErrorAs(t, detail, &withdrawals)
			assert.Equal(t, cause, withdrawals.Err)
			assert.Equal(t, uint(11), withdrawals.ProtocolMajor)

			missing := map[string]uint64{}
			for _, w := range withdrawals.Missing {
				raw, err := w.Account.Bytes()
				require.NoError(t, err)
				missing[string(raw)] = w.Amount
			}
			// The mainnet form of a registered testnet account is missing,
			// not matched to the account by credential.
			assert.Equal(t, map[string]uint64{
				string(account(0xe1, registered)):   500_000_000,
				string(account(0xe0, unregistered)): 2,
			}, missing)
			require.Len(t, withdrawals.Incomplete, 1)
			raw, err := withdrawals.Incomplete[0].Account.Bytes()
			require.NoError(t, err)
			assert.Equal(t, account(0xe0, registered), raw)
			assert.Equal(t, uint64(1), withdrawals.Incomplete[0].Amount)
			assert.Equal(t, uint64(500_000_000), withdrawals.Incomplete[0].Balance)
		})
	}
}

// A withdrawal that drains a registered account through the account's
// address on another network passes the amount check, which matches
// accounts by credential. The node still reports the account as missing
// (withdrawalsThatDoNotDrainAccounts), beside the network failure.
func TestValidateTxConwayReportsOtherNetworkWithdrawalMissing(t *testing.T) {
	t.Parallel()
	registered := rejectionTestHash28(0x01)
	owner := rejectionTestHash28(0x44)
	spent := rejectionTestInput(0x01)
	ls := newMockLedgerState()
	ls.networkId = 0
	ls.stakeRegistered = map[lcommon.Blake2b224]bool{registered: true}
	ls.rewardBalances = map[lcommon.Blake2b224]uint64{registered: 500_000_000}
	ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000, nil))
	account := append([]byte{0xe1}, registered[:]...)
	tx := rejectionTestTx(t, map[uint]any{
		0: rejectionTestInputSet(spent),
		1: []any{},
		2: uint64(200_000),
		5: map[cbor.ByteString]uint64{cbor.NewByteString(account): 500_000_000},
	})
	pp := &conway.ConwayProtocolParameters{}
	pp.ProtocolVersion.Major = 11
	err := ValidateTxConway(tx, 0, ls, pp)
	require.ErrorAs(t, err, new(shelley.WrongNetworkWithdrawalError))
	var withdrawals *WithdrawalsError
	require.ErrorAs(t, err, &withdrawals)
	assert.Equal(t, uint(11), withdrawals.ProtocolMajor)
	assert.Empty(t, withdrawals.Incomplete)
	require.Len(t, withdrawals.Missing, 1)
	raw, rawErr := withdrawals.Missing[0].Account.Bytes()
	require.NoError(t, rawErr)
	assert.Equal(t, account, raw)
	assert.Equal(t, uint64(500_000_000), withdrawals.Missing[0].Amount)
	count := 0
	for _, joined := range err.(interface{ Unwrap() []error }).Unwrap() {
		if errors.As(joined, new(*WithdrawalsError)) {
			count++
		}
	}
	assert.Equal(t, 1, count)
}

// drepLedgerState answers the DRep delegation query the PV10/PV11
// withdrawal rule asks; a credential absent from delegated has none.
type drepLedgerState struct {
	*mockLedgerState
	delegated map[lcommon.Blake2b224]bool
}

func (m *drepLedgerState) DRepDelegation(
	cred lcommon.Credential,
) (*lcommon.Drep, error) {
	if !m.delegated[cred.Credential] {
		return nil, nil
	}
	return &lcommon.Drep{Type: lcommon.DrepTypeAbstain}, nil
}

// validateTxConwayWithdrawals returns the one WithdrawalsError ValidateTxConway
// reports, failing when a withdrawal failure is reported outside it.
func validateTxConwayWithdrawals(
	t *testing.T,
	err error,
) *WithdrawalsError {
	t.Helper()
	require.Error(t, err)
	var found *WithdrawalsError
	for _, joined := range err.(interface{ Unwrap() []error }).Unwrap() {
		if withdrawals, ok := errors.AsType[*WithdrawalsError](joined); ok {
			require.Nil(t, found, "withdrawals reported twice: %v", err)
			found = withdrawals
			continue
		}
		require.False(
			t,
			errors.As(joined, new(conway.WithdrawalNotDelegatedToDRepError)),
			"DRep delegation failure reported apart from the withdrawals: %v", err,
		)
	}
	require.NotNil(t, found, "no withdrawals failure: %v", err)
	return found
}

// From PV10 the LEDGER rule reports withdrawal accounts with no DRep
// delegation (validateWithdrawalsDelegated in Conway/Rules/Ledger.hs) beside
// the missing and incomplete withdrawals, not only when the withdrawals
// themselves pass. An unregistered account has no delegation either.
func TestValidateTxConwayReportsUndelegatedWithdrawalsWithAccountFailures(
	t *testing.T,
) {
	t.Parallel()
	registered := rejectionTestHash28(0x01)
	unregistered := rejectionTestHash28(0x02)
	owner := rejectionTestHash28(0x44)
	spent := rejectionTestInput(0x01)
	account := func(header byte, hash lcommon.Blake2b224) []byte {
		return append([]byte{header}, hash[:]...)
	}
	tests := map[string]struct {
		account    []byte
		amount     uint64
		delegated  bool
		major      uint
		missing    bool
		incomplete bool
		undeleg    bool
	}{
		"unregistered account, zero amount": {
			account: account(0xe0, unregistered), amount: 0,
			major: 11, missing: true, undeleg: true,
		},
		"registered account, partial amount": {
			account: account(0xe0, registered), amount: 1_000_000,
			major: 11, incomplete: true, undeleg: true,
		},
		"registered account, whole balance": {
			account: account(0xe0, registered), amount: 500_000_000,
			major: 11, undeleg: true,
		},
		"mainnet form of a registered account, partial amount": {
			account: account(0xe1, registered), amount: 1_000_000,
			major: 11, missing: true, undeleg: true,
		},
		"mainnet form of a registered account, whole balance": {
			account: account(0xe1, registered), amount: 500_000_000,
			major: 11, missing: true, undeleg: true,
		},
		"protocol version 10": {
			account: account(0xe0, registered), amount: 1_000_000,
			major: 10, incomplete: true, undeleg: true,
		},
		"delegated account, partial amount": {
			account: account(0xe0, registered), amount: 1_000_000,
			delegated: true, major: 11, incomplete: true,
		},
		"bootstrap phase": {
			account: account(0xe0, registered), amount: 1_000_000,
			major: 9, incomplete: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			base := newMockLedgerState()
			base.networkId = 0
			base.stakeRegistered = map[lcommon.Blake2b224]bool{registered: true}
			base.rewardBalances = map[lcommon.Blake2b224]uint64{
				registered: 500_000_000,
			}
			base.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000, nil))
			ls := &drepLedgerState{
				mockLedgerState: base,
				delegated:       map[lcommon.Blake2b224]bool{registered: tc.delegated},
			}
			tx := rejectionTestTx(t, map[uint]any{
				0: rejectionTestInputSet(spent),
				1: []any{},
				2: uint64(200_000),
				5: map[cbor.ByteString]uint64{
					cbor.NewByteString(tc.account): tc.amount,
				},
			})
			pp := &conway.ConwayProtocolParameters{}
			pp.ProtocolVersion.Major = tc.major
			withdrawals := validateTxConwayWithdrawals(
				t, ValidateTxConway(tx, 0, ls, pp),
			)
			assert.Equal(t, tc.major, withdrawals.ProtocolMajor)
			accounts := func(addrs []lcommon.Address) [][]byte {
				ret := [][]byte{}
				for _, addr := range addrs {
					raw, err := addr.Bytes()
					require.NoError(t, err)
					ret = append(ret, raw)
				}
				return ret
			}
			missing := []lcommon.Address{}
			for _, w := range withdrawals.Missing {
				missing = append(missing, w.Account)
			}
			incomplete := []lcommon.Address{}
			for _, w := range withdrawals.Incomplete {
				incomplete = append(incomplete, w.Account)
			}
			expected := func(want bool) [][]byte {
				if want {
					return [][]byte{tc.account}
				}
				return [][]byte{}
			}
			assert.Equal(t, expected(tc.missing), accounts(missing), "missing")
			assert.Equal(t, expected(tc.incomplete), accounts(incomplete), "incomplete")
			assert.Equal(t, expected(tc.undeleg), accounts(withdrawals.NotDelegated), "not delegated")
		})
	}
}

// checkScriptIntegrityHash (Alonzo Rules/Utxow.hs) compares the optional
// body hash with the optional expected one, so an absent hash on either side
// is the same mismatch as two hashes that differ. The expected integrity is
// absent only when the transaction has no redeemers, no witness datums and no
// Plutus language in use (mkScriptIntegrity, Alonzo Tx.hs).
func TestValidateTxConwayReportsAbsentScriptIntegrityHashAsMismatch(
	t *testing.T,
) {
	t.Parallel()
	owner := rejectionTestHash28(0x44)
	spent := rejectionTestInput(0x01)
	supplied := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x11}, 32))
	v3Script := lcommon.PlutusV3Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	policy := v3Script.Hash()
	costModels := map[uint][]int64{2: {1, 2, 3}}
	v3LangViews, err := lcommon.EncodeLangViews(
		map[uint]struct{}{2: {}}, costModels,
	)
	require.NoError(t, err)
	datums := []byte{0x81, 0x18, 0x2a}
	redeemers := []byte{0xa1, 0x82, 0x01, 0x00, 0x82, 0x00, 0x82, 0x00, 0x00}
	mint := map[cbor.ByteString]map[cbor.ByteString]int64{
		cbor.NewByteString(policy[:]): {cbor.NewByteString([]byte("tok")): 1},
	}
	output := []any{cbor.RawMessage(
		rejectionTestOutputCbor(t, owner, 9_800_000, nil),
	)}
	tests := map[string]struct {
		body      map[uint]any
		witnesses map[uint]any
		supplied  *lcommon.Blake2b256
		preimage  []byte
	}{
		"hash added to a payment with no scripts": {
			body:      map[uint]any{11: supplied[:]},
			witnesses: map[uint]any{},
			supplied:  &supplied,
		},
		"hash missing beside a witness datum": {
			witnesses: map[uint]any{4: cbor.RawMessage(datums)},
			preimage:  slices.Concat([]byte{0xa0}, datums, []byte{0xa0}),
		},
		"hash missing from a V3 mint": {
			body: map[uint]any{9: mint},
			witnesses: map[uint]any{
				5: cbor.RawMessage(redeemers),
				7: []any{[]byte(v3Script)},
			},
			preimage: slices.Concat(redeemers, v3LangViews),
		},
		"redeemer removed from a V3 mint": {
			body:      map[uint]any{9: mint, 11: supplied[:]},
			witnesses: map[uint]any{7: []any{[]byte(v3Script)}},
			supplied:  &supplied,
			preimage:  slices.Concat([]byte{0xa0}, v3LangViews),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ls := newMockLedgerState()
			ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000, nil))
			body := map[uint]any{
				0: rejectionTestInputSet(spent),
				1: output,
				2: uint64(200_000),
			}
			maps.Copy(body, tc.body)
			raw, err := cbor.Encode([]any{body, tc.witnesses, true, nil})
			require.NoError(t, err)
			tx, err := conway.NewConwayTransactionFromCbor(raw)
			require.NoError(t, err)
			pp := &conway.ConwayProtocolParameters{CostModels: costModels}
			pp.ProtocolVersion.Major = 11

			err = ValidateTxConway(tx, 0, ls, pp)
			require.Error(t, err)
			joined, ok := err.(interface{ Unwrap() []error })
			require.True(t, ok, "%T: %v", err, err)
			var details []*ScriptIntegrityHashMismatchError
			for _, failure := range joined.Unwrap() {
				if detail, ok := errors.AsType[*ScriptIntegrityHashMismatchError](failure); ok {
					details = append(details, detail)
				}
				assert.NotErrorAs(
					t, failure,
					new(lcommon.MissingRedeemersForScriptDataHashError),
					"the integrity mismatch already reports this hash",
				)
			}
			require.Len(t, details, 1, "%v", err)
			detail := details[0]
			assert.Equal(t, uint(11), detail.ProtocolMajor)
			assert.Equal(t, tc.supplied, detail.Supplied)
			assert.Equal(t, tc.preimage, detail.Preimage)
			if tc.preimage == nil {
				assert.Nil(t, detail.Expected)
				return
			}
			require.NotNil(t, detail.Expected)
			assert.Equal(
				t, lcommon.Blake2b256Hash(tc.preimage), *detail.Expected,
			)
		})
	}
}

// A Plutus language in use makes mkScriptIntegrity (Alonzo Tx.hs) expect a
// hash even with no redeemers and no witness datums, so a body hash over the
// empty redeemers and that language view passes checkScriptIntegrityHash
// (Alonzo Rules/Utxow.hs). The transaction still fails, but only for the
// redeemer the V3 mint lacks.
func TestValidateTxConwayAcceptsLanguageOnlyScriptIntegrityHash(
	t *testing.T,
) {
	t.Parallel()
	owner := rejectionTestHash28(0x44)
	spent := rejectionTestInput(0x01)
	v3Script := lcommon.PlutusV3Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	policy := v3Script.Hash()
	costModels := map[uint][]int64{2: {1, 2, 3}}
	v3LangViews, err := lcommon.EncodeLangViews(
		map[uint]struct{}{2: {}}, costModels,
	)
	require.NoError(t, err)
	expected := lcommon.Blake2b256Hash(slices.Concat([]byte{0xa0}, v3LangViews))
	mint := map[cbor.ByteString]map[cbor.ByteString]int64{
		cbor.NewByteString(policy[:]): {cbor.NewByteString([]byte("tok")): 1},
	}
	ls := newMockLedgerState()
	ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000, nil))
	body := map[uint]any{
		0: rejectionTestInputSet(spent),
		1: []any{cbor.RawMessage(
			rejectionTestOutputCbor(t, owner, 9_800_000, nil),
		)},
		2:  uint64(200_000),
		9:  mint,
		11: expected[:],
	}
	witnesses := map[uint]any{7: []any{[]byte(v3Script)}}
	raw, err := cbor.Encode([]any{body, witnesses, true, nil})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	pp := &conway.ConwayProtocolParameters{CostModels: costModels}
	pp.ProtocolVersion.Major = 11

	err = ValidateTxConway(tx, 0, ls, pp)
	require.Error(t, err)
	assert.ErrorAs(t, err, new(lcommon.MissingRedeemerForScriptError))
	assert.NotErrorAs(t, err, new(*ScriptIntegrityHashMismatchError))
	assert.NotErrorAs(t, err, new(lcommon.ExtraneousScriptDataHashError))
	assert.NotErrorAs(
		t, err, new(lcommon.MissingRedeemersForScriptDataHashError),
	)
}
