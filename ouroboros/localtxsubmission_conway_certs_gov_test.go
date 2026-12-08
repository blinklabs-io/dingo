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
	"errors"
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Constructor tags below are literals from the EncCBOR instances in
// cardano-ledger eras/conway/impl/src/Cardano/Ledger/Conway/Rules: LEDGER
// wraps CERTS at 2 and GOV at 3 and reports undelegated withdrawals at 4;
// CERTS wraps CERT at 1; CERT wraps DELEG at 1, POOL at 2 and GOVCERT at 3.
// POOL follows eras/shelley/impl/src/Cardano/Ledger/Shelley/Rules/Pool.hs.

func ledgerTestCert(certFailure ...any) any {
	return []any{2, []any{1, certFailure}}
}

func ledgerTestDeleg(failure ...any) any {
	return ledgerTestCert(1, failure)
}

func ledgerTestPool(failure ...any) any {
	return ledgerTestCert(2, failure)
}

func ledgerTestGovCert(failure ...any) any {
	return ledgerTestCert(3, failure)
}

func ledgerTestGov(failure ...any) any {
	return []any{3, failure}
}

func ledgerTestHash28(b byte) lcommon.Blake2b224 {
	return lcommon.NewBlake2b224(bytes.Repeat([]byte{b}, 28))
}

func ledgerTestCredential(credType uint, b byte) lcommon.Credential {
	return lcommon.Credential{
		CredType:   credType,
		Credential: ledgerTestHash28(b),
	}
}

func ledgerTestCredentialWire(credType uint, b byte) any {
	return []any{credType, bytes.Repeat([]byte{b}, 28)}
}

func ledgerTestRawMap(t *testing.T, pairs ...any) cbor.RawMessage {
	t.Helper()
	require.Zero(t, len(pairs)%2)
	raw := []byte{0xa0 + byte(len(pairs)/2)}
	for _, item := range pairs {
		encoded, err := cbor.Encode(item)
		require.NoError(t, err)
		raw = append(raw, encoded...)
	}
	return cbor.RawMessage(raw)
}

func TestLocalTxSubmissionRejectReason_ConwayCertsAndGovWire(t *testing.T) {
	t.Parallel()

	keyCred := ledgerTestCredential(lcommon.CredentialTypeAddrKeyHash, 0x0a)
	scriptCred := ledgerTestCredential(lcommon.CredentialTypeScriptHash, 0x0b)
	pool := ledgerTestHash28(0x0c)
	vrf := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x0d}, 32))
	script := ledgerTestHash28(0x0e)
	rewardAddr, rewardAddrRaw := ledgerTestRawAddress(
		t, []byte{0xe0}, bytes.Repeat([]byte{0x0f}, 28),
	)
	otherRewardAddr, otherRewardAddrRaw := ledgerTestRawAddress(
		t, []byte{0xf0}, bytes.Repeat([]byte{0x01}, 28),
	)
	guardrail := bytes.Repeat([]byte{0x11}, 28)
	expiredMember := ledgerTestCredential(lcommon.CredentialTypeAddrKeyHash, 0x12)

	tests := map[string]struct {
		cause    error
		expected any
	}{
		"stake key not registered": {
			cause:    conway.StakeCredentialNotRegisteredError{Credential: keyCred},
			expected: ledgerTestDeleg(3, ledgerTestCredentialWire(0, 0x0a)),
		},
		"shelley stake key not registered": {
			cause:    shelley.StakeKeyNotRegisteredError{Credential: scriptCred},
			expected: ledgerTestDeleg(3, ledgerTestCredentialWire(1, 0x0b)),
		},
		"delegate unregistered stake key": {
			cause:    shelley.DelegateUnregisteredStakeCredentialError{Credential: keyCred},
			expected: ledgerTestDeleg(3, ledgerTestCredentialWire(0, 0x0a)),
		},
		"stake key registered": {
			cause:    conway.StakeCredentialAlreadyRegisteredError{Credential: keyCred},
			expected: ledgerTestDeleg(2, ledgerTestCredentialWire(0, 0x0a)),
		},
		"shelley stake key registered": {
			cause:    shelley.StakeKeyAlreadyRegisteredError{Credential: keyCred},
			expected: ledgerTestDeleg(2, ledgerTestCredentialWire(0, 0x0a)),
		},
		"non-zero account balance": {
			cause: conway.StakeCredentialNonZeroRewardBalanceError{
				Credential: keyCred,
				Balance:    5_000,
			},
			expected: ledgerTestDeleg(4, 5_000),
		},
		"shelley non-zero account balance": {
			cause: shelley.StakeKeyNonZeroAccountBalanceError{
				Credential: keyCred,
				Balance:    7,
			},
			expected: ledgerTestDeleg(4, 7),
		},
		"delegatee drep not registered": {
			cause: conway.DelegateVoteToUnregisteredDRepError{
				DRepCredential: scriptCred,
			},
			expected: ledgerTestDeleg(5, ledgerTestCredentialWire(1, 0x0b)),
		},
		"delegatee pool not registered": {
			cause:    shelley.DelegateToUnregisteredPoolError{PoolKeyHash: pool},
			expected: ledgerTestDeleg(6, pool[:]),
		},
		"drep already registered": {
			cause:    conway.DRepAlreadyRegisteredError{Credential: keyCred},
			expected: ledgerTestGovCert(0, ledgerTestCredentialWire(0, 0x0a)),
		},
		"drep not registered": {
			cause:    conway.DRepNotRegisteredError{Credential: scriptCred},
			expected: ledgerTestGovCert(1, ledgerTestCredentialWire(1, 0x0b)),
		},
		"drep incorrect deposit": {
			cause: conway.CertificateDepositIncorrectError{
				CertificateType: lcommon.CertificateTypeRegistrationDrep,
				Supplied:        1,
				Expected:        500_000_000,
			},
			expected: ledgerTestGovCert(2, 1, 500_000_000),
		},
		"committee previously resigned": {
			cause:    conway.ResignedCommitteeMemberError{ColdCredential: keyCred},
			expected: ledgerTestGovCert(3, ledgerTestCredentialWire(0, 0x0a)),
		},
		"drep incorrect refund": {
			cause: conway.CertificateRefundIncorrectError{
				CertificateType: lcommon.CertificateTypeDeregistrationDrep,
				Supplied:        2,
				Expected:        500_000_000,
			},
			expected: ledgerTestGovCert(4, 2, 500_000_000),
		},
		"committee is unknown": {
			cause: conway.NotCommitteeMemberError{
				Credential:     scriptCred.Credential,
				ColdCredential: scriptCred,
				Operation:      "authorize hot key",
			},
			expected: ledgerTestGovCert(5, ledgerTestCredentialWire(1, 0x0b)),
		},
		"pool not registered": {
			cause:    shelley.StakePoolNotRegisteredOnKeyError{PoolKeyHash: pool},
			expected: ledgerTestPool(0, pool[:]),
		},
		"pool cost too low": {
			cause: shelley.StakePoolCostTooLowError{
				PoolKeyHash: pool,
				Supplied:    1,
				Min:         170_000_000,
			},
			expected: ledgerTestPool(3, 1, 170_000_000),
		},
		"pool wrong network": {
			cause: shelley.WrongNetworkPoolError{
				PoolKeyHash: pool,
				Supplied:    1,
				Expected:    0,
			},
			expected: ledgerTestPool(4, 0, 1, pool[:]),
		},
		"pool vrf key in use": {
			cause: shelley.VrfKeyHashAlreadyRegisteredError{
				PoolKeyHash:  pool,
				VrfKeyHash:   vrf,
				RegisteredBy: ledgerTestHash28(0x01),
			},
			expected: ledgerTestPool(6, pool[:], vrf[:]),
		},
		"pool vrf key in use in transaction": {
			cause: conway.DuplicateVrfKeyError{
				VrfKeyHash:     vrf,
				NewPoolId:      pool,
				ExistingPoolId: ledgerTestHash28(0x01),
			},
			expected: ledgerTestPool(6, pool[:], vrf[:]),
		},
		"proposal deposit incorrect": {
			cause: conway.ProposalDepositIncorrectError{
				Supplied: 3,
				Expected: 100_000_000_000,
			},
			expected: ledgerTestGov(4, 3, uint64(100_000_000_000)),
		},
		"conflicting committee update": {
			cause: conway.ConflictingCommitteeUpdateError{
				Credentials: []lcommon.Credential{keyCred, scriptCred},
			},
			// Credential's derived Ord puts ScriptHashObj first.
			expected: ledgerTestGov(6, ledgerTestSet(
				ledgerTestCredentialWire(1, 0x0b),
				ledgerTestCredentialWire(0, 0x0a),
			)),
		},
		"expiration epoch too small": {
			cause: conway.CommitteeMemberAlreadyExpiredError{
				Credential:   &expiredMember,
				ExpiryEpoch:  90,
				CurrentEpoch: 100,
			},
			expected: ledgerTestGov(7, ledgerTestRawMap(
				t, ledgerTestCredentialWire(0, 0x12), 90,
			)),
		},
		"guardrails script hash missing": {
			cause: conway.InvalidGuardrailsScriptHashError{
				Expected: guardrail,
			},
			expected: ledgerTestGov(11, []any{}, []any{guardrail}),
		},
		"guardrails script hash wrong": {
			cause: conway.InvalidGuardrailsScriptHashError{
				Actual:   script[:],
				Expected: guardrail,
			},
			expected: ledgerTestGov(11, []any{script[:]}, []any{guardrail}),
		},
		"unknown drep voter": {
			cause: conway.UnknownVoterError{Voter: lcommon.Voter{
				Type: lcommon.VoterTypeDRepScriptHash,
				Hash: ledgerTestHash28(0x0b),
			}},
			expected: ledgerTestGov(14, []any{
				[]any{3, bytes.Repeat([]byte{0x0b}, 28)},
			}),
		},
		"unknown pool voter": {
			cause: conway.UnknownVoterError{Voter: lcommon.Voter{
				Type: lcommon.VoterTypeStakingPoolKeyHash,
				Hash: pool,
			}},
			expected: ledgerTestGov(14, []any{[]any{4, pool[:]}}),
		},
		"proposal return account does not exist": {
			cause: conway.ProposalReturnAccountDoesNotExistError{
				Address: rewardAddr,
			},
			expected: ledgerTestGov(16, rewardAddrRaw),
		},
		"treasury withdrawal accounts do not exist": {
			cause: conway.TreasuryWithdrawalReturnAccountsDoNotExistError{
				Addresses: []lcommon.Address{rewardAddr, otherRewardAddr},
			},
			expected: ledgerTestGov(17, []any{rewardAddrRaw, otherRewardAddrRaw}),
		},
		"unelected committee voter": {
			cause: conway.UnelectedCommitteeVoterError{Voter: lcommon.Voter{
				Type: lcommon.VoterTypeConstitutionalCommitteeHotScriptHash,
				Hash: ledgerTestHash28(0x0b),
			}},
			expected: ledgerTestGov(18, []any{ledgerTestCredentialWire(1, 0x0b)}),
		},
		"withdrawal not delegated to drep": {
			cause: conway.WithdrawalNotDelegatedToDRepError{
				RewardAddress: rewardAddr,
			},
			expected: []any{4, []any{bytes.Repeat([]byte{0x0f}, 28)}},
		},
		"missing script witness": {
			cause:    lcommon.MissingScriptWitnessesError{ScriptHash: script},
			expected: ledgerTestUtxow(3, ledgerTestSet(script[:])),
		},
		"extraneous script witness": {
			cause:    lcommon.ExtraneousScriptWitnessesError{ScriptHash: script},
			expected: ledgerTestUtxow(9, ledgerTestSet(script[:])),
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			wrapped := fmt.Errorf(
				"conway utxo validation rule 52: %w",
				tc.cause,
			)
			assert.Equal(
				t,
				ledgerTestExpectedWire(t, tc.expected),
				ledgerTestRejectionWire(t, wrapped),
			)
		})
	}
}

// From protocol version 11 the DELEG rule reports a stake credential's wrong
// deposit or refund with both amounts; before it, only the supplied amount
// under IncorrectDepositDELEG. The version comes from the rule's own
// protocol parameters, so a deposit failure without it stays text.
func TestLocalTxSubmissionRejectReason_ConwayStakeDepositByVersion(
	t *testing.T,
) {
	t.Parallel()
	deposit := conway.CertificateDepositIncorrectError{
		CertificateType: lcommon.CertificateTypeRegistration,
		Supplied:        1,
		Expected:        2_000_000,
	}
	refund := conway.CertificateRefundIncorrectError{
		CertificateType: lcommon.CertificateTypeDeregistration,
		Supplied:        3,
		Expected:        2_000_000,
	}
	tests := map[string]struct {
		cause    error
		expected any
	}{
		"deposit at 11": {
			cause:    &eras.ProtocolVersionError{Major: 11, Err: deposit},
			expected: ledgerTestDeleg(7, []any{1, 2_000_000}),
		},
		"refund at 11": {
			cause:    &eras.ProtocolVersionError{Major: 11, Err: refund},
			expected: ledgerTestDeleg(8, []any{3, 2_000_000}),
		},
		"deposit at 10": {
			cause:    &eras.ProtocolVersionError{Major: 10, Err: deposit},
			expected: ledgerTestDeleg(1, 1),
		},
		"refund at 10": {
			cause:    &eras.ProtocolVersionError{Major: 10, Err: refund},
			expected: ledgerTestDeleg(1, 3),
		},
		"deposit without version": {
			cause: deposit,
			expected: []any{
				conwayLedgerMempoolFailure,
				"conway utxo validation rule 52: " + deposit.Error(),
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(
				t,
				ledgerTestExpectedWire(t, tc.expected),
				ledgerTestRejectionWire(t, fmt.Errorf(
					"conway utxo validation rule 52: %w",
					tc.cause,
				)),
			)
		})
	}
}

// Each recognized certificate or governance failure is sent as its own
// entry rather than joined into the text of one mempool failure.
func TestLocalTxSubmissionRejectReason_ConwayCertFailuresSplit(
	t *testing.T,
) {
	t.Parallel()
	keyCred := ledgerTestCredential(lcommon.CredentialTypeAddrKeyHash, 0x0a)
	other := errors.New("other rule")
	wire := ledgerTestRejectionWire(t, errors.Join(
		fmt.Errorf("conway utxo validation rule 50: %w",
			conway.StakeCredentialNotRegisteredError{Credential: keyCred}),
		fmt.Errorf("conway utxo validation rule 54: %w",
			conway.DRepNotRegisteredError{Credential: keyCred}),
		other,
	))
	assert.Equal(t, ledgerTestExpectedWire(
		t,
		ledgerTestDeleg(3, ledgerTestCredentialWire(0, 0x0a)),
		ledgerTestGovCert(1, ledgerTestCredentialWire(0, 0x0a)),
		[]any{conwayLedgerMempoolFailure, other.Error()},
	), wire)
}

// From protocol version 11 LEDGER reports withdrawals from missing accounts
// at 8 and incomplete ones at 9; before it, CERTS reports both in one map at
// 0 with the supplied amounts. Map keys follow AccountAddress's Ord: network
// (testnet first), then the credential with script hashes first.
func TestLocalTxSubmissionRejectReason_ConwayWithdrawalsByVersion(
	t *testing.T,
) {
	t.Parallel()
	hash := func(b byte) []byte { return bytes.Repeat([]byte{b}, 28) }
	mainnetKey, mainnetKeyRaw := ledgerTestRawAddress(t, []byte{0xe1}, hash(0x01))
	testnetKey, testnetKeyRaw := ledgerTestRawAddress(t, []byte{0xe0}, hash(0x02))
	testnetScript, testnetScriptRaw := ledgerTestRawAddress(t, []byte{0xf0}, hash(0x03))
	incomplete, incompleteRaw := ledgerTestRawAddress(t, []byte{0xe0}, hash(0x04))
	detail := func(major uint) error {
		return &eras.WithdrawalsError{
			ProtocolMajor: major,
			Missing: []eras.Withdrawal{
				{Account: mainnetKey, Amount: 10},
				{Account: testnetKey, Amount: 20},
				{Account: testnetScript, Amount: 30},
			},
			Incomplete: []eras.IncompleteWithdrawal{
				{Account: incomplete, Amount: 1, Balance: 500},
			},
			Err: shelley.WithdrawalFromUnregisteredRewardAccountError{},
		}
	}
	assert.Equal(t, ledgerTestExpectedWire(
		t,
		[]any{8, ledgerTestRawMap(
			t,
			testnetScriptRaw, 30,
			testnetKeyRaw, 20,
			mainnetKeyRaw, 10,
		)},
		[]any{9, ledgerTestRawMap(t, incompleteRaw, []any{1, 500})},
	), ledgerTestRejectionWire(t, fmt.Errorf(
		"conway utxo validation rule 51: %w", detail(11),
	)))
	assert.Equal(t, ledgerTestExpectedWire(
		t,
		[]any{2, []any{0, ledgerTestRawMap(
			t,
			testnetScriptRaw, 30,
			testnetKeyRaw, 20,
			incompleteRaw, 1,
			mainnetKeyRaw, 10,
		)}},
	), ledgerTestRejectionWire(t, fmt.Errorf(
		"conway utxo validation rule 51: %w", detail(10),
	)))
}
