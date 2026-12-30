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
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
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
	govActionID := lcommon.GovActionId{
		TransactionId: lcommon.NewBlake2b256(bytes.Repeat([]byte{0x13}, 32)),
		GovActionIdx:  2,
	}
	govActionIDWire := []any{bytes.Repeat([]byte{0x13}, 32), 2}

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
		"committee previously resigned before resigning": {
			cause:    eras.CommitteeMemberAlreadyResignedError{ColdCredential: scriptCred},
			expected: ledgerTestGovCert(3, ledgerTestCredentialWire(1, 0x0b)),
		},
		// The node checks a resignation before membership, for a hot key
		// authorization as for another resignation.
		"committee previously resigned before authorizing": {
			cause: conway.ResignedCommitteeMemberHotKeyError{
				ColdKey:        scriptCred.Credential,
				ColdCredential: scriptCred,
			},
			expected: ledgerTestGovCert(3, ledgerTestCredentialWire(1, 0x0b)),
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
		"vote on unknown governance action": {
			cause: conway.UnknownGovActionIdError{
				ActionIds: []lcommon.GovActionId{govActionID},
			},
			// GovActionsDoNotExist (0): NonEmpty GovActionId.
			expected: ledgerTestGov(0, []any{govActionIDWire}),
		},
		"stake pool voting restriction": {
			cause: conway.StakePoolVotingRestrictionError{
				VoterId:  lcommon.PoolKeyHash(pool),
				ActionId: govActionID,
			},
			// DisallowedVoters (5): NonEmpty (Voter, GovActionId).
			expected: ledgerTestGov(5, []any{
				[]any{[]any{4, pool[:]}, govActionIDWire},
			}),
		},
		"committee voting restriction": {
			cause: conway.CCVotingRestrictionError{
				Voter: lcommon.Voter{
					Type: lcommon.VoterTypeConstitutionalCommitteeHotScriptHash,
					Hash: ledgerTestHash28(0x0c),
				},
				VoterId:  ledgerTestHash28(0x0c),
				ActionId: govActionID,
			},
			// DisallowedVoters (5): NonEmpty (Voter, GovActionId).
			expected: ledgerTestGov(5, []any{
				[]any{
					[]any{1, bytes.Repeat([]byte{0x0c}, 28)},
					govActionIDWire,
				},
			}),
		},
		"vote on expired governance action": {
			cause: conway.VotingOnExpiredGovActionError{
				Voter: lcommon.Voter{
					Type: lcommon.VoterTypeDRepKeyHash,
					Hash: ledgerTestHash28(0x0a),
				},
				ActionId: govActionID,
			},
			// VotingOnExpiredGovAction (9): NonEmpty (Voter, GovActionId).
			expected: ledgerTestGov(9, []any{
				[]any{
					[]any{2, bytes.Repeat([]byte{0x0a}, 28)},
					govActionIDWire,
				},
			}),
		},
		"pool retirement wrong epoch": {
			cause: shelley.StakePoolRetirementWrongEpochError{
				PoolKeyHash:  lcommon.PoolKeyHash(pool),
				Supplied:     11,
				CurrentEpoch: 11,
				LimitEpoch:   29,
			},
			// StakePoolRetirementWrongEpochPOOL (1): the current epoch, the
			// supplied epoch and the last epoch allowed.
			expected: ledgerTestPool(1, 11, 11, 29),
		},
		"pool metadata hash too big": {
			cause: shelley.PoolMetadataHashTooBigError{
				PoolKeyHash: lcommon.PoolKeyHash(pool),
				Supplied:    33,
				Max:         32,
			},
			// PoolMedataHashTooBig (5): the pool and the hash size.
			expected: ledgerTestPool(5, pool[:], 33),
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
			// gouroboros orders the key account first; the node's
			// Map.keys puts the script account first.
			expected: ledgerTestGov(17, []any{otherRewardAddrRaw, rewardAddrRaw}),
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

// LEDGER reports withdrawal accounts with no DRep delegation as
// ConwayWdrlNotDelegatedToDRep (4), a list of their key hashes in withdrawal
// map order, before the withdrawals that do not drain their accounts at 8
// and 9 from protocol version 11, and before CERTS at 2 below version 11.
func TestLocalTxSubmissionRejectReason_ConwayUndelegatedWithdrawals(
	t *testing.T,
) {
	t.Parallel()
	hash := func(b byte) []byte { return bytes.Repeat([]byte{b}, 28) }
	mainnetKey, mainnetKeyRaw := ledgerTestRawAddress(t, []byte{0xe1}, hash(0x01))
	unregistered, unregisteredRaw := ledgerTestRawAddress(t, []byte{0xe0}, hash(0x05))
	incomplete, incompleteRaw := ledgerTestRawAddress(t, []byte{0xe0}, hash(0x04))
	detail := func(major uint, missing bool) error {
		e := &eras.WithdrawalsError{
			ProtocolMajor: major,
			NotDelegated:  []lcommon.Address{mainnetKey, unregistered, incomplete},
			Err:           conway.WithdrawalNotDelegatedToDRepError{},
		}
		if missing {
			e.Missing = []eras.Withdrawal{
				{Account: mainnetKey, Amount: 10},
				{Account: unregistered, Amount: 0},
			}
			e.Incomplete = []eras.IncompleteWithdrawal{
				{Account: incomplete, Amount: 1, Balance: 500},
			}
			e.Err = shelley.WithdrawalFromUnregisteredRewardAccountError{}
		}
		return fmt.Errorf("conway utxo validation rule 51: %w", e)
	}
	notDelegated := []any{4, []any{hash(0x04), hash(0x05), hash(0x01)}}
	assert.Equal(t, ledgerTestExpectedWire(
		t,
		notDelegated,
		[]any{8, ledgerTestRawMap(t, unregisteredRaw, 0, mainnetKeyRaw, 10)},
		[]any{9, ledgerTestRawMap(t, incompleteRaw, []any{1, 500})},
	), ledgerTestRejectionWire(t, detail(11, true)))
	assert.Equal(t, ledgerTestExpectedWire(
		t,
		notDelegated,
		[]any{2, []any{0, ledgerTestRawMap(
			t,
			incompleteRaw, 1,
			unregisteredRaw, 0,
			mainnetKeyRaw, 10,
		)}},
	), ledgerTestRejectionWire(t, detail(10, true)))
	assert.Equal(
		t,
		ledgerTestExpectedWire(t, notDelegated),
		ledgerTestRejectionWire(t, detail(11, false)),
	)
}

// A withdrawal failure the ledger reports for several accounts carries them
// all, though the rule failure it wraps names only the first account and is
// encodable on its own.
func TestLocalTxSubmissionRejectReason_ConwayUndelegatedWithdrawalsAggregate(
	t *testing.T,
) {
	t.Parallel()
	hash := func(b byte) []byte { return bytes.Repeat([]byte{b}, 28) }
	first, _ := ledgerTestRawAddress(t, []byte{0xe0}, hash(0x02))
	second, _ := ledgerTestRawAddress(t, []byte{0xe0}, hash(0x01))
	cause := fmt.Errorf(
		"conway utxo validation rule 51: %w",
		&eras.WithdrawalsError{
			ProtocolMajor: 11,
			NotDelegated:  []lcommon.Address{first, second},
			Err:           conway.WithdrawalNotDelegatedToDRepError{RewardAddress: first},
		},
	)
	expected := ledgerTestExpectedWire(
		t,
		[]any{4, []any{hash(0x01), hash(0x02)}},
	)
	assert.Equal(t, expected, ledgerTestRejectionWire(t, cause))
	assert.Equal(t, expected, ledgerTestRejectionWire(t, errors.Join(cause)))
}

// GOV reports a network mismatch per proposal: the return account at 2 and
// the offending withdrawal accounts of a treasury withdrawal at 3, each with
// the ledger's network, in reverse check order as cardano-node 11.2.1 sends
// GOV's failures. A failure about one proposal carries its governance
// action (MalformedProposal at 1, ZeroTreasuryWithdrawals at 15), the whole
// proposal procedure (InvalidPrevGovActionId at 8), or the hard fork's
// predecessor and protocol versions (ProposalCantFollow at 10).
func TestLocalTxSubmissionRejectReason_ConwayProposalFailuresWire(
	t *testing.T,
) {
	t.Parallel()
	hash := func(b byte) []byte { return bytes.Repeat([]byte{b}, 28) }
	returnAccount, returnAccountRaw := ledgerTestRawAddress(t, []byte{0xe1}, hash(0x01))
	keyAccount, keyAccountRaw := ledgerTestRawAddress(t, []byte{0xe1}, hash(0x02))
	scriptAccount, scriptAccountRaw := ledgerTestRawAddress(t, []byte{0xf1}, hash(0x03))
	proposal := cbor.RawMessage{0x84, 0x01, 0x02, 0x81, 0x06, 0x04}
	govAction := cbor.RawMessage{0x81, 0x06}
	prev := lcommon.GovActionId{GovActionIdx: 3}
	prev.TransactionId[0] = 0xaa
	detail := func(cause error, prevId *lcommon.GovActionId) error {
		return &eras.ProposalError{
			Proposal:     proposal,
			GovAction:    govAction,
			PrevActionId: prevId,
			Err:          cause,
		}
	}
	version := func(major, minor uint) lcommon.ProtocolParametersProtocolVersion {
		return lcommon.ProtocolParametersProtocolVersion{Major: major, Minor: minor}
	}
	hardFork := conway.BadHardForkProtocolVersionError{
		Supplied: version(12, 0),
		Expected: version(10, 0),
	}
	tests := map[string]struct {
		cause    error
		expected []any
	}{
		"network mismatch": {
			cause: &eras.ProposalNetworkError{
				Network: 0,
				Proposals: []eras.ProposalNetworkAccounts{{
					ReturnAccount:    &returnAccount,
					TreasuryAccounts: []lcommon.Address{keyAccount, scriptAccount},
				}},
				Err: conway.WrongNetworkProposalAddressError{},
			},
			expected: []any{
				ledgerTestGov(3, ledgerTestSet(scriptAccountRaw, keyAccountRaw), 0),
				ledgerTestGov(2, returnAccountRaw, 0),
			},
		},
		// GOV finishes one proposal before the next and the node sends its
		// failures in reverse, so the return account of the second proposal
		// precedes a treasury account of the first.
		"network mismatch in reverse proposal order": {
			cause: &eras.ProposalNetworkError{
				Network: 0,
				Proposals: []eras.ProposalNetworkAccounts{
					{TreasuryAccounts: []lcommon.Address{keyAccount}},
					{ReturnAccount: &returnAccount},
				},
				Err: conway.WrongNetworkProposalAddressError{},
			},
			expected: []any{
				ledgerTestGov(2, returnAccountRaw, 0),
				ledgerTestGov(3, ledgerTestSet(keyAccountRaw), 0),
			},
		},
		"malformed parameter change": {
			cause:    detail(conway.ProtocolParameterUpdateEmptyError{}, nil),
			expected: []any{ledgerTestGov(1, govAction)},
		},
		"zero parameter field": {
			cause: detail(conway.ProtocolParameterUpdateFieldZeroError{
				FieldName: "maxTxSize",
			}, nil),
			expected: []any{ledgerTestGov(1, govAction)},
		},
		"zero treasury withdrawal": {
			cause:    detail(conway.ZeroTreasuryWithdrawalAmountError{}, nil),
			expected: []any{ledgerTestGov(15, govAction)},
		},
		"empty treasury withdrawal": {
			cause:    detail(conway.EmptyTreasuryWithdrawalsError{}, nil),
			expected: []any{ledgerTestGov(15, govAction)},
		},
		"invalid predecessor": {
			cause:    detail(conway.InvalidGovActionAncestorError{ActionId: prev}, nil),
			expected: []any{ledgerTestGov(8, proposal)},
		},
		// The hard fork and ancestry rules both reject a hard fork whose
		// predecessor does not exist; GOV reports the proposal once.
		"invalid predecessor from two rules": {
			cause: errors.Join(
				fmt.Errorf("conway utxo validation rule 5: %w", detail(
					conway.InvalidGovActionAncestorError{ActionId: prev}, nil,
				)),
				fmt.Errorf("conway utxo validation rule 6: %w", detail(
					conway.InvalidGovActionAncestorError{ActionId: prev}, nil,
				)),
			),
			expected: []any{ledgerTestGov(8, proposal)},
		},
		"hard fork cannot follow": {
			cause: detail(hardFork, &prev),
			expected: []any{ledgerTestGov(
				10,
				[]any{[]any{prev.TransactionId[:], 3}},
				[]any{12, 0},
				[]any{10, 0},
			)},
		},
		"hard fork without predecessor": {
			cause: detail(hardFork, nil),
			expected: []any{ledgerTestGov(
				10, []any{}, []any{12, 0}, []any{10, 0},
			)},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(
				t,
				ledgerTestExpectedWire(t, tc.expected...),
				ledgerTestRejectionWire(t, fmt.Errorf(
					"conway utxo validation rule 60: %w", tc.cause,
				)),
			)
		})
	}
}

// UTXOW reports a missing redeemer as [(PlutusPurpose AsItem, ScriptHash)]
// at 10 and supplemental datums as the rejected then the accepted hashes at
// 12; UTXO reports collateral holding tokens with its value at 15 and
// collateral at an address not locked by a key with its UTxO at 13.
func TestLocalTxSubmissionRejectReason_ConwayWitnessAndCollateralWire(
	t *testing.T,
) {
	t.Parallel()
	script := ledgerTestHash28(0x0e)
	account := bytes.Repeat([]byte{0x0f}, 29)
	rejected := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x01}, 32))
	accepted := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x02}, 32))
	policy := ledgerTestHash28(0x33)
	assets := lcommon.NewMultiAsset(map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeOutput{
		policy: {cbor.NewByteString([]byte("tok")): big.NewInt(3)},
	})
	scriptOutCbor, err := cbor.Encode([]any{
		append([]byte{0x70}, script[:]...), uint64(5_000_000),
	})
	require.NoError(t, err)
	scriptOut, err := babbage.NewBabbageTransactionOutputFromCbor(scriptOutCbor)
	require.NoError(t, err)
	tests := map[string]struct {
		cause    error
		expected any
	}{
		"missing redeemer": {
			cause: &eras.MissingRedeemerError{
				Purposes: []eras.RedeemerPurpose{{
					Tag:        lcommon.RedeemerTagReward,
					Item:       account,
					ScriptHash: lcommon.ScriptHash(script),
				}},
				Err: lcommon.MissingRedeemerForScriptError{
					ScriptHash: lcommon.ScriptHash(script),
					Tag:        lcommon.RedeemerTagReward,
				},
			},
			expected: ledgerTestUtxow(10, []any{[]any{[]any{3, account}, script[:]}}),
		},
		"no redeemer": {
			cause: &eras.CollectErrorsError{Errs: []error{
				&eras.NoRedeemerError{
					Tag:  lcommon.RedeemerTagMint,
					Item: script[:],
					Err: lcommon.MissingRedeemerForScriptError{
						ScriptHash: lcommon.ScriptHash(script),
						Tag:        lcommon.RedeemerTagMint,
					},
				},
			}},
			// UTXOS CollectErrors (1) holding NoRedeemer (0) with the
			// purpose's tag and item.
			expected: ledgerTestUtxo(0, []any{1, []any{[]any{0, []any{1, script[:]}}}}),
		},
		"no redeemer and bad translation": {
			cause: &eras.CollectErrorsError{Errs: []error{
				&eras.NoRedeemerError{
					Tag:  lcommon.RedeemerTagMint,
					Item: script[:],
					Err: lcommon.MissingRedeemerForScriptError{
						ScriptHash: lcommon.ScriptHash(script),
						Tag:        lcommon.RedeemerTagMint,
					},
				},
				&eras.TranslationError{
					Redeemers:        1,
					InlineDatumInput: ledgerTestTxIn(0x01, 2),
					Err:              lcommon.InlineDatumsNotSupportedError{},
				},
			}},
			// One CollectErrors list: NoRedeemer (0), then BadTranslation
			// (3) of a Babbage context error (8) for an inline datum (4) in
			// a spent input (0).
			expected: ledgerTestUtxo(0, []any{1, []any{
				[]any{0, []any{1, script[:]}},
				[]any{3, []any{8, []any{4, []any{0, ledgerTestTxInWire(0x01, 2)}}}},
			}}),
		},
		"no cost model": {
			cause: &eras.NoCostModelError{
				Language: 2,
				Err:      lcommon.MissingCostModelError{Version: 2},
			},
			// UTXOS CollectErrors (1) holding NoCostModel (2) for PlutusV3.
			expected: ledgerTestUtxo(0, []any{1, []any{[]any{2, 2}}}),
		},
		"no redeemer and no cost model": {
			cause: &eras.CollectErrorsError{Errs: []error{
				&eras.NoRedeemerError{
					Tag:  lcommon.RedeemerTagMint,
					Item: script[:],
					Err: lcommon.MissingRedeemerForScriptError{
						ScriptHash: lcommon.ScriptHash(script),
						Tag:        lcommon.RedeemerTagMint,
					},
				},
				&eras.NoCostModelError{
					Language: 0,
					Err:      lcommon.MissingCostModelError{Version: 0},
				},
			}},
			// One CollectErrors list: NoRedeemer (0), then NoCostModel (2)
			// for PlutusV1.
			expected: ledgerTestUtxo(0, []any{1, []any{
				[]any{0, []any{1, script[:]}},
				[]any{2, 0},
			}}),
		},
		"unspendable without datum hash": {
			cause: &eras.UnspendableNoDatumHashError{
				Inputs: []lcommon.TransactionInput{
					ledgerTestTxIn(0x02, 0), ledgerTestTxIn(0x01, 3),
				},
				Err: lcommon.MissingDatumForSpendingScriptError{
					ScriptHash: lcommon.ScriptHash(script),
					Input:      ledgerTestTxIn(0x01, 3),
				},
			},
			expected: ledgerTestUtxow(14, ledgerTestSet(
				ledgerTestTxInWire(0x01, 3), ledgerTestTxInWire(0x02, 0),
			)),
		},
		"supplemental datums": {
			cause: &eras.SupplementalDatumsError{
				Acceptable: []lcommon.Blake2b256{accepted},
				Err: lcommon.NotAllowedSupplementalDatumsError{
					DatumHashes: []lcommon.Blake2b256{rejected},
				},
			},
			expected: ledgerTestUtxow(
				12, ledgerTestSet(rejected[:]), ledgerTestSet(accepted[:]),
			),
		},
		"supplemental datums none accepted": {
			cause: &eras.SupplementalDatumsError{
				Acceptable: []lcommon.Blake2b256{},
				Err: lcommon.NotAllowedSupplementalDatumsError{
					DatumHashes: []lcommon.Blake2b256{rejected},
				},
			},
			expected: ledgerTestUtxow(
				12, ledgerTestSet(rejected[:]), cbor.Tag{Number: 258, Content: []any{}},
			),
		},
		"collateral contains tokens": {
			cause: &eras.CollateralValueError{
				Value: eras.TxValue{Coin: big.NewInt(7_000_000), Assets: &assets},
				Err:   alonzo.CollateralContainsNonAdaError{},
			},
			expected: ledgerTestUtxo(15, []any{7_000_000, &assets}),
		},
		"collateral at a script address": {
			cause: &eras.ScriptsNotPaidError{
				Utxos: []lcommon.Utxo{{
					Id:     ledgerTestTxIn(0x03, 1),
					Output: scriptOut,
				}},
				Err: errors.New("collateral input must be key-locked"),
			},
			// ScriptsNotPaidUTxO (13): the collateral UTxO by input.
			expected: ledgerTestUtxo(13, ledgerTestRawMap(t,
				ledgerTestTxInWire(0x03, 1), cbor.RawMessage(scriptOutCbor),
			)),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(
				t,
				ledgerTestExpectedWire(t, tc.expected),
				ledgerTestRejectionWire(t, fmt.Errorf(
					"conway utxo validation rule 30: %w", tc.cause,
				)),
			)
		})
	}
}

// A Plutus V1 or V2 spend of an output with no datum, beside a witness datum
// nothing names, fails both datum checks of one UTXOW pass: the node reports
// NotAllowedSupplementalDatums (12), then UnspendableUTxONoDatumHash (14).
func TestLocalTxSubmissionRejectReason_ConwaySupplementalAndUnspendableWire(
	t *testing.T,
) {
	t.Parallel()
	script := ledgerTestHash28(0x0e)
	rejected := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x01}, 32))
	input := ledgerTestTxIn(0x02, 0)
	joined := errors.Join(
		lcommon.MissingDatumForSpendingScriptError{
			ScriptHash: lcommon.ScriptHash(script),
			Input:      input,
		},
		lcommon.NotAllowedSupplementalDatumsError{
			DatumHashes: []lcommon.Blake2b256{rejected},
		},
	)
	cause := &eras.UnspendableNoDatumHashError{
		Inputs: []lcommon.TransactionInput{input},
		Err: &eras.SupplementalDatumsError{
			Acceptable: []lcommon.Blake2b256{},
			Err:        joined,
		},
	}
	assert.Equal(
		t,
		ledgerTestExpectedWire(
			t,
			ledgerTestUtxow(
				12,
				ledgerTestSet(rejected[:]),
				cbor.Tag{Number: 258, Content: []any{}},
			),
			ledgerTestUtxow(14, ledgerTestSet(ledgerTestTxInWire(0x02, 0))),
		),
		ledgerTestRejectionWire(t, fmt.Errorf(
			"conway utxo validation rule 30: %w", cause,
		)),
	)
}

// UTXOS reports a script context that cannot be built as CollectErrors (1)
// under UTXO's UtxosFailure (0): one BadTranslation (3), however many
// redeemers' scripts cannot see the transaction, holding
// TreasuryDonationFieldNotSupported (14) or, under BabbageContextError (8),
// InlineDatumsNotSupported (4) with the TxOutSource of the datum.
func TestLocalTxSubmissionRejectReason_ConwayCollectErrorsWire(t *testing.T) {
	t.Parallel()
	input := ledgerTestTxIn(0x01, 2)
	outputIndex := uint32(1)
	collect := func(contextError any, count int) any {
		errs := make([]any, 0, count)
		for range count {
			errs = append(errs, []any{3, contextError})
		}
		return ledgerTestUtxo(0, []any{1, errs})
	}
	tests := map[string]struct {
		cause    error
		expected any
	}{
		"treasury donation": {
			cause: &eras.TranslationError{
				Redeemers: 2,
				Err: conway.TreasuryDonationWithPlutusV1V2Error{
					Donation: 7, PlutusVersion: "PlutusV2",
				},
			},
			expected: collect([]any{14, 7}, 1),
		},
		"inline datum in spent input": {
			cause: &eras.TranslationError{
				Redeemers:        1,
				InlineDatumInput: input,
				Err:              lcommon.InlineDatumsNotSupportedError{},
			},
			expected: collect(
				[]any{8, []any{4, []any{0, []any{input.TxId[:], 2}}}}, 1,
			),
		},
		"inline datum in created output": {
			cause: &eras.TranslationError{
				Redeemers:         1,
				InlineDatumOutput: &outputIndex,
				Err:               lcommon.InlineDatumsNotSupportedError{},
			},
			expected: collect([]any{8, []any{4, []any{1, 1}}}, 1),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(
				t,
				ledgerTestExpectedWire(t, tc.expected),
				ledgerTestRejectionWire(t, fmt.Errorf(
					"conway utxo validation rule 40: %w", tc.cause,
				)),
			)
		})
	}
}
