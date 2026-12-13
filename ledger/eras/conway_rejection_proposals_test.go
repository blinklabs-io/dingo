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
	"fmt"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func proposalTestAccount(header byte, b byte) []byte {
	return append([]byte{header}, bytes.Repeat([]byte{b}, 28)...)
}

func proposalTestProcedure(t *testing.T, returnAccount []byte, action any) []byte {
	t.Helper()
	raw, err := cbor.Encode([]any{
		uint64(100_000_000_000),
		returnAccount,
		action,
		[]any{"https://example.com", bytes.Repeat([]byte{0x77}, 32)},
	})
	require.NoError(t, err)
	return raw
}

// proposalTestTx returns a Conway transaction proposing an info action, a
// treasury withdrawal of nothing to a mainnet account with a mainnet return
// account, an empty parameter change, and a hard fork to 12.0 with no
// predecessor, with each proposal procedure as the body encodes it.
func proposalTestTx(t *testing.T) (*conway.ConwayTransaction, [][]byte) {
	t.Helper()
	mainnetAccount := cbor.NewByteString(proposalTestAccount(0xe1, 0x03))
	proposals := [][]byte{
		proposalTestProcedure(t, proposalTestAccount(0xe0, 0x01), []any{6}),
		proposalTestProcedure(t, proposalTestAccount(0xe1, 0x02), []any{
			2,
			map[cbor.ByteString]uint64{mainnetAccount: 0},
			nil,
		}),
		proposalTestProcedure(t, proposalTestAccount(0xe0, 0x01), []any{
			0, nil, map[uint]any{}, nil,
		}),
		proposalTestProcedure(t, proposalTestAccount(0xe0, 0x01), []any{
			1, nil, []any{12, 0},
		}),
	}
	raws := make([]cbor.RawMessage, 0, len(proposals))
	for _, proposal := range proposals {
		raws = append(raws, proposal)
	}
	tx := rejectionTestTx(t, map[uint]any{
		0:  rejectionTestInputSet(rejectionTestInput(0x01)),
		1:  []any{},
		2:  uint64(200_000),
		20: cbor.NewSetType(raws, true),
	})
	return tx, proposals
}

func TestConwayRuleFailureDetail_ProposalNetwork(t *testing.T) {
	t.Parallel()
	tx, _ := proposalTestTx(t)
	ls := newMockLedgerState()
	ls.networkId = 0
	cause := conway.WrongNetworkProposalAddressError{NetId: 0}
	detail := conwayRuleFailureDetail(cause, tx, 0, ls, &conway.ConwayProtocolParameters{})
	var network *ProposalNetworkError
	require.ErrorAs(t, detail, &network)
	require.ErrorAs(t, detail, new(conway.WrongNetworkProposalAddressError))
	assert.Equal(t, uint(0), network.Network)
	require.Len(t, network.Proposals, 1)
	require.NotNil(t, network.Proposals[0].ReturnAccount)
	raw, err := network.Proposals[0].ReturnAccount.Bytes()
	require.NoError(t, err)
	assert.Equal(t, proposalTestAccount(0xe1, 0x02), raw)
	require.Len(t, network.Proposals[0].TreasuryAccounts, 1)
	raw, err = network.Proposals[0].TreasuryAccounts[0].Bytes()
	require.NoError(t, err)
	assert.Equal(t, proposalTestAccount(0xe1, 0x03), raw)
}

// The rules stop at the first offending proposal without naming it; the
// detail names it with its encoding in the transaction body.
func TestProposalDetail_NamesOffendingProposal(t *testing.T) {
	t.Parallel()
	tx, proposals := proposalTestTx(t)
	pp := &conway.ConwayProtocolParameters{}
	pp.ProtocolVersion.Major = 10
	ls := newMockLedgerState()
	govAction := func(proposal []byte) cbor.RawMessage {
		var fields []cbor.RawMessage
		_, err := cbor.Decode(proposal, &fields)
		require.NoError(t, err)
		return fields[2]
	}
	tests := map[string]struct {
		rule     lcommon.UtxoValidationRuleFunc
		proposal int
	}{
		"zero treasury withdrawal":   {conway.UtxoValidateEmptyTreasuryWithdrawals, 1},
		"malformed parameter change": {conway.UtxoValidateProposalProcedures, 2},
		"hard fork cannot follow":    {conway.UtxoValidateHardForkCanFollow, 3},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cause := tc.rule(tx, 0, ls, pp)
			require.Error(t, cause)
			require.True(t, isProposalFailure(cause), cause.Error())
			index, ok := offendingProposal(cause, tc.rule, tx, 0, ls, pp)
			require.True(t, ok)
			detail := proposalDetailAt(cause, tx, index)
			var proposal *ProposalError
			require.ErrorAs(t, detail, &proposal)
			require.ErrorIs(t, detail, cause)
			assert.Equal(t, cbor.RawMessage(proposals[tc.proposal]), proposal.Proposal)
			assert.Equal(t, govAction(proposals[tc.proposal]), proposal.GovAction)
			assert.Nil(t, proposal.PrevActionId)
		})
	}
}

func TestValidateTxConwayAttachesProposalDetail(t *testing.T) {
	t.Parallel()
	tx, proposals := proposalTestTx(t)
	pp := &conway.ConwayProtocolParameters{}
	pp.ProtocolVersion.Major = 10
	err := ValidateTxConway(tx, 0, newMockLedgerState(), pp)
	var zero conway.ZeroTreasuryWithdrawalAmountError
	require.ErrorAs(t, err, &zero)
	found := false
	walkErrors(err, func(e error) {
		if detail, ok := e.(*ProposalError); ok && errors.As(detail, &zero) {
			found = true
			assert.Equal(t, cbor.RawMessage(proposals[1]), detail.Proposal)
		}
	})
	assert.True(t, found, "no proposal detail on %v", err)
}

func walkErrors(err error, visit func(error)) {
	if err == nil {
		return
	}
	visit(err)
	switch wrapped := err.(type) {
	case interface{ Unwrap() []error }:
		for _, child := range wrapped.Unwrap() {
			walkErrors(child, visit)
		}
	case interface{ Unwrap() error }:
		walkErrors(wrapped.Unwrap(), visit)
	}
}

// GOV checks a proposal's return account, deposit, return account network,
// then its action's withdrawal account network and amounts or committee
// update, and cardano-node 11.2.1 sends GOV's failures in reverse check
// order.
func TestValidateTxConwayReportsProposalFailuresInNodeOrder(t *testing.T) {
	t.Parallel()
	mainnetAccount := cbor.NewByteString(proposalTestAccount(0xe1, 0x03))
	// {[0, key hash]: 1}: a committee member expiring in epoch 1.
	expiredMember := cbor.RawMessage(append(
		append([]byte{0xa1, 0x82, 0x00, 0x58, 0x1c}, bytes.Repeat([]byte{0x04}, 28)...),
		0x01,
	))
	tests := map[string]struct {
		action any
		ls     lcommon.LedgerState
		want   []string
	}{
		"treasury withdrawal": {
			action: []any{2, map[cbor.ByteString]uint64{mainnetAccount: 0}, nil},
			ls:     newMockLedgerState(),
			want: []string{
				"ZeroTreasuryWithdrawals",
				"NetworkIdMismatch",
				"ProposalDepositIncorrect",
				"ProposalReturnAccountDoesNotExist",
			},
		},
		"committee update": {
			action: []any{
				4,
				nil,
				cbor.NewSetType([]any{}, true),
				expiredMember,
				cbor.Tag{Number: 30, Content: []any{1, 2}},
			},
			ls: &mockCommitteeEpochState{
				mockLedgerState: committeeUpdateLedgerState(),
				epoch:           5,
			},
			want: []string{
				"ExpirationEpochTooSmall",
				"NetworkIdMismatch",
				"ProposalDepositIncorrect",
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			proposal := proposalTestProcedure(t, proposalTestAccount(0xe1, 0x02), tc.action)
			tx := rejectionTestTx(t, map[uint]any{
				0:  rejectionTestInputSet(rejectionTestInput(0x01)),
				1:  []any{},
				2:  uint64(200_000),
				20: cbor.NewSetType([]cbor.RawMessage{proposal}, true),
			})
			pp := &conway.ConwayProtocolParameters{}
			pp.ProtocolVersion.Major = 10
			err := ValidateTxConway(tx, 0, tc.ls, pp)
			joined, ok := err.(interface{ Unwrap() []error })
			require.True(t, ok, "not a joined rejection: %v", err)
			var got []string
			for _, failure := range joined.Unwrap() {
				switch {
				case errors.As(failure, new(conway.ZeroTreasuryWithdrawalAmountError)):
					got = append(got, "ZeroTreasuryWithdrawals")
				case errors.As(failure, new(conway.CommitteeMemberAlreadyExpiredError)):
					got = append(got, "ExpirationEpochTooSmall")
				case errors.As(failure, new(*ProposalNetworkError)):
					got = append(got, "NetworkIdMismatch")
				case errors.As(failure, new(conway.ProposalDepositIncorrectError)):
					got = append(got, "ProposalDepositIncorrect")
				case errors.As(failure, new(conway.ProposalReturnAccountDoesNotExistError)):
					got = append(got, "ProposalReturnAccountDoesNotExist")
				case isTxFixtureFailure(failure):
				default:
					t.Errorf("unexpected failure: %v", failure)
				}
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

// GOV checks each proposal in full before the next, so with several
// proposals cardano-node 11.2.1 sends the last proposal's failures first,
// whichever checks find them.
func TestValidateTxConwayReportsFailuresOfSeveralProposalsInNodeOrder(t *testing.T) {
	t.Parallel()
	const deposit = 100_000_000_000
	procedure := func(deposit uint64, returnAccount []byte) cbor.RawMessage {
		raw, err := cbor.Encode([]any{
			deposit,
			returnAccount,
			[]any{6},
			[]any{"https://example.com", bytes.Repeat([]byte{0x77}, 32)},
		})
		require.NoError(t, err)
		return raw
	}
	network := func(b byte) string {
		return fmt.Sprintf("NetworkIdMismatch %x", proposalTestAccount(0xe1, b))
	}
	tests := map[string]struct {
		proposals []cbor.RawMessage
		want      []string
	}{
		// The first proposal's return account names another network and is
		// not registered; the second carries the wrong deposit.
		"different checks": {
			proposals: []cbor.RawMessage{
				procedure(deposit, proposalTestAccount(0xe1, 0x02)),
				procedure(deposit+1, proposalTestAccount(0xe0, 0x05)),
			},
			want: []string{
				"ProposalDepositIncorrect 100000000001",
				network(0x02),
				"ProposalReturnAccountDoesNotExist",
			},
		},
		// Both return accounts name another network.
		"network mismatch in both": {
			proposals: []cbor.RawMessage{
				procedure(deposit, proposalTestAccount(0xe1, 0x02)),
				procedure(deposit+1, proposalTestAccount(0xe1, 0x05)),
			},
			want: []string{
				network(0x05),
				"ProposalDepositIncorrect 100000000001",
				network(0x02),
				"ProposalReturnAccountDoesNotExist",
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tx := rejectionTestTx(t, map[uint]any{
				0:  rejectionTestInputSet(rejectionTestInput(0x01)),
				1:  []any{},
				2:  uint64(200_000),
				20: cbor.NewSetType(tc.proposals, true),
			})
			pp := &conway.ConwayProtocolParameters{}
			pp.ProtocolVersion.Major = 10
			pp.GovActionDeposit = deposit
			err := ValidateTxConway(tx, 0, newMockLedgerState(), pp)
			joined, ok := err.(interface{ Unwrap() []error })
			require.True(t, ok, "not a joined rejection: %v", err)
			var got []string
			for _, failure := range joined.Unwrap() {
				var network *ProposalNetworkError
				var depositErr conway.ProposalDepositIncorrectError
				switch {
				case errors.As(failure, &network):
					for _, proposal := range network.Proposals {
						require.NotNil(t, proposal.ReturnAccount)
						raw, err := proposal.ReturnAccount.Bytes()
						require.NoError(t, err)
						got = append(got, fmt.Sprintf("NetworkIdMismatch %x", raw))
					}
				case errors.As(failure, &depositErr):
					got = append(got, fmt.Sprintf(
						"ProposalDepositIncorrect %d", depositErr.Supplied,
					))
				case errors.As(failure, new(conway.ProposalReturnAccountDoesNotExistError)):
					got = append(got, "ProposalReturnAccountDoesNotExist")
				case isTxFixtureFailure(failure):
				default:
					t.Errorf("unexpected failure: %v", failure)
				}
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

// A transaction can carry hundreds of certificates or proposals, and every
// rule run on a prefix reads the ledger again, so finding the offending
// item must not rerun the rule once per item.
func TestFirstFailingPrefix_RunsLogarithmicallyManyPrefixes(t *testing.T) {
	t.Parallel()
	const count = 1024
	for _, offending := range []int{0, 1, 511, 512, count - 1} {
		runs := 0
		run := func(n int) error {
			runs++
			if n > offending {
				return fmt.Errorf("item %d", offending)
			}
			return nil
		}
		index, ok := firstFailingPrefix(run(count), count, run)
		require.True(t, ok)
		assert.Equal(t, offending, index)
		assert.LessOrEqual(t, runs, 12, "offending item %d", offending)
	}
	index, ok := firstFailingPrefix(
		errors.New("other"), count,
		func(int) error { return errors.New("different") },
	)
	assert.False(t, ok)
	assert.Zero(t, index)
}

// committeeUpdateLedgerState has empty governance purpose roots, so a
// committee update with no previous action passes the roots check.
func committeeUpdateLedgerState() *mockLedgerState {
	ls := newMockLedgerState()
	ls.governanceState = mockledger.NewLedgerStateBuilder().
		WithGovPurposeRootsValue(&lcommon.GovPurposeRoots{}).
		Build()
	return ls
}

// isTxFixtureFailure reports the UTXO and UTXOW failures the minimal test
// transactions always raise: their input is unknown, they do not balance,
// the protocol parameters allow no size, and they carry no witnesses. The
// ordering tests skip only these, so any other failure fails the test.
func isTxFixtureFailure(err error) bool {
	return errors.As(err, new(shelley.BadInputsUtxoError)) ||
		errors.As(err, new(*ValueNotConservedError)) ||
		errors.As(err, new(shelley.MaxTxSizeUtxoError)) ||
		errors.As(err, new(*MissingVKeyWitnessesError))
}
