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
	"slices"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// Constructor tags from the EncCBOR instances in cardano-ledger
// eras/conway/impl/src/Cardano/Ledger/Conway/Rules/{Ledger,Certs,Cert,Deleg,
// GovCert,Gov}.hs and eras/shelley/impl/src/Cardano/Ledger/Shelley/Rules/Pool.hs.
const (
	conwayLedgerCertsFailure           = 2
	conwayLedgerGovFailure             = 3
	conwayLedgerWdrlNotDelegatedToDRep = 4
	conwayLedgerWithdrawalsMissing     = 8
	conwayLedgerWithdrawalsIncomplete  = 9

	conwayCertsWithdrawalsNotInRewards = 0

	conwayCertsCertFailure = 1

	conwayCertDelegFailure   = 1
	conwayCertPoolFailure    = 2
	conwayCertGovCertFailure = 3

	conwayDelegIncorrectDeposit            = 1
	conwayDelegStakeKeyRegistered          = 2
	conwayDelegStakeKeyNotRegistered       = 3
	conwayDelegNonZeroAccountBalance       = 4
	conwayDelegDRepNotRegistered           = 5
	conwayDelegStakePoolNotRegistered      = 6
	conwayDelegDepositIncorrect            = 7
	conwayDelegRefundIncorrect             = 8
	conwayGovCertDRepAlreadyRegistered     = 0
	conwayGovCertDRepNotRegistered         = 1
	conwayGovCertDRepIncorrectDeposit      = 2
	conwayGovCertCommitteeResigned         = 3
	conwayGovCertDRepIncorrectRefund       = 4
	conwayGovCertCommitteeIsUnknown        = 5
	shelleyPoolNotRegisteredOnKey          = 0
	shelleyPoolRetirementWrongEpoch        = 1
	shelleyPoolCostTooLow                  = 3
	shelleyPoolWrongNetwork                = 4
	shelleyPoolMetadataHashTooBig          = 5
	shelleyPoolVRFKeyHashAlreadyRegistered = 6

	conwayGovActionsDoNotExist            = 0
	conwayGovMalformedProposal            = 1
	conwayGovProposalNetworkIdMismatch    = 2
	conwayGovTreasuryNetworkIdMismatch    = 3
	conwayGovProposalDepositIncorrect     = 4
	conwayGovDisallowedVoters             = 5
	conwayGovConflictingCommitteeUpdate   = 6
	conwayGovExpirationEpochTooSmall      = 7
	conwayGovInvalidPrevGovActionId       = 8
	conwayGovVotingOnExpiredGovAction     = 9
	conwayGovProposalCantFollow           = 10
	conwayGovInvalidGuardrailsScriptHash  = 11
	conwayGovVotersDoNotExist             = 14
	conwayGovZeroTreasuryWithdrawals      = 15
	conwayGovProposalReturnAccountMissing = 16
	conwayGovTreasuryAccountsMissing      = 17
	conwayGovUnelectedCommitteeVoters     = 18
)

// From this protocol major version the DELEG rule reports a stake
// credential's wrong deposit or refund with both amounts, and LEDGER rather
// than CERTS reports withdrawals that do not drain their accounts
// (hardforkConwayDELEGIncorrectDepositsAndRefunds and
// hardforkConwayMoveWithdrawalsAndDRepChecksToLedgerRule in Conway/Era.hs).
const conwayProtocolVersion11 = 11

// ledgerFailures is one cause the ledger reports as several failures.
type ledgerFailures []any

// conwayCertsGovFailure encodes a certificate, governance, undelegated
// withdrawal or script-witness failure as the ConwayLedgerPredFailure
// cardano-node reports for it. Gouroboros stops each rule at its first
// offending item, so the node's non-empty collections hold that one item.
func conwayCertsGovFailure(cause error) (any, bool, error) {
	if failure, ok := conwayStakeDepositFailure(cause); ok {
		return failure, true, nil
	}
	if e, ok := errors.AsType[*eras.WithdrawalsError](cause); ok {
		return conwayWithdrawalsFailure(e)
	}
	if failure, ok := conwayDelegFailure(cause); ok {
		return conwayCertFailure(conwayCertDelegFailure, failure), true, nil
	}
	if failure, ok := conwayGovCertFailure(cause); ok {
		return conwayCertFailure(conwayCertGovCertFailure, failure), true, nil
	}
	if failure, ok := conwayPoolFailure(cause); ok {
		return conwayCertFailure(conwayCertPoolFailure, failure), true, nil
	}
	if e, ok := errors.AsType[*eras.ProposalNetworkError](cause); ok {
		return conwayProposalNetworkFailures(e)
	}
	if e, ok := errors.AsType[*eras.ProposalError](cause); ok {
		if failure, ok := conwayProposalFailure(e); ok {
			return []any{conwayLedgerGovFailure, failure}, true, nil
		}
	}
	if failure, ok, err := conwayGovFailure(cause); ok || err != nil {
		if err != nil {
			return nil, true, err
		}
		return []any{conwayLedgerGovFailure, failure}, true, nil
	}
	if e, ok := errorValue[conway.WithdrawalNotDelegatedToDRepError](cause); ok {
		failure, ok := conwayWdrlNotDelegatedToDRep(
			[]lcommon.Address{e.RewardAddress},
		)
		return failure, ok, nil
	}
	if e, ok := errorValue[lcommon.MissingScriptWitnessesError](cause); ok {
		return conwayUtxowFailure(
			gledger.ConwayUtxowMissingScriptWitnesses,
			ledgerSet([]any{e.ScriptHash.Bytes()}),
		), true, nil
	}
	if e, ok := errorValue[lcommon.ExtraneousScriptWitnessesError](cause); ok {
		return conwayUtxowFailure(
			gledger.ConwayUtxowExtraneousScriptWitnesses,
			ledgerSet([]any{e.ScriptHash.Bytes()}),
		), true, nil
	}
	return nil, false, nil
}

func conwayCertFailure(constructor int, failure []any) []any {
	return []any{
		conwayLedgerCertsFailure,
		[]any{conwayCertsCertFailure, []any{constructor, failure}},
	}
}

// conwayStakeDepositFailure encodes a stake credential's wrong deposit or
// refund, whose DELEG constructor depends on the protocol version the rule
// judged it under. A DRep's goes to GOVCERT regardless of version.
func conwayStakeDepositFailure(cause error) ([]any, bool) {
	versioned, ok := errors.AsType[*eras.ProtocolVersionError](cause)
	if !ok {
		return nil, false
	}
	var supplied, expected uint64
	constructor := conwayDelegDepositIncorrect
	if e, ok := errorValue[conway.CertificateDepositIncorrectError](versioned); ok {
		if isDRepCertificate(e.CertificateType) {
			return nil, false
		}
		supplied, expected = e.Supplied, e.Expected
	} else if e, ok := errorValue[conway.CertificateRefundIncorrectError](versioned); ok {
		if isDRepCertificate(e.CertificateType) {
			return nil, false
		}
		supplied, expected = e.Supplied, e.Expected
		constructor = conwayDelegRefundIncorrect
	} else {
		return nil, false
	}
	if versioned.Major < conwayProtocolVersion11 {
		// IncorrectDepositDELEG carries the supplied amount for both.
		return conwayCertFailure(
			conwayCertDelegFailure,
			[]any{conwayDelegIncorrectDeposit, supplied},
		), true
	}
	// DepositIncorrectDELEG and RefundIncorrectDELEG encode the Mismatch
	// with To: one supplied-then-expected array, not two fields.
	return conwayCertFailure(
		conwayCertDelegFailure,
		[]any{constructor, []any{supplied, expected}},
	), true
}

// conwayWdrlNotDelegatedToDRep encodes ConwayWdrlNotDelegatedToDRep: the key
// hashes of the withdrawal accounts with no DRep delegation, as a list in
// the withdrawal map's account order with one entry per account, so a
// credential withdrawn through two network forms appears twice.
func conwayWdrlNotDelegatedToDRep(accounts []lcommon.Address) ([]any, bool) {
	accounts = slices.Clone(accounts)
	slices.SortStableFunc(accounts, compareRewardAccount)
	hashes := make([]any, 0, len(accounts))
	for _, account := range accounts {
		keyHash, ok := account.StakingPayload().(lcommon.AddressPayloadKeyHash)
		if !ok {
			return nil, false
		}
		hashes = append(hashes, keyHash.Hash.Bytes())
	}
	return []any{conwayLedgerWdrlNotDelegatedToDRep, ledgerList(hashes)}, true
}

// conwayWithdrawalsFailure encodes withdrawals that do not drain their
// accounts, after the accounts with no DRep delegation, which LEDGER checks
// first (conwayLedgerTransition in Conway/Rules/Ledger.hs). Withdrawals is a
// map keyed by account address in its Ord order.
func conwayWithdrawalsFailure(e *eras.WithdrawalsError) (any, bool, error) {
	type entry struct {
		account lcommon.Address
		value   any
	}
	encode := func(entries []entry) (cbor.RawMessage, error) {
		slices.SortStableFunc(entries, func(a, b entry) int {
			return compareRewardAccount(a.account, b.account)
		})
		pairs := make([][2]any, 0, len(entries))
		for _, item := range entries {
			account, err := item.account.Bytes()
			if err != nil {
				return nil, fmt.Errorf("local-tx-submission: encode address: %w", err)
			}
			pairs = append(pairs, [2]any{account, item.value})
		}
		return ledgerMap(pairs)
	}
	var failures ledgerFailures
	if len(e.NotDelegated) > 0 {
		failure, ok := conwayWdrlNotDelegatedToDRep(e.NotDelegated)
		if !ok {
			return nil, false, nil
		}
		failures = append(failures, failure)
	}
	missing := make([]entry, 0, len(e.Missing))
	for _, w := range e.Missing {
		missing = append(missing, entry{w.Account, w.Amount})
	}
	if e.ProtocolMajor < conwayProtocolVersion11 {
		// WithdrawalsNotInRewardsCERTS holds the supplied amount of every
		// rejected withdrawal.
		for _, w := range e.Incomplete {
			missing = append(missing, entry{w.Account, w.Amount})
		}
		if len(missing) > 0 {
			withdrawals, err := encode(missing)
			if err != nil {
				return nil, true, err
			}
			failures = append(failures, []any{
				conwayLedgerCertsFailure,
				[]any{conwayCertsWithdrawalsNotInRewards, withdrawals},
			})
		}
		if len(failures) == 0 {
			return nil, false, nil
		}
		return failures, true, nil
	}
	if len(missing) > 0 {
		withdrawals, err := encode(missing)
		if err != nil {
			return nil, true, err
		}
		failures = append(failures, []any{conwayLedgerWithdrawalsMissing, withdrawals})
	}
	if len(e.Incomplete) > 0 {
		incomplete := make([]entry, 0, len(e.Incomplete))
		for _, w := range e.Incomplete {
			// Mismatch with To: supplied, then the account balance.
			incomplete = append(incomplete, entry{w.Account, []any{w.Amount, w.Balance}})
		}
		withdrawals, err := encode(incomplete)
		if err != nil {
			return nil, true, err
		}
		failures = append(failures, []any{conwayLedgerWithdrawalsIncomplete, withdrawals})
	}
	if len(failures) == 0 {
		return nil, false, nil
	}
	return failures, true, nil
}

func isDRepCertificate(certType lcommon.CertificateType) bool {
	return certType == lcommon.CertificateTypeRegistrationDrep ||
		certType == lcommon.CertificateTypeDeregistrationDrep
}

func conwayDelegFailure(cause error) ([]any, bool) {
	if e, ok := errorValue[conway.StakeCredentialAlreadyRegisteredError](cause); ok {
		return []any{conwayDelegStakeKeyRegistered, ledgerCredential(e.Credential)}, true
	}
	if e, ok := errorValue[shelley.StakeKeyAlreadyRegisteredError](cause); ok {
		return []any{conwayDelegStakeKeyRegistered, ledgerCredential(e.Credential)}, true
	}
	if e, ok := errorValue[conway.StakeCredentialNotRegisteredError](cause); ok {
		return []any{conwayDelegStakeKeyNotRegistered, ledgerCredential(e.Credential)}, true
	}
	if e, ok := errorValue[shelley.StakeKeyNotRegisteredError](cause); ok {
		return []any{conwayDelegStakeKeyNotRegistered, ledgerCredential(e.Credential)}, true
	}
	if e, ok := errorValue[shelley.DelegateUnregisteredStakeCredentialError](cause); ok {
		return []any{conwayDelegStakeKeyNotRegistered, ledgerCredential(e.Credential)}, true
	}
	if e, ok := errorValue[conway.StakeCredentialNonZeroRewardBalanceError](cause); ok {
		return []any{conwayDelegNonZeroAccountBalance, e.Balance}, true
	}
	if e, ok := errorValue[shelley.StakeKeyNonZeroAccountBalanceError](cause); ok {
		return []any{conwayDelegNonZeroAccountBalance, e.Balance}, true
	}
	if e, ok := errorValue[conway.DelegateVoteToUnregisteredDRepError](cause); ok {
		return []any{conwayDelegDRepNotRegistered, ledgerCredential(e.DRepCredential)}, true
	}
	if e, ok := errorValue[shelley.DelegateToUnregisteredPoolError](cause); ok {
		return []any{conwayDelegStakePoolNotRegistered, e.PoolKeyHash.Bytes()}, true
	}
	return nil, false
}

func conwayGovCertFailure(cause error) ([]any, bool) {
	if e, ok := errorValue[conway.DRepAlreadyRegisteredError](cause); ok {
		return []any{conwayGovCertDRepAlreadyRegistered, ledgerCredential(e.Credential)}, true
	}
	if e, ok := errorValue[conway.DRepNotRegisteredError](cause); ok {
		return []any{conwayGovCertDRepNotRegistered, ledgerCredential(e.Credential)}, true
	}
	// ConwayDRepIncorrectDeposit and ConwayDRepIncorrectRefund encode the
	// Mismatch with ToGroup: supplied, then expected, as two fields.
	if e, ok := errorValue[conway.CertificateDepositIncorrectError](cause); ok &&
		isDRepCertificate(e.CertificateType) {
		return []any{conwayGovCertDRepIncorrectDeposit, e.Supplied, e.Expected}, true
	}
	if e, ok := errorValue[conway.CertificateRefundIncorrectError](cause); ok &&
		isDRepCertificate(e.CertificateType) {
		return []any{conwayGovCertDRepIncorrectRefund, e.Supplied, e.Expected}, true
	}
	// checkAndOverwriteCommitteeMemberState (Conway/Rules/GovCert.hs) reports
	// a resigned member before membership, for a hot key authorization as
	// for a resignation.
	if e, ok := errorValue[conway.ResignedCommitteeMemberError](cause); ok {
		return []any{conwayGovCertCommitteeResigned, ledgerCredential(e.ColdCredential)}, true
	}
	if e, ok := errorValue[eras.CommitteeMemberAlreadyResignedError](cause); ok {
		return []any{conwayGovCertCommitteeResigned, ledgerCredential(e.ColdCredential)}, true
	}
	if e, ok := errorValue[conway.ResignedCommitteeMemberHotKeyError](cause); ok {
		return []any{conwayGovCertCommitteeResigned, ledgerCredential(e.ColdCredential)}, true
	}
	if e, ok := errorValue[conway.NotCommitteeMemberError](cause); ok {
		return []any{conwayGovCertCommitteeIsUnknown, ledgerCredential(e.ColdCredential)}, true
	}
	return nil, false
}

func conwayPoolFailure(cause error) ([]any, bool) {
	if e, ok := errorValue[shelley.StakePoolNotRegisteredOnKeyError](cause); ok {
		return []any{shelleyPoolNotRegisteredOnKey, e.PoolKeyHash.Bytes()}, true
	}
	if e, ok := errorValue[shelley.StakePoolRetirementWrongEpochError](cause); ok {
		// Two Mismatch values encoded as three fields: the current epoch
		// the retirement must follow, the supplied epoch, and the last
		// epoch it may name.
		return []any{
			shelleyPoolRetirementWrongEpoch,
			e.CurrentEpoch,
			e.Supplied,
			e.LimitEpoch,
		}, true
	}
	if e, ok := errorValue[shelley.StakePoolCostTooLowError](cause); ok {
		return []any{shelleyPoolCostTooLow, e.Supplied, e.Min}, true
	}
	if e, ok := errorValue[shelley.WrongNetworkPoolError](cause); ok {
		// The ledger's network precedes the reward account's.
		return []any{
			shelleyPoolWrongNetwork,
			e.Expected,
			e.Supplied,
			e.PoolKeyHash.Bytes(),
		}, true
	}
	if e, ok := errorValue[shelley.PoolMetadataHashTooBigError](cause); ok {
		return []any{
			shelleyPoolMetadataHashTooBig, e.PoolKeyHash.Bytes(), e.Supplied,
		}, true
	}
	if e, ok := errorValue[shelley.VrfKeyHashAlreadyRegisteredError](cause); ok {
		return []any{
			shelleyPoolVRFKeyHashAlreadyRegistered,
			e.PoolKeyHash.Bytes(),
			e.VrfKeyHash.Bytes(),
		}, true
	}
	return nil, false
}

func conwayGovFailure(cause error) ([]any, bool, error) {
	if e, ok := errorValue[conway.UnknownGovActionIdError](cause); ok {
		if len(e.ActionIds) == 0 {
			return nil, false, nil
		}
		ids := make([]any, 0, len(e.ActionIds))
		for _, id := range e.ActionIds {
			ids = append(ids, govActionIdItem(id))
		}
		return []any{conwayGovActionsDoNotExist, ids}, true, nil
	}
	if e, ok := errorValue[conway.StakePoolVotingRestrictionError](cause); ok {
		return []any{
			conwayGovDisallowedVoters,
			[]any{[]any{
				[]any{
					lcommon.VoterTypeStakingPoolKeyHash,
					bytes.Clone(e.VoterId[:]),
				},
				govActionIdItem(e.ActionId),
			}},
		}, true, nil
	}
	if e, ok := errorValue[conway.CCVotingRestrictionError](cause); ok {
		return []any{
			conwayGovDisallowedVoters,
			[]any{[]any{
				[]any{e.Voter.Type, bytes.Clone(e.Voter.Hash[:])},
				govActionIdItem(e.ActionId),
			}},
		}, true, nil
	}
	if e, ok := errorValue[conway.VotingOnExpiredGovActionError](cause); ok {
		return []any{
			conwayGovVotingOnExpiredGovAction,
			[]any{[]any{
				[]any{e.Voter.Type, bytes.Clone(e.Voter.Hash[:])},
				govActionIdItem(e.ActionId),
			}},
		}, true, nil
	}
	if e, ok := errorValue[conway.ProposalDepositIncorrectError](cause); ok {
		return []any{conwayGovProposalDepositIncorrect, e.Supplied, e.Expected}, true, nil
	}
	if e, ok := errorValue[conway.ConflictingCommitteeUpdateError](cause); ok {
		if len(e.Credentials) == 0 {
			return nil, false, nil
		}
		return []any{
			conwayGovConflictingCommitteeUpdate,
			ledgerSet(sortedCredentials(e.Credentials)),
		}, true, nil
	}
	if e, ok := errorValue[conway.CommitteeMemberAlreadyExpiredError](cause); ok {
		if e.Credential == nil {
			return nil, false, nil
		}
		members, err := ledgerMap([][2]any{
			{ledgerCredential(*e.Credential), e.ExpiryEpoch},
		})
		if err != nil {
			return nil, true, err
		}
		return []any{conwayGovExpirationEpochTooSmall, members}, true, nil
	}
	if e, ok := errorValue[conway.InvalidGuardrailsScriptHashError](cause); ok {
		return []any{
			conwayGovInvalidGuardrailsScriptHash,
			strictMaybeBytes(e.Actual),
			strictMaybeBytes(e.Expected),
		}, true, nil
	}
	if e, ok := errorValue[conway.UnknownVoterError](cause); ok {
		return []any{
			conwayGovVotersDoNotExist,
			[]any{[]any{e.Voter.Type, bytes.Clone(e.Voter.Hash[:])}},
		}, true, nil
	}
	if e, ok := errorValue[conway.ProposalReturnAccountDoesNotExistError](cause); ok {
		account, err := e.Address.Bytes()
		if err != nil {
			return nil, true, fmt.Errorf("local-tx-submission: encode address: %w", err)
		}
		return []any{conwayGovProposalReturnAccountMissing, account}, true, nil
	}
	if e, ok := errorValue[conway.TreasuryWithdrawalReturnAccountsDoNotExistError](cause); ok {
		if len(e.Addresses) == 0 {
			return nil, false, nil
		}
		// The node lists Map.keys of the withdrawals, in AccountAddress
		// order.
		addresses := slices.Clone(e.Addresses)
		slices.SortStableFunc(addresses, compareRewardAccount)
		accounts := make([]any, 0, len(addresses))
		for _, addr := range addresses {
			account, err := addr.Bytes()
			if err != nil {
				return nil, true, fmt.Errorf("local-tx-submission: encode address: %w", err)
			}
			accounts = append(accounts, account)
		}
		return []any{conwayGovTreasuryAccountsMissing, ledgerList(accounts)}, true, nil
	}
	if e, ok := errorValue[conway.UnelectedCommitteeVoterError](cause); ok {
		var credType uint
		switch e.Voter.Type {
		case lcommon.VoterTypeConstitutionalCommitteeHotKeyHash:
			credType = lcommon.CredentialTypeAddrKeyHash
		case lcommon.VoterTypeConstitutionalCommitteeHotScriptHash:
			credType = lcommon.CredentialTypeScriptHash
		default:
			return nil, false, nil
		}
		return []any{
			conwayGovUnelectedCommitteeVoters,
			[]any{[]any{credType, bytes.Clone(e.Voter.Hash[:])}},
		}, true, nil
	}
	return nil, false, nil
}

// conwayProposalNetworkFailures encodes a ProposalProcedureNetworkIdMismatch
// for each return account and a TreasuryWithdrawalsNetworkIdMismatch for each
// treasury withdrawal's accounts. GOV checks them proposal by proposal, the
// return account first, and cardano-node 11.2.1 sends GOV's failures in
// reverse check order.
func conwayProposalNetworkFailures(e *eras.ProposalNetworkError) (any, bool, error) {
	var failures ledgerFailures
	for _, proposal := range slices.Backward(e.Proposals) {
		if len(proposal.TreasuryAccounts) > 0 {
			sorted := slices.Clone(proposal.TreasuryAccounts)
			slices.SortStableFunc(sorted, compareRewardAccount)
			raws := make([]any, 0, len(sorted))
			for _, account := range sorted {
				raw, err := account.Bytes()
				if err != nil {
					return nil, true, fmt.Errorf("local-tx-submission: encode address: %w", err)
				}
				raws = append(raws, raw)
			}
			failures = append(failures, []any{
				conwayLedgerGovFailure,
				[]any{conwayGovTreasuryNetworkIdMismatch, ledgerSet(raws), e.Network},
			})
		}
		if proposal.ReturnAccount != nil {
			raw, err := proposal.ReturnAccount.Bytes()
			if err != nil {
				return nil, true, fmt.Errorf("local-tx-submission: encode address: %w", err)
			}
			failures = append(failures, []any{
				conwayLedgerGovFailure,
				[]any{conwayGovProposalNetworkIdMismatch, raw, e.Network},
			})
		}
	}
	if len(failures) == 0 {
		return nil, false, nil
	}
	return failures, true, nil
}

// invalidPrevGovActionIdProposal returns the proposal an InvalidPrevGovActionId
// failure names. GOV reports it at most once per proposal, when the proposal
// cannot join its purpose's tree, but the hard fork and ancestry rules each
// reject a hard fork whose predecessor does not exist.
func invalidPrevGovActionIdProposal(failure any) (cbor.RawMessage, bool) {
	ledger, ok := failure.([]any)
	if !ok || len(ledger) != 2 || ledger[0] != any(conwayLedgerGovFailure) {
		return nil, false
	}
	gov, ok := ledger[1].([]any)
	if !ok || len(gov) != 2 || gov[0] != any(conwayGovInvalidPrevGovActionId) {
		return nil, false
	}
	proposal, ok := gov[1].(cbor.RawMessage)
	return proposal, ok
}

// conwayProposalFailure encodes a failure GOV attributes to one proposal.
// MalformedProposal and ZeroTreasuryWithdrawals carry its governance action,
// InvalidPrevGovActionId the whole proposal procedure.
func conwayProposalFailure(e *eras.ProposalError) ([]any, bool) {
	if hardFork, ok := errorValue[conway.BadHardForkProtocolVersionError](e.Err); ok {
		prev := []any{}
		if e.PrevActionId != nil {
			prev = []any{[]any{
				bytes.Clone(e.PrevActionId.TransactionId[:]),
				e.PrevActionId.GovActionIdx,
			}}
		}
		// Mismatch with ToGroup: the proposed version, then the one it must
		// follow, each a ProtVer.
		return []any{
			conwayGovProposalCantFollow,
			prev,
			[]any{hardFork.Supplied.Major, hardFork.Supplied.Minor},
			[]any{hardFork.Expected.Major, hardFork.Expected.Minor},
		}, true
	}
	if _, ok := errorValue[conway.InvalidGovActionAncestorError](e.Err); ok {
		return []any{conwayGovInvalidPrevGovActionId, e.Proposal}, true
	}
	if _, ok := errorValue[conway.ZeroTreasuryWithdrawalAmountError](e.Err); ok {
		return []any{conwayGovZeroTreasuryWithdrawals, e.GovAction}, true
	}
	if _, ok := errorValue[conway.EmptyTreasuryWithdrawalsError](e.Err); ok {
		return []any{conwayGovZeroTreasuryWithdrawals, e.GovAction}, true
	}
	if _, ok := errorValue[conway.ProtocolParameterUpdateEmptyError](e.Err); ok {
		return []any{conwayGovMalformedProposal, e.GovAction}, true
	}
	if _, ok := errorValue[conway.ProtocolParameterUpdateFieldZeroError](e.Err); ok {
		return []any{conwayGovMalformedProposal, e.GovAction}, true
	}
	return nil, false
}

// ledgerCredential encodes a Credential as [0, key hash] or [1, script hash].
// govActionIdItem encodes a GovActionId as the ledger does: the
// transaction id, then the action's index.
func govActionIdItem(id lcommon.GovActionId) []any {
	return []any{bytes.Clone(id.TransactionId[:]), id.GovActionIdx}
}

func ledgerCredential(cred lcommon.Credential) []any {
	return []any{cred.CredType, cred.Credential.Bytes()}
}

// sortedCredentials orders credentials as Credential's derived Ord does:
// ScriptHashObj before KeyHashObj, then by hash bytes.
func sortedCredentials(creds []lcommon.Credential) []any {
	sorted := slices.Clone(creds)
	slices.SortFunc(sorted, func(a, b lcommon.Credential) int {
		aScript := a.CredType == lcommon.CredentialTypeScriptHash
		bScript := b.CredType == lcommon.CredentialTypeScriptHash
		if aScript != bScript {
			if aScript {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.Credential[:], b.Credential[:])
	})
	sorted = slices.CompactFunc(sorted, func(a, b lcommon.Credential) bool {
		return a.CredType == b.CredType && a.Credential == b.Credential
	})
	ret := make([]any, 0, len(sorted))
	for _, cred := range sorted {
		ret = append(ret, ledgerCredential(cred))
	}
	return ret
}

// strictMaybeBytes encodes an optional hash as StrictMaybe: an empty list
// when absent, else a one-element list.
func strictMaybeBytes(value []byte) []any {
	if value == nil {
		return []any{}
	}
	return []any{bytes.Clone(value)}
}

// ledgerMap encodes key-value pairs, already in the key type's Ord order, as
// a map whose keys need not be Go map keys.
func ledgerMap(pairs [][2]any) (cbor.RawMessage, error) {
	var raw []byte
	if len(pairs) > ledgerLengthThreshold {
		raw = []byte{0xbf}
	} else {
		raw = []byte{0xa0 | byte(len(pairs))} // #nosec G115 -- at most ledgerLengthThreshold
	}
	for _, pair := range pairs {
		for _, item := range pair {
			encoded, err := cbor.Encode(item)
			if err != nil {
				return nil, fmt.Errorf("local-tx-submission: encode map entry: %w", err)
			}
			raw = append(raw, encoded...)
		}
	}
	if len(pairs) > ledgerLengthThreshold {
		raw = append(raw, 0xff)
	}
	return cbor.RawMessage(raw), nil
}
