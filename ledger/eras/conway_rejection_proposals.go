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
	"sort"
	"strings"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
)

// ProposalNetworkError is a Conway proposal network failure carrying every
// account address the ledger rejects for naming another network, in proposal
// order: GOV checks each proposal's return account, then its treasury
// withdrawal accounts, before moving to the next proposal. Network is the
// ledger's network. Err is the rule's own failure.
type ProposalNetworkError struct {
	Network   uint
	Proposals []ProposalNetworkAccounts
	Err       error
}

// ProposalNetworkAccounts are one proposal's accounts on another network:
// its return account, or nil when that is on the ledger's network, and the
// offending withdrawal accounts of a treasury withdrawal.
type ProposalNetworkAccounts struct {
	ReturnAccount    *lcommon.Address
	TreasuryAccounts []lcommon.Address
	// index is the proposal's position in the transaction.
	index int
}

func (e *ProposalNetworkError) Error() string { return e.Err.Error() }
func (e *ProposalNetworkError) Unwrap() error { return e.Err }

// ProposalError is a Conway governance failure carrying the proposal
// procedure it is about, as the transaction body encodes it. GovAction is
// that proposal's governance action, and PrevActionId the predecessor a hard
// fork initiation names, or nil. Err is the rule's own failure.
type ProposalError struct {
	Proposal     cbor.RawMessage
	GovAction    cbor.RawMessage
	PrevActionId *lcommon.GovActionId
	Err          error
}

func (e *ProposalError) Error() string { return e.Err.Error() }
func (e *ProposalError) Unwrap() error { return e.Err }

// proposalNetworkDetail recomputes, as the GOV rule does per proposal,
// every return and treasury withdrawal account on another network, where
// the rule reports them together.
func proposalNetworkDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) error {
	if ls == nil {
		return err
	}
	network := ls.NetworkId()
	detail := &ProposalNetworkError{Network: network, Err: err}
	for index, proposal := range tx.ProposalProcedures() {
		if proposal == nil {
			return err
		}
		accounts := ProposalNetworkAccounts{index: index}
		if account := proposal.RewardAccount(); account.NetworkId() != network {
			accounts.ReturnAccount = &account
		}
		if withdrawal, ok := proposal.GovAction().(*lcommon.TreasuryWithdrawalGovAction); ok &&
			withdrawal != nil {
			for account := range withdrawal.Withdrawals {
				if account == nil {
					return err
				}
				if account.NetworkId() != network {
					accounts.TreasuryAccounts = append(accounts.TreasuryAccounts, *account)
				}
			}
		}
		if accounts.ReturnAccount != nil || len(accounts.TreasuryAccounts) > 0 {
			detail.Proposals = append(detail.Proposals, accounts)
		}
	}
	if len(detail.Proposals) == 0 {
		return err
	}
	return detail
}

// isProposalFailure reports a failure the GOV rule attributes to one
// proposal: a malformed parameter update, a treasury withdrawal of nothing,
// an invalid predecessor or a hard fork that cannot follow. An ancestor
// failure from a governance-state lookup is not one.
func isProposalFailure(err error) bool {
	if e, ok := errors.AsType[conway.InvalidGovActionAncestorError](err); ok {
		return !strings.HasPrefix(e.Reason, "lookup failed") &&
			!strings.HasPrefix(e.Reason, "no ledger state")
	}
	if _, ok := errors.AsType[conway.ProtocolParameterUpdateEmptyError](err); ok {
		return true
	}
	if _, ok := errors.AsType[conway.ProtocolParameterUpdateFieldZeroError](err); ok {
		return true
	}
	if _, ok := errors.AsType[conway.ZeroTreasuryWithdrawalAmountError](err); ok {
		return true
	}
	if _, ok := errors.AsType[conway.EmptyTreasuryWithdrawalsError](err); ok {
		return true
	}
	_, ok := errors.AsType[conway.BadHardForkProtocolVersionError](err)
	return ok
}

// proposalPrefixTx is a transaction whose proposal procedures are cut to a
// prefix of its own.
type proposalPrefixTx struct {
	lcommon.Transaction
	proposals []lcommon.ProposalProcedure
}

func (t proposalPrefixTx) ProposalProcedures() []lcommon.ProposalProcedure {
	return t.proposals
}

// proposalDetailAt attaches the proposal at index, as the transaction body
// encodes it, to a failure about it.
func proposalDetailAt(err error, tx lcommon.Transaction, index int) error {
	proposals := tx.ProposalProcedures()
	encoded := txBodyProposalProcedures(tx)
	if len(encoded) != len(proposals) || index < 0 || index >= len(proposals) {
		return err
	}
	var fields []cbor.RawMessage
	if _, decodeErr := cbor.Decode(encoded[index], &fields); decodeErr != nil ||
		len(fields) != 4 {
		return err
	}
	detail := &ProposalError{
		Proposal:  encoded[index],
		GovAction: fields[2],
		Err:       err,
	}
	if hardFork, ok := proposals[index].GovAction().(*lcommon.HardForkInitiationGovAction); ok &&
		hardFork != nil {
		detail.PrevActionId = hardFork.ActionId
	}
	return detail
}

// offendingProposal returns the index of the proposal a rule failure is
// about. The rule stops at the first offending proposal and does not name
// it, so the rule is rerun on growing prefixes of the proposals: the first
// prefix that fails the same way ends with it. Prefixes keep each proposal's
// view of the earlier ones, which the ancestor and hard fork checks depend
// on.
func offendingProposal(
	err error,
	rule lcommon.UtxoValidationRuleFunc,
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) (int, bool) {
	proposals := tx.ProposalProcedures()
	return firstFailingPrefix(err, len(proposals), func(n int) error {
		return rule(
			proposalPrefixTx{Transaction: tx, proposals: proposals[:n]},
			slot, ls, pp,
		)
	})
}

// certificatePrefixTx is a transaction whose certificates are cut to a
// prefix of its own.
type certificatePrefixTx struct {
	lcommon.Transaction
	certificates []lcommon.Certificate
}

func (t certificatePrefixTx) Certificates() []lcommon.Certificate {
	return t.certificates
}

// offendingCertificate returns the index of the certificate a rule failure
// is about, the way offendingProposal finds a proposal. Prefixes keep the
// registrations and deregistrations of the earlier certificates.
func offendingCertificate(
	err error,
	rule lcommon.UtxoValidationRuleFunc,
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) (int, bool) {
	certificates := tx.Certificates()
	return firstFailingPrefix(err, len(certificates), func(n int) error {
		return rule(
			certificatePrefixTx{Transaction: tx, certificates: certificates[:n]},
			slot, ls, pp,
		)
	})
}

// firstFailingPrefix returns the index of the last item of the shortest
// prefix of count items that fails with err. A rule stops at the first item
// it rejects, so every prefix that reaches that item fails with err and no
// shorter one does, and a binary search finds it. Scanning prefixes in turn
// would rerun the rule, and its ledger reads, once per item, for a
// transaction anyone can submit with hundreds of certificates.
func firstFailingPrefix(err error, count int, run func(n int) error) (int, bool) {
	if err == nil {
		return 0, false
	}
	index := sort.Search(count, func(index int) bool {
		prefixErr := run(index + 1)
		return prefixErr != nil && prefixErr.Error() == err.Error()
	})
	if index == count {
		return 0, false
	}
	return index, true
}

// txBodyProposalProcedures returns the transaction body's proposal
// procedures as encoded, or nil when the transaction has no CBOR.
func txBodyProposalProcedures(tx lcommon.Transaction) []cbor.RawMessage {
	var txFields []cbor.RawMessage
	if _, err := cbor.Decode(tx.Cbor(), &txFields); err != nil || len(txFields) == 0 {
		return nil
	}
	var body map[uint64]cbor.RawMessage
	if _, err := cbor.Decode(txFields[0], &body); err != nil {
		return nil
	}
	raw, ok := body[20]
	if !ok {
		return nil
	}
	// The set may carry tag 258.
	raw = bytes.TrimPrefix(raw, []byte{0xd9, 0x01, 0x02})
	var proposals []cbor.RawMessage
	if _, err := cbor.Decode(raw, &proposals); err != nil {
		return nil
	}
	return proposals
}
