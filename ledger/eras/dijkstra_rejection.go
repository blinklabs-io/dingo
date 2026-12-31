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
	"errors"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// SubTransactionLevelFailureError is a Dijkstra rule failure in a
// transaction that carries sub-transactions. The rule does not say which
// level failed, and cardano-ledger reports a sub-transaction's failure inside
// its SUBLEDGERS failure, so the failure cannot be encoded as the ledger
// reports it.
type SubTransactionLevelFailureError struct {
	Err error
}

func (e *SubTransactionLevelFailureError) Error() string { return e.Err.Error() }
func (e *SubTransactionLevelFailureError) Unwrap() error { return e.Err }

// DijkstraAccountEntry is one transaction body entry an ENTITIES account
// failure reports: the serialized reward account it is keyed by, and its
// direct deposit, or its balance interval and the account's balance.
type DijkstraAccountEntry struct {
	Account  []byte
	Coin     uint64
	Interval *gdijkstra.DijkstraAccountBalanceInterval
}

// DijkstraAccountsFailureError is a direct deposit or account balance
// interval failure carrying, for each account the rule names, the body entry
// cardano-ledger reports with it, in the body's map order. Err is the rule's
// own failure, which names only the accounts' credentials.
type DijkstraAccountsFailureError struct {
	Accounts []DijkstraAccountEntry
	Err      error
}

func (e *DijkstraAccountsFailureError) Error() string { return e.Err.Error() }
func (e *DijkstraAccountsFailureError) Unwrap() error { return e.Err }

// dijkstraRuleFailureDetail attaches the data cardano-ledger reports for a
// Dijkstra rule failure whose gouroboros error does not carry it. It returns
// err unchanged when the data cannot be derived.
func dijkstraRuleFailureDetail(err error, tx lcommon.Transaction) error {
	dijkstraTx, ok := tx.(*gdijkstra.DijkstraTransaction)
	if err == nil || !ok || dijkstraTx == nil {
		return err
	}
	if len(dijkstraTx.Body.TxSubTransactions.Items()) > 0 {
		return &SubTransactionLevelFailureError{Err: err}
	}
	body := &dijkstraTx.Body
	if e, ok := errors.AsType[gdijkstra.DirectDepositAccountsMissingError](err); ok {
		entries := make([]DijkstraAccountEntry, 0, len(e.Credentials))
		for account, coin := range body.TxDirectDeposits {
			if credentialIn(account, e.Credentials) {
				entries = append(entries, DijkstraAccountEntry{
					Account: account.Bytes(),
					Coin:    coin,
				})
			}
		}
		return accountsFailureDetail(err, entries, len(e.Credentials))
	}
	if e, ok := errors.AsType[gdijkstra.MissingAccountsInBalanceIntervalsError](err); ok {
		intervals := body.TxBalanceIntervals
		if e.Starting {
			intervals = body.TxStartingBalanceIntervals
		}
		entries := make([]DijkstraAccountEntry, 0, len(e.Credentials))
		for account, interval := range intervals {
			if interval != nil && credentialIn(account, e.Credentials) {
				entries = append(entries, DijkstraAccountEntry{
					Account:  account.Bytes(),
					Interval: interval,
				})
			}
		}
		return accountsFailureDetail(err, entries, len(e.Credentials))
	}
	if e, ok := errors.AsType[gdijkstra.BalancesOutsideAccountBalanceIntervalsError](err); ok {
		intervals := body.TxBalanceIntervals
		if e.Starting {
			intervals = body.TxStartingBalanceIntervals
		}
		entries := make([]DijkstraAccountEntry, 0, len(e.Mismatches))
		for _, mismatch := range e.Mismatches {
			for account := range intervals {
				if credentialIn(account, []lcommon.Credential{mismatch.Credential}) {
					interval := mismatch.Interval
					entries = append(entries, DijkstraAccountEntry{
						Account:  account.Bytes(),
						Coin:     mismatch.Balance,
						Interval: &interval,
					})
				}
			}
		}
		return accountsFailureDetail(err, entries, len(e.Mismatches))
	}
	return err
}

// accountsFailureDetail attaches entries only when each account the rule
// named matched exactly one body entry.
func accountsFailureDetail(
	err error,
	entries []DijkstraAccountEntry,
	named int,
) error {
	if named == 0 || len(entries) != named {
		return err
	}
	return &DijkstraAccountsFailureError{Accounts: entries, Err: err}
}

// credentialIn reports whether the reward account names one of credentials.
func credentialIn(account cbor.ByteString, credentials []lcommon.Credential) bool {
	raw := account.Bytes()
	// A reward account is a header byte of address type 14 (key) or 15
	// (script) and network id, then a 28-byte credential hash.
	if len(raw) != 1+lcommon.AddressHashSize || raw[0]>>5 != 0b111 {
		return false
	}
	credType := uint(lcommon.CredentialTypeAddrKeyHash)
	if raw[0]&0x10 != 0 {
		credType = lcommon.CredentialTypeScriptHash
	}
	hash := lcommon.NewBlake2b224(raw[1:])
	for _, credential := range credentials {
		if credential.CredType == credType && credential.Credential == hash {
			return true
		}
	}
	return false
}
