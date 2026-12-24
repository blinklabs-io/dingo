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
	"bytes"
	"cmp"
	"context"
	"slices"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/nodesettings"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// accountListSource returns the source answering a list read from the set,
// or false when the read stays on the metadata store: reads are not in set
// mode, or the set does not hold every account.
func (ls *LedgerState) accountListSource(
	txn ledgerdb.Txn,
) (accountSource, bool) {
	ar := ls.accountServing(txn)
	if ar == nil {
		return accountSource{}, false
	}
	return accountSource{ls: ls, ar: ar, txn: txn}, true
}

// activeRefs returns the credential of every active account.
func (src accountSource) activeRefs() ([]models.StakeCredentialRef, error) {
	refs, err := src.activeCandidates()
	if err != nil {
		return nil, err
	}
	out := make([]models.StakeCredentialRef, 0, len(refs))
	err = src.eachActiveOf(
		refs,
		func(ref models.StakeCredentialRef, _ *models.Account) error {
			out = append(out, ref)
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// activeAccountChunk is how many accounts eachActiveAccount reads under one
// hold of utxoSetApplyMu.
const activeAccountChunk = 10_000

// eachActiveAccount calls fn with every active account of txn's view and its
// credential, loading each account from the set once. fn must not take
// utxoSetApplyMu.
//
// A chunk of accounts is read under one read hold of utxoSetApplyMu, with
// the staged changes folded again for each chunk. That is the consistency
// accountView gives each account, at chunk grain, and the lock is released
// between chunks so a waiting applier does not hold back other readers for
// the whole pass.
func (src accountSource) eachActiveAccount(
	fn func(models.StakeCredentialRef, *models.Account) error,
) error {
	refs, err := src.activeCandidates()
	if err != nil {
		return err
	}
	return src.eachActiveOf(refs, fn)
}

// activeCandidates returns the credentials the set lists as active and those
// the batches txn sees may have changed. eachActiveOf confirms each.
func (src accountSource) activeCandidates() (
	[]models.StakeCredentialRef,
	error,
) {
	refs, err := src.ar.ActiveAccountRefs()
	if err != nil {
		return nil, err
	}
	return src.stagedAccountRefs(refs, refSet(refs))
}

// eachActiveOf is eachActiveAccount over refs, the credentials
// activeCandidates returned.
func (src accountSource) eachActiveOf(
	refs []models.StakeCredentialRef,
	fn func(models.StakeCredentialRef, *models.Account) error,
) error {
	for start := 0; start < len(refs); start += activeAccountChunk {
		chunk := refs[start:min(start+activeAccountChunk, len(refs))]
		if err := src.eachActiveInChunk(chunk, fn); err != nil {
			return err
		}
	}
	return nil
}

func (src accountSource) eachActiveInChunk(
	refs []models.StakeCredentialRef,
	fn func(models.StakeCredentialRef, *models.Account) error,
) error {
	src.ls.utxoSetApplyMu.RLock()
	defer src.ls.utxoSetApplyMu.RUnlock()
	overlay := src.ls.newAccountOverlay(src.txn)
	for _, ref := range refs {
		a, err := overlay.get(src.ar, ref.Tag, ref.Key)
		if err != nil {
			return err
		}
		if a == nil || !a.Active {
			continue
		}
		if err := fn(ref, a); err != nil {
			return err
		}
	}
	return nil
}

// poolDelegators returns the credentials of the active accounts delegating
// to each of pools, keyed by pool. A pool with no delegator is absent.
func (src accountSource) poolDelegators(
	pools []lcommon.PoolKeyHash,
) (map[string][]models.StakeCredentialRef, error) {
	out := make(map[string][]models.StakeCredentialRef, len(pools))
	for _, pool := range pools {
		if _, done := out[string(pool[:])]; done {
			continue
		}
		err := src.eachPoolDelegator(pool[:], func(a *models.Account) error {
			out[string(pool[:])] = append(
				out[string(pool[:])],
				models.NewStakeCredentialRef(a.CredentialTag, a.StakingKey),
			)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// drepDelegators returns the credentials of the active accounts delegating
// to the DRep of typ and drep.
func (src accountSource) drepDelegators(
	typ uint64,
	drep []byte,
) ([]models.StakeCredentialRef, error) {
	refs, err := src.ls.accountsByDrepCandidates(src.ar, src.txn, typ, drep)
	if err != nil {
		return nil, err
	}
	var out []models.StakeCredentialRef
	for _, ref := range refs {
		a, err := src.ls.accountView(src.ar, src.txn, ref.Tag, ref.Key)
		if err != nil {
			return nil, err
		}
		if a != nil && a.Active && a.DrepType == typ &&
			bytes.Equal(a.Drep, drep) {
			out = append(out, ref)
		}
	}
	return out, nil
}

// drepDelegatorsOf groups the voting delegations to dreps by DRep, from the
// accounts the set's DRep index names for each and those the batches txn
// sees staged, each confirmed against txn's view as eachActiveAccount does.
func (src accountSource) drepDelegatorsOf(
	dreps []*models.Drep,
) (map[string][]olocalstatequery.StakeCredential, error) {
	listed := make([]models.StakeCredentialRef, 0, len(dreps))
	for _, drep := range dreps {
		if drep != nil {
			listed = append(listed, models.NewStakeCredentialRef(
				drep.CredentialTag, drep.Credential,
			))
		}
	}
	refs, err := src.ar.AccountsByDreps(listed)
	if err != nil {
		return nil, err
	}
	refs, err = src.stagedAccountRefs(refs, refSet(refs))
	if err != nil {
		return nil, err
	}
	ret := make(map[string][]olocalstatequery.StakeCredential)
	err = src.eachActiveOf(
		refs,
		func(ref models.StakeCredentialRef, a *models.Account) error {
			return addDRepDelegator(ret, ref, a)
		},
	)
	if err != nil {
		return nil, err
	}
	sortDRepDelegators(ret)
	return ret, nil
}

// compareRefs orders credentials by tag, then key.
func compareRefs(a, b models.StakeCredentialRef) int {
	if c := cmp.Compare(a.Tag, b.Tag); c != 0 {
		return c
	}
	return bytes.Compare(a.Key, b.Key)
}

// compareRefsScriptFirst is the ledger's credential order, which places a
// script hash (tag 1) before a key hash (tag 0).
func compareRefsScriptFirst(a, b models.StakeCredentialRef) int {
	if c := cmp.Compare(b.Tag, a.Tag); c != 0 {
		return c
	}
	return bytes.Compare(a.Key, b.Key)
}

func (s stagingLedgerDB) GetActiveAccountCredentials(
	txn ledgerdb.Txn,
) ([]models.StakeCredentialRef, error) {
	if src, ok := s.ls.accountListSource(txn); ok {
		got, err := src.activeRefs()
		if err != nil {
			return nil, err
		}
		slices.SortFunc(got, compareRefs)
		return got, nil
	}
	return nil, s.ls.setFamilyUnserved(nodesettings.FamilyAccounts)
}

func (s stagingLedgerDB) GetActiveDelegatorCountsByPool(
	poolKeyHashes []lcommon.PoolKeyHash,
	txn ledgerdb.Txn,
) (map[string]uint64, error) {
	if src, ok := s.ls.accountListSource(txn); ok {
		delegators, err := src.poolDelegators(poolKeyHashes)
		if err != nil {
			return nil, err
		}
		out := make(map[string]uint64, len(delegators))
		for pool, refs := range delegators {
			out[pool] = uint64(len(refs))
		}
		return out, nil
	}
	return nil, s.ls.setFamilyUnserved(nodesettings.FamilyAccounts)
}

// GetActiveDelegatorCredentialsByPool returns delegators in ledger credential
// order for each pool.
func (s stagingLedgerDB) GetActiveDelegatorCredentialsByPool(
	poolKeyHashes []lcommon.PoolKeyHash,
	txn ledgerdb.Txn,
) (map[string][]models.StakeCredentialRef, error) {
	if src, ok := s.ls.accountListSource(txn); ok {
		out, err := src.poolDelegators(poolKeyHashes)
		if err != nil {
			return nil, err
		}
		for _, refs := range out {
			slices.SortFunc(refs, compareRefsScriptFirst)
		}
		return out, nil
	}
	return nil, s.ls.setFamilyUnserved(nodesettings.FamilyAccounts)
}

// GetDRepDelegators returns delegators for a credential tracked by the set.
// An empty credential cannot be answered from set state.
func (s stagingLedgerDB) GetDRepDelegators(
	ctx context.Context,
	credentialTag uint8,
	drepCredential []byte,
	txn ledgerdb.Txn,
) ([]models.StakeCredentialRef, error) {
	if len(drepCredential) == 0 {
		return nil, s.ls.setFamilyUnserved(nodesettings.FamilyAccounts)
	}
	src, ok := s.ls.accountListSource(txn)
	if !ok {
		return nil, s.ls.setFamilyUnserved(nodesettings.FamilyAccounts)
	}
	got, err := src.drepDelegators(uint64(credentialTag), drepCredential)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(got, compareRefs)
	return got, nil
}
