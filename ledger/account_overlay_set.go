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
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
)

// accountOverlay answers accountView for many accounts of one read: the
// batches txn sees are folded once into the last staged change of each
// account, so a lookup is a map read and not a scan of every staged account
// change. It keeps accountView's semantics: a staged rollback drops the
// staged changes after its slot, and an account with no surviving staged
// change is read from the set as of the lowest staged rollback.
type accountOverlay struct {
	ceiling *uint64
	staged  map[string][]AccountChange
}

// newAccountOverlay folds the account changes and rollbacks of the batches
// txn sees, in staging order. The caller holds utxoSetApplyMu for reading
// until it has made its reads from the set, so a batch is not applied to the
// set between the fold and a read.
func (ls *LedgerState) newAccountOverlay(txn ledgerdb.Txn) accountOverlay {
	return foldAccountOverlay(ls.stagedEpochStateOps(txn))
}

// foldAccountOverlay is newAccountOverlay over staged operations the caller
// already captured under utxoSetApplyMu.
func foldAccountOverlay(all []epochStateOps) accountOverlay {
	o := accountOverlay{staged: make(map[string][]AccountChange)}
	for _, ops := range all {
		if ops.rollbackTo != nil {
			to := *ops.rollbackTo
			if o.ceiling == nil || to < *o.ceiling {
				o.ceiling = &to
			}
			for k, list := range o.staged {
				kept := list[:0]
				for _, c := range list {
					if c.Slot <= to {
						kept = append(kept, c)
					}
				}
				if len(kept) == 0 {
					delete(o.staged, k)
					continue
				}
				o.staged[k] = kept
			}
		}
		for _, c := range ops.accounts {
			k := models.NewStakeCredentialRef(
				c.Account.CredentialTag, c.Account.StakingKey,
			).MapKey()
			o.staged[k] = append(o.staged[k], c)
		}
	}
	return o
}

// get returns the account of (tag, key) as accountView does for the same
// batches.
func (o accountOverlay) get(
	r AccountReader,
	tag uint8,
	key []byte,
) (*models.Account, error) {
	k := models.NewStakeCredentialRef(tag, key).MapKey()
	if list := o.staged[k]; len(list) > 0 {
		a := list[len(list)-1].Account
		return &a, nil
	}
	if o.ceiling != nil {
		return r.AccountAt(tag, key, *o.ceiling)
	}
	return r.Account(tag, key)
}
