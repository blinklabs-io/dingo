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

package badgerutxo

import (
	"encoding/binary"
	"errors"

	badger "github.com/dgraph-io/badger/v4"
)

// rollbackAccountsKept is how many counter values keep their entry. A reader
// asking about an older value gets no list and rechecks every account.
const rollbackAccountsKept = 4096

const (
	// rollbackAccountsList marks an entry that lists the credentials, each as
	// its tag, key length and key.
	rollbackAccountsList byte = 0
	// rollbackAccountsUnknown marks an entry of a rollback that undid rows
	// it could not attribute to a credential.
	rollbackAccountsUnknown byte = 1
)

func rollbackAccountsKey(seq uint64) []byte {
	return binary.BigEndian.AppendUint64(
		append([]byte(nil), rollbackAccountsPrefix...), seq,
	)
}

// AccountCredential names an account by credential tag and key.
type AccountCredential struct {
	Tag uint8
	Key []byte
}

// startRollbackAccounts writes the empty entry of the counter value the
// transaction has just set and drops the entry that falls out of the window.
func startRollbackAccounts(txn *badger.Txn, seq uint64) error {
	if err := txn.Set(
		rollbackAccountsKey(seq), []byte{rollbackAccountsList},
	); err != nil {
		return err
	}
	if seq > rollbackAccountsKept {
		return txn.Delete(rollbackAccountsKey(seq - rollbackAccountsKept))
	}
	return nil
}

// noteRolledBackAccounts adds the accounts a rollback undid to the entry of
// the counter value the transaction set. A row key that does not name an
// account credential marks the entry unknown.
func noteRolledBackAccounts(txn *badger.Txn, undone [][]byte) error {
	if len(undone) == 0 {
		return nil
	}
	seq, err := readRollbackSeq(txn)
	if err != nil {
		return err
	}
	key := rollbackAccountsKey(seq)
	item, err := txn.Get(key)
	if err != nil {
		return err
	}
	value, err := item.ValueCopy(nil)
	if err != nil {
		return err
	}
	if len(value) == 0 {
		return errors.New("badgerutxo: malformed rollback account list")
	}
	if value[0] == rollbackAccountsUnknown {
		return nil
	}
	for _, row := range undone {
		// An account row key is its tag byte, the credential tag and the
		// key.
		if len(row) < 2 || len(row)-2 > 255 {
			return txn.Set(key, []byte{rollbackAccountsUnknown})
		}
		value = append(value, row[1], byte(len(row)-2)) //nolint:gosec // at most 255, checked above
		value = append(value, row[2:]...)
	}
	return txn.Set(key, value)
}

// RolledBackAccounts returns the credentials whose account rows were undone
// by the rollbacks that moved the counter past after, and whether the list
// covers every one of those rollbacks. It is incomplete when a rollback has no
// entry or one it could not attribute, and then any account may have
// changed.
func (s *Store) RolledBackAccounts(
	after uint64,
) ([]AccountCredential, bool, error) {
	var (
		out      []AccountCredential
		complete = true
	)
	err := s.view(func(txn *badger.Txn) error {
		now, err := readRollbackSeq(txn)
		if err != nil {
			return err
		}
		if now < after || now-after > rollbackAccountsKept {
			complete = false
			return nil
		}
		for seq := after + 1; seq <= now; seq++ {
			item, err := txn.Get(rollbackAccountsKey(seq))
			if errors.Is(err, badger.ErrKeyNotFound) {
				complete = false
				return nil
			}
			if err != nil {
				return err
			}
			value, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			if len(value) == 0 || value[0] > rollbackAccountsUnknown {
				return errors.New("badgerutxo: malformed rollback account list")
			}
			if value[0] == rollbackAccountsUnknown {
				complete = false
				return nil
			}
			for rest := value[1:]; len(rest) > 0; {
				if len(rest) < 2 || len(rest) < 2+int(rest[1]) {
					return errors.New(
						"badgerutxo: malformed rollback account list",
					)
				}
				n := int(rest[1])
				out = append(out, AccountCredential{
					Tag: rest[0],
					Key: append([]byte(nil), rest[2:2+n]...),
				})
				rest = rest[2+n:]
			}
		}
		return nil
	})
	if err != nil || !complete {
		return nil, false, err
	}
	return out, true, nil
}
