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
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestAccountRefsByDrepsRejectsBrokenIndex(t *testing.T) {
	for _, tc := range []struct {
		name    string
		primary []byte
		wantErr error
	}{
		{name: "missing account"},
		{name: "malformed account", primary: []byte{0}, wantErr: errMalformedAccount},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Open(t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			row := AccountRow{Tag: 0, Key: []byte{1}, Drep: []byte{2}, Active: true}
			index, err := accountDrepKey(row)
			require.NoError(t, err)
			require.NoError(t, s.db.Update(func(txn *badger.Txn) error {
				if err := txn.Set(index, nil); err != nil {
					return err
				}
				if tc.primary != nil {
					return txn.Set(accountKey(row.Tag, row.Key), tc.primary)
				}
				return nil
			}))
			none := func(AccountRef) error { return nil }
			err = s.AccountRefsByDreps([]AccountRef{{Tag: row.DrepType, Key: row.Drep}}, none)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.ErrorContains(t, err, "secondary key names a missing account")
			}
		})
	}
}

func TestValidateAccountValueMatchesDecodeAccount(t *testing.T) {
	row := AccountRow{
		Tag: 0, Key: []byte{1}, Pool: []byte{2}, Drep: []byte{3},
		Active: true, InactivityActivation: true, InactivityActivationEpoch: 4,
	}
	valid := encodeAccount(row)
	badLength := append([]byte(nil), valid...)
	binary.BigEndian.PutUint32(badLength[34:], 0xffffffff)
	badFlag := append([]byte(nil), valid...)
	badFlag[len(badFlag)-9] = 2
	badEpoch := append([]byte(nil), valid...)
	badEpoch[len(badEpoch)-9] = 0
	for name, value := range map[string][]byte{
		"current":          valid,
		"legacy":           valid[:len(valid)-9],
		"short":            []byte{0},
		"bad field length": badLength,
		"bad flag":         badFlag,
		"bad epoch":        badEpoch,
	} {
		t.Run(name, func(t *testing.T) {
			_, decodeErr := decodeAccount([]byte{row.Tag, 1}, value)
			validateErr := validateAccountValue(value)
			require.Equal(t, decodeErr == nil, validateErr == nil)
			if decodeErr != nil {
				require.ErrorIs(t, validateErr, errMalformedAccount)
			}
		})
	}
}
