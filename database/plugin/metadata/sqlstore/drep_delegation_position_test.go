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

package sqlstore

import (
	"bytes"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// predefinedDelegatorOrderFromHistory lists the active accounts on a
// predefined DRep in the order the delegator page used before the position
// was stored: the newest certificate delegating each account to that DRep,
// found by ranking all of the DRep's delegations.
func predefinedDelegatorOrderFromHistory(
	t *testing.T,
	store *Store,
	drepType uint64,
	order string,
) [][]byte {
	t.Helper()
	var delegations []string
	for _, table := range []string{
		"vote_delegation",
		"stake_vote_delegation",
		"vote_registration_delegation",
		"stake_vote_registration_delegation",
	} {
		delegations = append(delegations, `
  SELECT d.credential_tag, d.staking_key, d.added_slot,
   COALESCE(t.block_index, 0) block_index,
   COALESCE(c.cert_index, 0) cert_index
  FROM `+table+` d
  LEFT JOIN certs c ON c.id = d.certificate_id
  LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
  WHERE d.drep_type = ?`)
	}
	query := `SELECT a.staking_key FROM account a
LEFT JOIN (
 SELECT credential_tag, staking_key, added_slot, block_index, cert_index,
  ROW_NUMBER() OVER (
   PARTITION BY credential_tag, staking_key
   ORDER BY added_slot DESC, block_index DESC, cert_index DESC
  ) newest
 FROM (` + strings.Join(delegations, `
  UNION ALL`) + `
 ) delegations
) latest ON latest.credential_tag = a.credential_tag
 AND latest.staking_key = a.staking_key AND latest.newest = 1
WHERE a.drep_type = ? AND a.active = TRUE
ORDER BY COALESCE(latest.added_slot, 0) ` + order + `,
 COALESCE(latest.block_index, 0) ` + order + `,
 COALESCE(latest.cert_index, 0) ` + order + `, a.added_slot ` + order + `,
 a.credential_tag ` + order + `, a.staking_key ` + order
	rows, err := store.writeDB.Query(
		query, drepType, drepType, drepType, drepType, drepType,
	)
	require.NoError(t, err)
	defer rows.Close()
	var keys [][]byte
	for rows.Next() {
		var key []byte
		require.NoError(t, rows.Scan(&key))
		keys = append(keys, key)
	}
	require.NoError(t, rows.Err())
	return keys
}

func requirePredefinedDelegatorOrderMatchesHistory(
	t *testing.T,
	store *Store,
	stage string,
) {
	t.Helper()
	for _, drepType := range []uint64{
		models.DrepTypeAlwaysAbstain,
		models.DrepTypeAlwaysNoConfidence,
	} {
		for _, order := range []string{"asc", "desc"} {
			want := predefinedDelegatorOrderFromHistory(t, store, drepType, order)
			// Pages of two exercise the offset as well as the order.
			var got [][]byte
			for offset := 0; offset <= len(want); offset += 2 {
				rows, total, err := store.GetDRepDelegatorStakes(
					0, nil, &drepType, 2, offset, order, nil,
				)
				require.NoError(t, err)
				require.Equal(t, len(want), total, stage)
				if len(rows) == 0 {
					break
				}
				for _, row := range rows {
					got = append(got, row.StakingKey)
				}
			}
			require.Equal(t, want, got,
				"%s: drep type %d %s", stage, drepType, order)
		}
	}
}

func voteDelegation(key []byte, drepType int) *common.VoteDelegationCertificate {
	return &common.VoteDelegationCertificate{
		CertType: uint(common.CertificateTypeVoteDelegation),
		StakeCredential: common.Credential{
			CredType: 0, Credential: common.NewBlake2b224(key),
		},
		Drep: common.Drep{Type: drepType},
	}
}

// The stored position orders the delegator page of a predefined DRep exactly
// as ranking the DRep's delegation history did, through delegations in one
// transaction and across transactions of one block, a move to the other
// predefined DRep and back, a repeated delegation, a deregistration, an
// account imported onto a DRep without a certificate, and a rollback.
func TestPredefinedDelegatorPositionMatchesDelegationHistory(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	keys := make([][]byte, 6)
	for i := range keys {
		keys[i] = bytes.Repeat([]byte{byte(0x70 + i)}, 28)
		account := &models.Account{
			StakingKey:  keys[i],
			AddedSlot:   10,
			CreatedSlot: 10,
			Active:      true,
		}
		// The last account is on a predefined DRep from the snapshot and has
		// no delegation certificate.
		if i == len(keys)-1 {
			account.DrepType = models.DrepTypeAlwaysNoConfidence
		}
		require.NoError(t, store.ImportAccount(account, nil))
	}
	noConfidence := common.DrepTypeNoConfidence
	abstain := common.DrepTypeAbstain
	apply := func(slot uint64, index uint32, id byte, certs ...common.Certificate) {
		t.Helper()
		tx := mockledger.NewTransactionBuilder().WithCertificates(certs...)
		tx.WithId(bytes.Repeat([]byte{id}, 32))
		tx.WithValid(true)
		point := ocommon.Point{
			Slot: slot, Hash: bytes.Repeat([]byte{byte(slot)}, 32),
		}
		require.NoError(t, store.SetTransaction(
			tx, point, index, map[int]uint64{}, false, nil, 10,
		))
	}
	// Chain order runs against staking-key order throughout, so each stage
	// fails if the page falls back to the account tie-breaks: keys[2]
	// precedes keys[1] by certificate index, keys[0] follows both by block
	// index, and keys[4] precedes keys[1] on the other DRep.
	apply(100, 0, 0x01,
		voteDelegation(keys[2], noConfidence),
		voteDelegation(keys[1], noConfidence),
	)
	apply(100, 1, 0x02, voteDelegation(keys[0], noConfidence))
	apply(200, 0, 0x03,
		voteDelegation(keys[4], abstain),
		voteDelegation(keys[3], noConfidence),
		voteDelegation(keys[1], abstain),
	)
	requirePredefinedDelegatorOrderMatchesHistory(t, store, "delegated")
	apply(300, 0, 0x04,
		voteDelegation(keys[1], noConfidence),
		voteDelegation(keys[2], noConfidence),
		&common.StakeDeregistrationCertificate{
			CertType: uint(common.CertificateTypeStakeDeregistration),
			StakeCredential: common.Credential{
				CredType: 0, Credential: common.NewBlake2b224(keys[3]),
			},
		},
	)
	requirePredefinedDelegatorOrderMatchesHistory(t, store, "redelegated")
	require.NoError(t, store.DeleteCertificatesAfterSlot(250, nil))
	require.NoError(t, store.RestoreAccountStateAtSlot(250, nil))
	requirePredefinedDelegatorOrderMatchesHistory(t, store, "rolled back")
	// The rollback restores the slot-200 state: keys[1] back on
	// always-abstain and keys[3] registered again.
	for _, test := range []struct {
		drepType uint64
		want     [][]byte
	}{
		{
			models.DrepTypeAlwaysNoConfidence,
			[][]byte{keys[5], keys[2], keys[0], keys[3]},
		},
		{models.DrepTypeAlwaysAbstain, [][]byte{keys[4], keys[1]}},
	} {
		rows, _, err := store.GetDRepDelegatorStakes(
			0, nil, &test.drepType, 10, 0, "asc", nil,
		)
		require.NoError(t, err)
		got := make([][]byte, 0, len(rows))
		for _, row := range rows {
			got = append(got, row.StakingKey)
		}
		require.Equal(t, test.want, got, "rolled back: drep type %d", test.drepType)
	}
}
