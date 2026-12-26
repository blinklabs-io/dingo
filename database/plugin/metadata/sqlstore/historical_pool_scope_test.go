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
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func poolScopeRows(t *testing.T, s *Store, q string, args []any) []string {
	t.Helper()
	r, e := s.writeDB.Query(q, args...)
	require.NoError(t, e)
	defer r.Close()
	var a []string
	for r.Next() {
		var p, k []byte
		var tag int
		var v any
		require.NoError(t, r.Scan(&p, &tag, &k, &v))
		a = append(a, fmt.Sprintf("%x/%d/%x/%v", p, tag, k, v))
	}
	require.NoError(t, r.Err())
	return a
}
func poolScopePlan(t *testing.T, s *Store, q string, args []any) []string {
	t.Helper()
	r, e := s.writeDB.Query("EXPLAIN QUERY PLAN "+q, args...)
	require.NoError(t, e)
	defer r.Close()
	var a []string
	for r.Next() {
		var id, parent, unused int
		var d string
		require.NoError(t, r.Scan(&id, &parent, &unused, &d))
		a = append(a, d)
	}
	require.NoError(t, r.Err())
	return a
}
func TestHistoricalPoolStakeScopeMatchesUnscoped(t *testing.T) {
	t.Parallel()
	s, rec := newRecordingSQLiteStore(t)
	depositHeldEpochs(t, s, 5)
	wanted := depositHeldPoolKey(0x71)
	other := depositHeldPoolKey(0x72)
	stalePool := depositHeldPoolKey(0x73)
	for i, p := range []lcommon.PoolKeyHash{wanted, other, stalePool} {
		writeDepositHeldCert(
			t,
			s,
			100,
			uint32(i),
			depositHeldRegistration(p),
			0,
		)
	}
	delegate := func(slot uint64, key lcommon.Credential, pool lcommon.PoolKeyHash) {
		writeDepositHeldCert(
			t,
			s,
			slot,
			0,
			&lcommon.StakeDelegationCertificate{
				CertType:        uint(lcommon.CertificateTypeStakeDelegation),
				StakeCredential: &key,
				PoolKeyHash:     pool,
			},
			0,
		)
	}
	register := func(slot uint64, key lcommon.Credential) {
		writeDepositHeldCert(
			t,
			s,
			slot,
			0,
			&lcommon.StakeRegistrationCertificate{
				CertType:        uint(lcommon.CertificateTypeStakeRegistration),
				StakeCredential: key,
			},
			0,
		)
	}
	a, b, c, d, e := stakeCredential(
		0x81,
	), stakeCredential(
		0x82,
	), stakeCredential(
		0x83,
	), stakeCredential(
		0x84,
	), stakeCredential(
		0x85,
	)
	for i, key := range []lcommon.Credential{a, b, c, d, e} {
		register(uint64(110+i), key)
	}
	delegate(120, a, wanted)
	delegate(200, a, other) // Old match must not resurrect.
	delegate(121, b, other)
	delegate(201, b, wanted)
	delegate(122, c, wanted)
	writeDepositHeldCert(
		t,
		s,
		202,
		0,
		&lcommon.StakeDeregistrationCertificate{
			CertType:        uint(lcommon.CertificateTypeStakeDeregistration),
			StakeCredential: c,
		},
		0,
	)
	delegate(123, d, wanted)
	writeDepositHeldCert(
		t,
		s,
		203,
		0,
		&lcommon.StakeDeregistrationCertificate{
			CertType:        uint(lcommon.CertificateTypeStakeDeregistration),
			StakeCredential: d,
		},
		0,
	)
	register(204, d) // Re-registering alone does not restore the old pool.
	delegate(124, e, stalePool)
	writeDepositHeldCert(t, s, 210, 0, depositHeldRetirement(stalePool, 1), 0)
	writeDepositHeldCert(t, s, 1500, 0, depositHeldRegistration(stalePool), 0)
	imported := bytes.Repeat([]byte{0x86}, 28)
	require.NoError(
		t,
		s.ImportAccount(
			&models.Account{
				StakingKey:  imported,
				Pool:        wanted.Bytes(),
				Active:      true,
				CreatedSlot: 0,
				AddedSlot:   10,
			},
			nil,
		),
	)
	zero := bytes.Repeat([]byte{0x87}, 28)
	require.NoError(
		t,
		s.ImportAccount(
			&models.Account{
				StakingKey:  zero,
				Pool:        wanted.Bytes(),
				Active:      true,
				CreatedSlot: 0,
				AddedSlot:   10,
			},
			nil,
		),
	)
	require.NoError(
		t,
		s.ImportAccount(
			&models.Account{
				StakingKey:    zero,
				CredentialTag: 1,
				Pool:          wanted.Bytes(),
				Active:        true,
				CreatedSlot:   0,
				AddedSlot:     10,
			},
			nil,
		),
	)
	tied := stakeCredential(0x88)
	register(115, tied)
	writeDepositHeldCert(
		t,
		s,
		250,
		0,
		&lcommon.StakeDelegationCertificate{
			CertType:        uint(lcommon.CertificateTypeStakeDelegation),
			StakeCredential: &tied,
			PoolKeyHash:     wanted,
		},
		0,
	)
	writeDepositHeldCert(
		t,
		s,
		250,
		1,
		&lcommon.StakeDelegationCertificate{
			CertType:        uint(lcommon.CertificateTypeStakeDelegation),
			StakeCredential: &tied,
			PoolKeyHash:     other,
		},
		0,
	)

	// Immutable baseline must remain eligible after a future live-row change.
	_, err := s.writeDB.Exec(
		"UPDATE account SET pool=?,added_slot=4000 WHERE staking_key=?",
		other.Bytes(),
		imported,
	)
	require.NoError(t, err)
	for i, key := range [][]byte{a.Credential.Bytes(), b.Credential.Bytes(), c.Credential.Bytes(), d.Credential.Bytes(), imported} {
		require.NoError(
			t,
			s.ImportUtxos(
				[]models.Utxo{
					{
						TxId:       bytes.Repeat([]byte{byte(0x91 + i)}, 32),
						OutputIdx:  0,
						AddedSlot:  130,
						StakingKey: key,
						Amount:     types.Uint64(uint64(i+1) * 100),
					},
				},
				nil,
			),
		)
	}
	// A live account row naming the pool, with neither certificate history nor
	// an import baseline, is reachable only through the live account source.
	liveOnly := bytes.Repeat([]byte{0x8a}, 28)
	require.NoError(
		t,
		s.ImportAccount(
			&models.Account{
				StakingKey:  liveOnly,
				Pool:        wanted.Bytes(),
				Active:      true,
				CreatedSlot: 0,
				AddedSlot:   10,
			},
			nil,
		),
	)
	_, err = s.writeDB.Exec(
		"DELETE FROM account_import_baseline WHERE staking_key=?",
		liveOnly,
	)
	require.NoError(t, err)
	require.NoError(
		t,
		s.ImportUtxos(
			[]models.Utxo{{
				TxId:       bytes.Repeat([]byte{0x9b}, 32),
				OutputIdx:  0,
				AddedSlot:  130,
				StakingKey: liveOnly,
				Amount:     types.Uint64(55),
			}},
			nil,
		),
	)
	// The pool at index 400 is the only member of the second request chunk.
	secondChunkHash := make([]byte, 28)
	binary.BigEndian.PutUint64(secondChunkHash[20:], 400)
	secondChunkPool := lcommon.PoolKeyHash(lcommon.NewBlake2b224(secondChunkHash))
	writeDepositHeldCert(t, s, 100, 3, depositHeldRegistration(secondChunkPool), 0)
	secondChunkCred := stakeCredential(0x89)
	register(116, secondChunkCred)
	delegate(125, secondChunkCred, secondChunkPool)
	require.NoError(
		t,
		s.ImportUtxos(
			[]models.Utxo{{
				TxId:       bytes.Repeat([]byte{0x9a}, 32),
				OutputIdx:  0,
				AddedSlot:  130,
				StakingKey: secondChunkCred.Credential.Bytes(),
				Amount:     types.Uint64(1234),
			}},
			nil,
		),
	)
	for _, era := range []uint{5, 6} {
		for _, count := range []int{2, 400, 401} {
			pools := [][]byte{wanted.Bytes(), stalePool.Bytes()}
			for i := 2; i < count; i++ {
				h := make([]byte, 28)
				binary.BigEndian.PutUint64(h[20:], uint64(i))
				pools = append(pools, h)
			}
			wantChunks := (len(pools) + 399) / 400
			mark := len(rec.executions())
			stakes, counts, err := s.GetEpochBoundaryStakeByPools(
				pools,
				2999,
				3000,
				&era,
				0,
				0,
				nil,
			)
			require.NoError(t, err)
			require.Equal(t, uint64(755), stakes[string(wanted.Bytes())])
			if count > 400 {
				require.Equal(t, uint64(1234), stakes[string(secondChunkHash)])
				require.Equal(t, uint64(1), counts[string(secondChunkHash)])
			}
			var chunkExecs []recordedExecution
			for _, x := range rec.executions()[mark:] {
				if strings.Contains(x.query, "FROM active_delegator_stake") {
					chunkExecs = append(chunkExecs, x)
				}
			}
			require.Len(t, chunkExecs, wantChunks)
			require.Equal(
				t,
				uint64(5),
				counts[string(wanted.Bytes())],
				"both zero-stake credential tags count",
			)
			require.Zero(t, counts[string(stalePool.Bytes())])
			inputs, err := s.GetEpochBoundaryRewardStakeInputsForPools(
				pools,
				2999,
				3000,
				&era,
				0,
				0,
				nil,
			)
			require.NoError(t, err)
			var rewardTotal uint64
			for _, input := range inputs {
				require.Positive(t, input.Stake)
				rewardTotal += uint64(input.Stake)
			}
			wantReward := uint64(755)
			if count > 400 {
				wantReward += 1234
			}
			require.Equal(t, wantReward, rewardTotal)
			for ci, actual := range chunkExecs {
				require.Contains(t, actual.query, "WITH requested_pools")
				q, args := actual.query, actual.args
				chunk := pools[ci*400 : min(len(pools), (ci+1)*400)]
				legacy, legacyArgs, err := s.historicalStakeCTE(
					t.Context(),
					s.writeDB,
					2999,
					3000,
					&era,
					0,
					0,
					"active_delegation.pool_key_hash IN ("+bindPlaceholders(
						len(chunk),
					)+")",
					byteSliceArgs(chunk),
				)
				require.NoError(t, err)
				old := recordedExecution{
					query: legacy + "\nSELECT pool_key_hash,credential_tag,staking_key,utxo_amount FROM active_delegator_stake",
					args:  legacyArgs,
				}
				rows := poolScopeRows(t, s, q, args)
				require.ElementsMatch(
					t,
					poolScopeRows(t, s, old.query, old.args),
					rows,
					"era%d count%d chunk%d",
					era,
					count,
					ci,
				)
				if ci == 1 {
					require.NotEmpty(t, rows, "second chunk must return data")
				}
				require.LessOrEqual(
					t,
					len(args),
					len(old.args),
					"bind count must not grow",
				)
				oldPlan, newPlan := poolScopePlan(
					t,
					s,
					old.query,
					old.args,
				), poolScopePlan(
					t,
					s,
					q,
					args,
				)
				require.Equal(
					t,
					11,
					strings.Count(strings.Join(oldPlan, "\n"), "SCAN event"),
				)
				require.NotContains(t, strings.Join(newPlan, "\n"), "SCAN event")
				require.Contains(
					t,
					strings.Join(newPlan, "\n"),
					"SEARCH utxo USING INDEX idx_utxo_staking_amount (credential_tag=? AND staking_key_id=?)",
				)
				require.Contains(
					t,
					strings.Join(newPlan, "\n"),
					"SCAN candidate USING INDEX sqlite_autoindex_account_import_baseline_1",
				)

			}
		}
	}
}
