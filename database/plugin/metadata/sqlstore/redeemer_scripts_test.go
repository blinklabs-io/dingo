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
	"context"
	"encoding/binary"
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gscript "github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

func testRewardAddress(
	t testing.TB,
	addrType uint8,
	seed uint32,
) *lcommon.Address {
	t.Helper()
	hash := make([]byte, lcommon.AddressHashSize)
	binary.BigEndian.PutUint32(hash, seed)
	addr, err := lcommon.NewAddressFromParts(
		addrType, lcommon.AddressNetworkTestnet, nil, hash,
	)
	require.NoError(t, err)
	return &addr
}

func redeemersAt(
	tag lcommon.RedeemerTag,
	count uint32,
	into map[lcommon.RedeemerKey]lcommon.RedeemerValue,
) {
	for i := range count {
		into[lcommon.RedeemerKey{Tag: tag, Index: i}] = redeemerValue(1)
	}
}

// orderedPurposeTx carries several members of every set a redeemer can index,
// each listed so that its ledger order matters, plus one index past each set.
func orderedPurposeTx(t *testing.T) *conway.ConwayTransaction {
	t.Helper()
	withdrawals := map[*lcommon.Address]uint64{
		testRewardAddress(t, lcommon.AddressTypeNoneKey, 1):    1,
		testRewardAddress(t, lcommon.AddressTypeNoneScript, 9): 2,
		testRewardAddress(t, lcommon.AddressTypeNoneKey, 4):    3,
		testRewardAddress(t, lcommon.AddressTypeNoneScript, 3): 4,
		// A zero hash leaves its redeemer unattributed, as does a nil key.
		testRewardAddress(t, lcommon.AddressTypeNoneScript, 0): 5,
		nil: 6,
	}
	policies := map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeMint{}
	for _, seed := range []byte{0x30, 0x10, 0x20, 0x05} {
		policies[lcommon.NewBlake2b224(bytes.Repeat([]byte{seed}, 28))] = map[cbor.ByteString]lcommon.MultiAssetTypeMint{
			cbor.NewByteString([]byte("t")): big.NewInt(1),
		}
	}
	mint := lcommon.NewMultiAsset[lcommon.MultiAssetTypeMint](policies)
	votes := lcommon.VotingProcedures{}
	for _, voter := range []struct {
		voterType uint8
		seed      byte
	}{
		{lcommon.VoterTypeStakingPoolKeyHash, 0x01},
		{lcommon.VoterTypeDRepKeyHash, 0x02},
		{lcommon.VoterTypeDRepScriptHash, 0x09},
		{lcommon.VoterTypeDRepScriptHash, 0x03},
		{lcommon.VoterTypeConstitutionalCommitteeHotKeyHash, 0x04},
		{lcommon.VoterTypeConstitutionalCommitteeHotScriptHash, 0x08},
	} {
		v := &lcommon.Voter{Type: voter.voterType}
		copy(v.Hash[:], bytes.Repeat([]byte{voter.seed}, 28))
		votes[v] = nil
	}
	redeemers := map[lcommon.RedeemerKey]lcommon.RedeemerValue{}
	redeemersAt(lcommon.RedeemerTagReward, 7, redeemers)
	redeemersAt(lcommon.RedeemerTagMint, 5, redeemers)
	redeemersAt(lcommon.RedeemerTagVoting, 7, redeemers)
	redeemersAt(lcommon.RedeemerTagCert, 2, redeemers)
	redeemersAt(lcommon.RedeemerTagProposing, 2, redeemers)
	return &conway.ConwayTransaction{
		Body: conway.ConwayTransactionBody{
			TxWithdrawals:      withdrawals,
			TxMint:             &mint,
			TxVotingProcedures: votes,
			TxCertificates: []lcommon.CertificateWrapper{{
				Certificate: &lcommon.StakeDeregistrationCertificate{
					StakeCredential: lcommon.Credential{
						CredType: lcommon.CredentialTypeScriptHash,
						Credential: lcommon.NewBlake2b224(
							bytes.Repeat([]byte{0x61}, 28),
						),
					},
				},
			}},
			TxProposalProcedures: []conway.ConwayProposalProcedure{{
				PPRewardAccount: *testRewardAddress(t, lcommon.AddressTypeNoneKey, 2),
				PPGovAction: conway.ConwayGovAction{
					Action: &lcommon.TreasuryWithdrawalGovAction{
						PolicyHash: bytes.Repeat([]byte{0x62}, 28),
					},
				},
			}},
		},
		WitnessSet: conway.ConwayTransactionWitnessSet{
			WsRedeemers: conway.ConwayRedeemers{Redeemers: redeemers},
		},
		TxIsValid: true,
	}
}

// Every redeemer resolves to the script BuildScriptPurpose names for it, and
// one it cannot build a purpose or hash for has no entry.
func TestRedeemerScriptHashesMatchesScriptPurposes(t *testing.T) {
	t.Parallel()
	tx := orderedPurposeTx(t)

	want := map[lcommon.RedeemerKey]lcommon.ScriptHash{}
	for key := range tx.Witnesses().Redeemers().Iter() {
		purpose, err := gscript.BuildScriptPurpose(
			key, nil, nil, *tx.AssetMint(), tx.Certificates(),
			tx.Withdrawals(), tx.VotingProcedures(),
			tx.ProposalProcedures(), nil, 0,
		)
		if err != nil {
			continue
		}
		if hash := purpose.ScriptHash(); hash != (lcommon.ScriptHash{}) {
			want[key] = hash
		}
	}
	// Four of six withdrawals, four policies, six voters, one certificate and
	// one proposal: the comparison is not between two empty maps.
	require.Len(t, want, 16)

	// No redeemer here is a spend, so neither the store nor a queryer is read.
	got, err := (&Store{}).redeemerScriptHashes(context.Background(), nil, tx)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// A nil voter sorts first and leaves its redeemer unattributed rather than
// failing the transaction; the voter after it still resolves.
func TestRedeemerScriptHashesSkipsNilVoter(t *testing.T) {
	t.Parallel()
	voter := &lcommon.Voter{Type: lcommon.VoterTypeDRepScriptHash}
	copy(voter.Hash[:], bytes.Repeat([]byte{0x07}, 28))
	redeemers := map[lcommon.RedeemerKey]lcommon.RedeemerValue{}
	redeemersAt(lcommon.RedeemerTagVoting, 2, redeemers)
	tx := &conway.ConwayTransaction{
		Body: conway.ConwayTransactionBody{
			TxVotingProcedures: lcommon.VotingProcedures{nil: nil, voter: nil},
		},
		WitnessSet: conway.ConwayTransactionWitnessSet{
			WsRedeemers: conway.ConwayRedeemers{Redeemers: redeemers},
		},
	}

	got, err := (&Store{}).redeemerScriptHashes(context.Background(), nil, tx)
	require.NoError(t, err)
	require.Equal(t, map[lcommon.RedeemerKey]lcommon.ScriptHash{
		{Tag: lcommon.RedeemerTagVoting, Index: 1}: lcommon.ScriptHash(
			voter.Hash,
		),
	}, got)
}

// countingTx counts the reads of the sets a redeemer index is resolved
// against, each of which is copied or sorted by its consumer.
type countingTx struct {
	lcommon.Transaction
	withdrawals, mints, votes int
}

func (t *countingTx) Withdrawals() map[*lcommon.Address]*big.Int {
	t.withdrawals++
	return t.Transaction.Withdrawals()
}

func (t *countingTx) AssetMint() *lcommon.MultiAsset[lcommon.MultiAssetTypeMint] {
	t.mints++
	return t.Transaction.AssetMint()
}

func (t *countingTx) VotingProcedures() lcommon.VotingProcedures {
	t.votes++
	return t.Transaction.VotingProcedures()
}

func TestRedeemerScriptHashesOrdersEachSetOnce(t *testing.T) {
	t.Parallel()
	withRedeemers := func(
		redeemers map[lcommon.RedeemerKey]lcommon.RedeemerValue,
	) lcommon.Transaction {
		tx := orderedPurposeTx(t)
		tx.WitnessSet.WsRedeemers.Redeemers = redeemers
		return tx
	}
	// A transaction with an empty set still reads it only once.
	noWithdrawals := map[lcommon.RedeemerKey]lcommon.RedeemerValue{}
	redeemersAt(lcommon.RedeemerTagReward, 3, noWithdrawals)
	certsOnly := map[lcommon.RedeemerKey]lcommon.RedeemerValue{}
	redeemersAt(lcommon.RedeemerTagCert, 2, certsOnly)
	redeemersAt(lcommon.RedeemerTagProposing, 2, certsOnly)
	empty := orderedPurposeTx(t)
	empty.Body.TxWithdrawals = nil
	empty.WitnessSet.WsRedeemers.Redeemers = noWithdrawals

	for name, tc := range map[string]struct {
		tx                        lcommon.Transaction
		withdrawals, mints, votes int
	}{
		"every purpose":       {orderedPurposeTx(t), 1, 1, 1},
		"no withdrawals":      {empty, 1, 0, 0},
		"no ordered purposes": {withRedeemers(certsOnly), 0, 0, 0},
	} {
		tx := &countingTx{Transaction: tc.tx}
		_, err := (&Store{}).redeemerScriptHashes(context.Background(), nil, tx)
		require.NoError(t, err, name)
		require.Equal(t,
			[]int{tc.withdrawals, tc.mints, tc.votes},
			[]int{tx.withdrawals, tx.mints, tx.votes},
			"%s: withdrawal, mint and vote reads", name,
		)
	}
}

func BenchmarkRedeemerScriptHashes(b *testing.B) {
	const count = 100
	withdrawals := make(map[*lcommon.Address]uint64, count)
	for i := range uint32(count) {
		withdrawals[testRewardAddress(b, lcommon.AddressTypeNoneScript, i+1)] = 1
	}
	redeemers := map[lcommon.RedeemerKey]lcommon.RedeemerValue{}
	redeemersAt(lcommon.RedeemerTagReward, count, redeemers)
	tx := &conway.ConwayTransaction{
		Body: conway.ConwayTransactionBody{TxWithdrawals: withdrawals},
		WitnessSet: conway.ConwayTransactionWitnessSet{
			WsRedeemers: conway.ConwayRedeemers{Redeemers: redeemers},
		},
	}
	store := &Store{}
	b.ReportAllocs()
	for b.Loop() {
		hashes, err := store.redeemerScriptHashes(context.Background(), nil, tx)
		if err != nil || len(hashes) != count {
			b.Fatalf("resolved %d of %d: %v", len(hashes), count, err)
		}
	}
}
