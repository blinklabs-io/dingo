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
	"maps"
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMultiAssetValueNotConservedDetail_ConwayTerms rebuilds the lovelace of
// Conway transactions whose certificates and proposals move deposits, and
// checks it against the amounts the ledger counts (Conway/TxCert.hs,
// lookupRegStakeTxCert, lookupUnRegStakeTxCert, conwayDRepDepositsTxCerts,
// conwayDRepRefundsTxCerts; Shelley/TxCert.hs, shelleyTotalRefundsTxCerts;
// Conway/TxBody.hs, conwayProposalsDeposits; cardano-ledger-conway
// 1.24.0.2). The lovelace is one short so that the gouroboros rule reports
// the lovelace it compared, which must agree.
func TestMultiAssetValueNotConservedDetail_ConwayTerms(t *testing.T) {
	t.Parallel()
	const (
		funded      = uint64(10_000_000)
		fee         = uint64(200_000)
		keyDeposit  = uint64(2_000_000)
		recorded    = uint64(1_500_000)
		drepDeposit = uint64(500_000)
		govDeposit  = uint64(1_000_000)
	)
	owner := rejectionTestHash28(0x44)
	pool := rejectionTestHash28(0x55)
	spent := rejectionTestInput(0x01)
	cred := []any{0, owner.Bytes()}
	abstain := []any{2}
	rewardAccount := append([]byte{0xe0}, owner[:]...)
	anchor := func(url string) []any { return []any{url, make([]byte, 32)} }
	tests := map[string]struct {
		// registered records owner's stake credential with the recorded
		// deposit before the transaction.
		registered bool
		body       map[uint]any
		// consumed and produced are the lovelace the ledger counts, before
		// the one-lovelace shortfall in the output.
		consumed uint64
		produced uint64
	}{
		"deregistration refunds the recorded deposit": {
			registered: true,
			body:       map[uint]any{4: []any{[]any{8, cred, recorded}}},
			consumed:   funded + recorded,
		},
		"deregistration without a stated refund": {
			registered: true,
			body:       map[uint]any{4: []any{[]any{1, cred}}},
			consumed:   funded + recorded,
		},
		"each deregistration of a recorded credential refunds": {
			registered: true,
			// The certificates form a set, so the second one omits the
			// refund.
			body: map[uint]any{4: []any{
				[]any{8, cred, recorded},
				[]any{1, cred},
			}},
			consumed: funded + 2*recorded,
		},
		"registration then deregistration refunds the parameter": {
			body: map[uint]any{4: []any{
				[]any{7, cred, keyDeposit},
				[]any{8, cred, keyDeposit},
			}},
			consumed: funded + keyDeposit,
			produced: keyDeposit,
		},
		"recorded credential registered and deregistered twice": {
			registered: true,
			body: map[uint]any{4: []any{
				[]any{7, cred, keyDeposit},
				[]any{8, cred, keyDeposit},
				[]any{8, cred, recorded},
			}},
			consumed: funded + keyDeposit + recorded,
			produced: keyDeposit,
		},
		"registration with pool delegation": {
			body: map[uint]any{4: []any{
				[]any{11, cred, pool.Bytes(), keyDeposit},
			}},
			consumed: funded,
			produced: keyDeposit,
		},
		"registration with vote delegation": {
			body: map[uint]any{4: []any{
				[]any{12, cred, abstain, keyDeposit},
			}},
			consumed: funded,
			produced: keyDeposit,
		},
		"registration with pool and vote delegation": {
			body: map[uint]any{4: []any{
				[]any{13, cred, pool.Bytes(), abstain, keyDeposit},
			}},
			consumed: funded,
			produced: keyDeposit,
		},
		"DRep registration and deregistration": {
			body: map[uint]any{4: []any{
				[]any{16, cred, drepDeposit, nil},
				[]any{17, cred, uint64(700_000)},
			}},
			consumed: funded + 700_000,
			produced: drepDeposit,
		},
		"proposal deposits": {
			body: map[uint]any{20: []any{
				[]any{govDeposit, rewardAccount, []any{6},
					anchor("https://example.com/a")},
				[]any{govDeposit, rewardAccount, []any{6},
					anchor("https://example.com/b")},
			}},
			consumed: funded,
			produced: 2 * govDeposit,
		},
		"treasury donation": {
			body:     map[uint]any{22: uint64(300_000)},
			consumed: funded,
			produced: 300_000,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			builder := mockledger.NewLedgerStateBuilder().
				WithUtxos([]lcommon.Utxo{{
					Id:     spent,
					Output: rejectionTestOutput(t, owner, funded, nil),
				}})
			if test.registered {
				builder = builder.
					WithStakeCredentialRegistered(owner, true).
					WithStakeCredentialDeposits(
						map[mockledger.RewardAccountKey]uint64{
							mockledger.NewRewardAccountKey(lcommon.Credential{
								CredType:   lcommon.CredentialTypeAddrKeyHash,
								Credential: lcommon.CredentialHash(owner),
							}): recorded,
						},
					)
			}
			ls := builder.Build()
			// The output takes what the deposits leave, less one.
			out := test.consumed - fee - test.produced - 1
			body := map[uint]any{
				0: rejectionTestInputSet(spent),
				1: []any{cbor.RawMessage(
					rejectionTestOutputCbor(t, owner, out, nil),
				)},
				2: fee,
			}
			maps.Copy(body, test.body)
			tx := rejectionTestTx(t, body)
			pp := &conway.ConwayProtocolParameters{
				KeyDeposit:       uint(keyDeposit),
				DRepDeposit:      drepDeposit,
				GovActionDeposit: govDeposit,
			}
			ruleErr := conway.UtxoValidateValueNotConservedUtxo(
				tx, 0, ls, pp,
			)
			var rule shelley.ValueNotConservedUtxoError
			require.ErrorAs(t, ruleErr, &rule)
			consumed := new(big.Int).SetUint64(test.consumed)
			produced := new(big.Int).SetUint64(test.consumed - 1)
			assert.Equal(t, consumed, rule.Consumed, "rule consumed")
			assert.Equal(t, produced, rule.Produced, "rule produced")

			detail := multiAssetValueNotConservedDetail(
				ruleErr, tx, 0, ls, pp,
			)
			var value *ValueNotConservedError
			require.ErrorAs(t, detail, &value)
			assert.Equal(t, consumed, value.Consumed.Coin, "consumed")
			assert.Equal(t, produced, value.Produced.Coin, "produced")
		})
	}
}

// TestMultiAssetValueNotConservedDetail_RepeatedDeregistration pins the
// refund of a Babbage transaction that deregisters a recorded credential
// twice: certificates before Conway form a list, and the ledger refunds the
// recorded deposit for each deregistration of a credential not registered
// earlier in the transaction (Shelley/TxCert.hs, shelleyTotalRefundsTxCerts,
// which Babbage's getTotalRefundsTxCerts uses).
func TestMultiAssetValueNotConservedDetail_RepeatedDeregistration(
	t *testing.T,
) {
	t.Parallel()
	const (
		funded   = uint64(10_000_000)
		fee      = uint64(200_000)
		recorded = uint64(1_500_000)
	)
	owner := rejectionTestHash28(0x44)
	spent := rejectionTestInput(0x01)
	credential := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.CredentialHash(owner),
	}
	ls := mockledger.NewLedgerStateBuilder().
		WithUtxos([]lcommon.Utxo{{
			Id:     spent,
			Output: rejectionTestOutput(t, owner, funded, nil),
		}}).
		WithStakeCredentialRegistered(owner, true).
		WithStakeCredentialDeposits(map[mockledger.RewardAccountKey]uint64{
			mockledger.NewRewardAccountKey(credential): recorded,
		}).
		Build()
	cred := []any{0, owner.Bytes()}
	body := map[uint]any{
		0: []any{spent},
		1: []any{cbor.RawMessage(
			rejectionTestOutputCbor(t, owner, funded, nil),
		)},
		2: fee,
		4: []any{[]any{1, cred}, []any{1, cred}},
	}
	raw, err := cbor.Encode([]any{body, map[uint]any{}, true, nil})
	require.NoError(t, err)
	tx, err := babbage.NewBabbageTransactionFromCbor(raw)
	require.NoError(t, err)
	cause := shelley.ValueNotConservedUtxoError{
		Consumed: big.NewInt(1),
		Produced: big.NewInt(2),
	}
	detail := multiAssetValueNotConservedDetail(
		cause, tx, 0, ls,
		&babbage.BabbageProtocolParameters{KeyDeposit: 2_000_000},
	)
	var value *ValueNotConservedError
	require.ErrorAs(t, detail, &value)
	assert.Equal(t, new(big.Int).SetUint64(funded+2*recorded),
		value.Consumed.Coin)
	assert.Equal(t, new(big.Int).SetUint64(funded+fee), value.Produced.Coin)
}
