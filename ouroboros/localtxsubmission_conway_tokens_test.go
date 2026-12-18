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

package ouroboros

import (
	"bytes"
	"fmt"
	"maps"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLocalTxSubmissionConwayUnbalancedTokensWire validates Conway
// transactions whose lovelace balances but whose tokens do not, and pins the
// MsgRejectTx reason: UTXO ValueNotConservedUTxO carries both complete
// values, the spent inputs plus the positive mint against the outputs plus
// the burn, with lovelace measured by Conway's own terms (Conway/Rules/Utxo.hs
// ValueNotConservedUTxO, encoded with ToGroup and no swapMismatch, so
// consumed then produced; Conway/UTxO.hs conwayProducedValue adds the
// treasury donation; Conway/TxBody.hs conwayTotalDepositsTxBody adds the
// proposal deposits; Conway/TxCert.hs conwayDRepDepositsTxCerts adds the
// DRep deposits; Conway/TxCert.hs lookupRegStakeTxCert takes a stake deposit
// for a registration combined with a delegation; Shelley/TxCert.hs
// shelleyTotalRefundsTxCerts refunds the deposit recorded for the
// credential; cardano-ledger-conway 1.24.0.2). A MaryValue holding
// assets encodes as [coin, {policy: {name: quantity}}].
func TestLocalTxSubmissionConwayUnbalancedTokensWire(t *testing.T) {
	t.Parallel()
	const (
		funded = uint64(10_000_000)
		fee    = uint64(500_000)
	)
	policy := cbor.NewByteString(
		bytes.Repeat([]byte{0x71}, lcommon.Blake2b224Size),
	)
	tokens := func(amount uint64) map[cbor.ByteString]map[cbor.ByteString]uint64 {
		return map[cbor.ByteString]map[cbor.ByteString]uint64{
			policy: {cbor.NewByteString([]byte("tok")): amount},
		}
	}
	value := func(coin, amount uint64) any {
		return []any{coin, tokens(amount)}
	}
	keyHash := conwayRejectionTestKeyHash()
	input := conwayRejectionTestInput(0x01)
	raw, err := cbor.Encode(
		[]any{conwayRejectionTestAddr(0), value(funded, 2)},
	)
	require.NoError(t, err)
	spent, err := mary.NewMaryTransactionOutputFromCbor(raw)
	require.NoError(t, err)
	output := func(coin uint64) cbor.RawMessage {
		raw, err := cbor.Encode(
			[]any{conwayRejectionTestAddr(0), value(coin, 1)},
		)
		require.NoError(t, err)
		return raw
	}
	tests := map[string]struct {
		// extra is added to the transaction body.
		extra map[uint]any
		// outCoin is the lovelace of the one output.
		outCoin uint64
		// consumed and produced are the lovelace the ledger counts.
		consumed uint64
		produced uint64
		// registered records the stake credential of the test key with
		// this deposit before the transaction; zero leaves it unregistered.
		registered uint64
	}{
		"lovelace balances": {
			outCoin:  funded - fee,
			consumed: funded,
			produced: funded,
		},
		"lovelace short by one": {
			outCoin:  funded - fee - 1,
			consumed: funded,
			produced: funded - 1,
		},
		"treasury donation": {
			extra:    map[uint]any{22: uint64(300_000)},
			outCoin:  funded - fee - 300_000,
			consumed: funded,
			produced: funded,
		},
		"DRep registration deposit": {
			// The deposit equals the DRepDeposit parameter, 500000.
			extra: map[uint]any{4: []any{
				[]any{16, []any{0, keyHash.Bytes()}, uint64(500_000), nil},
			}},
			outCoin:  funded - fee - 500_000,
			consumed: funded,
			produced: funded,
		},
		"stake deregistration refund": {
			// The refund is the recorded deposit, not KeyDeposit.
			extra: map[uint]any{4: []any{
				[]any{8, []any{0, keyHash.Bytes()}, uint64(1_500_000)},
			}},
			registered: 1_500_000,
			outCoin:    funded - fee + 1_500_000,
			consumed:   funded + 1_500_000,
			produced:   funded + 1_500_000,
		},
		"registration with vote delegation": {
			// The deposit equals the KeyDeposit parameter, 2000000.
			extra: map[uint]any{4: []any{
				[]any{12, []any{0, keyHash.Bytes()}, []any{2}, uint64(2_000_000)},
			}},
			outCoin:  funded - fee - 2_000_000,
			consumed: funded,
			produced: funded,
		},
		"proposal deposit": {
			// The deposit equals the GovActionDeposit parameter, 1000000.
			extra: map[uint]any{20: []any{[]any{
				uint64(1_000_000),
				append([]byte{0xe0}, keyHash[:]...),
				[]any{6},
				[]any{"https://example.com", make([]byte, 32)},
			}}},
			registered: 2_000_000,
			outCoin:    funded - fee - 1_000_000,
			consumed:   funded,
			produced:   funded,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			builder := mockledger.NewLedgerStateBuilder().
				WithNetworkId(0).
				WithUtxos([]lcommon.Utxo{{Id: input, Output: spent}})
			if test.registered > 0 {
				builder = builder.
					WithStakeCredentialRegistered(keyHash, true).
					WithStakeCredentialDeposits(
						map[mockledger.RewardAccountKey]uint64{
							mockledger.NewRewardAccountKey(lcommon.Credential{
								CredType:   lcommon.CredentialTypeAddrKeyHash,
								Credential: keyHash,
							}): test.registered,
						},
					)
			}
			ls := builder.Build()
			body := map[uint]any{
				0: cbor.NewSetType(
					[]shelley.ShelleyTransactionInput{input},
					true,
				),
				1: []any{output(test.outCoin)},
				2: fee,
			}
			maps.Copy(body, test.extra)
			tx := conwayRejectionTestTx(t, body, nil)
			pp := conwayRejectionTestPParams()
			pp.DRepDeposit = 500_000
			pp.KeyDeposit = 2_000_000
			pp.GovActionDeposit = 1_000_000
			err := eras.ValidateTxConway(tx, conwayRejectionTestSlot, ls, pp)
			require.Error(t, err)
			// The ledger wraps a validation failure before it reaches the
			// protocol.
			err = fmt.Errorf("TX failed validation: %w", err)
			reason := localTxSubmissionRejectReason(gledger.EraIdConway, err)
			cborReason, ok := reason.(cborRejectReason)
			require.Truef(
				t, ok,
				"rejection is not CBOR-encodable: %v",
				reason,
			)
			wire, err := cborReason.MarshalCBOR()
			require.NoError(t, err)
			expected := ledgerTestExpectedWire(
				t,
				ledgerTestUtxo(
					6,
					value(test.consumed, 2),
					value(test.produced, 1),
				),
			)
			if !assert.Equal(t, expected, wire) {
				var decoded any
				_, decodeErr := cbor.Decode(wire, &decoded)
				t.Logf("reply: %v (%v)", decoded, decodeErr)
			}
		})
	}
}
