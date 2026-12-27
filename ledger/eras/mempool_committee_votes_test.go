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
	"strings"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// unelectedVotesTestTx votes with a key and a script hot credential. Its
// state authorizes both, by a cold credential that is not elected.
func unelectedVotesTestTx(
	valid bool,
) (*conway.ConwayTransaction, lcommon.LedgerState) {
	var cold, hash lcommon.Blake2b224
	cold[0] = 0x45
	hash[0] = 0x67
	coldCredential := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: cold,
	}
	authorizations := make(map[string][]lcommon.Credential)
	for _, credType := range []uint{
		lcommon.CredentialTypeAddrKeyHash,
		lcommon.CredentialTypeScriptHash,
	} {
		hot := lcommon.Credential{CredType: credType, Credential: hash}
		authorizations[taggedCommitteeCredentialKey(hot)] = []lcommon.Credential{
			coldCredential,
		}
	}
	ls := &unelectedCommitteeVotingTestState{&committeeVotingTestState{
		mockLedgerState: newMockLedgerState(),
		authorizations:  authorizations,
	}}
	voter := func(voterType uint8) *lcommon.Voter {
		return &lcommon.Voter{Type: voterType, Hash: [28]byte(hash)}
	}
	return &conway.ConwayTransaction{
		TxIsValid: valid,
		Body: conway.ConwayTransactionBody{
			TxVotingProcedures: lcommon.VotingProcedures{
				voter(lcommon.VoterTypeConstitutionalCommitteeHotKeyHash):    {},
				voter(lcommon.VoterTypeConstitutionalCommitteeHotScriptHash): {},
			},
		},
	}, ls
}

func unelectedVotesTestPParams(major uint) lcommon.ProtocolParameters {
	return &conway.ConwayProtocolParameters{
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
			Major: major,
		},
	}
}

func unelectedVotesTestEra(ledgerErr error) EraDesc {
	era := ConwayEraDesc
	era.ValidateTxFunc = func(
		lcommon.Transaction,
		uint64,
		lcommon.LedgerState,
		lcommon.ProtocolParameters,
	) error {
		return ledgerErr
	}
	return era
}

// The message is cardano-node's: the prefix from Rules/Mempool.hs, then the
// Haskell Show of the credential set, script hashes first.
func TestRevalidateMempoolTxUnelectedCommitteeVotesMessage(t *testing.T) {
	t.Parallel()

	hash := "67" + strings.Repeat("00", 27)
	expected := "Unelected committee members are not allowed to cast votes: " +
		`[ScriptHashObj (ScriptHash "` + hash + `"),` +
		`KeyHashObj (KeyHash {unKeyHash = "` + hash + `"})]`
	for name, valid := range map[string]bool{
		"phase-2 valid":   true,
		"phase-2 invalid": false,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tx, ls := unelectedVotesTestTx(valid)
			err := RevalidateMempoolTx(
				unelectedVotesTestEra(nil), tx, 0, ls,
				unelectedVotesTestPParams(lcommon.ProtocolVersionPlomin),
			)
			require.Error(t, err)
			assert.Equal(t, expected, err.Error())
			assert.True(t, IsSemanticRuleValidationError(err))
		})
	}
}

func TestRevalidateMempoolTxKeepsLedgerFailures(t *testing.T) {
	t.Parallel()

	tx, ls := unelectedVotesTestTx(true)
	pp := unelectedVotesTestPParams(lcommon.ProtocolVersionPlomin)
	ledgerFailure := errors.New("ledger rule failed")

	t.Run("verdict is reported before the MEMPOOL failure", func(t *testing.T) {
		t.Parallel()
		err := RevalidateMempoolTx(
			unelectedVotesTestEra(
				semanticRuleValidationErrorFor(ledgerFailure),
			),
			tx,
			0,
			ls,
			pp,
		)
		require.ErrorIs(t, err, ledgerFailure)
		var votes *UnelectedCommitteeVotesError
		require.ErrorAs(t, err, &votes)
		assert.True(
			t,
			strings.HasPrefix(err.Error(), ledgerFailure.Error()+"\n"),
		)
	})

	t.Run("a failure that is no verdict stays alone", func(t *testing.T) {
		t.Parallel()
		err := RevalidateMempoolTx(
			unelectedVotesTestEra(ledgerFailure), tx, 0, ls, pp,
		)
		require.Same(t, ledgerFailure, err)
	})

	t.Run("protocol version 11 leaves the vote to GOV", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, RevalidateMempoolTx(
			unelectedVotesTestEra(nil), tx, 0, ls,
			unelectedVotesTestPParams(lcommon.ProtocolVersionVanRossem),
		))
	})
}
