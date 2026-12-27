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
	"crypto/ed25519"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

const (
	unelectedVotesRefusal = "Unelected committee members are not allowed " +
		"to cast votes"
	unelectedVotesTipSlot = 10
)

// unelectedVotesFixture is a Conway ledger whose enacted committee is elected
// and whose pending UpdateCommittee proposal would add pending.
type unelectedVotesFixture struct {
	ls         *LedgerState
	db         *database.Database
	pparams    lcommon.ProtocolParameters
	tipHash    []byte
	elected    lcommon.Credential
	electedKey ed25519.PrivateKey
	pending    lcommon.Credential
	hot        lcommon.Credential
	hotKey     ed25519.PrivateKey
	action     *lcommon.GovActionId
}

func newUnelectedVotesFixture(
	t *testing.T,
	major uint,
) *unelectedVotesFixture {
	t.Helper()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	pparams := committeeVotingConway.pparams(major)
	tipHash := bytes.Repeat([]byte{0xf1}, lcommon.Blake2b256Size)
	tip := ochainsync.Tip{
		Point:       ocommon.NewPoint(unelectedVotesTipSlot, tipHash),
		BlockNumber: 1,
	}
	config := newTestShelleyGenesisCfg(t)
	config.ShelleyGenesis().NetworkId = "Testnet"
	epoch := models.Epoch{
		SlotLength:    1,
		LengthInSlots: 1_000,
		EraId:         eras.ConwayEraDesc.Id,
	}
	ls := &LedgerState{
		db:             db,
		activeEras:     []eras.EraDesc{eras.ConwayEraDesc},
		currentEra:     eras.ConwayEraDesc,
		currentEpoch:   epoch,
		epochCache:     []models.Epoch{epoch},
		currentPParams: pparams,
		currentTip:     tip,
		config: LedgerStateConfig{
			CardanoNodeConfig: config,
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	fxAttachLedgerDB(t, ls)
	require.NoError(t, seedDB(t, db).SetEpoch(
		epoch.StartSlot, epoch.EpochId,
		nil, nil, nil, nil, epoch.EraId,
		epoch.SlotLength, epoch.LengthInSlots, nil,
	))
	ls.metrics.init(prometheus.NewRegistry())
	ls.publishSnapshotsLocked()

	elected, electedKey := committeeTestVotingKey(0x81)
	hot, hotKey := committeeTestVotingKey(0x84)
	fx := &unelectedVotesFixture{
		ls:         ls,
		db:         db,
		pparams:    pparams,
		tipHash:    tipHash,
		elected:    elected,
		electedKey: electedKey,
		pending:    committeeTestCredential(0x83),
		hot:        hot,
		hotKey:     hotKey,
	}
	seatCommitteeMembers(t, db, elected)
	committeeStoreUpdateProposal(t, db, 0x85, fx.pending, 10)
	fx.action = storeCommitteeVotingTarget(
		t, db, 0x86, lcommon.GovActionTypeInfo,
	)
	return fx
}

// voteTx builds a witnessed Conway transaction in which hot votes Yes on the
// info action, spending a fresh live output. A non-nil certificate is carried
// by the same transaction and signed by the elected cold key.
func (fx *unelectedVotesFixture) voteTx(
	t *testing.T,
	cert lcommon.Certificate,
) lcommon.Transaction {
	t.Helper()
	paymentHash := lcommon.Blake2b224Hash(
		fx.hotKey.Public().(ed25519.PublicKey),
	)
	output := &shelley.ShelleyTransactionOutput{
		OutputAddress: mustCommitteeTestAddress(t, paymentHash[:]),
		OutputAmount:  2_000_000,
	}
	input := shelley.MustNewShelleyTransactionInput(
		"a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7",
		0,
	)
	encodedOutput, err := cbor.Encode(&babbage.BabbageTransactionOutput{
		OutputAddress: output.OutputAddress,
		OutputAmount: mary.MaryTransactionOutputValue{
			Amount: output.OutputAmount,
		},
	})
	require.NoError(t, err)
	require.NoError(t, fx.ls.config.UtxoSet.ApplyUtxoChanges(
		nil,
		[]UtxoEvent{{Added: []UtxoOutput{{
			Ref:  models.UtxoId{Hash: input.Id().Bytes(), Idx: input.Index()},
			Cbor: encodedOutput,
		}}}},
	))

	var certs []lcommon.Certificate
	signers := []ed25519.PrivateKey{fx.hotKey}
	if cert != nil {
		certs = []lcommon.Certificate{cert}
		signers = append(signers, fx.electedKey)
	}
	built := committeeVotingConway.build(
		input,
		output,
		lcommon.VotingProcedures{
			committeeVoter(fx.hot): {fx.action: {Vote: 1}},
		},
		certs,
	)
	witnesses := make([]lcommon.VkeyWitness, 0, len(signers))
	for _, signer := range signers {
		witnesses = append(witnesses, committeeTestVKeyWitness(built, signer))
	}
	committeeVotingConway.witness(built, witnesses)
	txCbor, err := cbor.Encode(built)
	require.NoError(t, err)
	tx, err := gledger.NewTransactionFromCbor(uint(conway.EraIdConway), txCbor)
	require.NoError(t, err)
	require.Equal(t, built.Hash(), tx.Hash())
	return tx
}

// validateBlock runs tx through the transaction validation
// ValidateForgedBlock applies, in a block at the slot after the tip.
func (fx *unelectedVotesFixture) validateBlock(
	t *testing.T,
	tx lcommon.Transaction,
) error {
	t.Helper()
	conwayTx, ok := tx.(*conway.ConwayTransaction)
	require.True(t, ok)
	block := &conway.ConwayBlock{
		BlockHeader: &conway.ConwayBlockHeader{
			BabbageBlockHeader: babbage.BabbageBlockHeader{
				Body: babbage.BabbageBlockHeaderBody{
					BlockNumber: 2,
					Slot:        unelectedVotesTipSlot + 1,
					PrevHash:    lcommon.NewBlake2b256(fx.tipHash),
				},
			},
		},
		TransactionBodies: []conway.ConwayTransactionBody{conwayTx.Body},
		TransactionWitnessSets: []conway.ConwayTransactionWitnessSet{
			conwayTx.WitnessSet,
		},
	}
	require.Len(t, block.Transactions(), 1)
	require.Equal(t, tx.Hash(), block.Transactions()[0].Hash())
	return fx.ls.validateForgedTxs(t.Context(), block)
}

// selectForForging validates tx in the session the block builder selects
// transactions in.
func (fx *unelectedVotesFixture) selectForForging(
	t *testing.T,
	tx lcommon.Transaction,
) error {
	t.Helper()
	var validationErr error
	require.NoError(t, fx.ls.WithTxValidationSessionAtParent(
		t.Context(),
		fx.tipHash,
		func(
			validate func(
				gledger.Transaction,
				map[utxoref.Key]struct{},
				map[utxoref.Key]lcommon.Utxo,
				*utxoref.StateOverlay,
			) error,
			_ func() bool,
			_ func(func() error) (bool, error),
		) error {
			validationErr = validate(tx, nil, nil, nil)
			return nil
		},
	))
	return validationErr
}
