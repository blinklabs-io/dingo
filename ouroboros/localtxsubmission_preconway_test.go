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
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/mempool"
	"github.com/blinklabs-io/dingo/utxoref"
	gouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	olocaltxsubmission "github.com/blinklabs-io/gouroboros/protocol/localtxsubmission"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The expected replies below are written out from the EncCBOR instances in
// cardano-ledger 2c33b4f858c0e62b300d121996a479f505d8c0e5, not produced by
// the encoder under test. The layers an ApplyTxErr wraps a UTXO failure in
// are, from the outside in: the era index and a one-element failure list;
// ShelleyLedgerPredFailure UtxowFailure tag 0
// (eras/shelley/impl/.../Shelley/Rules/Ledger.hs, EncCBOR
// ShelleyLedgerPredFailure); then per era
//
//	Shelley, Allegra, Mary: ShelleyUtxowPredFailure UtxoFailure tag 4
//	  (Shelley/Rules/Utxow.hs EncCBOR);
//	Alonzo: ShelleyInAlonzo tag 0 around that
//	  (Alonzo/Rules/Utxow.hs EncCBOR AlonzoUtxowPredFailure);
//	Babbage: UtxoFailure tag 2 (Babbage/Rules/Utxow.hs EncCBOR), whose
//	  BabbageUtxoPredFailure embeds the Alonzo failures with
//	  AlonzoInBabbage tag 1 (Babbage/Rules/Utxo.hs EncCBOR).

// preConwayReply... see below.

// preConwayUtxoItem returns one ShelleyLedgerPredFailure whose
// Shelley/Allegra/Mary/Alonzo UTXO predicate failure is body.
func preConwayUtxoItem(era uint16, body string) string {
	switch era {
	case gledger.EraIdShelley, gledger.EraIdAllegra, gledger.EraIdMary:
		return "8200" + "8204" + body
	case gledger.EraIdAlonzo:
		return "8200" + "8200" + "8204" + body
	default: // Babbage
		return "8200" + "8202" + "8201" + body
	}
}

// preConwayBabbageUtxoItem is the Babbage failure for a constructor that
// BabbageUtxoPredFailure reports itself, without AlonzoInBabbage.
func preConwayBabbageUtxoItem(body string) string {
	return "8200" + "8202" + body
}

// preConwayWitnessItem is a failure of the Shelley UTXOW rule.
func preConwayWitnessItem(era uint16, body string) string {
	switch era {
	case gledger.EraIdShelley, gledger.EraIdAllegra, gledger.EraIdMary:
		return "8200" + body
	case gledger.EraIdAlonzo:
		return "8200" + "8200" + body
	default:
		return "8200" + "8201" + "8200" + body
	}
}

// preConwayWire is an ApplyTxErr holding the failures.
func preConwayWire(era uint16, failures ...string) string {
	return "8182" + fmt.Sprintf("%02x", era) + fmt.Sprintf("%02x", 0x80+len(failures)) +
		strings.Join(failures, "")
}

// preConwayCase is a transaction a pre-Conway validator rejects, with the
// ApplyTxErr cardano-node reports for it.
type preConwayCase struct {
	name string
	// eras limits the case to these eras; nil runs it in every era.
	eras []uint16
	// build returns the transaction and the ledger it is validated against.
	build func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState)
	// want returns the expected reply in hex.
	want func(t *testing.T, era uint16) string
}

func (c preConwayCase) runsIn(era uint16) bool {
	if c.eras == nil {
		return true
	}
	return slices.Contains(c.eras, era)
}

func preConwayCases() []preConwayCase {
	good := preConwayTestInput(1)
	second := preConwayTestInput(2)
	keyHash := preConwayTestKeyHash()
	otherKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{0x43}, ed25519.SeedSize))
	kh := hex.EncodeToString(keyHash[:])
	pub := hex.EncodeToString(preConwayTestKey.Public().(ed25519.PublicKey))
	txIn := func(in shelley.ShelleyTransactionInput) string {
		return "82" + "5820" + hex.EncodeToString(in.TxId.Bytes()) + "00"
	}
	addr := func(network byte) string {
		return "581d" + fmt.Sprintf("%02x", 0x60|network) + kh
	}
	oneInput := func(t *testing.T) lcommon.LedgerState {
		return preConwayTestLedger(t, preConwayTestUtxo{good, 10_000_000})
	}
	// balanced pays everything but the fee to one output.
	balanced := func(fee uint64) []any {
		return []any{preConwayTestOutput(0, 10_000_000-fee)}
	}
	auxData, err := cbor.Encode(map[uint]any{674: "dingo"})
	if err != nil {
		panic(err)
	}
	auxHash := hex.EncodeToString(lcommon.Blake2b256Hash(auxData).Bytes())
	otherHash := hex.EncodeToString(bytes.Repeat([]byte{0x77}, 32))
	spend := func(t *testing.T, era preConwayEra, spec preConwayTxSpec) (lcommon.Transaction, lcommon.LedgerState) {
		if spec.inputs == nil {
			spec.inputs = []shelley.ShelleyTransactionInput{good}
		}
		if spec.outputs == nil {
			spec.outputs = balanced
		}
		return preConwayTx(t, era, spec), oneInput(t)
	}
	utxo := func(body string) func(*testing.T, uint16) string {
		return func(_ *testing.T, era uint16) string {
			return preConwayWire(era, preConwayUtxoItem(era, body))
		}
	}
	witness := func(body string) func(*testing.T, uint16) string {
		return func(_ *testing.T, era uint16) string {
			return preConwayWire(era, preConwayWitnessItem(era, body))
		}
	}
	allegraOn := []uint16{
		gledger.EraIdAllegra, gledger.EraIdMary,
		gledger.EraIdAlonzo, gledger.EraIdBabbage,
	}
	return []preConwayCase{
		{
			// UTXO ValueNotConservedUTxO (Mismatch RelEQ (Value era)) is
			// tag 5; consumed is the supplied side
			// (Shelley/Rules/Utxo.hs, validateValueNotConservedUTxO).
			name: "value not conserved",
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{
					outputs: func(fee uint64) []any {
						return []any{preConwayTestOutput(0, 9_000_000-fee)}
					},
				})
			},
			want: utxo("8205" + "82" + "1a00989680" + "1a00895440"),
		},
		{
			// UTXO WrongNetwork Network (NonEmptySet Addr) is tag 8.
			name: "wrong network",
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{
					outputs: func(fee uint64) []any {
						return []any{preConwayTestOutput(1, 10_000_000-fee)}
					},
				})
			},
			want: utxo("8308" + "00" + "81" + addr(1)),
		},
		{
			// UTXO OutputTooSmallUTxO is tag 6 with the outputs alone in
			// Shelley..Alonzo (Shelley/Rules/Utxo.hs:243).
			name: "output too small",
			eras: []uint16{
				gledger.EraIdShelley, gledger.EraIdAllegra,
				gledger.EraIdMary, gledger.EraIdAlonzo,
			},
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{
					outputs: func(fee uint64) []any {
						return []any{
							preConwayTestOutput(0, 100),
							preConwayTestOutput(0, 10_000_000-fee-100),
						}
					},
				})
			},
			want: utxo("8206" + "81" + "82" + addr(0) + "1864"),
		},
		{
			// Babbage reports each too-small output with its minimum
			// (BabbageOutputTooSmallUTxO, tag 3, Babbage/Rules/Utxo.hs:570):
			// (160 + 34 serialized bytes) * 4310 lovelace per byte.
			name: "output too small pairs the minimum in babbage",
			eras: []uint16{gledger.EraIdBabbage},
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{
					outputs: func(fee uint64) []any {
						return []any{
							preConwayTestOutput(0, 100),
							preConwayTestOutput(0, 10_000_000-fee-100),
						}
					},
				})
			},
			want: func(_ *testing.T, era uint16) string {
				return preConwayWire(era, preConwayBabbageUtxoItem(
					"8203"+"81"+"82"+"82"+addr(0)+"1864"+"1a000cc22c",
				))
			},
		},
		{
			// Shelley ExpiredUTxO (Mismatch RelLTEQ SlotNo) is tag 1 with
			// the ttl, then the slot.
			name: "expired",
			eras: []uint16{gledger.EraIdShelley},
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{
					extra: map[uint]any{3: uint64(100)},
				})
			},
			want: utxo("8201" + "82" + "1864" + "191388"),
		},
		{
			// Allegra OutsideValidityIntervalUTxO ValidityInterval SlotNo
			// is tag 1: the interval is [invalidBefore, invalidHereafter],
			// each a StrictMaybe, then the slot.
			name: "after the validity interval",
			eras: allegraOn,
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{
					extra: map[uint]any{3: uint64(100)},
				})
			},
			want: utxo("8301" + "82" + "80" + "81" + "1864" + "191388"),
		},
		{
			name: "before the validity interval",
			eras: allegraOn,
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{
					extra: map[uint]any{8: uint64(6000), 3: uint64(9000)},
				})
			},
			want: utxo("8301" + "82" + "81" + "191770" + "81" + "192328" + "191388"),
		},
		{
			// UTXO BadInputsUTxO (NonEmptySet TxIn) is tag 0.
			name: "bad inputs",
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{
					inputs: []shelley.ShelleyTransactionInput{second},
				})
			},
			// The rule that sums the consumed value finds no input to
			// count, so the unconserved value (nothing consumed, the
			// outputs and fee produced) is reported with it.
			want: func(_ *testing.T, era uint16) string {
				return preConwayWire(
					era,
					preConwayUtxoItem(era, "8200"+"81"+txIn(second)),
					preConwayUtxoItem(era, "8205"+"82"+"00"+"1a00989680"),
				)
			},
		},
		{
			// UTXOW MissingVKeyWitnessesUTXOW is tag 1.
			name: "missing vkey witness",
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{signer: otherKey})
			},
			want: witness("8201" + "81" + "581c" + kh),
		},
		{
			// UTXOW InvalidWitnessesUTXOW (NonEmpty (VKey Witness)) is
			// tag 0.
			name: "invalid witness",
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{tamper: true})
			},
			want: witness("8200" + "81" + "5820" + pub),
		},
		{
			// UTXOW MissingTxBodyMetadataHash (tag 6) carries the hash of
			// the supplied auxiliary data.
			name: "metadata without body hash",
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{aux: auxData})
			},
			want: witness("8206" + "5820" + auxHash),
		},
		{
			// UTXOW MissingTxMetadata (tag 7) carries the body's hash.
			name: "body hash without metadata",
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				h, _ := hex.DecodeString(otherHash)
				return spend(t, era, preConwayTxSpec{
					extra: map[uint]any{7: h},
				})
			},
			want: witness("8207" + "5820" + otherHash),
		},
		{
			// UTXOW ConflictingMetadataHash (Mismatch RelEQ TxAuxDataHash)
			// is tag 8: the body's hash, then the metadata's.
			name: "conflicting metadata hash",
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				h, _ := hex.DecodeString(otherHash)
				return spend(t, era, preConwayTxSpec{
					aux:   auxData,
					extra: map[uint]any{7: h},
				})
			},
			want: witness("8208" + "82" + "5820" + otherHash + "5820" + auxHash),
		},
		{
			// Alonzo WrongNetworkInTxBody (Mismatch RelEQ Network) is tag
			// 17: the body's network id, then the ledger's
			// (Alonzo/Rules/Utxo.hs, validateWrongNetworkInTxBody).
			name: "wrong network id in body",
			eras: []uint16{gledger.EraIdAlonzo, gledger.EraIdBabbage},
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{
					extra: map[uint]any{15: uint64(1)},
				})
			},
			want: utxo("8211" + "82" + "01" + "00"),
		},
		{
			// Alonzo TooManyCollateralInputs (Mismatch RelLTEQ Word16) is
			// tag 19: the number of collateral inputs, then the limit.
			name: "too many collateral inputs",
			eras: []uint16{gledger.EraIdAlonzo, gledger.EraIdBabbage},
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				var collateral []any
				utxos := []preConwayTestUtxo{{good, 10_000_000}}
				for i := range byte(4) {
					in := preConwayTestInput(0x10 + i)
					collateral = append(collateral, []any{in.TxId.Bytes(), in.OutputIndex})
					utxos = append(utxos, preConwayTestUtxo{in, 10_000_000})
				}
				tx := preConwayTx(t, era, preConwayTxSpec{
					inputs:  []shelley.ShelleyTransactionInput{good},
					outputs: balanced,
					extra:   map[uint]any{13: collateral},
				})
				return tx, preConwayTestLedger(t, utxos...)
			},
			want: utxo("8213" + "82" + "04" + "03"),
		},
		{
			// A withdrawal that does not drain its account is
			// ShelleyIncompleteWithdrawals, tag 3 of
			// ShelleyLedgerPredFailure: a map from the account to the
			// Mismatch of the amount withdrawn and the balance
			// (Shelley/Rules/Ledger.hs; Cardano/Ledger/State/Account.hs,
			// categorizeWithdrawals).
			name: "incomplete withdrawal",
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				withdrawals, hexErr := hex.DecodeString(
					"a1" + "581de0" + kh + "1a004c4b40",
				)
				require.NoError(t, hexErr)
				tx := preConwayTx(t, era, preConwayTxSpec{
					inputs: []shelley.ShelleyTransactionInput{good},
					outputs: func(fee uint64) []any {
						return []any{preConwayTestOutput(0, 15_000_000-fee)}
					},
					extra: map[uint]any{5: cbor.RawMessage(withdrawals)},
				})
				return tx, preConwayTestLedgerBuilder(
					t, preConwayTestUtxo{good, 10_000_000},
				).WithRewardAccountBalance(keyHash, 3_000_000).Build()
			},
			want: func(_ *testing.T, era uint16) string {
				return preConwayWire(era,
					"8203"+"a1"+"581de0"+kh+"82"+"1a004c4b40"+"1a002dc6c0")
			},
		},
		{
			// An empty input set is InputSetEmptyUTxO, tag 3, and leaves
			// the outputs unfunded. One reply carries both failures.
			name: "empty input set and value not conserved",
			build: func(t *testing.T, era preConwayEra) (lcommon.Transaction, lcommon.LedgerState) {
				return spend(t, era, preConwayTxSpec{
					inputs: []shelley.ShelleyTransactionInput{},
					fee:    200_000,
				})
			},
			want: func(_ *testing.T, era uint16) string {
				return preConwayWire(
					era,
					preConwayUtxoItem(era, "8103"),
					preConwayUtxoItem(era, "8205"+"82"+"00"+"1a00989680"),
				)
			},
		},
	}
}

// TestLocalTxSubmissionRejectReason_PreConwayValidators validates real
// transactions with each Shelley-family era's validator and pins the whole
// rejection reply.
func TestLocalTxSubmissionRejectReason_PreConwayValidators(t *testing.T) {
	t.Parallel()
	for _, era := range preConwayEras() {
		for _, c := range preConwayCases() {
			if !c.runsIn(era.id) {
				continue
			}
			t.Run(era.name+"/"+c.name, func(t *testing.T) {
				t.Parallel()
				tx, ls := c.build(t, era)
				got := preConwayReply(t, era, tx, ls)
				assert.Equal(t, c.want(t, era.id), got)
			})
		}
	}
}

// preConwayValidatingMempool validates with the Babbage validator against a
// fixed ledger, as the node's mempool does.
type preConwayValidatingMempool struct {
	era preConwayEra
	ls  lcommon.LedgerState
}

func (v preConwayValidatingMempool) ValidateTx(tx lcommon.Transaction) error {
	return v.era.validate(tx, preConwayTestSlot, v.ls, v.era.pparams())
}

func (v preConwayValidatingMempool) ValidateTxWithOverlay(
	tx lcommon.Transaction,
	_ map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	_ *utxoref.StateOverlay,
) error {
	return v.ValidateTx(tx)
}

func preConwayCaseNamed(t *testing.T, name string) preConwayCase {
	t.Helper()
	for _, c := range preConwayCases() {
		if c.name == name {
			return c
		}
	}
	t.Fatalf("no case %q", name)
	return preConwayCase{}
}

// TestLocalTxSubmissionServerSubmitTx_PreConwayRejectReachesClient submits
// transactions that each era's real validator rejects through the
// local-tx-submission callback and the mempool, and checks that the callback
// returns the era's ApplyTxErr rather than an error that closes the
// connection.
func TestLocalTxSubmissionServerSubmitTx_PreConwayRejectReachesClient(
	t *testing.T,
) {
	t.Parallel()
	c := preConwayCaseNamed(t, "wrong network")
	for _, era := range preConwayEras() {
		t.Run(era.name, func(t *testing.T) {
			t.Parallel()
			tx, ls := c.build(t, era)
			o, _ := newTxSubmissionTestOuroboros(
				t,
				func(cfg *mempool.MempoolConfig) {
					cfg.Validator = preConwayValidatingMempool{era: era, ls: ls}
				},
			)
			err := o.localtxsubmissionServerSubmitTx(
				localTxSubmissionTestCtx(),
				olocaltxsubmission.MsgSubmitTxTransaction{
					EraId: era.id,
					Raw:   cbor.Tag{Number: 24, Content: tx.Cbor()},
				},
			)
			require.Error(t, err)
			var reason cborRejectReason
			require.ErrorAs(t, err, &reason)
			wire, marshalErr := reason.MarshalCBOR()
			require.NoError(t, marshalErr)
			assert.Equal(t, c.want(t, era.id), hex.EncodeToString(wire))
			_, decodeErr := gledger.NewTxSubmitErrorFromCbor(wire)
			require.NoError(t, decodeErr)
		})
	}
}

// TestLocalTxSubmissionConnection_BabbageValidatorRejectReachesClient drives
// a real Babbage validator rejection across a connection and reads the
// MsgRejectTx reason at the client.
func TestLocalTxSubmissionConnection_BabbageValidatorRejectReachesClient(
	t *testing.T,
) {
	t.Parallel()
	c := preConwayCaseNamed(t, "wrong network")
	var era preConwayEra
	for _, e := range preConwayEras() {
		if e.id == gledger.EraIdBabbage {
			era = e
		}
	}
	tx, ls := c.build(t, era)
	validationErr := era.validate(tx, preConwayTestSlot, ls, era.pparams())
	require.Error(t, validationErr)

	serverPipe, clientPipe := net.Pipe()
	t.Cleanup(func() {
		_ = serverPipe.Close()
		_ = clientPipe.Close()
	})
	logger := slog.New(slog.DiscardHandler)
	serverConnCh := make(chan *gouroboros.Connection, 1)
	serverErrCh := make(chan error, 1)
	go func() {
		serverConn, err := gouroboros.NewConnection(
			gouroboros.WithConnection(serverPipe),
			gouroboros.WithServer(true),
			gouroboros.WithNetworkMagic(42),
			gouroboros.WithLogger(logger),
			gouroboros.WithLocalTxSubmissionConfig(
				olocaltxsubmission.NewConfig(
					olocaltxsubmission.WithSubmitTxFunc(func(
						olocaltxsubmission.CallbackContext,
						olocaltxsubmission.MsgSubmitTxTransaction,
					) error {
						return localTxSubmissionRejectReason(
							gledger.EraIdBabbage,
							validationErr,
						)
					}),
				),
			),
		)
		if err != nil {
			serverErrCh <- err
			return
		}
		serverConnCh <- serverConn
	}()
	clientConn, err := gouroboros.NewConnection(
		gouroboros.WithConnection(clientPipe),
		gouroboros.WithNetworkMagic(42),
		gouroboros.WithLogger(logger),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = clientConn.Close(context.Background()) })
	select {
	case err := <-serverErrCh:
		t.Fatalf("server connection setup failed: %v", err)
	case serverConn := <-serverConnCh:
		t.Cleanup(func() { _ = serverConn.Close(context.Background()) })
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for server connection setup")
	}

	resultCh := make(chan error, 1)
	go func() {
		resultCh <- clientConn.LocalTxSubmission().Client.SubmitTx(
			gledger.EraIdBabbage,
			tx.Cbor(),
		)
	}()
	var submitErr error
	select {
	case submitErr = <-resultCh:
	case <-time.After(5 * time.Second):
		t.Fatal("SubmitTx did not return")
	}
	var rejected olocaltxsubmission.TransactionRejectedError
	require.ErrorAs(t, submitErr, &rejected)
	assert.Equal(
		t,
		c.want(t, gledger.EraIdBabbage),
		hex.EncodeToString(rejected.ReasonCbor),
	)
}

// TestPreConwayApplyTxErr_PartialAndUnrepresentable pins how a rejection
// with causes the encoder cannot represent is reported: the representable
// causes are sent and the rest are dropped, and only a rejection with none
// fails to encode (which closes the connection).
func TestPreConwayApplyTxErr_PartialAndUnrepresentable(t *testing.T) {
	t.Parallel()
	unmapped := errors.New("a cause that is not a ledger failure")
	for _, era := range preConwayEras() {
		t.Run(era.name, func(t *testing.T) {
			t.Parallel()
			emptyInputs := shelley.InputSetEmptyUtxoError{}
			joined := localTxSubmissionRejectReason(
				era.id,
				errors.Join(emptyInputs, unmapped),
			)
			reason, ok := joined.(cborRejectReason)
			require.True(t, ok, "InputSetEmpty with an unmapped cause must reply")
			wire, err := reason.MarshalCBOR()
			require.NoError(t, err)
			alone := localTxSubmissionRejectReason(era.id, emptyInputs)
			aloneWire, err := alone.(cborRejectReason).MarshalCBOR()
			require.NoError(t, err)
			assert.Equal(t, aloneWire, wire)

			none := localTxSubmissionRejectReason(era.id, unmapped)
			reason, ok = none.(cborRejectReason)
			require.True(t, ok)
			_, err = reason.MarshalCBOR()
			require.ErrorContains(t, err, "not representable")
		})
	}
}
