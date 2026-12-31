// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mempool

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/stretchr/testify/require"
)

var errValidatedInAnotherEra = errors.New("validated in another era")

// eraLedger stands in for a ledger in one era. As ledger.TranslateSubmittedTx
// does, it refuses a transaction of a later era, and it validates only its own.
type eraLedger struct{ era uint }

func (l *eraLedger) TranslateSubmittedTx(
	tx gledger.Transaction,
) (gledger.Transaction, error) {
	if uint(tx.Type()) > l.era {
		return nil, &gledger.EraMismatch{
			OtherEra:  eraInfo(uint(tx.Type())),
			LedgerEra: eraInfo(l.era),
		}
	}
	return tx, nil
}

func eraInfo(era uint) gledger.EraInfo {
	return gledger.EraInfo{
		Index: uint8(era),
		Name:  gledger.GetEraById(uint8(era)).Name,
	}
}

func (l *eraLedger) ValidateTx(tx gledger.Transaction) error {
	if uint(tx.Type()) != l.era {
		return errValidatedInAnotherEra
	}
	return nil
}

func (l *eraLedger) ValidateTxWithOverlay(
	tx gledger.Transaction,
	_ map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	_ *utxoref.StateOverlay,
) error {
	return l.ValidateTx(tx)
}

var (
	eraTestHash28  = bytes.Repeat([]byte{0x11}, 28)
	eraTestHash32  = bytes.Repeat([]byte{0x22}, 32)
	eraTestAddress = append([]byte{0x60}, eraTestHash28...)
	eraTestInput   = []any{eraTestHash32, uint64(0)}
	eraTestCred    = []any{uint64(0), eraTestHash28}
)

// eraTestTx encodes a payment as a client sends it, without an era. Alonzo and
// later envelopes have a validity flag, earlier ones do not.
func eraTestTx(
	t *testing.T,
	ledgerEra uint,
	change func(body map[uint]any),
) []byte {
	t.Helper()
	body := map[uint]any{
		0: []any{eraTestInput},
		1: []any{[]any{eraTestAddress, uint64(1_000_000)}},
		2: uint64(170_000),
		3: uint64(1000),
	}
	if change != nil {
		change(body)
	}
	envelope := []any{body, map[uint]any{}, true, nil}
	if ledgerEra < alonzo.EraIdAlonzo {
		envelope = []any{body, map[uint]any{}, nil}
	}
	raw, err := cbor.Encode(envelope)
	require.NoError(t, err)
	return raw
}

// poolRegistration is the certificate of the eras before Dijkstra.
func poolRegistration() []any {
	return []any{
		uint64(3), eraTestHash28, eraTestHash32, uint64(1), uint64(1),
		cbor.Tag{Number: 30, Content: []any{uint64(1), uint64(2)}},
		append([]byte{0xe0}, eraTestHash28...),
		[]any{eraTestHash28}, []any{}, nil,
	}
}

// referenceScriptOutput is a map output that carries a script of language.
func referenceScriptOutput(t *testing.T, language uint) map[uint]any {
	t.Helper()
	script, err := cbor.Encode(
		[]any{uint64(language), []byte{0x45, 0x01, 0x01, 0x00, 0x49, 0x81}},
	)
	require.NoError(t, err)
	return map[uint]any{
		0: eraTestAddress,
		1: uint64(1_000_000),
		3: cbor.Tag{Number: cbor.CborTagCbor, Content: script},
	}
}

func TestAPISubmissionIsJudgedInTheLedgerEra(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		ledgerEra uint
		change    func(t *testing.T, body map[uint]any)
	}{
		{name: "babbage", ledgerEra: babbage.EraIdBabbage},
		{
			name:      "babbage with a PlutusV2 reference script",
			ledgerEra: babbage.EraIdBabbage,
			change: func(t *testing.T, body map[uint]any) {
				body[1] = []any{referenceScriptOutput(t, 2)}
			},
		},
		{
			name:      "babbage with a pool registration",
			ledgerEra: babbage.EraIdBabbage,
			change: func(_ *testing.T, body map[uint]any) {
				body[4] = []any{poolRegistration()}
			},
		},
		{name: "alonzo", ledgerEra: alonzo.EraIdAlonzo},
		{name: "mary", ledgerEra: mary.EraIdMary},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw := eraTestTx(t, tc.ledgerEra, func(body map[uint]any) {
				if tc.change != nil {
					tc.change(t, body)
				}
			})
			// The APIs try the newest era first: Ogmios always, the others
			// for the Alonzo envelope.
			guess := uint(conway.EraIdConway)
			if tc.ledgerEra >= alonzo.EraIdAlonzo {
				detected, err := safedecode.TransactionType(raw)
				require.NoError(t, err)
				require.Equal(t, guess, detected)
			}
			sent, err := safedecode.Transaction(guess, raw)
			require.NoError(t, err)

			m := newTestMempoolWithValidator(t, &eraLedger{era: tc.ledgerEra})
			t.Cleanup(
				func() { require.NoError(t, m.Stop(context.Background())) },
			)
			require.NoError(t, m.AddTransaction(
				WithAPISubmission(t.Context()), guess, raw,
			))

			stored, ok := m.GetTransaction(sent.Hash().String())
			require.True(t, ok)
			require.Equal(t, tc.ledgerEra, stored.Type)
			require.Equal(t, raw, stored.Cbor)
			consumer := m.AddConsumer(newTestConnectionId(6459))
			require.NotNil(t, consumer)
			relayed := consumer.NextTx(false)
			require.NotNil(t, relayed)
			require.Equal(t, tc.ledgerEra, relayed.Type)
		})
	}
}

// A peer or a node-to-client client names the era of its transaction, and a
// node answers it with the mismatch.
func TestSubmissionThatNamesItsEraKeepsTheMismatch(t *testing.T) {
	t.Parallel()
	m := newTestMempoolWithValidator(t, &eraLedger{era: babbage.EraIdBabbage})
	t.Cleanup(func() { require.NoError(t, m.Stop(context.Background())) })

	err := m.AddTransaction(
		t.Context(),
		conway.EraIdConway,
		eraTestTx(t, babbage.EraIdBabbage, nil),
	)

	var mismatch *gledger.EraMismatch
	require.ErrorAs(t, err, &mismatch)
}

// A node of the ledger's era does not decode what a later era introduced, so
// reading such a transaction in the ledger's era must not admit it.
func TestAPISubmissionWithLaterEraContentKeepsTheMismatch(t *testing.T) {
	t.Parallel()
	// {voter: {action id: [yes, no anchor]}}
	votes := cbor.RawMessage(bytes.Join([][]byte{
		{0xa1, 0x82, 0x02, 0x58, 0x1c}, eraTestHash28,
		{0xa1, 0x82, 0x58, 0x20}, eraTestHash32,
		{0x00, 0x82, 0x01, 0xf6},
	}, nil))
	certificates := []any{[]any{uint64(0), eraTestCred}}
	for _, tc := range []struct {
		name      string
		ledgerEra uint
		change    func(t *testing.T, body map[uint]any)
	}{
		{"votes", babbage.EraIdBabbage, func(_ *testing.T, b map[uint]any) {
			b[19] = votes
		}},
		{"proposals", babbage.EraIdBabbage, func(_ *testing.T, b map[uint]any) {
			b[20] = []any{[]any{
				uint64(1),
				append([]byte{0xe0}, eraTestHash28...),
				[]any{uint64(6)},
				[]any{"https://example.invalid", eraTestHash32},
			}}
		}},
		{
			"treasury value", babbage.EraIdBabbage,
			func(_ *testing.T, b map[uint]any) { b[21] = uint64(1) },
		},
		{
			"donation", babbage.EraIdBabbage,
			func(_ *testing.T, b map[uint]any) { b[22] = uint64(1) },
		},
		{
			"conway certificate", babbage.EraIdBabbage,
			func(_ *testing.T, b map[uint]any) {
				b[4] = []any{[]any{uint64(7), eraTestCred, uint64(2_000_000)}}
			},
		},
		{
			"tagged certificate set", babbage.EraIdBabbage,
			func(_ *testing.T, b map[uint]any) {
				b[4] = cbor.Tag{Number: 258, Content: certificates}
			},
		},
		{
			// Dijkstra added a Leios key, here null, before the pledge.
			"Dijkstra pool registration", babbage.EraIdBabbage,
			func(_ *testing.T, b map[uint]any) {
				b[4] = []any{slices.Insert(poolRegistration(), 3, any(nil))}
			},
		},
		{
			"PlutusV3 reference script", babbage.EraIdBabbage,
			func(t *testing.T, b map[uint]any) {
				b[1] = []any{referenceScriptOutput(t, 3)}
			},
		},
		{
			"PlutusV4 reference script", babbage.EraIdBabbage,
			func(t *testing.T, b map[uint]any) {
				b[1] = []any{referenceScriptOutput(t, 4)}
			},
		},
		{
			"PlutusV3 reference script on the collateral return",
			babbage.EraIdBabbage,
			func(t *testing.T, b map[uint]any) {
				b[16] = referenceScriptOutput(t, 3)
			},
		},
		{
			"reference inputs on alonzo", alonzo.EraIdAlonzo,
			func(_ *testing.T, b map[uint]any) { b[18] = []any{eraTestInput} },
		},
		{
			"tagged certificate set on alonzo", alonzo.EraIdAlonzo,
			func(_ *testing.T, b map[uint]any) {
				b[4] = cbor.Tag{Number: 258, Content: certificates}
			},
		},
		{
			"required signers on mary", mary.EraIdMary,
			func(_ *testing.T, b map[uint]any) { b[14] = []any{eraTestHash28} },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw := eraTestTx(t, tc.ledgerEra, func(body map[uint]any) {
				tc.change(t, body)
			})
			// The era the API guesses is the newest the decoder reads these
			// bytes in; Conway refuses what only Dijkstra introduced.
			guess, err := safedecode.TransactionType(raw)
			require.NoError(t, err)
			sent, err := safedecode.Transaction(guess, raw)
			require.NoError(t, err, "a later era must read these bytes")

			m := newTestMempoolWithValidator(t, &eraLedger{era: tc.ledgerEra})
			t.Cleanup(
				func() { require.NoError(t, m.Stop(context.Background())) },
			)
			err = m.AddTransaction(
				WithAPISubmission(t.Context()), guess, raw,
			)

			var mismatch *gledger.EraMismatch
			require.ErrorAs(t, err, &mismatch)
			_, ok := m.GetTransaction(sent.Hash().String())
			require.False(t, ok)
		})
	}
}
