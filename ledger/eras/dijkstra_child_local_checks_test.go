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

package eras

import (
	"crypto/ed25519"
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

const dijkstraChildFunds = uint64(2_000_000)

var dijkstraChildInput = shelley.MustNewShelleyTransactionInput(
	"f328b482a1aae768e4a796380f49e021d9c21f70d3c12cb186b188dedfc0ee99",
	0,
)

// newDijkstraChildScopingTx wraps newDijkstraScopingTx with one sub-transaction
// carrying body. The child spends its own input, pays its proposal deposits
// from its own output, and is signed by the fixture key, so the batch carries
// no defect beyond the content under test.
func newDijkstraChildScopingTx(
	t *testing.T,
	valid bool,
	body gdijkstra.DijkstraSubTransactionBody,
) (*gdijkstra.DijkstraTransaction, lcommon.LedgerState, *gdijkstra.DijkstraProtocolParameters) {
	t.Helper()
	change := dijkstraChildFunds
	for _, proposal := range body.TxProposalProcedures {
		change -= proposal.PPDeposit
	}
	body.TxInputs = conway.NewConwayTransactionInputSet(
		[]shelley.ShelleyTransactionInput{dijkstraChildInput},
	)
	body.TxOutputs = []gdijkstra.DijkstraTransactionOutput{{
		Output: babbage.BabbageTransactionOutput{
			OutputAddress: newTestKeyAddress(t),
			OutputAmount:  mary.MaryTransactionOutputValue{Amount: change},
		},
	}}
	bodyCbor, err := cbor.Encode(&body)
	require.NoError(t, err)
	body.SetCbor(bodyCbor)
	seed := make([]byte, ed25519.SeedSize)
	seed[0] = 0x77
	privateKey := ed25519.NewKeyFromSeed(seed)
	bodyID := body.Id()
	child := gdijkstra.DijkstraSubTransaction{
		Body: body,
		WitnessSet: gdijkstra.DijkstraTransactionWitnessSet{
			VkeyWitnesses: cbor.NewSetType(
				[]lcommon.VkeyWitness{{
					Vkey:      privateKey.Public().(ed25519.PublicKey),
					Signature: ed25519.Sign(privateKey, bodyID[:]),
				}},
				false,
			),
		},
	}
	tx, state, params := newDijkstraScopingTx(
		t, valid, func(b *gdijkstra.DijkstraTransactionBody) {
			b.TxSubTransactions = cbor.NewSetType(
				[]gdijkstra.DijkstraSubTransaction{child},
				true,
			)
		},
	)
	state.(*dijkstraScopingState).mockLedgerState.addUtxo(
		dijkstraChildInput,
		newTestOutput(dijkstraChildFunds),
	)
	return tx, state, params
}

// TestValidateTxDijkstraAppliesLocalChecksToChildLevels drives the production
// entry point with the offending content in a sub-transaction only. Child
// levels apply their effects to ledger state, so the pool rules and the
// protocol-version exclusion must cover them as they cover the enclosing body.
func TestValidateTxDijkstraAppliesLocalChecksToChildLevels(t *testing.T) {
	t.Parallel()
	operator := dijkstraScopingSignerHash()
	for _, tc := range []struct {
		name    string
		child   func(*testing.T) gdijkstra.DijkstraSubTransactionBody
		wantErr string
		floor   bool
	}{
		{
			name:  "pool margin below floor",
			floor: true,
			child: func(t *testing.T) gdijkstra.DijkstraSubTransactionBody {
				return gdijkstra.DijkstraSubTransactionBody{
					TxCertificates: []lcommon.CertificateWrapper{{
						Type: uint(lcommon.CertificateTypePoolRegistration),
						Certificate: dijkstraPoolMinimaCert(
							t, operator, 0, big.NewRat(1, 1000), nil,
						),
					}},
				}
			},
			wantErr: "below minimum pool margin",
		},
		{
			name: "pool registration with an oversized metadata hash",
			child: func(t *testing.T) gdijkstra.DijkstraSubTransactionBody {
				return gdijkstra.DijkstraSubTransactionBody{
					TxCertificates: []lcommon.CertificateWrapper{{
						Type: uint(lcommon.CertificateTypePoolRegistration),
						Certificate: dijkstraPoolMinimaCert(
							t, operator, 0, big.NewRat(1, 1000),
							make([]byte, lcommon.Blake2b256Size+1),
						),
					}},
				}
			},
			wantErr: "metadata hash",
		},
		{
			name: "parameter change sets protocol version",
			child: func(t *testing.T) gdijkstra.DijkstraSubTransactionBody {
				return gdijkstra.DijkstraSubTransactionBody{
					TxProposalProcedures: []gdijkstra.DijkstraProposalProcedure{
						dijkstraScopingProposal(
							t, 1_000,
							&gdijkstra.DijkstraParameterChangeGovAction{
								ParamUpdate: gdijkstra.DijkstraProtocolParameterUpdate{
									ProtocolVersion: &lcommon.ProtocolParametersProtocolVersion{
										Major: gdijkstra.MinProtocolVersionDijkstra,
									},
								},
							},
							lcommon.GovActionTypeParameterChange,
						),
					},
				}
			},
			wantErr: "ParameterChange must not set protocol-version",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tx, state, params := newDijkstraChildScopingTx(
				t, true, tc.child(t),
			)
			if tc.floor {
				state.(*dijkstraScopingState).floor = dijkstraScopingMarginFloor
			}
			err := ValidateTxDijkstra(tx, 0, state, params)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// TestValidateTxDijkstraSkipsChildPoolRulesWhenInvalid pins the validity
// scoping for child levels: a declared-invalid transaction applies only its
// collateral, so its sub-transactions' pool registrations never reach the
// ENTITIES transition and the pool rules must not reject them.
func TestValidateTxDijkstraSkipsChildPoolRulesWhenInvalid(t *testing.T) {
	t.Parallel()
	tx, state, params := newDijkstraChildScopingTx(
		t, false, gdijkstra.DijkstraSubTransactionBody{
			TxCertificates: []lcommon.CertificateWrapper{{
				Type: uint(lcommon.CertificateTypePoolRegistration),
				Certificate: dijkstraPoolMinimaCert(
					t, dijkstraScopingSignerHash(), 0, big.NewRat(1, 1000),
					make([]byte, lcommon.Blake2b256Size+1),
				),
			}},
		},
	)
	require.NoError(t, ValidateTxDijkstra(tx, 0, state, params))
}

// A declared-invalid transaction applies only its collateral, so the margin
// floor must not reject a sub-transaction's pool registration either.
func TestValidateTxDijkstraSkipsChildMarginFloorWhenInvalid(t *testing.T) {
	t.Parallel()
	tx, state, params := newDijkstraChildScopingTx(
		t, false, gdijkstra.DijkstraSubTransactionBody{
			TxCertificates: []lcommon.CertificateWrapper{{
				Type: uint(lcommon.CertificateTypePoolRegistration),
				Certificate: dijkstraPoolMinimaCert(
					t, dijkstraScopingSignerHash(), 0, big.NewRat(1, 1000), nil,
				),
			}},
		},
	)
	state.(*dijkstraScopingState).floor = dijkstraScopingMarginFloor
	require.NoError(t, ValidateTxDijkstra(tx, 0, state, params))
}
