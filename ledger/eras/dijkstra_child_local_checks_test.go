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
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
)

// TestValidateTxDijkstraAppliesLocalChecksToChildLevels drives the production
// entry point with the offending content in a sub-transaction only. Child
// levels apply their effects to ledger state, so the pool margin floor and the
// protocol-version exclusion must cover them as they cover the enclosing body.
func TestValidateTxDijkstraAppliesLocalChecksToChildLevels(t *testing.T) {
	t.Parallel()
	operator := dijkstraScopingSignerHash()
	for _, tc := range []struct {
		name    string
		child   func(*testing.T) gdijkstra.DijkstraSubTransactionBody
		wantErr string
	}{
		{
			name: "pool margin below floor",
			child: func(t *testing.T) gdijkstra.DijkstraSubTransactionBody {
				return gdijkstra.DijkstraSubTransactionBody{
					TxCertificates: []lcommon.CertificateWrapper{{
						Type:        uint(lcommon.CertificateTypePoolRegistration),
						Certificate: dijkstraScopingPoolCert(t, operator),
					}},
				}
			},
			wantErr: "below minimum pool margin",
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
			tx, state, params := newDijkstraScopingTx(
				t, true, func(b *gdijkstra.DijkstraTransactionBody) {
					b.TxSubTransactions = cbor.NewSetType(
						[]gdijkstra.DijkstraSubTransaction{
							{Body: tc.child(t)},
						},
						true,
					)
				},
			)
			err := ValidateTxDijkstra(tx, 0, state, params)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// TestValidateTxDijkstraSkipsChildMarginFloorWhenInvalid pins the validity
// scoping for child levels: a declared-invalid transaction applies only its
// collateral, so its sub-transactions' pool registrations never reach the
// ENTITIES transition and the margin floor must not reject them.
func TestValidateTxDijkstraSkipsChildMarginFloorWhenInvalid(t *testing.T) {
	t.Parallel()
	tx, state, params := newDijkstraScopingTx(
		t, false, func(b *gdijkstra.DijkstraTransactionBody) {
			b.TxSubTransactions = cbor.NewSetType(
				[]gdijkstra.DijkstraSubTransaction{{
					Body: gdijkstra.DijkstraSubTransactionBody{
						TxCertificates: []lcommon.CertificateWrapper{{
							Type: uint(
								lcommon.CertificateTypePoolRegistration,
							),
							Certificate: dijkstraScopingPoolCert(
								t, dijkstraScopingSignerHash(),
							),
						}},
					},
				}},
				true,
			)
		},
	)
	err := ValidateTxDijkstra(tx, 0, state, params)
	if err != nil {
		require.NotContains(t, err.Error(), "below minimum pool margin")
	}
}
