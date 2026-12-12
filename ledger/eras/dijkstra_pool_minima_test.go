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
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

// dijkstraPoolMinimaCert decodes a pool registration with the given cost and
// margin. A non-nil metadataHash is carried as the pool metadata hash.
func dijkstraPoolMinimaCert(
	t *testing.T,
	operator [28]byte,
	cost uint64,
	margin *big.Rat,
	metadataHash []byte,
) *lcommon.PoolRegistrationCertificate {
	t.Helper()
	var metadata any
	if metadataHash != nil {
		metadata = []any{"https://example.com/pool.json", metadataHash}
	}
	raw, err := cbor.Encode([]any{
		uint64(lcommon.CertificateTypePoolRegistration),
		operator[:],
		make([]byte, 32),
		uint64(0),
		cost,
		cbor.Rat{Rat: margin},
		append([]byte{0xe0}, operator[:]...),
		[]any{operator[:]},
		[]any{},
		metadata,
	})
	require.NoError(t, err)
	var cert lcommon.PoolRegistrationCertificate
	_, err = cbor.Decode(raw, &cert)
	require.NoError(t, err)
	return &cert
}

// A Dijkstra pool registration is accepted whatever its declared cost and
// margin, because the enacted minima only raise the amounts used when rewards
// are computed. Other pool rules still reject the same certificate.
func TestValidateTxDijkstraAcceptsPoolRegistrationBelowMinima(t *testing.T) {
	t.Parallel()

	signer := dijkstraScopingSignerHash()
	const minPoolCost = 340_000_000
	for _, tc := range []struct {
		name         string
		cost         uint64
		margin       *big.Rat
		metadataHash []byte
		wantErr      bool
	}{
		{name: "cost below minimum", cost: 0, margin: big.NewRat(1, 100)},
		{name: "cost one below minimum", cost: minPoolCost - 1, margin: big.NewRat(1, 100)},
		{name: "cost at minimum", cost: minPoolCost, margin: big.NewRat(1, 100)},
		{name: "margin zero", cost: minPoolCost, margin: big.NewRat(0, 1)},
		{name: "cost and margin below minima", cost: 0, margin: big.NewRat(1, 1000)},
		{
			name:         "other pool rule still rejects",
			cost:         0,
			margin:       big.NewRat(1, 1000),
			metadataHash: make([]byte, lcommon.Blake2b256Size+1),
			wantErr:      true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tx, state, params := newDijkstraScopingTxWithScript(
				t, dijkstraScopingPassingV3Script(t), true, func(b *gdijkstra.DijkstraTransactionBody) {
					b.TxCertificates = []lcommon.CertificateWrapper{{
						Type: uint(lcommon.CertificateTypePoolRegistration),
						Certificate: dijkstraPoolMinimaCert(
							t, signer, tc.cost, tc.margin, tc.metadataHash,
						),
					}}
				},
			)
			params.MinPoolCost = minPoolCost
			params.MinPoolMargin = &cbor.Rat{Rat: big.NewRat(150, 10_000)}
			refreshDijkstraTransactionBodyAndSignature(t, tx)

			err := ValidateTxDijkstra(
				tx,
				0,
				state,
				params,
			)
			if tc.wantErr {
				var metadataErr shelley.PoolMetadataHashTooBigError
				require.ErrorAs(t, err, &metadataErr)
				return
			}
			require.NoError(t, err)
		})
	}
}
