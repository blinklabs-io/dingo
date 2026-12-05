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

package models

import (
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// TestPoolRegistrationFromCertificateRecordsPresence pins that a registration
// built from a certificate records a relay port 0 apart from an absent port,
// and metadata with an empty URL and an empty hash apart from absent metadata,
// which the stored values alone cannot tell apart.
func TestPoolRegistrationFromCertificateRecordsPresence(t *testing.T) {
	t.Parallel()
	zero := uint32(0)
	for _, port := range []*uint32{&zero, nil} {
		for _, metadata := range []*lcommon.PoolMetadata{
			{Hash: lcommon.PoolMetadataHash{}}, nil,
		} {
			cert := &lcommon.PoolRegistrationCertificate{
				Margin:       cbor.Rat{Rat: big.NewRat(1, 2)},
				Relays:       []lcommon.PoolRelay{{Port: port}},
				PoolMetadata: metadata,
			}
			reg, err := PoolRegistrationFromCertificate(cert, 10)
			require.NoError(t, err)
			require.NotNil(t, reg.MetadataPresent)
			require.Equal(t, metadata != nil, reg.HasMetadata())
			require.Empty(t, reg.MetadataUrl)
			require.Empty(t, reg.MetadataHash)
			require.Len(t, reg.Relays, 1)
			require.NotNil(t, reg.Relays[0].PortPresent)
			require.Equal(t, port != nil, reg.Relays[0].HasPort())
			require.Zero(t, reg.Relays[0].Port)
		}
	}
}

// TestPoolRegistrationPresenceInferredForLegacyRows pins the inference for
// rows written before the presence flags: a non-zero port and a non-empty
// metadata URL or hash count as present.
func TestPoolRegistrationPresenceInferredForLegacyRows(t *testing.T) {
	t.Parallel()
	require.False(t, (&PoolRegistrationRelay{}).HasPort())
	require.True(t, (&PoolRegistrationRelay{Port: 3001}).HasPort())
	require.False(t, (&PoolRegistration{}).HasMetadata())
	require.True(t, (&PoolRegistration{MetadataUrl: "u"}).HasMetadata())
	require.True(t, (&PoolRegistration{MetadataHash: []byte{1}}).HasMetadata())
}
