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
	"bytes"
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// A stored Leios key with no possession proof means a key that was verified
// when it registered and was read back from a ledger state snapshot. A
// certificate must never produce one, or an unverified key would be counted
// as verified.
func TestPoolRegistrationFromCertificateRejectsAKeyWithoutProof(
	t *testing.T,
) {
	t.Parallel()

	cert := func(key *lcommon.LeiosKey) *lcommon.PoolRegistrationCertificate {
		return &lcommon.PoolRegistrationCertificate{
			Margin:   cbor.Rat{Rat: big.NewRat(1, 2)},
			LeiosKey: key,
		}
	}

	_, err := PoolRegistrationFromCertificate(
		cert(&lcommon.LeiosKey{PublicKey: bytes.Repeat([]byte{0x01}, 96)}),
		10,
	)
	require.ErrorIs(t, err, ErrLeiosKeyWithoutProof)

	reg, err := PoolRegistrationFromCertificate(
		cert(&lcommon.LeiosKey{
			PublicKey:       bytes.Repeat([]byte{0x01}, 96),
			PossessionProof: bytes.Repeat([]byte{0x02}, 48),
		}),
		10,
	)
	require.NoError(t, err)
	require.Len(t, reg.LeiosKeyPossessionProof, 48)

	_, err = PoolRegistrationFromCertificate(cert(nil), 10)
	require.NoError(t, err)
}
