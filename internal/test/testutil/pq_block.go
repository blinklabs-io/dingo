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

package testutil

import (
	"bytes"
	"sync"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/kes"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/blinklabs-io/gouroboros/vrf"
	"github.com/stretchr/testify/require"
)

// PQKeys is a deterministic post-quantum pool: FN-DSA-512 cold key,
// KES hot key (Sum6KES-FN-DSA-512 unless Config selects another scheme) and a
// LaV VRF key under a shared public setup.
type PQKeys struct {
	// Config is the gate with its VRF public-setup seed. Shared by
	// reference; do not copy.
	Config *pqcrypto.Config
	// ColdSeed, VRFSeed and KESSeed are the secret seeds.
	ColdSeed []byte
	VRFSeed  [pqcrypto.VRFSeedSize]byte
	KESSeed  []byte
	// Issuer is the cold verification key object, the header's issuer key.
	Issuer []byte
	// VRFKey is the VRF verification key object.
	VRFKey []byte
	// HotVkey is the raw 32-byte KES root verification key.
	HotVkey []byte
	// KES is the period-0 hot secret key.
	KES *kes.SumSecretKey
	// OpCert is the issue-0, period-0 operational certificate.
	OpCert *ledger.OpCert
}

// PQEpochNonce is the epoch nonce PQBlock's VRF proof is made against.
var PQEpochNonce = bytes.Repeat([]byte{0x44}, 32)

var (
	pqKeysOnce sync.Once
	pqKeysVal  *PQKeys
	pqKeysErr  error

	hashedPQKeysOnce sync.Once
	hashedPQKeysVal  *PQKeys
	hashedPQKeysErr  error
)

// NewPQKeys returns the shared deterministic post-quantum pool. Key
// generation is slow, so it runs once per process.
func NewPQKeys(t testing.TB) *PQKeys {
	t.Helper()
	pqKeysOnce.Do(func() { pqKeysVal, pqKeysErr = buildPQKeys(0) })
	require.NoError(t, pqKeysErr)
	return pqKeysVal
}

// NewHashedCompactPQKeys is NewPQKeys for a network whose KES scheme is the
// hashed compact one.
func NewHashedCompactPQKeys(t testing.TB) *PQKeys {
	t.Helper()
	hashedPQKeysOnce.Do(func() {
		hashedPQKeysVal, hashedPQKeysErr = buildPQKeys(
			pqcrypto.AlgHashedCompactSum6KESFNDSA512,
		)
	})
	require.NoError(t, hashedPQKeysErr)
	return hashedPQKeysVal
}

func buildPQKeys(kesAlg pqcrypto.AlgID) (*PQKeys, error) {
	k := &PQKeys{
		Config:   &pqcrypto.Config{Enabled: true, KES: kesAlg},
		ColdSeed: bytes.Repeat([]byte{0x22}, 32),
		KESSeed:  bytes.Repeat([]byte{0x11}, 32),
	}
	copy(k.Config.VRFSeed[:], bytes.Repeat([]byte{0x42}, 32))
	copy(k.VRFSeed[:], bytes.Repeat([]byte{0x33}, 32))
	sk, vk, err := k.Config.KESScheme().KeyGen(k.KESSeed)
	if err != nil {
		return nil, err
	}
	k.KES, k.HotVkey = sk, vk
	k.OpCert, k.Issuer, err = ledger.CreateOpCertPQ(
		vk, 0, 0, pqcrypto.AlgFNDSA512, k.ColdSeed,
	)
	if err != nil {
		return nil, err
	}
	k.VRFKey, err = k.Config.VRFParams().PublicKeyObject(k.VRFSeed)
	return k, err
}

// PQBlock builds a Dijkstra block with an empty body at slot whose header
// carries post-quantum objects only, signed by k at KES period 0.
func PQBlock(t testing.TB, k *PQKeys, slot uint64) ledger.Block {
	t.Helper()
	body, err := cbor.Encode(dijkstra.DijkstraBlockBody{})
	require.NoError(t, err)
	nonce := lcommon.Nonce{Type: lcommon.NonceTypeNonce}
	copy(nonce.Value[:], PQEpochNonce)
	msg, err := vrf.MkInputVrfFromNonce(slot, nonce)
	require.NoError(t, err)
	out, proof, err := k.Config.VRFParams().Prove(k.VRFSeed, msg)
	require.NoError(t, err)
	bodyHash := lcommon.Blake2b256Hash(body)
	headerBody, err := cbor.Encode([]any{
		uint64(0), slot, make([]byte, 32), k.Issuer, k.VRFKey,
		[]any{out, proof},
		uint64(len(body)), bodyHash[:],
		[]any{
			k.HotVkey, k.OpCert.IssueNumber, k.OpCert.KesPeriod,
			k.OpCert.ColdSignature,
		},
		[]any{uint64(dijkstra.MinProtocolVersionDijkstra), uint64(0)},
		false, nil,
	})
	require.NoError(t, err)
	sig, err := pqcrypto.KESSignObject(k.KES, 0, headerBody)
	require.NoError(t, err)
	header, err := cbor.Encode([]any{cbor.RawMessage(headerBody), sig})
	require.NoError(t, err)
	blockCbor, err := cbor.Encode([]any{
		cbor.RawMessage(header), cbor.RawMessage(body),
	})
	require.NoError(t, err)
	block, err := ledger.NewBlockFromCbor(
		ledger.BlockTypeDijkstra,
		blockCbor,
		lcommon.VerifyConfig{SkipBodyHashValidation: true},
	)
	require.NoError(t, err)
	return block
}
