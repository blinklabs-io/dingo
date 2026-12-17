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
	return pqBlock(t, k, slot, false)
}

// PQBlockVRFFree is PQBlock with an empty VRF key, output and proof, the
// header of a network whose leader schedule is public.
func PQBlockVRFFree(t testing.TB, k *PQKeys, slot uint64) ledger.Block {
	t.Helper()
	return pqBlock(t, k, slot, true)
}

func pqBlock(t testing.TB, k *PQKeys, slot uint64, vrfFree bool) ledger.Block {
	t.Helper()
	body, err := cbor.Encode(dijkstra.DijkstraBlockBody{})
	require.NoError(t, err)
	nonce := lcommon.Nonce{Type: lcommon.NonceTypeNonce}
	copy(nonce.Value[:], PQEpochNonce)
	msg, err := vrf.MkInputVrfFromNonce(slot, nonce)
	require.NoError(t, err)
	out, proof, err := k.Config.VRFParams().Prove(k.VRFSeed, msg)
	require.NoError(t, err)
	vrfKey := k.VRFKey
	if vrfFree {
		vrfKey, out, proof = []byte{}, []byte{}, []byte{}
	}
	bodyHash := lcommon.Blake2b256Hash(body)
	headerBody, err := cbor.Encode([]any{
		uint64(0), slot, make([]byte, 32), k.Issuer, vrfKey,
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

// PoolKeyHash is the pool the keys issue blocks for: the Blake2b-224 hash of
// the cold verification key object.
func (k *PQKeys) PoolKeyHash() lcommon.PoolKeyHash {
	return lcommon.PoolKeyHash(lcommon.Blake2b224Hash(k.Issuer))
}

// ReuseConfig returns a gate like Config with operational certificate reuse
// on. It is a new value, not a copy, because a Config must not be copied.
func (k *PQKeys) ReuseConfig() *pqcrypto.Config {
	cfg := &pqcrypto.Config{Enabled: true, OpCertReuse: true}
	cfg.VRFSeed = k.Config.VRFSeed
	return cfg
}

// RotatedOpCert returns a certificate for the same hot key with another issue
// number, as a pool issues when it rotates credentials.
func (k *PQKeys) RotatedOpCert(
	t testing.TB,
	issueNumber, kesPeriod uint64,
) *ledger.OpCert {
	t.Helper()
	cert, _, err := ledger.CreateOpCertPQ(
		k.HotVkey, issueNumber, kesPeriod, pqcrypto.AlgFNDSA512, k.ColdSeed,
	)
	require.NoError(t, err)
	return cert
}

// PQReuseBlock builds a Dijkstra block under operational certificate reuse
// extending prevHash: the issuer is the pool key hash, and the certificate
// carries the cold key and signature when introduce is true and an empty auth
// otherwise. The KES period is 0, so cert must start at period 0.
func PQReuseBlock(
	t testing.TB,
	k *PQKeys,
	cert *ledger.OpCert,
	slot uint64,
	prevHash []byte,
	introduce bool,
) ledger.Block {
	t.Helper()
	return pqReuseBlock(t, k, cert, slot, prevHash, introduce, false)
}

// PQReuseBlockVRFFree is PQReuseBlock with an empty VRF key, output and proof.
func PQReuseBlockVRFFree(
	t testing.TB,
	k *PQKeys,
	cert *ledger.OpCert,
	slot uint64,
	prevHash []byte,
	introduce bool,
) ledger.Block {
	t.Helper()
	return pqReuseBlock(t, k, cert, slot, prevHash, introduce, true)
}

func pqReuseBlock(
	t testing.TB,
	k *PQKeys,
	cert *ledger.OpCert,
	slot uint64,
	prevHash []byte,
	introduce bool,
	vrfFree bool,
) ledger.Block {
	t.Helper()
	body, err := cbor.Encode(dijkstra.DijkstraBlockBody{})
	require.NoError(t, err)
	nonce := lcommon.Nonce{Type: lcommon.NonceTypeNonce}
	copy(nonce.Value[:], PQEpochNonce)
	msg, err := vrf.MkInputVrfFromNonce(slot, nonce)
	require.NoError(t, err)
	out, proof, err := k.Config.VRFParams().Prove(k.VRFSeed, msg)
	require.NoError(t, err)
	vrfKey := k.VRFKey
	if vrfFree {
		vrfKey, out, proof = []byte{}, []byte{}, []byte{}
	}
	bodyHash := lcommon.Blake2b256Hash(body)
	pool := k.PoolKeyHash()
	auth := []any{}
	if introduce {
		auth = append(auth, []any{k.Issuer, cert.ColdSignature})
	}
	if prevHash == nil {
		prevHash = make([]byte, 32)
	}
	headerBody, err := cbor.Encode([]any{
		uint64(0), slot, prevHash, pool.Bytes(), vrfKey,
		[]any{out, proof},
		uint64(len(body)), bodyHash[:],
		[]any{k.HotVkey, cert.IssueNumber, cert.KesPeriod, auth},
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
