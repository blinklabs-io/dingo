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

package mithril

import (
	"encoding/hex"
	"encoding/json"
	"math/big"
	"os"
	"sync"
	"testing"

	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
	"github.com/stretchr/testify/require"
)

// snarkVectors is the reference output of testdata/snark/vecgen_main.rs.
type snarkVectors struct {
	Poseidon []struct {
		Inputs []string `json:"inputs"`
		Digest string   `json:"digest"`
	} `json:"poseidon"`
	HashToCurve []struct {
		Inputs []string `json:"inputs"`
		Point  string   `json:"point"`
	} `json:"hash_to_curve"`
	Message struct {
		Message string  `json:"message"`
		Element []uint8 `json:"element"`
	} `json:"message_collision_resistant"`
	Registrations []snarkVectorRegistration `json:"registrations"`
	Schnorr       struct {
		SigningKey string `json:"signing_key"`
		VKCanon    string `json:"vk_canonical"`
		VKJSONHex  string `json:"vk_json_hex"`
		MsgRoot    string `json:"msg_root"`
		MsgMessage string `json:"msg_message"`
		Unique     string `json:"unique_signature"`
		Standard   string `json:"standard_signature"`
		Prefix     string `json:"pobp_prefix"`
		Stake      uint64 `json:"pobp_stake"`
		Epoch      uint64 `json:"pobp_epoch"`
		Pool       string `json:"pobp_pool"`
		PoBPHex    string `json:"pobp_hex"`
	} `json:"schnorr"`
	Rigid struct {
		AVK    string `json:"next_aggregate_verification_key"`
		Snark  string `json:"next_aggregate_verification_key_snark"`
		Params string `json:"next_protocol_parameters"`
		Epoch  string `json:"current_epoch"`
		Hash   string `json:"hash"`
	} `json:"rigid_hash"`
}

type snarkVectorRegistration struct {
	PhiF    float64 `json:"phi_f"`
	M       uint64  `json:"m"`
	K       uint64  `json:"k"`
	AVKHex  string  `json:"snark_avk_hex"`
	Signers []struct {
		Stake      uint64  `json:"stake"`
		BLSVK      string  `json:"bls_vk"`
		SigningKey string  `json:"snark_signing_key"`
		VKCanon    string  `json:"snark_vk_canonical"`
		VKJSONHex  string  `json:"snark_vk_json_hex"`
		Target     []uint8 `json:"lottery_target"`
		Signatures []struct {
			LegacyHex *string `json:"legacy_hex"`
			Message   string  `json:"message"`
			Signature *struct {
				SignerIndex uint64   `json:"signer_index"`
				Sigma       []uint8  `json:"sigma"`
				Indexes     []uint64 `json:"indexes"`
				Snark       *struct {
					Schnorr struct {
						Commitment []uint8 `json:"commitment_point"`
						Response   []uint8 `json:"response"`
						Challenge  []uint8 `json:"challenge"`
					} `json:"schnorr_signature"`
					SignerIndex uint64 `json:"snark_signer_index"`
				} `json:"snark_signature"`
			} `json:"signature_json"`
		} `json:"signatures"`
	} `json:"signers"`
}

var (
	snarkVectorsOnce sync.Once
	snarkVectorsData snarkVectors
	snarkVectorsErr  error
)

func loadSnarkVectors(t *testing.T) *snarkVectors {
	t.Helper()
	snarkVectorsOnce.Do(func() {
		raw, err := os.ReadFile("testdata/snark/vectors.json")
		if err != nil {
			snarkVectorsErr = err
			return
		}
		snarkVectorsErr = json.Unmarshal(raw, &snarkVectorsData)
	})
	require.NoError(t, snarkVectorsErr)
	return &snarkVectorsData
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

func frFromHexLE(t *testing.T, s string) fr.Element {
	t.Helper()
	e, ok := frCanonicalFromLE(mustHex(t, s))
	require.True(t, ok, "non-canonical field element %s", s)
	return e
}

// recoverNonce inverts response = nonce - challenge*sk so a signature the
// reference produced from random nonce can be reproduced byte for byte.
func recoverNonce(response *big.Int, challenge *fr.Element, sk *big.Int) *big.Int {
	n := new(big.Int).Mul(scalarFromBase(challenge), sk)
	n.Add(n, response)
	return n.Mod(n, jubjubOrder)
}
