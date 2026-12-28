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
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
)

// Vectors below come from mithril-common's protocol_message.rs
// (golden_compute_hash) and mithril-stm's aggregate_key.rs (golden AVK
// encodings), Mithril release 2650.0.
const (
	rigidGoldenLegacyHash = "71dee1e558cd647cdbc219a24b766940f568e7e8287c30a8292209ef11666e03"
	rigidGoldenHash       = "11d1860064cf48bc112d372c718d26304c8be1945fb48f8f0f36480c658ad41c"

	// AggregateVerificationKeyForSnark golden encodings: the legacy layout
	// (root || total_stake BE), the CBOR v1 layout, and the rigid slot
	// (root || total_stake LE) both must project to.
	rigidGoldenAVKLegacyHex = "18925380a428e72dbd285a53d0768b6bd6262795b81517dbdc959fbea1c9bf2a0000000000000003"
	rigidGoldenAVKCBORHex   = "01a2766d65726b6c655f747265655f636f6d6d69746d656e74a264726f6f749820181818921853188018a4182818e7182d18bd1828185a185318d01876188b186b18d618261827189518b8151718db18dc1895189f18be18a118c918bf182a66686173686572f66b746f74616c5f7374616b6503"
	rigidGoldenAVKSlotHex   = "18925380a428e72dbd285a53d0768b6bd6262795b81517dbdc959fbea1c9bf2a0300000000000000"
)

func rigidTestMessage(parts map[string]string) ProtocolMessage {
	return ProtocolMessage{MessageParts: parts, HashScheme: "rigid"}
}

func TestProtocolMessageComputeHashLegacyGolden(t *testing.T) {
	t.Parallel()

	parts := map[string]string{
		"snapshot_digest":                 "snapshot-digest-123",
		"next_aggregate_verification_key": "next-avk-123",
	}
	require.Equal(t, rigidGoldenLegacyHash,
		ProtocolMessage{MessageParts: parts}.ComputeHash())
	require.Equal(t, rigidGoldenLegacyHash,
		ProtocolMessage{MessageParts: parts, HashScheme: "legacy"}.ComputeHash())
}

func TestProtocolMessageComputeHashRigidGolden(t *testing.T) {
	t.Parallel()

	avk := append(bytes.Repeat([]byte{0xCC}, 32), make([]byte, 8)...)
	msg := rigidTestMessage(map[string]string{
		"snapshot_digest":                       "snapshot-digest-123",
		"next_aggregate_verification_key_snark": hex.EncodeToString(avk),
		"next_protocol_parameters": hex.EncodeToString(
			bytes.Repeat([]byte{0xDD}, 32),
		),
		"current_epoch": "42",
	})
	require.Equal(t, rigidGoldenHash, msg.ComputeHash())
}

// rigidOracle builds the preimage from the layout in protocol_message.rs
// rather than from the production code.
func rigidOracle(digest, avkSlot, params []byte, epoch uint64) string {
	var pre []byte
	pre = append(pre, "digest"...)
	pre = append(pre, digest...)
	pre = append(pre, "next_aggregate_verification_key"...)
	pre = append(pre, avkSlot...)
	pre = append(pre, "next_protocol_parameters"...)
	pre = append(pre, params...)
	pre = append(pre, "current_epoch"...)
	pre = binary.LittleEndian.AppendUint64(pre, epoch)
	sum := sha256.Sum256(pre)
	return hex.EncodeToString(sum[:])
}

func TestProtocolMessageRigidHashSlots(t *testing.T) {
	t.Parallel()

	slot, err := hex.DecodeString(rigidGoldenAVKSlotHex)
	require.NoError(t, err)
	params := bytes.Repeat([]byte{0xDD}, 32)
	emptyDigest := sha256.Sum256(nil)
	zeroAVK := make([]byte, 40)
	zeroParams := make([]byte, 32)
	paramsHex := hex.EncodeToString(params)

	cases := []struct {
		name  string
		parts map[string]string
		want  string
	}{
		{
			name: "legacy encoded snark avk",
			parts: map[string]string{
				"next_aggregate_verification_key_snark": rigidGoldenAVKLegacyHex,
				"next_protocol_parameters":              paramsHex,
				"current_epoch":                         "7",
			},
			want: rigidOracle(emptyDigest[:], slot, params, 7),
		},
		{
			name: "cbor v1 encoded snark avk",
			parts: map[string]string{
				"next_aggregate_verification_key_snark": rigidGoldenAVKCBORHex,
				"next_protocol_parameters":              paramsHex,
				"current_epoch":                         "7",
			},
			want: rigidOracle(emptyDigest[:], slot, params, 7),
		},
		{
			name: "undecodable avk collapses to zeros",
			parts: map[string]string{
				"next_aggregate_verification_key_snark": "zz",
				"next_protocol_parameters":              paramsHex,
				"current_epoch":                         "7",
			},
			want: rigidOracle(emptyDigest[:], zeroAVK, params, 7),
		},
		{
			name: "avk root of the wrong width collapses to zeros",
			parts: map[string]string{
				"next_aggregate_verification_key_snark": hex.EncodeToString(
					make([]byte, 41),
				),
				"next_protocol_parameters": paramsHex,
				"current_epoch":            "7",
			},
			want: rigidOracle(emptyDigest[:], zeroAVK, params, 7),
		},
		{
			name: "short parameters collapse to zeros",
			parts: map[string]string{
				"next_aggregate_verification_key_snark": rigidGoldenAVKLegacyHex,
				"next_protocol_parameters":              "dddd",
				"current_epoch":                         "7",
			},
			want: rigidOracle(emptyDigest[:], slot, zeroParams, 7),
		},
		{
			name: "non decimal epoch collapses to zero",
			parts: map[string]string{
				"next_aggregate_verification_key_snark": rigidGoldenAVKLegacyHex,
				"next_protocol_parameters":              paramsHex,
				"current_epoch":                         "0x7",
			},
			want: rigidOracle(emptyDigest[:], slot, params, 0),
		},
		{
			name: "plus sign epoch parses like Rust u64",
			parts: map[string]string{
				"next_aggregate_verification_key_snark": rigidGoldenAVKLegacyHex,
				"next_protocol_parameters":              paramsHex,
				"current_epoch":                         "+7",
			},
			want: rigidOracle(emptyDigest[:], slot, params, 7),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, rigidTestMessage(tc.parts).ComputeHash())
		})
	}
}

// The digest segment hashes every part except the three that have their own
// slot, in the legacy order; next_aggregate_verification_key stays in it.
func TestProtocolMessageRigidDigestSegment(t *testing.T) {
	t.Parallel()

	slot, err := hex.DecodeString(rigidGoldenAVKSlotHex)
	require.NoError(t, err)
	params := bytes.Repeat([]byte{0xDD}, 32)
	h := sha256.New()
	h.Write([]byte("snapshot_digest" + "abc"))
	h.Write([]byte("next_aggregate_verification_key" + "avk"))
	h.Write([]byte("latest_block_number" + "99"))

	msg := rigidTestMessage(map[string]string{
		"latest_block_number":                   "99",
		"snapshot_digest":                       "abc",
		"next_aggregate_verification_key":       "avk",
		"next_aggregate_verification_key_snark": rigidGoldenAVKLegacyHex,
		"next_protocol_parameters":              hex.EncodeToString(params),
		"current_epoch":                         "3",
	})
	require.Equal(t, rigidOracle(h.Sum(nil), slot, params, 3), msg.ComputeHash())
}
