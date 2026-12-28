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
//
// The rigid hash is ported from mithril-common's
// src/entities/protocol_message.rs (ProtocolMessage::rigid_preimage) and
// mithril-stm's AggregateVerificationKeyForSnark (aggregate_key.rs) at
// Mithril release 2650.0.
// Mithril: Copyright 2022 Input Output (Hong Kong) Ltd., Apache-2.0.
// Modifications: translated from Rust to Go.

package mithril

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"

	"github.com/fxamacker/cbor/v2"
)

const (
	// MessagePartNextSnarkAVK is the protocol message part holding the next
	// epoch's SNARK aggregate verification key.
	MessagePartNextSnarkAVK = "next_aggregate_verification_key_snark"
	// HashSchemeRigid is the ProtocolMessage.HashScheme of the Lagrange era.
	HashSchemeRigid = hashSchemeRigid

	hashSchemeLegacy = "legacy"
	hashSchemeRigid  = "rigid"

	rigidAVKBytes        = 40
	rigidParametersBytes = 32
	rigidEpochBytes      = 8

	partNextSnarkAVK = MessagePartNextSnarkAVK
	partNextParams   = "next_protocol_parameters"
	partCurrentEpoch = "current_epoch"

	// codecVersionCBORV1 is mithril-stm's codec::CODEC_VERSION_CBOR_V1.
	codecVersionCBORV1 = 1
)

// rigidSegmentKeys are the parts that have a slot of their own in the rigid
// preimage and are therefore left out of its digest segment.
var rigidSegmentKeys = []string{
	partNextSnarkAVK, partNextParams, partCurrentEpoch,
}

// computeRigidHash is the SHA-256 of the labelled fixed-width preimage
// digest || next AVK || next parameters || current epoch. As upstream does,
// a missing or malformed slot value becomes zeros rather than an error.
func (p ProtocolMessage) computeRigidHash() string {
	var pre bytes.Buffer
	pre.WriteString("digest")
	pre.Write(p.legacyDigest(rigidSegmentKeys))
	pre.WriteString("next_aggregate_verification_key")
	avk := make([]byte, rigidAVKBytes)
	if v, ok := p.MessageParts[partNextSnarkAVK]; ok {
		if slot, err := rigidAVKSlot(v); err == nil {
			avk = slot
		}
	}
	pre.Write(avk)
	pre.WriteString(partNextParams)
	params := make([]byte, rigidParametersBytes)
	if v, ok := p.MessageParts[partNextParams]; ok {
		if raw, err := hex.DecodeString(v); err == nil &&
			len(raw) == rigidParametersBytes {
			params = raw
		}
	}
	pre.Write(params)
	pre.WriteString(partCurrentEpoch)
	epoch := make([]byte, rigidEpochBytes)
	if v, ok := p.MessageParts[partCurrentEpoch]; ok {
		if n, err := parseRustUint64(v); err == nil {
			binary.LittleEndian.PutUint64(epoch, n)
		}
	}
	pre.Write(epoch)
	sum := sha256.Sum256(pre.Bytes())
	return hex.EncodeToString(sum[:])
}

// parseRustUint64 parses as Rust's u64::from_str does, which accepts one
// leading plus sign.
func parseRustUint64(s string) (uint64, error) {
	s = strings.TrimPrefix(s, "+")
	if strings.HasPrefix(s, "+") || strings.HasPrefix(s, "-") {
		return 0, errors.New("invalid unsigned integer")
	}
	return strconv.ParseUint(s, 10, 64)
}

// snarkAVKCBORMode decodes AggregateVerificationKeyForSnark's CBOR form. The
// root is 32 bytes in any valid key, so the array cap only has to be wide
// enough to reject nothing legitimate.
var snarkAVKCBORMode = mustCBORDecMode(cbor.DecOptions{
	DupMapKey:        cbor.DupMapKeyEnforcedAPF,
	MaxArrayElements: 1 << 10,
	MaxMapPairs:      1 << 6,
	MaxNestedLevels:  8,
})

type snarkAVKCBOR struct {
	Commitment *struct {
		Root []byte `cbor:"root"`
	} `cbor:"merkle_tree_commitment"`
	TotalStake *uint64 `cbor:"total_stake"`
}

// rigidAVKSlot projects a hex encoded SNARK aggregate verification key into
// root (32 bytes) || total stake (u64, little endian). Decoding follows
// AggregateVerificationKeyForSnark::from_bytes: CBOR v1 when the first byte is
// 0x01, falling back to the legacy root || total stake (big endian) layout.
func rigidAVKSlot(encoded string) ([]byte, error) {
	raw, err := hex.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	root, stake, err := decodeSnarkAVK(raw)
	if err != nil {
		return nil, err
	}
	if len(root) != 32 {
		return nil, errors.New("snark aggregate verification key root is not 32 bytes")
	}
	slot := make([]byte, 0, rigidAVKBytes)
	slot = append(slot, root...)
	return binary.LittleEndian.AppendUint64(slot, stake), nil
}

func decodeSnarkAVK(raw []byte) ([]byte, uint64, error) {
	if len(raw) > 0 && raw[0] == codecVersionCBORV1 {
		var v snarkAVKCBOR
		if err := snarkAVKCBORMode.Unmarshal(raw[1:], &v); err == nil &&
			v.Commitment != nil && v.TotalStake != nil {
			return v.Commitment.Root, *v.TotalStake, nil
		}
	}
	if len(raw) < 8 {
		return nil, 0, errors.New("snark aggregate verification key too short")
	}
	end := len(raw) - 8
	return raw[:end], binary.BigEndian.Uint64(raw[end:]), nil
}

func mustCBORDecMode(opts cbor.DecOptions) cbor.DecMode {
	mode, err := opts.DecMode()
	if err != nil {
		panic(err)
	}
	return mode
}
