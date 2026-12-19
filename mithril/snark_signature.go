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
// Signing follows mithril-stm's proof_system/halo2_snark/signer.rs and
// protocol/single_signature/signature.rs at Mithril release 2650.0.
// Mithril: Copyright 2022 Input Output (Hong Kong) Ltd., Apache-2.0.
// Modifications: translated from Rust to Go.

package mithril

import (
	"fmt"
	"math/big"
)

// SnarkSingleSignature is the SNARK part of a signer's individual signature:
// a unique Schnorr signature over the registration's Merkle root and the
// message, and the signer's position in the SNARK registration. The
// aggregator fills in the winning lottery indexes, so none are carried.
type SnarkSingleSignature struct {
	// Signature is the 96-byte commitment point, response and challenge.
	Signature   []byte
	SignerIndex uint64
}

// SignSnark signs message under the SNARK registration reg. It returns nil
// when the key is not in the registration, the message is not one the
// reference signs, or no lottery index below params.M wins, in which case the
// signer submits its STM signature alone. Parameters outside the protocol's
// bounds are an error, which also bounds the lottery scan.
func (k *SnarkSigningKey) SignSnark(
	message []byte,
	reg *SnarkClosedRegistration,
	params ProtocolParameters,
) (*SnarkSingleSignature, error) {
	if err := params.Validate(); err != nil {
		return nil, fmt.Errorf("protocol parameters: %w", err)
	}
	nonce, err := randomNonzeroScalar()
	if err != nil {
		return nil, err
	}
	return k.signSnark(message, reg, params, nonce), nil
}

func (k *SnarkSigningKey) signSnark(
	message []byte,
	reg *SnarkClosedRegistration,
	params ProtocolParameters,
	nonce *big.Int,
) *SnarkSingleSignature {
	index, target, ok := reg.SignerIndex(k.VerificationKey())
	if !ok {
		return nil
	}
	msg, err := buildSnarkMessage(reg.root, message)
	if err != nil {
		return nil
	}
	sig := k.signUnique(msg, nonce)
	if !snarkWinsLottery(params.M, msg, sig, &target) {
		return nil
	}
	return &SnarkSingleSignature{Signature: sig.Bytes(), SignerIndex: index}
}
