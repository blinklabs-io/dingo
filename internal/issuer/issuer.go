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

// Package issuer derives a block issuer's identity from a header or block.
//
// A post-quantum header's cold key does not fit lcommon.IssuerVkey, so
// IssuerVkey holds a Blake2b-256 digest of the key object: a stable identity
// for comparison, but neither the key nor the input of the pool ID hash.
// Every pool ID or cold-key lookup taken from a header goes through this
// package.
package issuer

import (
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

type vkeyBytesProvider interface {
	IssuerVkeyBytes() []byte
}

type headerProvider interface {
	Header() lcommon.BlockHeader
}

// VkeyBytes returns the issuer verification key as it appears on the wire:
// the post-quantum object for a post-quantum header, the 32-byte Ed25519 key
// otherwise. It accepts a block header or a block.
func VkeyBytes(v interface{ IssuerVkey() lcommon.IssuerVkey }) []byte {
	if p, ok := v.(vkeyBytesProvider); ok {
		return p.IssuerVkeyBytes()
	}
	if b, ok := v.(headerProvider); ok {
		if h := b.Header(); h != nil {
			if p, ok := h.(vkeyBytesProvider); ok {
				return p.IssuerVkeyBytes()
			}
		}
	}
	vkey := v.IssuerVkey()
	return vkey[:]
}

// PoolKeyHash returns the issuer's pool key hash, the Blake2b-224 hash of
// the key as it appears on the wire.
func PoolKeyHash(
	v interface{ IssuerVkey() lcommon.IssuerVkey },
) lcommon.PoolKeyHash {
	return lcommon.PoolKeyHash(lcommon.Blake2b224Hash(VkeyBytes(v)))
}
