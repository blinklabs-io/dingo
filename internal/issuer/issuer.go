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
type poolKeyHashProvider interface {
	PoolKeyHash() lcommon.Blake2b224
}

// PoolKeyHash returns the pool that issued v. A header in the operational
// certificate reuse form names the pool directly and may carry no key, so
// the header's own answer is preferred over hashing a key.
func PoolKeyHash(
	v interface{ IssuerVkey() lcommon.IssuerVkey },
) lcommon.PoolKeyHash {
	if p, ok := v.(poolKeyHashProvider); ok {
		return lcommon.PoolKeyHash(p.PoolKeyHash())
	}
	if b, ok := v.(headerProvider); ok {
		if h := b.Header(); h != nil {
			if p, ok := h.(poolKeyHashProvider); ok {
				return lcommon.PoolKeyHash(p.PoolKeyHash())
			}
		}
	}
	return lcommon.PoolKeyHash(lcommon.Blake2b224Hash(VkeyBytes(v)))
}

type compactIssuerProvider interface {
	CompactIssuerKeyHash() []byte
}

// Compact returns the pool key hash a header carries in the issuer position
// under operational certificate reuse. It accepts a block header or a block,
// and reports false for a header in the classic form.
func Compact(v interface{ IssuerVkey() lcommon.IssuerVkey }) ([]byte, bool) {
	if p, ok := v.(compactIssuerProvider); ok {
		h := p.CompactIssuerKeyHash()
		return h, h != nil
	}
	if b, ok := v.(headerProvider); ok {
		if h := b.Header(); h != nil {
			if p, ok := h.(compactIssuerProvider); ok {
				hash := p.CompactIssuerKeyHash()
				return hash, hash != nil
			}
		}
	}
	return nil, false
}

// Identity returns bytes that identify the issuing pool and are the same for
// every header the pool issues: the pool key hash under operational
// certificate reuse, where a header may carry no key, and the verification
// key otherwise.
func Identity(v interface{ IssuerVkey() lcommon.IssuerVkey }) []byte {
	if hash, ok := Compact(v); ok {
		return hash
	}
	return VkeyBytes(v)
}
