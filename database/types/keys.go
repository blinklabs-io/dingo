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

package types

import (
	"encoding/binary"
	"fmt"
	"slices"
)

// BlockBlobKeySize is the on-disk length of a fully-formed block bp key:
// prefix (2) + slot (8) + hash (32) = 42 bytes. Plugins use this to
// decide whether a key is a base bp key (vs a metadata-suffixed one).
const BlockBlobKeySize = 2 + 8 + 32

// blockHashLen is the fixed hash length encoded into a block bp key.
const blockHashLen = 32

const (
	BlockBlobKeyPrefix         = "bp"
	BlockBlobIndexKeyPrefix    = "bi"
	BlockBlobMetadataKeySuffix = "_metadata"
	UtxoBlobKeyPrefix          = "u"
	TxBlobKeyPrefix            = "t"
)

func BlockBlobKeyUint64ToBytes(input uint64) []byte {
	ret := make([]byte, 8)
	binary.BigEndian.PutUint64(ret, input)
	return ret
}

func BlockBlobKey(slot uint64, hash []byte) []byte {
	key := make([]byte, 0, len(BlockBlobKeyPrefix)+8+len(hash))
	key = append(key, BlockBlobKeyPrefix...)
	key = binary.BigEndian.AppendUint64(key, slot)
	key = append(key, hash...)
	return key
}

// ParseBlockBlobKey is the inverse of BlockBlobKey: it pulls (slot,
// hash) back out of a fully-formed bp key. Used by blob plugins that
// need to attach the (slot, hash) of a tombstoned block to a typed
// error surfaced from iteration. Returns an error for any key whose
// shape doesn't match what BlockBlobKey produced.
func ParseBlockBlobKey(key []byte) (uint64, []byte, error) {
	if len(key) != BlockBlobKeySize {
		return 0, nil, fmt.Errorf(
			"block blob key length %d, expected %d",
			len(key), BlockBlobKeySize,
		)
	}
	if string(key[:len(BlockBlobKeyPrefix)]) != BlockBlobKeyPrefix {
		return 0, nil, fmt.Errorf(
			"block blob key has wrong prefix: %q",
			key[:len(BlockBlobKeyPrefix)],
		)
	}
	slot := binary.BigEndian.Uint64(
		key[len(BlockBlobKeyPrefix) : len(BlockBlobKeyPrefix)+8],
	)
	hash := make([]byte, blockHashLen)
	copy(hash, key[len(BlockBlobKeyPrefix)+8:])
	return slot, hash, nil
}

func BlockBlobIndexKey(blockNumber uint64) []byte {
	key := make([]byte, 0, len(BlockBlobIndexKeyPrefix)+8)
	key = append(key, BlockBlobIndexKeyPrefix...)
	key = binary.BigEndian.AppendUint64(key, blockNumber)
	return key
}

func BlockBlobMetadataKey(baseKey []byte) []byte {
	return slices.Concat(baseKey, []byte(BlockBlobMetadataKeySuffix))
}

// BlockHashIndexKeyPrefix is the key prefix for the hash→block-key index.
// Key format: "bh" + hash(32 bytes), value: BlockBlobKey (slot+hash).
const BlockHashIndexKeyPrefix = "bh"

// BlockHashIndexKey builds the key for a hash→slot lookup index entry.
func BlockHashIndexKey(hash []byte) []byte {
	key := make([]byte, 0, len(BlockHashIndexKeyPrefix)+len(hash))
	key = append(key, BlockHashIndexKeyPrefix...)
	key = append(key, hash...)
	return key
}

func UtxoBlobKey(txId []byte, outputIdx uint32) []byte {
	key := make([]byte, 0, len(UtxoBlobKeyPrefix)+len(txId)+4)
	key = append(key, UtxoBlobKeyPrefix...)
	key = append(key, txId...)
	return binary.BigEndian.AppendUint32(key, outputIdx)
}

// TxBlobKey creates a key for storing transaction offset data.
// Key format: 't' + txHash (32 bytes)
func TxBlobKey(txHash []byte) []byte {
	key := make([]byte, 0, len(TxBlobKeyPrefix)+len(txHash))
	key = append(key, TxBlobKeyPrefix...)
	key = append(key, txHash...)
	return key
}

// PoolCredentialStakeKey produces the binary map key used for stake belonging
// to a credential delegated to a particular pool.
func PoolCredentialStakeKey(
	poolKeyHash []byte,
	credentialTag uint8,
	stakingKey []byte,
) string {
	key := make([]byte, 0, len(poolKeyHash)+1+len(stakingKey))
	key = append(key, poolKeyHash...)
	key = append(key, credentialTag)
	key = append(key, stakingKey...)
	return string(key)
}

const (
	// LeiosEBManifestKeyPrefix is the key prefix for storing raw Leios
	// endorser-block manifest CBOR (the bytes received over leios-fetch
	// MsgBlock). Key format: "em" + hash(32 bytes) + slot(8 bytes
	// big-endian). The stored value is the manifest CBOR alone. Keyed by
	// (slot, hash) rather than hash alone: the manifest is content-addressed,
	// so the same hash can be a live, independently required occurrence at
	// more than one slot at once, and a hash-only key would let the second
	// occurrence's persist silently overwrite the first, making it
	// unavailable for historical re-serving once its in-memory entry expires.
	LeiosEBManifestKeyPrefix = "em"
	// LeiosEBTxsKeyPrefix is the key prefix for storing the raw endorser-block
	// transaction bodies (the block_transaction list from leios-fetch
	// MsgBlockTxs). Key format: "et" + hash(32 bytes) + slot(8 bytes
	// big-endian), for the same (slot, hash) reason as LeiosEBManifestKeyPrefix.
	// The value is a CBOR-encoded []cbor.RawMessage (each element is a full
	// block_transaction CBOR, without the tag-24 wrapper of the wire
	// format). Only written when the transaction cache is complete (all
	// txCount txs fetched), so a missing "et" key means the txs are not
	// available.
	LeiosEBTxsKeyPrefix = "et"
	// LeiosEBCertifiedKeyPrefix is the key prefix of the marker recording that
	// a committed ranking block certified one occurrence of an endorser block.
	// Key format: "ec" + slot(8 bytes big-endian) + hash(32 bytes); the value
	// is a single byte and only the key's presence is meaningful. The slot
	// leads so a rollback removes the markers at or after its point with one
	// bounded range scan. Pruning never removes the manifest or transactions
	// of a marked occurrence.
	LeiosEBCertifiedKeyPrefix = "ec"
	// DeferredHeaderMarkerKeyPrefix is the key prefix for the durable marker
	// that records a block whose stateful header checks were deferred to
	// ledger apply. Key format: "dh" + "<slot>:<hash hex>"; the value is a
	// single byte and only the key's presence is meaningful.
	DeferredHeaderMarkerKeyPrefix = "dh"
	// RolledBackBlockKeyPrefix is the key prefix for the body of a block a
	// rollback removed from the primary chain, kept until no rollback intent
	// names it. Key format: "rb" + slot(8 bytes big-endian) + hash; the value
	// is the block CBOR.
	RolledBackBlockKeyPrefix = "rb"
	// ChainStateKeyPrefix is the key prefix for chain state kept with the
	// blocks it describes. Key format: "chainstate/" + name.
	ChainStateKeyPrefix = "chainstate/"
	// MithrilBlockRangeKeyPrefix is the key prefix for the Mithril signer's
	// record of one range of block numbers. Key format: "mr" + first block
	// number (8 bytes big-endian). The value is the hash of the range's last
	// block (32 bytes) followed by the Merkle root of the range's transaction
	// hashes: 32 bytes, or the 64-byte hex hash of a range's only
	// transaction, and omitted for a range without transactions.
	MithrilBlockRangeKeyPrefix = "mr"
	// ForgeFenceChainStatePrefix begins the chain state name of every pool's
	// last-forged-slot fence. Name format: "forge_fence:" + pool id hex.
	ForgeFenceChainStatePrefix = "forge_fence:"
	// LeaderScheduleChainStatePrefix begins the chain state name of every
	// persisted leader schedule. Name format: "leader_schedule:" + pool id
	// hex + ":" + epoch.
	LeaderScheduleChainStatePrefix = "leader_schedule:"
)

// LeiosEBManifestKey builds the blob key for one occurrence of a Leios
// endorser-block manifest, identified by its slot and hash together.
func LeiosEBManifestKey(hash []byte, slot uint64) []byte {
	key := make([]byte, 0, len(LeiosEBManifestKeyPrefix)+len(hash)+8)
	key = append(key, LeiosEBManifestKeyPrefix...)
	key = append(key, hash...)
	key = binary.BigEndian.AppendUint64(key, slot)
	return key
}

// LeiosEBTxsKey builds the blob key for the raw transaction bodies of one
// occurrence of a Leios endorser block, identified by its slot and hash
// together.
func LeiosEBTxsKey(hash []byte, slot uint64) []byte {
	key := make([]byte, 0, len(LeiosEBTxsKeyPrefix)+len(hash)+8)
	key = append(key, LeiosEBTxsKeyPrefix...)
	key = append(key, hash...)
	key = binary.BigEndian.AppendUint64(key, slot)
	return key
}

// LeiosEBCertifiedSlotPrefix builds the leading part of every certification
// marker key at slot, the seek target of a scan from that slot onward.
func LeiosEBCertifiedSlotPrefix(slot uint64) []byte {
	key := make([]byte, 0, len(LeiosEBCertifiedKeyPrefix)+8)
	key = append(key, LeiosEBCertifiedKeyPrefix...)
	return binary.BigEndian.AppendUint64(key, slot)
}

// LegacyLeiosEBManifestKey builds the legacy blob key for a Leios
// endorser-block manifest: "em" + hash(32), with no slot. That format could
// only ever hold one occurrence per hash, so its value carried the slot
// itself as an 8-byte big-endian prefix ahead of the manifest CBOR (unlike
// LeiosEBManifestKey's value, which is the manifest alone since the slot is
// now part of the key). Superseded by LeiosEBManifestKey; kept only so a
// node upgrading from before the key format changed can still read data
// persisted under the old format instead of it becoming silently
// unreachable.
func LegacyLeiosEBManifestKey(hash []byte) []byte {
	key := make([]byte, 0, len(LeiosEBManifestKeyPrefix)+len(hash))
	key = append(key, LeiosEBManifestKeyPrefix...)
	key = append(key, hash...)
	return key
}

// LegacyLeiosEBTxsKey builds the legacy blob key for the raw
// transaction bodies of a Leios endorser block: "et" + hash(32), with no
// slot. Superseded by LeiosEBTxsKey; see LegacyLeiosEBManifestKey.
func LegacyLeiosEBTxsKey(hash []byte) []byte {
	key := make([]byte, 0, len(LeiosEBTxsKeyPrefix)+len(hash))
	key = append(key, LeiosEBTxsKeyPrefix...)
	key = append(key, hash...)
	return key
}
