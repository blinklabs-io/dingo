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

package blockfrost

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"fmt"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/labelcodec"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// calidusMetadataLabel is the transaction metadata label of CIP-0088 v2
// registrations, which carry CIP-0151 Calidus pool keys.
const calidusMetadataLabel = 867

// calidusLabelBatch bounds how many label transactions one read loads.
const calidusLabelBatch = 500

// calidusIDHeader prefixes the key hash in a bech32 "calidus" id.
const calidusIDHeader = 0xa1

// calidusRegistration is a pool's selected Calidus key registration.
type calidusRegistration struct {
	tx     models.Transaction
	pubKey []byte
	nonce  uint64
}

// poolCalidusKey returns the pool's Calidus key as Blockfrost reports it: the
// valid registration with the highest nonce, or nil when there is none or
// that registration publishes the all-zero key, which revokes the key rather
// than falling back to an earlier one.
func (a *NodeAdapter) poolCalidusKey(
	ctx context.Context,
	db *database.Database,
	txn *database.Txn,
	poolKeyHash []byte,
) (*PoolCalidusKeyInfo, error) {
	tip, err := db.GetTip(txn)
	if err != nil {
		return nil, fmt.Errorf("get tip: %w", err)
	}
	// Registrations are not indexed by pool, so every one is read; the
	// selection is shared by all pools until the tip moves.
	registrations, err := a.calidusKeys.get(
		ctx,
		tipCacheKey{slot: tip.Point.Slot, hash: string(tip.Point.Hash)},
		func() (map[string]calidusRegistration, error) {
			return latestCalidusRegistrations(ctx, db, txn)
		},
	)
	if err != nil {
		return nil, err
	}
	reg, ok := registrations[string(poolKeyHash)]
	if !ok || bytes.Equal(reg.pubKey, make([]byte, ed25519.PublicKeySize)) {
		return nil, nil
	}
	keyHash := lcommon.Blake2b224Hash(reg.pubKey)
	id, err := bech32EncodeData(
		"calidus",
		append([]byte{calidusIDHeader}, keyHash.Bytes()...),
	)
	if err != nil {
		return nil, fmt.Errorf("encode calidus id: %w", err)
	}
	positions, err := a.transactionPositionInfos(
		ctx, []models.Transaction{reg.tx},
	)
	if err != nil {
		return nil, err
	}
	epoch, err := a.ledgerState.SlotToEpoch(reg.tx.Slot)
	if err != nil {
		return nil, fmt.Errorf(
			"get epoch for calidus registration %x: %w", reg.tx.Hash, err,
		)
	}
	return &PoolCalidusKeyInfo{
		ID:          id,
		PubKey:      hex.EncodeToString(reg.pubKey),
		Nonce:       reg.nonce,
		TxHash:      positions[0].TxHash,
		BlockHeight: positions[0].BlockHeight,
		BlockTime:   positions[0].BlockTime,
		Epoch:       epoch.EpochId,
	}, nil
}

// latestCalidusRegistrations reads every label 867 transaction and keeps,
// per pool, the witness-valid registration from a phase-2 valid transaction with the highest nonce. Of equal nonces
// the later transaction wins.
func latestCalidusRegistrations(
	ctx context.Context,
	db *database.Database,
	txn *database.Txn,
) (map[string]calidusRegistration, error) {
	ret := map[string]calidusRegistration{}
	for offset := 0; ; offset += calidusLabelBatch {
		txs, err := db.GetTransactionsByMetadataLabel(
			ctx, calidusMetadataLabel, calidusLabelBatch, offset, false, txn,
		)
		if err != nil {
			return nil, fmt.Errorf("get calidus registrations: %w", err)
		}
		for _, tx := range txs {
			// db-sync stores metadata only for transactions whose scripts
			// validated, so Blockfrost never sees a phase-2 invalid
			// registration.
			if !tx.Valid {
				continue
			}
			value, err := labelcodec.RawValue(tx.Metadata, calidusMetadataLabel)
			if err != nil {
				continue
			}
			poolKeyHash, reg, ok := parseCalidusRegistration(value)
			if !ok {
				continue
			}
			if prev, seen := ret[string(poolKeyHash)]; seen &&
				prev.nonce > reg.nonce {
				continue
			}
			reg.tx = tx
			ret[string(poolKeyHash)] = reg
		}
		if len(txs) < calidusLabelBatch {
			return ret, nil
		}
	}
}

// parseCalidusRegistration decodes one label 867 value and reports the pool
// it registers a Calidus key for. It accepts what Blockfrost accepts: a
// version 2 or 3 registration of a pool (scope [1, pool key hash]) signed
// with CIP-0008 (method [2, ...]), publishing a 32-byte key, whose first
// witness verifies.
func parseCalidusRegistration(
	value []byte,
) ([]byte, calidusRegistration, bool) {
	top, _, err := cbor.DecodeRawMap[uint64](value)
	if err != nil {
		return nil, calidusRegistration{}, false
	}
	var version uint64
	if _, err := cbor.Decode(top[0], &version); err != nil ||
		(version != 2 && version != 3) {
		return nil, calidusRegistration{}, false
	}
	payloadRaw := top[1]
	payload, _, err := cbor.DecodeRawMap[uint64](payloadRaw)
	if err != nil {
		return nil, calidusRegistration{}, false
	}
	var scope struct {
		cbor.StructAsArray
		Type        uint64
		PoolKeyHash []byte
	}
	if _, err := cbor.Decode(payload[1], &scope); err != nil ||
		scope.Type != 1 ||
		len(scope.PoolKeyHash) != lcommon.Blake2b224Size {
		return nil, calidusRegistration{}, false
	}
	var method []cbor.RawMessage
	if _, err := cbor.Decode(payload[3], &method); err != nil ||
		len(method) == 0 {
		return nil, calidusRegistration{}, false
	}
	var methodType uint64
	if _, err := cbor.Decode(method[0], &methodType); err != nil ||
		methodType != 2 {
		return nil, calidusRegistration{}, false
	}
	var reg calidusRegistration
	if _, err := cbor.Decode(payload[4], &reg.nonce); err != nil {
		return nil, calidusRegistration{}, false
	}
	if _, err := cbor.Decode(payload[7], &reg.pubKey); err != nil ||
		len(reg.pubKey) != ed25519.PublicKeySize {
		return nil, calidusRegistration{}, false
	}
	// As Blockfrost does, a valid witness is enough; the signing key is not
	// matched against the pool the registration names.
	if _, ok := verifyCalidusWitness(payloadRaw, top[2]); !ok {
		return nil, calidusRegistration{}, false
	}
	return scope.PoolKeyHash, reg, true
}

// verifyCalidusWitness checks the first CIP-0008 witness over the
// registration payload and returns the key hash of the key that signed it.
// The signed payload is the blake2b-256 hash of the payload's CBOR, hashed
// again to 28 bytes when the witness sets the hashed flag, and the protected
// header's address must be the signing key's hash.
func verifyCalidusWitness(payloadRaw, witnessesRaw []byte) ([]byte, bool) {
	var witnesses []cbor.RawMessage
	if _, err := cbor.Decode(witnessesRaw, &witnesses); err != nil ||
		len(witnesses) == 0 {
		return nil, false
	}
	witness, _, err := cbor.DecodeRawMap[int64](witnesses[0])
	if err != nil {
		return nil, false
	}
	coseKey, _, err := cbor.DecodeRawMap[int64](witness[1])
	if err != nil {
		return nil, false
	}
	var pubKey []byte
	if _, err := cbor.Decode(coseKey[-2], &pubKey); err != nil ||
		len(pubKey) != ed25519.PublicKeySize {
		return nil, false
	}
	var sign1 []cbor.RawMessage
	if _, err := cbor.Decode(witness[2], &sign1); err != nil ||
		len(sign1) < 4 {
		return nil, false
	}
	var protected, signature []byte
	if _, err := cbor.Decode(sign1[0], &protected); err != nil {
		return nil, false
	}
	if _, err := cbor.Decode(sign1[3], &signature); err != nil ||
		len(signature) != ed25519.SignatureSize {
		return nil, false
	}
	var headers map[any]any
	if _, err := cbor.Decode(protected, &headers); err != nil {
		return nil, false
	}
	address, _ := headers["address"].([]byte)
	keyHash := lcommon.Blake2b224Hash(pubKey).Bytes()
	if !bytes.Equal(address, keyHash) {
		return nil, false
	}
	signed := lcommon.Blake2b256Hash(payloadRaw).Bytes()
	hashed, ok := cose1Hashed(sign1[1])
	if !ok {
		return nil, false
	}
	if hashed {
		signed = lcommon.Blake2b224Hash(signed).Bytes()
	}
	// A payload carried in the COSE_Sign1 must be the one the registration
	// derives; a detached (null) payload is the derived one.
	var carried []byte
	if _, err := cbor.Decode(sign1[2], &carried); err != nil {
		return nil, false
	}
	if carried != nil && !bytes.Equal(carried, signed) {
		return nil, false
	}
	message, err := cbor.Encode([]any{
		"Signature1", protected, []byte{}, signed,
	})
	if err != nil {
		return nil, false
	}
	if !ed25519.Verify(pubKey, message, signature) {
		return nil, false
	}
	return keyHash, true
}

// cose1Hashed reads the CIP-0008 "hashed" flag from a COSE_Sign1 unprotected
// header: absent means false, and a value other than a boolean, 0 or 1 is
// malformed.
func cose1Hashed(raw []byte) (bool, bool) {
	var header any
	if _, err := cbor.Decode(raw, &header); err != nil {
		return false, false
	}
	value := header
	if m, isMap := header.(map[any]any); isMap {
		v, present := m["hashed"]
		if !present {
			return false, true
		}
		value = v
	}
	switch v := value.(type) {
	case nil:
		return false, true
	case bool:
		return v, true
	case uint64:
		switch v {
		case 0:
			return false, true
		case 1:
			return true, true
		}
	}
	return false, false
}
