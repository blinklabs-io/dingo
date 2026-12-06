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
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/labelcodec"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// Transaction metadata of two preview Calidus key registrations by pool
// pool1k4rdvvuhy7h927psyew9syupwddy77t4j8lc74hpgzpvv7yklwg, nonces 74901934
// and 85764115.
const (
	calidusRegistrationNonce74901934 = "a1190363a3000201a5018201581cb546d6339727ae557830265c581381735a4f797591ff8f56e14082c60280038102041a0476e9ae075820e3b44aed20bb16ebea43d729a8e2a826e3571c0f75f591e0bd72f77a3902cad50281a201a4010103272006215820a056a07e236ae0983a622744515e349f9de000d992f3c1ed84e531063edfe6d702845829a201276761646472657373581cb546d6339727ae557830265c581381735a4f797591ff8f56e14082c6005820db69f3a9b43270874b9b5620367f20877883a3bfa95068beb5c5768c7b3738b358400d9a11b434fd4fe9906954d4fae3d2ad414b04043212827f75fef550ef0d2d6ab9d25afa1834a0c2d087ae36c2bfff1e39a800c303054608d6b704798834d303"
	calidusRegistrationNonce85764115 = "a1190363a3000201a5018201581cb546d6339727ae557830265c581381735a4f797591ff8f56e14082c60280038102041a051ca8130758206be31cdb3f3191a4658b194374002b522b2d541c4b287afdcb28602570fde1e20281a201a4010103272006215820a056a07e236ae0983a622744515e349f9de000d992f3c1ed84e531063edfe6d702845829a201276761646472657373581cb546d6339727ae557830265c581381735a4f797591ff8f56e14082c60058208f748bb526fa90ec7cd7717483cd09c5dd4ca96c9094f5a686e4f877ba8a9dc65840bc831d397bbceaaf2b339171bc7a1fd91c61b220bb7dd1897487345e90bb57b17085e774082a41ea56bb2c74cc0a88d51cf63803502cb89de90227c991354a03"
)

const calidusTestPoolKeyHash = "b546d6339727ae557830265c581381735a4f797591ff8f56e14082c6"

// calidusTestRegistration is one label 867 transaction stored for a test.
type calidusTestRegistration struct {
	txHash   string
	metadata []byte
	valid    bool
}

func calidusTestSigner(seedByte byte) ed25519.PrivateKey {
	seed := make([]byte, ed25519.SeedSize)
	seed[0] = seedByte
	return ed25519.NewKeyFromSeed(seed)
}

// signedCalidusRegistration builds transaction metadata holding a label 867
// registration of pubKey for poolKeyHash at nonce, with a CIP-0008 witness
// that verifies.
func signedCalidusRegistration(
	t *testing.T,
	signer ed25519.PrivateKey,
	poolKeyHash []byte,
	pubKey []byte,
	nonce uint64,
) []byte {
	t.Helper()
	signerPub := signer.Public().(ed25519.PublicKey)
	payload, err := cbor.Encode(map[uint64]any{
		1: []any{uint64(1), poolKeyHash},
		2: []any{},
		3: []any{uint64(2)},
		4: nonce,
		7: pubKey,
	})
	require.NoError(t, err)
	protected, err := cbor.Encode(map[any]any{
		"address": lcommon.Blake2b224Hash(signerPub).Bytes(),
	})
	require.NoError(t, err)
	signed := lcommon.Blake2b256Hash(payload).Bytes()
	message, err := cbor.Encode([]any{
		"Signature1", protected, []byte{}, signed,
	})
	require.NoError(t, err)
	witness := map[int64]any{
		1: map[int64]any{-2: []byte(signerPub)},
		2: []any{
			protected,
			map[any]any{"hashed": false},
			nil,
			ed25519.Sign(signer, message),
		},
	}
	metadata, err := cbor.Encode(map[uint64]any{
		calidusMetadataLabel: map[uint64]any{
			0: uint64(2),
			1: cbor.RawMessage(payload),
			2: []any{witness},
		},
	})
	require.NoError(t, err)
	return metadata
}

// calidusKeyForRegistrations stores regs in order, one block each, and returns
// the Calidus key /pools/{pool_id} reports for poolKeyHash.
func calidusKeyForRegistrations(
	t *testing.T,
	poolKeyHash []byte,
	regs []calidusTestRegistration,
) *PoolCalidusKeyInfo {
	t.Helper()
	fx := newEpochFixture(t)
	startConwayLedgerAtTip(t, fx.adapter, 172900, 5)
	poolID := fx.addPool(t, poolKeyHash, nil)
	for i, reg := range regs {
		height := uint64(10 + i)
		slot := uint64(100100 + 100*i)
		blockHash := fill32(byte(0xc0 + i))
		require.NoError(t, fx.adapter.ledgerState.Database().BlockCreate(
			models.Block{
				Hash: blockHash, Slot: slot, Number: height,
				ID:   height + database.BlockInitialIndex,
				Type: 0, Cbor: []byte{byte(height)},
			},
			nil,
		))
		tx := &models.Transaction{
			Hash: mustDecodeHex(t, reg.txHash), BlockHash: blockHash,
			Slot: slot, Metadata: reg.metadata, Valid: reg.valid,
		}
		insertAdapterTransaction(t, fx.raw, tx)
		value, err := labelcodec.RawValue(reg.metadata, calidusMetadataLabel)
		require.NoError(t, err)
		_, err = fx.raw.Exec(
			`INSERT INTO transaction_metadata_label (transaction_id, label, slot, cbor_value, json_value) VALUES (?, '867', ?, ?, NULL)`,
			tx.ID,
			slot,
			value,
		)
		require.NoError(t, err)
	}
	detail, err := fx.adapter.PoolDetail(context.Background(), poolID)
	require.NoError(t, err)
	return detail.CalidusKey
}

// /pools/{pool_id} reports the pool's valid label 867 registration with the
// highest nonce, as Blockfrost does for the preview pool above.
func TestNodeAdapterPoolDetailCalidusKey(t *testing.T) {
	t.Parallel()
	earlyHash := "ec270b5023e58e63f2464a94e30f92c983c6ce53d55b86fa15d14d08d53a7d03"
	latestHash := "c9085248a4233713e50134eb43d7e3b00e5956f2e6311d4c1923df96c033a9a1"
	early := mustDecodeHex(t, calidusRegistrationNonce74901934)
	latest := mustDecodeHex(t, calidusRegistrationNonce85764115)
	previewPoolKeyHash := mustDecodeHex(t, calidusTestPoolKeyHash)

	// A later copy whose nonce was raised without re-signing fails the
	// CIP-0008 witness and is ignored.
	t.Run("highest witness-valid nonce", func(t *testing.T) {
		t.Parallel()
		forged := strings.Replace(
			calidusRegistrationNonce85764115, "041a051ca813", "041a051ca814", 1,
		)
		require.NotEqual(t, calidusRegistrationNonce85764115, forged)
		key := calidusKeyForRegistrations(t, previewPoolKeyHash, []calidusTestRegistration{
			{earlyHash, early, true},
			{latestHash, latest, true},
			{
				"f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0",
				mustDecodeHex(t, forged),
				true,
			},
		})
		require.NotNil(t, key)
		require.Equal(t, PoolCalidusKeyInfo{
			ID:          "calidus159ydw7903f7jl8936hshry7kfslffa2ejz3uu9zsufdpzjss6prnm",
			PubKey:      "6be31cdb3f3191a4658b194374002b522b2d541c4b287afdcb28602570fde1e2",
			Nonce:       85764115,
			TxHash:      latestHash,
			BlockHeight: 11,
			BlockTime:   key.BlockTime,
			Epoch:       1,
		}, *key)
	})

	// db-sync stores transaction metadata only for transactions whose
	// scripts validated, so a phase-2 invalid registration never reaches
	// Blockfrost, however high its nonce.
	t.Run("phase-2 invalid registration ignored", func(t *testing.T) {
		t.Parallel()
		key := calidusKeyForRegistrations(t, previewPoolKeyHash, []calidusTestRegistration{
			{earlyHash, early, true},
			{latestHash, latest, false},
		})
		require.NotNil(t, key)
		require.Equal(t, uint64(74901934), key.Nonce)
		require.Equal(t, earlyHash, key.TxHash)
		require.Equal(
			t,
			"e3b44aed20bb16ebea43d729a8e2a826e3571c0f75f591e0bd72f77a3902cad5",
			key.PubKey,
		)
	})

	// A higher-nonce registration publishing the all-zero key revokes the
	// pool's key instead of falling back to the earlier registration.
	t.Run("all-zero key revokes", func(t *testing.T) {
		t.Parallel()
		coldSigner := calidusTestSigner(0)
		poolKeyHash := lcommon.Blake2b224Hash(
			coldSigner.Public().(ed25519.PublicKey),
		).Bytes()
		initialKey := calidusTestSigner(1).Public().(ed25519.PublicKey)
		initial := signedCalidusRegistration(
			t, coldSigner, poolKeyHash, initialKey, 1,
		)
		revocation := signedCalidusRegistration(
			t, coldSigner, poolKeyHash,
			make([]byte, ed25519.PublicKeySize),
			2,
		)
		key := calidusKeyForRegistrations(t, poolKeyHash, []calidusTestRegistration{
			{earlyHash, initial, true},
			{
				"a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0",
				revocation,
				true,
			},
		})
		require.Nil(t, key)
	})

	t.Run("registration from unrelated signer ignored", func(t *testing.T) {
		t.Parallel()
		coldSigner := calidusTestSigner(2)
		otherSigner := calidusTestSigner(3)
		poolKeyHash := lcommon.Blake2b224Hash(
			coldSigner.Public().(ed25519.PublicKey),
		).Bytes()
		initialKey := calidusTestSigner(4).Public().(ed25519.PublicKey)
		otherKey := calidusTestSigner(5).Public().(ed25519.PublicKey)
		initial := signedCalidusRegistration(
			t, coldSigner, poolKeyHash, initialKey, 1,
		)
		replacement := signedCalidusRegistration(
			t, otherSigner, poolKeyHash, otherKey, 2,
		)
		key := calidusKeyForRegistrations(t, poolKeyHash, []calidusTestRegistration{
			{earlyHash, initial, true},
			{latestHash, replacement, true},
		})
		require.NotNil(t, key)
		require.Equal(t, uint64(1), key.Nonce)
		require.Equal(t, earlyHash, key.TxHash)
		require.Equal(t, hex.EncodeToString(initialKey), key.PubKey)
	})

	t.Run("equal nonce does not replace", func(t *testing.T) {
		t.Parallel()
		coldSigner := calidusTestSigner(6)
		poolKeyHash := lcommon.Blake2b224Hash(
			coldSigner.Public().(ed25519.PublicKey),
		).Bytes()
		initialKey := calidusTestSigner(7).Public().(ed25519.PublicKey)
		replacementKey := calidusTestSigner(8).Public().(ed25519.PublicKey)
		initial := signedCalidusRegistration(
			t, coldSigner, poolKeyHash, initialKey, 1,
		)
		replacement := signedCalidusRegistration(
			t, coldSigner, poolKeyHash, replacementKey, 1,
		)
		key := calidusKeyForRegistrations(t, poolKeyHash, []calidusTestRegistration{
			{earlyHash, initial, true},
			{latestHash, replacement, true},
		})
		require.NotNil(t, key)
		require.Equal(t, earlyHash, key.TxHash)
		require.Equal(t, hex.EncodeToString(initialKey), key.PubKey)
	})
}
