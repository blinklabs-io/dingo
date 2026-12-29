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
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/models"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/btcsuite/btcd/btcutil/bech32"
	"github.com/stretchr/testify/require"
)

func testBech32(t *testing.T, hrp string, payload []byte) string {
	t.Helper()
	data, err := bech32.ConvertBits(payload, 8, 5, true)
	require.NoError(t, err)
	encoded, err := bech32.Encode(hrp, data)
	require.NoError(t, err)
	return encoded
}

// A bare stake credential names this network's stake address for it, so it
// resolves to the same account as that address.
func TestNodeAdapterParseStakeCredentialForms(t *testing.T) {
	t.Parallel()
	adapter, _, _ := newDBBackedAdapter(t)
	hash := bytes.Repeat([]byte{0x31}, lcommon.AddressHashSize)
	verificationKey := bytes.Repeat([]byte{0x32}, stakeCredentialKeyLen)
	stakeAddress := func(addrType uint8, hash []byte) string {
		addr, err := lcommon.NewAddressFromParts(
			addrType, lcommon.AddressNetworkTestnet, nil, hash,
		)
		require.NoError(t, err)
		return addr.String()
	}
	for _, tc := range []struct {
		id, want string
	}{
		{
			testBech32(t, "stake_vkh", hash),
			stakeAddress(lcommon.AddressTypeNoneKey, hash),
		},
		{
			testBech32(t, "script", hash),
			stakeAddress(lcommon.AddressTypeNoneScript, hash),
		},
		{
			testBech32(t, "stake_vk", verificationKey),
			stakeAddress(
				lcommon.AddressTypeNoneKey,
				lcommon.Blake2b224Hash(verificationKey).Bytes(),
			),
		},
	} {
		got, gotTag, gotKey, err := adapter.parseStakeAddress(tc.id)
		require.NoError(t, err, tc.id)
		_, wantTag, wantKey, err := parseStakeAddress(tc.want)
		require.NoError(t, err)
		require.Equal(t, tc.want, got.String(), tc.id)
		require.Equal(t, wantTag, gotTag, tc.id)
		require.Equal(t, wantKey, gotKey, tc.id)
	}
	// A verification key is 32 bytes; a hash in its place is malformed.
	_, _, _, err := adapter.parseStakeAddress(testBech32(t, "stake_vk", hash))
	require.ErrorIs(t, err, ErrInvalidStakeAddress)
}

// CIP-105 "drep_script" names a script DRep by its bare hash.
func TestParseDRepIdentifierScriptPrefix(t *testing.T) {
	t.Parallel()
	hash := bytes.Repeat([]byte{0x41}, drepCredentialHashLen)
	credential, err := parseDRepIdentifier(testBech32(t, "drep_script", hash))
	require.NoError(t, err)
	require.Equal(t, hash, credential.Hash)
	require.True(t, credential.HasScript)
	require.True(t, credential.CredentialTagKnown)
	// Blockfrost answers with the legacy drep form and a headerless hex.
	require.Equal(t, testBech32(t, "drep", hash), credential.ID)
	require.False(t, credential.CIP129)
}

// A drep_script prefix names the credential kind, so a CIP-129 payload
// whose header could name a key DRep is refused rather than trusted.
func TestParseDRepIdentifierScriptPrefixRejectsCIP129Payload(t *testing.T) {
	t.Parallel()
	payload := append(
		[]byte{0x22},
		bytes.Repeat([]byte{0x41}, drepCredentialHashLen)...,
	)
	_, err := parseDRepIdentifier(testBech32(t, "drep_script", payload))
	require.Error(t, err)
}

// The certificate index follows the transaction hash big-endian, and the
// minimal encoding of index 0 omits it.
func TestGovActionRefFromIDIndexEncodings(t *testing.T) {
	t.Parallel()
	txHash := bytes.Repeat([]byte{0x51}, 32)
	withIndex := func(index ...byte) string {
		payload := append(append([]byte{}, txHash...), index...)
		return testBech32(t, "gov_action", payload)
	}
	for id, want := range map[string]uint32{
		withIndex():           0,
		withIndex(0x00):       0,
		withIndex(0x07):       7,
		withIndex(0x01, 0x02): 258,
	} {
		ref, ok := govActionRefFromID(id)
		require.True(t, ok, id)
		require.Equal(t, txHash, ref.TxHash, id)
		require.Equal(t, want, ref.Index, id)
	}
	for _, id := range []string{
		withIndex(0x01, 0x00, 0x00, 0x00, 0x00),
		testBech32(t, "gov_action", txHash[:31]),
		testBech32(t, "drep", txHash),
	} {
		_, ok := govActionRefFromID(id)
		require.False(t, ok, id)
	}
}

// An account named by its bare credential reports its stake address, as the
// Blockfrost schema requires, not the identifier the request used.
func TestNodeAdapterAccountReportsStakeAddressForCredentialForm(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, stakingKey := testKeyAddress(t, 0xa1, 0xa2)
	seedAddressOutput(t, raw, db, addr, fill32(0xa3), 10, 1_000_000, nil, nil)
	require.NoError(t, db.CreateAccount(context.Background(), nil, &models.Account{
		StakingKey: stakingKey,
	}))

	got, err := adapter.Account(
		context.Background(), testBech32(t, "stake_vkh", stakingKey),
	)
	require.NoError(t, err)
	require.Equal(t, newRewardHistoryStakeAddress(t, stakingKey), got.StakeAddress)
}

func TestNodeAdapterStakeNetwork(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]uint8{
		"mainnet":       lcommon.AddressNetworkMainnet,
		"prime-mainnet": lcommon.AddressNetworkMainnet,
		"preprod":       lcommon.AddressNetworkTestnet,
		"preview":       lcommon.AddressNetworkTestnet,
		"prime-testnet": lcommon.AddressNetworkTestnet,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
				cardano.EmbeddedConfigFS, cardano.EmbeddedConfigPath(name),
			)
			require.NoError(t, err)
			adapter, _, _ := newDBBackedAdapter(t, cfg)
			hash := bytes.Repeat([]byte{0x31}, lcommon.AddressHashSize)
			for _, kind := range []uint8{lcommon.AddressTypeNoneKey, lcommon.AddressTypeNoneScript} {
				for _, network := range []uint8{lcommon.AddressNetworkMainnet, lcommon.AddressNetworkTestnet} {
					addr, err := lcommon.NewAddressFromParts(
						kind,
						network,
						nil,
						hash,
					)
					require.NoError(t, err)
					_, _, key, err := adapter.parseStakeAddress(addr.String())
					if network == want {
						require.NoError(t, err)
						require.Equal(t, hash, key)
					} else {
						require.ErrorIs(t, err, ErrInvalidStakeAddress)
					}
				}
			}
		})
	}
}

// An address carrying a payment credential is not a stake address, even when
// the credential's hash is 28 zero bytes.
func TestParseStakeAddressRejectsZeroPaymentHash(t *testing.T) {
	t.Parallel()
	for name, paymentByte := range map[string]byte{
		"other hash (control)": 0x81,
		"zero hash":            0x00,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			addr, _, _ := testKeyAddress(t, paymentByte, 0x31)
			_, _, _, err := parseStakeAddress(addr.String())
			require.ErrorIs(t, err, ErrInvalidStakeAddress)
		})
	}
}
