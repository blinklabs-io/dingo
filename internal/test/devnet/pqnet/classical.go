//go:build linux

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

package main

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/blinklabs-io/bursa"
	"github.com/blinklabs-io/bursa/bip32"
	"github.com/blinklabs-io/dingo/ledger/leios"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// poolAddress returns the base address that holds a pool's genesis stake. An
// address is only credential hashes, so the helper that builds it serves the
// classical keys as well.
func poolAddress(pk *poolKeys) ([]byte, error) {
	addr, err := bursa.GetPQAddress(pk.payHash, pk.stakeHash, "testnet")
	if err != nil {
		return nil, err
	}
	return addr.Bytes()
}

// writeClassicalPoolKeys writes the Ed25519 cold key, the Praos VRF key, the
// Sum6 KES key and the operational certificate of a pool, plus its payment
// and stake keys. The derivation is deterministic from the root key.
func writeClassicalPoolKeys(
	root bip32.XPrv,
	account uint32,
	dir string,
	rotateKESPeriod uint64,
) (*poolKeys, error) {
	if err := os.MkdirAll(filepath.Join(dir, "rotate"), 0o700); err != nil {
		return nil, err
	}
	write := func(name string, kf bursa.KeyFile, err error) error {
		if err != nil {
			return err
		}
		return writeKeyFile(filepath.Join(dir, name), kf)
	}
	pk := &poolKeys{}

	cold, err := bursa.GetPoolColdKey(root, 0, account)
	if err != nil {
		return nil, err
	}
	kf, err := bursa.GetPoolColdSKey(cold)
	if err := write("cold.skey", kf, err); err != nil {
		return nil, err
	}
	kf, err = bursa.GetPoolColdVKey(cold)
	if err := write("cold.vkey", kf, err); err != nil {
		return nil, err
	}
	coldSeed := cold.PrivateKey()[:ed25519.SeedSize]
	coldVkey := ed25519.NewKeyFromSeed(coldSeed).Public().(ed25519.PublicKey)
	pk.coldHash = lcommon.Blake2b224Hash(coldVkey).Bytes()

	vrfSeed, err := bursa.GetVRFSeed(root, account)
	if err != nil {
		return nil, err
	}
	vrfVkey, vrfSkey, err := bursa.GetVRFKeyPair(vrfSeed)
	if err != nil {
		return nil, err
	}
	kf, err = bursa.GetVRFSKey(vrfSkey)
	if err := write("vrf.skey", kf, err); err != nil {
		return nil, err
	}
	kf, err = bursa.GetVRFVKey(vrfVkey)
	if err := write("vrf.vkey", kf, err); err != nil {
		return nil, err
	}
	pk.vrfHash = lcommon.Blake2b256Hash(vrfVkey).Bytes()

	kesSeed, err := bursa.GetKESSeed(root, account)
	if err != nil {
		return nil, err
	}
	kesKey, kesVkey, err := bursa.GetKESKeyPair(kesSeed)
	if err != nil {
		return nil, err
	}
	kf, err = bursa.GetKESSKey(kesKey)
	if err := write("kes.skey", kf, err); err != nil {
		return nil, err
	}
	kf, err = bursa.GetKESVKey(kesVkey)
	if err := write("kes.vkey", kf, err); err != nil {
		return nil, err
	}

	opCert, err := ledger.CreateOpCert(kesVkey, 0, 0, coldSeed)
	if err != nil {
		return nil, err
	}
	if err := writeOpCert(
		filepath.Join(dir, "opcert.cert"),
		"NodeOperationalCertificate",
		"Operational Certificate",
		opCert, coldVkey,
	); err != nil {
		return nil, err
	}
	if rotateKESPeriod > 0 {
		// Any 32-byte seed makes a Sum6 key; hashing the first seed keeps
		// the second key deterministic and distinct from it.
		kesKey, kesVkey, err := bursa.GetKESKeyPair(
			lcommon.Blake2b256Hash(append(kesSeed, 'r')).Bytes(),
		)
		if err != nil {
			return nil, err
		}
		kf, err = bursa.GetKESSKey(kesKey)
		if err := write("rotate/kes.skey", kf, err); err != nil {
			return nil, err
		}
		opCert, err := ledger.CreateOpCert(kesVkey, 1, rotateKESPeriod, coldSeed)
		if err != nil {
			return nil, err
		}
		if err := writeOpCert(
			filepath.Join(dir, "rotate", "opcert.cert"),
			"NodeOperationalCertificate",
			"Operational Certificate",
			opCert, coldVkey,
		); err != nil {
			return nil, err
		}
	}

	acct, err := bursa.GetAccountKey(root, account)
	if err != nil {
		return nil, err
	}
	stakeKey, err := bursa.GetStakeKey(acct, 0)
	if err != nil {
		return nil, err
	}
	payKey, err := bursa.GetPaymentKey(acct, 0)
	if err != nil {
		return nil, err
	}
	stakeHash := stakeKey.Public().PublicKey().Hash()
	payHash := payKey.Public().PublicKey().Hash()
	pk.stakeHash = stakeHash[:]
	pk.payHash = payHash[:]
	kf, err = bursa.GetStakeSKey(stakeKey)
	if err := write("stake.skey", kf, err); err != nil {
		return nil, err
	}
	kf, err = bursa.GetPaymentSKey(payKey)
	if err := write("payment.skey", kf, err); err != nil {
		return nil, err
	}
	return pk, nil
}

// writeClassicalFaucet is writeFaucet for an Ed25519 payment key.
func writeClassicalFaucet(root bip32.XPrv, dir string) (string, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	acct, err := bursa.GetAccountKey(root, 0)
	if err != nil {
		return "", err
	}
	key, err := bursa.GetPaymentKey(acct, 0)
	if err != nil {
		return "", err
	}
	kf, err := bursa.GetPaymentSKey(key)
	if err != nil {
		return "", err
	}
	if err := writeKeyFile(filepath.Join(dir, "payment.skey"), kf); err != nil {
		return "", err
	}
	kf, err = bursa.GetPaymentVKey(key)
	if err != nil {
		return "", err
	}
	if err := writeKeyFile(filepath.Join(dir, "payment.vkey"), kf); err != nil {
		return "", err
	}
	hash := key.Public().PublicKey().Hash()
	addr, err := bursa.GetPQEnterpriseAddress(hash[:], "testnet")
	if err != nil {
		return "", err
	}
	addrBytes, err := addr.Bytes()
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(
		filepath.Join(dir, "payment.addr"), []byte(addr.String()+"\n"), 0o600,
	); err != nil {
		return "", err
	}
	return hex.EncodeToString(addrBytes), nil
}

// leiosCredential is one entry of the test-only Leios key file: the hex BLS
// signing key and the registration (public key and possession proof) that
// genesis records for the pool.
type leiosCredential struct {
	SigningKey   string         `json:"signingKey"`
	Registration map[string]any `json:"registration"`
}

func readLeiosCredentials(path string) ([]leiosCredential, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var creds []leiosCredential
	if err := json.Unmarshal(data, &creds); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	for i, c := range creds {
		raw, err := hex.DecodeString(c.SigningKey)
		if err != nil || len(raw) != 32 || len(c.Registration) == 0 {
			return nil, fmt.Errorf("%s: entry %d is malformed", path, i)
		}
	}
	return creds, nil
}

// writeLeiosVoteKey writes the pool's BLS vote signing key as a text
// envelope, the format dingo's leiosVoteSigningKeyFile accepts.
func writeLeiosVoteKey(dir, signingKeyHex string) error {
	raw, err := hex.DecodeString(signingKeyHex)
	if err != nil || len(raw) != 32 {
		return errors.New("the Leios signing key must be 32 bytes of hex")
	}
	payload, err := cbor.Encode(raw)
	if err != nil {
		return err
	}
	return writeKeyFile(filepath.Join(dir, "leios-vote.skey"), bursa.KeyFile{
		Type:        "BLS12-381 Signing Key",
		Description: "Leios BLS signing key",
		CborHex:     hex.EncodeToString(payload),
	})
}

// writePQLeiosVoteKey derives the pool's FN-DSA-512 Leios vote key, writes it
// as a text envelope and returns the registration genesis records for the
// pool. The seed is the pool-cold derivation at index 1, a key distinct from
// the cold key at index 0, so a vote key never signs anything else.
func writePQLeiosVoteKey(
	root bip32.XPrv,
	account uint32,
	dir string,
) (map[string]any, error) {
	seed, err := bursa.DerivePQSeed(root, bursa.PQRolePoolCold, account, 1)
	if err != nil {
		return nil, err
	}
	key, err := leios.NewPQVoteSigningKey(seed)
	if err != nil {
		return nil, err
	}
	registration, err := key.PQRegistration()
	if err != nil {
		return nil, err
	}
	payload, err := cbor.Encode(seed)
	if err != nil {
		return nil, err
	}
	if err := writeKeyFile(filepath.Join(dir, "leios-vote.skey"), bursa.KeyFile{
		Type:        "FN-DSA-512 Leios Signing Key",
		Description: "Leios FN-DSA-512 vote signing key",
		CborHex:     hex.EncodeToString(payload),
	}); err != nil {
		return nil, err
	}
	// Genesis decodes the key's byte strings as base64.
	return map[string]any{
		"publicKey":       base64.StdEncoding.EncodeToString(registration.PublicKey),
		"possessionProof": base64.StdEncoding.EncodeToString(registration.PossessionProof),
	}, nil
}
