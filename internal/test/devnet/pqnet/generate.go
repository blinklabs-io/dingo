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
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/blinklabs-io/bursa"
	"github.com/blinklabs-io/bursa/bip32"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/kes"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
)

// devnetMnemonic is a public test vector. Every key of the devnet derives
// from it, so the network is reproducible and holds nothing of value.
const devnetMnemonic = "abandon abandon abandon abandon abandon abandon " +
	"abandon abandon abandon abandon abandon abandon abandon abandon " +
	"abandon abandon abandon abandon abandon abandon abandon abandon " +
	"abandon art"

// vrfParamsSeedHex is the network's LaV public-setup seed.
const vrfParamsSeedHex = "64696e676f2d70712d6465766e65742d6c61762d706172616d732d7631000000"

// poolStakeLovelace and faucetLovelace fund the genesis stake of each pool
// and the faucet. The faucet pays every fee of a run: about 0.16 ADA per
// classical transaction, so a capacity run carrying 1,000 tx/s for half an
// hour spends about 300,000 ADA. Together they stay under the genesis
// maxLovelaceSupply of 2,000,000 ADA.
const (
	poolStakeLovelace = 300_000_000_000
	faucetLovelace    = 1_000_000_000_000
)

type config struct {
	out string
	// hosts maps a node name to the address its peers dial; a node missing
	// from it is dialled on loopback.
	hosts             map[string]string
	templates         string
	pools             int
	networkMagic      int
	startDelaySeconds int
	epochLength       int
	slotsPerKESPeriod int
	basePort          int
	// activeSlotsCoeff is the genesis f. Leios certifies an endorser block
	// only when the ranking block after the announcing one comes at least the
	// certification gap (14 slots here) later, so a high f leaves almost
	// every endorser block uncertified.
	activeSlotsCoeff float64
	securityParam    int
	// pq selects post-quantum VRF, KES and operational-certificate keys and
	// the pqCrypto genesis gate; false generates the classical equivalents.
	pq bool
	// leios registers a Leios BLS key for every pool and enables the Leios
	// runtime on the nodes.
	leios bool
	// leiosVotes selects the Leios vote scheme under the pq gate: empty for
	// BLS votes with the test-only credentials, leiosVotesFNDSA512 for
	// FN-DSA-512 votes whose keys derive from the devnet mnemonic.
	leiosVotes string
	// opcertReuse sets the genesis pqCrypto.opcertReuse gate and makes
	// the nodes forge reuse-form headers.
	opcertReuse bool
	// plutusBuiltins sets the genesis pqCrypto.plutusBuiltins gate, which
	// opens the CIP-0206 prototype Plutus builtins.
	plutusBuiltins bool
	// leiosCredentials and leiosDijkstraGenesis are the test-only BLS keys
	// and the Dijkstra genesis carrying the Leios parameters.
	leiosCredentials     string
	leiosDijkstraGenesis string
	// ebTxsSize and ebReferencesSize replace the Leios Dijkstra genesis's
	// maxEndorserBlockTxsSize and maxEndorserBlockReferencesSize when
	// non-zero. The references limit bounds the transaction count at about
	// 34 bytes per transaction, so it must grow with the transactions limit
	// for small transactions to fill an endorser block.
	ebTxsSize        uint64
	ebReferencesSize uint64
	// maxBlockBodySize replaces the genesis maxBlockBodySize when non-zero,
	// in either mode.
	maxBlockBodySize uint64
	// kesScheme selects the KES scheme of the pools' hot keys and headers:
	// empty for Sum6KES-FN-DSA-512, otherwise a key of kesSchemes. It needs
	// pq.
	kesScheme string
	// rotateKESPeriod, when non-zero, also writes each pool a second KES key
	// and an operational certificate with issue number 1 starting at this
	// KES period, under keys/POOL/rotate, for a run to swap in and reload.
	rotateKESPeriod uint64
	// tachys selects the consensus the nodes run: empty for Praos, or one of
	// the tachys* modes.
	tachys string
}

// kesHashedCompact is the -kes value, and the genesis pqCrypto.kes value, that
// selects the hashed compact KES scheme.
const kesHashedCompact = "hashed-compact-sum6-fn-dsa-512"

// kesSchemes maps the -kes value, which is also the genesis pqCrypto.kes
// value, to its KES scheme. The empty value is Sum6KES-FN-DSA-512.
var kesSchemes = map[string]kes.SumScheme{
	"sum6-fn-dsa-512":               kes.Sum6FNDSA512,
	kesHashedCompact:                kes.HashedCompactSum6FNDSA512,
	"sum6-ml-dsa-44":                kes.Sum6MLDSA44,
	"hashed-compact-sum6-ml-dsa-44": kes.HashedCompactSum6MLDSA44,
}

// The -tachys values. Both give every slot a leader chosen from the public
// stake distribution. tachysVRF keeps the VRF certificate in headers as
// CIP-0177 specifies; tachysVRFFree drops it and derives the epoch nonce
// from block slots instead.
const (
	tachysVRF     = "vrf"
	tachysVRFFree = "vrf-free"
)

// leiosVotesFNDSA512 is the -leios-votes value, and the genesis
// pqCrypto.leiosVotes value, that selects FN-DSA-512 Leios votes.
const leiosVotesFNDSA512 = "fn-dsa-512"

type poolKeys struct {
	coldHash  []byte
	vrfHash   []byte
	stakeHash []byte
	payHash   []byte
}

func generate(cfg config) error {
	if cfg.pools < 1 {
		return errors.New("-pools must be at least 1")
	}
	if _, ok := kesSchemes[cfg.kesScheme]; cfg.kesScheme != "" && !ok {
		return fmt.Errorf("-kes %q is not supported", cfg.kesScheme)
	}
	if cfg.kesScheme != "" && !cfg.pq {
		return errors.New("-kes needs -pq")
	}
	if cfg.activeSlotsCoeff <= 0 || cfg.activeSlotsCoeff > 1 {
		return errors.New("-active-slots-coeff must be in (0, 1]")
	}
	if cfg.securityParam < 1 {
		return errors.New("-security-param must be at least 1")
	}
	switch cfg.tachys {
	case "":
	case tachysVRF, tachysVRFFree:
		// A public schedule leads every slot; a node refuses any other f.
		if cfg.activeSlotsCoeff != 1 {
			return errors.New("-tachys needs -active-slots-coeff 1")
		}
	default:
		return fmt.Errorf(
			"-tachys %q is not supported, want %q or %q",
			cfg.tachys, tachysVRF, tachysVRFFree,
		)
	}
	// Dingo refuses a genesis whose epoch does not exceed the randomness
	// stabilisation window 4k/f, so fail here instead of at node start.
	if window := 4 * float64(cfg.securityParam) / cfg.activeSlotsCoeff; float64(cfg.epochLength) <= window {
		return fmt.Errorf(
			"-epoch-length %d must exceed the randomness stabilisation window 4k/f = %.0f slots",
			cfg.epochLength, window,
		)
	}
	root, err := bursa.GetRootKeyFromMnemonic(devnetMnemonic, "")
	if err != nil {
		return err
	}
	var paramsSeed [pqcrypto.VRFSeedSize]byte
	raw, err := hex.DecodeString(vrfParamsSeedHex)
	if err != nil || len(raw) != pqcrypto.VRFSeedSize {
		return errors.New("invalid VRF parameter seed")
	}
	copy(paramsSeed[:], raw)

	if cfg.plutusBuiltins && !cfg.pq {
		return errors.New("-plutus-builtins needs -pq: the switch is part of the pqCrypto genesis gate")
	}
	if cfg.opcertReuse && !cfg.pq {
		return errors.New("-opcert-reuse needs -pq: the form is part of the pqCrypto genesis gate")
	}
	switch cfg.leiosVotes {
	case "":
	case leiosVotesFNDSA512:
		if !cfg.leios {
			return errors.New("-leios-votes needs -leios")
		}
		if !cfg.pq {
			return errors.New("-leios-votes needs -pq: the vote scheme is part of the pqCrypto genesis gate")
		}
	default:
		return fmt.Errorf(
			"-leios-votes %q is not supported, want %q",
			cfg.leiosVotes, leiosVotesFNDSA512,
		)
	}
	var leiosKeys []leiosCredential
	if cfg.leios && cfg.leiosVotes == "" {
		leiosKeys, err = readLeiosCredentials(cfg.leiosCredentials)
		if err != nil {
			return err
		}
		if len(leiosKeys) < cfg.pools {
			return fmt.Errorf(
				"%s holds %d Leios keys for %d pools",
				cfg.leiosCredentials, len(leiosKeys), cfg.pools,
			)
		}
	}

	funds := map[string]uint64{}
	pools := map[string]any{}
	stake := map[string]string{}
	for i := 1; i <= cfg.pools; i++ {
		dir := filepath.Join(cfg.out, "keys", fmt.Sprintf("pool%d", i))
		pk, err := writeModePoolKeys(cfg, root, paramsSeed, uint32(i), dir)
		if err != nil {
			return fmt.Errorf("pool %d: %w", i, err)
		}
		addrBytes, err := poolAddress(pk)
		if err != nil {
			return err
		}
		funds[hex.EncodeToString(addrBytes)] = poolStakeLovelace
		poolID := hex.EncodeToString(pk.coldHash)
		pool := map[string]any{
			"cost":      0,
			"margin":    0.0,
			"metadata":  nil,
			"owners":    []string{},
			"pledge":    0,
			"publicKey": poolID,
			"relays":    []any{},
			"rewardAccount": map[string]any{
				"credential": map[string]any{
					"key hash": hex.EncodeToString(pk.stakeHash),
				},
				"network": "Testnet",
			},
			"vrf": hex.EncodeToString(pk.vrfHash),
		}
		if i <= len(leiosKeys) {
			pool["leiosKey"] = leiosKeys[i-1].Registration
			if err := writeLeiosVoteKey(dir, leiosKeys[i-1].SigningKey); err != nil {
				return fmt.Errorf("pool %d: %w", i, err)
			}
		}
		if cfg.leiosVotes == leiosVotesFNDSA512 {
			registration, err := writePQLeiosVoteKey(root, uint32(i), dir)
			if err != nil {
				return fmt.Errorf("pool %d: %w", i, err)
			}
			pool["leiosKey"] = registration
		}
		pools[poolID] = pool
		stake[hex.EncodeToString(pk.stakeHash)] = poolID
	}

	writeFaucetKeys := writeFaucet
	if !cfg.pq {
		writeFaucetKeys = writeClassicalFaucet
	}
	faucetAddr, err := writeFaucetKeys(root, filepath.Join(cfg.out, "faucet"))
	if err != nil {
		return err
	}
	funds[faucetAddr] = faucetLovelace

	start := time.Now().Add(time.Duration(cfg.startDelaySeconds) * time.Second)
	if err := writeGenesis(cfg, start, funds, pools, stake); err != nil {
		return err
	}
	return writeNodeFiles(cfg)
}

func writeKeyFile(path string, kf bursa.KeyFile) error {
	data, err := json.MarshalIndent(kf, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o600)
}

// writeModePoolKeys writes the post-quantum or the classical key set of a
// pool, as the configuration selects.
func writeModePoolKeys(
	cfg config,
	root bip32.XPrv,
	paramsSeed [pqcrypto.VRFSeedSize]byte,
	account uint32,
	dir string,
) (*poolKeys, error) {
	if cfg.pq {
		scheme := kes.Sum6FNDSA512
		if s, ok := kesSchemes[cfg.kesScheme]; ok {
			scheme = s
		}
		return writePoolKeys(
			root, paramsSeed, scheme, account, dir, cfg.rotateKESPeriod,
		)
	}
	return writeClassicalPoolKeys(root, account, dir, cfg.rotateKESPeriod)
}

func writePoolKeys(
	root bip32.XPrv,
	paramsSeed [pqcrypto.VRFSeedSize]byte,
	scheme kes.SumScheme,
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

	cold, err := bursa.NewPQKey(root, bursa.PQRolePoolCold, account, 0)
	if err != nil {
		return nil, err
	}
	kf, err := cold.SigningKeyFile()
	if err := write("cold.skey", kf, err); err != nil {
		return nil, err
	}
	kf, err = cold.VerificationKeyFile()
	if err := write("cold.vkey", kf, err); err != nil {
		return nil, err
	}
	coldObject, err := cold.VerificationKeyObject()
	if err != nil {
		return nil, err
	}
	pk.coldHash = bursa.PQVerificationKeyHash(coldObject)

	vrfSeed, err := bursa.DerivePQSeed(root, bursa.PQRoleVRF, account, 0)
	if err != nil {
		return nil, err
	}
	kf, err = bursa.PQVRFSigningKeyFile(vrfSeed)
	if err := write("vrf.skey", kf, err); err != nil {
		return nil, err
	}
	vrfObject, err := bursa.PQVRFVerificationKeyObject(paramsSeed, vrfSeed)
	if err != nil {
		return nil, err
	}
	kf, err = bursa.PQVRFVerificationKeyFile(vrfObject)
	if err := write("vrf.vkey", kf, err); err != nil {
		return nil, err
	}
	pk.vrfHash = bursa.PQVRFKeyHash(vrfObject)

	kesKey, kesVkey, err := bursa.DerivePQKESWith(scheme, root, account, 0)
	if err != nil {
		return nil, err
	}
	kf, err = bursa.PQKESSigningKeyFile(kesKey)
	if err := write("kes.skey", kf, err); err != nil {
		return nil, err
	}
	kf, err = bursa.PQKESVerificationKeyFile(kesVkey)
	if err := write("kes.vkey", kf, err); err != nil {
		return nil, err
	}

	opCert, coldVkey, err := ledger.CreateOpCertPQ(
		kesVkey, 0, 0, pqcrypto.AlgFNDSA512, cold.Seed,
	)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(coldVkey, coldObject) {
		return nil, errors.New("opcert cold key differs from the cold vkey")
	}
	if err := writeOpCert(
		filepath.Join(dir, "opcert.cert"),
		"NodeOperationalCertificatePQ_EXPERIMENTAL",
		"Operational Certificate (post-quantum, experimental)",
		opCert, coldVkey,
	); err != nil {
		return nil, err
	}
	if rotateKESPeriod > 0 {
		kesKey, kesVkey, err := bursa.DerivePQKESWith(scheme, root, account, 1)
		if err != nil {
			return nil, err
		}
		kf, err = bursa.PQKESSigningKeyFile(kesKey)
		if err := write("rotate/kes.skey", kf, err); err != nil {
			return nil, err
		}
		opCert, coldVkey, err := ledger.CreateOpCertPQ(
			kesVkey, 1, rotateKESPeriod, pqcrypto.AlgFNDSA512, cold.Seed,
		)
		if err != nil {
			return nil, err
		}
		if err := writeOpCert(
			filepath.Join(dir, "rotate", "opcert.cert"),
			"NodeOperationalCertificatePQ_EXPERIMENTAL",
			"Operational Certificate (post-quantum, experimental)",
			opCert, coldVkey,
		); err != nil {
			return nil, err
		}
	}

	stakeKey, err := bursa.NewPQKey(root, bursa.PQRoleStake, account, 0)
	if err != nil {
		return nil, err
	}
	pk.stakeHash = stakeKey.KeyHash()
	payKey, err := bursa.NewPQKey(root, bursa.PQRolePayment, account, 0)
	if err != nil {
		return nil, err
	}
	pk.payHash = payKey.KeyHash()
	for name, key := range map[string]*bursa.PQKey{
		"stake": stakeKey, "payment": payKey,
	} {
		kf, err := key.SigningKeyFile()
		if err := write(name+".skey", kf, err); err != nil {
			return nil, err
		}
	}
	return pk, nil
}

// writeOpCert writes the operational certificate in the layout of a
// cardano-cli one, [[hot vkey, counter, period, signature], cold vkey], with
// a post-quantum cold key and signature.
func writeOpCert(
	path, fileType, description string,
	opCert *ledger.OpCert,
	coldVkey []byte,
) error {
	payload, err := cbor.Encode([]any{
		[]any{
			opCert.KesVkey, opCert.IssueNumber, opCert.KesPeriod,
			opCert.ColdSignature,
		},
		coldVkey,
	})
	if err != nil {
		return err
	}
	kf := bursa.KeyFile{
		Type:        fileType,
		Description: description,
		CborHex:     hex.EncodeToString(payload),
	}
	data, err := json.MarshalIndent(kf, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o600)
}

// writeFaucet writes the faucet payment key and returns the hex of its
// enterprise address, which genesis funds.
func writeFaucet(root bip32.XPrv, dir string) (string, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	key, err := bursa.NewPQKey(root, bursa.PQRolePayment, 0, 0)
	if err != nil {
		return "", err
	}
	kf, err := key.SigningKeyFile()
	if err != nil {
		return "", err
	}
	if err := writeKeyFile(filepath.Join(dir, "payment.skey"), kf); err != nil {
		return "", err
	}
	kf, err = key.VerificationKeyFile()
	if err != nil {
		return "", err
	}
	if err := writeKeyFile(filepath.Join(dir, "payment.vkey"), kf); err != nil {
		return "", err
	}
	addr, err := bursa.GetPQEnterpriseAddress(key.KeyHash(), "testnet")
	if err != nil {
		return "", err
	}
	addrBytes, err := addr.Bytes()
	if err != nil {
		return "", err
	}
	addrHex := hex.EncodeToString(addrBytes)
	if err := os.WriteFile(
		filepath.Join(dir, "payment.addr"), []byte(addr.String()+"\n"), 0o600,
	); err != nil {
		return "", err
	}
	return addrHex, nil
}
