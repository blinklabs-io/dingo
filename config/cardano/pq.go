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

package cardano

import (
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/blinklabs-io/gouroboros/pqcrypto"
)

// pqCryptoGenesis is the optional "pqCrypto" object of the Shelley genesis.
// The Shelley genesis hash covers it, so every node of a network agrees on
// the gate and on the LaV public setup seed.
type pqCryptoGenesis struct {
	Enabled       bool   `json:"enabled"`
	VRFParamsSeed string `json:"vrfParamsSeed"`
	// LeiosVotes names the Leios vote signature scheme. Empty keeps BLS.
	LeiosVotes string `json:"leiosVotes"`
	// KES names the KES scheme of block headers. Empty keeps
	// Sum6KES-FN-DSA-512.
	KES string `json:"kes"`
	// OpCertReuse selects the operational certificate reuse header form.
	OpCertReuse bool `json:"opcertReuse"`
	// PlutusBuiltins opens the CIP-0206 prototype Plutus builtins
	// verifyMlDsaSignature and verifySlhDsaSignature to PlutusV3 and
	// PlutusV4 scripts.
	PlutusBuiltins bool `json:"plutusBuiltins"`
}

// Values of "pqCrypto.kes" in the Shelley genesis.
const (
	pqKESSum6FNDSA512        = "sum6-fn-dsa-512"
	pqKESHashedCompactSum6FN = "hashed-compact-sum6-fn-dsa-512"
	pqKESSum6MLDSA44         = "sum6-ml-dsa-44"
	pqKESHashedCompactSum6ML = "hashed-compact-sum6-ml-dsa-44"
)

func parsePQKES(name string) (pqcrypto.AlgID, error) {
	switch name {
	case "", pqKESSum6FNDSA512:
		return pqcrypto.AlgSum6KESFNDSA512, nil
	case pqKESHashedCompactSum6FN:
		return pqcrypto.AlgHashedCompactSum6KESFNDSA512, nil
	case pqKESSum6MLDSA44:
		return pqcrypto.AlgSum6KESMLDSA44, nil
	case pqKESHashedCompactSum6ML:
		return pqcrypto.AlgHashedCompactSum6KESMLDSA44, nil
	default:
		return 0, fmt.Errorf(
			"pqCrypto kes %q is not supported, want %q, %q, %q or %q",
			name,
			pqKESSum6FNDSA512,
			pqKESHashedCompactSum6FN,
			pqKESSum6MLDSA44,
			pqKESHashedCompactSum6ML,
		)
	}
}

// pqLeiosVotesFNDSA512 selects FN-DSA-512 Leios votes in the genesis.
const pqLeiosVotesFNDSA512 = "fn-dsa-512"

// parsePQLeiosVotes reads the Leios vote scheme from Shelley genesis bytes.
// It is zero, BLS votes, unless the post-quantum gate is enabled.
func parsePQLeiosVotes(data []byte) (pqcrypto.AlgID, error) {
	var doc struct {
		PQCrypto *pqCryptoGenesis `json:"pqCrypto"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return 0, fmt.Errorf("parse pqCrypto genesis: %w", err)
	}
	if doc.PQCrypto == nil || !doc.PQCrypto.Enabled {
		return 0, nil
	}
	switch doc.PQCrypto.LeiosVotes {
	case "":
		return 0, nil
	case pqLeiosVotesFNDSA512:
		return pqcrypto.AlgFNDSA512, nil
	default:
		return 0, fmt.Errorf(
			"pqCrypto leiosVotes %q is not supported, want %q",
			doc.PQCrypto.LeiosVotes,
			pqLeiosVotesFNDSA512,
		)
	}
}

// parsePQCryptoGenesis reads the post-quantum setting from Shelley genesis
// bytes. It returns nil when the genesis has no enabled "pqCrypto" object.
func parsePQCryptoGenesis(data []byte) (*pqcrypto.Config, error) {
	var doc struct {
		PQCrypto *pqCryptoGenesis `json:"pqCrypto"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("parse pqCrypto genesis: %w", err)
	}
	if doc.PQCrypto == nil || !doc.PQCrypto.Enabled {
		return nil, nil
	}
	seed, err := hex.DecodeString(doc.PQCrypto.VRFParamsSeed)
	if err != nil || len(seed) != pqcrypto.VRFSeedSize {
		return nil, fmt.Errorf(
			"pqCrypto vrfParamsSeed must be %d hex-encoded bytes",
			pqcrypto.VRFSeedSize,
		)
	}
	kesAlg, err := parsePQKES(doc.PQCrypto.KES)
	if err != nil {
		return nil, err
	}
	cfg := &pqcrypto.Config{
		Enabled:        true,
		KES:            kesAlg,
		OpCertReuse:    doc.PQCrypto.OpCertReuse,
		PlutusBuiltins: doc.PQCrypto.PlutusBuiltins,
	}
	copy(cfg.VRFSeed[:], seed)
	return cfg, nil
}

// PQConfig returns the network's post-quantum setting read from the Shelley
// genesis. The result is shared by reference and must not be copied. It is
// nil, which reads as disabled, when the genesis does not enable it.
func (c *CardanoNodeConfig) PQConfig() *pqcrypto.Config {
	if c == nil {
		return nil
	}
	return c.pqConfig
}

// PQLeiosVoteAlg returns the signature scheme of Leios votes on this
// network, or zero when votes are BLS signatures aggregated into a
// certificate. It is read from "leiosVotes" in the Shelley genesis
// "pqCrypto" object and is zero unless the post-quantum gate is enabled.
func (c *CardanoNodeConfig) PQLeiosVoteAlg() pqcrypto.AlgID {
	if c == nil {
		return 0
	}
	return c.pqLeiosVoteAlg
}
