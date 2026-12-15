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
	cfg := &pqcrypto.Config{Enabled: true}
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
