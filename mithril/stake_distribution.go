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

package mithril

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
)

// TrustedSigner is a party's entry in the epoch's trusted stake
// distribution: its stake and the STM verification key it signs with.
type TrustedSigner struct {
	// Stake is the party's stake in lovelace.
	Stake uint64
	// VerificationKey is the 96-byte BLS verification key the party must
	// register. Proof of possession only shows that a registrant holds the
	// key it submits; pinning the key here is what binds it to the pool.
	VerificationKey []byte
}

type trustedSignerJSON struct {
	Stake           uint64 `json:"stake"`
	VerificationKey string `json:"verification_key"`
}

// ParseStakeDistribution reads an aggregator stake distribution: a JSON
// object mapping each signer's party ID (its pool ID) to an object holding
// its stake in lovelace and the hex of its 96-byte BLS verification key.
// Every stake must be positive, no party may appear twice, and the total
// must fit in a uint64.
func ParseStakeDistribution(r io.Reader) (map[string]TrustedSigner, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, errors.New(
			"decoding stake distribution: not a JSON object",
		)
	}
	dist := make(map[string]TrustedSigner)
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("decoding stake distribution: %w", err)
		}
		party, _ := tok.(string)
		var entry trustedSignerJSON
		if err := dec.Decode(&entry); err != nil {
			return nil, fmt.Errorf(
				"decoding entry of party %q: %w", party, err,
			)
		}
		// encoding/json keeps the last of repeated keys, which would let a
		// typo in the trusted file silently change a pool's stake.
		if _, ok := dist[party]; ok {
			return nil, fmt.Errorf(
				"stake distribution repeats party %q", party,
			)
		}
		vk, err := hex.DecodeString(entry.VerificationKey)
		if err != nil || len(vk) != stmVerificationKeyBytes {
			return nil, fmt.Errorf(
				"stake distribution verification key of party %q must be "+
					"%d hex-encoded bytes",
				party, stmVerificationKeyBytes,
			)
		}
		dist[party] = TrustedSigner{Stake: entry.Stake, VerificationKey: vk}
	}
	if _, err := dec.Token(); err != nil {
		return nil, fmt.Errorf("decoding stake distribution: %w", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New(
			"decoding stake distribution: trailing data after the object",
		)
	}
	if len(dist) == 0 {
		return nil, errors.New("stake distribution is empty")
	}
	var total uint64
	for party, signer := range dist {
		if !partyIDPattern.MatchString(party) {
			return nil, fmt.Errorf(
				"stake distribution has invalid party ID %q", party,
			)
		}
		if signer.Stake == 0 {
			return nil, fmt.Errorf(
				"stake distribution gives party %q no stake", party,
			)
		}
		if total > math.MaxUint64-signer.Stake {
			return nil, errors.New("stake distribution total overflows")
		}
		total += signer.Stake
	}
	return dist, nil
}
