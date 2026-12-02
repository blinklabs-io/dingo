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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
)

// ParseStakeDistribution reads an aggregator stake distribution: a JSON
// object mapping each signer's party ID (its pool ID) to its stake in
// lovelace. Every stake must be positive and the total must fit in a uint64.
func ParseStakeDistribution(r io.Reader) (map[string]uint64, error) {
	var dist map[string]uint64
	dec := json.NewDecoder(r)
	if err := dec.Decode(&dist); err != nil {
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
	for party, stake := range dist {
		if !partyIDPattern.MatchString(party) {
			return nil, fmt.Errorf(
				"stake distribution has invalid party ID %q", party,
			)
		}
		if stake == 0 {
			return nil, fmt.Errorf(
				"stake distribution gives party %q no stake", party,
			)
		}
		if total > math.MaxUint64-stake {
			return nil, errors.New("stake distribution total overflows")
		}
		total += stake
	}
	return dist, nil
}
