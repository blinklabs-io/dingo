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
	"encoding/json"
	"fmt"

	"github.com/blinklabs-io/dingo/ledger/stakeproof"
)

// Decode rows separately. Decoding a Bootstrap in one call also buffers
// the complete JSON document and retains all the decoded output structs.
func readProver(path string) (*stakeproof.Prover, error) {
	builder := stakeproof.NewBuilder(0, 0)
	var point stakeproof.Point
	var pools []stakeproof.PoolID
	err := decodeFile(path, func(dec *json.Decoder) error {
		first, err := dec.Token()
		if err != nil {
			return err
		}
		if first != json.Delim('{') {
			return stakeproof.ErrInvalid
		}
		seen := map[json.Token]bool{}
		for dec.More() {
			key, err := dec.Token()
			if err != nil {
				return err
			}
			if seen[key] {
				return fmt.Errorf("duplicate projection field %v", key)
			}
			seen[key] = true
			switch key {
			case "target":
				err = dec.Decode(&point.Target)
			case "slot":
				err = dec.Decode(&point.Slot)
			case "header":
				err = dec.Decode(&point.Header)
			case "pools":
				err = dec.Decode(&pools)
			case "accounts":
				err = rows(dec, builder.AddAccount)
			case "outputs":
				err = rows(dec, builder.AddOutput)
			default:
				return fmt.Errorf("unknown projection field %v", key)
			}
			if err != nil {
				return err
			}
		}
		_, err = dec.Token()
		return err
	})
	if err != nil {
		return nil, err
	}
	return builder.Prepare(point, pools, nil)
}

func rows[T any](dec *json.Decoder, add func(T) error) error {
	first, err := dec.Token()
	if err != nil || first == nil {
		return err
	}
	if first != json.Delim('[') {
		return stakeproof.ErrInvalid
	}
	for dec.More() {
		var row T
		if err := dec.Decode(&row); err != nil {
			return err
		}
		if err := add(row); err != nil {
			return err
		}
	}
	_, err = dec.Token()
	return err
}
