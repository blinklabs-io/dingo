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

package benchci

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// ReferenceSelectedHeader retains every member of the formatter's actual new
// suffix, even when its independently decoded body is unavailable.
type ReferenceSelectedHeader struct {
	Point          ReferencePoint                 `json:"point"`
	Number         uint64                         `json:"number,string"`
	Kind           string                         `json:"kind"`
	VerifiedHeader *experiment.RecordedBodyHeader `json:"verified_header"`
	Unavailable    string                         `json:"unavailable"`
}

// ReferencePublication is a post-publication trace of one native selected
// suffix. LogHost is an upper bound, not the atomic publication timestamp.
// An extension trace can be omitted by the reference node's empty-event limiter.
type ReferencePublication struct {
	Observation         ReferenceObservation      `json:"observation"`
	Fork                bool                      `json:"fork"`
	Tip                 ReferencePoint            `json:"tip"`
	Members             []ReferenceSelectedHeader `json:"members"`
	Anchor              *ReferenceChainHash       `json:"anchor"`
	LogHost             *HostMembership           `json:"log_host"`
	AncestryUnavailable string                    `json:"ancestry_unavailable"`
	Unavailable         string                    `json:"unavailable"`
}

// ReduceReferencePublications verifies the native full suffix against original
// CBOR. It never fills missing transitions from adjacent sampled trace tips.
func ReduceReferencePublications(
	node NodeResources,
	graph FetchBodyGraph,
	model *HostClockModel,
	window *HostWindow,
) ([]ReferencePublication, error) {
	var rows []ReferencePublication
	seen := map[uint64]map[uint64]bool{}
	for _, o := range node.Reference {
		fork := o.Namespace == "ChainDB.AddBlockEvent.SwitchedToAFork"
		if !fork && o.Namespace != "ChainDB.AddBlockEvent.AddedToCurrentChain" {
			continue
		}
		if o.Source != node.Name || o.Generation == 0 || o.Sequence == 0 || o.UTC.IsZero() {
			return nil, errors.New("reference publication lacks its source identity")
		}
		if seen[o.Generation] == nil {
			seen[o.Generation] = map[uint64]bool{}
		}
		if seen[o.Generation][o.Sequence] {
			return nil, errors.New("duplicate reference publication identity")
		}
		seen[o.Generation][o.Sequence] = true
		row := ReferencePublication{Observation: o, Fork: fork}
		var text string
		if err := json.Unmarshal(o.Fields["newtip"], &text); err != nil {
			return nil, err
		}
		tip, err := ParseReferencePoint(text)
		if err != nil || tip.Genesis {
			return nil, errors.New("reference publication lacks a full selected tip")
		}
		row.Tip = tip
		if model != nil && window != nil && node.Identity.BootID == model.BootID &&
			node.Identity.TimeNamespace == model.TimeNamespace {
			at, err := model.Occurrence(o.UTC, o.UTC, *window)
			if err != nil {
				row.Unavailable = err.Error()
			} else {
				row.LogHost = &at
			}
		} else {
			row.Unavailable = "paired common-host publication clock is unavailable"
		}
		raw, ok := o.Fields["headers"]
		if !ok {
			row.AncestryUnavailable = "reference trace omits its detailed selected suffix"
			rows = append(rows, row)
			continue
		}
		var headers []struct {
			Hash   string  `json:"hash"`
			Slot   *uint64 `json:"slotNo,string"`
			Number *uint64 `json:"blockNo,string"`
			Kind   string  `json:"kind"`
		}
		if err := json.Unmarshal(raw, &headers); err != nil {
			return nil, err
		}
		if string(raw) == "null" {
			return nil, errors.New("reference publication has null suffix metadata")
		}
		if len(headers) == 0 {
			row.AncestryUnavailable = "native trace reports no selected suffix members"
			rows = append(rows, row)
			continue
		}
		memberHashes := map[string]bool{}
		for i, h := range headers {
			hash := h.Hash
			if !referenceHash(hash) {
				if err := json.Unmarshal([]byte(h.Hash), &hash); err != nil ||
					!referenceHash(hash) {
					return nil, errors.New("selected suffix lacks a full native header hash")
				}
			}
			if memberHashes[hash] {
				return nil, errors.New("selected suffix repeats a full header hash")
			}
			memberHashes[hash] = true
			if h.Slot == nil || h.Number == nil || h.Kind == "" {
				return nil, errors.New("selected suffix omits native slot, block number or kind")
			}
			member := ReferenceSelectedHeader{
				Point:  ReferencePoint{Hash: hash, Slot: *h.Slot},
				Number: *h.Number,
				Kind:   h.Kind,
			}
			if i > 0 &&
				(member.Point.Slot < row.Members[i-1].Point.Slot || member.Number < row.Members[i-1].Number) {
				return nil, errors.New("selected suffix reverses its native chain order")
			}
			if body, ok := graph.headers[hash]; ok {
				if body.Slot != *h.Slot || body.Number != *h.Number {
					return nil, errors.New(
						"selected suffix differs from its independently decoded CBOR",
					)
				}
				bodyCopy := body
				member.VerifiedHeader = &bodyCopy
				if i == 0 {
					parent := ReferenceChainHash{Hash: hex.EncodeToString(body.Parent)}
					if bytes.Equal(body.Parent, make([]byte, 32)) {
						if body.Number != 0 {
							return nil, errors.New(
								"selected suffix has a zero parent outside its origin block",
							)
						}
						parent = ReferenceChainHash{Genesis: true}
					}
					row.Anchor = &parent
				} else {
					previous := row.Members[i-1]
					if hex.EncodeToString(body.Parent) != previous.Point.Hash {
						return nil, errors.New("selected suffix has inconsistent full-hash ancestry")
					}
				}
			} else {
				member.Unavailable = "original full block CBOR is unavailable"
				row.AncestryUnavailable = "one or more selected suffix bodies are unavailable"
			}
			row.Members = append(row.Members, member)
		}
		if row.Members[len(row.Members)-1].Point != row.Tip {
			return nil, errors.New("selected suffix does not end at its published full tip")
		}
		rows = append(rows, row)
	}
	return rows, nil
}
