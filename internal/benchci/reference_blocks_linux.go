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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
)

// ReferenceBlockStage refers to an original log record without duplicating its
// potentially large selected suffix. Publication traces bound adoption from
// above; they are never relabeled as the internal publication instant.
type ReferenceBlockStage struct {
	Name           string          `json:"name"`
	Sequence       uint64          `json:"sequence"`
	EndSequence    *uint64         `json:"end_sequence"`
	MemberIndex    *uint64         `json:"member_index"`
	UTC            time.Time       `json:"utc"`
	Host           *HostMembership `json:"host"`
	UpperBoundOnly bool            `json:"upper_bound_only"`
	Unavailable    string          `json:"unavailable"`
}

// ReferenceBlockTiming names both actual native boundaries. Signed differences
// preserve forwarding before fetch or adoption, rather than imposing ordering.
type ReferenceBlockTiming struct {
	Name          string                `json:"name"`
	FromSequences []uint64              `json:"from_sequences"`
	ToSequence    uint64                `json:"to_sequence"`
	From          *HostMembership       `json:"from"`
	To            *HostMembership       `json:"to"`
	Difference    *SignedHostDifference `json:"difference"`
	Inside        bool                  `json:"inside"`
	Unavailable   string                `json:"unavailable"`
}

// ReferenceBlockLifecycle retains one full hash in one daemon generation.
// All sends, publications and fetches remain separate; duplicate signing
// instances and unqualified receives prevent an invented first boundary.
type ReferenceBlockLifecycle struct {
	Source            string                 `json:"source"`
	Generation        uint64                 `json:"generation"`
	Hash              string                 `json:"hash"`
	Stages            []ReferenceBlockStage  `json:"stages"`
	FetchSequences    []uint64               `json:"fetch_sequences"`
	ForgeSequences    []uint64               `json:"forge_sequences"`
	FirstDecode       *HostMembership        `json:"first_decode"`
	DecodeUnavailable string                 `json:"decode_unavailable"`
	Forge             *HostMembership        `json:"forge"`
	ForgeUnavailable  string                 `json:"forge_unavailable"`
	Timings           []ReferenceBlockTiming `json:"timings"`
}

// ReduceReferenceBlocks joins only the same full identity and process lifetime.
// In particular, only a blocking rising forward update is an announcement;
// catch-up sends and protocol-driver handoff enclosures have different names.
func ReduceReferenceBlocks(
	node NodeResources,
	model *HostClockModel,
	window *HostWindow,
) ([]ReferenceBlockLifecycle, error) {
	qualifiedHost := model != nil && window != nil &&
		node.Identity.BootID == model.BootID &&
		node.Identity.TimeNamespace == model.TimeNamespace
	blocks := map[string]*ReferenceBlockLifecycle{}
	seen := map[string]bool{}
	unknownDecode := map[string]bool{}
	get := func(generation uint64, hash string) (*ReferenceBlockLifecycle, error) {
		if generation == 0 || !referenceHash(hash) {
			return nil, errors.New(
				"reference block lifecycle lacks its full identity or generation",
			)
		}
		key := fmt.Sprintf("%d/%s", generation, hash)
		if blocks[key] == nil {
			blocks[key] = &ReferenceBlockLifecycle{
				Source:     node.Name,
				Generation: generation,
				Hash:       hash,
			}
		}
		return blocks[key], nil
	}
	host := func(o ReferenceObservation) (*HostMembership, string) {
		if !qualifiedHost {
			return nil, "paired common-host boundary is unavailable"
		}
		at, err := model.Occurrence(o.UTC, o.UTC, *window)
		if err != nil {
			return nil, err.Error()
		}
		return &at, ""
	}
	add := func(o ReferenceObservation, hash, name string, stage ReferenceBlockStage) error {
		if o.Source != node.Name || o.Sequence == 0 || o.UTC.IsZero() {
			return errors.New(
				"reference block stage lacks its original source identity",
			)
		}
		block, err := get(o.Generation, hash)
		if err != nil {
			return err
		}
		key := fmt.Sprintf("%d/%d/%s/%s", o.Generation, o.Sequence, hash, name)
		if seen[key] {
			return errors.New("duplicate reference block stage")
		}
		seen[key] = true
		stage.Name, stage.Sequence, stage.UTC = name, o.Sequence, o.UTC
		if !qualifiedHost {
			stage.Host = nil
			stage.Unavailable = "paired common-host boundary is unavailable"
		}
		if stage.Host == nil && stage.Unavailable == "" {
			stage.Host, stage.Unavailable = host(o)
		}
		block.Stages = append(block.Stages, stage)
		return nil
	}
	for _, o := range node.Reference {
		field, name := "", ""
		switch o.Namespace {
		case "Forge.Loop.ForgedBlock":
			field, name = "block", "forged_trace"
		case "Forge.Loop.AdoptedBlock":
			field, name = "blockHash", "self_adoption_trace"
		case "BlockFetch.Server.SendBlock":
			field, name = "block", "body_send_start"
		default:
			continue
		}
		var hash string
		if err := json.Unmarshal(o.Fields[field], &hash); err != nil {
			return nil, err
		}
		if err := add(o, hash, name, ReferenceBlockStage{}); err != nil {
			return nil, err
		}
	}
	for _, dispatch := range node.ReferenceHeaderDispatches {
		if dispatch.Rollback {
			continue
		}
		o := dispatch.Rising
		if o != nil {
			name := "catchup_header_send_start"
			if dispatch.Blocking {
				name = "announcement"
			}
			if err := add(*o, dispatch.Point.Hash, name, ReferenceBlockStage{}); err != nil {
				return nil, err
			}
		} else {
			o = dispatch.Falling
		}
		if o == nil {
			return nil, errors.New(
				"reference header handoff has no retained native edge",
			)
		}
		stage := ReferenceBlockStage{
			Host:        dispatch.DriverHandoff,
			Unavailable: dispatch.Unavailable,
		}
		if dispatch.Rising == nil || dispatch.Falling == nil {
			stage.Host = nil
			stage.Unavailable = "header driver handoff lacks both native edges"
		}
		if dispatch.Falling != nil {
			seq := dispatch.Falling.Sequence
			stage.EndSequence = &seq
		}
		if err := add(*o, dispatch.Point.Hash, "header_driver_handoff", stage); err != nil {
			return nil, err
		}
	}
	for _, publication := range node.ReferencePublications {
		for i, member := range publication.Members {
			index := uint64(i)
			stage := ReferenceBlockStage{
				MemberIndex:    &index,
				Host:           publication.LogHost,
				UpperBoundOnly: true,
				Unavailable:    publication.Unavailable,
			}
			if err := add(publication.Observation, member.Point.Hash, "post_publication_trace", stage); err != nil {
				return nil, err
			}
		}
	}
	for _, fetch := range node.ReferenceFetchTimings {
		o := fetch.Observation
		if o.Source != node.Name || o.Sequence == 0 {
			return nil, errors.New(
				"reference block receive has a foreign or missing source",
			)
		}
		block, err := get(o.Generation, fetch.Hash)
		if err != nil {
			return nil, err
		}
		key := fmt.Sprintf("%d/%s", o.Generation, fetch.Hash)
		if slices.Contains(block.FetchSequences, o.Sequence) {
			return nil, errors.New("duplicate reference block receive")
		}
		block.FetchSequences = append(block.FetchSequences, o.Sequence)
		if fetch.ProtocolDecode == nil || !qualifiedHost {
			unknownDecode[key] = true
			continue
		}
		if block.FirstDecode == nil {
			at := *fetch.ProtocolDecode
			block.FirstDecode = &at
		} else {
			block.FirstDecode.EarliestNS = min(block.FirstDecode.EarliestNS, fetch.ProtocolDecode.EarliestNS)
			block.FirstDecode.LatestNS = min(block.FirstDecode.LatestNS, fetch.ProtocolDecode.LatestNS)
		}
	}
	keys := make([]string, 0, len(blocks))
	for key := range blocks {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	var result []ReferenceBlockLifecycle
	for _, key := range keys {
		block := blocks[key]
		if block == nil {
			return nil, errors.New(
				"reference block lifecycle lacks its retained block",
			)
		}
		if unknownDecode[key] {
			block.FirstDecode = nil
			block.DecodeUnavailable = "a matching receive has no qualified protocol decode bounds"
		} else if block.FirstDecode == nil {
			block.DecodeUnavailable = "no matching successful receive was observed"
		} else if window != nil {
			block.FirstDecode.Location = classifyHostInterval(*block.FirstDecode, *window)
		}
		for _, stage := range block.Stages {
			if stage.Name == "forged_trace" {
				block.ForgeSequences = append(
					block.ForgeSequences,
					stage.Sequence,
				)
				block.Forge = stage.Host
			}
		}
		if len(block.ForgeSequences) != 1 {
			block.Forge = nil
			block.ForgeUnavailable = "no unique native forging instance was observed"
		} else if block.Forge == nil {
			block.ForgeUnavailable = "native forging trace has no qualified common-host clock"
		}
		slices.Sort(block.FetchSequences)
		slices.Sort(block.ForgeSequences)
		for _, stage := range block.Stages {
			if stage.Name == "forged_trace" {
				continue
			}
			for _, origin := range []struct {
				name      string
				at        *HostMembership
				sequences []uint64
				reason    string
			}{
				{"forged_trace_to_", block.Forge, block.ForgeSequences, block.ForgeUnavailable},
				{"first_protocol_decode_to_", block.FirstDecode, block.FetchSequences, block.DecodeUnavailable},
			} {
				row := ReferenceBlockTiming{
					Name:          origin.name + stage.Name,
					FromSequences: slices.Clone(origin.sequences),
					ToSequence:    stage.Sequence,
					From:          origin.at,
					To:            stage.Host,
				}
				if origin.at == nil {
					row.Unavailable = origin.reason
				} else if stage.Host == nil {
					row.Unavailable = stage.Unavailable
				} else {
					difference, err := BoundSignedHostDifference(*origin.at, *stage.Host)
					if err != nil {
						return nil, err
					}
					row.Difference = &difference
					row.Inside = origin.at.Location == "inside" && stage.Host.Location == "inside"
				}
				block.Timings = append(block.Timings, row)
			}
		}
		slices.SortFunc(block.Stages, func(a, b ReferenceBlockStage) int {
			if a.Sequence < b.Sequence {
				return -1
			}
			if a.Sequence > b.Sequence {
				return 1
			}
			if a.Name < b.Name {
				return -1
			}
			if a.Name > b.Name {
				return 1
			}
			return 0
		})
		result = append(result, *block)
	}
	return result, nil
}
