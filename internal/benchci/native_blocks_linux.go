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
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// NativeBlockStage preserves the native event name and both boundaries.
// In particular, server send calls do not certify a network write or receipt.
type NativeBlockStage struct {
	Observation experiment.NativeObservation `json:"observation"`
	Start       NativeDiffusionBoundary      `json:"start"`
	End         NativeDiffusionBoundary      `json:"end"`
}

// NativeBlockLifecycle groups one full hash in one exporter lifetime. Selection,
// committed application publication, rollback, and outgoing calls stay separate.
// Every outgoing peer call gets its own timing, including calls before adoption.
type NativeBlockLifecycle struct {
	VerifiedHeader         *experiment.RecordedBodyHeader `json:"verified_header"`
	HeaderUnavailable      string                         `json:"header_unavailable"`
	Source                 string                         `json:"source"`
	Hash                   string                         `json:"hash"`
	Stages                 []NativeBlockStage             `json:"stages"`
	FetchSequences         []uint64                       `json:"fetch_sequences"`
	FirstDecode            *NativeDiffusionBoundary       `json:"first_decode"`
	FirstDecodeUnavailable string                         `json:"first_decode_unavailable"`
	SignedSequences        []uint64                       `json:"signed_sequences"`
	SigningUnavailable     string                         `json:"signing_unavailable"`
	Timings                []NativeDiffusionDelta         `json:"timings"`
}

// NativeAppliedBatch uses the post-commit publication generation and explicit
// batch indices. Commit spans cover the whole database transaction per member;
// summing those spans would multiply one transaction by its block count.
type NativeAppliedBatch struct {
	Publication *NativeLedgerView  `json:"publication"`
	Source      string             `json:"source"`
	Generation  uint64             `json:"generation,string"`
	Members     []NativeBlockStage `json:"members"`
}

// NativeBlockAnalysis retains native lifecycle stages and authoritative applied
// batches without treating candidate selection as a committed application.
type NativeBlockAnalysis struct {
	Blocks         []NativeBlockLifecycle `json:"blocks"`
	AppliedBatches []NativeAppliedBatch   `json:"applied_batches"`
}

func nativeBlockStageName(name string) bool {
	switch name {
	case "block.header.send_call",
		"block.body.send_call",
		"block.selected",
		"block.applied",
		"block.commit",
		"block.rolled_back",
		"block.forge.signed",
		"block.forge.self_adopted",
		"block.forge.publish":
		return true
	default:
		return false
	}
}

// ReduceNativeBlocks joins full identities and actual monotonic boundaries.
// Repeated signing instances and unclocked successful receives prevent a
// fabricated first/signing time, while retaining all original observations.
func ReduceNativeBlocks(
	rows []experiment.NativeObservation,
	diffusion *NativeDiffusionAnalysis,
) (*NativeBlockAnalysis, error) {
	result := &NativeBlockAnalysis{}
	blocks := map[string]*NativeBlockLifecycle{}
	seen := map[string]bool{}
	get := func(source, hash string) *NativeBlockLifecycle {
		key := source + "/" + hash
		if blocks[key] == nil {
			blocks[key] = &NativeBlockLifecycle{Source: source, Hash: hash}
		}
		return blocks[key]
	}
	for _, o := range rows {
		if !nativeBlockStageName(o.Name) {
			continue
		}
		id := fmt.Sprintf("%s/%d", o.Source, o.Sequence)
		if o.Source == "" || o.Sequence == 0 || seen[id] {
			return nil, errors.New("missing or duplicate native block-stage identity")
		}
		seen[id] = true
		hash, err := forgeHash(o.Attributes, "block.hash")
		if err != nil {
			return nil, err
		}
		start, err := diffusionBoundary(o, "span.start")
		if err != nil {
			return nil, err
		}
		end, err := diffusionBoundary(o, "span.end")
		if err != nil {
			return nil, err
		}
		block := get(o.Source, hash)
		block.Stages = append(
			block.Stages,
			NativeBlockStage{Observation: o, Start: start, End: end},
		)
	}
	if diffusion != nil {
		for _, fetch := range diffusion.Fetches {
			if fetch.Point == nil {
				continue
			}
			block := get(fetch.Source, fetch.Point.Hash)
			block.FetchSequences = append(block.FetchSequences, fetch.BodySequence)
		}
	}
	keys := make([]string, 0, len(blocks))
	for key := range blocks {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		block := blocks[key]
		if block == nil {
			return nil, errors.New("native block is missing its lifecycle population")
		}
		slices.SortFunc(block.Stages, func(a, b NativeBlockStage) int {
			if a.Observation.Sequence < b.Observation.Sequence {
				return -1
			}
			if a.Observation.Sequence > b.Observation.Sequence {
				return 1
			}
			return 0
		})
		slices.Sort(block.FetchSequences)
		var signed *NativeDiffusionBoundary
		unknownDecode := false
		if diffusion != nil {
			for _, fetch := range diffusion.Fetches {
				if fetch.Source != block.Source || fetch.Point == nil ||
					fetch.Point.Hash != block.Hash ||
					fetch.Decoded == nil {
					continue
				}
				end := fetch.Decoded
				if end.OffsetNS == nil {
					unknownDecode = true
					continue
				}
				first := block.FirstDecode
				if first != nil &&
					!end.Observation.Clock.OriginUTC.Equal(*first.Observation.Clock.OriginUTC) {
					return nil, errors.New("one block source uses inconsistent clock origins")
				}
				if first == nil || *end.OffsetNS < *first.OffsetNS {
					copy := *end
					block.FirstDecode = &copy
				}
			}
		}
		if unknownDecode {
			block.FirstDecode = nil
			block.FirstDecodeUnavailable = "a successful decode has no native completion clock"
		} else if block.FirstDecode == nil {
			block.FirstDecodeUnavailable = "no successfully decoded receive was observed"
		}
		for _, stage := range block.Stages {
			if stage.Observation.Name != "block.forge.signed" {
				continue
			}
			block.SignedSequences = append(block.SignedSequences, stage.Observation.Sequence)
			var known bool
			if err := nativeValue(stage.Observation.Attributes, "forge.signing_time_known", &known); err != nil {
				return nil, err
			}
			if known {
				copy := stage.Start
				signed = &copy
			}
		}
		if len(block.SignedSequences) != 1 {
			signed = nil
			block.SigningUnavailable = "signed instance is missing or ambiguous"
		} else if signed == nil {
			block.SigningUnavailable = "builder did not observe signing completion"
		}
		for _, stage := range block.Stages {
			if stage.Observation.Name == "block.commit" ||
				stage.Observation.Name == "block.forge.signed" {
				continue
			}
			for _, spec := range []struct {
				name string
				from *NativeDiffusionBoundary
			}{
				{"first_decode_to_" + stage.Observation.Name, block.FirstDecode},
				{"signed_to_" + stage.Observation.Name, signed},
			} {
				end := stage.Start
				delta, err := diffusionDelta(spec.name, spec.from, &end)
				if err != nil {
					return nil, err
				}
				block.Timings = append(block.Timings, delta)
			}
		}
		result.Blocks = append(result.Blocks, *block)
	}
	batches, err := reduceNativeAppliedBatches(result.Blocks)
	if err != nil {
		return nil, err
	}
	result.AppliedBatches = batches
	return result, nil
}

func reduceNativeAppliedBatches(blocks []NativeBlockLifecycle) ([]NativeAppliedBatch, error) {
	type batch struct {
		result  NativeAppliedBatch
		size    uint64
		members map[uint64]NativeBlockStage
	}
	groups := map[string]*batch{}
	for _, block := range blocks {
		for _, stage := range block.Stages {
			o := stage.Observation
			if o.Name != "block.applied" {
				continue
			}
			generation, err := nativeUnsignedValue(o.Attributes, "ledger.snapshot_generation")
			if err != nil {
				return nil, err
			}
			size, err := nativeCountValue(o.Attributes, "batch.size")
			if err != nil || size == 0 {
				return nil, errors.New("applied batch has invalid size")
			}
			index, err := nativeCountValue(o.Attributes, "batch.index")
			if err != nil || index >= size {
				return nil, errors.New("applied batch index exceeds declared population")
			}
			key := fmt.Sprintf("%s/%d", o.Source, generation)
			group := groups[key]
			if group == nil {
				group = &batch{
					result:  NativeAppliedBatch{Source: o.Source, Generation: generation},
					size:    size,
					members: map[uint64]NativeBlockStage{},
				}
				groups[key] = group
			}
			if size != group.size {
				return nil, errors.New("applied publication changes its batch size")
			}
			if _, ok := group.members[index]; ok {
				return nil, errors.New("duplicate applied batch member")
			}
			group.members[index] = stage
		}
	}
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	var result []NativeAppliedBatch
	for _, key := range keys {
		group := groups[key]
		if group == nil {
			return nil, errors.New("native applied batch is missing its declared population")
		}
		if uint64(len(group.members)) != group.size {
			return nil, errors.New("applied publication is missing declared batch members")
		}
		for i := uint64(0); i < group.size; i++ {
			stage := group.members[i]
			if i > 0 &&
				(!stage.Observation.StartUTC.Equal(group.result.Members[0].Observation.StartUTC) || !stage.Observation.EndUTC.Equal(group.result.Members[0].Observation.EndUTC)) {
				return nil, errors.New("one applied batch has different publication boundaries")
			}
			group.result.Members = append(group.result.Members, stage)
		}
		result = append(result, group.result)
	}
	return result, nil
}

// VerifyNativeBlockContext binds applied batches to the recorded immutable
// publication and checks native block positions against independently decoded
// corpus headers. An absent body stays unavailable, never inferred by slot.
func VerifyNativeBlockContext(
	analysis *NativeBlockAnalysis,
	graph FetchBodyGraph,
	views []NativeLedgerView,
) error {
	if analysis == nil {
		return errors.New("missing native block analysis")
	}
	for i := range analysis.Blocks {
		block := &analysis.Blocks[i]
		header, ok := graph.headers[block.Hash]
		if !ok {
			block.HeaderUnavailable = "full-hash body was not captured in the verified corpus"
			continue
		}
		for _, stage := range block.Stages {
			attrs := stage.Observation.Attributes
			for _, key := range []string{"block.slot", "point.slot", "block.number"} {
				if _, ok := attrs[key]; !ok {
					continue
				}
				value, err := nativeUnsignedValue(attrs, key)
				if err != nil {
					return err
				}
				want := header.Slot
				if key == "block.number" {
					want = header.Number
				}
				if value != want {
					return errors.New(
						"native block position contradicts its verified full-hash body",
					)
				}
			}
			if _, ok := attrs["block.parent"]; ok {
				var parent string
				if err := nativeValue(attrs, "block.parent", &parent); err != nil {
					return err
				}
				if parent != hex.EncodeToString(header.Parent) &&
					(header.Number != 0 || parent != "" || hex.EncodeToString(header.Parent) != strings.Repeat("0", 64)) {
					return errors.New("native block parent contradicts its verified full-hash body")
				}
			}
		}
		copy := header
		block.VerifiedHeader = &copy
		block.HeaderUnavailable = ""
	}
	for i := range analysis.AppliedBatches {
		batch := &analysis.AppliedBatches[i]
		var matches []NativeLedgerView
		for _, view := range views {
			if view.Observation.Source == batch.Source &&
				view.SnapshotGeneration == batch.Generation {
				matches = append(matches, view)
			}
		}
		if len(matches) != 1 {
			return errors.New("applied batch lacks a unique immutable publication generation")
		}
		view := matches[0]
		if len(batch.Members) == 0 {
			return errors.New("empty applied batch")
		}
		last := batch.Members[len(batch.Members)-1].Observation
		hash, err := forgeHash(last.Attributes, "block.hash")
		if err != nil {
			return err
		}
		slot, err := nativeUnsignedValue(last.Attributes, "block.slot")
		if err != nil {
			return err
		}
		if hash != view.NewTip.Hash || slot != view.NewTip.Slot ||
			!last.StartUTC.Equal(view.Observation.StartUTC) ||
			!last.EndUTC.Equal(view.Observation.EndUTC) {
			return errors.New(
				"applied batch differs from its immutable published point or boundary",
			)
		}
		batch.Publication = &view
	}
	return nil
}
