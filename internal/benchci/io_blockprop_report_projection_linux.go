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
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// ioBlockPropReportSpecs pins the complete BlockProp CDF interface from
// cardano-node-workbench revision a50e4069858cdd53c5dee0d56e3c443943c0390d.
// Dingo records exact populations for block size, per-host forge statistics
// and competing forged blocks.
var ioBlockPropReportSpecs = []IOReportProjectionSpec{
	{"/bpPropagation/cdf0.50", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf0.80", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf0.90", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf0.92", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf0.94", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf0.96", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf0.98", "BlockProp propagation population", "seconds", false},
	{"/bpPropagation/cdf1.00", "BlockProp propagation population", "seconds", false},
	{"/cdfBlockSize", "BlockProp whole-block size estimate", "bytes", true},
	{"/cdfBlocksChainedRatio", "BlockProp chained-block population", "ratio", true},
	{"/cdfBlocksFilteredRatio", "BlockProp filtered-block population", "ratio", true},
	{"/cdfBlocksPerHost", "BlockProp per-host block population", "blocks", true},
	{"/cdfForgerAdoption", "BlockProp forger adoption population", "seconds", false},
	{"/cdfForgerAnnounce", "BlockProp forger announcement population", "seconds", false},
	{
		"/cdfForgerAnnounceCum",
		"BlockProp cumulative forger announcement population",
		"seconds",
		false,
	},
	{"/cdfForgerBlkCtx", "BlockProp forger block-context population", "seconds", false},
	{"/cdfForgerForge", "BlockProp forge population", "seconds", false},
	{"/cdfForgerLead", "BlockProp leadership population", "seconds", false},
	{"/cdfForgerLgrState", "BlockProp forger ledger-state population", "seconds", false},
	{"/cdfForgerLgrView", "BlockProp forger ledger-view population", "seconds", false},
	{"/cdfForgerMemSnap", "BlockProp forger mempool-snapshot population", "seconds", false},
	{"/cdfForgerSend", "BlockProp forger send population", "seconds", false},
	{"/cdfForgerStart", "BlockProp forger start population", "seconds", false},
	{"/cdfForgerTicked", "BlockProp forger ticked-ledger population", "seconds", false},
	{"/cdfHeightBattle", "BlockProp height-battle population", "blocks", true},
	{"/cdfPeerAdoption", "BlockProp peer adoption population", "seconds", false},
	{"/cdfPeerAnnounce", "BlockProp peer announcement population", "seconds", false},
	{"/cdfPeerFetch", "BlockProp peer fetch population", "seconds", false},
	{"/cdfPeerFetchFirst", "BlockProp first-fetch population", "seconds", false},
	{"/cdfPeerNoticeFirst", "BlockProp first-notice population", "seconds", false},
	{"/cdfPeerRequest", "BlockProp peer request population", "seconds", false},
	{"/cdfPeerSend", "BlockProp peer send population", "seconds", false},
	{"/cdfSlotBattle", "BlockProp slot-battle population", "blocks", true},
}

// IOBlockPropReportManifest returns the pinned locli BlockProp CDF path
// contract. The returned slice is independent of the package manifest.
func IOBlockPropReportManifest() []IOReportProjectionSpec {
	return slices.Clone(ioBlockPropReportSpecs)
}

func validateIOBlockPropReference(reference IOAnalysisReport) error {
	if len(reference.Metrics) != len(ioBlockPropReportSpecs) {
		return fmt.Errorf(
			"reference IO BlockProp report has %d CDF metrics; want %d",
			len(reference.Metrics),
			len(ioBlockPropReportSpecs),
		)
	}
	seen := make(map[string]bool, len(reference.Metrics))
	for _, metric := range reference.Metrics {
		if metric.Path == "" || seen[metric.Path] {
			return errors.New(
				"reference IO BlockProp report has an empty or duplicate metric path",
			)
		}
		seen[metric.Path] = true
	}
	for _, spec := range ioBlockPropReportSpecs {
		if !seen[spec.Path] {
			return fmt.Errorf(
				"reference IO BlockProp report is missing required metric %s",
				spec.Path,
			)
		}
	}
	return nil
}

func ioBlockPropUnavailable(path string) string {
	if path == "/cdfBlockSize" {
		return "complete canonical-chain, forge-size and whole-block filter evidence is unavailable"
	}
	if path == "/cdfPeerAdoption" ||
		path == "/cdfPeerAnnounce" ||
		path == "/cdfPeerFetch" ||
		path == "/cdfPeerFetchFirst" ||
		path == "/cdfPeerNoticeFirst" ||
		path == "/cdfPeerRequest" ||
		path == "/cdfPeerSend" ||
		strings.HasPrefix(path, "/bpPropagation/") {
		return "recorded propagation evidence is censored and cannot reproduce the stock BlockProp population"
	}
	return "required stock BlockProp population is not recorded"
}

func ioBlockPropReferenceMetric(
	reference IOAnalysisReport,
	path string,
) IOReportMetric {
	for _, metric := range reference.Metrics {
		if metric.Path == path {
			return metric
		}
	}
	return IOReportMetric{}
}

func ioBlockPropCanonicalPath(
	recording *ResourceRecording,
) ([]ReferencePoint, string) {
	if recording == nil {
		return nil, "resource recording is unavailable"
	}
	var path []ReferencePoint
	names := make(map[string]bool)
	eligible := 0
	for _, node := range recording.Nodes {
		if !node.Eligible {
			continue
		}
		eligible++
		if node.Name == "" || names[node.Name] {
			return nil, "eligible node identities are empty or duplicated"
		}
		names[node.Name] = true
		if node.SelectedChainUnavailable != "" || node.SelectedChain == nil {
			return nil, "an eligible node lacks complete selected-chain evidence"
		}
		candidate := node.SelectedChain.FinalCanonical
		if len(candidate) < 2 {
			return nil, "an eligible node selected-chain path is too short for locli rewind"
		}
		seen := make(map[string]bool, len(candidate))
		for i, point := range candidate {
			if point.Genesis || !referenceHash(point.Hash) || seen[point.Hash] ||
				(i > 0 && candidate[i-1].Slot > point.Slot) {
				return nil, "an eligible node selected-chain path is incomplete or invalid"
			}
			seen[point.Hash] = true
		}
		if path == nil {
			path = slices.Clone(candidate)
		} else if !slices.Equal(path, candidate) {
			return nil, "eligible nodes have divergent final selected-chain paths"
		}
	}
	if eligible == 0 {
		return nil, "resource recording has no eligible nodes"
	}
	if len(path) < 2 {
		return nil, "eligible selected-chain path is unavailable for locli rewind"
	}
	// locli rebuildChain rewinds the selected tip by one block before deriving
	// its main-chain block population.
	return path[:len(path)-1], ""
}

func ioBlockPropNativeSize(candidate NativeForgeCandidate) (uint64, error) {
	if candidate.Observation.Name != "block.forge.signed" {
		return 0, errors.New("native forge size lacks its signed-candidate boundary")
	}
	header, headerErr := nativeUnsignedValue(
		candidate.Observation.Attributes,
		"block.header_size",
	)
	body, bodyErr := nativeUnsignedValue(
		candidate.Observation.Attributes,
		"block.body_size",
	)
	if headerErr != nil || bodyErr != nil {
		if len(candidate.Observation.Attributes["block.size"]) != 0 {
			return 0, errors.New("custom-builder-only forge size evidence")
		}
		return 0, errors.New("native forge size evidence is incomplete")
	}
	if header > math.MaxUint64-8 || body > math.MaxUint64-8-header {
		return 0, errors.New("native whole-block size overflows uint64")
	}
	size := 8 + header + body
	if size > math.MaxInt64 {
		return 0, errors.New("native whole-block size exceeds locli Int range")
	}
	return size, nil
}

func ioBlockPropReferenceSize(
	point ReferencePoint,
	attempt ReferenceForgeAttempt,
) (uint64, error) {
	if attempt.Slot != point.Slot || attempt.Candidate == nil ||
		attempt.Candidate.Hash != point.Hash || !attempt.Complete ||
		attempt.Outcome != "self_adopted" || attempt.Unavailable != "" {
		return 0, errors.New("reference forge identity conflicts with canonical point")
	}
	adopted := attempt.Candidate.Adopted
	forged := attempt.Candidate.Observation
	if forged.Namespace != "Forge.Loop.ForgedBlock" ||
		forged.Source != attempt.Source ||
		forged.Generation != attempt.Generation || forged.Thread != attempt.Thread {
		return 0, errors.New("reference forge candidate identity is incomplete")
	}
	if adopted == nil || adopted.Namespace != "Forge.Loop.AdoptedBlock" ||
		adopted.Source != attempt.Source ||
		adopted.Generation != attempt.Generation || adopted.Thread != attempt.Thread {
		return 0, errors.New("reference forge candidate lacks AdoptedBlock evidence")
	}
	var hash string
	if err := json.Unmarshal(adopted.Fields["blockHash"], &hash); err != nil ||
		hash != point.Hash {
		return 0, errors.New("reference AdoptedBlock names a conflicting block")
	}
	var size uint64
	if err := json.Unmarshal(adopted.Fields["blockSize"], &size); err != nil {
		return 0, errors.New("reference AdoptedBlock lacks an exact blockSize")
	}
	if size > math.MaxInt64 {
		return 0, errors.New(
			"reference AdoptedBlock blockSize exceeds locli Int range",
		)
	}
	return size, nil
}

func ioBlockPropForgeSize(
	point ReferencePoint,
	nodes []NodeResources,
) (uint64, string) {
	var sizes []uint64
	for _, node := range nodes {
		if !node.Eligible {
			continue
		}
		if node.Forge != nil {
			for _, attempt := range node.Forge.Attempts {
				for _, candidate := range attempt.Candidates {
					if candidate.Hash != point.Hash {
						continue
					}
					if candidate.Slot != point.Slot {
						return 0, "native forge identity conflicts with canonical point"
					}
					size, err := ioBlockPropNativeSize(candidate)
					if err != nil {
						return 0, err.Error()
					}
					sizes = append(sizes, size)
				}
			}
		}
		if node.ReferenceForge != nil {
			for _, attempt := range node.ReferenceForge.Attempts {
				if attempt.Candidate == nil || attempt.Candidate.Hash != point.Hash {
					continue
				}
				size, err := ioBlockPropReferenceSize(point, attempt)
				if err != nil {
					return 0, err.Error()
				}
				sizes = append(sizes, size)
			}
		}
	}
	if len(sizes) == 0 {
		return 0, "canonical block lacks forge-size evidence"
	}
	if len(sizes) != 1 {
		for _, size := range sizes[1:] {
			if size != sizes[0] {
				return 0, "canonical block has conflicting forge-size evidence"
			}
		}
		return 0, "canonical block has duplicate forge-size evidence"
	}
	return sizes[0], ""
}

func ioBlockPropFilterDecisions(
	analysis *IOChainFilterAnalysis,
) (map[string]IOBlockFilterDecision, string) {
	if analysis == nil || analysis.Unavailable != "" ||
		analysis.SourceRevision != experiment.IOProfileSourceRevision {
		return nil, "complete pinned chain-filter evidence is unavailable"
	}
	for _, filter := range analysis.Filters {
		if (filter.Kind == IOFilterBlockSizeGEq ||
			filter.Kind == IOFilterBlockSizeLEq) &&
			filter.Value > math.MaxInt64 {
			return nil, "block-size filter threshold exceeds locli Int range"
		}
	}
	result := make(map[string]IOBlockFilterDecision)
	partitions := [][]IOBlockFilterDecision{
		analysis.Blocks.Accepted,
		analysis.Blocks.Excluded,
	}
	for partition, decisions := range partitions {
		for _, decision := range decisions {
			if decision.Row.ID == "" || len(decision.Decisions) != len(analysis.Filters) {
				return nil, "chain-filter block decision is incomplete"
			}
			if _, exists := result[decision.Row.ID]; exists {
				return nil, "chain-filter block decision is duplicated"
			}
			recordedAccepted := true
			for i, predicate := range decision.Decisions {
				if predicate.Filter != analysis.Filters[i] {
					return nil, "chain-filter block predicates do not match the declared filters"
				}
				recordedAccepted = recordedAccepted && predicate.Accepted
			}
			if decision.Accepted != recordedAccepted || decision.Accepted != (partition == 0) {
				return nil, "chain-filter block partition conflicts with its predicate decisions"
			}
			result[decision.Row.ID] = decision
		}
	}
	return result, ""
}

func ioBlockPropAcceptedSizes(
	recording *ResourceRecording,
) ([]*big.Rat, string) {
	path, unavailable := ioBlockPropCanonicalPath(recording)
	if unavailable != "" {
		return nil, unavailable
	}
	decisions, unavailable := ioBlockPropFilterDecisions(recording.IOChainFilters)
	if unavailable != "" {
		return nil, unavailable
	}
	values := make([]*big.Rat, 0, len(path))
	for _, point := range path {
		size, unavailable := ioBlockPropForgeSize(point, recording.Nodes)
		if unavailable != "" {
			return nil, unavailable
		}
		decision, exists := decisions[point.Hash]
		if !exists || decision.Row.Slot != point.Slot {
			return nil, "canonical block lacks an exact chain-filter decision"
		}
		accepted := true
		row := decision.Row
		row.BodySize = size
		for i, filter := range recording.IOChainFilters.Filters {
			switch filter.Kind {
			case IOFilterByteFullnessGEq, IOFilterByteFullnessLEq,
				IOFilterBlockSizeGEq, IOFilterBlockSizeLEq:
				wholeDecision, err := ioBlockDecision(row, filter)
				if err != nil {
					return nil, "whole-block filter could not be evaluated exactly"
				}
				accepted = accepted && wholeDecision.Accepted
			case IOFilterSlotGEq, IOFilterSlotLEq, IOFilterEpochGEq,
				IOFilterEpochLEq, IOFilterEpochSafeIntGEq,
				IOFilterEpochSafeIntLEq, IOFilterEpochSlotGEq,
				IOFilterEpochSlotLEq, IOFilterSlotHasLeaders,
				IOFilterUnitaryChain, IOFilterMinimumAdoptions,
				IOFilterNonNegatives:
				accepted = accepted && decision.Decisions[i].Accepted
			default:
				return nil, "chain-filter evidence contains an unknown predicate"
			}
		}
		if accepted {
			values = append(values, new(big.Rat).SetUint64(size))
		}
	}
	if len(values) == 0 {
		return nil, "canonical whole-block filters accept no blocks"
	}
	return values, ""
}

type ioBlockPropForgeIdentity struct {
	Slot   uint64
	Height uint64
}

func ioBlockPropAddForgeIdentity(
	identities map[string]ioBlockPropForgeIdentity,
	hash string,
	identity ioBlockPropForgeIdentity,
) string {
	if !referenceHash(hash) {
		return "forged candidate has an invalid block hash"
	}
	if existing, ok := identities[hash]; ok {
		if existing != identity {
			return "forged candidate hash has conflicting slot or height metadata"
		}
		return ""
	}
	identities[hash] = identity
	return ""
}

func ioBlockPropForgeIdentities(
	nodes []NodeResources,
) (map[string]ioBlockPropForgeIdentity, string) {
	identities := make(map[string]ioBlockPropForgeIdentity)
	for _, node := range nodes {
		nativeCandidates := 0
		if node.Forge != nil {
			for _, attempt := range node.Forge.Attempts {
				nativeCandidates += len(attempt.Candidates)
			}
		}
		referenceCandidates := 0
		if node.ReferenceForge != nil {
			for _, attempt := range node.ReferenceForge.Attempts {
				if attempt.Candidate != nil {
					referenceCandidates++
				}
			}
		}
		candidateCount := nativeCandidates + referenceCandidates
		if node.Role != "producer" {
			if candidateCount != 0 {
				return nil, "a non-producer node records forged candidates"
			}
			continue
		}
		if !node.Eligible {
			if candidateCount != 0 {
				return nil, "an ineligible producer records forged candidates"
			}
			continue
		}
		switch node.Implementation {
		case "dingo":
			if node.Forge == nil || node.ReferenceForge != nil {
				return nil, "an eligible producer lacks its native forge graph"
			}
			for _, attempt := range node.Forge.Attempts {
				for _, candidate := range attempt.Candidates {
					if candidate.Observation.Name != "block.forge.signed" {
						return nil, "native forged candidate lacks its signed boundary"
					}
					unavailable := ioBlockPropAddForgeIdentity(
						identities,
						candidate.Hash,
						ioBlockPropForgeIdentity{
							Slot:   candidate.Slot,
							Height: candidate.BlockNumber,
						},
					)
					if unavailable != "" {
						return nil, unavailable
					}
				}
			}
		case "reference":
			if node.ReferenceForge == nil || node.Forge != nil {
				return nil, "an eligible producer lacks its reference forge graph"
			}
			for _, attempt := range node.ReferenceForge.Attempts {
				candidate := attempt.Candidate
				if candidate == nil {
					continue
				}
				observation := candidate.Observation
				if observation.Namespace != "Forge.Loop.ForgedBlock" ||
					observation.Source != attempt.Source ||
					observation.Generation != attempt.Generation ||
					observation.Thread != attempt.Thread {
					return nil, "reference forged candidate identity is incomplete"
				}
				unavailable := ioBlockPropAddForgeIdentity(
					identities,
					candidate.Hash,
					ioBlockPropForgeIdentity{
						Slot:   attempt.Slot,
						Height: candidate.Number,
					},
				)
				if unavailable != "" {
					return nil, unavailable
				}
			}
		default:
			return nil, "an eligible producer has an unknown implementation"
		}
	}
	return identities, ""
}

func ioBlockPropSlotDecisions(
	analysis *IOChainFilterAnalysis,
) (map[uint64]bool, string) {
	if analysis == nil || analysis.Unavailable != "" ||
		analysis.SourceRevision != experiment.IOProfileSourceRevision {
		return nil, "complete pinned slot-filter evidence is unavailable"
	}
	slotFilters := make([]IOChainFilter, 0, len(analysis.Filters))
	for _, filter := range analysis.Filters {
		switch filter.Kind {
		case IOFilterSlotGEq, IOFilterSlotLEq, IOFilterEpochGEq,
			IOFilterEpochLEq, IOFilterEpochSafeIntGEq,
			IOFilterEpochSafeIntLEq, IOFilterEpochSlotGEq,
			IOFilterEpochSlotLEq, IOFilterSlotHasLeaders:
			slotFilters = append(slotFilters, filter)
		case IOFilterUnitaryChain, IOFilterByteFullnessGEq,
			IOFilterByteFullnessLEq, IOFilterBlockSizeGEq,
			IOFilterBlockSizeLEq, IOFilterMinimumAdoptions,
			IOFilterNonNegatives:
		default:
			return nil, "chain-filter evidence contains an unknown predicate"
		}
	}
	result := make(map[uint64]bool)
	partitions := [][]IOSlotFilterDecision{
		analysis.Slots.Accepted,
		analysis.Slots.Excluded,
	}
	for partition, decisions := range partitions {
		for _, decision := range decisions {
			if decision.Row.ID != strconv.FormatUint(decision.Row.Slot, 10) ||
				len(decision.Decisions) != len(slotFilters) {
				return nil, "chain-filter slot decision is incomplete"
			}
			if _, exists := result[decision.Row.Slot]; exists {
				return nil, "chain-filter slot decision is duplicated"
			}
			accepted := true
			for i, predicate := range decision.Decisions {
				if predicate.Filter != slotFilters[i] {
					return nil, "chain-filter slot predicates do not match the declared filters"
				}
				if predicate != ioSlotDecision(
					decision.Row,
					slotFilters[i],
					false,
				) {
					return nil, "chain-filter slot predicate result conflicts with its row"
				}
				accepted = accepted && predicate.Accepted
			}
			if decision.Accepted != accepted ||
				decision.Accepted != (partition == 0) {
				return nil, "chain-filter slot partition conflicts with its predicate decisions"
			}
			result[decision.Row.Slot] = decision.Accepted
		}
	}
	return result, ""
}

func ioBlockPropBattleValues(
	recording *ResourceRecording,
) ([]*big.Rat, []*big.Rat, string) {
	path, unavailable := ioBlockPropCanonicalPath(recording)
	if unavailable != "" {
		return nil, nil, unavailable
	}
	identities, unavailable := ioBlockPropForgeIdentities(recording.Nodes)
	if unavailable != "" {
		return nil, nil, unavailable
	}
	decisions, unavailable := ioBlockPropSlotDecisions(recording.IOChainFilters)
	if unavailable != "" {
		return nil, nil, unavailable
	}
	bySlot := make(map[uint64]map[string]struct{})
	byHeight := make(map[uint64]map[string]struct{})
	for hash, identity := range identities {
		if bySlot[identity.Slot] == nil {
			bySlot[identity.Slot] = make(map[string]struct{})
		}
		bySlot[identity.Slot][hash] = struct{}{}
		if byHeight[identity.Height] == nil {
			byHeight[identity.Height] = make(map[string]struct{})
		}
		byHeight[identity.Height][hash] = struct{}{}
	}
	slotValues := make([]*big.Rat, 0, len(path))
	heightValues := make([]*big.Rat, 0, len(path))
	for _, point := range path {
		identity, exists := identities[point.Hash]
		if !exists || identity.Slot != point.Slot {
			return nil, nil, "canonical block lacks an exact forged identity"
		}
		accepted, exists := decisions[point.Slot]
		if !exists {
			return nil, nil, "canonical block lacks an exact slot-filter decision"
		}
		if !accepted {
			continue
		}
		var slotCount uint64
		for hash := range bySlot[identity.Slot] {
			if hash != point.Hash {
				slotCount++
			}
		}
		var heightCount uint64
		for hash := range byHeight[identity.Height] {
			if hash != point.Hash && identities[hash].Slot != identity.Slot {
				heightCount++
			}
		}
		if slotCount > math.MaxInt64 || heightCount > math.MaxInt64 {
			return nil, nil, "battle count exceeds locli Int range"
		}
		slotValues = append(slotValues, new(big.Rat).SetUint64(slotCount))
		heightValues = append(heightValues, new(big.Rat).SetUint64(heightCount))
	}
	if len(slotValues) == 0 {
		return nil, nil, "canonical slot filters accept no blocks"
	}
	return slotValues, heightValues, ""
}

type ioBlockPropHostForge struct {
	ioBlockPropForgeIdentity
	Source     string
	Generation uint64
	Sequence   uint64
}

type ioBlockPropHostForges struct {
	Hashes map[string]ioBlockPropForgeIdentity
}

func ioBlockPropNativeForgeCollision(
	node NodeResources,
	hash string,
	forge ioBlockPropHostForge,
) (bool, string) {
	var notices []NativeHeaderNotice
	var fetches []NativeFetchLifecycle
	if node.NativeDiffusion != nil {
		notices = node.NativeDiffusion.Notices
		fetches = node.NativeDiffusion.Fetches
	}
	for _, notice := range notices {
		if notice.Hash == "" {
			continue
		}
		if !referenceHash(notice.Hash) || notice.Observation.Source == "" ||
			notice.Observation.Sequence == 0 {
			return false, "native header notice identity is incomplete"
		}
		if notice.Hash != hash {
			continue
		}
		if notice.Observation.Source != forge.Source {
			return false, "native header and forge source order is incomparable"
		}
		switch {
		case notice.Observation.Sequence < forge.Sequence:
			return true, ""
		case notice.Observation.Sequence == forge.Sequence:
			return false, "native header and forge source order is duplicated"
		}
	}
	for _, fetch := range fetches {
		if fetch.Point == nil {
			return false, "native fetch lacks its full block identity"
		}
		if !referenceHash(fetch.Point.Hash) {
			return false, "native fetch has an invalid block identity"
		}
		if fetch.Point.Hash == hash {
			return true, ""
		}
	}
	for _, request := range node.NativeTransport.Requests {
		if request.End.Hash == hash {
			return true, ""
		}
	}
	return false, ""
}

func ioBlockPropReferenceForgeCollision(
	node NodeResources,
	hash string,
	forge ioBlockPropHostForge,
) (bool, string) {
	for _, notice := range node.ReferenceHeaderNotices {
		o := notice.Observation
		if !referenceHash(notice.Point.Hash) || o.Source == "" ||
			o.Generation == 0 || o.Sequence == 0 {
			return false, "reference header notice identity is incomplete"
		}
		if notice.Point.Hash != hash {
			continue
		}
		if o.Source != forge.Source || o.Generation != forge.Generation {
			return false, "reference header and forge source order is incomparable"
		}
		switch {
		case o.Sequence < forge.Sequence:
			return true, ""
		case o.Sequence == forge.Sequence:
			return false, "reference header and forge source order is duplicated"
		}
	}
	for _, request := range node.ReferenceFetchRequests {
		if !referenceHash(request.Head) {
			return false, "reference fetch request lacks its full block identity"
		}
		if request.Head == hash {
			return true, ""
		}
	}
	for _, fetch := range node.ReferenceFetchTimings {
		if !referenceHash(fetch.Hash) {
			return false, "reference fetch lacks its full block identity"
		}
		if fetch.Hash == hash {
			return true, ""
		}
	}
	return false, ""
}

func ioBlockPropHostForgeSets(
	nodes []NodeResources,
) ([]ioBlockPropHostForges, map[string]ioBlockPropForgeIdentity, string) {
	var hosts []ioBlockPropHostForges
	global := make(map[string]ioBlockPropForgeIdentity)
	for _, node := range nodes {
		var occurrences []struct {
			hash  string
			forge ioBlockPropHostForge
		}
		if node.Forge != nil {
			for _, attempt := range node.Forge.Attempts {
				for _, candidate := range attempt.Candidates {
					if candidate.Observation.Name != "block.forge.signed" ||
						candidate.Observation.Source == "" ||
						candidate.Observation.Sequence == 0 {
						return nil, nil, "native forged candidate identity is incomplete"
					}
					occurrences = append(occurrences, struct {
						hash  string
						forge ioBlockPropHostForge
					}{
						hash: candidate.Hash,
						forge: ioBlockPropHostForge{
							ioBlockPropForgeIdentity: ioBlockPropForgeIdentity{
								Slot:   candidate.Slot,
								Height: candidate.BlockNumber,
							},
							Source:   candidate.Observation.Source,
							Sequence: candidate.Observation.Sequence,
						},
					})
				}
			}
		}
		if node.ReferenceForge != nil {
			for _, attempt := range node.ReferenceForge.Attempts {
				candidate := attempt.Candidate
				if candidate == nil {
					continue
				}
				o := candidate.Observation
				if o.Namespace != "Forge.Loop.ForgedBlock" ||
					o.Source == "" || o.Source != attempt.Source ||
					o.Generation == 0 || o.Generation != attempt.Generation ||
					o.Thread == "" || o.Thread != attempt.Thread || o.Sequence == 0 {
					return nil, nil, "reference forged candidate identity is incomplete"
				}
				occurrences = append(occurrences, struct {
					hash  string
					forge ioBlockPropHostForge
				}{
					hash: candidate.Hash,
					forge: ioBlockPropHostForge{
						ioBlockPropForgeIdentity: ioBlockPropForgeIdentity{
							Slot:   attempt.Slot,
							Height: candidate.Number,
						},
						Source:     o.Source,
						Generation: o.Generation,
						Sequence:   o.Sequence,
					},
				})
			}
		}
		if node.Role != "producer" {
			if len(occurrences) != 0 {
				return nil, nil, "a non-producer node records forged candidates"
			}
			if !node.Eligible {
				continue
			}
			if node.Role != "relay" {
				return nil, nil, "an eligible node has an unknown role"
			}
			if node.Implementation != "dingo" &&
				node.Implementation != "reference" {
				return nil, nil, "an eligible relay has an unknown implementation"
			}
			hosts = append(hosts, ioBlockPropHostForges{
				Hashes: make(map[string]ioBlockPropForgeIdentity),
			})
			continue
		}
		if !node.Eligible {
			if len(occurrences) != 0 {
				return nil, nil, "an ineligible producer records forged candidates"
			}
			continue
		}
		switch node.Implementation {
		case "dingo":
			if node.Forge == nil || node.ReferenceForge != nil {
				return nil, nil, "an eligible producer lacks its native forge graph"
			}
			if node.NativeDiffusion == nil {
				return nil, nil, "an eligible producer lacks its native diffusion graph"
			}
			if node.NativeTransport == nil {
				return nil, nil, "an eligible producer lacks its native transport graph"
			}
			for _, request := range node.NativeTransport.Requests {
				if !referenceHash(request.End.Hash) {
					return nil, nil, "native request lacks its full end block identity"
				}
			}
		case "reference":
			if node.ReferenceForge == nil || node.Forge != nil {
				return nil, nil, "an eligible producer lacks its reference forge graph"
			}
		default:
			return nil, nil, "an eligible producer has an unknown implementation"
		}
		counts := make(map[string]uint64)
		byHash := make(map[string]ioBlockPropHostForge)
		for _, occurrence := range occurrences {
			if !referenceHash(occurrence.hash) {
				return nil, nil, "forged candidate has an invalid block hash"
			}
			if prior, ok := byHash[occurrence.hash]; ok &&
				prior.ioBlockPropForgeIdentity != occurrence.forge.ioBlockPropForgeIdentity {
				return nil, nil, "forged candidate hash has conflicting slot or height metadata"
			}
			byHash[occurrence.hash] = occurrence.forge
			counts[occurrence.hash]++
		}
		hashes := make(map[string]ioBlockPropForgeIdentity)
		for hash, forge := range byHash {
			// locli replaces a repeated per-host forge with BPEDuplicateForge,
			// so the hash contributes no valid forge for that host.
			if counts[hash] != 1 {
				continue
			}
			var collision bool
			var unavailable string
			if node.Implementation == "dingo" {
				collision, unavailable = ioBlockPropNativeForgeCollision(
					node,
					hash,
					forge,
				)
			} else {
				collision, unavailable = ioBlockPropReferenceForgeCollision(node, hash, forge)
			}
			if unavailable != "" {
				return nil, nil, unavailable
			}
			if collision {
				continue
			}
			hashes[hash] = forge.ioBlockPropForgeIdentity
			if prior, ok := global[hash]; ok &&
				prior != forge.ioBlockPropForgeIdentity {
				return nil, nil, "forged candidate hash has conflicting slot or height metadata"
			}
			global[hash] = forge.ioBlockPropForgeIdentity
		}
		if uint64(len(hashes)) > math.MaxInt64 {
			return nil, nil, "per-host block count exceeds locli Int range"
		}
		hosts = append(hosts, ioBlockPropHostForges{Hashes: hashes})
	}
	return hosts, global, ""
}

func ioBlockPropCanonicalPartitions(
	recording *ResourceRecording,
) ([]ReferencePoint, map[string]struct{}, map[string]struct{}, string) {
	path, unavailable := ioBlockPropCanonicalPath(recording)
	if unavailable != "" {
		return nil, nil, nil, unavailable
	}
	decisions, unavailable := ioBlockPropFilterDecisions(
		recording.IOChainFilters,
	)
	if unavailable != "" {
		return nil, nil, nil, unavailable
	}
	accepted := make(map[string]struct{})
	rejected := make(map[string]struct{})
	for _, point := range path {
		decision, exists := decisions[point.Hash]
		if !exists || decision.Row.Slot != point.Slot {
			return nil, nil, nil, "canonical block lacks an exact chain-filter decision"
		}
		keep := true
		row := decision.Row
		var size *uint64
		for i, filter := range recording.IOChainFilters.Filters {
			switch filter.Kind {
			case IOFilterByteFullnessGEq, IOFilterByteFullnessLEq,
				IOFilterBlockSizeGEq, IOFilterBlockSizeLEq:
				if size == nil {
					value, reason := ioBlockPropForgeSize(
						point,
						recording.Nodes,
					)
					if reason != "" {
						return nil, nil, nil, reason
					}
					size = &value
					row.BodySize = value
				}
				wholeDecision, err := ioBlockDecision(row, filter)
				if err != nil {
					return nil, nil, nil, "whole-block filter could not be evaluated exactly"
				}
				keep = keep && wholeDecision.Accepted
			case IOFilterSlotGEq, IOFilterSlotLEq, IOFilterEpochGEq,
				IOFilterEpochLEq, IOFilterEpochSafeIntGEq,
				IOFilterEpochSafeIntLEq, IOFilterEpochSlotGEq,
				IOFilterEpochSlotLEq, IOFilterSlotHasLeaders,
				IOFilterUnitaryChain, IOFilterMinimumAdoptions,
				IOFilterNonNegatives:
				keep = keep && decision.Decisions[i].Accepted
			default:
				return nil, nil, nil, "chain-filter evidence contains an unknown predicate"
			}
		}
		if keep {
			accepted[point.Hash] = struct{}{}
		} else {
			rejected[point.Hash] = struct{}{}
		}
	}
	return path, accepted, rejected, ""
}

func ioBlockPropRatio(numerator, denominator uint64) *big.Rat {
	return new(big.Rat).SetFloat64(
		float64(numerator) / float64(denominator),
	)
}

func ioBlockPropHostStatisticValues(
	recording *ResourceRecording,
) ([]*big.Rat, []*big.Rat, []*big.Rat, string) {
	path, accepted, rejected, unavailable := ioBlockPropCanonicalPartitions(
		recording,
	)
	if unavailable != "" {
		return nil, nil, nil, unavailable
	}
	hosts, identities, unavailable := ioBlockPropHostForgeSets(recording.Nodes)
	if unavailable != "" {
		return nil, nil, nil, unavailable
	}
	for _, point := range path {
		identity, exists := identities[point.Hash]
		if !exists || identity.Slot != point.Slot {
			return nil, nil, nil, "canonical block lacks an exact valid forged identity"
		}
	}
	perHost := make([]*big.Rat, 0, len(hosts))
	filteredRatios := make([]*big.Rat, 0, len(hosts))
	chainedRatios := make([]*big.Rat, 0, len(hosts))
	for _, host := range hosts {
		total := uint64(len(host.Hashes))
		var filtered, rejectedCount uint64
		for hash := range host.Hashes {
			if _, ok := accepted[hash]; ok {
				filtered++
			}
			if _, ok := rejected[hash]; ok {
				rejectedCount++
			}
		}
		chained := filtered + rejectedCount
		perHost = append(perHost, new(big.Rat).SetUint64(total))
		if chained != 0 {
			filteredRatios = append(
				filteredRatios,
				ioBlockPropRatio(filtered, chained),
			)
		}
		if total != 0 {
			chainedRatios = append(
				chainedRatios,
				ioBlockPropRatio(chained, total),
			)
		}
	}
	return perHost, filteredRatios, chainedRatios, ""
}

func ioBlockPropProjectedCDF(
	reference IOAnalysisReport,
	path string,
	values []*big.Rat,
) (IOReportCDF, error) {
	return ioBlockPropProjectedCDFKind(
		reference,
		path,
		values,
		ioReportProjectionWord,
	)
}

func ioBlockPropProjectedCDFKind(
	reference IOAnalysisReport,
	path string,
	values []*big.Rat,
	kind ioReportProjectionKind,
) (IOReportCDF, error) {
	referenceMetric := ioBlockPropReferenceMetric(reference, path)
	centiles, err := ioProjectionSampleCentiles(referenceMetric.CDF)
	if err != nil {
		return IOReportCDF{}, err
	}
	scalar, err := ioProjectionCDF(values, kind, centiles)
	if err != nil {
		return IOReportCDF{}, err
	}
	return ioProjectionCombineCDFs(
		[]IOReportCDF{scalar},
		kind,
		referenceMetric.CDF,
	)
}

// ProjectIOBlockPropAnalysisReport projects block sizes, per-host forge
// statistics and forged-block battle counts only from complete, exact
// populations. Other BlockProp populations remain unavailable and are not
// relabeled.
func ProjectIOBlockPropAnalysisReport(
	reference IOAnalysisReport,
	recording *ResourceRecording,
) (IOProjectedAnalysisReport, error) {
	result := IOProjectedAnalysisReport{
		SourceRevision: experiment.IOProfileSourceRevision,
		Report: IOAnalysisReport{
			SourceRevision: experiment.IOProfileSourceRevision,
			Kind:           IOReportKindBlockPropagation,
		},
	}
	if reference.SourceRevision != experiment.IOProfileSourceRevision {
		return result, errors.New(
			"reference IO report has an unsupported source revision",
		)
	}
	if reference.Kind != IOReportKindBlockPropagation {
		return result, errors.New(
			"reference IO report is not a BlockProp report",
		)
	}
	if err := validateIOBlockPropReference(reference); err != nil {
		return result, err
	}
	available := make(map[string]IOReportCDF)
	unavailable := make(map[string]string)
	values, blockSizeUnavailable := ioBlockPropAcceptedSizes(recording)
	if blockSizeUnavailable == "" {
		cdf, err := ioBlockPropProjectedCDF(reference, "/cdfBlockSize", values)
		if err != nil {
			return result, err
		}
		available["/cdfBlockSize"] = cdf
	} else {
		unavailable["/cdfBlockSize"] = blockSizeUnavailable
	}
	slotValues, heightValues, battleUnavailable := ioBlockPropBattleValues(recording)
	if battleUnavailable == "" {
		for path, values := range map[string][]*big.Rat{
			"/cdfHeightBattle": heightValues,
			"/cdfSlotBattle":   slotValues,
		} {
			cdf, err := ioBlockPropProjectedCDF(reference, path, values)
			if err != nil {
				return result, err
			}
			available[path] = cdf
		}
	} else {
		unavailable["/cdfHeightBattle"] = battleUnavailable
		unavailable["/cdfSlotBattle"] = battleUnavailable
	}
	perHost, filteredRatios, chainedRatios, hostUnavailable := ioBlockPropHostStatisticValues(
		recording,
	)
	if hostUnavailable == "" {
		for _, projection := range []struct {
			path   string
			values []*big.Rat
			kind   ioReportProjectionKind
		}{
			{"/cdfBlocksPerHost", perHost, ioReportProjectionWord},
			{"/cdfBlocksFilteredRatio", filteredRatios, ioReportProjectionDouble},
			{"/cdfBlocksChainedRatio", chainedRatios, ioReportProjectionDouble},
		} {
			cdf, err := ioBlockPropProjectedCDFKind(
				reference,
				projection.path,
				projection.values,
				projection.kind,
			)
			if err != nil {
				return result, err
			}
			available[projection.path] = cdf
		}
	} else {
		unavailable["/cdfBlocksPerHost"] = hostUnavailable
		unavailable["/cdfBlocksFilteredRatio"] = hostUnavailable
		unavailable["/cdfBlocksChainedRatio"] = hostUnavailable
	}
	for _, spec := range ioBlockPropReportSpecs {
		field := IOReportProjectionField{
			Path:   spec.Path,
			Source: spec.Source,
			Unit:   spec.Unit,
		}
		if cdf, ok := available[spec.Path]; ok {
			field.Available = true
			result.Report.Metrics = append(result.Report.Metrics, IOReportMetric{
				Path: spec.Path,
				CDF:  cdf,
			})
		} else if reason := unavailable[spec.Path]; reason != "" {
			field.Unavailable = reason
		} else {
			field.Unavailable = ioBlockPropUnavailable(spec.Path)
		}
		result.Fields = append(result.Fields, field)
	}
	return result, nil
}
