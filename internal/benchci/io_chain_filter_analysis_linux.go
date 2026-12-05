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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// IOBlockObserverPopulation retains the timing-observer denominator for one
// block separately from the block-filter decision.
type IOBlockObserverPopulation struct {
	Block      string               `json:"block"`
	Population IOObserverPopulation `json:"population"`
}

// IOChainFilterAnalysis binds the byte-exact declared filter input to the
// recorded slot, block and observer populations and their filtered cluster
// distributions produced from one trial.
type IOChainFilterAnalysis struct {
	SourceRevision                             string                           `json:"source_revision"`
	Profile                                    string                           `json:"profile"`
	Applicability                              string                           `json:"applicability"`
	Unavailable                                string                           `json:"unavailable,omitempty"`
	FilterInput                                experiment.IOProfileInput        `json:"filter_input"`
	GenesisInput                               experiment.IOProfileInput        `json:"genesis_input"`
	ProtocolParametersInput                    experiment.IOProfileInput        `json:"protocol_parameters_input"`
	Filters                                    []IOChainFilter                  `json:"filters"`
	Slots                                      IOSlotFilterResult               `json:"slots"`
	Blocks                                     IOBlockFilterResult              `json:"blocks"`
	Observers                                  []IOBlockObserverPopulation      `json:"observers"`
	FilteredClusterFirstReceptionDistributions []FirstReceptionDistribution     `json:"filtered_cluster_first_reception_distributions"`
	FilteredClusterPublicationDistributions    []ClusterPublicationDistribution `json:"filtered_cluster_publication_distributions"`
}

type ioProfileGeometry struct {
	EpochLength            uint64
	SecurityParam          uint64
	ActiveSlotsCoefficient float64
	MaxBlockBodySize       uint64
}

type ioTaggedFilter struct {
	Tag      string          `json:"tag"`
	Contents json.RawMessage `json:"contents"`
}

func readIOProfileArtifact(
	name string,
	input experiment.IOProfileInput,
) ([]byte, error) {
	if input.Disposition != "artifact" || input.Path == "" ||
		input.SHA256 == "" || input.Reason != "" {
		return nil, fmt.Errorf(
			"IO profile %s input is not a complete artifact",
			name,
		)
	}
	raw, err := os.ReadFile(input.Path)
	if err != nil {
		return nil, fmt.Errorf("IO profile %s input: %w", name, err)
	}
	digest, err := experiment.FileSHA256(input.Path)
	if err != nil {
		return nil, fmt.Errorf("IO profile %s input: %w", name, err)
	}
	if digest != input.SHA256 {
		return nil, fmt.Errorf("IO profile %s input digest mismatch", name)
	}
	return raw, nil
}

func decodeIOChainFilters(raw []byte) ([]IOChainFilter, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var encoded []json.RawMessage
	if err := decoder.Decode(&encoded); err != nil {
		return nil, fmt.Errorf("decode IO chain filters: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New(
				"decode IO chain filters: trailing JSON value",
			)
		}
		return nil, fmt.Errorf("decode IO chain filters: %w", err)
	}
	filters := make([]IOChainFilter, 0, len(encoded))
	for index, item := range encoded {
		filter, err := decodeIOChainFilter(item)
		if err != nil {
			return nil, fmt.Errorf("decode IO chain filter %d: %w", index, err)
		}
		filters = append(filters, filter)
	}
	return filters, nil
}

// ValidateIOChainFilterObserverCapacity rejects adoption thresholds that the
// measured process population cannot satisfy. The forging process is not an
// observer of its own block.
func ValidateIOChainFilterObserverCapacity(
	input experiment.IOProfileInput,
	eligibleProcesses int,
) error {
	if eligibleProcesses <= 0 {
		return errors.New(
			"IO chain filters require an eligible measured process",
		)
	}
	if input.Disposition == "not-applicable" {
		if input.Reason == "" || input.Path != "" || input.SHA256 != "" {
			return errors.New(
				"IO profile filter non-applicability lacks an explicit reason",
			)
		}
		return nil
	}
	raw, err := readIOProfileArtifact("filters", input)
	if err != nil {
		return err
	}
	filters, err := decodeIOChainFilters(raw)
	if err != nil {
		return err
	}
	capacity := uint64(eligibleProcesses - 1)
	for _, filter := range filters {
		if filter.Kind == IOFilterMinimumAdoptions && filter.Value > capacity {
			return fmt.Errorf(
				"IO minimum-adoptions threshold %d exceeds %d possible non-forging observers",
				filter.Value,
				capacity,
			)
		}
	}
	return nil
}

func decodeIOChainFilter(raw json.RawMessage) (IOChainFilter, error) {
	outer, err := decodeIOTaggedFilter(raw)
	if err != nil {
		return IOChainFilter{}, err
	}
	inner, err := decodeIOTaggedFilter(outer.Contents)
	if err != nil {
		return IOChainFilter{}, err
	}
	var filter IOChainFilter
	switch outer.Tag {
	case "CSlot":
		switch inner.Tag {
		case "SlotGEq":
			filter.Kind = IOFilterSlotGEq
		case "SlotLEq":
			filter.Kind = IOFilterSlotLEq
		case "EpochGEq":
			filter.Kind = IOFilterEpochGEq
		case "EpochLEq":
			filter.Kind = IOFilterEpochLEq
		case "EpochSafeIntGEq":
			filter.Kind = IOFilterEpochSafeIntGEq
		case "EpochSafeIntLEq":
			filter.Kind = IOFilterEpochSafeIntLEq
		case "EpSlotGEq":
			filter.Kind = IOFilterEpochSlotGEq
		case "EpSlotLEq":
			filter.Kind = IOFilterEpochSlotLEq
		case "SlotHasLeaders":
			filter.Kind = IOFilterSlotHasLeaders
			return filter, requireIOTrueContents(inner)
		default:
			return filter, fmt.Errorf("unknown CSlot constructor %q", inner.Tag)
		}
		filter.Value, err = decodeIOUint64(inner.Contents)
	case "CBlock":
		switch inner.Tag {
		case "BUnitaryChainDelta":
			filter.Kind = IOFilterUnitaryChain
			return filter, requireIOTrueContents(inner)
		case "BFullnessGEq":
			filter.Kind = IOFilterByteFullnessGEq
			filter.Fraction, err = decodeIOFloat64(inner.Contents)
		case "BFullnessLEq":
			filter.Kind = IOFilterByteFullnessLEq
			filter.Fraction, err = decodeIOFloat64(inner.Contents)
		case "BSizeGEq":
			filter.Kind = IOFilterBlockSizeGEq
			filter.Value, err = decodeIOUint64(inner.Contents)
		case "BSizeLEq":
			filter.Kind = IOFilterBlockSizeLEq
			filter.Value, err = decodeIOUint64(inner.Contents)
		case "BMinimumAdoptions":
			filter.Kind = IOFilterMinimumAdoptions
			filter.Value, err = decodeIOUint64(inner.Contents)
		case "BNonNegatives":
			filter.Kind = IOFilterNonNegatives
			return filter, requireIOTrueContents(inner)
		default:
			return filter, fmt.Errorf(
				"unknown CBlock constructor %q",
				inner.Tag,
			)
		}
	default:
		return filter, fmt.Errorf(
			"unknown chain-filter constructor %q",
			outer.Tag,
		)
	}
	return filter, err
}

func decodeIOTaggedFilter(raw json.RawMessage) (ioTaggedFilter, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return ioTaggedFilter{}, err
	}
	if len(fields) != 2 || len(fields["tag"]) == 0 ||
		len(fields["contents"]) == 0 {
		return ioTaggedFilter{}, errors.New(
			"chain-filter value must contain only tag and contents",
		)
	}
	var tagged ioTaggedFilter
	if err := json.Unmarshal(raw, &tagged); err != nil {
		return ioTaggedFilter{}, err
	}
	if tagged.Tag == "" {
		return ioTaggedFilter{}, errors.New("chain-filter tag is empty")
	}
	return tagged, nil
}

func requireIOTrueContents(tagged ioTaggedFilter) error {
	var value bool
	if err := json.Unmarshal(tagged.Contents, &value); err != nil || !value {
		return fmt.Errorf("%s contents must be true", tagged.Tag)
	}
	return nil
}

func decodeIOUint64(raw json.RawMessage) (uint64, error) {
	var number json.Number
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&number); err != nil {
		return 0, err
	}
	value, err := strconv.ParseUint(string(number), 10, 64)
	if err != nil {
		return 0, errors.New(
			"chain-filter threshold is not an unsigned integer",
		)
	}
	return value, nil
}

func decodeIOFloat64(raw json.RawMessage) (float64, error) {
	var number json.Number
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&number); err != nil {
		return 0, err
	}
	value, err := strconv.ParseFloat(string(number), 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, errors.New("chain-filter fraction is not finite")
	}
	return value, nil
}

func readIOProfileGeometry(
	profile experiment.IOProfileResolution,
) (ioProfileGeometry, error) {
	input := profile.Inputs["genesis"]
	raw, err := readIOProfileArtifact("genesis", input)
	if err != nil {
		return ioProfileGeometry{}, err
	}
	var genesis struct {
		EpochLength      *uint64  `json:"epochLength"`
		SecurityParam    *uint64  `json:"securityParam"`
		ActiveSlotsCoeff *float64 `json:"activeSlotsCoeff"`
		ProtocolParams   *struct {
			MaxBlockBodySize *uint64 `json:"maxBlockBodySize"`
		} `json:"protocolParams"`
	}
	if err := json.Unmarshal(raw, &genesis); err != nil {
		return ioProfileGeometry{}, err
	}
	if genesis.EpochLength == nil || *genesis.EpochLength == 0 ||
		genesis.SecurityParam == nil || *genesis.SecurityParam == 0 ||
		genesis.ActiveSlotsCoeff == nil ||
		*genesis.ActiveSlotsCoeff <= 0 || *genesis.ActiveSlotsCoeff > 1 ||
		math.IsNaN(*genesis.ActiveSlotsCoeff) ||
		math.IsInf(*genesis.ActiveSlotsCoeff, 0) ||
		genesis.ProtocolParams == nil ||
		genesis.ProtocolParams.MaxBlockBodySize == nil ||
		*genesis.ProtocolParams.MaxBlockBodySize == 0 {
		return ioProfileGeometry{}, errors.New(
			"IO profile genesis lacks pinned epoch, security, active-slot or byte-limit geometry",
		)
	}
	if _, err := readIOProfileArtifact(
		"protocol-parameters",
		profile.Inputs["protocol-parameters"],
	); err != nil {
		return ioProfileGeometry{}, err
	}
	return ioProfileGeometry{
		EpochLength:            *genesis.EpochLength,
		SecurityParam:          *genesis.SecurityParam,
		ActiveSlotsCoefficient: *genesis.ActiveSlotsCoeff,
		MaxBlockBodySize:       *genesis.ProtocolParams.MaxBlockBodySize,
	}, nil
}

func reduceIOChainFilterAnalysis(
	declaredProfile *experiment.IOProfileResolution,
	resolvedProfile *experiment.IOProfileResolution,
	recording *ResourceRecording,
) (*IOChainFilterAnalysis, error) {
	if declaredProfile == nil {
		return nil, nil
	}
	if resolvedProfile == nil {
		return nil, errors.New("IO profile lacks resolved input paths")
	}
	filterInput, present := declaredProfile.Inputs["filters"]
	if !present {
		return nil, errors.New("IO profile lacks its declared filter input")
	}
	result := &IOChainFilterAnalysis{
		SourceRevision:          declaredProfile.SourceRevision,
		Profile:                 declaredProfile.Name,
		Applicability:           filterInput.Disposition,
		FilterInput:             filterInput,
		GenesisInput:            declaredProfile.Inputs["genesis"],
		ProtocolParametersInput: declaredProfile.Inputs["protocol-parameters"],
	}
	if filterInput.Disposition == "not-applicable" {
		if filterInput.Reason == "" || filterInput.Path != "" ||
			filterInput.SHA256 != "" {
			return nil, errors.New(
				"IO profile filter non-applicability lacks an explicit reason",
			)
		}
		result.Unavailable = filterInput.Reason
		return result, nil
	}
	filterBytes, err := readIOProfileArtifact(
		"filters",
		resolvedProfile.Inputs["filters"],
	)
	if err != nil {
		return nil, err
	}
	result.Filters, err = decodeIOChainFilters(filterBytes)
	if err != nil {
		return nil, err
	}
	geometry, err := readIOProfileGeometry(*resolvedProfile)
	if err != nil {
		return nil, err
	}
	slotRows, err := ioRecordedSlotRows(recording.Nodes, geometry)
	if err != nil {
		return nil, err
	}
	slotFilters := slices.DeleteFunc(
		slices.Clone(result.Filters),
		func(filter IOChainFilter) bool {
			return !ioSlotFilterKind(filter.Kind)
		},
	)
	result.Slots, err = ApplyIOSlotFilters(slotRows, slotFilters)
	if err != nil {
		return nil, err
	}
	blockRows, err := ioRecordedBlockRows(recording, geometry)
	if err != nil {
		return nil, err
	}
	result.Blocks, err = ApplyIOBlockFilters(blockRows, result.Filters)
	if err != nil {
		return nil, err
	}
	for _, decision := range append(
		slices.Clone(result.Blocks.Accepted),
		result.Blocks.Excluded...,
	) {
		result.Observers = append(
			result.Observers,
			IOBlockObserverPopulation{
				Block:      decision.Row.ID,
				Population: ClassifyIOBlockObservers(decision.Row.Observers),
			},
		)
	}
	slices.SortFunc(result.Observers, func(a, b IOBlockObserverPopulation) int {
		return strings.Compare(a.Block, b.Block)
	})
	return result, nil
}

func attachIOChainFilterAnalysis(
	recording *ResourceRecording,
	analysis *IOChainFilterAnalysis,
	generations map[string]uint64,
) error {
	if recording == nil {
		return errors.New("IO chain-filter distributions lack a recording")
	}
	if analysis == nil || analysis.Unavailable != "" {
		recording.IOChainFilters = analysis
		return nil
	}
	firstReceptions, publications, err := reduceIOFilteredDistributions(
		recording,
		analysis,
		generations,
	)
	if err != nil {
		return err
	}
	analysis.FilteredClusterFirstReceptionDistributions = firstReceptions
	analysis.FilteredClusterPublicationDistributions = publications
	recording.IOChainFilters = analysis
	return nil
}

func reduceIOFilteredDistributions(
	recording *ResourceRecording,
	analysis *IOChainFilterAnalysis,
	generations map[string]uint64,
) ([]FirstReceptionDistribution, []ClusterPublicationDistribution, error) {
	acceptedBlocks := make([]string, 0, len(analysis.Blocks.Accepted))
	blockAcceptance := map[string]bool{}
	addBlock := func(decision IOBlockFilterDecision, accepted bool) error {
		hash := decision.Row.ID
		_, duplicate := blockAcceptance[hash]
		if hash == "" || duplicate {
			return errors.New(
				"IO filtered distributions have a missing or duplicate block",
			)
		}
		if decision.Accepted != accepted {
			return fmt.Errorf(
				"IO filtered block %s contradicts its partition",
				hash,
			)
		}
		blockAcceptance[hash] = accepted
		if accepted {
			acceptedBlocks = append(acceptedBlocks, hash)
		}
		return nil
	}
	for _, decision := range analysis.Blocks.Accepted {
		if err := addBlock(decision, true); err != nil {
			return nil, nil, err
		}
	}
	for _, decision := range analysis.Blocks.Excluded {
		if err := addBlock(decision, false); err != nil {
			return nil, nil, err
		}
	}
	if len(acceptedBlocks) == 0 {
		return nil, nil, ErrIOEmptyBlockPopulation
	}
	slices.Sort(acceptedBlocks)

	observerPopulations := map[string]IOObserverPopulation{}
	for _, block := range analysis.Observers {
		_, known := blockAcceptance[block.Block]
		if block.Block == "" || !known {
			return nil, nil, errors.New(
				"IO observer population does not match a filtered block",
			)
		}
		if _, duplicate := observerPopulations[block.Block]; duplicate {
			return nil, nil, fmt.Errorf(
				"IO filtered block %s repeats its observer population",
				block.Block,
			)
		}
		seenObservers := map[string]bool{}
		validateObservers := func(
			decisions []IOObserverDecision,
			wantAccepted bool,
		) error {
			for _, decision := range decisions {
				id := decision.Observer.ID
				if id == "" || seenObservers[id] {
					return fmt.Errorf(
						"IO filtered block %s has a missing or duplicate observer",
						block.Block,
					)
				}
				if decision.Accepted != wantAccepted {
					return fmt.Errorf(
						"IO filtered block %s observer %s contradicts its partition",
						block.Block,
						id,
					)
				}
				seenObservers[id] = true
			}
			return nil
		}
		if err := validateObservers(block.Population.Accepted, true); err != nil {
			return nil, nil, err
		}
		if err := validateObservers(block.Population.Excluded, false); err != nil {
			return nil, nil, err
		}
		observerPopulations[block.Block] = block.Population
	}
	for hash := range blockAcceptance {
		if _, ok := observerPopulations[hash]; !ok {
			return nil, nil, fmt.Errorf(
				"IO filtered block %s lacks its observer population",
				hash,
			)
		}
	}

	nodes := map[string]*NodeResources{}
	for index := range recording.Nodes {
		node := &recording.Nodes[index]
		if node.Name == "" || nodes[node.Name] != nil {
			return nil, nil, errors.New(
				"IO filtered distributions have a missing or duplicate node",
			)
		}
		nodes[node.Name] = node
	}
	var filteredReceptions []ClusterFirstReception
	for _, hash := range acceptedBlocks {
		population := observerPopulations[hash]
		if len(population.Accepted) == 0 {
			continue
		}
		blockNodes := make([]NodeResources, 0, len(population.Accepted))
		blockGenerations := make(map[string]uint64, len(population.Accepted))
		for _, decision := range population.Accepted {
			id := decision.Observer.ID
			node := nodes[id]
			if node == nil || !node.Eligible {
				return nil, nil, fmt.Errorf(
					"IO filtered block %s observer %s lacks an eligible node",
					hash,
					id,
				)
			}
			generation := generations[id]
			if generation == 0 {
				return nil, nil, fmt.Errorf(
					"IO filtered block %s observer %s lacks its generation",
					hash,
					id,
				)
			}
			rows := make([]FirstReception, 0, 2)
			seenKinds := map[string]bool{}
			for _, row := range node.FirstReceptions {
				if row.Hash != hash || row.Kind != "first_peer_notice" &&
					row.Kind != "first_decoded_fetch" {
					continue
				}
				if row.Node != id || row.Generation != generation ||
					!row.ExpectedPeerReception {
					return nil, nil, fmt.Errorf(
						"IO filtered block %s observer %s has inconsistent reception identity",
						hash,
						id,
					)
				}
				if seenKinds[row.Kind] {
					return nil, nil, fmt.Errorf(
						"IO filtered block %s observer %s repeats %s",
						hash,
						id,
						row.Kind,
					)
				}
				seenKinds[row.Kind] = true
				rows = append(rows, row)
			}
			for _, kind := range []string{
				"first_peer_notice",
				"first_decoded_fetch",
			} {
				if !seenKinds[kind] {
					return nil, nil, fmt.Errorf(
						"IO filtered block %s observer %s lacks %s",
						hash,
						id,
						kind,
					)
				}
			}
			blockNodes = append(blockNodes, NodeResources{
				Name:            id,
				Eligible:        true,
				FirstReceptions: rows,
			})
			blockGenerations[id] = generation
		}
		rows, err := ReduceClusterFirstReceptions(
			blockNodes,
			blockGenerations,
		)
		if err != nil {
			return nil, nil, err
		}
		if len(rows) != 2 {
			return nil, nil, fmt.Errorf(
				"IO filtered block %s did not produce both reception kinds",
				hash,
			)
		}
		filteredReceptions = append(filteredReceptions, rows...)
	}
	firstDistributions, err := ReduceClusterFirstReceptionDistributions(
		filteredReceptions,
	)
	if err != nil {
		return nil, nil, err
	}

	publicationsByHash := map[string]ClusterPublicationPropagation{}
	for _, publication := range recording.ClusterPublications {
		if !blockAcceptance[publication.Hash] {
			continue
		}
		if _, duplicate := publicationsByHash[publication.Hash]; duplicate {
			return nil, nil, fmt.Errorf(
				"IO filtered block %s repeats its cluster publication",
				publication.Hash,
			)
		}
		publicationsByHash[publication.Hash] = publication
	}
	filteredPublications := make(
		[]ClusterPublicationPropagation,
		0,
		len(acceptedBlocks),
	)
	for _, hash := range acceptedBlocks {
		publication, ok := publicationsByHash[hash]
		if !ok {
			return nil, nil, fmt.Errorf(
				"IO filtered block %s lacks its cluster publication",
				hash,
			)
		}
		filteredPublications = append(filteredPublications, publication)
	}
	publicationDistributions, err := ReduceClusterPublicationDistributions(
		filteredPublications,
	)
	if err != nil {
		return nil, nil, err
	}
	return firstDistributions, publicationDistributions, nil
}

func ioSlotFilterKind(kind IOChainFilterKind) bool {
	switch kind {
	case IOFilterSlotGEq, IOFilterSlotLEq, IOFilterEpochGEq,
		IOFilterEpochLEq, IOFilterEpochSafeIntGEq,
		IOFilterEpochSafeIntLEq, IOFilterEpochSlotGEq,
		IOFilterEpochSlotLEq, IOFilterSlotHasLeaders:
		return true
	case IOFilterUnitaryChain, IOFilterByteFullnessGEq,
		IOFilterByteFullnessLEq, IOFilterBlockSizeGEq,
		IOFilterBlockSizeLEq, IOFilterMinimumAdoptions,
		IOFilterNonNegatives:
		return false
	default:
		return false
	}
}

func ioRecordedSlotRows(
	nodes []NodeResources,
	geometry ioProfileGeometry,
) ([]IOSlotFilterRow, error) {
	leaders := map[uint64]bool{}
	for _, node := range nodes {
		if !node.Eligible {
			continue
		}
		if node.Forge != nil {
			for _, attempt := range node.Forge.Attempts {
				if attempt.Slot != nil {
					leaders[*attempt.Slot] = leaders[*attempt.Slot] ||
						attempt.Leader
				}
			}
		}
		if node.ReferenceForge != nil {
			for _, attempt := range node.ReferenceForge.Attempts {
				leader := attempt.Candidate != nil
				for _, observation := range attempt.Observations {
					leader = leader ||
						observation.Namespace == "Forge.Loop.NodeIsLeader"
				}
				leaders[attempt.Slot] = leaders[attempt.Slot] || leader
			}
		}
	}
	slots := make([]uint64, 0, len(leaders))
	for slot := range leaders {
		slots = append(slots, slot)
	}
	slices.Sort(slots)
	rows := make([]IOSlotFilterRow, 0, len(slots))
	for _, slot := range slots {
		row, err := ioRecordedSlotRow(
			strconv.FormatUint(slot, 10),
			nodes,
			slot,
			geometry,
			leaders[slot],
		)
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func ioRecordedSlotRow(
	id string,
	nodes []NodeResources,
	slot uint64,
	geometry ioProfileGeometry,
	hasLeaders bool,
) (IOSlotFilterRow, error) {
	var found *IOSlotFilterRow
	for _, node := range nodes {
		if !node.Eligible {
			continue
		}
		for _, clock := range node.SlotClocks {
			if len(clock.Schedule.Eras) == 0 ||
				clock.Schedule.Eras[0].EpochLength != geometry.EpochLength {
				continue
			}
			row, err := NewIOSlotFilterRow(
				id,
				clock.Schedule,
				slot,
				geometry.SecurityParam,
				geometry.ActiveSlotsCoefficient,
				hasLeaders,
			)
			if err != nil {
				if errors.Is(err, errSlotClockCoverage) {
					continue
				}
				return IOSlotFilterRow{}, err
			}
			if found != nil && *found != row {
				return IOSlotFilterRow{}, errors.New(
					"IO profile nodes disagree on slot-filter coordinates",
				)
			}
			copy := row
			found = &copy
		}
	}
	if found == nil {
		return IOSlotFilterRow{}, fmt.Errorf(
			"IO slot %d lacks recorded clock coverage matching declared genesis geometry",
			slot,
		)
	}
	return *found, nil
}

func ioRecordedBlockRows(
	recording *ResourceRecording,
	geometry ioProfileGeometry,
) ([]IOBlockFilterRow, error) {
	eligible := make([]string, 0, len(recording.Nodes))
	for _, node := range recording.Nodes {
		if node.Eligible {
			eligible = append(eligible, node.Name)
		}
	}
	slices.Sort(eligible)
	rows := make([]IOBlockFilterRow, 0, len(recording.ClusterPublications))
	for _, publication := range recording.ClusterPublications {
		if publication.Header == nil {
			continue
		}
		forger, forgeDelta, forgeDeltaKnown, err := ioRecordedBlockForger(
			recording.Nodes,
			publication.Hash,
		)
		if err != nil {
			return nil, err
		}
		if forger == "" {
			continue
		}
		slot, err := ioRecordedSlotRow(
			publication.Hash,
			recording.Nodes,
			publication.Header.Slot,
			geometry,
			true,
		)
		if err != nil {
			return nil, err
		}
		row := IOBlockFilterRow{
			IOSlotFilterRow:      slot,
			BodySize:             publication.Header.BodySize,
			MaxBlockBodySize:     geometry.MaxBlockBodySize,
			ForgeChainDeltaKnown: forgeDeltaKnown,
			ForgeChainDelta:      forgeDelta,
		}
		for _, observer := range eligible {
			if observer == forger {
				continue
			}
			observation, err := ioRecordedObserver(
				recording.Nodes,
				observer,
				publication.Hash,
			)
			if err != nil {
				return nil, err
			}
			entry := IOBlockObserver{
				ID:                  observer,
				ObservationComplete: observation.Complete,
				Adopted:             observation.Adopted,
				ChainDeltaKnown:     observation.ChainDeltaKnown,
				ChainDelta:          observation.ChainDelta,
				CriticalErrors:      observation.CriticalErrors,
			}
			if !entry.ObservationComplete {
				entry.CriticalErrors = append(entry.CriticalErrors,
					"incomplete recorded notice/request/fetch observation",
				)
			} else if !entry.Adopted {
				entry.CriticalErrors = append(entry.CriticalErrors,
					"missing recorded observer adoption",
				)
			}
			row.Observers = append(row.Observers, entry)
		}
		rows = append(rows, row)
	}
	slices.SortFunc(rows, func(a, b IOBlockFilterRow) int {
		return strings.Compare(a.ID, b.ID)
	})
	return rows, nil
}

func ioRecordedBlockForger(
	nodes []NodeResources,
	hash string,
) (string, int64, bool, error) {
	forgers := []string{}
	forgerChainDelta := int64(0)
	forgerChainDeltaKnown := false
	for _, node := range nodes {
		forged := false
		chainDelta := int64(0)
		chainDeltaKnown := false
		setChainDelta := func(delta int64) error {
			if chainDeltaKnown && chainDelta != delta {
				return fmt.Errorf(
					"IO block %s has conflicting forger chain deltas",
					hash,
				)
			}
			chainDelta = delta
			chainDeltaKnown = true
			return nil
		}
		if node.Forge != nil {
			for _, attempt := range node.Forge.Attempts {
				for _, candidate := range attempt.Candidates {
					if candidate.Hash == hash {
						forged = true
						if candidate.SelfAdopted != nil {
							if err := setChainDelta(1); err != nil {
								return "", 0, false, err
							}
						}
					}
				}
			}
		}
		referenceCandidates := 0
		if node.ReferenceForge != nil {
			for _, attempt := range node.ReferenceForge.Attempts {
				if attempt.Candidate != nil &&
					attempt.Candidate.Hash == hash {
					forged = true
					referenceCandidates++
					if referenceCandidates > 1 {
						return "", 0, false, fmt.Errorf(
							"IO block %s repeats its reference forge candidate",
							hash,
						)
					}
					delta, known, err := ioReferenceForgerChainDelta(
						node,
						attempt,
					)
					if err != nil {
						return "", 0, false, err
					}
					if known {
						if err := setChainDelta(delta); err != nil {
							return "", 0, false, err
						}
					}
				}
			}
		}
		if node.NativeBlocks != nil {
			for _, block := range node.NativeBlocks.Blocks {
				forged = forged || block.Hash == hash &&
					len(block.SignedSequences) > 0
			}
		}
		for _, block := range node.ReferenceBlocks {
			forged = forged || block.Hash == hash &&
				len(block.ForgeSequences) > 0
		}
		if forged {
			forgers = append(forgers, node.Name)
			forgerChainDelta = chainDelta
			forgerChainDeltaKnown = chainDeltaKnown
		}
	}
	if len(forgers) > 1 {
		return "", 0, false, fmt.Errorf(
			"IO block %s has multiple recorded forgers",
			hash,
		)
	}
	if len(forgers) == 0 {
		return "", 0, false, nil
	}
	return forgers[0], forgerChainDelta, forgerChainDeltaKnown, nil
}

func ioReferenceForgerChainDelta(
	node NodeResources,
	attempt ReferenceForgeAttempt,
) (int64, bool, error) {
	candidate := attempt.Candidate
	if candidate == nil {
		return 0, false, nil
	}
	forge := candidate.Observation
	if attempt.Source == "" || attempt.Source != node.Name ||
		attempt.Generation == 0 || forge.Source != attempt.Source ||
		forge.Generation != attempt.Generation || forge.Sequence == 0 ||
		forge.Namespace != "Forge.Loop.ForgedBlock" {
		return 0, false, errors.New(
			"reference forge candidate lacks its source identity",
		)
	}
	// locli retains the first adoption after the forge observation. A later
	// self-adoption cannot replace an earlier chain-selection delta.
	firstSequence := uint64(0)
	firstDelta := int64(0)
	seen := map[uint64]bool{}
	add := func(observation ReferenceObservation, delta int64) error {
		if observation.Source != attempt.Source ||
			observation.Generation != attempt.Generation ||
			observation.Sequence == 0 {
			return errors.New(
				"reference adoption lacks its forge source identity",
			)
		}
		if observation.Sequence <= forge.Sequence {
			return errors.New(
				"reference adoption does not follow its forge observation",
			)
		}
		if seen[observation.Sequence] {
			return errors.New("reference adoption identity is repeated")
		}
		seen[observation.Sequence] = true
		if firstSequence == 0 || observation.Sequence < firstSequence {
			firstSequence = observation.Sequence
			firstDelta = delta
		}
		return nil
	}
	if candidate.Adopted != nil {
		if candidate.Adopted.Namespace != "Forge.Loop.AdoptedBlock" {
			return 0, false, errors.New(
				"reference self-adoption has an unexpected namespace",
			)
		}
		if err := add(*candidate.Adopted, 1); err != nil {
			return 0, false, err
		}
	}
	for _, publication := range node.ReferencePublications {
		if publication.Tip.Genesis || publication.Tip.Hash != candidate.Hash {
			continue
		}
		observation := publication.Observation
		if observation.Source == "" || observation.Generation == 0 ||
			observation.Sequence == 0 {
			return 0, false, errors.New(
				"reference publication lacks its source identity",
			)
		}
		if observation.Source != attempt.Source ||
			observation.Generation != attempt.Generation {
			continue
		}
		if observation.Sequence <= forge.Sequence {
			return 0, false, errors.New(
				"reference adoption does not follow its forge observation",
			)
		}
		if seen[observation.Sequence] {
			return 0, false, errors.New(
				"reference adoption identity is repeated",
			)
		}
		seen[observation.Sequence] = true
		if observation.Namespace ==
			"ChainDB.AddBlockEvent.SwitchedToAFork" {
			continue
		}
		if publication.Fork || observation.Namespace !=
			"ChainDB.AddBlockEvent.AddedToCurrentChain" {
			return 0, false, errors.New(
				"reference publication has an unexpected adoption namespace",
			)
		}
		delta := int64(1)
		if raw, present := observation.Fields["chainLengthDelta"]; present {
			var err error
			delta, err = decodeIOReferenceChainDelta(raw)
			if err != nil {
				return 0, false, err
			}
		}
		if firstSequence == 0 || observation.Sequence < firstSequence {
			firstSequence = observation.Sequence
			firstDelta = delta
		}
	}
	if firstSequence == 0 {
		return 0, false, nil
	}
	return firstDelta, true, nil
}

func decodeIOReferenceChainDelta(raw json.RawMessage) (int64, error) {
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return 1, nil
	}
	var delta int64
	if json.Unmarshal(raw, &delta) != nil {
		return 0, errors.New(
			"reference publication chainLengthDelta is not an integer",
		)
	}
	return delta, nil
}

type ioObserverEventKind uint8

const (
	ioObserverRequest ioObserverEventKind = iota + 1
	ioObserverFetch
	ioObserverAdoption
	// Sort notice after every other kind so two different phases with the same
	// sequence cannot make that phase appear to follow the notice.
	ioObserverNotice
)

type ioObserverEvent struct {
	source          string
	generation      uint64
	sequence        uint64
	kind            ioObserverEventKind
	chainDeltaKnown bool
	chainDelta      int64
}

type ioRecordedObserverResult struct {
	Complete        bool
	Adopted         bool
	ChainDeltaKnown bool
	ChainDelta      int64
	CriticalErrors  []string
}

func ioRecordedObserver(
	nodes []NodeResources,
	name string,
	hash string,
) (ioRecordedObserverResult, error) {
	for _, node := range nodes {
		if node.Name != name {
			continue
		}
		if node.Implementation == "reference" {
			return ioRecordedReferenceObserver(node, hash)
		}
		return ioRecordedNativeObserver(node, hash), nil
	}
	return ioRecordedObserverResult{}, nil
}

func ioRecordedReferenceObserver(
	node NodeResources,
	hash string,
) (ioRecordedObserverResult, error) {
	events := []ioObserverEvent{}
	add := func(o ReferenceObservation, kind ioObserverEventKind) {
		if o.Source == node.Name && o.Generation != 0 && o.Sequence != 0 {
			events = append(events, ioObserverEvent{
				source:     o.Source,
				generation: o.Generation,
				sequence:   o.Sequence,
				kind:       kind,
			})
		}
	}
	for _, notice := range node.ReferenceHeaderNotices {
		o := notice.Observation
		if notice.Point.Hash == hash && o.Source == node.Name &&
			o.Generation != 0 && o.Sequence != 0 &&
			o.Namespace == "ChainSync.Client.DownloadedHeader" {
			add(o, ioObserverNotice)
		}
	}
	for _, request := range node.ReferenceFetchRequests {
		o := request.Observation
		if request.Head == hash &&
			o.Namespace == "BlockFetch.Client.SendFetchRequest" {
			add(o, ioObserverRequest)
		}
	}
	for _, fetch := range node.ReferenceFetchTimings {
		o := fetch.Observation
		if fetch.Hash == hash &&
			o.Namespace == "BlockFetch.Client.CompletedBlockFetch" {
			add(o, ioObserverFetch)
		}
	}
	for _, receipt := range node.ReferenceFetchReceipts {
		o := receipt.Observation
		var fetched string
		if raw, ok := o.Fields["block"]; !ok ||
			json.Unmarshal(raw, &fetched) != nil {
			continue
		}
		if fetched == hash &&
			o.Namespace == "BlockFetch.Client.CompletedBlockFetch" {
			add(o, ioObserverFetch)
		}
	}
	adoptions := map[uint64]*ReferenceObservation{}
	for i := range node.ReferencePublications {
		publication := &node.ReferencePublications[i]
		o := publication.Observation
		if !publication.Fork && publication.Tip.Hash == hash &&
			o.Source == node.Name && o.Generation != 0 && o.Sequence != 0 &&
			o.Namespace == "ChainDB.AddBlockEvent.AddedToCurrentChain" &&
			(adoptions[o.Generation] == nil ||
				o.Sequence < adoptions[o.Generation].Sequence) {
			adoptions[o.Generation] = &publication.Observation
		}
	}
	selected := make([]*ReferenceObservation, 0, len(adoptions))
	for _, adoption := range adoptions {
		selected = append(selected, adoption)
	}
	slices.SortFunc(selected, func(a, b *ReferenceObservation) int {
		if a.Generation < b.Generation {
			return -1
		}
		if a.Generation > b.Generation {
			return 1
		}
		return 0
	})
	for _, adoption := range selected {
		delta := int64(1)
		if raw, ok := adoption.Fields["chainLengthDelta"]; ok {
			var err error
			delta, err = decodeIOReferenceChainDelta(raw)
			if err != nil {
				return ioRecordedObserverResult{}, err
			}
		}
		events = append(events, ioObserverEvent{
			source:          adoption.Source,
			generation:      adoption.Generation,
			sequence:        adoption.Sequence,
			kind:            ioObserverAdoption,
			chainDeltaKnown: true,
			chainDelta:      delta,
		})
	}
	return replayIOObserverEvents(events), nil
}

func ioRecordedNativeObserver(
	node NodeResources,
	hash string,
) ioRecordedObserverResult {
	events := []ioObserverEvent{}
	add := func(
		sequence uint64,
		kind ioObserverEventKind,
		chainDeltaKnown bool,
		chainDelta int64,
	) {
		if sequence != 0 {
			events = append(events, ioObserverEvent{
				source:          node.Name,
				sequence:        sequence,
				kind:            kind,
				chainDeltaKnown: chainDeltaKnown,
				chainDelta:      chainDelta,
			})
		}
	}
	if node.NativeDiffusion != nil {
		for _, notice := range node.NativeDiffusion.Notices {
			if notice.Hash == hash && notice.Observation.Source == node.Name &&
				notice.Observation.Sequence != 0 {
				add(notice.Observation.Sequence, ioObserverNotice, false, 0)
			}
		}
		for _, fetch := range node.NativeDiffusion.Fetches {
			if fetch.Point == nil || fetch.Point.Hash != hash ||
				fetch.Source != node.Name || fetch.BodySequence == 0 {
				continue
			}
			for _, sequence := range fetch.NoticeSequences {
				add(sequence, ioObserverNotice, false, 0)
			}
			if fetch.RequestSequence != nil {
				add(*fetch.RequestSequence, ioObserverRequest, false, 0)
			}
			add(fetch.BodySequence, ioObserverFetch, false, 0)
		}
	}
	if node.NativeBlocks != nil {
		for _, batch := range node.NativeBlocks.AppliedBatches {
			publication := batch.Publication
			if publication == nil || batch.Source != node.Name ||
				batch.Generation == 0 ||
				publication.Observation.Source != node.Name ||
				publication.Observation.Sequence == 0 ||
				publication.SnapshotGeneration != batch.Generation ||
				publication.NewTip.Hash != hash {
				continue
			}
			memberCount := len(batch.Members)
			add(
				publication.Observation.Sequence,
				ioObserverAdoption,
				memberCount != 0,
				int64(memberCount),
			)
		}
	}
	return replayIOObserverEvents(events)
}

func replayIOObserverEvents(
	events []ioObserverEvent,
) ioRecordedObserverResult {
	slices.SortFunc(events, func(a, b ioObserverEvent) int {
		if a.source != b.source {
			return strings.Compare(a.source, b.source)
		}
		if a.generation < b.generation {
			return -1
		}
		if a.generation > b.generation {
			return 1
		}
		if a.sequence < b.sequence {
			return -1
		}
		if a.sequence > b.sequence {
			return 1
		}
		return int(a.kind) - int(b.kind)
	})
	var result ioRecordedObserverResult
	var completeAdoption, incompleteAdoption *ioRecordedObserverResult
	for begin := 0; begin < len(events); {
		end := begin + 1
		for end < len(events) &&
			events[end].source == events[begin].source &&
			events[end].generation == events[begin].generation {
			end++
		}
		generation := replayIOObserverGeneration(events[begin:end])
		if generation.Complete {
			result.Complete = true
			result.CriticalErrors = append(
				result.CriticalErrors,
				generation.CriticalErrors...,
			)
			if generation.Adopted {
				if completeAdoption == nil {
					completeAdoption = &generation
				}
			}
		} else if generation.Adopted && incompleteAdoption == nil {
			incompleteAdoption = &generation
		}
		begin = end
	}
	adoption := completeAdoption
	if adoption == nil && !result.Complete {
		adoption = incompleteAdoption
	}
	if adoption != nil {
		result.Adopted = true
		result.ChainDeltaKnown = adoption.ChainDeltaKnown
		result.ChainDelta = adoption.ChainDelta
	}
	return result
}

func replayIOObserverGeneration(
	events []ioObserverEvent,
) ioRecordedObserverResult {
	var result ioRecordedObserverResult
	var noticed bool
	var requestSequence, fetchSequence, adoptionSequence uint64
	var previous *ioObserverEvent
	for i := range events {
		event := events[i]
		if previous != nil && *previous == event {
			continue
		}
		previous = &events[i]
		if !noticed {
			if event.kind != ioObserverNotice {
				return ioRecordedObserverResult{}
			}
			noticed = true
			continue
		}
		switch event.kind {
		case ioObserverNotice:
		case ioObserverRequest:
			if requestSequence == 0 {
				requestSequence = event.sequence
			}
		case ioObserverFetch:
			if fetchSequence == 0 {
				fetchSequence = event.sequence
			}
		case ioObserverAdoption:
			result.Adopted = true
			if adoptionSequence == 0 {
				adoptionSequence = event.sequence
				result.ChainDeltaKnown = event.chainDeltaKnown
				result.ChainDelta = event.chainDelta
			}
		}
	}
	result.Complete = requestSequence != 0 && fetchSequence != 0
	if result.Complete && fetchSequence < requestSequence {
		result.CriticalErrors = append(
			result.CriticalErrors,
			"observer fetch precedes request",
		)
	}
	if result.Complete && result.Adopted && adoptionSequence < fetchSequence {
		result.CriticalErrors = append(
			result.CriticalErrors,
			"observer adoption precedes fetch",
		)
	}
	return result
}
