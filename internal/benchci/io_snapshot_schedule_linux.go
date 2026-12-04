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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	dblifecycle "github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// IOSnapshotBoundary retains one implementation's native completion boundary.
// Dingo proves durable manifest verification; the reference node proves that
// its snapshot files were written and closed. Neither is relabelled as the
// other's durability contract.
type IOSnapshotBoundary struct {
	Node             string `json:"node"`
	Boundary         string `json:"boundary"`
	SourceSequence   uint64 `json:"source_sequence"`
	JournalSequence  uint64 `json:"journal_sequence"`
	JournalElapsedNS int64  `json:"journal_elapsed_ns"`
	ScheduledSlot    uint64 `json:"scheduled_slot"`
	TriggerSlot      uint64 `json:"trigger_slot"`
	TipSlot          uint64 `json:"tip_slot"`
}

// IOSnapshotSlotEvidence binds each eligible node's native completion evidence
// to one resolved profile slot. A recording may contain one implementation or
// both; cross-implementation comparison happens between qualified recordings.
type IOSnapshotSlotEvidence struct {
	Slot      uint64               `json:"slot"`
	Dingo     []IOSnapshotBoundary `json:"dingo"`
	Reference []IOSnapshotBoundary `json:"reference"`
}

// IOSnapshotScheduleEvidence is emitted only after every eligible measured
// node proves each schedule slot due through its own selected-chain tip.
type IOSnapshotScheduleEvidence struct {
	Policy experiment.IOProfileSnapshotPolicy `json:"policy"`
	Slots  []IOSnapshotSlotEvidence           `json:"slots"`
}

type referenceSnapshotBoundary struct {
	slot      uint64
	point     *ReferencePoint
	completed bool
	boundary  IOSnapshotBoundary
}

func reducePreparedChainSyncSnapshots(
	plan resourcePlan,
	profile *experiment.IOProfileResolution,
	result *ResourceRecording,
	captures map[string]*resourceNodeCapture,
) (*IOSnapshotScheduleEvidence, error) {
	if plan.ChainSyncPrepared == nil || profile == nil ||
		profile.ChainSync == nil {
		return nil, errors.New("prepared snapshot schedule lacks its exact profile")
	}
	policy, err := profile.SnapshotPolicy()
	if err != nil {
		return nil, err
	}
	if policy.Mode != experiment.IOProfileSnapshotsScheduled ||
		policy.Retention != 2 {
		return nil, errors.New("prepared snapshot schedule is not exact")
	}
	expected, err := preparedSnapshotSlots(
		policy,
		profile.ChainSync.Explorer.CertifiedPrefix.Tip.Slot,
		profile.ChainSync.ChainDBServer.CertifiedPrefix.Tip.Slot,
	)
	if err != nil {
		return nil, err
	}
	explorerName := plan.ChainSyncPrepared.Explorer
	serverName := plan.ChainSyncPrepared.ChainDBServer
	explorer := captures[explorerName]
	server := captures[serverName]
	if explorer == nil || server == nil ||
		len(server.snapshotRows) != 0 ||
		len(server.snapshotDeletionRows) != 0 {
		return nil, errors.New("prepared snapshots are not explorer-only")
	}
	for name, capture := range captures {
		if name != explorerName && name != serverName &&
			(len(capture.snapshotRows) != 0 ||
				len(capture.snapshotDeletionRows) != 0) {
			return nil, errors.New("prepared snapshots have an undeclared source")
		}
	}
	if len(explorer.snapshotRows) != len(expected) {
		return nil, errors.New("prepared snapshot verification population is not exact")
	}
	retention := int(policy.Retention)
	if len(explorer.snapshotDeletionRows) != len(expected)-retention {
		return nil, errors.New("prepared snapshot retention population is not exact")
	}
	boundaries := make([]IOSnapshotBoundary, 0, len(expected))
	snapshotIDs := make([]string, 0, len(expected))
	createdAt := make([]time.Time, 0, len(expected))
	verificationSequences := make([]uint64, 0, len(expected))
	seenIDs := make(map[string]bool, len(expected))
	var previousTrigger uint64
	for index, row := range explorer.snapshotRows {
		if err := exactResourceFields(
			row.Data,
			"id", "snapshot_id", "manifest", "manifest_sha256",
			"scheduled_chain_slot", "trigger_chain_slot",
			"completion_boundary",
		); err != nil {
			return nil, err
		}
		var data struct {
			ID                 string               `json:"id"`
			SnapshotID         string               `json:"snapshot_id"`
			Manifest           dblifecycle.Manifest `json:"manifest"`
			ManifestSHA256     string               `json:"manifest_sha256"`
			ScheduledChainSlot *uint64              `json:"scheduled_chain_slot"`
			TriggerChainSlot   *uint64              `json:"trigger_chain_slot"`
			CompletionBoundary string               `json:"completion_boundary"`
		}
		if err := json.Unmarshal(row.Data, &data); err != nil {
			return nil, err
		}
		var rawFields map[string]json.RawMessage
		if err := json.Unmarshal(row.Data, &rawFields); err != nil {
			return nil, err
		}
		if err := exactDecodedResourceValue(
			rawFields["manifest"],
			data.Manifest,
		); err != nil {
			return nil, err
		}
		manifestChecksum := data.Manifest.Checksum
		data.Manifest.Checksum = ""
		manifestBytes, err := json.Marshal(data.Manifest)
		if err != nil {
			return nil, err
		}
		checksum := sha256.Sum256(manifestBytes)
		if manifestChecksum != hex.EncodeToString(checksum[:]) {
			return nil, errors.New("prepared snapshot manifest checksum is invalid")
		}
		data.Manifest.Checksum = manifestChecksum
		manifestFileBytes, err := json.MarshalIndent(data.Manifest, "", "  ")
		if err != nil {
			return nil, err
		}
		manifestFileDigest := sha256.Sum256(manifestFileBytes)
		if data.ManifestSHA256 != hex.EncodeToString(manifestFileDigest[:]) {
			return nil, errors.New(
				"prepared snapshot manifest file digest is invalid",
			)
		}
		slot := expected[index]
		if data.ScheduledChainSlot == nil || *data.ScheduledChainSlot != slot ||
			data.TriggerChainSlot == nil || *data.TriggerChainSlot < slot ||
			*data.TriggerChainSlot >
				profile.ChainSync.ChainDBServer.CertifiedPrefix.Tip.Slot ||
			(index > 0 && *data.TriggerChainSlot < previousTrigger) ||
			data.ID != fmt.Sprintf("chainsync-slot-%d", slot) ||
			data.SnapshotID == "" || data.SnapshotID == "." ||
			data.SnapshotID == ".." || strings.Contains(data.SnapshotID, "/") ||
			seenIDs[data.SnapshotID] ||
			data.CompletionBoundary != "dingo_durable_manifest_verified" ||
			data.Manifest.FormatVersion < dblifecycle.ManifestFormatVersionImmutable ||
			data.Manifest.FormatVersion > dblifecycle.ManifestFormatVersionIndexer ||
			data.Manifest.ID != data.SnapshotID ||
			data.Manifest.Name != data.ID ||
			data.Manifest.Trigger != dblifecycle.TriggerManual ||
			data.Manifest.StorageMode != "core" ||
			data.Manifest.Network != "mainnet" ||
			data.Manifest.BlobPlugin != "badger" ||
			data.Manifest.MetadataPlugin != "sqlite" ||
			data.Manifest.TipSlot < slot ||
			data.Manifest.TipSlot >
				profile.ChainSync.ChainDBServer.CertifiedPrefix.Tip.Slot ||
			data.Manifest.CreatedAt.IsZero() ||
			len(data.Manifest.TipHash) != 32 ||
			data.Manifest.TipBlockNumber == 0 ||
			len(data.ManifestSHA256) != 64 ||
			strings.ToLower(data.ManifestSHA256) != data.ManifestSHA256 {
			return nil, errors.New("prepared snapshot verification is not exact")
		}
		if data.Manifest.ImmutableIndexBytes <= 0 ||
			!validPreparedSnapshotDigest(data.Manifest.ImmutableIndexSHA256) ||
			(data.Manifest.FormatVersion == dblifecycle.ManifestFormatVersionImmutable &&
				(data.Manifest.IndexerBytes != 0 ||
					data.Manifest.IndexerSHA256 != "" ||
					data.Manifest.IndexerTipSlot != 0 ||
					data.Manifest.IndexerTipHash != "")) ||
			(data.Manifest.FormatVersion == dblifecycle.ManifestFormatVersionIndexer &&
				(data.Manifest.IndexerBytes <= 0 ||
					!validPreparedSnapshotDigest(data.Manifest.IndexerSHA256) ||
					data.Manifest.IndexerTipSlot != data.Manifest.TipSlot ||
					data.Manifest.IndexerTipHash !=
						hex.EncodeToString(data.Manifest.TipHash))) {
			return nil, errors.New("prepared snapshot payload manifest is not exact")
		}
		if _, err := hex.DecodeString(data.ManifestSHA256); err != nil {
			return nil, errors.New("prepared snapshot manifest digest is invalid")
		}
		seenIDs[data.SnapshotID] = true
		previousTrigger = *data.TriggerChainSlot
		snapshotIDs = append(snapshotIDs, data.SnapshotID)
		createdAt = append(createdAt, data.Manifest.CreatedAt)
		verificationSequences = append(verificationSequences, row.Sequence)
		boundaries = append(boundaries, IOSnapshotBoundary{
			Node: explorerName, Boundary: data.CompletionBoundary,
			SourceSequence: row.SourceSequence, JournalSequence: row.Sequence,
			JournalElapsedNS: row.ElapsedNS, ScheduledSlot: slot,
			TriggerSlot: *data.TriggerChainSlot, TipSlot: data.Manifest.TipSlot,
		})
	}
	for index, row := range explorer.snapshotDeletionRows {
		if err := exactResourceFields(row.Data, "snapshot_id", "deleted_at"); err != nil {
			return nil, err
		}
		var data struct {
			SnapshotID string    `json:"snapshot_id"`
			DeletedAt  time.Time `json:"deleted_at"`
		}
		if err := json.Unmarshal(row.Data, &data); err != nil {
			return nil, err
		}
		createdIndex := index + retention
		if data.SnapshotID != snapshotIDs[index] || data.DeletedAt.IsZero() ||
			data.DeletedAt.Before(createdAt[index]) ||
			row.Sequence <= verificationSequences[createdIndex] ||
			(createdIndex+1 < len(verificationSequences) &&
				row.Sequence >= verificationSequences[createdIndex+1]) {
			return nil, errors.New("prepared snapshot retention order is not exact")
		}
	}
	evidence := &IOSnapshotScheduleEvidence{Policy: policy}
	for index, slot := range expected {
		evidence.Slots = append(evidence.Slots, IOSnapshotSlotEvidence{
			Slot: slot, Dingo: []IOSnapshotBoundary{boundaries[index]},
		})
	}
	if len(result.Nodes) != 2 {
		return nil, errors.New("prepared snapshot evidence has an invalid node population")
	}
	return evidence, nil
}

func validPreparedSnapshotDigest(value string) bool {
	if len(value) != 64 || strings.ToLower(value) != value {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func preparedSnapshotSlots(
	policy experiment.IOProfileSnapshotPolicy,
	after uint64,
	target uint64,
) ([]uint64, error) {
	through, err := scheduledSlotsThrough(policy, target)
	if err != nil {
		return nil, err
	}
	result := through[:0]
	for _, slot := range through {
		if slot > after {
			result = append(result, slot)
		}
	}
	if len(result) == 0 {
		return nil, errors.New("prepared snapshot schedule is empty")
	}
	return result, nil
}

func selectedTipAt(
	recording *SelectedChainRecording,
	endNS int64,
) (uint64, error) {
	if recording == nil || endNS <= 0 {
		return 0, errors.New(
			"snapshot schedule lacks selected-chain measurement evidence",
		)
	}
	connected := false
	tip := uint64(0)
	for _, event := range recording.Events {
		if event.ElapsedNS > endNS {
			break
		}
		switch event.Kind {
		case "chain.connect_attempt", "chain.disconnect":
			connected = false
		case "chain.connected":
			connected = true
		case "chain.intersect", "chain.roll_backward", "chain.roll_forward":
			if event.Point == nil {
				return 0, errors.New(
					"snapshot schedule selected-chain event lacks a point",
				)
			}
			if event.Point.Genesis {
				tip = 0
			} else {
				tip = event.Point.Slot
			}
		case "chain.await_reply":
		default:
			return 0, errors.New(
				"snapshot schedule has an unknown selected-chain event",
			)
		}
	}
	if !connected {
		return 0, errors.New(
			"snapshot schedule selected-chain observer was not connected at measurement end",
		)
	}
	return tip, nil
}

func scheduledSlotsThrough(
	policy experiment.IOProfileSnapshotPolicy,
	tip uint64,
) ([]uint64, error) {
	if policy.Mode != experiment.IOProfileSnapshotsScheduled {
		return []uint64{}, nil
	}
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	if policy.OffsetSlots > tip {
		return []uint64{}, nil
	}
	count := (tip-policy.OffsetSlots)/policy.IntervalSlots + 1
	if count > 1_000_000 {
		return nil, errors.New(
			"snapshot schedule exceeds the evidence population limit",
		)
	}
	result := make([]uint64, 0, count)
	for slot := policy.OffsetSlots; slot <= tip; {
		result = append(result, slot)
		if ^uint64(0)-slot < policy.IntervalSlots {
			break
		}
		slot += policy.IntervalSlots
	}
	return result, nil
}

func dingoSnapshotBoundaries(
	node string,
	rows []experiment.Record,
	action runtimeAction,
	window MeasurementWindow,
) ([]IOSnapshotBoundary, error) {
	result := make([]IOSnapshotBoundary, 0, len(rows))
	var previousScheduled *uint64
	for _, row := range rows {
		var data struct {
			ID                 string  `json:"id"`
			ManifestSHA256     string  `json:"manifest_sha256"`
			ScheduledChainSlot *uint64 `json:"scheduled_chain_slot"`
			TriggerChainSlot   *uint64 `json:"trigger_chain_slot"`
			CompletionBoundary string  `json:"completion_boundary"`
			Manifest           struct {
				TipSlot        uint64 `json:"tipSlot"`
				TipHash        []byte `json:"tipHash"`
				TipBlockNumber uint64 `json:"tipBlockNumber"`
			} `json:"manifest"`
		}
		if err := json.Unmarshal(row.Data, &data); err != nil {
			return nil, err
		}
		if data.ScheduledChainSlot == nil || data.TriggerChainSlot == nil ||
			data.CompletionBoundary != "dingo_durable_manifest_verified" ||
			data.ID != fmt.Sprintf(
				"%s-slot-%d",
				action.ID,
				*data.ScheduledChainSlot,
			) ||
			len(data.Manifest.TipHash) != 32 ||
			data.Manifest.TipBlockNumber == 0 ||
			len(data.ManifestSHA256) != 64 {
			return nil, errors.New(
				"scheduled Dingo snapshot lacks durable completion evidence",
			)
		}
		if _, err := hex.DecodeString(data.ManifestSHA256); err != nil {
			return nil, errors.New(
				"scheduled Dingo snapshot has an invalid manifest digest",
			)
		}
		if row.ElapsedNS < window.StartNS || row.ElapsedNS > window.EndNS {
			return nil, errors.New(
				"scheduled Dingo snapshot completed outside the measurement window",
			)
		}
		if previousScheduled != nil &&
			*data.ScheduledChainSlot <= *previousScheduled {
			return nil, errors.New(
				"scheduled Dingo snapshots have duplicate or out-of-order slots",
			)
		}
		if *data.TriggerChainSlot < *data.ScheduledChainSlot {
			return nil, errors.New(
				"scheduled Dingo snapshot triggered before its resolved slot",
			)
		}
		if data.Manifest.TipSlot < *data.ScheduledChainSlot {
			return nil, errors.New(
				"scheduled Dingo snapshot manifest precedes its resolved slot",
			)
		}
		scheduled := *data.ScheduledChainSlot
		previousScheduled = &scheduled
		result = append(result, IOSnapshotBoundary{
			Node: node, Boundary: data.CompletionBoundary,
			SourceSequence: row.SourceSequence, JournalSequence: row.Sequence,
			JournalElapsedNS: row.ElapsedNS,
			ScheduledSlot:    *data.ScheduledChainSlot,
			TriggerSlot:      *data.TriggerChainSlot,
			TipSlot:          data.Manifest.TipSlot,
		})
	}
	return result, nil
}

func referenceSnapshotBoundaries(
	node NodeResources,
	capture *resourceNodeCapture,
	schedule SlotClockSchedule,
	endNS int64,
) ([]referenceSnapshotBoundary, error) {
	reduced := make(map[uint64]ReferenceSnapshot, len(node.ReferenceSnapshots))
	for _, snapshot := range node.ReferenceSnapshots {
		reduced[snapshot.Observation.Sequence] = snapshot
	}
	result := []referenceSnapshotBoundary{}
	for _, observation := range node.Reference {
		row, recorded := capture.referenceRows[observation.Sequence]
		if !recorded {
			return nil, errors.New(
				"reference snapshot schedule lacks journal provenance",
			)
		}
		if row.ElapsedNS > endNS {
			continue
		}
		if observation.Namespace == "ChainDB.LedgerEvent.Snapshot.TookSnapshot" {
			snapshot, ok := reduced[observation.Sequence]
			if !ok {
				return nil, errors.New(
					"reference snapshot boundary lacks its reduced source observation",
				)
			}
			slot, err := ioSlotAt(schedule, observation.UTC)
			if err != nil {
				return nil, fmt.Errorf(
					"reference snapshot boundary lacks chain-slot clock evidence: %w",
					err,
				)
			}
			boundary := IOSnapshotBoundary{
				Node: node.Name, Boundary: "reference_snapshot_write_started",
				SourceSequence:  observation.Sequence,
				JournalSequence: row.Sequence, JournalElapsedNS: row.ElapsedNS,
			}
			var point *ReferencePoint
			if snapshot.Point != nil {
				value := *snapshot.Point
				point = &value
			}
			if snapshot.Completed {
				boundary.Boundary = "reference_snapshot_files_closed"
			}
			result = append(result, referenceSnapshotBoundary{
				slot: slot, point: point, completed: snapshot.Completed,
				boundary: boundary,
			})
		}
	}
	return result, nil
}

func pairReferenceSnapshots(
	boundaries []referenceSnapshotBoundary,
	expected []uint64,
	interval uint64,
) ([]IOSnapshotBoundary, error) {
	completed := make([]IOSnapshotBoundary, 0, len(expected))
	var start *referenceSnapshotBoundary
	for i := range boundaries {
		boundary := &boundaries[i]
		if !boundary.completed {
			if start != nil {
				return nil, errors.New(
					"reference snapshot writes overlap without a closed-file boundary",
				)
			}
			start = boundary
			continue
		}
		if start == nil || len(completed) >= len(expected) ||
			start.slot < expected[len(completed)] ||
			start.slot-expected[len(completed)] >= interval ||
			boundary.slot < start.slot ||
			boundary.slot-start.slot >= interval {
			return nil, errors.New(
				"reference snapshot completion cannot be bound to the resolved chain slot",
			)
		}
		if start.point == nil || boundary.point == nil {
			return nil, errors.New(
				"reference snapshot boundary lacks its native point",
			)
		}
		if start.point.Genesis || boundary.point.Genesis {
			return nil, errors.New(
				"reference scheduled snapshot uses a genesis point",
			)
		}
		if *start.point != *boundary.point {
			return nil, errors.New(
				"reference snapshot boundary native points differ",
			)
		}
		if boundary.point.Slot >= expected[len(completed)] {
			return nil, errors.New(
				"reference snapshot native point does not precede its resolved chain slot",
			)
		}
		completion := boundary.boundary
		completion.ScheduledSlot = expected[len(completed)]
		completion.TriggerSlot = start.slot
		completion.TipSlot = boundary.point.Slot
		completed = append(completed, completion)
		start = nil
	}
	if start != nil || len(completed) != len(expected) {
		return nil, errors.New(
			"reference snapshot closed-file population differs from the resolved schedule",
		)
	}
	return completed, nil
}

func reduceIOSnapshotSchedule(
	plan resourcePlan,
	profile *experiment.IOProfileResolution,
	recording *ResourceRecording,
	captures map[string]*resourceNodeCapture,
) (*IOSnapshotScheduleEvidence, error) {
	if profile == nil {
		return nil, nil
	}
	policy, err := profile.SnapshotPolicy()
	if err != nil {
		return nil, err
	}
	result := &IOSnapshotScheduleEvidence{Policy: policy}
	actions := make(map[string]runtimeAction)
	for _, action := range plan.Actions {
		if action.AtSlot == nil && action.EverySlots == 0 {
			continue
		}
		if action.AtSlot == nil || action.Kind != "snapshot" ||
			*action.AtSlot != policy.OffsetSlots ||
			action.EverySlots != policy.IntervalSlots {
			return nil, errors.New(
				"recorded snapshot action differs from the resolved IO chain-slot policy",
			)
		}
		if actions[action.Node].ID != "" {
			return nil, errors.New(
				"recorded node has multiple IO snapshot schedules",
			)
		}
		actions[action.Node] = action
	}
	if policy.Mode == experiment.IOProfileSnapshotsDisabled {
		if len(actions) != 0 {
			return nil, errors.New(
				"disabled IO snapshot policy has recorded actions",
			)
		}
		for _, node := range recording.Nodes {
			capture := captures[node.Name]
			if !node.Eligible || capture == nil {
				continue
			}
			if len(capture.snapshotRows) != 0 ||
				len(node.Snapshots) != 0 || len(node.ReferenceSnapshots) != 0 {
				return nil, errors.New(
					"disabled IO snapshot policy has completed writes",
				)
			}
		}
		return result, nil
	}
	if policy.Mode != experiment.IOProfileSnapshotsScheduled {
		return nil, errors.New("unsupported IO snapshot policy")
	}

	eligible := make([]NodeResources, 0, len(recording.Nodes))
	for _, node := range recording.Nodes {
		if !node.Eligible {
			continue
		}
		eligible = append(eligible, node)
	}
	slices.SortFunc(eligible, func(a, b NodeResources) int {
		return strings.Compare(a.Name, b.Name)
	})
	if len(eligible) == 0 {
		return nil, errors.New(
			"scheduled IO snapshot policy has no eligible measured nodes",
		)
	}
	slots := make(map[uint64]*IOSnapshotSlotEvidence)
	usedActions := make(map[string]bool)
	for _, node := range eligible {
		capture := captures[node.Name]
		if capture == nil {
			return nil, errors.New(
				"snapshot schedule lacks its declared node capture",
			)
		}
		tip, tipErr := selectedTipAt(node.SelectedChain, recording.Window.EndNS)
		if tipErr != nil {
			return nil, fmt.Errorf("node %s: %w", node.Name, tipErr)
		}
		due, dueErr := scheduledSlotsThrough(policy, tip)
		if dueErr != nil {
			return nil, dueErr
		}
		switch node.Implementation {
		case "dingo":
			action := actions[node.Name]
			if action.ID == "" {
				return nil, errors.New(
					"eligible Dingo lacks its recorded IO snapshot schedule",
				)
			}
			usedActions[node.Name] = true
			boundaries, boundaryErr := dingoSnapshotBoundaries(
				node.Name,
				capture.snapshotRows,
				action,
				recording.Window,
			)
			if boundaryErr != nil {
				return nil, boundaryErr
			}
			if len(boundaries) != len(due) {
				return nil, fmt.Errorf(
					"dingo node %s durable snapshot population differs from its resolved schedule",
					node.Name,
				)
			}
			for i := range boundaries {
				if boundaries[i].ScheduledSlot != due[i] {
					return nil, fmt.Errorf(
						"dingo node %s durable snapshot completed at a different scheduled slot",
						node.Name,
					)
				}
				evidence := slots[due[i]]
				if evidence == nil {
					evidence = &IOSnapshotSlotEvidence{Slot: due[i]}
					slots[due[i]] = evidence
				}
				evidence.Dingo = append(evidence.Dingo, boundaries[i])
			}
		case "reference":
			if actions[node.Name].ID != "" {
				return nil, errors.New(
					"reference node cannot use a Dingo Bark snapshot schedule",
				)
			}
			var completed []IOSnapshotBoundary
			for _, clock := range node.SlotClocks {
				boundaries, boundaryErr := referenceSnapshotBoundaries(
					node,
					capture,
					clock.Schedule,
					recording.Window.EndNS,
				)
				if boundaryErr != nil {
					return nil, boundaryErr
				}
				candidate, pairErr := pairReferenceSnapshots(
					boundaries,
					due,
					policy.IntervalSlots,
				)
				if pairErr != nil {
					return nil, fmt.Errorf(
						"reference node %s: %w",
						node.Name,
						pairErr,
					)
				}
				if completed != nil && !reflect.DeepEqual(completed, candidate) {
					return nil, fmt.Errorf(
						"reference node %s snapshot boundaries disagree across acquired slot clocks",
						node.Name,
					)
				}
				completed = candidate
			}
			if completed == nil {
				return nil, fmt.Errorf(
					"reference node %s snapshot schedule lacks an acquired slot clock",
					node.Name,
				)
			}
			for i := range completed {
				evidence := slots[due[i]]
				if evidence == nil {
					evidence = &IOSnapshotSlotEvidence{Slot: due[i]}
					slots[due[i]] = evidence
				}
				evidence.Reference = append(
					evidence.Reference,
					completed[i],
				)
			}
		default:
			return nil, errors.New(
				"snapshot schedule has an unknown node implementation",
			)
		}
	}
	if len(usedActions) != len(actions) {
		return nil, errors.New(
			"recorded Dingo snapshot schedule targets no eligible measured node",
		)
	}
	orderedSlots := make([]uint64, 0, len(slots))
	for slot := range slots {
		orderedSlots = append(orderedSlots, slot)
	}
	slices.Sort(orderedSlots)
	result.Slots = make([]IOSnapshotSlotEvidence, 0, len(orderedSlots))
	for _, slot := range orderedSlots {
		evidence := slots[slot]
		if evidence == nil {
			return nil, errors.New(
				"snapshot schedule has an empty slot evidence entry",
			)
		}
		result.Slots = append(result.Slots, *evidence)
	}
	return result, nil
}
