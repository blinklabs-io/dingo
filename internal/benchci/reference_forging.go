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
	"strings"
)

// ReferenceForgeEdge names two actual emission boundaries in one iteration.
// A UTC difference alone does not establish a monotonic or qualified duration.
// Boundary names do not imply that the runtime placed selection on a particular
// side of its snapshot trace; that correspondence requires its source profile.
type ReferenceForgeEdge struct {
	Name string               `json:"name"`
	From ReferenceObservation `json:"from"`
	To   ReferenceObservation `json:"to"`
}

// ReferenceForgeCandidate retains the full signed identity even when the
// candidate loses selection or is rejected. Adoption is a separate boundary.
type ReferenceForgeCandidate struct {
	Hash        string                `json:"hash"`
	Parent      ReferenceChainHash    `json:"parent"`
	Number      uint64                `json:"number,string"`
	Observation ReferenceObservation  `json:"observation"`
	Adopted     *ReferenceObservation `json:"adopted"`
}

// ReferenceForgeAttempt retains every started iteration, including refusals,
// losing signed candidates and a tail with no observed terminal outcome.
type ReferenceForgeAttempt struct {
	Source       string                   `json:"source"`
	Generation   uint64                   `json:"generation"`
	Thread       string                   `json:"thread"`
	Ordinal      uint64                   `json:"ordinal"`
	Slot         uint64                   `json:"slot,string"`
	Observations []ReferenceObservation   `json:"observations"`
	Edges        []ReferenceForgeEdge     `json:"edges"`
	Candidate    *ReferenceForgeCandidate `json:"candidate"`
	Outcome      string                   `json:"outcome"`
	Complete     bool                     `json:"complete"`
	Unavailable  string                   `json:"unavailable"`
}

// ReferenceForgeAnalysis is the source-lifetime reference iteration graph.
// Its timestamps still require clock/slot/window qualification for metrics.
type ReferenceForgeAnalysis struct {
	Attempts []ReferenceForgeAttempt `json:"attempts"`
	Outcomes map[string]uint64       `json:"outcomes"`
}

var referenceForgeTransitions = map[string]map[string]string{
	"StartLeadershipCheck": {
		"BlockContext":    "block_context_acquisition",
		"SlotIsImmutable": "immutable_slot_refusal",
		"BlockFromFuture": "future_tip_refusal",
	},
	"BlockContext": {
		"LedgerState":   "ledger_state_acquisition",
		"NoLedgerState": "ledger_state_unavailable",
	},
	"LedgerState": {
		"LedgerView":   "ledger_view_acquisition",
		"NoLedgerView": "ledger_view_unavailable",
	},
	"LedgerView": {
		"NodeIsLeader":          "leadership_check",
		"NodeNotLeader":         "leadership_check",
		"ForgeStateUpdateError": "forge_state_update_failure",
		"NodeCannotForge":       "forge_eligibility_failure",
	},
	"NodeIsLeader":           {"ForgeTickedLedgerState": "ledger_advance"},
	"ForgeTickedLedgerState": {"ForgingMempoolSnapshot": "ticked_ledger_to_mempool_snapshot_trace"},
	"ForgingMempoolSnapshot": {"ForgedBlock": "mempool_snapshot_trace_to_signed"},
	"ForgedBlock": {
		"AdoptedBlock":       "self_adoption",
		"DidntAdoptBlock":    "selection_loss",
		"ForgedInvalidBlock": "invalid_forged_candidate",
		"AdoptionThreadDied": "adoption_thread_failure",
	},
}

var referenceForgeTerminal = map[string]string{
	"SlotIsImmutable": "immutable_slot", "BlockFromFuture": "future_tip", "NoLedgerState": "ledger_state_unavailable", "NoLedgerView": "ledger_view_unavailable",
	"ForgeStateUpdateError": "forge_state_update_error", "NodeCannotForge": "cannot_forge", "NodeNotLeader": "not_leader",
	"AdoptedBlock": "self_adopted", "DidntAdoptBlock": "not_adopted", "ForgedInvalidBlock": "invalid_candidate", "AdoptionThreadDied": "adoption_thread_died",
}

// ReduceReferenceForge follows the release's synchronous iteration boundaries.
// It pairs by process, protocol thread and actual start ordinal, never by slot
// alone. Repeated slots remain separate attempts; missing terminals stay visible.
func ReduceReferenceForge(rows []ReferenceObservation) (*ReferenceForgeAnalysis, error) {
	result := &ReferenceForgeAnalysis{Outcomes: make(map[string]uint64)}
	type threadKey struct {
		source     string
		generation uint64
		thread     string
	}
	active := make(map[threadKey]int)
	ordinals := make(map[threadKey]uint64)
	lastSequence := make(map[string]uint64)
	for _, row := range rows {
		name, known := strings.CutPrefix(row.Namespace, "Forge.Loop.")
		if !known {
			continue
		}
		if row.Source == "" || row.Generation == 0 || row.Thread == "" || row.Sequence == 0 ||
			row.UTC.IsZero() {
			return nil, errors.New("reference forge lacks a native source identity")
		}
		key := threadKey{row.Source, row.Generation, row.Thread}
		source := fmt.Sprintf("%s/%d", row.Source, row.Generation)
		if row.Sequence <= lastSequence[source] {
			return nil, errors.New("reference forge source order is repeated or reversed")
		}
		lastSequence[source] = row.Sequence
		slotKey := "slot"
		if name == "BlockFromFuture" {
			slotKey = "current slot"
		}
		var slot uint64
		if row.ForgeContext != nil {
			slot = row.ForgeContext.Slot
		} else if err := json.Unmarshal(row.Fields[slotKey], &slot); err != nil {
			return nil, err
		}
		if name == "StartLeadershipCheck" {
			if prior, exists := active[key]; exists {
				result.Attempts[prior].Unavailable = "next iteration started without an observed terminal outcome"
			}
			ordinals[key]++
			active[key] = len(result.Attempts)
			result.Attempts = append(
				result.Attempts,
				ReferenceForgeAttempt{
					Source:       row.Source,
					Generation:   row.Generation,
					Thread:       row.Thread,
					Ordinal:      ordinals[key],
					Slot:         slot,
					Observations: []ReferenceObservation{row},
				},
			)
			continue
		}
		index, exists := active[key]
		if !exists {
			return nil, errors.New(
				"reference forge event lacks a started iteration on its source/thread",
			)
		}
		attempt := &result.Attempts[index]
		if attempt.Slot != slot {
			return nil, errors.New("reference forge edge crosses iteration slots")
		}
		previous := attempt.Observations[len(attempt.Observations)-1]
		previousName := strings.TrimPrefix(previous.Namespace, "Forge.Loop.")
		edge, valid := referenceForgeTransitions[previousName][name]
		if !valid {
			return nil, fmt.Errorf(
				"reference forge transition %s to %s is invalid",
				previousName,
				name,
			)
		}
		if err := referenceForgeContextConsistent(*attempt, row, name); err != nil {
			return nil, err
		}
		attempt.Observations = append(attempt.Observations, row)
		attempt.Edges = append(
			attempt.Edges,
			ReferenceForgeEdge{Name: edge, From: previous, To: row},
		)
		if name == "ForgedBlock" {
			candidate := &ReferenceForgeCandidate{Observation: row}
			if err := json.Unmarshal(row.Fields["block"], &candidate.Hash); err != nil {
				return nil, err
			}
			if !referenceHash(candidate.Hash) {
				return nil, errors.New("reference signed candidate lacks a full hash")
			}
			if err := json.Unmarshal(row.Fields["blockNo"], &candidate.Number); err != nil {
				return nil, err
			}
			var parent string
			if err := json.Unmarshal(row.Fields["blockPrev"], &parent); err != nil {
				return nil, err
			}
			var err error
			candidate.Parent, err = ParseReferenceForgeParent(parent)
			if err != nil {
				return nil, err
			}
			attempt.Candidate = candidate
			for _, start := range attempt.Observations {
				if start.Namespace == "Forge.Loop.NodeIsLeader" {
					attempt.Edges = append(
						attempt.Edges,
						ReferenceForgeEdge{Name: "leadership_to_signed", From: start, To: row},
					)
				}
			}
		}
		if name == "AdoptedBlock" || name == "AdoptionThreadDied" {
			var hash string
			if err := json.Unmarshal(row.Fields["blockHash"], &hash); err != nil {
				return nil, err
			}
			if attempt.Candidate == nil || hash != attempt.Candidate.Hash {
				return nil, errors.New("reference self-adoption names a different signed candidate")
			}
			if name == "AdoptedBlock" {
				attempt.Candidate.Adopted = &row
			}
		}
		if outcome, terminal := referenceForgeTerminal[name]; terminal {
			attempt.Outcome, attempt.Complete = outcome, true
			delete(active, key)
		}
	}
	for i := range result.Attempts {
		attempt := &result.Attempts[i]
		if !attempt.Complete {
			attempt.Outcome = "incomplete"
			if attempt.Unavailable == "" {
				attempt.Unavailable = "source tail lacks an observed terminal outcome"
			}
		}
		result.Outcomes[attempt.Outcome]++
	}
	return result, nil
}

func referenceForgeContextConsistent(
	attempt ReferenceForgeAttempt,
	row ReferenceObservation,
	name string,
) error {
	var context *ReferenceForgeContext
	for _, prior := range attempt.Observations {
		if prior.ForgeContext != nil {
			context = prior.ForgeContext
			break
		}
	}
	if context == nil {
		return nil
	}
	if name == "ForgeTickedLedgerState" || name == "ForgingMempoolSnapshot" {
		if raw, present := row.Fields["prev"]; present && context.Previous != nil {
			var text string
			if err := json.Unmarshal(raw, &text); err != nil {
				return err
			}
			point, err := ParseReferenceTracePoint(text)
			if err != nil {
				return err
			}
			if point != *context.Previous {
				return errors.New(
					"reference forge ledger/mempool work changed its declared parent point",
				)
			}
		}
	}
	if name == "ForgedBlock" {
		var number uint64
		if err := json.Unmarshal(row.Fields["blockNo"], &number); err != nil {
			return err
		}
		if number != context.BlockNumber {
			return errors.New("reference signed block differs from its forge context block number")
		}
		if context.Previous != nil {
			var text string
			if err := json.Unmarshal(row.Fields["blockPrev"], &text); err != nil {
				return err
			}
			parent, err := ParseReferenceForgeParent(text)
			if err != nil {
				return err
			}
			if parent.Genesis != context.Previous.Genesis || parent.Hash != context.Previous.Hash {
				return errors.New("reference signed block differs from its forge context parent")
			}
		}
	}
	return nil
}
