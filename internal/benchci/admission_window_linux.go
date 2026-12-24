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
	"errors"
	"math"
)

// AdmissionWindowRow retains each completed pool-attempt population. Native
// retries remain separate attempts; reference buffered bodies use the actual
// submitted verdict lists rather than the current wire batch's size.
type AdmissionWindowRow struct {
	Complete    bool                     `json:"complete"`
	Unavailable string                   `json:"unavailable"`
	Source      string                   `json:"source"`
	Sequence    uint64                   `json:"sequence"`
	Thread      string                   `json:"thread"`
	Membership  HostMembership           `json:"membership"`
	Processed   uint64                   `json:"processed"`
	Accepted    uint64                   `json:"accepted"`
	NotAccepted uint64                   `json:"not_accepted"`
	Outcome     string                   `json:"outcome"`
	Native      *NativeAdmissionEvent    `json:"native"`
	Reference   *ReferenceAdmissionBatch `json:"reference"`
}

// AdmissionWindowCounts retains a separate population for every boundary class.
type AdmissionWindowCounts struct {
	Processed   uint64            `json:"processed"`
	Accepted    uint64            `json:"accepted"`
	NotAccepted uint64            `json:"not_accepted"`
	Outcomes    map[string]uint64 `json:"outcomes"`
}

// CPUPerProcessed bounds a whole-node resource index, including other node
// work. It is not a marginal transaction-validation cost.
type CPUPerProcessed struct {
	ProcessedLower uint64   `json:"processed_lower"`
	ProcessedUpper uint64   `json:"processed_upper"`
	LowerSeconds   *float64 `json:"lower_cpu_seconds"`
	UpperSeconds   *float64 `json:"upper_cpu_seconds"`
	Unavailable    string   `json:"unavailable"`
}

// AdmissionWindow is an occurrence-completion population in one declared
// half-open window. Ambiguous edge rows cannot disappear from its denominator.
type AdmissionWindow struct {
	NotAcceptedRatioBounds *AdmissionRatioBounds            `json:"not_accepted_ratio_bounds"`
	Window                 HostWindow                       `json:"window"`
	Rows                   []AdmissionWindowRow             `json:"rows"`
	Counts                 map[string]AdmissionWindowCounts `json:"counts"`
	Complete               bool                             `json:"complete"`
	NotAcceptedRatio       *float64                         `json:"not_accepted_ratio"`
	RatioUnavailable       string                           `json:"ratio_unavailable"`
	WholeNodeCPU           *WholeNodeCPUWindow              `json:"whole_node_cpu"`
	CPUPerProcessed        CPUPerProcessed                  `json:"cpu_per_processed"`
}

// ReduceAdmissionWindow requires already reconciled native/reference source
// populations and their attested common-host clock. CPU bounds must have been
// computed from the very same controller window supplied by the recording.
func ReduceAdmissionWindow(
	native *NativeAdmissionAnalysis,
	reference *ReferenceAdmissionAnalysis,
	model HostClockModel,
	window HostWindow,
	cpu *WholeNodeCPUWindow,
	controller MeasurementWindow,
) (*AdmissionWindow, error) {
	if (native == nil) == (reference == nil) {
		return nil, errors.New(
			"admission window needs exactly one source population",
		)
	}
	if cpu == nil || cpu.Window != controller || !controller.valid() {
		return nil, errors.New(
			"admission CPU numerator and denominator use different windows",
		)
	}
	result := &AdmissionWindow{
		Window:       window,
		Counts:       map[string]AdmissionWindowCounts{},
		Complete:     true,
		WholeNodeCPU: cpu,
	}
	if native != nil {
		for _, event := range native.Events {
			if event.Name != "tx.admission.attempt" {
				continue
			}
			membership, err := model.Occurrence(
				event.EndUTC,
				event.EndUTC,
				window,
			)
			if err != nil {
				return nil, err
			}
			row := AdmissionWindowRow{
				Source:   event.Source,
				Sequence: event.Sequence,
				Complete: true, Membership: membership,
				Processed: 1,
				Outcome:   event.Outcome,
				Native:    &event,
			}
			if event.Outcome == "admitted" {
				row.Accepted = 1
			} else {
				row.NotAccepted = 1
			}
			result.Rows = append(result.Rows, row)
		}
	} else {
		result.Complete = reference.Totals.Complete
		for _, session := range reference.Sessions {
			for _, batch := range session.Batches {
				if !batch.Complete || batch.Processed == nil {
					result.Complete = false
					result.Rows = append(result.Rows, AdmissionWindowRow{Source: session.Source, Sequence: batch.Collected.Sequence, Thread: session.Thread, Membership: HostMembership{Location: "unqualified"}, Reference: &batch, Unavailable: "incomplete source admission batch"})
					continue
				}
				membership, err := model.Occurrence(batch.Processed.UTC, batch.Processed.UTC, window)
				if err != nil {
					return nil, err
				}
				accepted, rejected := uint64(len(batch.Accepted)), uint64(len(batch.NotAccepted))
				result.Rows = append(result.Rows, AdmissionWindowRow{Complete: true, Source: session.Source, Sequence: batch.Processed.Sequence, Thread: session.Thread, Membership: membership, Processed: accepted + rejected, Accepted: accepted, NotAccepted: rejected, Reference: &batch})
			}
		}
	}
	for _, row := range result.Rows {
		if row.Accepted > row.Processed ||
			row.NotAccepted != row.Processed-row.Accepted {
			return nil, errors.New(
				"admission window verdict membership does not reconcile",
			)
		}
		counts := result.Counts[row.Membership.Location]
		if counts.Outcomes == nil {
			counts.Outcomes = map[string]uint64{}
		}
		if row.Processed > math.MaxUint64-counts.Processed ||
			row.Accepted > math.MaxUint64-counts.Accepted ||
			row.NotAccepted > math.MaxUint64-counts.NotAccepted {
			return nil, errors.New("admission window counts overflow")
		}
		counts.Processed += row.Processed
		counts.Accepted += row.Accepted
		counts.NotAccepted += row.NotAccepted
		if row.Outcome != "" {
			counts.Outcomes[row.Outcome]++
		}
		result.Counts[row.Membership.Location] = counts
	}
	inside, boundary := result.Counts["inside"], result.Counts["boundary"]
	if boundary.Processed > math.MaxUint64-inside.Processed {
		return nil, errors.New("admission window denominator overflows")
	}
	index := CPUPerProcessed{
		ProcessedLower: inside.Processed,
		ProcessedUpper: inside.Processed + boundary.Processed,
	}
	switch {
	case !result.Complete:
		result.RatioUnavailable = "incomplete source admission population"
		index.Unavailable = result.RatioUnavailable
	case index.ProcessedUpper == 0:
		result.RatioUnavailable = "zero processed population"
		index.Unavailable = result.RatioUnavailable
	default:
		lower := cpu.LowerSeconds / float64(index.ProcessedUpper)
		index.LowerSeconds = &lower
		if index.ProcessedLower > 0 {
			upper := cpu.UpperSeconds / float64(index.ProcessedLower)
			index.UpperSeconds = &upper
		} else {
			index.Unavailable = "boundary population permits a zero denominator"
		}
		if boundary.Processed > 0 {
			result.RatioUnavailable = "boundary verdict population has uncertain membership"
		} else {
			ratio := float64(inside.NotAccepted) / float64(inside.Processed)
			result.NotAcceptedRatio = &ratio
		}
	}
	result.CPUPerProcessed = index
	ratioBounds, err := BoundAdmissionRatio(
		result.Rows,
		result.Complete,
	)
	if err != nil {
		return nil, err
	}
	result.NotAcceptedRatioBounds = &ratioBounds
	return result, nil
}
