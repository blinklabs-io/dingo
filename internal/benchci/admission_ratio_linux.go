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
	"cmp"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
)

// AdmissionRatioFraction preserves an attainable ratio as integer populations.
// BoundaryMembers identifies the optional complete batches used at this bound.
type AdmissionRatioFraction struct {
	NotAccepted     uint64   `json:"not_accepted"`
	Processed       uint64   `json:"processed"`
	BoundaryMembers []string `json:"boundary_members"`
}

// AdmissionRatioBounds bounds the not-accepted/processed ratio across all
// possible complete boundary-batch memberships. A possibly empty denominator or
// incomplete source has no finite ratio, rather than an invented zero.
type AdmissionRatioBounds struct {
	ProcessedLower uint64                  `json:"processed_lower"`
	ProcessedUpper *uint64                 `json:"processed_upper"`
	Lower          *AdmissionRatioFraction `json:"lower"`
	Upper          *AdmissionRatioFraction `json:"upper"`
	Unavailable    string                  `json:"unavailable"`
}

func compareAdmissionFraction(a, b AdmissionRatioFraction) int {
	ah, al := bits.Mul64(a.NotAccepted, b.Processed)
	bh, bl := bits.Mul64(b.NotAccepted, a.Processed)
	return cmp.Or(cmp.Compare(ah, bh), cmp.Compare(al, bl))
}

// BoundAdmissionRatio keeps each optional batch atomic. Extremal
// weighted averages occur at prefixes ordered by the batches' own ratios;
// checking every prefix avoids exponential subset enumeration. Exact 128-bit
// cross products preserve ordering even when uint64 multiplication overflows.
func BoundAdmissionRatio(
	rows []AdmissionWindowRow,
	complete bool,
) (AdmissionRatioBounds, error) {
	var result AdmissionRatioBounds
	mandatory := AdmissionRatioFraction{}
	optional := []AdmissionRatioFraction{}
	seen := map[string]bool{}
	add := func(to *AdmissionRatioFraction, row AdmissionRatioFraction) error {
		if row.Processed > math.MaxUint64-to.Processed ||
			row.NotAccepted > math.MaxUint64-to.NotAccepted {
			return errors.New("admission ratio population overflows")
		}
		to.Processed += row.Processed
		to.NotAccepted += row.NotAccepted
		return nil
	}
	total := AdmissionRatioFraction{}
	for _, row := range rows {
		if !row.Complete {
			complete = false
			continue
		}
		if row.Accepted > row.Processed ||
			row.NotAccepted != row.Processed-row.Accepted {
			return result, errors.New(
				"admission ratio verdict membership does not reconcile",
			)
		}
		id := fmt.Sprintf("%q/%q/%d", row.Source, row.Thread, row.Sequence)
		if row.Source == "" || row.Sequence == 0 || seen[id] {
			return result, errors.New(
				"admission ratio lacks distinct source batch identities",
			)
		}
		seen[id] = true
		value := AdmissionRatioFraction{
			NotAccepted: row.NotAccepted,
			Processed:   row.Processed,
		}
		switch row.Membership.Location {
		case "inside":
			if err := add(&mandatory, value); err != nil {
				return result, err
			}
			if err := add(&total, value); err != nil {
				return result, err
			}
		case "boundary":
			if err := add(&total, value); err != nil {
				return result, err
			}
			if row.Processed > 0 {
				value.BoundaryMembers = []string{id}
				optional = append(optional, value)
			}
		case "before", "after":
		case "unqualified":
			complete = false
		default:
			return result, errors.New(
				"admission ratio has unknown window membership",
			)
		}
	}
	result.ProcessedLower = mandatory.Processed
	if !complete {
		result.Unavailable = "incomplete source admission population"
		return result, nil
	}
	upperPopulation := total.Processed
	result.ProcessedUpper = &upperPopulation
	if mandatory.Processed == 0 {
		result.Unavailable = "window may contain zero processed transactions"
		return result, nil
	}
	slices.SortFunc(optional, compareAdmissionFraction)
	extremum := func(reverse bool) AdmissionRatioFraction {
		current, best := mandatory, mandatory
		bestPrefix := 0
		for i := range optional {
			index := i
			if reverse {
				index = len(optional) - 1 - i
			}
			row := optional[index]
			current.Processed += row.Processed
			current.NotAccepted += row.NotAccepted
			current.BoundaryMembers = append(
				current.BoundaryMembers,
				row.BoundaryMembers[0],
			)
			order := compareAdmissionFraction(current, best)
			if !reverse && order < 0 || reverse && order > 0 {
				best = current
				bestPrefix = len(current.BoundaryMembers)
			}
		}
		if bestPrefix > 0 {
			best.BoundaryMembers = slices.Clone(
				current.BoundaryMembers[:bestPrefix],
			)
		} else {
			best.BoundaryMembers = nil
		}
		return best
	}
	lower, upper := extremum(false), extremum(true)
	result.Lower, result.Upper = &lower, &upper
	return result, nil
}
