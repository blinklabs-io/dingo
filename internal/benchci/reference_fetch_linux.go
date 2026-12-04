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
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// ReferenceFetchReceipt preserves the native typed-block handler-entry clock
// read before header/body matching and storage. CompletedBlockFetch itself is
// logged after those operations. Delay bounds include binary64 rounding; the
// corpus supplies identity and ancestry, never a substitute node timestamp.
type ReferenceFetchReceipt struct {
	CausalHost            *HostMembership                `json:"causal_host"`
	CombinedHost          *HostMembership                `json:"combined_host"`
	CausalRequestSequence *uint64                        `json:"causal_request_sequence"`
	CausalUnavailable     string                         `json:"causal_unavailable"`
	Observation           ReferenceObservation           `json:"observation"`
	Boundary              string                         `json:"boundary"`
	Header                *experiment.RecordedBodyHeader `json:"verified_header"`
	ClockJournalSequence  uint64                         `json:"clock_journal_sequence"`
	DelaySeconds          json.RawMessage                `json:"delay_seconds"`
	DelayLowerNS          *int64                         `json:"delay_lower_ns"`
	DelayUpperNS          *int64                         `json:"delay_upper_ns"`
	WallEarliest          *time.Time                     `json:"wall_earliest"`
	WallLatest            *time.Time                     `json:"wall_latest"`
	Host                  *HostMembership                `json:"host"`
	Unavailable           string                         `json:"unavailable"`
	HostUnavailable       string                         `json:"host_unavailable"`
}

// FetchBodyGraph contains only independently decoded and digest-verified body
// headers. Two different branches may share a slot or block number; full hashes
// and actual parent links decide membership.
type FetchBodyGraph struct {
	headers map[string]experiment.RecordedBodyHeader
}

// Add retains one verified body identity without collapsing duplicate-number
// Byron epoch-boundary blocks. Callers must verify the corpus receipt first.
func (g *FetchBodyGraph) Add(header experiment.RecordedBodyHeader) error {
	if len(header.Hash) != 32 || len(header.Parent) != 32 {
		return errors.New("fetch corpus lacks full header or parent identity")
	}
	if g.headers == nil {
		g.headers = map[string]experiment.RecordedBodyHeader{}
	}
	key := hex.EncodeToString(header.Hash)
	if previous, ok := g.headers[key]; ok &&
		!reflect.DeepEqual(previous, header) {
		return errors.New("fetch corpus has contradictory full-hash identities")
	}
	header.Hash = append([]byte(nil), header.Hash...)
	header.Parent = append([]byte(nil), header.Parent...)
	g.headers[key] = header
	return nil
}

func (g *FetchBodyGraph) ancestor(hash string, clock RecordedSlotClock) bool {
	if len(clock.Point.Hash) != 32 {
		return false
	}
	current := hex.EncodeToString(clock.Point.Hash)
	seen := map[string]bool{}
	var child *experiment.RecordedBodyHeader
	for {
		h, ok := g.headers[current]
		if !ok || seen[current] {
			return false
		}
		seen[current] = true
		if child == nil && h.Slot != clock.Point.Slot {
			return false
		}
		if child != nil && (h.Slot > child.Slot || h.Number > child.Number) {
			return false
		}
		if current == hash {
			return true
		}
		child = &h
		current = hex.EncodeToString(h.Parent)
	}
}

// roundedReferenceSeconds encloses every exact delay that can round to the
// formatter's Double. Parsing the shortest JSON decimal as an exact rational
// would discard the earlier realToFrac rounding. Midpoints are inclusive to
// conservatively retain both tie cases.
func roundedReferenceSeconds(raw json.RawMessage) (*big.Rat, *big.Rat, error) {
	if len(raw) == 0 || len(raw) > 128 {
		return nil, nil, errors.New("invalid reference delay numeric budget")
	}
	if err := validateReferenceValue(raw, "number"); err != nil {
		return nil, nil, err
	}
	value, err := strconv.ParseFloat(string(raw), 64)
	if err != nil || math.IsInf(value, 0) || math.IsNaN(value) || value < 0 {
		return nil, nil, errors.New("invalid reference binary64 delay")
	}
	if value == 0 {
		mantissa := string(raw)
		if exponent := strings.IndexAny(mantissa, "eE"); exponent >= 0 {
			mantissa = mantissa[:exponent]
		}
		if strings.ContainsAny(mantissa, "123456789") {
			return nil, nil, errors.New("reference delay underflows binary64")
		}
	}
	previous, next := math.Nextafter(
		value,
		math.Inf(-1),
	), math.Nextafter(
		value,
		math.Inf(1),
	)
	if math.IsInf(next, 0) {
		return nil, nil, errors.New("reference delay rounding overflows")
	}
	center := new(big.Rat).SetFloat64(value)
	low := new(big.Rat).Add(new(big.Rat).SetFloat64(previous), center)
	low.Quo(low, big.NewRat(2, 1))
	if low.Sign() < 0 {
		low.SetInt64(0)
	}
	high := new(big.Rat).Add(center, new(big.Rat).SetFloat64(next))
	high.Quo(high, big.NewRat(2, 1))
	return low, high, nil
}

func fetchNanosecondsBounds(low, high *big.Rat) (int64, int64, error) {
	lower, upper := new(big.Int), new(big.Int)
	a := new(big.Rat).Mul(low, big.NewRat(1_000_000_000, 1))
	b := new(big.Rat).Mul(high, big.NewRat(1_000_000_000, 1))
	remainder := new(big.Int)
	lower.QuoRem(a.Num(), a.Denom(), remainder)
	if remainder.Sign() < 0 {
		lower.Sub(lower, big.NewInt(1))
	}
	upper.QuoRem(b.Num(), b.Denom(), remainder)
	if remainder.Sign() > 0 {
		upper.Add(upper, big.NewInt(1))
	}
	if !lower.IsInt64() || !upper.IsInt64() {
		return 0, 0, errors.New(
			"reference fetch duration exceeds nanosecond range",
		)
	}
	return lower.Int64(), upper.Int64(), nil
}

// ReduceReferenceFetchReceipts resolves slot calendar geometry only from an
// acquired descendant on the verified body ancestry. Fork-dependent histories
// cannot be substituted by the most recent query or by matching slot numbers.
// Same-host qualification is optional and never establishes absolute UTC.
func ReduceReferenceFetchReceipts(
	observations []ReferenceObservation,
	clocks []RecordedSlotClock,
	graph FetchBodyGraph,
	model *HostClockModel,
	window *HostWindow,
) ([]ReferenceFetchReceipt, error) {
	var rows []ReferenceFetchReceipt
	var source string
	var generation, sequence uint64
	for _, o := range observations {
		if o.Namespace != "BlockFetch.Client.CompletedBlockFetch" {
			continue
		}
		if o.Source == "" || o.Generation == 0 || o.Sequence == 0 ||
			o.UTC.IsZero() ||
			source != "" &&
				(o.Source != source || o.Generation != generation || o.Sequence <= sequence) {
			return nil, errors.New(
				"reference fetch receipts cross source lifetime or order",
			)
		}
		source, generation, sequence = o.Source, o.Generation, o.Sequence
		row := ReferenceFetchReceipt{
			Observation: o,
			Boundary:    "typed_block_handler_entry",
		}
		var hash string
		if err := json.Unmarshal(o.Fields["block"], &hash); err != nil ||
			!referenceHash(hash) {
			return nil, errors.New(
				"reference fetch receipt lacks full block hash",
			)
		}
		delay, present := o.Fields["delay"]
		if !present {
			row.Unavailable = "native handler-entry delay was not reported"
			rows = append(rows, row)
			continue
		}
		low, high, err := roundedReferenceSeconds(delay)
		if err != nil {
			return nil, err
		}
		row.DelaySeconds = append(json.RawMessage(nil), delay...)
		lo, hi, err := fetchNanosecondsBounds(low, high)
		if err != nil {
			return nil, err
		}
		row.DelayLowerNS, row.DelayUpperNS = &lo, &hi
		header, ok := graph.headers[hash]
		if !ok {
			row.Unavailable = "verified body identity and ancestry were not recorded"
			rows = append(rows, row)
			continue
		}
		row.Header = &header
		var start *SlotStartBounds
		for _, clock := range clocks {
			if clock.Source != o.Source || clock.Generation != o.Generation ||
				!graph.ancestor(hash, clock) {
				continue
			}
			boundary, err := clock.Schedule.SlotStart(header.Slot)
			if err != nil {
				continue
			}
			if start != nil &&
				(!start.Earliest.Equal(boundary.Earliest) || !start.Latest.Equal(boundary.Latest)) {
				return nil, errors.New(
					"reference fetch has contradictory ancestor clock geometry",
				)
			}
			start = &boundary
			row.ClockJournalSequence = clock.JournalSequence
		}
		if start == nil {
			row.Unavailable = "no acquired clock on the verified block ancestry"
			rows = append(rows, row)
			continue
		}
		// Add with arbitrary precision before converting back to time.Time.
		wallLo := new(
			big.Int,
		).Add(big.NewInt(start.Earliest.UnixNano()), big.NewInt(lo))
		wallHi := new(
			big.Int,
		).Add(big.NewInt(start.Latest.UnixNano()), big.NewInt(hi))
		if !wallLo.IsInt64() || !wallHi.IsInt64() {
			return nil, errors.New("reference fetch wall coordinate overflows")
		}
		earliest, latest := time.Unix(0, wallLo.Int64()).
			UTC(),
			time.Unix(0, wallHi.Int64()).
				UTC()
		if earliest.After(o.UTC) {
			return nil, errors.New(
				"reference fetch handler entry follows its completion log",
			)
		}
		row.WallEarliest, row.WallLatest = &earliest, &latest
		if model == nil || window == nil {
			row.HostUnavailable = "paired common-host clock was not qualified"
		} else {
			occurrence, err := model.Occurrence(earliest, latest, *window)
			if err != nil {
				row.HostUnavailable = err.Error()
			} else {
				row.Host = &occurrence
			}
		}
		rows = append(rows, row)
	}
	return rows, nil
}
