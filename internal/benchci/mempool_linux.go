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
	"encoding/hex"
	"errors"
	"slices"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// NativeMempoolPoint is the post-mutation state captured under the pool lock.
// CommonBytes counts standalone transaction CBOR. RetainedBytes remains the
// implementation's separate admission-capacity accounting; neither is RSS.
type NativeMempoolPoint struct {
	Source              string                 `json:"source"`
	ObservationSequence uint64                 `json:"observation_sequence"`
	Pool                uint64                 `json:"pool,string"`
	Sequence            uint64                 `json:"sequence,string"`
	Cause               string                 `json:"cause"`
	Hashes              []string               `json:"hashes"`
	Included            []string               `json:"included"`
	Invalidated         []string               `json:"invalidated"`
	Count               uint64                 `json:"count"`
	CommonBytes         uint64                 `json:"common_bytes"`
	RetainedBytes       uint64                 `json:"retained_bytes"`
	Clock               experiment.NativeClock `json:"clock"`
}

func validNativeTxHash(hash string) bool {
	if hash == "" {
		return true
	}
	raw, err := hex.DecodeString(hash)
	return err == nil && len(raw) == 32
}

func reduceNativeMempoolPoint(o experiment.NativeObservation) (NativeMempoolPoint, error) {
	var p NativeMempoolPoint
	if o.Source == "" || o.Sequence == 0 {
		return p, errors.New("mempool point lacks a source identity")
	}
	p.Source, p.ObservationSequence, p.Clock = o.Source, o.Sequence, o.Clock
	if p.Clock.Monotonic {
		duration, err := p.Clock.DurationNS()
		if err != nil || duration != 0 {
			return p, errors.New("atomic mempool state lacks its native instant")
		}
	}
	a := o.Attributes
	var err error
	p.Pool, err = nativeUnsignedValue(a, "mempool.id")
	if err != nil {
		return p, err
	}
	p.Sequence, err = nativeUnsignedValue(a, "mempool.mutation.sequence")
	if err != nil {
		return p, err
	}
	if err = nativeValue(a, "mempool.mutation.cause", &p.Cause); err != nil {
		return p, err
	}
	if p.Pool == 0 || p.Sequence == 0 ||
		!slices.Contains(
			[]string{
				"admitted",
				"revalidation",
				"reset",
				"expired",
				"expiry_invalidated_descendant",
				"manual",
				"invalidated_descendant",
				"included",
				"capacity_evicted",
				"capacity_invalidated_descendant",
			},
			p.Cause,
		) {
		return p, errors.New("invalid mempool mutation identity or cause")
	}
	for _, field := range []struct {
		key  string
		into *uint64
	}{
		{"mempool.count", &p.Count}, {"mempool.transaction_cbor_bytes", &p.CommonBytes}, {"mempool.retained_bytes", &p.RetainedBytes},
	} {
		if *field.into, err = nativeCountValue(a, field.key); err != nil {
			return p, err
		}
	}
	if (p.Count == 0) != (p.CommonBytes == 0) || p.CommonBytes < p.Count ||
		p.RetainedBytes < p.CommonBytes ||
		p.Count == 0 && p.RetainedBytes != 0 {
		return p, errors.New("invalid common or retained mempool occupancy")
	}
	var unclassified []string
	for _, field := range []struct {
		key  string
		into *[]string
	}{
		{"mempool.mutation.tx_ids", &p.Hashes}, {"mempool.mutation.included_ids", &p.Included}, {"mempool.mutation.invalidated_ids", &p.Invalidated}, {"mempool.mutation.unclassified_ids", &unclassified},
	} {
		if err = nativeValue(a, field.key, field.into); err != nil {
			return p, err
		}
	}
	if len(unclassified) != 0 {
		return p, errors.New("unclassified native mempool removal")
	}
	sets := make(map[string]bool)
	for _, hash := range p.Hashes {
		if hash == "" || !validNativeTxHash(hash) || sets[hash] {
			return p, errors.New("invalid or repeated mutation transaction identity")
		}
		sets[hash] = true
	}
	if p.Cause == "admitted" && (len(p.Hashes) != 1 || p.Count == 0) ||
		p.Cause == "reset" && p.Count != 0 {
		return p, errors.New("mempool mutation disagrees with its atomic state")
	}
	classified := make(map[string]bool)
	for _, hash := range append(slices.Clone(p.Included), p.Invalidated...) {
		if !sets[hash] || classified[hash] {
			return p, errors.New(
				"mempool removal classification has missing or repeated membership",
			)
		}
		classified[hash] = true
	}
	if p.Cause == "revalidation" {
		if len(classified) != len(sets) {
			return p, errors.New("revalidation removal lacks a ledger classification")
		}
	} else if len(classified) != 0 {
		return p, errors.New("non-revalidation mutation carries borrowed classifications")
	}
	return p, nil
}

func reconcileNativeMempool(points []NativeMempoolPoint) ([]NativeMempoolPoint, error) {
	result := slices.Clone(points)
	slices.SortFunc(result, func(a, b NativeMempoolPoint) int {
		if n := cmp.Compare(a.Source, b.Source); n != 0 {
			return n
		}
		if n := cmp.Compare(a.Pool, b.Pool); n != 0 {
			return n
		}
		return cmp.Compare(a.Sequence, b.Sequence)
	})
	var previous *NativeMempoolPoint
	for i := range result {
		point := &result[i]
		if previous == nil || previous.Source != point.Source || previous.Pool != point.Pool {
			if point.Sequence != 1 {
				return nil, errors.New("mempool history lacks its first atomic mutation")
			}
		} else {
			if point.Sequence != previous.Sequence+1 {
				return nil, errors.New("mempool mutation sequence gap or duplicate")
			}
			if point.Clock.Monotonic && previous.Clock.Monotonic {
				if _, err := point.Clock.DurationNS(); err != nil {
					return nil, err
				}
				if _, err := previous.Clock.DurationNS(); err != nil {
					return nil, err
				}
				if !point.Clock.OriginUTC.Equal(*previous.Clock.OriginUTC) || *point.Clock.StartNS < *previous.Clock.StartNS {
					return nil, errors.New("atomic mutation order contradicts its native clock")
				}
			}
		}
		previous = point
	}
	return result, nil
}
