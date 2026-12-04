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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"go.opentelemetry.io/otel/trace"
)

// NativeForgePhase retains the actual nested native interval, including failed
// and interrupted work. Durations of overlapping phases must not be summed.
type NativeForgePhase struct {
	Observation experiment.NativeObservation `json:"observation"`
	DurationNS  *int64                       `json:"duration_ns"`
	Unavailable string                       `json:"unavailable"`
}

// NativeForgeCandidate identifies every signed candidate, whether or not it
// was adopted. SigningKnown is false for a custom builder without a signing
// timestamp; the observation time is then not a signing-completion boundary.
type NativeForgeCandidate struct {
	Observation          experiment.NativeObservation  `json:"observation"`
	Number               uint64                        `json:"number,string"`
	Hash                 string                        `json:"hash"`
	Parent               string                        `json:"parent"`
	Slot                 uint64                        `json:"slot,string"`
	BlockNumber          uint64                        `json:"block_number,string"`
	SigningKnown         bool                          `json:"signing_known"`
	ParentCorrespondence string                        `json:"parent_correspondence"`
	SelfAdopted          *experiment.NativeObservation `json:"self_adopted"`
	Timings              []NativeForgeDelta            `json:"timings"`
}

// NativeForgeDelta names the actual native boundaries and source records used
// in one candidate measurement. Missing boundaries never become zero durations.
type NativeForgeDelta struct {
	Name         string  `json:"name"`
	FromSequence *uint64 `json:"from_sequence"`
	ToSequence   uint64  `json:"to_sequence"`
	DurationNS   *int64  `json:"duration_ns"`
	Unavailable  string  `json:"unavailable"`
}

// NativeForgeAttempt preserves all attempts, including refusals before the
// slot or credentials were available. Its phases remain native rather than
// being relabeled as consecutive reference-node acquisition stages.
type NativeForgeAttempt struct {
	Observation   experiment.NativeObservation `json:"observation"`
	ID            string                       `json:"id"`
	Slot          *uint64                      `json:"slot"`
	Pool          string                       `json:"pool"`
	Outcome       string                       `json:"outcome"`
	LeaderChecked bool                         `json:"leader_checked"`
	Leader        bool                         `json:"leader"`
	SignedCount   uint64                       `json:"signed_count"`
	Phases        []NativeForgePhase           `json:"phases"`
	Candidates    []NativeForgeCandidate       `json:"candidates"`
	SelfAdoption  *NativeForgeAdoption         `json:"self_adoption"`
}

// NativeForgeAdoption retains every candidate number matching an adopted hash.
// Identical signed headers can recur in separate build passes. An observation
// naming only that hash cannot distinguish which signing instance was adopted.
type NativeForgeAdoption struct {
	Observation experiment.NativeObservation `json:"observation"`
	Candidates  []uint64                     `json:"candidates"`
}

// NativeForgePrecomputation is work outside an attempt. Slot/parent describe
// its requested basis, not proof that an eventual attempt consumed its result.
type NativeForgePrecomputation struct {
	Observation experiment.NativeObservation `json:"observation"`
	ID          uint64                       `json:"id,string"`
	Slot        uint64                       `json:"slot,string"`
	Parent      string                       `json:"parent"`
	Outcome     string                       `json:"outcome"`
	Phases      []NativeForgePhase           `json:"phases"`
}

// NativeForgeAnalysis contains source-lifetime populations. Qualified slot and
// measurement-window joins are separate from this causal graph reconciliation.
type NativeForgeAnalysis struct {
	Attempts        []NativeForgeAttempt        `json:"attempts"`
	Precomputations []NativeForgePrecomputation `json:"precomputations"`
	Outcomes        map[string]uint64           `json:"outcomes"`
}

// NativeForgeReducer accepts exporter order, which need not be causal order.
// Its caller must verify native finalizers and recording durability separately.
type NativeForgeReducer struct {
	rows []experiment.NativeObservation
}

// Observe retains the attempt graph and independent precomputation graph.
// Legacy block.forge and publication spans belong to the block lifecycle, not
// to the population of attempts or signed candidates.
func (r *NativeForgeReducer) Observe(o experiment.NativeObservation) error {
	if !strings.HasPrefix(o.Name, "block.forge.") ||
		o.Name == "block.forge.publish" {
		return nil
	}
	if o.Source == "" || o.Sequence == 0 {
		return errors.New("forge observation lacks a source identity")
	}
	if _, err := forgeSpanKey(o.Source, o.Context); err != nil {
		return err
	}
	if o.Clock.Monotonic {
		if _, err := o.Clock.DurationNS(); err != nil {
			return err
		}
	}
	r.rows = append(r.rows, o)
	return nil
}

func forgeSpanKey(source string, raw json.RawMessage) (string, error) {
	var id struct {
		TraceID string `json:"TraceID"`
		SpanID  string `json:"SpanID"`
	}
	if err := json.Unmarshal(raw, &id); err != nil {
		return "", err
	}
	if _, err := trace.TraceIDFromHex(id.TraceID); err != nil {
		return "", errors.New("forge observation lacks a trace identity")
	}
	if _, err := trace.SpanIDFromHex(id.SpanID); err != nil {
		return "", errors.New("forge observation lacks a span identity")
	}
	return source + "/" + id.TraceID + "/" + id.SpanID, nil
}

func forgeAttemptKey(source, id string) string { return source + "/" + id }

func forgeHash(attrs map[string]json.RawMessage, key string) (string, error) {
	var hash string
	if err := nativeValue(attrs, key, &hash); err != nil {
		return "", err
	}
	b, err := hex.DecodeString(hash)
	if err != nil || len(b) != 32 || hash != strings.ToLower(hash) {
		return "", fmt.Errorf("forge observation lacks full %s", key)
	}
	return hash, nil
}

func forgeWithin(child, parent experiment.NativeObservation) error {
	if child.Source != parent.Source {
		return errors.New("forge edge crosses source lifetimes")
	}
	if !child.Clock.Monotonic || !parent.Clock.Monotonic {
		return nil
	}
	if child.Clock.OriginUTC == nil || parent.Clock.OriginUTC == nil ||
		!child.Clock.OriginUTC.Equal(*parent.Clock.OriginUTC) ||
		*child.Clock.StartNS < *parent.Clock.StartNS || *child.Clock.EndNS > *parent.Clock.EndNS {
		return errors.New("forge child lies outside its native parent interval")
	}
	return nil
}

func forgePhase(o experiment.NativeObservation) NativeForgePhase {
	p := NativeForgePhase{Observation: o}
	if d, err := o.Clock.DurationNS(); err == nil {
		p.DurationNS = &d
	} else {
		p.Unavailable = err.Error()
	}
	return p
}

// Finish rejects missing roots, cycles, reused identities, candidate gaps and
// contradictory attempt summaries before returning any population.
func (r *NativeForgeReducer) Finish() (*NativeForgeAnalysis, error) {
	result := &NativeForgeAnalysis{Outcomes: make(map[string]uint64)}
	rows := make(map[string]experiment.NativeObservation, len(r.rows))
	sequences := make(map[string]bool, len(r.rows))
	attempts := make(map[string]*NativeForgeAttempt)
	roots := make(map[string]string)
	precomputations := make(map[string]*NativeForgePrecomputation)
	preIDs := make(map[string]bool)
	for _, o := range r.rows {
		key, err := forgeSpanKey(o.Source, o.Context)
		if err != nil {
			return nil, err
		}
		seq := fmt.Sprintf("%s/%d", o.Source, o.Sequence)
		if _, exists := rows[key]; exists || sequences[seq] {
			return nil, errors.New("duplicate forge span or source sequence")
		}
		rows[key], sequences[seq] = o, true
		switch o.Name {
		case "block.forge.attempt":
			a, err := readForgeAttempt(o)
			if err != nil {
				return nil, err
			}
			id := forgeAttemptKey(o.Source, a.ID)
			if attempts[id] != nil || !strings.HasSuffix(key, "/"+a.ID) {
				return nil, errors.New(
					"forge attempt ID differs from its root span",
				)
			}
			attempts[id], roots[key] = a, id
		case "block.forge.leios.precompute":
			p, err := readForgePrecomputation(o)
			if err != nil {
				return nil, err
			}
			id := fmt.Sprintf("%s/%d", o.Source, p.ID)
			if preIDs[id] {
				return nil, errors.New(
					"duplicate native precomputation identity",
				)
			}
			preIDs[id], precomputations[key] = true, p
		}
	}
	// The source explicitly carries attempt IDs across the block-derived trace
	// boundary for signed/self-adopted observations. Phases instead use parents.
	selfAdoptions := make(map[string]map[string]experiment.NativeObservation)
	for _, o := range r.rows {
		switch o.Name {
		case "block.forge.attempt", "block.forge.leios.precompute":
			continue
		case "block.forge.signed", "block.forge.self_adopted":
			var id string
			if err := nativeValue(o.Attributes, "forge.attempt", &id); err != nil {
				return nil, err
			}
			key := forgeAttemptKey(o.Source, id)
			a := attempts[key]
			if a == nil {
				return nil, errors.New(
					"signed or self-adopted block lacks its native attempt",
				)
			}
			if err := forgeWithin(o, a.Observation); err != nil {
				return nil, err
			}
			if o.Name == "block.forge.signed" {
				c, err := readForgeCandidate(o, a.Slot)
				if err != nil {
					return nil, err
				}
				a.Candidates = append(a.Candidates, c)
			} else {
				hash, err := forgeHash(o.Attributes, "block.hash")
				if err != nil {
					return nil, err
				}
				if selfAdoptions[key] == nil {
					selfAdoptions[key] = make(map[string]experiment.NativeObservation)
				}
				if _, exists := selfAdoptions[key][hash]; exists {
					return nil, errors.New("repeated native self-adoption")
				}
				selfAdoptions[key][hash] = o
			}
		default:
			root, err := forgeGraphRoot(o, rows, roots, precomputations)
			if err != nil {
				return nil, err
			}
			if id, ok := roots[root]; ok {
				attempt := attempts[id]
				if attempt == nil {
					return nil, errors.New(
						"forge phase root lacks its retained attempt",
					)
				}
				attempt.Phases = append(attempt.Phases, forgePhase(o))
			} else {
				precomputation := precomputations[root]
				if precomputation == nil {
					return nil, errors.New("forge phase root lacks its retained precomputation")
				}
				precomputation.Phases = append(precomputation.Phases, forgePhase(o))
			}
		}
	}
	for key, a := range attempts {
		if err := finishForgeAttempt(a, selfAdoptions[key]); err != nil {
			return nil, err
		}
		result.Outcomes[a.Outcome]++
		result.Attempts = append(result.Attempts, *a)
	}
	for _, p := range precomputations {
		sortForgePhases(p.Phases)
		result.Precomputations = append(result.Precomputations, *p)
	}
	slices.SortFunc(result.Attempts, func(a, b NativeForgeAttempt) int {
		return compareForgeObservations(a.Observation, b.Observation)
	})
	slices.SortFunc(
		result.Precomputations,
		func(a, b NativeForgePrecomputation) int {
			return compareForgeObservations(a.Observation, b.Observation)
		},
	)
	return result, nil
}

func compareForgeObservations(a, b experiment.NativeObservation) int {
	if n := cmp.Compare(a.Source, b.Source); n != 0 {
		return n
	}
	return cmp.Compare(a.Sequence, b.Sequence)
}

func sortForgePhases(phases []NativeForgePhase) {
	slices.SortFunc(phases, func(a, b NativeForgePhase) int {
		return compareForgeObservations(a.Observation, b.Observation)
	})
}

func readForgeAttempt(
	o experiment.NativeObservation,
) (*NativeForgeAttempt, error) {
	a := &NativeForgeAttempt{Observation: o}
	for _, f := range []struct {
		key  string
		into any
	}{
		{"forge.attempt", &a.ID},
		{"forge.outcome", &a.Outcome},
		{"forge.leader_checked", &a.LeaderChecked},
		{"forge.leader", &a.Leader},
	} {
		if err := nativeValue(o.Attributes, f.key, f.into); err != nil {
			return nil, err
		}
	}
	var err error
	a.SignedCount, err = nativeUnsignedValue(o.Attributes, "forge.signed_count")
	if err != nil {
		return nil, err
	}
	if _, ok := o.Attributes["forge.slot"]; ok {
		slot, err := nativeUnsignedValue(o.Attributes, "forge.slot")
		if err != nil {
			return nil, err
		}
		a.Slot = &slot
	}
	if _, ok := o.Attributes["forge.pool"]; ok {
		if err := nativeValue(o.Attributes, "forge.pool", &a.Pool); err != nil {
			return nil, err
		}
		b, err := hex.DecodeString(a.Pool)
		if err != nil || len(b) != 28 {
			return nil, errors.New("invalid native forging pool identity")
		}
	}
	if !slices.Contains(
		[]string{
			"checker_panic",
			"error",
			"adopted",
			"signed_not_adopted",
			"not_leader",
			"refused",
		},
		a.Outcome,
	) ||
		a.Leader && !a.LeaderChecked ||
		a.SignedCount > 0 && (!a.Leader || a.Slot == nil) {
		return nil, errors.New("inconsistent native forge attempt summary")
	}
	return a, nil
}

func readForgeCandidate(
	o experiment.NativeObservation,
	slot *uint64,
) (NativeForgeCandidate, error) {
	c := NativeForgeCandidate{Observation: o}
	var err error
	if c.Hash, err = forgeHash(o.Attributes, "block.hash"); err != nil {
		return c, err
	}
	if err = nativeValue(o.Attributes, "block.parent", &c.Parent); err != nil {
		return c, err
	}
	if c.Parent != "" {
		if _, err = forgeHash(o.Attributes, "block.parent"); err != nil {
			return c, err
		}
	}
	if c.Number, err = nativeUnsignedValue(o.Attributes, "forge.candidate"); err != nil {
		return c, err
	}
	if c.Slot, err = nativeUnsignedValue(o.Attributes, "block.slot"); err != nil {
		return c, err
	}
	if c.BlockNumber, err = nativeUnsignedValue(o.Attributes, "block.number"); err != nil {
		return c, err
	}
	if err = nativeValue(o.Attributes, "forge.signing_time_known", &c.SigningKnown); err != nil {
		return c, err
	}
	if c.Number == 0 || slot == nil || c.Slot != *slot {
		return c, errors.New("signed candidate differs from its attempt slot")
	}
	return c, nil
}

func readForgePrecomputation(
	o experiment.NativeObservation,
) (*NativeForgePrecomputation, error) {
	p := &NativeForgePrecomputation{Observation: o}
	var err error
	if p.ID, err = nativeUnsignedValue(o.Attributes, "precompute.id"); err != nil {
		return nil, err
	}
	if p.Slot, err = nativeUnsignedValue(o.Attributes, "forge.slot"); err != nil {
		return nil, err
	}
	if err = nativeValue(o.Attributes, "block.parent", &p.Parent); err != nil {
		return nil, err
	}
	if p.Parent != "" {
		if _, err = forgeHash(o.Attributes, "block.parent"); err != nil {
			return nil, err
		}
	}
	if err = nativeValue(o.Attributes, "precompute.outcome", &p.Outcome); err != nil {
		return nil, err
	}
	if p.ID == 0 ||
		!slices.Contains(
			[]string{"cancelled", "failed", "empty", "ready"},
			p.Outcome,
		) {
		return nil, errors.New("invalid native precomputation summary")
	}
	return p, nil
}

func forgeGraphRoot(
	o experiment.NativeObservation,
	rows map[string]experiment.NativeObservation,
	attempts map[string]string,
	pre map[string]*NativeForgePrecomputation,
) (string, error) {
	seen := make(map[string]bool)
	for {
		key, err := forgeSpanKey(o.Source, o.Context)
		if err != nil {
			return "", err
		}
		if seen[key] {
			return "", errors.New("cycle in native forge phase graph")
		}
		seen[key] = true
		if _, ok := attempts[key]; ok {
			return key, nil
		}
		if pre[key] != nil {
			return key, nil
		}
		parentKey, err := forgeSpanKey(o.Source, o.Parent)
		if err != nil {
			return "", errors.New("forge phase lacks a valid native parent")
		}
		parent, ok := rows[parentKey]
		if !ok || parent.Name == "block.forge.signed" ||
			parent.Name == "block.forge.self_adopted" {
			return "", errors.New("forge phase lacks its native parent")
		}
		if err = forgeWithin(o, parent); err != nil {
			return "", err
		}
		o = parent
	}
}

func finishForgeAttempt(
	a *NativeForgeAttempt,
	adoptions map[string]experiment.NativeObservation,
) error {
	if uint64(len(a.Candidates)) != a.SignedCount {
		return fmt.Errorf(
			"native forge signed population differs from attempt summary: %s/%s declared %d, observed %d",
			a.Observation.Source,
			a.ID,
			a.SignedCount,
			len(a.Candidates),
		)
	}
	slices.SortFunc(
		a.Candidates,
		func(a, b NativeForgeCandidate) int { return cmp.Compare(a.Number, b.Number) },
	)
	checked := 0
	hashes := make(map[string]int)
	for _, c := range a.Candidates {
		hashes[c.Hash]++
	}
	matched := make(map[string]bool)
	for i := range a.Candidates {
		c := &a.Candidates[i]
		if c.Number != uint64(i)+1 {
			return errors.New("duplicate or missing signed candidate")
		}
		if o, ok := adoptions[c.Hash]; ok {
			var parent string
			if err := nativeValue(o.Attributes, "block.parent", &parent); err != nil {
				return err
			}
			c.ParentCorrespondence = "identical_native_parent"
			if parent != c.Parent {
				// The signing input uses null at origin; decoded PrevHash is
				// a fixed-size zero hash. No non-origin parent is substituted.
				if c.BlockNumber != 0 || c.Parent != "" ||
					parent != strings.Repeat("0", 64) {
					return errors.New(
						"self-adopted block differs from signed candidate parent",
					)
				}
				c.ParentCorrespondence = "signed_origin_null_decoded_zero_hash"
			}
			for _, field := range []struct {
				key  string
				want uint64
			}{
				{"block.slot", c.Slot}, {"block.number", c.BlockNumber},
			} {
				value, err := nativeUnsignedValue(o.Attributes, field.key)
				if err != nil || value != field.want {
					return errors.New(
						"self-adopted block differs from signed candidate position",
					)
				}
			}
			if c.SigningKnown && c.Observation.Clock.Monotonic &&
				o.Clock.Monotonic &&
				*o.Clock.StartNS < *c.Observation.Clock.StartNS {
				return errors.New("native self-adoption precedes known signing")
			}
			if hashes[c.Hash] == 1 {
				c.SelfAdopted = &o
			}
			if a.SelfAdoption == nil {
				a.SelfAdoption = &NativeForgeAdoption{Observation: o}
			}
			a.SelfAdoption.Candidates = append(
				a.SelfAdoption.Candidates,
				c.Number,
			)
			matched[c.Hash] = true
		}
		c.Timings = nativeCandidateTimings(a, c)
	}
	if len(matched) != len(adoptions) || len(matched) > 1 ||
		(a.Outcome == "adopted") != (len(matched) == 1) {
		return errors.New("native self-adoption differs from attempt outcome")
	}
	passes := make(map[uint64]bool)
	for _, p := range a.Phases {
		switch p.Observation.Name {
		case "block.forge.leader_check":
			checked++
			var leader, panic bool
			if err := nativeValue(p.Observation.Attributes, "forge.leader", &leader); err != nil {
				return err
			}
			if err := nativeValue(p.Observation.Attributes, "forge.checker_panic", &panic); err != nil {
				return err
			}
			if leader != a.Leader || panic != (a.Outcome == "checker_panic") {
				return errors.New(
					"native leadership outcome differs from attempt",
				)
			}
		case "block.forge.build_pass":
			n, err := nativeUnsignedValue(
				p.Observation.Attributes,
				"forge.build_pass",
			)
			if err != nil {
				return err
			}
			if n == 0 || passes[n] {
				return errors.New("invalid native build-pass population")
			}
			passes[n] = true
		}
	}
	if checked > 1 || a.LeaderChecked != (checked == 1) {
		return errors.New(
			"native leadership-check population differs from attempt",
		)
	}
	for n := uint64(1); n <= uint64(len(passes)); n++ {
		if !passes[n] {
			return errors.New("missing native build pass")
		}
	}
	if a.Outcome == "checker_panic" &&
		(!a.LeaderChecked || a.Leader || a.SignedCount != 0) ||
		a.Outcome == "signed_not_adopted" && a.SignedCount == 0 ||
		a.Outcome == "not_leader" &&
			(!a.LeaderChecked || a.Leader || a.SignedCount != 0) ||
		a.Outcome == "refused" &&
			(a.SignedCount != 0 || a.LeaderChecked && !a.Leader) {
		return errors.New(
			"native forge outcome contradicts signed or leadership population",
		)
	}
	sortForgePhases(a.Phases)
	return nil
}

func nativeCandidateTimings(
	a *NativeForgeAttempt,
	c *NativeForgeCandidate,
) []NativeForgeDelta {
	result := make([]NativeForgeDelta, 0, 3)
	for _, name := range []string{"attempt_start_to_signed", "leadership_check_end_to_signed", "mempool_snapshot_end_to_signed"} {
		d := NativeForgeDelta{Name: name, ToSequence: c.Observation.Sequence}
		if !c.SigningKnown {
			d.Unavailable = "builder did not supply a signing instant"
			result = append(result, d)
			continue
		}
		if !c.Observation.Clock.Monotonic {
			d.Unavailable = "native signing clock is unavailable"
			result = append(result, d)
			continue
		}
		var from *experiment.NativeObservation
		switch name {
		case "attempt_start_to_signed":
			from = &a.Observation
		case "leadership_check_end_to_signed":
			for _, p := range a.Phases {
				if p.Observation.Name == "block.forge.leader_check" {
					observation := p.Observation
					from = &observation
				}
			}
		default:
			var pass *NativeForgePhase
			ambiguous := false
			for _, p := range a.Phases {
				if p.Observation.Name != "block.forge.build_pass" ||
					!p.Observation.Clock.Monotonic ||
					*p.Observation.Clock.StartNS > *c.Observation.Clock.StartNS ||
					*p.Observation.Clock.EndNS < *c.Observation.Clock.StartNS {
					continue
				}
				if pass != nil {
					ambiguous = true
					break
				}
				matched := p
				pass = &matched
			}
			if ambiguous {
				d.Unavailable = "signing instant matches multiple native build passes"
				result = append(result, d)
				continue
			}
			if pass != nil {
				// A retry can take a new snapshot. Retain only a completed
				// snapshot in this candidate's uniquely identified build pass.
				for _, p := range a.Phases {
					if p.Observation.Name != "block.forge.mempool_snapshot" ||
						!p.Observation.Clock.Monotonic ||
						*p.Observation.Clock.StartNS < *pass.Observation.Clock.StartNS ||
						*p.Observation.Clock.EndNS > *pass.Observation.Clock.EndNS ||
						*p.Observation.Clock.EndNS > *c.Observation.Clock.StartNS {
						continue
					}
					if from != nil {
						ambiguous = true
						break
					}
					observation := p.Observation
					from = &observation
				}
			}
			if ambiguous {
				d.Unavailable = "candidate build pass contains multiple native snapshots"
				result = append(result, d)
				continue
			}
		}
		if from == nil || !from.Clock.Monotonic {
			d.Unavailable = "matching native start boundary is unavailable"
		} else {
			start := *from.Clock.EndNS
			if name == "attempt_start_to_signed" {
				start = *from.Clock.StartNS
			}
			end := *c.Observation.Clock.StartNS
			interval := experiment.NativeClock{Recorded: true, Monotonic: true, OriginUTC: from.Clock.OriginUTC, StartNS: &start, EndNS: &end}
			if elapsed, err := interval.DurationNS(); err == nil {
				sequence := from.Sequence
				d.FromSequence, d.DurationNS = &sequence, &elapsed
			} else {
				d.Unavailable = err.Error()
			}
		}
		result = append(result, d)
	}
	return result
}
