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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

var nativeAdmissionOutcomes = []string{
	"admitted", "duplicate", "already_applied", "invalid", "capacity",
	"transient", "infrastructure", "cancelled", "unclassified",
}

// NativeAdmissionGroupCounts retains both insertion effects and final handling
// results. They can differ when an insertion survives a retry or cancellation.
type NativeAdmissionGroupCounts struct {
	Size      uint64            `json:"size"`
	Completed uint64            `json:"completed"`
	Calls     uint64            `json:"calls"`
	Members   []string          `json:"members"`
	Effects   map[string]uint64 `json:"effects"`
	Terminal  map[string]uint64 `json:"terminal"`
}

// NativeAdmissionEvent preserves distinct logical, service, pool and validation
// populations. IDs are local to Source; zero Call identifies a direct pool call.
// Clock availability is independent of whether its counters can be reconciled.
type NativeAdmissionEvent struct {
	StartUTC    time.Time                   `json:"start_utc"`
	EndUTC      time.Time                   `json:"end_utc"`
	Name        string                      `json:"name"`
	Source      string                      `json:"source"`
	Sequence    uint64                      `json:"sequence"`
	Group       uint64                      `json:"group,string"`
	Submission  uint64                      `json:"submission,string"`
	Call        uint64                      `json:"call,string"`
	Attempt     uint64                      `json:"attempt,string"`
	Validation  uint64                      `json:"validation,string"`
	Session     uint64                      `json:"session,string"`
	Reply       uint64                      `json:"reply,string"`
	Protocol    string                      `json:"protocol"`
	Peer        string                      `json:"peer"`
	Hash        string                      `json:"hash"`
	Outcome     string                      `json:"outcome"`
	Terminal    string                      `json:"terminal"`
	Effect      string                      `json:"effect"`
	Pool        uint64                      `json:"pool,string"`
	Mutation    uint64                      `json:"mutation,string"`
	Calls       uint64                      `json:"calls"`
	Retries     uint64                      `json:"retries"`
	Validations uint64                      `json:"validations"`
	Clock       experiment.NativeClock      `json:"clock"`
	GroupCounts *NativeAdmissionGroupCounts `json:"group_counts"`
}

// NativeAdmissionTotals counts submitted group members, not wire offers or
// distinct ledger IDs. NotAdded includes every non-insertion disposition;
// validation rejection and cancellation remain separately named populations.
type NativeAdmissionTotals struct {
	Submitted             uint64            `json:"submitted"`
	Admitted              uint64            `json:"admitted"`
	NotAdded              uint64            `json:"not_added"`
	Calls                 uint64            `json:"calls"`
	PoolAttempts          uint64            `json:"pool_attempts"`
	ValidationAttempts    uint64            `json:"validation_attempts"`
	PoolInvalidRejections uint64            `json:"pool_invalid_rejections"`
	Effects               map[string]uint64 `json:"effects"`
	Terminal              map[string]uint64 `json:"terminal"`
	NotAddedRatio         *float64          `json:"not_added_ratio"`
}

// NativeAdmissionAnalysis retains reconciled source-lifetime rows. Selection by
// benchmark window and alignment with CPU counters require separate clock joins.
type NativeAdmissionAnalysis struct {
	Events []NativeAdmissionEvent `json:"events"`
	Pools  []NativeMempoolPoint   `json:"pools"`
	Totals NativeAdmissionTotals  `json:"totals"`
}

// NativeAdmissionReducer accepts exporter order, which can differ from native
// occurrence order. Finish reconciles all declared populations and references.
// Source finalizers and recording durability must also be checked by its caller.
type NativeAdmissionReducer struct {
	events []NativeAdmissionEvent
	pools  []NativeMempoolPoint
}

func nativeCountValue(
	attrs map[string]json.RawMessage,
	key string,
) (uint64, error) {
	var value uint64
	err := nativeValue(attrs, key, &value)
	return value, err
}

func validAdmissionOutcome(value string) bool {
	return value != "unclassified" &&
		slices.Contains(nativeAdmissionOutcomes, value)
}

// Observe reads only admission and atomic mempool observations.
func (r *NativeAdmissionReducer) Observe(o experiment.NativeObservation) error {
	if o.Name == "mempool.mutation" {
		point, err := reduceNativeMempoolPoint(o)
		if err != nil {
			return err
		}
		r.pools = append(r.pools, point)
		return nil
	}
	if !strings.HasPrefix(o.Name, "tx.admission.") {
		return nil
	}
	e := NativeAdmissionEvent{
		Name:     o.Name,
		Source:   o.Source,
		Sequence: o.Sequence,
		Clock:    o.Clock,
		StartUTC: o.StartUTC,
		EndUTC:   o.EndUTC,
	}
	if e.Clock.Monotonic {
		if _, err := e.Clock.DurationNS(); err != nil {
			return err
		}
	}
	if e.Source == "" || e.Sequence == 0 {
		return errors.New("admission observation lacks a source identity")
	}
	a := o.Attributes
	var err error
	for _, field := range []struct {
		key  string
		into *uint64
	}{
		{"admission.group", &e.Group}, {"protocol.session", &e.Session}, {"tx.reply_group", &e.Reply},
	} {
		if *field.into, err = nativeUnsignedValue(a, field.key); err != nil {
			return err
		}
	}
	for _, field := range []struct {
		key  string
		into *string
	}{
		{"admission.protocol", &e.Protocol}, {"peer.connection_id", &e.Peer},
	} {
		if err = nativeValue(a, field.key, field.into); err != nil {
			return err
		}
	}
	if e.Group == 0 || e.Protocol == "" {
		return errors.New("invalid admission group identity")
	}
	if o.Name == "tx.admission.group" {
		g := &NativeAdmissionGroupCounts{
			Effects:  make(map[string]uint64),
			Terminal: make(map[string]uint64),
		}
		for _, field := range []struct {
			key  string
			into *uint64
		}{
			{"admission.group.size", &g.Size}, {"admission.group.completed", &g.Completed}, {"admission.group.calls", &g.Calls},
		} {
			if *field.into, err = nativeCountValue(a, field.key); err != nil {
				return err
			}
		}
		if err = nativeValue(a, "admission.group.tx_ids", &g.Members); err != nil {
			return err
		}
		if uint64(len(g.Members)) != g.Size || g.Completed != g.Size {
			return errors.New("incomplete admission group membership")
		}
		for _, hash := range g.Members {
			if !validNativeTxHash(hash) {
				return errors.New("invalid full admission member hash")
			}
		}
		for _, outcome := range nativeAdmissionOutcomes {
			g.Effects[outcome], err = nativeCountValue(
				a,
				"admission.group."+outcome,
			)
			if err != nil {
				return err
			}
			g.Terminal[outcome], err = nativeCountValue(
				a,
				"admission.group.terminal."+outcome,
			)
			if err != nil {
				return err
			}
		}
		e.GroupCounts = g
	} else {
		e.Submission, err = nativeUnsignedValue(a, "admission.submission")
		if err != nil {
			return err
		}
		if err = nativeValue(a, "tx.hash", &e.Hash); err != nil {
			return err
		}
		if err = nativeValue(a, "admission.outcome", &e.Outcome); err != nil {
			return err
		}
		if e.Submission == 0 || !validNativeTxHash(e.Hash) || (!validAdmissionOutcome(e.Outcome) && (o.Name != "tx.admission.validation_attempt" || e.Outcome != "completed")) {
			return errors.New("invalid admission submission or disposition")
		}
		switch o.Name {
		case "tx.admission.submission":
			if err = nativeValue(a, "admission.terminal_status", &e.Terminal); err != nil {
				return err
			}
			if !validAdmissionOutcome(e.Terminal) {
				return errors.New("unclassified admission terminal status")
			}
			e.Calls, err = nativeCountValue(a, "admission.calls")
			if err != nil {
				return err
			}
			e.Retries, err = nativeCountValue(a, "admission.retries")
			if err != nil {
				return err
			}
			if e.Retries != e.Calls-min(e.Calls, 1) {
				return errors.New("admission retry count differs from calls")
			}
		case "tx.admission.call", "tx.admission.attempt", "tx.admission.validation_attempt":
			e.Call, err = nativeUnsignedValue(a, "admission.call")
			if err != nil {
				return err
			}
			if o.Name == "tx.admission.call" {
				if e.Call == 0 {
					return errors.New("runtime admission call has no identity")
				}
				break
			}
			e.Attempt, err = nativeUnsignedValue(a, "admission.attempt")
			if err != nil {
				return err
			}
			e.Pool, err = nativeUnsignedValue(a, "mempool.id")
			if err != nil {
				return err
			}
			if err = nativeValue(a, "admission.effect", &e.Effect); err != nil {
				return err
			}
			if e.Attempt == 0 || (e.Effect != "" && e.Effect != "admitted" && e.Effect != "duplicate") {
				return errors.New("invalid pool attempt identity or effect")
			}
			if _, exists := a["mempool.mutation.sequence"]; exists {
				e.Mutation, err = nativeUnsignedValue(a, "mempool.mutation.sequence")
				if err != nil {
					return err
				}
				if e.Mutation == 0 {
					return errors.New("zero insertion mutation identity")
				}
			}
			if e.Effect == "admitted" && (e.Pool == 0 || e.Mutation == 0) || e.Effect != "admitted" && e.Mutation != 0 {
				return errors.New("pool effect differs from insertion identity")
			}
			if o.Name == "tx.admission.attempt" {
				e.Validations, err = nativeCountValue(a, "admission.validation_attempts")
				if err != nil {
					return err
				}
			} else {
				e.Validation, err = nativeUnsignedValue(a, "admission.validation_attempt")
				if err != nil {
					return err
				}
				if e.Validation == 0 {
					return errors.New("validation attempt has no identity")
				}
			}
		default:
			return fmt.Errorf("unknown admission observation %s", o.Name)
		}
	}
	r.events = append(r.events, e)
	return nil
}

type admissionKey struct {
	source string
	id     uint64
}

type admissionGroupState struct {
	group       *NativeAdmissionEvent
	submissions map[uint64]NativeAdmissionEvent
	calls       map[uint64]NativeAdmissionEvent
	attempts    map[uint64]NativeAdmissionEvent
	validations map[uint64]NativeAdmissionEvent
}

func eventWithin(child, parent NativeAdmissionEvent) error {
	if child.Source != parent.Source || child.Group != parent.Group ||
		child.Protocol != parent.Protocol ||
		child.Peer != parent.Peer ||
		child.Session != parent.Session ||
		child.Reply != parent.Reply {
		return errors.New(
			"admission event crosses a source, group or peer boundary",
		)
	}
	if child.Clock.Monotonic && parent.Clock.Monotonic {
		if _, err := child.Clock.DurationNS(); err != nil {
			return err
		}
		if _, err := parent.Clock.DurationNS(); err != nil {
			return err
		}
		if !child.Clock.OriginUTC.Equal(*parent.Clock.OriginUTC) ||
			*child.Clock.StartNS < *parent.Clock.StartNS ||
			*child.Clock.EndNS > *parent.Clock.EndNS {
			return errors.New(
				"admission event lies outside its native parent interval",
			)
		}
	}
	return nil
}

// Finish requires every group, submission, runtime call and validation parent,
// verifies effect/terminal summaries and joins real insertions to atomic pool
// mutations. It does not identify kernel CPU as per-validation execution cost.
func (r *NativeAdmissionReducer) Finish() (*NativeAdmissionAnalysis, error) {
	groups := make(map[admissionKey]*admissionGroupState)
	seen := make(map[admissionKey]bool)
	operations := make(map[admissionKey]bool)
	for _, event := range r.events {
		key := admissionKey{event.Source, event.Sequence}
		if seen[key] {
			return nil, errors.New("duplicate admission source sequence")
		}
		seen[key] = true
		key = admissionKey{event.Source, event.Group}
		g := groups[key]
		if g == nil {
			g = &admissionGroupState{
				submissions: make(map[uint64]NativeAdmissionEvent),
				calls:       make(map[uint64]NativeAdmissionEvent),
				attempts:    make(map[uint64]NativeAdmissionEvent),
				validations: make(map[uint64]NativeAdmissionEvent),
			}
			groups[key] = g
		}
		var records map[uint64]NativeAdmissionEvent
		var id uint64
		switch event.Name {
		case "tx.admission.group":
			if g.group != nil {
				return nil, errors.New("duplicate admission group")
			}
			key := admissionKey{event.Source, event.Group}
			if operations[key] {
				return nil, errors.New("reused native operation identity")
			}
			operations[key] = true
			copy := event
			g.group = &copy
			continue
		case "tx.admission.submission":
			records, id = g.submissions, event.Submission
		case "tx.admission.call":
			records, id = g.calls, event.Call
		case "tx.admission.attempt":
			records, id = g.attempts, event.Attempt
		case "tx.admission.validation_attempt":
			records, id = g.validations, event.Validation
		}
		if records == nil {
			return nil, errors.New(
				"native admission operation lacks its record population",
			)
		}
		operation := admissionKey{event.Source, id}
		if operations[operation] {
			return nil, errors.New("reused native operation identity")
		}
		operations[operation] = true
		if _, exists := records[id]; exists {
			return nil, errors.New("duplicate admission operation identity")
		}
		records[id] = event
	}
	pools, err := reconcileNativeMempool(r.pools)
	if err != nil {
		return nil, err
	}
	mutations := make(map[admissionKey]map[uint64]NativeMempoolPoint)
	for _, point := range pools {
		key := admissionKey{point.Source, point.Pool}
		if mutations[key] == nil {
			mutations[key] = make(map[uint64]NativeMempoolPoint)
		}
		mutations[key][point.Sequence] = point
	}
	insertions := make(map[string]bool)
	totals := NativeAdmissionTotals{
		Effects:  make(map[string]uint64),
		Terminal: make(map[string]uint64),
	}
	for _, g := range groups {
		if err := g.reconcile(mutations, insertions, &totals); err != nil {
			return nil, err
		}
	}
	for _, point := range pools {
		if point.Cause == "admitted" &&
			!insertions[fmt.Sprintf("%s/%d/%d", point.Source, point.Pool, point.Sequence)] {
			return nil, errors.New(
				"atomic insertion lacks its admission attempt",
			)
		}
	}
	totals.NotAdded = totals.Submitted - totals.Admitted
	if totals.Submitted > 0 {
		ratio := float64(totals.NotAdded) / float64(totals.Submitted)
		totals.NotAddedRatio = &ratio
	}
	events := slices.Clone(r.events)
	slices.SortFunc(events, func(a, b NativeAdmissionEvent) int {
		if order := cmp.Compare(a.Source, b.Source); order != 0 {
			return order
		}
		return cmp.Compare(a.Sequence, b.Sequence)
	})
	return &NativeAdmissionAnalysis{
		Events: events,
		Pools:  pools,
		Totals: totals,
	}, nil
}

func (g *admissionGroupState) reconcile(
	mutations map[admissionKey]map[uint64]NativeMempoolPoint,
	insertions map[string]bool,
	totals *NativeAdmissionTotals,
) error {
	if g.group == nil {
		return errors.New("admission operation lacks its group")
	}
	group := *g.group
	declared := group.GroupCounts
	if uint64(len(g.submissions)) != declared.Size {
		return errors.New("admission group has missing submissions")
	}
	effects, terminal := make(map[string]uint64), make(map[string]uint64)
	members := make(map[string]uint64)
	for _, hash := range declared.Members {
		members[hash]++
	}
	callCounts := make(map[uint64]uint64)
	validationCounts := make(map[uint64]uint64)
	admitted := make(map[uint64]bool)
	for _, call := range g.calls {
		sub, exists := g.submissions[call.Submission]
		if !exists {
			return errors.New("runtime call lacks its logical submission")
		}
		if err := eventWithin(call, sub); err != nil {
			return err
		}
		callCounts[sub.Submission]++
		if call.Hash != "" && call.Hash != sub.Hash {
			return errors.New("runtime call changes transaction identity")
		}
	}
	for _, attempt := range g.attempts {
		sub, exists := g.submissions[attempt.Submission]
		if !exists {
			return errors.New("pool attempt lacks its logical submission")
		}
		parent := sub
		if attempt.Call != 0 {
			var found bool
			parent, found = g.calls[attempt.Call]
			if !found || parent.Submission != attempt.Submission {
				return errors.New("pool attempt lacks its runtime call")
			}
		} else {
			callCounts[sub.Submission]++
		}
		if err := eventWithin(attempt, parent); err != nil {
			return err
		}
		if attempt.Hash != "" && attempt.Hash != sub.Hash {
			return errors.New("pool attempt changes transaction identity")
		}
		if attempt.Outcome == "invalid" {
			totals.PoolInvalidRejections++
		}
		if attempt.Effect == "admitted" {
			point, found := mutations[admissionKey{attempt.Source, attempt.Pool}][attempt.Mutation]
			if !found || point.Cause != "admitted" || len(point.Hashes) != 1 ||
				point.Hashes[0] != attempt.Hash {
				return errors.New(
					"admission insertion lacks its actual pool mutation",
				)
			}
			if point.Clock.Monotonic && attempt.Clock.Monotonic {
				if !point.Clock.OriginUTC.Equal(*attempt.Clock.OriginUTC) ||
					*point.Clock.StartNS < *attempt.Clock.StartNS ||
					*point.Clock.EndNS > *attempt.Clock.EndNS {
					return errors.New(
						"insertion mutation lies outside its pool attempt",
					)
				}
			}
			key := fmt.Sprintf(
				"%s/%d/%d",
				attempt.Source,
				attempt.Pool,
				attempt.Mutation,
			)
			if insertions[key] {
				return errors.New(
					"one insertion is attributed to multiple pool attempts",
				)
			}
			insertions[key] = true
			admitted[sub.Submission] = true
		}
	}
	for _, validation := range g.validations {
		parent, found := g.attempts[validation.Attempt]
		if !found || parent.Submission != validation.Submission ||
			parent.Call != validation.Call {
			return errors.New("validation attempt lacks its pool attempt")
		}
		if err := eventWithin(validation, parent); err != nil {
			return err
		}
		if validation.Hash != "" && validation.Hash != parent.Hash {
			return errors.New("validation attempt changes transaction identity")
		}
		validationCounts[parent.Attempt]++
	}
	for _, attempt := range g.attempts {
		if validationCounts[attempt.Attempt] != attempt.Validations {
			return errors.New("pool validation-attempt count mismatch")
		}
	}
	var calls uint64
	for _, sub := range g.submissions {
		if err := eventWithin(sub, group); err != nil {
			return err
		}
		if members[sub.Hash] == 0 {
			return errors.New(
				"submission is absent from declared group membership",
			)
		}
		members[sub.Hash]--
		if callCounts[sub.Submission] != sub.Calls {
			return errors.New("logical submission call count mismatch")
		}
		calls += sub.Calls
		want := sub.Terminal
		if admitted[sub.Submission] {
			want = "admitted"
		}
		if sub.Outcome != want ||
			sub.Outcome == "admitted" && !admitted[sub.Submission] {
			return errors.New(
				"logical admission effect differs from actual insertions",
			)
		}
		effects[sub.Outcome]++
		terminal[sub.Terminal]++
	}
	if calls != declared.Calls {
		return errors.New("admission group runtime-call count mismatch")
	}
	for _, outcome := range nativeAdmissionOutcomes {
		if effects[outcome] != declared.Effects[outcome] ||
			terminal[outcome] != declared.Terminal[outcome] {
			return errors.New(
				"admission group effect or terminal population mismatch",
			)
		}
	}
	totals.Submitted += declared.Size
	totals.Admitted += effects["admitted"]
	totals.Calls += calls
	totals.PoolAttempts += uint64(len(g.attempts))
	totals.ValidationAttempts += uint64(len(g.validations))
	for outcome, count := range effects {
		totals.Effects[outcome] += count
	}
	for outcome, count := range terminal {
		totals.Terminal[outcome] += count
	}
	return nil
}
