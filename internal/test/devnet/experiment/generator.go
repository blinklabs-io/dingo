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

package experiment

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"
)

// GeneratorSummary is the reference tx-generator's completed NtN benchmark.
// Sent counts prepared body replies, not ledger acceptance or confirmation.
type GeneratorSummary struct {
	Sent          uint64    `json:"ssTxSent"`
	Unavailable   uint64    `json:"ssTxUnavailable"`
	Elapsed       float64   `json:"ssElapsed"`
	ThreadwiseTPS []float64 `json:"ssThreadwiseTps"`
	Failures      []string  `json:"ssFailures"`
}

// UnmarshalJSON requires every authoritative count and per-session rate; an
// omitted zero-valued unavailable/failure field is not evidence of success.
func (s *GeneratorSummary) UnmarshalJSON(raw []byte) error {
	var fields struct {
		Sent          *uint64    `json:"ssTxSent"`
		Unavailable   *uint64    `json:"ssTxUnavailable"`
		Elapsed       *float64   `json:"ssElapsed"`
		ThreadwiseTPS *[]float64 `json:"ssThreadwiseTps"`
		Failures      *[]string  `json:"ssFailures"`
	}
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	if fields.Sent == nil || fields.Unavailable == nil ||
		fields.Elapsed == nil || fields.ThreadwiseTPS == nil ||
		*fields.ThreadwiseTPS == nil ||
		fields.Failures == nil ||
		*fields.Failures == nil {
		return errors.New("reference summary is missing authoritative counters")
	}
	for _, rate := range *fields.ThreadwiseTPS {
		if math.IsNaN(rate) || math.IsInf(rate, 0) || rate < 0 {
			return errors.New("reference summary has invalid thread rate")
		}
	}
	*s = GeneratorSummary{
		Sent:          *fields.Sent,
		Unavailable:   *fields.Unavailable,
		Elapsed:       *fields.Elapsed,
		ThreadwiseTPS: slices.Clone(*fields.ThreadwiseTPS),
		Failures:      slices.Clone(*fields.Failures),
	}
	return nil
}

// GeneratorEvent preserves the active SubmissionClient trace boundaries. An
// announcement offers IDs in response to a node request; it does not prove an
// independent open-loop generation rate. Prepared records are reconstructed
// from that thread's actual outstanding set and requested identities.
type GeneratorEvent struct {
	At       time.Time
	Thread   string
	Kind     string
	IDs      []string
	Prepared []string
	Summary  *GeneratorSummary
	Artifact string
	Frame    Frame
}

// GeneratorCapture reconciles detailed reference generator records. Defined
// but unused legacy SubStart/SubRecv constructors do not substitute for active
// SubmissionClientReplyTxIds announcements.
type GeneratorCapture struct {
	mu              sync.Mutex
	offers          map[string]uint64
	sessionOffers   map[string]map[string]bool
	pulls           uint64
	pullIDs         map[string]uint64
	prepared        uint64
	missing         uint64
	outstanding     map[string][]string
	expectedMissing map[string][]string
	summary         *GeneratorSummary
	sessionThreads  map[string]bool
	err             error
}

// Observe parses the real machine formatter's at/thread/data envelope. Records
// without the IDs required by detailed logging fail rather than passing with
// an inferred population. Ordinary unrelated structured logs remain raw data.
func (c *GeneratorCapture) Observe(raw []byte) (*GeneratorEvent, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	e, err := c.observe(raw)
	if err != nil {
		c.err = err
	}
	return e, err
}

func (c *GeneratorCapture) observe(raw []byte) (*GeneratorEvent, error) {
	var row struct {
		At     time.Time `json:"at"`
		Thread string    `json:"thread"`
		Data   struct {
			Kind    string          `json:"kind"`
			IDs     []string        `json:"txIds"`
			Summary json.RawMessage `json:"summary"`
			Message string          `json:"msg"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &row); err != nil {
		return nil, err
	}
	kind := row.Data.Kind
	switch kind {
	case "SubmissionClientReplyTxIds",
		"SubmissionClientUnAcked",
		"SubmissionClientDiscardAcknowledged",
		"TraceBenchTxSubServReq",
		"TraceBenchTxSubServUnav",
		"TraceBenchTxSubSummary",
		"TraceBenchTxSubError",
		"TraceBenchForwardingInterrupted":
	default:
		return nil, nil
	}
	if row.At.IsZero() || row.Thread == "" {
		return nil, errors.New(
			"reference generator event lacks source occurrence or thread identity",
		)
	}
	e := &GeneratorEvent{
		At:     row.At,
		Thread: row.Thread,
		Kind:   kind,
		IDs:    row.Data.IDs,
	}
	if c.summary != nil {
		return nil, errors.New(
			"reference generator emitted measurement events after its summary barrier",
		)
	}
	if c.offers == nil {
		c.offers = make(map[string]uint64)
		c.sessionOffers = make(map[string]map[string]bool)
		c.pullIDs = make(map[string]uint64)
		c.outstanding = make(map[string][]string)
		c.expectedMissing = make(map[string][]string)
		c.sessionThreads = make(map[string]bool)
	}
	if kind == "TraceBenchTxSubError" ||
		kind == "TraceBenchForwardingInterrupted" {
		return nil, fmt.Errorf(
			"reference generator %s: %s",
			kind,
			row.Data.Message,
		)
	}
	if kind == "TraceBenchTxSubSummary" {
		if err := json.Unmarshal(row.Data.Summary, &e.Summary); err != nil {
			return nil, err
		}
		if c.summary != nil || e.Summary == nil || e.Summary.Elapsed <= 0 ||
			len(e.Summary.Failures) != 0 {
			return nil, errors.New(
				"reference generator benchmark failed or has an invalid/duplicate summary",
			)
		}
		summary := *e.Summary
		summary.ThreadwiseTPS = slices.Clone(e.Summary.ThreadwiseTPS)
		summary.Failures = slices.Clone(e.Summary.Failures)
		c.summary = &summary
		return e, nil
	}
	c.sessionThreads[e.Thread] = true
	if row.Data.IDs == nil {
		return nil, errors.New(
			"reference generator detailed trace is missing full txIds",
		)
	}
	for _, id := range e.IDs {
		decoded, err := hex.DecodeString(id)
		if err != nil || len(decoded) != 32 ||
			hex.EncodeToString(decoded) != id {
			return nil, errors.New(
				"reference generator transaction identity is not a full canonical hash",
			)
		}
	}
	switch kind {
	case "SubmissionClientReplyTxIds":
		if c.sessionOffers[e.Thread] == nil {
			c.sessionOffers[e.Thread] = make(map[string]bool)
		}
		for _, id := range e.IDs {
			c.offers[id]++
			c.sessionOffers[e.Thread][id] = true
		}
	case "SubmissionClientUnAcked":
		c.outstanding[e.Thread] = slices.Clone(e.IDs)
	case "TraceBenchTxSubServReq":
		ua, ok := c.outstanding[e.Thread]
		if !ok || len(c.expectedMissing[e.Thread]) != 0 {
			return nil, errors.New(
				"reference body pull lacks its outstanding snapshot or prior unavailable record",
			)
		}
		wanted := make(map[string]bool)
		available := make(map[string]int)
		for _, id := range e.IDs {
			if !c.sessionOffers[e.Thread][id] {
				return nil, errors.New(
					"reference body request lacks an announcement on its submission session",
				)
			}
			wanted[id] = true
			c.pullIDs[id]++
		}
		for _, id := range ua {
			available[id]++
			if wanted[id] {
				e.Prepared = append(e.Prepared, id)
			}
		}
		for _, id := range e.IDs {
			if available[id] > 0 {
				available[id]--
			} else {
				c.expectedMissing[e.Thread] = append(c.expectedMissing[e.Thread], id)
			}
		}
		c.pulls += uint64(len(e.IDs))
		c.prepared += uint64(len(e.Prepared))
	case "TraceBenchTxSubServUnav":
		if !slices.Equal(c.expectedMissing[e.Thread], e.IDs) ||
			len(e.IDs) == 0 {
			return nil, errors.New(
				"reference unavailable IDs differ from the actual outstanding/requested sets",
			)
		}
		c.missing += uint64(len(e.IDs))
		delete(c.expectedMissing, e.Thread)
	}
	return e, nil
}

// Verify requires actual announcements, body pulls, a successful summary and
// matching prepared/unavailable populations. A zero process exit alone is
// insufficient evidence of successful setup or a real workload.
func (c *GeneratorCapture) Verify(
	offers, minPulls, unavailable, sessions uint64,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	if offers == 0 || minPulls == 0 || sessions == 0 ||
		uint64(len(c.offers)) != offers ||
		c.pulls < minPulls ||
		c.prepared == 0 ||
		c.summary == nil {
		return errors.New(
			"reference generator did not deliver the declared offer/pull population and summary",
		)
	}
	if uint64(len(c.sessionThreads)) != sessions ||
		uint64(len(c.summary.ThreadwiseTPS)) != sessions {
		return errors.New(
			"reference generator session population differs from its script destinations",
		)
	}
	for id := range c.pullIDs {
		if c.offers[id] == 0 {
			return errors.New(
				"reference generator body request lacks an announced offer identity",
			)
		}
	}
	for _, missing := range c.expectedMissing {
		if len(missing) != 0 {
			return errors.New(
				"reference generator lost unavailable-ID trace tail",
			)
		}
	}
	if c.summary.Sent != c.prepared || c.summary.Unavailable != c.missing ||
		c.missing != unavailable {
		return errors.New(
			"reference generator source populations do not reconcile",
		)
	}
	return nil
}
