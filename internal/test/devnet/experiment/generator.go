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
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"time"
)

// PlutusExecutionUnits is one memory/step budget from the reference
// tx-generator's calibrated Plutus summary.
type PlutusExecutionUnits struct {
	Memory uint64 `json:"memory"`
	Steps  uint64 `json:"steps"`
}

// PlutusBudgetExpectation is the profile-bound calibration envelope derived
// before launch from the exact resolved profile and protocol parameters.
type PlutusBudgetExpectation struct {
	ProtocolParametersSHA256 string               `json:"protocol_parameters_sha256"`
	ProtocolVersionMajor     uint64               `json:"protocol_version_major"`
	ProtocolVersionMinor     uint64               `json:"protocol_version_minor"`
	CostModelLanguage        string               `json:"cost_model_language"`
	CostModelSHA256          string               `json:"cost_model_sha256"`
	BudgetPerBlock           PlutusExecutionUnits `json:"budget_per_block"`
	BudgetPerTx              PlutusExecutionUnits `json:"budget_per_tx"`
	BudgetPerTxInput         PlutusExecutionUnits `json:"budget_per_tx_input"`
	BudgetTarget             PlutusExecutionUnits `json:"budget_target"`
	BudgetStrategy           json.RawMessage      `json:"budget_strategy"`
}

func (e PlutusBudgetExpectation) validate() error {
	if len(e.ProtocolParametersSHA256) != 64 ||
		e.ProtocolVersionMajor == 0 ||
		!slices.Contains(
			[]string{"PlutusV1", "PlutusV2", "PlutusV3"},
			e.CostModelLanguage,
		) || len(e.CostModelSHA256) != 64 ||
		e.BudgetPerBlock.Memory == 0 || e.BudgetPerBlock.Steps == 0 ||
		e.BudgetPerTx.Memory == 0 || e.BudgetPerTx.Steps == 0 ||
		e.BudgetPerTxInput != e.BudgetPerTx ||
		e.BudgetTarget.Memory == 0 || e.BudgetTarget.Steps == 0 {
		return errors.New("plutus budget expectation is incomplete")
	}
	strategy, err := normalizeJSON(e.BudgetStrategy)
	if err != nil || !bytes.Equal(strategy, e.BudgetStrategy) {
		return errors.New("plutus budget expectation strategy is invalid")
	}
	return nil
}

// Equal reports exact equality between independently derived expectations.
func (e PlutusBudgetExpectation) Equal(other PlutusBudgetExpectation) bool {
	return e.ProtocolParametersSHA256 == other.ProtocolParametersSHA256 &&
		e.ProtocolVersionMajor == other.ProtocolVersionMajor &&
		e.ProtocolVersionMinor == other.ProtocolVersionMinor &&
		e.CostModelLanguage == other.CostModelLanguage &&
		e.CostModelSHA256 == other.CostModelSHA256 &&
		e.BudgetPerBlock == other.BudgetPerBlock &&
		e.BudgetPerTx == other.BudgetPerTx &&
		e.BudgetPerTxInput == other.BudgetPerTxInput &&
		e.BudgetTarget == other.BudgetTarget &&
		bytes.Equal(e.BudgetStrategy, other.BudgetStrategy)
}

// PlutusBudgetSummary is the reference tx-generator's complete calibrated
// projection for the selected script, redeemer and protocol parameters.
type PlutusBudgetSummary struct {
	BudgetPerBlock                PlutusExecutionUnits `json:"budgetPerBlock"`
	BudgetPerTx                   PlutusExecutionUnits `json:"budgetPerTx"`
	BudgetPerTxInput              PlutusExecutionUnits `json:"budgetPerTxInput"`
	BudgetStrategy                json.RawMessage      `json:"budgetStrategy"`
	BudgetTarget                  PlutusExecutionUnits `json:"budgetTarget"`
	ScriptID                      string               `json:"scriptId"`
	ScriptArgDatum                json.RawMessage      `json:"scriptArgDatum"`
	ScriptArgRedeemer             json.RawMessage      `json:"scriptArgRedeemer"`
	LoopCounter                   uint64               `json:"loopCounter"`
	LoopLimitingFactors           []string             `json:"loopLimitingFactors"`
	BudgetUsedPerTxInput          PlutusExecutionUnits `json:"budgetUsedPerTxInput"`
	ProjectedBudgetUnusedPerBlock PlutusExecutionUnits `json:"projectedBudgetUnusedPerBlock"`
	ProjectedBudgetUnusedPerTx    PlutusExecutionUnits `json:"projectedBudgetUnusedPerTx"`
	ProjectedTxPerBlock           uint64               `json:"projectedTxPerBlock"`
	ProjectedLoopsPerBlock        uint64               `json:"projectedLoopsPerBlock"`
	ProjectedTxSize               *uint64              `json:"projectedTxSize"`
	ProjectedTxFee                *uint64              `json:"projectedTxFee"`
	MessageStrategy               *string              `json:"messageStrategy"`
	MessageID                     string               `json:"messageId"`
}

// UnmarshalJSON rejects a partial or extended summary. The pinned upstream
// schema is evidence: silently ignoring a changed field would break the
// comparison contract.
func (s *PlutusBudgetSummary) UnmarshalJSON(raw []byte) error {
	required := []string{
		"budgetPerBlock", "budgetPerTx", "budgetPerTxInput",
		"budgetStrategy", "budgetTarget", "scriptId", "scriptArgDatum",
		"scriptArgRedeemer", "loopCounter", "loopLimitingFactors",
		"budgetUsedPerTxInput", "projectedBudgetUnusedPerBlock",
		"projectedBudgetUnusedPerTx", "projectedTxPerBlock",
		"projectedLoopsPerBlock", "projectedTxSize", "projectedTxFee",
		"messageStrategy", "messageId",
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	if len(fields) != len(required) {
		return errors.New(
			"reference Plutus budget summary schema differs from the pinned source",
		)
	}
	for _, name := range required {
		if _, ok := fields[name]; !ok {
			return errors.New(
				"reference Plutus budget summary is missing a pinned field",
			)
		}
	}
	type plain PlutusBudgetSummary
	var decoded plain
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return err
	}
	var err error
	decoded.BudgetStrategy, err = normalizeJSON(decoded.BudgetStrategy)
	if err != nil {
		return fmt.Errorf("reference Plutus budget strategy: %w", err)
	}
	decoded.ScriptArgDatum, err = normalizeJSON(decoded.ScriptArgDatum)
	if err != nil {
		return fmt.Errorf("reference Plutus datum: %w", err)
	}
	decoded.ScriptArgRedeemer, err = normalizeJSON(decoded.ScriptArgRedeemer)
	if err != nil {
		return fmt.Errorf("reference Plutus redeemer: %w", err)
	}
	*s = PlutusBudgetSummary(decoded)
	return s.validate()
}

func normalizeJSON(raw json.RawMessage) (json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("JSON value has trailing data")
	}
	if value == nil {
		return nil, errors.New("JSON value is null")
	}
	return json.Marshal(value)
}

func (s PlutusBudgetSummary) validate() error {
	positive := []PlutusExecutionUnits{
		s.BudgetPerBlock, s.BudgetPerTx, s.BudgetPerTxInput,
		s.BudgetTarget, s.BudgetUsedPerTxInput,
	}
	for _, units := range positive {
		if units.Memory == 0 || units.Steps == 0 {
			return errors.New(
				"reference Plutus budget summary has a zero execution budget",
			)
		}
	}
	if s.ScriptID == "" || s.MessageID == "" ||
		len(s.BudgetStrategy) == 0 || len(s.ScriptArgDatum) == 0 ||
		len(s.ScriptArgRedeemer) == 0 || len(s.LoopLimitingFactors) == 0 ||
		s.ProjectedTxPerBlock == 0 || s.ProjectedLoopsPerBlock == 0 ||
		s.ProjectedTxSize == nil || *s.ProjectedTxSize == 0 ||
		s.ProjectedTxFee == nil || *s.ProjectedTxFee == 0 {
		return errors.New("reference Plutus budget summary is incomplete")
	}
	if slices.Contains(s.LoopLimitingFactors, "") {
		return errors.New(
			"reference Plutus budget summary has an empty limiting factor",
		)
	}
	if !plutusBudgetRemainder(
		s.BudgetPerTxInput,
		s.BudgetUsedPerTxInput,
		s.ProjectedBudgetUnusedPerTx,
		1,
	) || !plutusBudgetRemainder(
		s.BudgetPerBlock,
		s.BudgetUsedPerTxInput,
		s.ProjectedBudgetUnusedPerBlock,
		s.ProjectedTxPerBlock,
	) {
		return errors.New(
			"reference Plutus budget projection does not reconcile",
		)
	}
	return nil
}

func plutusBudgetRemainder(
	total, used, unused PlutusExecutionUnits,
	multiplier uint64,
) bool {
	return plutusBudgetDimension(
		total.Memory,
		used.Memory,
		unused.Memory,
		multiplier,
	) &&
		plutusBudgetDimension(total.Steps, used.Steps, unused.Steps, multiplier)
}

func plutusBudgetDimension(total, used, unused, multiplier uint64) bool {
	if unused > total || multiplier == 0 || used > (total-unused)/multiplier {
		return false
	}
	return used*multiplier+unused == total
}

func (s PlutusBudgetSummary) clone() PlutusBudgetSummary {
	s.BudgetStrategy = slices.Clone(s.BudgetStrategy)
	s.ScriptArgDatum = slices.Clone(s.ScriptArgDatum)
	s.ScriptArgRedeemer = slices.Clone(s.ScriptArgRedeemer)
	s.LoopLimitingFactors = slices.Clone(s.LoopLimitingFactors)
	if s.ProjectedTxSize != nil {
		value := *s.ProjectedTxSize
		s.ProjectedTxSize = &value
	}
	if s.ProjectedTxFee != nil {
		value := *s.ProjectedTxFee
		s.ProjectedTxFee = &value
	}
	if s.MessageStrategy != nil {
		value := *s.MessageStrategy
		s.MessageStrategy = &value
	}
	return s
}

func (s PlutusBudgetSummary) equal(other PlutusBudgetSummary) bool {
	left, err := json.Marshal(s)
	if err != nil {
		return false
	}
	right, err := json.Marshal(other)
	return err == nil && bytes.Equal(left, right)
}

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
	At           time.Time
	ObservedAt   time.Time
	Thread       string
	Kind         string
	IDs          []string
	Prepared     []string
	Summary      *GeneratorSummary
	PlutusBudget *PlutusBudgetSummary
	Artifact     string
	Frame        Frame
}

// GeneratorCompletion is a detached generator population snapshot retained
// after complete capture verification. OfferIDs contains sorted distinct hashes.
type GeneratorCompletion struct {
	Interrupted bool       `json:"interrupted"`
	OfferIDs    []string   `json:"offer_ids"`
	Pulls       uint64     `json:"pulls"`
	Prepared    uint64     `json:"prepared"`
	Unavailable uint64     `json:"unavailable"`
	SummaryAt   *time.Time `json:"summary_at,omitempty"`
}

// GeneratorCapture reconciles detailed reference generator records. Defined
// but inactive SubStart/SubRecv constructors do not substitute for active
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
	summaryAt       time.Time
	plutusBudget    *PlutusBudgetSummary
	sessionThreads  map[string]bool
	setupComplete   *GeneratorEvent
	setupMessage    string
	setupRemaining  uint64
	err             error
}

func (c *GeneratorCapture) configureSetup(
	message string,
	occurrences uint64,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if message == "" || occurrences == 0 || c.setupMessage != "" {
		return errors.New("reference generator has an invalid setup boundary")
	}
	c.setupMessage = message
	c.setupRemaining = occurrences
	return nil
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
	if c.setupMessage == "" {
		c.setupMessage = ValueWorkloadSetupCompleteMessage
		c.setupRemaining = 1
	}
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
	if kind == "TraceBenchTxSubDebug" {
		if row.Data.Message != c.setupMessage {
			return nil, nil
		}
		if row.At.IsZero() || row.Thread == "" {
			return nil, errors.New(
				"reference generator setup marker lacks source occurrence or thread identity",
			)
		}
		if c.setupComplete != nil || c.setupRemaining == 0 {
			return nil, errors.New(
				"reference generator emitted duplicate setup-complete markers",
			)
		}
		if len(c.offers) != 0 {
			return nil, errors.New(
				"reference generator emitted its setup-complete marker after benchmark offers",
			)
		}
		c.setupRemaining--
		if c.setupRemaining != 0 {
			return nil, nil
		}
		e := &GeneratorEvent{At: row.At, Thread: row.Thread, Kind: kind}
		copy := *e
		c.setupComplete = &copy
		return e, nil
	}
	switch kind {
	case "SubmissionClientReplyTxIds",
		"SubmissionClientUnAcked",
		"SubmissionClientDiscardAcknowledged",
		"TraceBenchTxSubServReq",
		"TraceBenchTxSubServUnav",
		"TraceBenchTxSubSummary",
		"TraceBenchPlutusBudgetSummary",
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
		c.summaryAt = e.At
		return e, nil
	}
	if kind == "TraceBenchPlutusBudgetSummary" {
		if c.plutusBudget != nil {
			return nil, errors.New(
				"reference generator emitted duplicate Plutus budget summaries",
			)
		}
		if err := json.Unmarshal(row.Data.Summary, &e.PlutusBudget); err != nil {
			return nil, err
		}
		if e.PlutusBudget == nil {
			return nil, errors.New(
				"reference generator emitted an empty Plutus budget summary",
			)
		}
		summary := e.PlutusBudget.clone()
		c.plutusBudget = &summary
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
	return c.VerifyPlutus(offers, minPulls, unavailable, sessions, nil)
}

// VerifyPlutus additionally requires the actual calibrated budget summary to
// match the profile-bound expectation when a Plutus workload is declared.
func (c *GeneratorCapture) VerifyPlutus(
	offers, minPulls, unavailable, sessions uint64,
	expected *PlutusBudgetSummary,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err := c.verifyFullLocked(
		offers,
		minPulls,
		unavailable,
		sessions,
		expected,
	)
	return err
}

func (c *GeneratorCapture) fullCompletion(
	offers, minPulls, unavailable, sessions uint64,
	expected *PlutusBudgetSummary,
) (GeneratorCompletion, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.verifyFullLocked(
		offers,
		minPulls,
		unavailable,
		sessions,
		expected,
	)
}

func (c *GeneratorCapture) verifyFullLocked(
	offers, minPulls, unavailable, sessions uint64,
	expected *PlutusBudgetSummary,
) (GeneratorCompletion, error) {
	if c.err != nil {
		return GeneratorCompletion{}, c.err
	}
	if offers == 0 || minPulls == 0 || sessions == 0 ||
		uint64(len(c.offers)) != offers ||
		c.pulls < minPulls ||
		c.prepared == 0 ||
		c.summary == nil {
		return GeneratorCompletion{}, errors.New(
			"reference generator did not deliver the declared offer/pull population and summary",
		)
	}
	if uint64(len(c.sessionThreads)) != sessions ||
		uint64(len(c.summary.ThreadwiseTPS)) != sessions {
		return GeneratorCompletion{}, errors.New(
			"reference generator session population differs from its script destinations",
		)
	}
	for id := range c.pullIDs {
		if c.offers[id] == 0 {
			return GeneratorCompletion{}, errors.New(
				"reference generator body request lacks an announced offer identity",
			)
		}
	}
	for _, missing := range c.expectedMissing {
		if len(missing) != 0 {
			return GeneratorCompletion{}, errors.New(
				"reference generator lost unavailable-ID trace tail",
			)
		}
	}
	if c.summary.Sent != c.prepared || c.summary.Unavailable != c.missing ||
		c.missing != unavailable {
		return GeneratorCompletion{}, errors.New(
			"reference generator source populations do not reconcile",
		)
	}
	if expected != nil && (c.plutusBudget == nil ||
		!c.plutusBudget.equal(*expected)) {
		return GeneratorCompletion{}, errors.New(
			"reference generator Plutus budget differs from the declared calibration",
		)
	}
	return c.completionLocked(false), nil
}

func (c *GeneratorCapture) interruptedCompletion(
	maximumOffers, sessions uint64,
	requirePlutus bool,
) (GeneratorCompletion, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return GeneratorCompletion{}, c.err
	}
	if maximumOffers == 0 || sessions == 0 || len(c.offers) == 0 ||
		uint64(len(c.offers)) > maximumOffers || c.pulls == 0 ||
		c.prepared == 0 {
		return GeneratorCompletion{}, errors.New(
			"interrupted reference generator lacks a positive bounded offer/pull/prepared population",
		)
	}
	if c.summary != nil {
		return GeneratorCompletion{}, errors.New(
			"interrupted reference generator emitted a completed summary",
		)
	}
	if uint64(len(c.sessionThreads)) != sessions {
		return GeneratorCompletion{}, errors.New(
			"interrupted reference generator session population differs from its script destinations",
		)
	}
	for id := range c.pullIDs {
		if c.offers[id] == 0 {
			return GeneratorCompletion{}, errors.New(
				"reference generator body request lacks an announced offer identity",
			)
		}
	}
	for _, missing := range c.expectedMissing {
		if len(missing) != 0 {
			return GeneratorCompletion{}, errors.New(
				"interrupted reference generator lost unavailable-ID trace tail",
			)
		}
	}
	if c.prepared > math.MaxUint64-c.missing ||
		c.prepared+c.missing != c.pulls {
		return GeneratorCompletion{}, errors.New(
			"interrupted reference generator pull population does not reconcile",
		)
	}
	if requirePlutus && c.plutusBudget == nil {
		return GeneratorCompletion{}, errors.New(
			"interrupted reference generator omitted its Plutus calibration budget",
		)
	}
	return c.completionLocked(true), nil
}

func (c *GeneratorCapture) completionLocked(
	interrupted bool,
) GeneratorCompletion {
	offers := make([]string, 0, len(c.offers))
	for id := range c.offers {
		offers = append(offers, id)
	}
	slices.Sort(offers)
	completion := GeneratorCompletion{
		Interrupted: interrupted,
		OfferIDs:    offers,
		Pulls:       c.pulls,
		Prepared:    c.prepared,
		Unavailable: c.missing,
	}
	if !c.summaryAt.IsZero() {
		summaryAt := c.summaryAt
		completion.SummaryAt = &summaryAt
	}
	return completion
}

func (c *GeneratorCapture) validatePlutusWorkload(
	workload IOProfilePlutus,
	expected PlutusBudgetExpectation,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	if c.plutusBudget == nil {
		return errors.New(
			"reference generator omitted its Plutus calibration budget",
		)
	}
	return workload.ValidateExpectedBudget(*c.plutusBudget, expected)
}
