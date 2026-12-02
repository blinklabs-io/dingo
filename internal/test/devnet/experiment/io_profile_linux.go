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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
)

const IOProfileSourceRevision = "a50e4069858cdd53c5dee0d56e3c443943c0390d"

var ioProfileRequiredInputs = []string{
	"resolved-profile",
	"genesis",
	"protocol-parameters",
	"topology",
	"dataset",
	"generator",
	"filters",
	"snapshot-policy",
	"node-configuration",
}

// IOProfileInput records whether a resolved profile input applies to this
// trial. Applied inputs name byte-exact artifacts already owned by a declared
// process; a non-applicable input carries the profile-specific reason instead.
type IOProfileInput struct {
	Disposition string `json:"disposition"`
	Path        string `json:"path,omitempty"`
	SHA256      string `json:"sha256,omitempty"`
	Reason      string `json:"reason,omitempty"`
}

// IOProfileNodeSettings retains effective settings that otherwise disappear
// behind preparer defaults. RuntimeOptions must be present even when empty.
type IOProfileNodeSettings struct {
	TransactionSubmissionStartupNS *int64   `json:"transaction_submission_startup_ns"`
	StorageBackend                 string   `json:"storage_backend"`
	RuntimeOptions                 []string `json:"runtime_options"`
	TracingMode                    string   `json:"tracing_mode"`
	SnapshotPolicy                 string   `json:"snapshot_policy"`
}

// IOProfileGenesis retains the effective genesis geometry and state-population
// contract from the resolved profile. ActiveSlotsCoefficient is a canonical
// rational so decimal spelling changes cannot disguise a different value.
type IOProfileGenesis struct {
	SlotDurationNS         int64  `json:"slot_duration_ns"`
	EpochLength            uint64 `json:"epoch_length"`
	ActiveSlotsCoefficient string `json:"active_slots_coefficient"`
	SecurityParameter      uint64 `json:"security_parameter"`
	UTxO                   uint64 `json:"utxo"`
	StakeDelegators        uint64 `json:"stake_delegators"`
	DReps                  uint64 `json:"dreps"`
	FutureOffsetNS         int64  `json:"future_offset_ns"`
}

// IOProfileLifecycle retains the resolved generator and node termination
// contract. Nil shutdown fields remain distinct from zero-valued targets.
type IOProfileLifecycle struct {
	GeneratorEpochs       uint64  `json:"generator_epochs"`
	GeneratorDurationNS   int64   `json:"generator_duration_ns"`
	InitCooldownNS        int64   `json:"init_cooldown_ns"`
	ShutdownOnSlotSynced  *uint64 `json:"shutdown_on_slot_synced"`
	ShutdownOnBlockSynced *uint64 `json:"shutdown_on_block_synced"`
	ShutdownTimeNS        *int64  `json:"shutdown_time_ns"`
}

// IOProfilePlutus retains the resolved live-generator inputs for a selected
// calibrated Plutus workload. The rate is a canonical rational and the
// redeemer is canonical JSON so spelling cannot hide a different workload.
type IOProfilePlutus struct {
	Type                  string          `json:"type"`
	Script                string          `json:"script"`
	Redeemer              json.RawMessage `json:"redeemer"`
	TransactionsPerSecond string          `json:"transactions_per_second"`
	TransactionCount      uint64          `json:"transaction_count"`
	InputsPerTx           uint64          `json:"inputs_per_tx"`
	OutputsPerTx          uint64          `json:"outputs_per_tx"`
	FeeLovelace           uint64          `json:"fee_lovelace"`
}

// IOProfileResolution binds a measured trial to one resolved profile from the
// pinned reference registry. It does not infer applicability from profile
// names or replace artifacts with preparer defaults.
type IOProfileResolution struct {
	SourceRevision     string                           `json:"source_revision"`
	Name               string                           `json:"name"`
	Family             string                           `json:"family"`
	PopulationIdentity string                           `json:"population_identity"`
	MeasurementNS      int64                            `json:"measurement_ns"`
	Genesis            IOProfileGenesis                 `json:"genesis"`
	Lifecycle          IOProfileLifecycle               `json:"lifecycle"`
	Plutus             *IOProfilePlutus                 `json:"plutus,omitempty"`
	Inputs             map[string]IOProfileInput        `json:"inputs"`
	ArtifactRevisions  map[string]string                `json:"artifact_revisions"`
	NodeSettings       map[string]IOProfileNodeSettings `json:"node_settings"`
}

// Validate checks that a profile identity is complete, matches the measured
// window and refers only to checksummed inputs already declared by processes.
func (p IOProfileResolution) Validate(
	measurementNS int64,
	eligibleNodes []string,
	declaredInputs map[string]string,
) error {
	entry, ok := ioProfileCatalogByName[p.Name]
	if p.SourceRevision != IOProfileSourceRevision || !ok ||
		p.Family != entry.Family ||
		p.PopulationIdentity != entry.PopulationIdentity {
		return errors.New("unknown or unpinned IO profile identity")
	}
	if entry.Applicability.Disposition != IOProfileApplicabilityInScope {
		return fmt.Errorf(
			"IO profile %s is not applicable: %s",
			p.Name,
			entry.Applicability.Reason,
		)
	}
	if entry.ResolutionInputContract.State != IOProfileResolutionInputsRepresented {
		return fmt.Errorf(
			"IO profile %s lacks a resolution input contract: %s",
			p.Name,
			entry.ResolutionInputContract.Reason,
		)
	}
	if p.MeasurementNS <= 0 || p.MeasurementNS != measurementNS {
		return errors.New(
			"IO profile duration differs from the measured window",
		)
	}
	if len(p.ArtifactRevisions) == 0 {
		return errors.New("IO profile lacks artifact revisions")
	}
	for name, revision := range p.ArtifactRevisions {
		if name == "" || revision == "" {
			return errors.New(
				"IO profile contains an incomplete artifact revision",
			)
		}
	}
	for _, name := range ioProfileRequiredInputs {
		input, ok := p.Inputs[name]
		if !ok {
			return fmt.Errorf("IO profile lacks %s applicability", name)
		}
		if err := input.validate(name, declaredInputs); err != nil {
			return err
		}
	}
	for name, input := range p.Inputs {
		if name == "" {
			return errors.New("IO profile contains an unnamed input")
		}
		if err := input.validate(name, declaredInputs); err != nil {
			return err
		}
	}
	if err := p.validateResolved(p.Inputs["resolved-profile"]); err != nil {
		return err
	}
	wanted := make(map[string]bool, len(eligibleNodes))
	for _, name := range eligibleNodes {
		wanted[name] = true
		settings, ok := p.NodeSettings[name]
		if !ok {
			return fmt.Errorf(
				"IO profile lacks effective settings for %s",
				name,
			)
		}
		if err := settings.validate(); err != nil {
			return fmt.Errorf("IO profile settings for %s: %w", name, err)
		}
	}
	for name := range p.NodeSettings {
		if !wanted[name] {
			return fmt.Errorf(
				"IO profile settings name unmeasured node %s",
				name,
			)
		}
	}
	return nil
}

type ioResolvedProfile struct {
	Name    string `json:"name"`
	Genesis struct {
		SlotDuration      json.Number `json:"slot_duration"`
		EpochLength       json.Number `json:"epoch_length"`
		ActiveSlotsCoeff  json.Number `json:"active_slots_coeff"`
		SecurityParameter json.Number `json:"parameter_k"`
		UTxO              json.Number `json:"utxo"`
		DReps             json.Number `json:"dreps"`
	} `json:"genesis"`
	Generator struct {
		Epochs       json.Number  `json:"epochs"`
		InitCooldown json.Number  `json:"init_cooldown"`
		TPS          json.Number  `json:"tps"`
		InputsPerTx  json.Number  `json:"inputs_per_tx"`
		OutputsPerTx json.Number  `json:"outputs_per_tx"`
		TxFee        json.Number  `json:"tx_fee"`
		TxCount      *json.Number `json:"tx_count"`
		Plutus       struct {
			Type     *string         `json:"type"`
			Script   *string         `json:"script"`
			Redeemer json.RawMessage `json:"redeemer"`
		} `json:"plutus"`
	} `json:"generator"`
	Node struct {
		ShutdownOnSlotSynced  *json.Number `json:"shutdown_on_slot_synced"`
		ShutdownOnBlockSynced *json.Number `json:"shutdown_on_block_synced"`
	} `json:"node"`
	Derived struct {
		StakeDelegators   json.Number  `json:"delegators_effective"`
		UTxOStuffed       json.Number  `json:"utxo_stuffed"`
		FutureOffset      json.Number  `json:"genesis_future_offset"`
		GeneratorDuration json.Number  `json:"generator_duration"`
		ShutdownTime      *json.Number `json:"shutdown_time"`
	} `json:"derived"`
}

func (p IOProfileResolution) validateResolved(
	input IOProfileInput,
) error {
	if input.Disposition != "artifact" {
		return errors.New("resolved IO profile must be an artifact")
	}
	data, err := os.ReadFile(input.Path)
	if err != nil {
		return fmt.Errorf("reading resolved IO profile: %w", err)
	}
	digest := sha256.Sum256(data)
	if hex.EncodeToString(digest[:]) != input.SHA256 {
		return errors.New("resolved IO profile changed after input validation")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var resolved ioResolvedProfile
	if err = decoder.Decode(&resolved); err != nil {
		return fmt.Errorf("decoding resolved IO profile: %w", err)
	}
	var trailing any
	if err = decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("resolved IO profile has trailing data")
	}
	if resolved.Name != p.Name {
		return errors.New(
			"resolved IO profile name differs from its declared identity",
		)
	}
	wantGenesis, err := resolved.genesisGeometry()
	if err != nil {
		return err
	}
	if p.Genesis != wantGenesis {
		return errors.New(
			"declared IO genesis geometry differs from the resolved profile",
		)
	}
	wantLifecycle, err := resolved.lifecycle()
	if err != nil {
		return err
	}
	if !p.Lifecycle.equal(wantLifecycle) {
		return errors.New(
			"declared IO lifecycle differs from the resolved profile",
		)
	}
	wantPlutus, err := resolved.plutusWorkload()
	if err != nil {
		return err
	}
	if !p.Plutus.equal(wantPlutus) {
		return errors.New(
			"declared IO Plutus workload differs from the resolved profile",
		)
	}
	if p.MeasurementNS != wantLifecycle.GeneratorDurationNS {
		return errors.New(
			"IO measurement duration differs from the resolved generator duration",
		)
	}
	return nil
}

func (p ioResolvedProfile) plutusWorkload() (*IOProfilePlutus, error) {
	plutus := p.Generator.Plutus
	if plutus.Type == nil && plutus.Script == nil {
		if len(plutus.Redeemer) != 0 && string(plutus.Redeemer) != "null" {
			return nil, errors.New("resolved IO Plutus workload is incomplete")
		}
		return nil, nil
	}
	if plutus.Type == nil || *plutus.Type == "" || plutus.Script == nil ||
		*plutus.Script == "" || len(plutus.Redeemer) == 0 ||
		string(plutus.Redeemer) == "null" || p.Generator.TxCount == nil {
		return nil, errors.New("resolved IO Plutus workload is incomplete")
	}
	rate, ok := new(big.Rat).SetString(string(p.Generator.TPS))
	if !ok || rate.Sign() <= 0 {
		return nil, errors.New("resolved IO Plutus rate is invalid")
	}
	redeemer, err := normalizeJSON(plutus.Redeemer)
	if err != nil {
		return nil, fmt.Errorf("resolved IO Plutus redeemer: %w", err)
	}
	result := &IOProfilePlutus{
		Type:                  *plutus.Type,
		Script:                *plutus.Script,
		Redeemer:              redeemer,
		TransactionsPerSecond: rate.RatString(),
	}
	values := []struct {
		name string
		raw  json.Number
		out  *uint64
	}{
		{"transaction count", *p.Generator.TxCount, &result.TransactionCount},
		{
			"inputs per transaction",
			p.Generator.InputsPerTx,
			&result.InputsPerTx,
		},
		{
			"outputs per transaction",
			p.Generator.OutputsPerTx,
			&result.OutputsPerTx,
		},
		{"transaction fee", p.Generator.TxFee, &result.FeeLovelace},
	}
	for _, value := range values {
		if *value.out, err = ioUint64(value.name, value.raw); err != nil {
			return nil, err
		}
		if *value.out == 0 {
			return nil, errors.New(
				"resolved IO Plutus workload has a zero generator value",
			)
		}
	}
	return result, nil
}

func (p *IOProfilePlutus) equal(other *IOProfilePlutus) bool {
	if p == nil || other == nil {
		return p == nil && other == nil
	}
	return p.Type == other.Type && p.Script == other.Script &&
		bytes.Equal(p.Redeemer, other.Redeemer) &&
		p.TransactionsPerSecond == other.TransactionsPerSecond &&
		p.TransactionCount == other.TransactionCount &&
		p.InputsPerTx == other.InputsPerTx &&
		p.OutputsPerTx == other.OutputsPerTx &&
		p.FeeLovelace == other.FeeLovelace
}

func (p ioResolvedProfile) genesisGeometry() (IOProfileGenesis, error) {
	var result IOProfileGenesis
	var err error
	if result.SlotDurationNS, err = ioSecondsNS(p.Genesis.SlotDuration); err != nil {
		return result, fmt.Errorf("resolved IO slot duration: %w", err)
	}
	if result.FutureOffsetNS, err = ioSecondsNS(p.Derived.FutureOffset); err != nil {
		return result, fmt.Errorf("resolved IO future offset: %w", err)
	}
	values := []struct {
		name string
		raw  json.Number
		out  *uint64
	}{
		{"epoch length", p.Genesis.EpochLength, &result.EpochLength},
		{
			"security parameter",
			p.Genesis.SecurityParameter,
			&result.SecurityParameter,
		},
		{"UTxO population", p.Genesis.UTxO, &result.UTxO},
		{
			"stake-delegator population",
			p.Derived.StakeDelegators,
			&result.StakeDelegators,
		},
		{"DRep population", p.Genesis.DReps, &result.DReps},
	}
	for _, value := range values {
		*value.out, err = strconv.ParseUint(string(value.raw), 10, 64)
		if err != nil {
			return result, fmt.Errorf(
				"resolved IO %s is not an unsigned integer",
				value.name,
			)
		}
	}
	stuffed, err := strconv.ParseUint(string(p.Derived.UTxOStuffed), 10, 64)
	if err != nil || stuffed != result.UTxO {
		return result, errors.New("resolved IO UTxO populations disagree")
	}
	coefficient, ok := new(
		big.Rat,
	).SetString(string(p.Genesis.ActiveSlotsCoeff))
	if !ok || coefficient.Sign() <= 0 || coefficient.Cmp(big.NewRat(1, 1)) > 0 {
		return result, errors.New(
			"resolved IO active-slots coefficient is invalid",
		)
	}
	result.ActiveSlotsCoefficient = coefficient.RatString()
	if result.SlotDurationNS <= 0 || result.EpochLength == 0 ||
		result.SecurityParameter == 0 || result.FutureOffsetNS < 0 {
		return result, errors.New("resolved IO genesis geometry is incomplete")
	}
	return result, nil
}

func ioSecondsNS(value json.Number) (int64, error) {
	seconds, ok := new(big.Rat).SetString(string(value))
	if !ok {
		return 0, errors.New("duration is not numeric")
	}
	nanoseconds := new(big.Rat).Mul(seconds, big.NewRat(1_000_000_000, 1))
	if !nanoseconds.IsInt() || !nanoseconds.Num().IsInt64() {
		return 0, errors.New("duration is not an exact int64 nanosecond value")
	}
	return nanoseconds.Num().Int64(), nil
}

func (p ioResolvedProfile) lifecycle() (IOProfileLifecycle, error) {
	var result IOProfileLifecycle
	var err error
	if result.GeneratorEpochs, err = ioUint64("generator epochs", p.Generator.Epochs); err != nil {
		return result, err
	}
	if result.GeneratorDurationNS, err = ioSecondsNS(p.Derived.GeneratorDuration); err != nil {
		return result, fmt.Errorf("resolved IO generator duration: %w", err)
	}
	if result.InitCooldownNS, err = ioSecondsNS(p.Generator.InitCooldown); err != nil {
		return result, fmt.Errorf("resolved IO generator cooldown: %w", err)
	}
	if result.ShutdownOnSlotSynced, err = ioOptionalUint64(
		"shutdown slot",
		p.Node.ShutdownOnSlotSynced,
	); err != nil {
		return result, err
	}
	if result.ShutdownOnBlockSynced, err = ioOptionalUint64(
		"shutdown block",
		p.Node.ShutdownOnBlockSynced,
	); err != nil {
		return result, err
	}
	if p.Derived.ShutdownTime != nil {
		value, parseErr := ioSecondsNS(*p.Derived.ShutdownTime)
		if parseErr != nil {
			return result, fmt.Errorf("resolved IO shutdown time: %w", parseErr)
		}
		result.ShutdownTimeNS = &value
	}
	if result.GeneratorEpochs == 0 || result.GeneratorDurationNS <= 0 ||
		result.InitCooldownNS < 0 {
		return result, errors.New("resolved IO lifecycle is incomplete")
	}
	return result, nil
}

func ioUint64(name string, value json.Number) (uint64, error) {
	result, err := strconv.ParseUint(string(value), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("resolved IO %s is not an unsigned integer", name)
	}
	return result, nil
}

func ioOptionalUint64(
	name string,
	value *json.Number,
) (*uint64, error) {
	if value == nil {
		return nil, nil
	}
	result, err := ioUint64(name, *value)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func (l IOProfileLifecycle) equal(other IOProfileLifecycle) bool {
	return l.GeneratorEpochs == other.GeneratorEpochs &&
		l.GeneratorDurationNS == other.GeneratorDurationNS &&
		l.InitCooldownNS == other.InitCooldownNS &&
		optionalUint64Equal(
			l.ShutdownOnSlotSynced,
			other.ShutdownOnSlotSynced,
		) &&
		optionalUint64Equal(
			l.ShutdownOnBlockSynced,
			other.ShutdownOnBlockSynced,
		) &&
		optionalInt64Equal(l.ShutdownTimeNS, other.ShutdownTimeNS)
}

func optionalUint64Equal(left, right *uint64) bool {
	return left == nil && right == nil ||
		left != nil && right != nil && *left == *right
}

func optionalInt64Equal(left, right *int64) bool {
	return left == nil && right == nil ||
		left != nil && right != nil && *left == *right
}

func (i IOProfileInput) validate(
	name string,
	declaredInputs map[string]string,
) error {
	switch i.Disposition {
	case "artifact":
		if !filepath.IsAbs(i.Path) || i.SHA256 == "" || i.Reason != "" {
			return fmt.Errorf(
				"IO profile input %s lacks an absolute artifact identity",
				name,
			)
		}
		if declaredInputs[i.Path] != i.SHA256 {
			return fmt.Errorf(
				"IO profile input %s is not a declared process input",
				name,
			)
		}
		digest, err := FileSHA256(i.Path)
		if err != nil {
			return fmt.Errorf("IO profile input %s: %w", name, err)
		}
		if digest != i.SHA256 {
			return fmt.Errorf("IO profile input %s digest mismatch", name)
		}
	case "not-applicable":
		if i.Path != "" || i.SHA256 != "" || i.Reason == "" {
			return fmt.Errorf(
				"IO profile input %s lacks an explicit non-applicability reason",
				name,
			)
		}
	default:
		return fmt.Errorf(
			"IO profile input %s has an unknown disposition",
			name,
		)
	}
	return nil
}

func (s IOProfileNodeSettings) validate() error {
	if s.TransactionSubmissionStartupNS == nil ||
		*s.TransactionSubmissionStartupNS < 0 ||
		s.StorageBackend == "" || s.RuntimeOptions == nil ||
		s.TracingMode == "" || s.SnapshotPolicy == "" {
		return errors.New("incomplete effective node settings")
	}
	return nil
}
