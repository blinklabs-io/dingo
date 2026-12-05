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
	"math"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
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

// PreflightExternalInputs validates every resolved input declaration and
// returns the immutable digest set that preparers must bind to their process
// specifications. Profile inputs are external evidence: none may be created
// inside the trial output tree whose preparation they authorize.
func (p IOProfileResolution) PreflightExternalInputs(
	outputDirectory string,
) (map[string]string, error) {
	if !filepath.IsAbs(outputDirectory) || filepath.Clean(outputDirectory) != outputDirectory {
		return nil, errors.New(
			"IO profile output directory is not an absolute canonical path",
		)
	}
	canonicalOutput, err := canonicalPathWithMissingSuffix(outputDirectory)
	if err != nil {
		return nil, fmt.Errorf("resolving IO profile output directory: %w", err)
	}
	digests, err := p.DeclaredArtifactDigests()
	if err != nil {
		return nil, err
	}
	for name, input := range p.Inputs {
		switch input.Disposition {
		case "artifact":
			if pathContains(outputDirectory, input.Path) {
				return nil, fmt.Errorf(
					"IO profile input %s is inside the trial output tree",
					name,
				)
			}
			canonicalInput, resolveErr := filepath.EvalSymlinks(input.Path)
			if resolveErr != nil {
				return nil, fmt.Errorf(
					"resolving IO profile input %s: %w",
					name,
					resolveErr,
				)
			}
			if canonicalInput != input.Path {
				return nil, fmt.Errorf(
					"IO profile input %s path is not canonical",
					name,
				)
			}
			if pathContains(canonicalOutput, canonicalInput) {
				return nil, fmt.Errorf(
					"IO profile input %s is inside the trial output tree",
					name,
				)
			}
			digest, hashErr := FileSHA256(input.Path)
			if hashErr != nil {
				return nil, fmt.Errorf("IO profile input %s: %w", name, hashErr)
			}
			if digest != input.SHA256 {
				return nil, fmt.Errorf("IO profile input %s digest mismatch", name)
			}
		case "not-applicable":
		}
	}
	return digests, nil
}

// DeclaredArtifactDigests derives the exact externally checksummed subset from
// the complete resolved-profile input declaration. It does not read files.
func (p IOProfileResolution) DeclaredArtifactDigests() (
	map[string]string,
	error,
) {
	for _, name := range ioProfileRequiredInputs {
		if _, ok := p.Inputs[name]; !ok {
			return nil, fmt.Errorf("IO profile lacks %s applicability", name)
		}
	}
	digests := make(map[string]string)
	for name, input := range p.Inputs {
		if name == "" {
			return nil, errors.New("IO profile contains an unnamed input")
		}
		if err := input.validateDeclaration(name); err != nil {
			return nil, err
		}
		if input.Disposition != "artifact" {
			continue
		}
		if prior, exists := digests[input.Path]; exists && prior != input.SHA256 {
			return nil, fmt.Errorf(
				"IO profile inputs collide at %s",
				input.Path,
			)
		}
		digests[input.Path] = input.SHA256
	}
	return digests, nil
}

func canonicalPathWithMissingSuffix(path string) (string, error) {
	existing := path
	suffix := ""
	for {
		_, err := os.Lstat(existing)
		if err == nil {
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(existing)
		if parent == existing {
			return "", errors.New("path has no existing canonical ancestor")
		}
		suffix = filepath.Join(filepath.Base(existing), suffix)
		existing = parent
	}
	resolved, err := filepath.EvalSymlinks(existing)
	if err != nil {
		return "", err
	}
	return filepath.Join(resolved, suffix), nil
}

func pathContains(root, path string) bool {
	relative, err := filepath.Rel(root, path)
	return err == nil && (relative == "." || relative != ".." &&
		!strings.HasPrefix(relative, ".."+string(filepath.Separator)))
}

// IOProfileNodeSettings retains effective settings that otherwise disappear
// behind preparer defaults. RuntimeOptions must be present even when empty.
type IOProfileNodeSettings struct {
	TransactionSubmissionStartupNS *int64   `json:"transaction_submission_startup_ns"`
	StorageBackend                 string   `json:"storage_backend"`
	RuntimeOptions                 []string `json:"runtime_options"`
	TracingMode                    string   `json:"tracing_mode"`
	SnapshotPolicy                 string   `json:"snapshot_policy"`
	SnapshotIntervalSlots          uint64   `json:"snapshot_interval_slots,omitempty"`
	SnapshotOffsetSlots            uint64   `json:"snapshot_offset_slots,omitempty"`
	SnapshotRetention              uint64   `json:"snapshot_retention,omitempty"`
}

const (
	// IOProfileDingoCoreStorage names the concrete providers accepted by the
	// prepared Dingo ChainSync runtime.
	IOProfileDingoCoreStorage = "blob=badger;metadata=sqlite"
	// IOProfileDingoTracingDisabled records that native Dingo tracing and its
	// tracing stdout sink are both disabled for the no-tracer profiles.
	IOProfileDingoTracingDisabled = "disabled"
)

// IOProfileProcessBinding joins one declared node implementation and selected
// reference configuration to its effective profile settings.
type IOProfileProcessBinding struct {
	Process                  ProcessSpec
	Eligible                 bool
	IsDingo                  bool
	IsReference              bool
	ReferenceTxConfiguration *ReferenceTxConfiguration
}

// IOProfileTracer retains the standalone tracer-service settings selected by
// the resolved profile. It describes the reference workbench service and does
// not declare that the live Dingo preparer can start that service.
type IOProfileTracer struct {
	EKG           bool `json:"ekg"`
	WithResources bool `json:"withresources"`
	Timeseries    bool `json:"timeseries"`
	decoded       bool
	present       uint8
}

const (
	ioProfileTracerEKG uint8 = 1 << iota
	ioProfileTracerWithResources
	ioProfileTracerTimeseries
	ioProfileTracerAllFields = 1<<iota - 1
)

var ioProfileTracerFields = []struct {
	name string
	mask uint8
}{
	{"ekg", ioProfileTracerEKG},
	{"withresources", ioProfileTracerWithResources},
	{"timeseries", ioProfileTracerTimeseries},
}

// UnmarshalJSON retains required-field presence for false-valued toggles.
func (s *IOProfileTracer) UnmarshalJSON(data []byte) error {
	type value IOProfileTracer
	var decoded value
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("declared IO tracer settings have trailing data")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	var present uint8
	for _, field := range ioProfileTracerFields {
		raw, ok := fields[field.name]
		if !ok {
			continue
		}
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return fmt.Errorf(
				"declared IO tracer %s must not be null",
				field.name,
			)
		}
		present |= field.mask
	}
	*s = IOProfileTracer(decoded)
	s.decoded = true
	s.present = present
	return nil
}

func (s IOProfileTracer) validatePresence() error {
	if !s.decoded || s.present == ioProfileTracerAllFields {
		return nil
	}
	for _, field := range ioProfileTracerFields {
		if s.present&field.mask == 0 {
			return fmt.Errorf("declared IO tracer lacks %s", field.name)
		}
	}
	return nil
}

func (s IOProfileTracer) equal(other IOProfileTracer) bool {
	return s.EKG == other.EKG &&
		s.WithResources == other.WithResources &&
		s.Timeseries == other.Timeseries
}

// IOProfileWorkloadEntrypoints retains the entrypoints selected for one
// standalone workbench workload. PreGenerator preserves the distinction
// between an explicit null and a named entrypoint.
type IOProfileWorkloadEntrypoints struct {
	PreGenerator *string `json:"pre_generator"`
	Producers    string  `json:"producers"`
	decoded      bool
	present      uint8
}

const (
	ioProfileWorkloadPreGenerator uint8 = 1 << iota
	ioProfileWorkloadProducers
	ioProfileWorkloadEntrypointsAll = 1<<iota - 1
)

// UnmarshalJSON retains presence for the nullable pre-generator entrypoint.
func (e *IOProfileWorkloadEntrypoints) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return errors.New("IO workload entrypoints must not be null")
	}
	type value IOProfileWorkloadEntrypoints
	var decoded value
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("IO workload entrypoints have trailing data")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	var present uint8
	if _, ok := fields["pre_generator"]; ok {
		present |= ioProfileWorkloadPreGenerator
	}
	if raw, ok := fields["producers"]; ok {
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return errors.New(
				"IO workload producers entrypoint must not be null",
			)
		}
		present |= ioProfileWorkloadProducers
	}
	*e = IOProfileWorkloadEntrypoints(decoded)
	e.decoded = true
	e.present = present
	return nil
}

func (e IOProfileWorkloadEntrypoints) validate() error {
	if e.decoded && e.present != ioProfileWorkloadEntrypointsAll {
		if e.present&ioProfileWorkloadPreGenerator == 0 {
			return errors.New("IO workload entrypoints lack pre_generator")
		}
		return errors.New("IO workload entrypoints lack producers")
	}
	if e.Producers == "" {
		return errors.New("IO workload producers entrypoint is empty")
	}
	if e.PreGenerator != nil && *e.PreGenerator == "" {
		return errors.New("IO workload pre-generator entrypoint is empty")
	}
	return nil
}

func (e IOProfileWorkloadEntrypoints) equal(
	other IOProfileWorkloadEntrypoints,
) bool {
	return optionalStringEqual(e.PreGenerator, other.PreGenerator) &&
		e.Producers == other.Producers
}

// IOProfileWorkload retains one ordered standalone workbench workload
// descriptor. Parameters is normalized JSON and must contain an object.
type IOProfileWorkload struct {
	Name        string                       `json:"name"`
	Parameters  json.RawMessage              `json:"parameters"`
	Entrypoints IOProfileWorkloadEntrypoints `json:"entrypoints"`
	BeforeNodes bool                         `json:"before_nodes"`
	WaitPools   bool                         `json:"wait_pools"`
	decoded     bool
	present     uint8
}

const (
	ioProfileWorkloadName uint8 = 1 << iota
	ioProfileWorkloadParameters
	ioProfileWorkloadEntrypoints
	ioProfileWorkloadBeforeNodes
	ioProfileWorkloadWaitPools
	ioProfileWorkloadAllFields = 1<<iota - 1
)

var ioProfileWorkloadFields = []struct {
	name string
	mask uint8
}{
	{"name", ioProfileWorkloadName},
	{"parameters", ioProfileWorkloadParameters},
	{"entrypoints", ioProfileWorkloadEntrypoints},
	{"before_nodes", ioProfileWorkloadBeforeNodes},
	{"wait_pools", ioProfileWorkloadWaitPools},
}

// UnmarshalJSON retains presence for false and null-valued workload fields.
func (w *IOProfileWorkload) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return errors.New("IO workload must not be null")
	}
	type value IOProfileWorkload
	var decoded value
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("IO workload has trailing data")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	var present uint8
	for _, field := range ioProfileWorkloadFields {
		raw, ok := fields[field.name]
		if !ok {
			continue
		}
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) &&
			field.name != "entrypoints" {
			return fmt.Errorf("IO workload %s must not be null", field.name)
		}
		present |= field.mask
	}
	*w = IOProfileWorkload(decoded)
	w.decoded = true
	w.present = present
	return nil
}

func (w *IOProfileWorkload) normalizeAndValidate() error {
	if w.decoded && w.present != ioProfileWorkloadAllFields {
		for _, field := range ioProfileWorkloadFields {
			if w.present&field.mask == 0 {
				return fmt.Errorf("IO workload lacks %s", field.name)
			}
		}
	}
	if !validIOWorkloadName(w.Name) {
		return fmt.Errorf("invalid IO workload name %q", w.Name)
	}
	if err := w.Entrypoints.validate(); err != nil {
		return err
	}
	normalized, err := normalizeJSON(w.Parameters)
	if err != nil {
		return fmt.Errorf("IO workload parameters: %w", err)
	}
	var object map[string]json.RawMessage
	if err = json.Unmarshal(normalized, &object); err != nil || object == nil {
		return errors.New("IO workload parameters must be an object")
	}
	w.Parameters = normalized
	return nil
}

func (w *IOProfileWorkload) equal(other *IOProfileWorkload) bool {
	return w.Name == other.Name &&
		bytes.Equal(w.Parameters, other.Parameters) &&
		w.Entrypoints.equal(other.Entrypoints) &&
		w.BeforeNodes == other.BeforeNodes &&
		w.WaitPools == other.WaitPools
}

func validIOWorkloadName(name string) bool {
	for i := 0; i < len(name); i++ {
		character := name[i]
		if character >= 'a' && character <= 'z' ||
			character >= 'A' && character <= 'Z' ||
			character >= '0' && character <= '9' && i > 0 ||
			i > 0 && (character == '_' || character == '-') {
			continue
		}
		return false
	}
	return name != ""
}

func validateIOProfileWorkloads(workloads []IOProfileWorkload) error {
	if workloads == nil {
		return errors.New("IO profile lacks workloads")
	}
	names := make(map[string]bool, len(workloads))
	for index := range workloads {
		if err := workloads[index].normalizeAndValidate(); err != nil {
			return fmt.Errorf("IO workload %d: %w", index, err)
		}
		if names[workloads[index].Name] {
			return fmt.Errorf(
				"duplicate IO workload name %q",
				workloads[index].Name,
			)
		}
		names[workloads[index].Name] = true
	}
	return nil
}

// IOProfileReferenceNode retains the reference node settings selected by the
// resolved profile. These values describe the reference process rather than a
// shared implementation-neutral storage, runtime, or tracing configuration.
type IOProfileReferenceNode struct {
	UTxOLSMT         bool     `json:"utxo_lsmt"`
	SSDDirectory     *string  `json:"ssd_directory"`
	TraceForwarding  bool     `json:"trace_forwarding"`
	TracingBackend   string   `json:"tracing_backend"`
	RTSFlagsOverride []string `json:"rts_flags_override"`
	HeapLimit        *uint64  `json:"heap_limit"`
	decoded          bool
	present          uint8
}

const (
	ioReferenceNodeUTxOLSMT uint8 = 1 << iota
	ioReferenceNodeSSDDirectory
	ioReferenceNodeTraceForwarding
	ioReferenceNodeTracingBackend
	ioReferenceNodeRTSFlagsOverride
	ioReferenceNodeHeapLimit
	ioReferenceNodeAllFields = 1<<iota - 1
)

var ioReferenceNodeFields = []struct {
	name     string
	mask     uint8
	nullable bool
}{
	{"utxo_lsmt", ioReferenceNodeUTxOLSMT, false},
	{"ssd_directory", ioReferenceNodeSSDDirectory, true},
	{"trace_forwarding", ioReferenceNodeTraceForwarding, false},
	{"tracing_backend", ioReferenceNodeTracingBackend, false},
	{"rts_flags_override", ioReferenceNodeRTSFlagsOverride, false},
	{"heap_limit", ioReferenceNodeHeapLimit, true},
}

// UnmarshalJSON retains field presence without changing the exported value
// fields callers use to construct reference-node declarations in Go.
func (s *IOProfileReferenceNode) UnmarshalJSON(data []byte) error {
	type value IOProfileReferenceNode
	var decoded value
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("IO reference node settings have trailing data")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	var present uint8
	for _, field := range ioReferenceNodeFields {
		raw, ok := fields[field.name]
		if !ok {
			continue
		}
		if !field.nullable && bytes.Equal(
			bytes.TrimSpace(raw),
			[]byte("null"),
		) {
			return fmt.Errorf(
				"declared IO reference node %s must not be null",
				field.name,
			)
		}
		present |= field.mask
	}
	*s = IOProfileReferenceNode(decoded)
	s.decoded = true
	s.present = present
	return nil
}

func (s IOProfileReferenceNode) validatePresence() error {
	if !s.decoded || s.present == ioReferenceNodeAllFields {
		return nil
	}
	for _, field := range ioReferenceNodeFields {
		if s.present&field.mask == 0 {
			return fmt.Errorf(
				"declared IO reference node lacks %s",
				field.name,
			)
		}
	}
	return nil
}

// IOProfileDeploymentHostVolume is one ordered Nomad host-volume mount from
// the pinned cluster contract.
type IOProfileDeploymentHostVolume struct {
	Destination string `json:"destination"`
	ReadOnly    bool   `json:"read_only"`
	Source      string `json:"source"`
}

// IOProfileDeploymentHostVolumes retains the nullable per-role Nomad mount
// lists. A nil slice is an explicit JSON null; an empty non-nil slice is an
// empty list.
type IOProfileDeploymentHostVolumes struct {
	Explorer []IOProfileDeploymentHostVolume `json:"explorer"`
	Producer []IOProfileDeploymentHostVolume `json:"producer"`
}

// IOProfileDeploymentRoleResources is one Nomad role's resource contract.
type IOProfileDeploymentRoleResources struct {
	Cores     uint64 `json:"cores"`
	Memory    uint64 `json:"memory"`
	MemoryMax uint64 `json:"memory_max"`
}

// IOProfileDeploymentRoleValues retains the explorer and producer values for
// a deployment setting.
type IOProfileDeploymentRoleValues struct {
	Explorer *uint64 `json:"explorer"`
	Producer *uint64 `json:"producer"`
}

// IOProfileDeploymentInstanceTypes retains the AWS instance type for each
// cluster role.
type IOProfileDeploymentInstanceTypes struct {
	Explorer string `json:"explorer"`
	Producer string `json:"producer"`
}

// IOProfileDeploymentAWS retains the pinned AWS cluster settings.
type IOProfileDeploymentAWS struct {
	InstanceType     IOProfileDeploymentInstanceTypes `json:"instance_type"`
	UsePublicRouting bool                             `json:"use_public_routing"`
}

// IOProfileDeploymentResources retains the Nomad resources for both roles.
type IOProfileDeploymentResources struct {
	Explorer IOProfileDeploymentRoleResources `json:"explorer"`
	Producer IOProfileDeploymentRoleResources `json:"producer"`
}

// IOProfileDeploymentNomad retains the pinned Nomad cluster settings.
type IOProfileDeploymentNomad struct {
	Class        string                          `json:"class"`
	FetchLogsSSH bool                            `json:"fetch_logs_ssh"`
	HostVolumes  *IOProfileDeploymentHostVolumes `json:"host_volumes"`
	Namespace    string                          `json:"namespace"`
	Resources    IOProfileDeploymentResources    `json:"resources"`
}

// IOProfileDeployment retains the complete deployment contract selected by a
// resolved profile. The minimun_storage spelling is part of the pinned source
// artifact and is retained exactly.
type IOProfileDeployment struct {
	AWS            IOProfileDeploymentAWS         `json:"aws"`
	KeepRunning    bool                           `json:"keep_running"`
	MinimumStorage *IOProfileDeploymentRoleValues `json:"minimun_storage"`
	Nomad          IOProfileDeploymentNomad       `json:"nomad"`
}

func requireIOJSONFields(
	data []byte,
	object string,
	fields map[string]bool,
) (map[string]json.RawMessage, error) {
	var values map[string]json.RawMessage
	if err := json.Unmarshal(data, &values); err != nil {
		return nil, fmt.Errorf("decode %s: %w", object, err)
	}
	if values == nil {
		return nil, fmt.Errorf("%s must be an object", object)
	}
	for name, nullable := range fields {
		raw, ok := values[name]
		if !ok {
			return nil, fmt.Errorf("%s lacks %s", object, name)
		}
		if !nullable && bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return nil, fmt.Errorf("%s %s must not be null", object, name)
		}
	}
	return values, nil
}

// UnmarshalJSON rejects omitted deployment inputs before they can be confused
// with the nullable values carried by the pinned profile artifact.
func (d *IOProfileDeployment) UnmarshalJSON(data []byte) error {
	type value IOProfileDeployment
	var decoded value
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("IO profile deployment has trailing data")
	}
	cluster, err := requireIOJSONFields(
		data,
		"IO profile deployment",
		map[string]bool{
			"aws": false, "keep_running": false, "minimun_storage": true,
			"nomad": false,
		},
	)
	if err != nil {
		return err
	}
	if storage := cluster["minimun_storage"]; !bytes.Equal(
		bytes.TrimSpace(storage),
		[]byte("null"),
	) {
		if _, err = requireIOJSONFields(
			storage,
			"IO profile minimum storage",
			map[string]bool{"explorer": true, "producer": true},
		); err != nil {
			return err
		}
	}
	aws, err := requireIOJSONFields(
		cluster["aws"],
		"IO profile AWS deployment",
		map[string]bool{"instance_type": false, "use_public_routing": false},
	)
	if err != nil {
		return err
	}
	if _, err = requireIOJSONFields(
		aws["instance_type"],
		"IO profile AWS instance types",
		map[string]bool{"explorer": false, "producer": false},
	); err != nil {
		return err
	}
	nomad, err := requireIOJSONFields(
		cluster["nomad"],
		"IO profile Nomad deployment",
		map[string]bool{
			"class": false, "fetch_logs_ssh": false, "host_volumes": true,
			"namespace": false, "resources": false,
		},
	)
	if err != nil {
		return err
	}
	if volumes := nomad["host_volumes"]; !bytes.Equal(
		bytes.TrimSpace(volumes),
		[]byte("null"),
	) {
		var roles map[string]json.RawMessage
		if roles, err = requireIOJSONFields(
			volumes,
			"IO profile Nomad host volumes",
			map[string]bool{"explorer": true, "producer": true},
		); err != nil {
			return err
		}
		for _, role := range []string{"explorer", "producer"} {
			raw := bytes.TrimSpace(roles[role])
			if bytes.Equal(raw, []byte("null")) {
				continue
			}
			var mounts []json.RawMessage
			if err = json.Unmarshal(raw, &mounts); err != nil || mounts == nil {
				return fmt.Errorf(
					"IO profile Nomad %s host volumes must be an array",
					role,
				)
			}
			for index, mount := range mounts {
				if _, err = requireIOJSONFields(
					mount,
					fmt.Sprintf(
						"IO profile Nomad %s host volume %d",
						role,
						index,
					),
					map[string]bool{
						"destination": false,
						"read_only":   false,
						"source":      false,
					},
				); err != nil {
					return err
				}
			}
		}
	}
	resources, err := requireIOJSONFields(
		nomad["resources"],
		"IO profile Nomad resources",
		map[string]bool{"explorer": false, "producer": false},
	)
	if err != nil {
		return err
	}
	for _, role := range []string{"explorer", "producer"} {
		if _, err = requireIOJSONFields(
			resources[role],
			"IO profile Nomad "+role+" resources",
			map[string]bool{"cores": false, "memory": false, "memory_max": false},
		); err != nil {
			return err
		}
	}
	*d = IOProfileDeployment(decoded)
	return nil
}

func (d IOProfileDeployment) validate() error {
	if d.AWS.InstanceType.Explorer == "" || d.AWS.InstanceType.Producer == "" {
		return errors.New("IO profile deployment lacks an AWS instance type")
	}
	if d.Nomad.Class == "" || d.Nomad.Namespace == "" {
		return errors.New(
			"IO profile deployment lacks a Nomad class or namespace",
		)
	}
	if d.MinimumStorage != nil {
		for _, value := range []*uint64{
			d.MinimumStorage.Explorer,
			d.MinimumStorage.Producer,
		} {
			if value != nil && *value == 0 {
				return errors.New(
					"IO profile deployment has zero minimum storage",
				)
			}
		}
	}
	for _, resources := range []IOProfileDeploymentRoleResources{
		d.Nomad.Resources.Explorer,
		d.Nomad.Resources.Producer,
	} {
		if resources.Cores == 0 || resources.Memory == 0 ||
			resources.MemoryMax < resources.Memory {
			return errors.New(
				"IO profile deployment has invalid Nomad resources",
			)
		}
	}
	if d.Nomad.HostVolumes != nil {
		for _, volumes := range [][]IOProfileDeploymentHostVolume{
			d.Nomad.HostVolumes.Explorer,
			d.Nomad.HostVolumes.Producer,
		} {
			for _, volume := range volumes {
				if volume.Destination == "" || volume.Source == "" {
					return errors.New(
						"IO profile deployment has an incomplete Nomad host volume",
					)
				}
			}
		}
	}
	return nil
}

func (d IOProfileDeployment) equal(other IOProfileDeployment) bool {
	return d.KeepRunning == other.KeepRunning &&
		d.AWS == other.AWS &&
		optionalDeploymentRoleValuesEqual(
			d.MinimumStorage,
			other.MinimumStorage,
		) &&
		d.Nomad.Class == other.Nomad.Class &&
		d.Nomad.FetchLogsSSH == other.Nomad.FetchLogsSSH &&
		d.Nomad.Namespace == other.Nomad.Namespace &&
		d.Nomad.Resources == other.Nomad.Resources &&
		optionalDeploymentHostVolumesEqual(
			d.Nomad.HostVolumes,
			other.Nomad.HostVolumes,
		)
}

func optionalDeploymentRoleValuesEqual(
	left, right *IOProfileDeploymentRoleValues,
) bool {
	return left == nil && right == nil ||
		left != nil && right != nil &&
			optionalUint64Equal(left.Explorer, right.Explorer) &&
			optionalUint64Equal(left.Producer, right.Producer)
}

func optionalDeploymentHostVolumesEqual(
	left, right *IOProfileDeploymentHostVolumes,
) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return (left.Explorer == nil) == (right.Explorer == nil) &&
		(left.Producer == nil) == (right.Producer == nil) &&
		slices.Equal(left.Explorer, right.Explorer) &&
		slices.Equal(left.Producer, right.Producer)
}

func optionalDeploymentEqual(left, right *IOProfileDeployment) bool {
	return left == nil && right == nil ||
		left != nil && right != nil && left.equal(*right)
}

// ValidateDingoComparison rejects reference-only settings that cannot describe
// a matched Dingo execution.
func (s IOProfileReferenceNode) ValidateDingoComparison() error {
	if err := s.validatePresence(); err != nil {
		return err
	}
	if s.UTxOLSMT {
		return errors.New(
			"cardano-node LSMT UTxO storage does not apply to Dingo",
		)
	}
	if s.SSDDirectory != nil {
		return errors.New(
			"cardano-node SSD placement does not apply to Dingo",
		)
	}
	if s.RTSFlagsOverride == nil {
		return errors.New("resolved IO profile lacks GHC RTS options")
	}
	if len(s.RTSFlagsOverride) != 0 {
		return errors.New("GHC RTS options do not apply to Dingo")
	}
	if s.HeapLimit != nil {
		return errors.New("GHC heap limits do not apply to Dingo")
	}
	if s.TracingBackend != "trace-dispatcher" {
		return errors.New(
			"resolved IO profile requires the trace-dispatcher backend",
		)
	}
	return nil
}

const (
	IOProfileSnapshotsDisabled  = "disabled"
	IOProfileSnapshotsScheduled = "scheduled"

	ioDefaultSnapshotIntervalSeconds = uint64(4230)
	ioDefaultSnapshotOffsetSlots     = uint64(1000)
	ioDefaultSnapshotRetention       = uint64(2)
	ioDefaultGeneratorMinimumUTxO    = uint64(10_000_000)
	ioDefaultGeneratorTTL            = uint64(1_000_000)
)

// IOProfileSnapshotPolicy is the effective chain-slot schedule shared by all
// measured nodes. The pinned workbench converts its interval in seconds to
// slots and starts the schedule at OffsetSlots.
type IOProfileSnapshotPolicy struct {
	Mode          string `json:"mode"`
	IntervalSlots uint64 `json:"interval_slots,omitempty"`
	OffsetSlots   uint64 `json:"offset_slots,omitempty"`
	Retention     uint64 `json:"retention,omitempty"`
}

func (p IOProfileSnapshotPolicy) Validate() error {
	switch p.Mode {
	case IOProfileSnapshotsDisabled:
		if p.IntervalSlots != 0 || p.OffsetSlots != 0 || p.Retention != 0 {
			return errors.New("disabled IO snapshot policy has a schedule")
		}
	case IOProfileSnapshotsScheduled:
		if p.IntervalSlots == 0 || p.Retention == 0 {
			return errors.New(
				"scheduled IO snapshot policy lacks an interval or retention",
			)
		}
	default:
		return errors.New("unknown IO snapshot policy")
	}
	return nil
}

// SnapshotPolicy resolves the single effective snapshot policy declared for
// every measured node. A mixed policy cannot establish a matched comparison.
func (p IOProfileResolution) SnapshotPolicy() (IOProfileSnapshotPolicy, error) {
	var result IOProfileSnapshotPolicy
	first := true
	for name, settings := range p.NodeSettings {
		policy := settings.snapshotPolicy()
		if err := policy.Validate(); err != nil {
			return result, fmt.Errorf(
				"IO profile settings for %s: %w",
				name,
				err,
			)
		}
		if first {
			result = policy
			first = false
			continue
		}
		if result != policy {
			return result, errors.New(
				"measured nodes disagree on IO snapshot policy",
			)
		}
	}
	if first {
		return result, errors.New(
			"IO profile lacks measured-node snapshot policy",
		)
	}
	return result, nil
}

func (s IOProfileNodeSettings) snapshotPolicy() IOProfileSnapshotPolicy {
	return IOProfileSnapshotPolicy{
		Mode:          s.SnapshotPolicy,
		IntervalSlots: s.SnapshotIntervalSlots,
		OffsetSlots:   s.SnapshotOffsetSlots,
		Retention:     s.SnapshotRetention,
	}
}

// IOProfileGenesis retains the effective genesis geometry and state-population
// contract from the resolved profile. ActiveSlotsCoefficient is a canonical
// rational so decimal spelling changes cannot disguise a different value.
type IOProfileGenesis struct {
	SlotDurationNS         int64  `json:"slot_duration_ns"`
	EpochLength            uint64 `json:"epoch_length"`
	ActiveSlotsCoefficient string `json:"active_slots_coefficient"`
	SecurityParameter      uint64 `json:"security_parameter"`
	GenesisKeys            uint64 `json:"genesis_keys"`
	UTxOKeys               uint64 `json:"utxo_keys"`
	PerPoolBalance         uint64 `json:"per_pool_balance"`
	DelegatedSupply        uint64 `json:"delegated_supply"`
	FundsBalance           uint64 `json:"funds_balance"`
	TotalSupply            uint64 `json:"total_supply"`
	UTxO                   uint64 `json:"utxo"`
	StakeDelegators        uint64 `json:"stake_delegators"`
	DReps                  uint64 `json:"dreps"`
	FutureOffsetNS         int64  `json:"future_offset_ns"`
}

// IOProfileLifecycle retains the scenario-applicable generator and node
// termination contract. Nil shutdown fields remain distinct from zero-valued
// targets.
type IOProfileLifecycle struct {
	GeneratorEpochs       uint64  `json:"generator_epochs"`
	GeneratorDurationNS   int64   `json:"generator_duration_ns"`
	InitCooldownNS        int64   `json:"init_cooldown_ns"`
	ShutdownOnSlotSynced  *uint64 `json:"shutdown_on_slot_synced"`
	ShutdownOnBlockSynced *uint64 `json:"shutdown_on_block_synced"`
	ShutdownTimeNS        *int64  `json:"shutdown_time_ns"`
}

// IOProfileGenerator retains the effective ordinary value-generator workload.
// The rate is a canonical rational so decimal spelling changes cannot disguise
// a different offered load. MinimumUTxOLovelace and TTL are the defaults wired
// into the pinned service and generator after the resolved profile is applied.
type IOProfileGenerator struct {
	TransactionsPerSecond string `json:"transactions_per_second"`
	TransactionCount      uint64 `json:"transaction_count"`
	InputsPerTx           uint64 `json:"inputs_per_tx"`
	OutputsPerTx          uint64 `json:"outputs_per_tx"`
	FeeLovelace           uint64 `json:"fee_lovelace"`
	MinimumUTxOLovelace   uint64 `json:"minimum_utxo_lovelace"`
	AddTxSize             uint64 `json:"add_tx_size"`
	TTL                   uint64 `json:"ttl"`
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

// IOProfileTopology retains the resolved workbench composition that determines
// the measured node, pool and network shape. Locations preserve registry order.
type IOProfileTopology struct {
	Locations         []string `json:"locations"`
	Kind              string   `json:"kind"`
	Hosts             uint64   `json:"hosts"`
	BFTHosts          uint64   `json:"bft_hosts"`
	PoolHosts         uint64   `json:"pool_hosts"`
	SingularHosts     uint64   `json:"singular_hosts"`
	DenseHosts        uint64   `json:"dense_hosts"`
	DensePoolDensity  uint64   `json:"dense_pool_density"`
	Pools             uint64   `json:"pools"`
	SingularPools     uint64   `json:"singular_pools"`
	DensePools        uint64   `json:"dense_pools"`
	WithProxy         bool     `json:"with_proxy"`
	WithExplorer      bool     `json:"with_explorer"`
	WithChainDBServer bool     `json:"with_chaindb_server"`
}

const (
	IOProfileChainSyncRoleChainDBServer = "chaindb_server"
	IOProfileChainSyncRoleExplorer      = "explorer"

	// IOProfileChainSyncExecutionBlocker directs no-tracer profiles to the
	// dedicated lifecycle that owns their prepared execution contract.
	IOProfileChainSyncExecutionBlocker = "a dedicated prepared ChainSync lifecycle is required"
	// IOProfileChainSyncTracerExecutionBlocker names the declaration required
	// when a tracer-backed profile is selected without its composed plan.
	IOProfileChainSyncTracerExecutionBlocker = "an explicit tracer-backed ChainSync reference plan is required"
)

// IOProfileChainSyncRole retains one semantic role's cardano-node Workbench
// ChainDB coordinates. LedgerSnapshotSlot is a reference-node startup restore
// point, not a ChainSync intersection or a Dingo ledger-state artifact.
type IOProfileChainSyncRole struct {
	Role               string                 `json:"role"`
	MainnetChunk       uint64                 `json:"mainnet_chunk"`
	LedgerSnapshotSlot uint64                 `json:"ledger_snapshot_slot"`
	CertifiedPrefix    mithrilidentity.Prefix `json:"certified_prefix"`
}

// IOProfileChainSyncReference retains the resolved reference scenario shape.
// Its certified prefixes identify the exact authenticated immutable manifests
// and full boundary points. The dedicated Dingo-only lifecycle can materialize
// and import these identities; the reference value alone does not claim that a
// run completed or produced the profile's measurement and evidence set.
type IOProfileChainSyncReference struct {
	Preset               string                 `json:"preset"`
	ChainDBServer        IOProfileChainSyncRole `json:"chaindb_server"`
	Explorer             IOProfileChainSyncRole `json:"explorer"`
	ShutdownOnSlotSynced uint64                 `json:"shutdown_on_slot_synced"`
}

func (r IOProfileChainSyncReference) validate() error {
	if err := r.validateWorkbenchCoordinates(); err != nil {
		return err
	}
	if r.ChainDBServer.CertifiedPrefix.LastImmutable !=
		r.ChainDBServer.MainnetChunk ||
		r.Explorer.CertifiedPrefix.LastImmutable != r.Explorer.MainnetChunk ||
		r.ChainDBServer.CertifiedPrefix.Artifact !=
			r.Explorer.CertifiedPrefix.Artifact ||
		r.ChainDBServer.CertifiedPrefix.MerkleRoot !=
			r.Explorer.CertifiedPrefix.MerkleRoot {
		return errors.New("IO ChainSync reference shape is inconsistent")
	}
	if err := r.ChainDBServer.CertifiedPrefix.Validate(); err != nil {
		return fmt.Errorf("IO ChainSync server certified prefix: %w", err)
	}
	if err := r.Explorer.CertifiedPrefix.Validate(); err != nil {
		return fmt.Errorf("IO ChainSync explorer certified prefix: %w", err)
	}
	return nil
}

func (r IOProfileChainSyncReference) validateWorkbenchCoordinates() error {
	if r.Preset != "mainnet" ||
		r.ChainDBServer.Role != IOProfileChainSyncRoleChainDBServer ||
		r.Explorer.Role != IOProfileChainSyncRoleExplorer ||
		r.ShutdownOnSlotSynced == 0 ||
		r.ChainDBServer.LedgerSnapshotSlot != r.ShutdownOnSlotSynced ||
		r.Explorer.MainnetChunk > r.ChainDBServer.MainnetChunk ||
		r.Explorer.LedgerSnapshotSlot > r.ChainDBServer.LedgerSnapshotSlot {
		return errors.New("IO ChainSync reference shape is inconsistent")
	}
	return nil
}

func (r IOProfileChainSyncReference) equal(
	other *IOProfileChainSyncReference,
) bool {
	return other != nil && r == *other
}

func (r IOProfileChainSyncReference) equalWorkbenchCoordinates(
	other *IOProfileChainSyncReference,
) bool {
	return other != nil && r.Preset == other.Preset &&
		r.ChainDBServer.Role == other.ChainDBServer.Role &&
		r.ChainDBServer.MainnetChunk == other.ChainDBServer.MainnetChunk &&
		r.ChainDBServer.LedgerSnapshotSlot ==
			other.ChainDBServer.LedgerSnapshotSlot &&
		r.Explorer.Role == other.Explorer.Role &&
		r.Explorer.MainnetChunk == other.Explorer.MainnetChunk &&
		r.Explorer.LedgerSnapshotSlot == other.Explorer.LedgerSnapshotSlot &&
		r.ShutdownOnSlotSynced == other.ShutdownOnSlotSynced
}

// UnmarshalJSON requires every semantic role field and rejects extensions.
// Pointers retain presence for the valid zero-valued explorer coordinates.
func (r *IOProfileChainSyncRole) UnmarshalJSON(data []byte) error {
	var raw struct {
		Role               *string                 `json:"role"`
		MainnetChunk       *uint64                 `json:"mainnet_chunk"`
		LedgerSnapshotSlot *uint64                 `json:"ledger_snapshot_slot"`
		CertifiedPrefix    *mithrilidentity.Prefix `json:"certified_prefix"`
	}
	if err := decodeStrictResolvedObject(
		data,
		&raw,
		"IO ChainSync role",
	); err != nil {
		return err
	}
	if raw.Role == nil || raw.MainnetChunk == nil ||
		raw.LedgerSnapshotSlot == nil || raw.CertifiedPrefix == nil {
		return errors.New("IO ChainSync role is incomplete")
	}
	*r = IOProfileChainSyncRole{
		Role:               *raw.Role,
		MainnetChunk:       *raw.MainnetChunk,
		LedgerSnapshotSlot: *raw.LedgerSnapshotSlot,
		CertifiedPrefix:    *raw.CertifiedPrefix,
	}
	return nil
}

// UnmarshalJSON requires the complete reference shape and rejects extensions.
func (r *IOProfileChainSyncReference) UnmarshalJSON(data []byte) error {
	var raw struct {
		Preset               *string                 `json:"preset"`
		ChainDBServer        *IOProfileChainSyncRole `json:"chaindb_server"`
		Explorer             *IOProfileChainSyncRole `json:"explorer"`
		ShutdownOnSlotSynced *uint64                 `json:"shutdown_on_slot_synced"`
	}
	if err := decodeStrictResolvedObject(
		data,
		&raw,
		"IO ChainSync reference",
	); err != nil {
		return err
	}
	if raw.Preset == nil || raw.ChainDBServer == nil || raw.Explorer == nil ||
		raw.ShutdownOnSlotSynced == nil {
		return errors.New("IO ChainSync reference is incomplete")
	}
	*r = IOProfileChainSyncReference{
		Preset:               *raw.Preset,
		ChainDBServer:        *raw.ChainDBServer,
		Explorer:             *raw.Explorer,
		ShutdownOnSlotSynced: *raw.ShutdownOnSlotSynced,
	}
	return r.validate()
}

// Validate rejects composition values that cannot describe the pinned node
// specification rules.
func (t IOProfileTopology) Validate() error {
	return t.validateForScenario("fixed-loaded")
}

func (t IOProfileTopology) validateForScenario(scenario string) error {
	if len(t.Locations) == 0 {
		return errors.New("IO profile topology lacks locations")
	}
	if slices.Contains(t.Locations, "") {
		return errors.New("IO profile topology contains an empty location")
	}
	switch t.Kind {
	case "line", "uni-circle", "torus", "torus-dense":
	default:
		return errors.New("IO profile topology has an unknown network shape")
	}
	if scenario == "chainsync" {
		if !slices.Equal(t.Locations, []string{"loopback"}) ||
			t.Kind != "uni-circle" || t.Hosts != 0 || t.BFTHosts != 0 ||
			t.PoolHosts != 0 || t.SingularHosts != 0 || t.DenseHosts != 0 ||
			t.DensePoolDensity != 1 || t.Pools != 0 || t.SingularPools != 0 ||
			t.DensePools != 0 || t.WithProxy || !t.WithExplorer ||
			!t.WithChainDBServer {
			return errors.New(
				"IO ChainSync topology must be the exact loopback server/explorer shape",
			)
		}
		return nil
	}
	extraHosts := uint64(0)
	if t.WithProxy {
		extraHosts++
	}
	if t.WithChainDBServer {
		extraHosts++
	}
	if t.Hosts == 0 || t.DensePoolDensity == 0 ||
		t.Hosts > math.MaxUint64-extraHosts ||
		t.BFTHosts > math.MaxUint64-t.PoolHosts ||
		t.Hosts != t.BFTHosts+t.PoolHosts ||
		t.SingularHosts > math.MaxUint64-t.DenseHosts ||
		t.PoolHosts != t.SingularHosts+t.DenseHosts ||
		t.SingularPools > math.MaxUint64-t.DensePools ||
		t.Pools != t.SingularPools+t.DensePools ||
		t.SingularPools != t.SingularHosts ||
		t.DenseHosts > math.MaxUint64/t.DensePoolDensity ||
		t.DensePools != t.DenseHosts*t.DensePoolDensity {
		return errors.New(
			"IO profile topology has inconsistent host or pool counts",
		)
	}
	return nil
}

func (t IOProfileTopology) equal(other IOProfileTopology) bool {
	return slices.Equal(t.Locations, other.Locations) &&
		t.Kind == other.Kind && t.Hosts == other.Hosts &&
		t.BFTHosts == other.BFTHosts && t.PoolHosts == other.PoolHosts &&
		t.SingularHosts == other.SingularHosts &&
		t.DenseHosts == other.DenseHosts &&
		t.DensePoolDensity == other.DensePoolDensity &&
		t.Pools == other.Pools && t.SingularPools == other.SingularPools &&
		t.DensePools == other.DensePools && t.WithProxy == other.WithProxy &&
		t.WithExplorer == other.WithExplorer &&
		t.WithChainDBServer == other.WithChainDBServer
}

func (t IOProfileTopology) measuredNodes() uint64 {
	result := t.Hosts
	if t.WithProxy {
		result++
	}
	if t.WithChainDBServer {
		result++
	}
	return result
}

// IOProfileResolution binds a measured trial to one resolved profile from the
// pinned reference registry. It does not infer applicability from profile
// names or replace artifacts with preparer defaults.
type IOProfileResolution struct {
	SourceRevision     string                           `json:"source_revision"`
	Name               string                           `json:"name"`
	Family             string                           `json:"family"`
	Scenario           string                           `json:"scenario"`
	EnableP2P          bool                             `json:"enable_p2p"`
	PopulationIdentity string                           `json:"population_identity"`
	MeasurementNS      int64                            `json:"measurement_ns"`
	Genesis            IOProfileGenesis                 `json:"genesis"`
	Topology           IOProfileTopology                `json:"topology"`
	ChainSync          *IOProfileChainSyncReference     `json:"chainsync,omitempty"`
	Lifecycle          IOProfileLifecycle               `json:"lifecycle"`
	Generator          IOProfileGenerator               `json:"generator"`
	Plutus             *IOProfilePlutus                 `json:"plutus,omitempty"`
	Cluster            *IOProfileDeployment             `json:"cluster"`
	Inputs             map[string]IOProfileInput        `json:"inputs"`
	ArtifactRevisions  map[string]string                `json:"artifact_revisions"`
	Tracer             *IOProfileTracer                 `json:"tracer"`
	Workloads          []IOProfileWorkload              `json:"workloads"`
	ReferenceNode      IOProfileReferenceNode           `json:"reference_node"`
	NodeSettings       map[string]IOProfileNodeSettings `json:"node_settings"`
}

// Validate checks that a profile identity is complete, matches the measured
// window and refers only to checksummed inputs already declared by processes.
func (p IOProfileResolution) Validate(
	measurementNS int64,
	eligibleNodes []string,
	declaredInputs map[string]string,
) error {
	return p.validate(
		measurementNS,
		eligibleNodes,
		declaredInputs,
		false,
	)
}

func (p IOProfileResolution) validate(
	measurementNS int64,
	eligibleNodes []string,
	declaredInputs map[string]string,
	allowReferenceChainSyncEvidence bool,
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
	allowMissing := allowReferenceChainSyncEvidence &&
		entry.ResolutionInputContract.State == IOProfileResolutionMissingContract &&
		p.Scenario == "chainsync" &&
		(p.Name == "chainsync-early-byron" ||
			p.Name == "chainsync-early-alonzo")
	if entry.ResolutionInputContract.State != IOProfileResolutionInputsRepresented &&
		!allowMissing {
		if entry.ResolutionInputContract.State == IOProfileResolutionMissingContract {
			input, exists := p.Inputs["resolved-profile"]
			if !exists {
				return errors.New(
					"missing-contract IO profile lacks its resolved profile artifact",
				)
			}
			if err := input.validate("resolved-profile", declaredInputs); err != nil {
				return err
			}
			if err := p.validateMissingResolutionReference(input, entry); err != nil {
				return err
			}
		}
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
	if err := p.validateResolved(
		p.Inputs["resolved-profile"],
		entry,
	); err != nil {
		return err
	}
	if p.Scenario != "chainsync" {
		if _, err := LoadIOProfileTopologyArtifact(
			p.Topology,
			p.Inputs["topology"],
		); err != nil {
			return fmt.Errorf("validating IO topology artifact: %w", err)
		}
	}
	if uint64(len(eligibleNodes)) != p.Topology.measuredNodes() {
		return errors.New(
			"measured node count differs from the resolved IO profile topology",
		)
	}
	wanted := make(map[string]bool, len(eligibleNodes))
	for _, name := range eligibleNodes {
		if wanted[name] {
			return fmt.Errorf("IO profile repeats measured node %s", name)
		}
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

// ValidateReferenceChainSyncEvidence validates the source-bound tracer profile
// through the measurement/evidence boundary while its execution composition
// remains a separately tracked contract.
func (p IOProfileResolution) ValidateReferenceChainSyncEvidence(
	measurementNS int64,
	measuredNode string,
	declaredInputs map[string]string,
) error {
	if p.Name != "chainsync-early-byron" &&
		p.Name != "chainsync-early-alonzo" {
		return errors.New(
			"reference ChainSync evidence requires a pinned tracer-backed profile",
		)
	}
	if err := p.validate(
		measurementNS,
		[]string{measuredNode},
		declaredInputs,
		true,
	); err != nil {
		return err
	}
	if p.Lifecycle.ShutdownTimeNS == nil ||
		*p.Lifecycle.ShutdownTimeNS != measurementNS ||
		p.Tracer == nil || p.Tracer.EKG || p.Tracer.WithResources ||
		p.Tracer.Timeseries || !p.ReferenceNode.TraceForwarding ||
		p.ReferenceNode.TracingBackend != "trace-dispatcher" {
		return errors.New(
			"reference ChainSync evidence differs from its source-bound tracer settings",
		)
	}
	return nil
}

// ValidatePreparedChainSync validates the complete no-tracer profile contract
// used by the dedicated Dingo ChainSync lifecycle.
func (p IOProfileResolution) ValidatePreparedChainSync(
	measurementNS int64,
	measuredNode string,
	declaredInputs map[string]string,
) error {
	entry, ok := ioProfileCatalogByName[p.Name]
	if p.SourceRevision != IOProfileSourceRevision || !ok ||
		p.Family != entry.Family ||
		p.PopulationIdentity != entry.PopulationIdentity ||
		p.Scenario != "chainsync" || entry.Scenario != "chainsync" {
		return errors.New("unknown or unpinned IO ChainSync profile identity")
	}
	if p.Name != "chainsync-early-byron-notracer" &&
		p.Name != "chainsync-early-alonzo-notracer" {
		return errors.New(
			"prepared Dingo ChainSync requires a pinned no-tracer profile",
		)
	}
	if err := p.Validate(
		measurementNS,
		[]string{measuredNode},
		declaredInputs,
	); err != nil {
		return err
	}
	if p.Lifecycle.ShutdownTimeNS == nil ||
		p.MeasurementNS != *p.Lifecycle.ShutdownTimeNS ||
		measurementNS != *p.Lifecycle.ShutdownTimeNS {
		return errors.New(
			"prepared ChainSync watchdog differs from the source-bound shutdown time",
		)
	}
	if len(p.ArtifactRevisions) != 1 ||
		p.ArtifactRevisions["cardano-node"] != IOProfileSourceRevision {
		return errors.New(
			"prepared ChainSync artifact revision differs from the pinned source",
		)
	}
	if len(p.Inputs) != len(ioProfileRequiredInputs) {
		return errors.New(
			"prepared ChainSync input dispositions are incomplete",
		)
	}
	for _, name := range ioProfileRequiredInputs {
		input, exists := p.Inputs[name]
		if !exists {
			return fmt.Errorf(
				"prepared ChainSync lacks %s input disposition",
				name,
			)
		}
		want := "not-applicable"
		if name == "resolved-profile" {
			want = "artifact"
		}
		if input.Disposition != want {
			return fmt.Errorf(
				"prepared ChainSync %s input has the wrong disposition",
				name,
			)
		}
	}
	settings := p.NodeSettings[measuredNode]
	if settings.TransactionSubmissionStartupNS != nil ||
		settings.StorageBackend != IOProfileDingoCoreStorage ||
		settings.RuntimeOptions == nil || len(settings.RuntimeOptions) != 0 ||
		settings.TracingMode != IOProfileDingoTracingDisabled {
		return errors.New(
			"prepared ChainSync measured-node settings differ from Dingo execution",
		)
	}
	return nil
}

// ValidateProcessSettings requires implementation-specific profile settings
// to match every eligible process and its selected configuration.
func (p IOProfileResolution) ValidateProcessSettings(
	bindings []IOProfileProcessBinding,
) error {
	for _, binding := range bindings {
		if !binding.Eligible {
			continue
		}
		if binding.Process.Name == "" ||
			binding.IsDingo == binding.IsReference {
			return errors.New(
				"eligible IO profile process has an ambiguous implementation",
			)
		}
		settings, ok := p.NodeSettings[binding.Process.Name]
		if !ok {
			return fmt.Errorf(
				"eligible node %s lacks effective IO profile settings",
				binding.Process.Name,
			)
		}
		if binding.IsReference {
			if binding.ReferenceTxConfiguration == nil {
				return errors.New(
					"eligible reference node lacks its selected transaction configuration",
				)
			}
			if err := binding.ReferenceTxConfiguration.Validate(
				binding.Process,
			); err != nil {
				return err
			}
			if settings.TransactionSubmissionStartupNS == nil ||
				*settings.TransactionSubmissionStartupNS != 0 {
				return errors.New(
					"eligible reference node requires zero transaction-submission startup delay",
				)
			}
			continue
		}
		if settings.TransactionSubmissionStartupNS != nil {
			return errors.New(
				"dingo transaction-submission startup delay does not apply",
			)
		}
	}
	return nil
}

type ioResolvedChainDBCoordinates struct {
	ChainDBServer *json.Number `json:"chaindb_server"`
	Explorer      *json.Number `json:"explorer"`
}

func (c *ioResolvedChainDBCoordinates) UnmarshalJSON(data []byte) error {
	type plain ioResolvedChainDBCoordinates
	return decodeStrictResolvedObject(
		data,
		(*plain)(c),
		"resolved IO ChainDB coordinates",
	)
}

type ioResolvedChainDB struct {
	MainnetChunks  ioResolvedChainDBCoordinates `json:"mainnet_chunks"`
	LedgerSnapshot ioResolvedChainDBCoordinates `json:"ledger_snapshot"`
}

func (c *ioResolvedChainDB) UnmarshalJSON(data []byte) error {
	type plain ioResolvedChainDB
	return decodeStrictResolvedObject(
		data,
		(*plain)(c),
		"resolved IO ChainDB settings",
	)
}

type ioResolvedComposition struct {
	Locations         []string    `json:"locations"`
	BFTHosts          json.Number `json:"n_bft_hosts"`
	SingularHosts     json.Number `json:"n_singular_hosts"`
	DenseHosts        json.Number `json:"n_dense_hosts"`
	DensePoolDensity  json.Number `json:"dense_pool_density"`
	WithProxy         *bool       `json:"with_proxy"`
	WithExplorer      bool        `json:"with_explorer"`
	Kind              string      `json:"topology"`
	WithChainDBServer *bool       `json:"with_chaindb_server"`
	Hosts             json.Number `json:"n_hosts"`
	Pools             json.Number `json:"n_pools"`
	SingularPools     json.Number `json:"n_singular_pools"`
	DensePools        json.Number `json:"n_dense_pools"`
	PoolHosts         json.Number `json:"n_pool_hosts"`
}

func (c *ioResolvedComposition) UnmarshalJSON(data []byte) error {
	type plain ioResolvedComposition
	return decodeStrictResolvedObject(
		data,
		(*plain)(c),
		"resolved IO composition",
	)
}

type ioResolvedNode struct {
	UTxOLSMT              *bool            `json:"utxo_lsmt"`
	SSDDirectory          ioNullableString `json:"ssd_directory"`
	TraceForwarding       *bool            `json:"tracer"`
	TracingBackend        *string          `json:"tracing_backend"`
	RTSFlagsOverride      *[]string        `json:"rts_flags_override"`
	HeapLimit             ioNullableNumber `json:"heap_limit"`
	ShutdownOnSlotSynced  *json.Number     `json:"shutdown_on_slot_synced"`
	ShutdownOnBlockSynced ioNullableNumber `json:"shutdown_on_block_synced"`
	SnapshotInterval      *json.Number     `json:"snapshot_interval_override"`
	SnapshotOffset        *json.Number     `json:"slot_offset_override"`
	Verbatim              struct {
		EnableP2P *bool `json:"EnableP2P"`
	} `json:"verbatim"`
}

func (n *ioResolvedNode) UnmarshalJSON(data []byte) error {
	type plain ioResolvedNode
	return decodeStrictResolvedObject(
		data,
		(*plain)(n),
		"resolved IO node settings",
	)
}

type ioResolvedProfile struct {
	Name      string               `json:"name"`
	Scenario  string               `json:"scenario"`
	Preset    string               `json:"preset"`
	Cluster   ioNullableDeployment `json:"cluster"`
	Workloads []IOProfileWorkload  `json:"workloads"`
	ChainDB   ioResolvedChainDB    `json:"chaindb"`

	Composition ioResolvedComposition `json:"composition"`
	Genesis     struct {
		SlotDuration      json.Number `json:"slot_duration"`
		EpochLength       json.Number `json:"epoch_length"`
		ActiveSlotsCoeff  json.Number `json:"active_slots_coeff"`
		SecurityParameter json.Number `json:"parameter_k"`
		UTxOKeys          json.Number `json:"utxo_keys"`
		PerPoolBalance    json.Number `json:"per_pool_balance"`
		PoolCoin          json.Number `json:"pool_coin"`
		FundsBalance      json.Number `json:"funds_balance"`
		UTxO              json.Number `json:"utxo"`
		DReps             json.Number `json:"dreps"`
		Shelley           struct {
			ProtocolParams struct {
				ProtocolVersion struct {
					Major json.Number `json:"major"`
					Minor json.Number `json:"minor"`
				} `json:"protocolVersion"`
			} `json:"protocolParams"`
		} `json:"shelley"`
		Alonzo struct {
			MaxBlockExUnits ioResolvedExecutionUnits `json:"maxBlockExUnits"`
			MaxTxExUnits    ioResolvedExecutionUnits `json:"maxTxExUnits"`
			CostModels      json.RawMessage          `json:"costModels"`
			ExtraConfig     struct {
				CostModels json.RawMessage `json:"costModels"`
			} `json:"extraConfig"`
		} `json:"alonzo"`
		Conway struct {
			PlutusV3CostModel json.RawMessage `json:"plutusV3CostModel"`
		} `json:"conway"`
	} `json:"genesis"`
	Generator struct {
		Epochs       json.Number  `json:"epochs"`
		InitCooldown json.Number  `json:"init_cooldown"`
		TPS          json.Number  `json:"tps"`
		InputsPerTx  json.Number  `json:"inputs_per_tx"`
		OutputsPerTx json.Number  `json:"outputs_per_tx"`
		TxFee        json.Number  `json:"tx_fee"`
		TxCount      *json.Number `json:"tx_count"`
		AddTxSize    json.Number  `json:"add_tx_size"`
		Plutus       struct {
			Type     *string         `json:"type"`
			Script   *string         `json:"script"`
			Redeemer json.RawMessage `json:"redeemer"`
		} `json:"plutus"`
	} `json:"generator"`
	Tracer  *ioResolvedTracer `json:"tracer"`
	Node    ioResolvedNode    `json:"node"`
	Derived struct {
		StakeDelegators   json.Number  `json:"delegators_effective"`
		UTxOStuffed       json.Number  `json:"utxo_stuffed"`
		DelegatedSupply   json.Number  `json:"supply_delegated"`
		TotalSupply       json.Number  `json:"supply_total"`
		FutureOffset      json.Number  `json:"genesis_future_offset"`
		GeneratorDuration json.Number  `json:"generator_duration"`
		ShutdownTime      *json.Number `json:"shutdown_time"`
	} `json:"derived"`
}

type ioResolvedExecutionUnits struct {
	Memory json.Number `json:"exUnitsMem"`
	Steps  json.Number `json:"exUnitsSteps"`
}

type ioResolvedTracer struct {
	EKG           *bool `json:"ekg"`
	WithResources *bool `json:"withresources"`
	Timeseries    *bool `json:"timeseries"`
}

func (t *ioResolvedTracer) UnmarshalJSON(data []byte) error {
	type plain ioResolvedTracer
	return decodeStrictResolvedObject(
		data,
		(*plain)(t),
		"resolved IO tracer settings",
	)
}

func decodeStrictResolvedObject(data []byte, target any, name string) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%s have trailing data", name)
	}
	return nil
}

type ioNullableString struct {
	present bool
	value   *string
}

type ioNullableDeployment struct {
	present bool
	value   *IOProfileDeployment
}

func (v *ioNullableDeployment) UnmarshalJSON(data []byte) error {
	v.present = true
	data = bytes.TrimSpace(data)
	if bytes.Equal(data, []byte("null")) {
		v.value = nil
		return nil
	}
	var value IOProfileDeployment
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	v.value = &value
	return nil
}

func (v *ioNullableString) UnmarshalJSON(data []byte) error {
	v.present = true
	data = bytes.TrimSpace(data)
	if bytes.Equal(data, []byte("null")) {
		v.value = nil
		return nil
	}
	var value string
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	v.value = &value
	return nil
}

type ioNullableNumber struct {
	present bool
	value   *json.Number
}

func (v *ioNullableNumber) UnmarshalJSON(data []byte) error {
	v.present = true
	data = bytes.TrimSpace(data)
	if bytes.Equal(data, []byte("null")) {
		v.value = nil
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var raw any
	if err := decoder.Decode(&raw); err != nil {
		return err
	}
	value, ok := raw.(json.Number)
	if !ok {
		return errors.New("expected a JSON number or null")
	}
	v.value = &value
	return nil
}

type ioProfileScenarioContract struct {
	name               string
	usesGenerator      bool
	requiresSyncTarget bool
}

func loadIOResolvedProfile(input IOProfileInput) (ioResolvedProfile, error) {
	var resolved ioResolvedProfile
	if input.Disposition != "artifact" {
		return resolved, errors.New("resolved IO profile must be an artifact")
	}
	data, err := os.ReadFile(input.Path)
	if err != nil {
		return resolved, fmt.Errorf("reading resolved IO profile: %w", err)
	}
	digest := sha256.Sum256(data)
	if hex.EncodeToString(digest[:]) != input.SHA256 {
		return resolved, errors.New(
			"resolved IO profile changed after input validation",
		)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err = decoder.Decode(&resolved); err != nil {
		return resolved, fmt.Errorf("decoding resolved IO profile: %w", err)
	}
	var trailing any
	if err = decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return resolved, errors.New("resolved IO profile has trailing data")
	}
	return resolved, nil
}

func (p IOProfileResolution) validateMissingResolutionReference(
	input IOProfileInput,
	entry IOProfileCatalogEntry,
) error {
	resolved, err := loadIOResolvedProfile(input)
	if err != nil {
		return err
	}
	if resolved.Name != p.Name || resolved.Scenario != entry.Scenario ||
		p.Scenario != entry.Scenario {
		return errors.New(
			"missing-contract IO profile identity differs from the pinned catalog",
		)
	}
	wantTopology, err := resolved.topology()
	if err != nil {
		return err
	}
	if !p.Topology.equal(wantTopology) {
		return errors.New(
			"declared IO topology differs from the resolved profile",
		)
	}
	return p.validateChainSyncReference(resolved, entry.ChainSyncReference)
}

func (p IOProfileResolution) validateResolved(
	input IOProfileInput,
	entry IOProfileCatalogEntry,
) error {
	resolved, err := loadIOResolvedProfile(input)
	if err != nil {
		return err
	}
	expectedScenario := entry.Scenario
	requiresDeployment := entry.ResolutionInputContract.RequiresDeployment
	if resolved.Name != p.Name {
		return errors.New(
			"resolved IO profile name differs from its declared identity",
		)
	}
	if err = validateIOProfileScenario("catalog", expectedScenario); err != nil {
		return err
	}
	if err = validateIOProfileScenario("declared", p.Scenario); err != nil {
		return err
	}
	if p.Scenario != expectedScenario {
		return errors.New(
			"declared IO scenario differs from the profile catalog",
		)
	}
	if err = validateIOProfileScenario("resolved", resolved.Scenario); err != nil {
		return err
	}
	if resolved.Scenario != expectedScenario {
		return errors.New(
			"resolved IO scenario differs from the profile catalog",
		)
	}
	if err = p.validateChainSyncReference(
		resolved,
		entry.ChainSyncReference,
	); err != nil {
		return err
	}
	contract, err := resolved.scenarioContract()
	if err != nil {
		return err
	}
	if resolved.Node.Verbatim.EnableP2P == nil {
		return errors.New("resolved IO profile EnableP2P is missing")
	}
	if !*resolved.Node.Verbatim.EnableP2P {
		return errors.New("resolved IO profile EnableP2P must be true")
	}
	if p.EnableP2P != *resolved.Node.Verbatim.EnableP2P {
		return errors.New(
			"declared IO EnableP2P differs from the resolved profile",
		)
	}
	if !resolved.Cluster.present {
		return errors.New("resolved IO profile cluster is missing")
	}
	if requiresDeployment {
		if p.Cluster == nil {
			return errors.New(
				"IO profile requires a declared deployment",
			)
		}
		if resolved.Cluster.value == nil {
			return errors.New(
				"resolved IO profile requires a deployment",
			)
		}
	} else {
		if p.Cluster != nil {
			return errors.New(
				"IO profile deployment does not apply to this catalog profile",
			)
		}
		if resolved.Cluster.value != nil {
			return errors.New(
				"resolved IO deployment does not apply to this catalog profile",
			)
		}
	}
	if resolved.Cluster.value != nil {
		if err = resolved.Cluster.value.validate(); err != nil {
			return err
		}
	}
	if p.Cluster != nil {
		if err = p.Cluster.validate(); err != nil {
			return err
		}
	}
	if !optionalDeploymentEqual(p.Cluster, resolved.Cluster.value) {
		return errors.New(
			"declared IO deployment differs from the resolved profile",
		)
	}
	if err = validateIOProfileWorkloads(resolved.Workloads); err != nil {
		return fmt.Errorf("resolved %w", err)
	}
	if err = validateIOProfileWorkloads(p.Workloads); err != nil {
		return fmt.Errorf("declared %w", err)
	}
	if len(p.Workloads) != len(resolved.Workloads) {
		return errors.New(
			"declared IO workloads differ from the resolved profile",
		)
	}
	for index := range p.Workloads {
		if !p.Workloads[index].equal(&resolved.Workloads[index]) {
			return errors.New(
				"declared IO workloads differ from the resolved profile",
			)
		}
	}
	wantTracer, err := resolved.tracer()
	if err != nil {
		return err
	}
	if p.Tracer == nil {
		return errors.New("declared IO profile lacks tracer settings")
	}
	if err = p.Tracer.validatePresence(); err != nil {
		return err
	}
	if !p.Tracer.equal(wantTracer) {
		return errors.New(
			"declared IO tracer settings differ from the resolved profile",
		)
	}
	wantReferenceNode, err := resolved.referenceNode()
	if err != nil {
		return err
	}
	if err = p.ReferenceNode.validatePresence(); err != nil {
		return err
	}
	if !p.ReferenceNode.equal(wantReferenceNode) {
		return errors.New(
			"declared IO reference node settings differ from the resolved profile",
		)
	}
	if err = p.ReferenceNode.ValidateDingoComparison(); err != nil {
		return err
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
	wantTopology, err := resolved.topology()
	if err != nil {
		return err
	}
	if !p.Topology.equal(wantTopology) {
		return errors.New(
			"declared IO topology differs from the resolved profile",
		)
	}
	if err = p.validateScenarioResolution(resolved, contract); err != nil {
		return err
	}
	wantSnapshots, err := resolved.snapshotPolicy(p.Genesis.SlotDurationNS)
	if err != nil {
		return err
	}
	for name, settings := range p.NodeSettings {
		if settings.snapshotPolicy() != wantSnapshots {
			return fmt.Errorf(
				"IO profile settings for %s differ from the resolved snapshot policy",
				name,
			)
		}
	}
	return nil
}

func (p IOProfileResolution) validateScenarioResolution(
	resolved ioResolvedProfile,
	contract ioProfileScenarioContract,
) error {
	if err := contract.validateGeneratorInput(p.Inputs["generator"]); err != nil {
		return err
	}
	wantLifecycle, err := resolved.lifecycle(contract)
	if err != nil {
		return err
	}
	if !p.Lifecycle.equal(wantLifecycle) {
		return errors.New(
			"declared IO lifecycle differs from the resolved profile",
		)
	}
	wantGenerator := IOProfileGenerator{}
	if contract.usesGenerator {
		wantGenerator, err = resolved.generatorWorkload()
		if err != nil {
			return err
		}
	}
	if p.Generator != wantGenerator {
		if contract.usesGenerator {
			return errors.New(
				"declared IO generator workload differs from the resolved profile",
			)
		}
		return fmt.Errorf(
			"%s IO profile must declare a zero generator workload",
			contract.name,
		)
	}
	var wantPlutus *IOProfilePlutus
	if contract.usesGenerator {
		wantPlutus, err = resolved.plutusWorkload(wantGenerator)
		if err != nil {
			return err
		}
	}
	if !p.Plutus.equal(wantPlutus) {
		if !contract.usesGenerator {
			return fmt.Errorf(
				"%s IO profile must not declare a Plutus workload",
				contract.name,
			)
		}
		return errors.New(
			"declared IO Plutus workload differs from the resolved profile",
		)
	}
	if contract.usesGenerator &&
		p.MeasurementNS != wantLifecycle.GeneratorDurationNS {
		return errors.New(
			"IO measurement duration differs from the resolved generator duration",
		)
	}
	return nil
}

func (p IOProfileResolution) validateChainSyncReference(
	resolved ioResolvedProfile,
	expected *IOProfileChainSyncReference,
) error {
	if resolved.Scenario != "chainsync" {
		if p.ChainSync != nil || expected != nil {
			return errors.New(
				"non-ChainSync IO profile contains ChainSync reference state",
			)
		}
		return nil
	}
	if expected == nil {
		return errors.New(
			"pinned ChainSync IO profile lacks a reference shape",
		)
	}
	want, err := resolved.chainSyncReference()
	if err != nil {
		return err
	}
	if err := expected.validate(); err != nil {
		return fmt.Errorf("pinned %w", err)
	}
	if !expected.equalWorkbenchCoordinates(&want) {
		return errors.New(
			"resolved IO ChainSync reference differs from the pinned profile",
		)
	}
	if p.ChainSync == nil {
		return errors.New(
			"declared IO profile lacks its ChainSync reference shape",
		)
	}
	if err := p.ChainSync.validate(); err != nil {
		return fmt.Errorf("declared %w", err)
	}
	if !p.ChainSync.equal(expected) {
		return errors.New(
			"declared IO ChainSync reference differs from the resolved profile",
		)
	}
	if p.Lifecycle.ShutdownOnSlotSynced == nil ||
		*p.Lifecycle.ShutdownOnSlotSynced != expected.ShutdownOnSlotSynced ||
		p.Lifecycle.ShutdownOnBlockSynced != nil {
		return errors.New(
			"declared IO lifecycle differs from the ChainSync shutdown slot",
		)
	}
	return nil
}

func (p ioResolvedProfile) chainSyncReference() (
	IOProfileChainSyncReference,
	error,
) {
	var result IOProfileChainSyncReference
	if p.Preset == "" || p.ChainDB.MainnetChunks.ChainDBServer == nil ||
		p.ChainDB.MainnetChunks.Explorer == nil ||
		p.ChainDB.LedgerSnapshot.ChainDBServer == nil ||
		p.ChainDB.LedgerSnapshot.Explorer == nil ||
		p.Node.ShutdownOnSlotSynced == nil ||
		!p.Node.ShutdownOnBlockSynced.present ||
		p.Node.ShutdownOnBlockSynced.value != nil {
		return result, errors.New(
			"resolved IO ChainSync profile lacks complete reference coordinates",
		)
	}
	result = IOProfileChainSyncReference{
		Preset: p.Preset,
		ChainDBServer: IOProfileChainSyncRole{
			Role: IOProfileChainSyncRoleChainDBServer,
		},
		Explorer: IOProfileChainSyncRole{
			Role: IOProfileChainSyncRoleExplorer,
		},
	}
	values := []struct {
		name   string
		raw    *json.Number
		target *uint64
	}{
		{
			"ChainDB server mainnet chunk",
			p.ChainDB.MainnetChunks.ChainDBServer,
			&result.ChainDBServer.MainnetChunk,
		},
		{
			"ChainDB server ledger snapshot slot",
			p.ChainDB.LedgerSnapshot.ChainDBServer,
			&result.ChainDBServer.LedgerSnapshotSlot,
		},
		{
			"ChainDB explorer mainnet chunk",
			p.ChainDB.MainnetChunks.Explorer,
			&result.Explorer.MainnetChunk,
		},
		{
			"ChainDB explorer ledger snapshot slot",
			p.ChainDB.LedgerSnapshot.Explorer,
			&result.Explorer.LedgerSnapshotSlot,
		},
		{
			"ChainSync shutdown slot",
			p.Node.ShutdownOnSlotSynced,
			&result.ShutdownOnSlotSynced,
		},
	}
	for _, value := range values {
		parsed, err := ioUint64(value.name, *value.raw)
		if err != nil {
			return result, err
		}
		*value.target = parsed
	}
	if err := result.validateWorkbenchCoordinates(); err != nil {
		return result, fmt.Errorf("resolved %w", err)
	}
	return result, nil
}

func (p ioResolvedProfile) tracer() (IOProfileTracer, error) {
	if p.Tracer == nil || p.Tracer.EKG == nil ||
		p.Tracer.WithResources == nil || p.Tracer.Timeseries == nil {
		return IOProfileTracer{}, errors.New(
			"resolved IO profile lacks complete tracer settings",
		)
	}
	return IOProfileTracer{
		EKG:           *p.Tracer.EKG,
		WithResources: *p.Tracer.WithResources,
		Timeseries:    *p.Tracer.Timeseries,
	}, nil
}

func (p ioResolvedProfile) scenarioContract() (
	ioProfileScenarioContract,
	error,
) {
	if err := validateIOProfileScenario("resolved", p.Scenario); err != nil {
		return ioProfileScenarioContract{}, err
	}
	contract := ioProfileScenarioContract{name: p.Scenario}
	switch p.Scenario {
	case "fixed-loaded":
		contract.usesGenerator = true
	case "chainsync":
		contract.requiresSyncTarget = true
	case "idle", "tracer-only":
	}
	return contract, nil
}

func (c ioProfileScenarioContract) validateGeneratorInput(
	input IOProfileInput,
) error {
	if c.usesGenerator {
		if input.Disposition != "artifact" {
			return errors.New(
				"fixed-loaded IO profile requires a generator artifact",
			)
		}
		return nil
	}
	if input.Disposition != "not-applicable" {
		return fmt.Errorf(
			"%s IO profile requires generator input to be not applicable",
			c.name,
		)
	}
	return nil
}

func validateIOProfileScenario(kind, scenario string) error {
	if scenario == "" {
		return fmt.Errorf("%s IO profile scenario is missing", kind)
	}
	switch scenario {
	case "fixed-loaded", "chainsync", "idle", "tracer-only":
		return nil
	default:
		return fmt.Errorf(
			"%s IO profile scenario %q is unknown",
			kind,
			scenario,
		)
	}
}

func (p ioResolvedProfile) referenceNode() (IOProfileReferenceNode, error) {
	if p.Node.UTxOLSMT == nil || !p.Node.SSDDirectory.present ||
		p.Node.TraceForwarding == nil || p.Node.TracingBackend == nil ||
		p.Node.RTSFlagsOverride == nil || !p.Node.HeapLimit.present {
		return IOProfileReferenceNode{}, errors.New(
			"resolved IO profile lacks complete reference node settings",
		)
	}
	result := IOProfileReferenceNode{
		UTxOLSMT:         *p.Node.UTxOLSMT,
		SSDDirectory:     p.Node.SSDDirectory.value,
		TraceForwarding:  *p.Node.TraceForwarding,
		TracingBackend:   *p.Node.TracingBackend,
		RTSFlagsOverride: slices.Clone(*p.Node.RTSFlagsOverride),
	}
	if p.Node.HeapLimit.value != nil {
		heapLimit, err := ioUint64(
			"reference node heap limit",
			*p.Node.HeapLimit.value,
		)
		if err != nil {
			return IOProfileReferenceNode{}, err
		}
		result.HeapLimit = &heapLimit
	}
	return result, nil
}

func (s IOProfileReferenceNode) equal(other IOProfileReferenceNode) bool {
	return s.UTxOLSMT == other.UTxOLSMT &&
		optionalStringEqual(s.SSDDirectory, other.SSDDirectory) &&
		s.TraceForwarding == other.TraceForwarding &&
		s.TracingBackend == other.TracingBackend &&
		slices.Equal(s.RTSFlagsOverride, other.RTSFlagsOverride) &&
		optionalUint64Equal(s.HeapLimit, other.HeapLimit)
}

func optionalStringEqual(left, right *string) bool {
	return left == nil && right == nil ||
		left != nil && right != nil && *left == *right
}

func (p ioResolvedProfile) topology() (IOProfileTopology, error) {
	composition := p.Composition
	if p.Scenario == "chainsync" && composition.WithProxy == nil {
		return IOProfileTopology{}, errors.New(
			"resolved IO ChainSync topology lacks explicit proxy selection",
		)
	}
	withProxy := composition.WithProxy != nil && *composition.WithProxy
	result := IOProfileTopology{
		Locations:    slices.Clone(composition.Locations),
		Kind:         composition.Kind,
		WithProxy:    withProxy,
		WithExplorer: composition.WithExplorer,
		WithChainDBServer: composition.WithChainDBServer != nil &&
			*composition.WithChainDBServer,
	}
	values := []struct {
		name   string
		raw    json.Number
		target *uint64
	}{
		{"topology hosts", composition.Hosts, &result.Hosts},
		{"topology BFT hosts", composition.BFTHosts, &result.BFTHosts},
		{"topology pool hosts", composition.PoolHosts, &result.PoolHosts},
		{
			"topology singular hosts",
			composition.SingularHosts,
			&result.SingularHosts,
		},
		{"topology dense hosts", composition.DenseHosts, &result.DenseHosts},
		{
			"topology dense pool density",
			composition.DensePoolDensity,
			&result.DensePoolDensity,
		},
		{"topology pools", composition.Pools, &result.Pools},
		{
			"topology singular pools",
			composition.SingularPools,
			&result.SingularPools,
		},
		{"topology dense pools", composition.DensePools, &result.DensePools},
	}
	for _, value := range values {
		parsed, err := ioUint64(value.name, value.raw)
		if err != nil {
			return result, err
		}
		*value.target = parsed
	}
	if err := result.validateForScenario(p.Scenario); err != nil {
		return result, fmt.Errorf("resolved %w", err)
	}
	return result, nil
}

func (p ioResolvedProfile) snapshotPolicy(
	slotDurationNS int64,
) (IOProfileSnapshotPolicy, error) {
	if slotDurationNS <= 0 {
		return IOProfileSnapshotPolicy{}, errors.New(
			"resolved IO snapshot policy has an invalid slot duration",
		)
	}
	intervalSeconds := ioDefaultSnapshotIntervalSeconds
	if p.Node.SnapshotInterval != nil {
		value, err := ioUint64("snapshot interval", *p.Node.SnapshotInterval)
		if err != nil {
			return IOProfileSnapshotPolicy{}, err
		}
		intervalSeconds = value
	}
	offset := ioDefaultSnapshotOffsetSlots
	if p.Node.SnapshotOffset != nil {
		value, err := ioUint64("snapshot offset", *p.Node.SnapshotOffset)
		if err != nil {
			return IOProfileSnapshotPolicy{}, err
		}
		offset = value
	}
	if intervalSeconds == 0 {
		return IOProfileSnapshotPolicy{Mode: IOProfileSnapshotsDisabled}, nil
	}
	// The pinned workbench rounds intervalSeconds / slotDurationSeconds to
	// the nearest slot by adding one half before flooring.
	numerator := new(big.Int).SetUint64(intervalSeconds)
	numerator.Mul(numerator, big.NewInt(int64(time.Second)))
	numerator.Mul(numerator, big.NewInt(2))
	numerator.Add(numerator, big.NewInt(slotDurationNS))
	denominator := new(big.Int).Mul(big.NewInt(slotDurationNS), big.NewInt(2))
	interval := new(big.Int).Quo(numerator, denominator)
	if !interval.IsUint64() || interval.Sign() <= 0 {
		return IOProfileSnapshotPolicy{}, errors.New(
			"resolved IO snapshot interval cannot be represented in slots",
		)
	}
	return IOProfileSnapshotPolicy{
		Mode:          IOProfileSnapshotsScheduled,
		IntervalSlots: interval.Uint64(),
		OffsetSlots:   offset,
		Retention:     ioDefaultSnapshotRetention,
	}, nil
}

func (p ioResolvedProfile) generatorWorkload() (IOProfileGenerator, error) {
	var result IOProfileGenerator
	if p.Generator.TxCount == nil {
		return result, errors.New(
			"resolved IO generator transaction count is missing",
		)
	}
	rate, ok := new(big.Rat).SetString(string(p.Generator.TPS))
	if !ok || rate.Sign() <= 0 {
		return result, errors.New("resolved IO generator rate is invalid")
	}
	result.TransactionsPerSecond = rate.RatString()
	result.MinimumUTxOLovelace = ioDefaultGeneratorMinimumUTxO
	result.TTL = ioDefaultGeneratorTTL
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
		{"transaction padding", p.Generator.AddTxSize, &result.AddTxSize},
	}
	for _, value := range values {
		parsed, err := ioUint64(value.name, value.raw)
		if err != nil {
			return result, err
		}
		*value.out = parsed
	}
	if result.TransactionCount == 0 || result.InputsPerTx == 0 ||
		result.OutputsPerTx == 0 || result.FeeLovelace == 0 {
		return result, errors.New(
			"resolved IO generator workload is incomplete",
		)
	}
	return result, nil
}

func (p ioResolvedProfile) plutusWorkload(
	generator IOProfileGenerator,
) (*IOProfilePlutus, error) {
	plutus := p.Generator.Plutus
	if plutus.Type == nil && plutus.Script == nil {
		if len(plutus.Redeemer) != 0 && string(plutus.Redeemer) != "null" {
			return nil, errors.New("resolved IO Plutus workload is incomplete")
		}
		return nil, nil
	}
	if plutus.Type == nil || *plutus.Type == "" || plutus.Script == nil ||
		*plutus.Script == "" || len(plutus.Redeemer) == 0 ||
		string(plutus.Redeemer) == "null" {
		return nil, errors.New("resolved IO Plutus workload is incomplete")
	}
	redeemer, err := normalizeJSON(plutus.Redeemer)
	if err != nil {
		return nil, fmt.Errorf("resolved IO Plutus redeemer: %w", err)
	}
	result := &IOProfilePlutus{
		Type:                  *plutus.Type,
		Script:                *plutus.Script,
		Redeemer:              redeemer,
		TransactionsPerSecond: generator.TransactionsPerSecond,
		TransactionCount:      generator.TransactionCount,
		InputsPerTx:           generator.InputsPerTx,
		OutputsPerTx:          generator.OutputsPerTx,
		FeeLovelace:           generator.FeeLovelace,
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

// ValidateBudget binds a calibrated generator summary to this profile's
// selected script, fitting strategy and redeemer. The pinned generator makes
// two independent first-changing-integer traversals: reset to one million,
// then add the calibrated loop counter. When the first integer is already one
// million, the reset can change a later integer before the second traversal
// changes the first.
func (p *IOProfilePlutus) ValidateBudget(summary PlutusBudgetSummary) error {
	expectedScriptIDs := []string{
		"builtin: " + p.Script,
		"fallback: " + p.Script + ".plutus",
	}
	if !slices.Contains(expectedScriptIDs, summary.ScriptID) {
		return errors.New(
			"IO Plutus budget script differs from the resolved profile",
		)
	}
	var targetPerBlock uint64
	var messageID, message string
	switch p.Type {
	case "LimitSaturationLoop":
		messageID = "txbudget"
		message = "maxing out loops for tx budget was indicated"
	case "LimitTxPerBlock_8":
		targetPerBlock = 8
		messageID = "txperblock_8"
		message = "a fixed 8 txs per block was specified"
	case "LimitTxPerBlock_4":
		targetPerBlock = 4
		messageID = "txperblock_4"
		message = "a fixed 4 txs per block was specified"
	default:
		return errors.New("unsupported resolved IO Plutus calibration type")
	}
	strategy := map[string]any{"tag": "TargetTxExpenditure"}
	target := summary.BudgetPerTx
	if targetPerBlock != 0 {
		strategy = map[string]any{
			"tag": "TargetTxsPerBlock", "contents": targetPerBlock,
		}
		target = PlutusExecutionUnits{
			Memory: min(
				summary.BudgetPerBlock.Memory/targetPerBlock,
				summary.BudgetPerTx.Memory,
			),
			Steps: min(
				summary.BudgetPerBlock.Steps/targetPerBlock,
				summary.BudgetPerTx.Steps,
			),
		}
	}
	wantStrategy, err := json.Marshal(strategy)
	if err != nil {
		return err
	}
	wantStrategy, err = normalizeJSON(wantStrategy)
	if err != nil {
		return err
	}
	if !bytes.Equal(summary.BudgetStrategy, wantStrategy) ||
		summary.MessageID != messageID || summary.MessageStrategy == nil ||
		*summary.MessageStrategy != message || summary.BudgetTarget != target ||
		summary.BudgetPerTxInput != summary.BudgetPerTx {
		return errors.New(
			"IO Plutus budget strategy differs from the resolved profile",
		)
	}
	datum, err := normalizeJSON(summary.ScriptArgDatum)
	if err != nil || !bytes.Equal(datum, json.RawMessage(`{"int":0}`)) {
		return errors.New(
			"IO Plutus budget datum differs from the pinned generator",
		)
	}
	redeemer, err := calibratedPlutusRedeemer(p.Redeemer, summary.LoopCounter)
	if err != nil {
		return err
	}
	if !bytes.Equal(redeemer, summary.ScriptArgRedeemer) {
		return errors.New(
			"IO Plutus budget redeemer differs from the resolved profile calibration",
		)
	}
	return nil
}

// ValidateExpectedBudget requires the runtime calibration to match the budget
// envelope derived before launch, then validates its script/redeemer fitting
// details against the resolved Plutus workload.
func (p *IOProfilePlutus) ValidateExpectedBudget(
	summary PlutusBudgetSummary,
	expected PlutusBudgetExpectation,
) error {
	if err := expected.validate(); err != nil {
		return err
	}
	if summary.BudgetPerBlock != expected.BudgetPerBlock ||
		summary.BudgetPerTx != expected.BudgetPerTx ||
		summary.BudgetPerTxInput != expected.BudgetPerTxInput ||
		summary.BudgetTarget != expected.BudgetTarget ||
		!bytes.Equal(summary.BudgetStrategy, expected.BudgetStrategy) {
		return errors.New(
			"IO Plutus runtime budget differs from its predeclared calibration",
		)
	}
	return p.ValidateBudget(summary)
}

// PlutusProtocolConfiguration is the checked protocol state that must be
// applied to the generated network before a pinned Plutus workload starts.
type PlutusProtocolConfiguration struct {
	Expectation PlutusBudgetExpectation
	CostModel   []int64
}

// ResolveIOProfilePlutusProtocol derives the exact prelaunch protocol and
// calibration contract independently from the resolved profile and the
// checksummed protocol-parameters artifact.
func ResolveIOProfilePlutusProtocol(
	profile IOProfileResolution,
) (PlutusProtocolConfiguration, error) {
	var result PlutusProtocolConfiguration
	if profile.Plutus == nil ||
		profile.SourceRevision != IOProfileSourceRevision {
		return result, errors.New(
			"plutus protocol requires a pinned resolved IO profile",
		)
	}
	resolved, err := loadIOResolvedProfile(profile.Inputs["resolved-profile"])
	if err != nil {
		return result, err
	}
	generator, err := resolved.generatorWorkload()
	if err != nil {
		return result, err
	}
	plutus, err := resolved.plutusWorkload(generator)
	if err != nil {
		return result, err
	}
	if resolved.Name != profile.Name || !profile.Plutus.equal(plutus) {
		return result, errors.New(
			"plutus budget profile differs from its resolved workload",
		)
	}
	block, err := resolved.Genesis.Alonzo.MaxBlockExUnits.executionUnits(
		"block",
	)
	if err != nil {
		return result, err
	}
	tx, err := resolved.Genesis.Alonzo.MaxTxExUnits.executionUnits(
		"transaction",
	)
	if err != nil {
		return result, err
	}
	major, err := ioUint64(
		"resolved protocol major version",
		resolved.Genesis.Shelley.ProtocolParams.ProtocolVersion.Major,
	)
	if err != nil {
		return result, err
	}
	minor, err := ioUint64(
		"resolved protocol minor version",
		resolved.Genesis.Shelley.ProtocolParams.ProtocolVersion.Minor,
	)
	if err != nil || major == 0 {
		if err == nil {
			err = errors.New("resolved protocol major version is zero")
		}
		return result, err
	}
	language, err := plutusCostModelLanguage(profile.Plutus.Script)
	if err != nil {
		return result, err
	}
	resolvedModel, err := resolved.plutusCostModel(language)
	if err != nil {
		return result, err
	}
	protocol, err := loadIOProtocolParameters(
		profile.Inputs["protocol-parameters"],
		language,
	)
	if err != nil {
		return result, err
	}
	if protocol.Block != block || protocol.Tx != tx {
		return result, errors.New(
			"IO protocol-parameter budgets differ from the resolved profile",
		)
	}
	if protocol.ProtocolVersionMajor != major ||
		protocol.ProtocolVersionMinor != minor {
		return result, errors.New(
			"IO protocol version differs from the resolved profile",
		)
	}
	if !slices.Equal(protocol.CostModel, resolvedModel) {
		return result, errors.New(
			"IO Plutus cost model differs from the resolved profile",
		)
	}
	modelDigest, err := plutusCostModelSHA256(protocol.CostModel)
	if err != nil {
		return result, err
	}
	strategy, target, err := profile.Plutus.budgetStrategy(block, tx)
	if err != nil {
		return result, err
	}
	result = PlutusProtocolConfiguration{
		CostModel: slices.Clone(protocol.CostModel),
		Expectation: PlutusBudgetExpectation{
			ProtocolParametersSHA256: protocol.Digest,
			ProtocolVersionMajor:     major,
			ProtocolVersionMinor:     minor,
			CostModelLanguage:        language,
			CostModelSHA256:          modelDigest,
			BudgetPerBlock:           block,
			BudgetPerTx:              tx,
			BudgetPerTxInput:         tx,
			BudgetTarget:             target,
			BudgetStrategy:           strategy,
		},
	}
	return result, result.Expectation.validate()
}

// ResolveIOProfilePlutusBudget returns the protocol-bound calibration
// evidence used by the generator plan.
func ResolveIOProfilePlutusBudget(
	profile IOProfileResolution,
) (PlutusBudgetExpectation, error) {
	protocol, err := ResolveIOProfilePlutusProtocol(profile)
	return protocol.Expectation, err
}

func plutusCostModelLanguage(script string) (string, error) {
	switch script {
	case "Loop":
		return "PlutusV1", nil
	case "EcdsaSecp256k1Loop", "SchnorrSecp256k1Loop":
		return "PlutusV2", nil
	case "HashOntoG2AndAdd", "Ripemd160", "SchnorrSecp256k1LoopV3",
		"MultiScalarMulG1", "ExpModInteger":
		return "PlutusV3", nil
	default:
		return "", errors.New("unsupported resolved IO Plutus script language")
	}
}

func decodePlutusCostModels(
	raw json.RawMessage,
) (alonzo.AlonzoGenesisCostModels, error) {
	if len(bytes.TrimSpace(raw)) == 0 ||
		bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, nil
	}
	var models alonzo.AlonzoGenesisCostModels
	if err := json.Unmarshal(raw, &models); err != nil {
		return nil, fmt.Errorf("decoding IO Plutus cost models: %w", err)
	}
	return models, nil
}

func (p ioResolvedProfile) plutusCostModel(
	language string,
) ([]int64, error) {
	base, err := decodePlutusCostModels(p.Genesis.Alonzo.CostModels)
	if err != nil {
		return nil, err
	}
	extra, err := decodePlutusCostModels(
		p.Genesis.Alonzo.ExtraConfig.CostModels,
	)
	if err != nil {
		return nil, err
	}
	model := extra[language]
	if len(model) == 0 {
		model = base[language]
	}
	if len(model) == 0 {
		return nil, errors.New(
			"resolved IO profile lacks the relevant Plutus cost model",
		)
	}
	if language == "PlutusV3" {
		var conwayModel []int64
		if err := json.Unmarshal(p.Genesis.Conway.PlutusV3CostModel, &conwayModel); err != nil ||
			len(conwayModel) == 0 ||
			len(conwayModel) > len(model) ||
			!slices.Equal(conwayModel, model[:len(conwayModel)]) {
			return nil, errors.New(
				"resolved Conway PlutusV3 model differs from its full Alonzo override",
			)
		}
	}
	return slices.Clone(model), nil
}

func plutusCostModelSHA256(model []int64) (string, error) {
	if len(model) == 0 {
		return "", errors.New("plutus cost model is empty")
	}
	raw, err := json.Marshal(model)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

// ValidatePlutusProtocolGenesis verifies that generated node genesis files
// carry the independently resolved Plutus protocol contract.
func ValidatePlutusProtocolGenesis(
	shelleyPath string,
	alonzoPath string,
	protocol PlutusProtocolConfiguration,
) error {
	if err := protocol.Expectation.validate(); err != nil {
		return err
	}
	shelleyGenesis, err := shelley.NewShelleyGenesisFromFile(shelleyPath)
	if err != nil {
		return fmt.Errorf("reading generated Shelley genesis: %w", err)
	}
	version := shelleyGenesis.ProtocolParameters.ProtocolVersion
	if uint64(version.Major) != protocol.Expectation.ProtocolVersionMajor ||
		uint64(version.Minor) != protocol.Expectation.ProtocolVersionMinor {
		return errors.New(
			"generated Shelley protocol version differs from the resolved profile",
		)
	}
	alonzoGenesis, err := alonzo.NewAlonzoGenesisFromFile(alonzoPath)
	if err != nil {
		return fmt.Errorf("reading generated Alonzo genesis: %w", err)
	}
	block := PlutusExecutionUnits{
		Memory: alonzoGenesis.MaxBlockExUnits.Mem,
		Steps:  alonzoGenesis.MaxBlockExUnits.Steps,
	}
	tx := PlutusExecutionUnits{
		Memory: alonzoGenesis.MaxTxExUnits.Mem,
		Steps:  alonzoGenesis.MaxTxExUnits.Steps,
	}
	if block != protocol.Expectation.BudgetPerBlock ||
		tx != protocol.Expectation.BudgetPerTx {
		return errors.New(
			"generated Alonzo execution budgets differ from the resolved profile",
		)
	}
	if alonzoGenesis.ExtraConfig == nil {
		return errors.New(
			"generated Alonzo genesis lacks Plutus cost-model overrides",
		)
	}
	model := alonzoGenesis.ExtraConfig.CostModels[protocol.Expectation.CostModelLanguage]
	if !slices.Equal(model, protocol.CostModel) {
		return errors.New(
			"generated Alonzo Plutus cost model differs from the resolved profile",
		)
	}
	digest, err := plutusCostModelSHA256(model)
	if err != nil {
		return err
	}
	if digest != protocol.Expectation.CostModelSHA256 {
		return errors.New("generated Alonzo Plutus cost-model identity differs")
	}
	return nil
}

// ApplyPlutusProtocolGenesis writes the checked Plutus execution contract to
// the generated Alonzo genesis and validates both generated genesis files.
func ApplyPlutusProtocolGenesis(
	shelleyPath string,
	alonzoPath string,
	protocol PlutusProtocolConfiguration,
) error {
	if err := protocol.Expectation.validate(); err != nil {
		return err
	}
	modelDigest, err := plutusCostModelSHA256(protocol.CostModel)
	if err != nil {
		return err
	}
	if modelDigest != protocol.Expectation.CostModelSHA256 {
		return errors.New("plutus protocol cost-model identity differs")
	}
	_, err = alonzo.NewAlonzoGenesisFromFile(alonzoPath)
	if err != nil {
		return fmt.Errorf("reading generated Alonzo genesis: %w", err)
	}
	raw, err := os.ReadFile(alonzoPath)
	if err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	block, err := json.Marshal(alonzo.AlonzoGenesisExUnits{
		Mem:   protocol.Expectation.BudgetPerBlock.Memory,
		Steps: protocol.Expectation.BudgetPerBlock.Steps,
	})
	if err != nil {
		return err
	}
	tx, err := json.Marshal(alonzo.AlonzoGenesisExUnits{
		Mem:   protocol.Expectation.BudgetPerTx.Memory,
		Steps: protocol.Expectation.BudgetPerTx.Steps,
	})
	if err != nil {
		return err
	}
	fields["maxBlockExUnits"] = block
	fields["maxTxExUnits"] = tx
	var extra map[string]json.RawMessage
	if len(fields["extraConfig"]) != 0 {
		if err = json.Unmarshal(fields["extraConfig"], &extra); err != nil {
			return err
		}
	}
	if extra == nil {
		extra = make(map[string]json.RawMessage)
	}
	var models map[string]json.RawMessage
	if len(extra["costModels"]) != 0 {
		if err = json.Unmarshal(extra["costModels"], &models); err != nil {
			return err
		}
	}
	if models == nil {
		models = make(map[string]json.RawMessage)
	}
	model, err := json.Marshal(protocol.CostModel)
	if err != nil {
		return err
	}
	models[protocol.Expectation.CostModelLanguage] = model
	extra["costModels"], err = json.Marshal(models)
	if err != nil {
		return err
	}
	fields["extraConfig"], err = json.Marshal(extra)
	if err != nil {
		return err
	}
	raw, err = json.MarshalIndent(fields, "", "  ")
	if err != nil {
		return err
	}
	if err = os.WriteFile(alonzoPath, append(raw, '\n'), 0o600); err != nil {
		return err
	}
	return ValidatePlutusProtocolGenesis(shelleyPath, alonzoPath, protocol)
}

func (u ioResolvedExecutionUnits) executionUnits(
	name string,
) (PlutusExecutionUnits, error) {
	memory, err := ioUint64(name+" execution memory", u.Memory)
	if err != nil {
		return PlutusExecutionUnits{}, err
	}
	steps, err := ioUint64(name+" execution steps", u.Steps)
	if err != nil {
		return PlutusExecutionUnits{}, err
	}
	if memory == 0 || steps == 0 {
		return PlutusExecutionUnits{}, errors.New(
			"resolved IO execution budget is zero",
		)
	}
	return PlutusExecutionUnits{Memory: memory, Steps: steps}, nil
}

func (p *IOProfilePlutus) budgetStrategy(
	block, tx PlutusExecutionUnits,
) (json.RawMessage, PlutusExecutionUnits, error) {
	var targetPerBlock uint64
	strategy := map[string]any{"tag": "TargetTxExpenditure"}
	switch p.Type {
	case "LimitSaturationLoop":
	case "LimitTxPerBlock_8":
		targetPerBlock = 8
	case "LimitTxPerBlock_4":
		targetPerBlock = 4
	default:
		return nil, PlutusExecutionUnits{}, errors.New(
			"unsupported resolved IO Plutus calibration type",
		)
	}
	target := tx
	if targetPerBlock != 0 {
		strategy = map[string]any{
			"tag": "TargetTxsPerBlock", "contents": targetPerBlock,
		}
		target = PlutusExecutionUnits{
			Memory: min(block.Memory/targetPerBlock, tx.Memory),
			Steps:  min(block.Steps/targetPerBlock, tx.Steps),
		}
	}
	raw, err := json.Marshal(strategy)
	if err != nil {
		return nil, PlutusExecutionUnits{}, err
	}
	raw, err = normalizeJSON(raw)
	return raw, target, err
}

type ioProtocolParameters struct {
	Block                PlutusExecutionUnits
	Tx                   PlutusExecutionUnits
	ProtocolVersionMajor uint64
	ProtocolVersionMinor uint64
	CostModel            []int64
	Digest               string
}

func loadIOProtocolParameters(
	input IOProfileInput,
	language string,
) (ioProtocolParameters, error) {
	var result ioProtocolParameters
	if input.Disposition != "artifact" || input.SHA256 == "" {
		return result, errors.New(
			"IO Plutus workload lacks checked protocol parameters",
		)
	}
	raw, err := os.ReadFile(input.Path)
	if err != nil {
		return result, err
	}
	digest := sha256.Sum256(raw)
	digestText := hex.EncodeToString(digest[:])
	if digestText != input.SHA256 {
		return result, errors.New(
			"IO protocol parameters changed after input validation",
		)
	}
	var document struct {
		MaxBlockExecutionUnits struct {
			Memory json.Number `json:"memory"`
			Steps  json.Number `json:"steps"`
		} `json:"maxBlockExecutionUnits"`
		MaxTxExecutionUnits struct {
			Memory json.Number `json:"memory"`
			Steps  json.Number `json:"steps"`
		} `json:"maxTxExecutionUnits"`
		ProtocolVersion struct {
			Major json.Number `json:"major"`
			Minor json.Number `json:"minor"`
		} `json:"protocolVersion"`
		CostModels json.RawMessage `json:"costModels"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err = decoder.Decode(&document); err != nil {
		return result, err
	}
	var trailing any
	if err = decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return result, errors.New(
			"IO protocol parameters have trailing data",
		)
	}
	blockRaw := ioResolvedExecutionUnits{
		Memory: document.MaxBlockExecutionUnits.Memory,
		Steps:  document.MaxBlockExecutionUnits.Steps,
	}
	txRaw := ioResolvedExecutionUnits{
		Memory: document.MaxTxExecutionUnits.Memory,
		Steps:  document.MaxTxExecutionUnits.Steps,
	}
	block, err := blockRaw.executionUnits("protocol block")
	if err != nil {
		return result, err
	}
	tx, err := txRaw.executionUnits("protocol transaction")
	if err != nil {
		return result, err
	}
	major, err := ioUint64(
		"protocol major version",
		document.ProtocolVersion.Major,
	)
	if err != nil || major == 0 {
		if err == nil {
			err = errors.New("protocol major version is zero")
		}
		return result, err
	}
	minor, err := ioUint64(
		"protocol minor version",
		document.ProtocolVersion.Minor,
	)
	if err != nil {
		return result, err
	}
	models, err := decodePlutusCostModels(document.CostModels)
	if err != nil {
		return result, err
	}
	model := models[language]
	if len(model) == 0 {
		return result, errors.New(
			"checked protocol parameters lack the relevant Plutus cost model",
		)
	}
	return ioProtocolParameters{
		Block: block, Tx: tx,
		ProtocolVersionMajor: major,
		ProtocolVersionMinor: minor,
		CostModel:            slices.Clone(model),
		Digest:               digestText,
	}, nil
}

func calibratedPlutusRedeemer(
	raw json.RawMessage,
	loopCounter uint64,
) (json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("resolved IO Plutus redeemer: %w", err)
	}
	value, _, err := modifyFirstPlutusInteger(value, func(*big.Int) *big.Int {
		return big.NewInt(1_000_000)
	})
	if err != nil {
		return nil, err
	}
	increment := new(big.Int).SetUint64(loopCounter)
	value, changed, err := modifyFirstPlutusInteger(
		value,
		func(current *big.Int) *big.Int {
			return new(big.Int).Add(current, increment)
		},
	)
	if err != nil {
		return nil, err
	}
	if !changed {
		return nil, errors.New(
			"resolved IO Plutus redeemer has no positive calibration",
		)
	}
	return json.Marshal(value)
}

func modifyFirstPlutusInteger(
	value any,
	update func(*big.Int) *big.Int,
) (any, bool, error) {
	object, ok := value.(map[string]any)
	if !ok {
		return value, false, nil
	}
	if raw, exists := object["int"]; exists {
		number, ok := raw.(json.Number)
		if !ok {
			return nil, false, errors.New(
				"IO Plutus redeemer integer is invalid",
			)
		}
		current, ok := new(big.Int).SetString(number.String(), 10)
		if !ok {
			return nil, false, errors.New(
				"IO Plutus redeemer integer is invalid",
			)
		}
		next := update(current)
		if next.Cmp(current) != 0 {
			object["int"] = json.Number(next.String())
			return object, true, nil
		}
		return object, false, nil
	}
	for _, field := range []string{"fields", "list"} {
		if values, exists := object[field].([]any); exists {
			for index := range values {
				updated, changed, err := modifyFirstPlutusInteger(
					values[index], update,
				)
				if err != nil {
					return nil, false, err
				}
				values[index] = updated
				if changed {
					return object, true, nil
				}
			}
		}
	}
	if entries, exists := object["map"].([]any); exists {
		for _, rawEntry := range entries {
			entry, ok := rawEntry.(map[string]any)
			if !ok {
				return nil, false, errors.New(
					"IO Plutus redeemer map is invalid",
				)
			}
			updated, changed, err := modifyFirstPlutusInteger(
				entry["v"],
				update,
			)
			if err != nil {
				return nil, false, err
			}
			entry["v"] = updated
			if changed {
				return object, true, nil
			}
		}
	}
	return object, false, nil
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
		{"genesis-key population", p.Composition.BFTHosts, &result.GenesisKeys},
		{"UTxO-key population", p.Genesis.UTxOKeys, &result.UTxOKeys},
		{
			"per-pool balance",
			p.Genesis.PerPoolBalance,
			&result.PerPoolBalance,
		},
		{
			"delegated supply",
			p.Derived.DelegatedSupply,
			&result.DelegatedSupply,
		},
		{"funds balance", p.Genesis.FundsBalance, &result.FundsBalance},
		{"total supply", p.Derived.TotalSupply, &result.TotalSupply},
		{"UTxO population", p.Genesis.UTxO, &result.UTxO},
		{
			"stake-delegator population",
			p.Derived.StakeDelegators,
			&result.StakeDelegators,
		},
		{"DRep population", p.Genesis.DReps, &result.DReps},
	}
	for _, value := range values {
		*value.out, err = ioUint64(value.name, value.raw)
		if err != nil {
			return result, err
		}
	}
	stuffed, err := ioUint64("stuffed UTxO population", p.Derived.UTxOStuffed)
	if err != nil || stuffed != result.UTxO {
		return result, errors.New("resolved IO UTxO populations disagree")
	}
	poolCoin, err := ioUint64("pool coin", p.Genesis.PoolCoin)
	if err != nil {
		return result, err
	}
	if poolCoin != result.PerPoolBalance {
		return result, errors.New(
			"resolved IO pool coin differs from the per-pool balance",
		)
	}
	pools, err := ioUint64("pool population", p.Composition.Pools)
	if err != nil {
		return result, err
	}
	if pools != 0 && result.PerPoolBalance > math.MaxUint64/pools {
		return result, errors.New("resolved IO delegated supply overflows")
	}
	if pools*result.PerPoolBalance != result.DelegatedSupply {
		return result, errors.New(
			"resolved IO delegated supply differs from the pool population",
		)
	}
	if result.DelegatedSupply > math.MaxUint64-result.FundsBalance {
		return result, errors.New("resolved IO total supply overflows")
	}
	if result.DelegatedSupply+result.FundsBalance != result.TotalSupply {
		return result, errors.New(
			"resolved IO total supply differs from its component balances",
		)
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

func (p ioResolvedProfile) lifecycle(
	contract ioProfileScenarioContract,
) (IOProfileLifecycle, error) {
	termination, err := p.nodeTermination()
	if err != nil {
		return IOProfileLifecycle{}, err
	}
	result := termination
	if contract.usesGenerator {
		generator, generatorErr := p.generatorLifecycle()
		if generatorErr != nil {
			return result, generatorErr
		}
		result.GeneratorEpochs = generator.GeneratorEpochs
		result.GeneratorDurationNS = generator.GeneratorDurationNS
		result.InitCooldownNS = generator.InitCooldownNS
	}
	if contract.requiresSyncTarget {
		if (result.ShutdownOnSlotSynced == nil) ==
			(result.ShutdownOnBlockSynced == nil) {
			return result, errors.New(
				"chainsync IO profile requires exactly one node shutdown target",
			)
		}
		if result.ShutdownOnSlotSynced != nil &&
			*result.ShutdownOnSlotSynced == 0 ||
			result.ShutdownOnBlockSynced != nil &&
				*result.ShutdownOnBlockSynced == 0 {
			return result, errors.New(
				"chainsync IO profile node shutdown target must be positive",
			)
		}
	}
	if contract.name == "idle" &&
		(result.ShutdownOnSlotSynced != nil ||
			result.ShutdownOnBlockSynced != nil ||
			result.ShutdownTimeNS != nil) {
		return result, errors.New(
			"idle IO profile must not declare node shutdown",
		)
	}
	return result, nil
}

func (p ioResolvedProfile) generatorLifecycle() (IOProfileLifecycle, error) {
	var result IOProfileLifecycle
	var err error
	if result.GeneratorEpochs, err = ioUint64(
		"generator epochs",
		p.Generator.Epochs,
	); err != nil {
		return result, err
	}
	if result.GeneratorDurationNS, err = ioSecondsNS(
		p.Derived.GeneratorDuration,
	); err != nil {
		return result, fmt.Errorf("resolved IO generator duration: %w", err)
	}
	if result.InitCooldownNS, err = ioSecondsNS(
		p.Generator.InitCooldown,
	); err != nil {
		return result, fmt.Errorf("resolved IO generator cooldown: %w", err)
	}
	if result.GeneratorEpochs == 0 || result.GeneratorDurationNS <= 0 ||
		result.InitCooldownNS < 0 {
		return result, errors.New("resolved IO lifecycle is incomplete")
	}
	return result, nil
}

func (p ioResolvedProfile) nodeTermination() (IOProfileLifecycle, error) {
	var result IOProfileLifecycle
	var err error
	if result.ShutdownOnSlotSynced, err = ioOptionalUint64(
		"shutdown slot",
		p.Node.ShutdownOnSlotSynced,
	); err != nil {
		return result, err
	}
	if result.ShutdownOnBlockSynced, err = ioOptionalUint64(
		"shutdown block",
		p.Node.ShutdownOnBlockSynced.value,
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
	return result, nil
}

func ioUint64(name string, value json.Number) (uint64, error) {
	result, ok := new(big.Rat).SetString(string(value))
	if !ok || result.Sign() < 0 || !result.IsInt() ||
		!result.Num().IsUint64() {
		return 0, fmt.Errorf("resolved IO %s is not an unsigned integer", name)
	}
	return result.Num().Uint64(), nil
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
	if err := i.validateDeclaration(name); err != nil {
		return err
	}
	switch i.Disposition {
	case "artifact":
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
	}
	return nil
}

func (i IOProfileInput) validateDeclaration(name string) error {
	switch i.Disposition {
	case "artifact":
		if !filepath.IsAbs(i.Path) || filepath.Clean(i.Path) != i.Path ||
			i.SHA256 == "" || i.Reason != "" {
			return fmt.Errorf(
				"IO profile input %s lacks an absolute canonical artifact identity",
				name,
			)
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
	if (s.TransactionSubmissionStartupNS != nil &&
		*s.TransactionSubmissionStartupNS < 0) ||
		s.StorageBackend == "" || s.RuntimeOptions == nil ||
		s.TracingMode == "" {
		return errors.New("incomplete effective node settings")
	}
	return s.snapshotPolicy().Validate()
}
