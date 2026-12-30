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

package plugin

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/internal/secretfile"
	"github.com/blinklabs-io/dingo/plugin/pluginrpc"
	"github.com/google/jsonschema-go/jsonschema"
)

// hostServices are the services the host offers a plugin. A manifest that
// requires any other is refused.
var hostServices = []string{"log", "metrics"}

// Permissions are the privileges beyond a plugin's own data directory. A
// plugin's manifest declares the most it may hold; ExternalConfig.Permissions
// can only narrow that.
type Permissions struct {
	// FilesystemRead and FilesystemWrite are paths. An operator path narrows
	// a manifest path when it is that path or lies beneath it.
	FilesystemRead  []string `yaml:"filesystemRead" json:"filesystemRead,omitempty"`
	FilesystemWrite []string `yaml:"filesystemWrite" json:"filesystemWrite,omitempty"`
	// NetworkConnect and NetworkListen are host:port addresses, matched
	// exactly.
	NetworkConnect []string `yaml:"networkConnect" json:"networkConnect,omitempty"`
	NetworkListen  []string `yaml:"networkListen" json:"networkListen,omitempty"`
	// Exec lists executables, matched exactly.
	Exec []string `yaml:"exec" json:"exec,omitempty"`
	// MaxMemoryBytes and MaxOpenFiles are ceilings; zero in a manifest
	// declares no limit, and zero in operator configuration keeps the
	// manifest's value.
	MaxMemoryBytes uint64 `yaml:"maxMemoryBytes" json:"maxMemoryBytes,omitempty"`
	MaxOpenFiles   uint32 `yaml:"maxOpenFiles" json:"maxOpenFiles,omitempty"`
}

func permissionsFromProto(p *pluginrpc.Permissions) Permissions {
	return Permissions{
		FilesystemRead:  slices.Clone(p.GetFilesystemRead()),
		FilesystemWrite: slices.Clone(p.GetFilesystemWrite()),
		NetworkConnect:  slices.Clone(p.GetNetworkConnect()),
		NetworkListen:   slices.Clone(p.GetNetworkListen()),
		Exec:            slices.Clone(p.GetExec()),
		MaxMemoryBytes:  p.GetMaxMemoryBytes(),
		MaxOpenFiles:    p.GetMaxOpenFiles(),
	}
}

func (p Permissions) proto() *pluginrpc.Permissions {
	return &pluginrpc.Permissions{
		FilesystemRead:  p.FilesystemRead,
		FilesystemWrite: p.FilesystemWrite,
		NetworkConnect:  p.NetworkConnect,
		NetworkListen:   p.NetworkListen,
		Exec:            p.Exec,
		MaxMemoryBytes:  p.MaxMemoryBytes,
		MaxOpenFiles:    p.MaxOpenFiles,
	}
}

func (p Permissions) isZero() bool {
	return len(p.FilesystemRead) == 0 && len(p.FilesystemWrite) == 0 &&
		len(p.NetworkConnect) == 0 && len(p.NetworkListen) == 0 &&
		len(p.Exec) == 0 && p.MaxMemoryBytes == 0 && p.MaxOpenFiles == 0
}

// Narrow returns the permissions a plugin whose manifest allows p receives
// under the operator's request, or an error if the request exceeds p.
func (p Permissions) Narrow(request *Permissions) (Permissions, error) {
	return p.narrow(request)
}

// narrow returns the permissions a plugin whose manifest allows p receives
// under the operator's request. A nil list in the request keeps the
// manifest's list; a non-nil list, empty included, replaces it and must not
// exceed it.
func (p Permissions) narrow(request *Permissions) (Permissions, error) {
	if request == nil {
		return p, nil
	}
	var errs []error
	pick := func(
		name string,
		allowed, want []string,
		within func(allowed []string, item string) bool,
	) []string {
		if want == nil {
			return allowed
		}
		for _, item := range want {
			if !within(allowed, item) {
				errs = append(errs, fmt.Errorf(
					"%s %q is not granted by the plugin manifest", name, item,
				))
			}
		}
		return want
	}
	out := Permissions{
		FilesystemRead: pick(
			"filesystemRead", p.FilesystemRead, request.FilesystemRead,
			pathWithin,
		),
		FilesystemWrite: pick(
			"filesystemWrite", p.FilesystemWrite, request.FilesystemWrite,
			pathWithin,
		),
		NetworkConnect: pick(
			"networkConnect", p.NetworkConnect, request.NetworkConnect,
			slices.Contains[[]string],
		),
		NetworkListen: pick(
			"networkListen", p.NetworkListen, request.NetworkListen,
			slices.Contains[[]string],
		),
		Exec: pick(
			"exec", p.Exec, request.Exec, slices.Contains[[]string],
		),
		MaxMemoryBytes: p.MaxMemoryBytes,
		MaxOpenFiles:   p.MaxOpenFiles,
	}
	if request.MaxMemoryBytes != 0 {
		if p.MaxMemoryBytes != 0 && request.MaxMemoryBytes > p.MaxMemoryBytes {
			errs = append(errs, fmt.Errorf(
				"maxMemoryBytes %d exceeds the manifest's %d",
				request.MaxMemoryBytes, p.MaxMemoryBytes,
			))
		}
		out.MaxMemoryBytes = request.MaxMemoryBytes
	}
	if request.MaxOpenFiles != 0 {
		if p.MaxOpenFiles != 0 && request.MaxOpenFiles > p.MaxOpenFiles {
			errs = append(errs, fmt.Errorf(
				"maxOpenFiles %d exceeds the manifest's %d",
				request.MaxOpenFiles, p.MaxOpenFiles,
			))
		}
		out.MaxOpenFiles = request.MaxOpenFiles
	}
	if err := errors.Join(errs...); err != nil {
		return Permissions{}, fmt.Errorf(
			"operator permissions widen the plugin manifest: %w", err,
		)
	}
	return out, nil
}

func pathWithin(allowed []string, item string) bool {
	item = filepath.Clean(item)
	for _, root := range allowed {
		root = filepath.Clean(root)
		if item == root {
			return true
		}
		if rel, err := filepath.Rel(root, item); err == nil &&
			rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) &&
			!filepath.IsAbs(rel) {
			return true
		}
	}
	return false
}

// checkManifest refuses a manifest the host cannot honor: a platform it does
// not run on, a required host service it does not provide, or storage names
// it does not know.
func checkManifest(m *pluginrpc.Manifest) error {
	if platforms := m.GetPlatforms(); len(platforms) > 0 {
		here := runtime.GOOS + "/" + runtime.GOARCH
		if !slices.Contains(platforms, here) {
			return fmt.Errorf(
				"plugin supports platforms %v, not %s", platforms, here,
			)
		}
	}
	for _, svc := range m.GetRequiredHostServices() {
		if !slices.Contains(hostServices, svc) {
			return fmt.Errorf(
				"plugin requires host service %q, host provides %v",
				svc, hostServices,
			)
		}
	}
	switch tier := m.GetStorageTier(); tier {
	case "":
		if len(m.GetStorageFeatures()) != 0 {
			return errors.New("plugin declares storage features without a storage tier")
		}
	case StorageTierCore.String(), StorageTierAPI.String():
		known := knownStorageFeatures()
		for _, f := range m.GetStorageFeatures() {
			if !slices.Contains(known, StorageFeature(f)) {
				return fmt.Errorf("plugin declares unknown storage feature %q", f)
			}
		}
	default:
		return fmt.Errorf("plugin declares unknown storage tier %q", tier)
	}
	return nil
}

func knownStorageFeatures() []StorageFeature {
	return []StorageFeature{
		StorageFeatureBark, StorageFeatureBlockfrost, StorageFeatureCIP26,
		StorageFeatureDatumIndex, StorageFeatureKupo, StorageFeatureMCP,
		StorageFeatureMesh, StorageFeatureMidnight,
		StorageFeatureOffchainMetadata, StorageFeatureOgmios,
		StorageFeatureTxHistoryBackfill, StorageFeatureUtxorpc,
	}
}

// resolveSettings builds the configuration handed to a plugin: the literal
// settings plus values the host reads from files and its own environment, so
// the plugin never reads either itself. A field set in more than one place is
// an error.
func (c ExternalConfig) resolveSettings(
	lookupEnv func(string) (string, bool),
) (map[string]any, error) {
	out := make(map[string]any, len(c.Settings))
	maps.Copy(out, c.Settings)
	set := func(field string, value any) error {
		if _, dup := out[field]; dup {
			return fmt.Errorf("plugin setting %q is set more than once", field)
		}
		out[field] = value
		return nil
	}
	for _, field := range slices.Sorted(maps.Keys(c.SettingsFiles)) {
		contents, err := secretfile.Read(c.SettingsFiles[field])
		if err != nil {
			return nil, fmt.Errorf("read plugin setting %q: %w", field, err)
		}
		if err := set(field, contents); err != nil {
			return nil, err
		}
	}
	for _, field := range slices.Sorted(maps.Keys(c.SettingsEnv)) {
		name := c.SettingsEnv[field]
		value, ok := lookupEnv(name)
		if !ok {
			return nil, fmt.Errorf(
				"plugin setting %q: variable %s is not set", field, name,
			)
		}
		if err := set(field, value); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// validateSettings checks settings against the manifest's JSON Schema and
// returns them as a JSON document.
func validateSettings(
	schemaText string,
	settings map[string]any,
) ([]byte, error) {
	doc, err := json.Marshal(settings)
	if err != nil {
		return nil, fmt.Errorf("encode plugin settings: %w", err)
	}
	if strings.TrimSpace(schemaText) == "" {
		return doc, nil
	}
	var schema jsonschema.Schema
	if err := json.Unmarshal([]byte(schemaText), &schema); err != nil {
		return nil, fmt.Errorf("plugin config schema is invalid: %w", err)
	}
	resolved, err := schema.Resolve(nil)
	if err != nil {
		return nil, fmt.Errorf("plugin config schema is invalid: %w", err)
	}
	var instance any
	if err := json.Unmarshal(doc, &instance); err != nil {
		return nil, fmt.Errorf("decode plugin settings: %w", err)
	}
	if err := resolved.Validate(instance); err != nil {
		return nil, fmt.Errorf(
			"plugin config does not satisfy its schema: %s",
			schemaViolations(err),
		)
	}
	return doc, nil
}

var (
	// validatingPrefix matches the schema-location prefix the validator puts
	// before each message.
	validatingPrefix = regexp.MustCompile(
		`^validating (<anonymous schema>|\S+): `,
	)
	violationKeyword = regexp.MustCompile(`^(\w+)(?:\[[^\]]*\])?:`)
)

// schemaViolations summarizes a validator error as the schema location and
// keyword of each violated rule. The validator's own text quotes the rejected
// value, and a setting read from a file or the environment is frequently a
// secret, so that text must never reach an error or a log.
func schemaViolations(err error) string {
	var out []string
	for line := range strings.SplitSeq(err.Error(), "\n") {
		line = strings.TrimSpace(line)
		location := ""
		for {
			m := validatingPrefix.FindStringSubmatch(line)
			if m == nil {
				break
			}
			location = m[1]
			line = line[len(m[0]):]
		}
		if location == "" {
			continue
		}
		keyword := "constraint"
		if m := violationKeyword.FindStringSubmatch(line); m != nil {
			keyword = m[1]
		} else if strings.HasPrefix(line, "unexpected additional properties") {
			keyword = "additionalProperties"
		}
		out = append(out, location+" violates "+keyword)
	}
	if len(out) == 0 {
		return "a setting is invalid"
	}
	return strings.Join(out, "; ")
}
