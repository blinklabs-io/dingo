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

package pluginstore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"

	"github.com/blinklabs-io/dingo/plugin"
)

var nameRE = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

// ValidateName refuses a plugin name that is not safe as a path component and
// a binary name.
func ValidateName(name string) error {
	if !nameRE.MatchString(name) {
		return fmt.Errorf(
			"invalid plugin name %q: want lowercase letters, digits, '-' or '_', starting with a letter",
			name,
		)
	}
	return nil
}

// BinaryName is the executable name inside an artifact and the install
// directory.
func BinaryName(name string) string { return "dingo-plugin-" + name }

// ManifestCapability is a capability a manifest declares.
type ManifestCapability struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// Manifest is the manifest.json shipped in an artifact layer. It is what an
// operator reviews at install time; the manifest a running plugin serves over
// its control channel stays authoritative for the host.
type Manifest struct {
	Name         string               `json:"name"`
	Version      string               `json:"version"`
	SDKVersion   string               `json:"sdk_version"`
	Capabilities []ManifestCapability `json:"capabilities"`
	HostServices []string             `json:"host_services"`
	Permissions  plugin.Permissions   `json:"permissions"`
	ConfigSchema json.RawMessage      `json:"config_schema,omitempty"`
	Platforms    []string             `json:"platforms"`
}

// ParseManifest decodes and checks a manifest.json. Permissions are decoded
// strictly: a permission this host does not know is refused rather than
// silently left out of what the operator approves.
func ParseManifest(data []byte) (Manifest, error) {
	var raw struct {
		Permissions json.RawMessage `json:"permissions"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return Manifest{}, fmt.Errorf("decode manifest.json: %w", err)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return Manifest{}, fmt.Errorf("decode manifest.json: %w", err)
	}
	if len(raw.Permissions) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw.Permissions))
		dec.DisallowUnknownFields()
		var p plugin.Permissions
		if err := dec.Decode(&p); err != nil {
			return Manifest{}, fmt.Errorf("decode manifest permissions: %w", err)
		}
		m.Permissions = p
	}
	if err := ValidateName(m.Name); err != nil {
		return Manifest{}, err
	}
	if m.Version == "" {
		return Manifest{}, errors.New("manifest has no version")
	}
	return m, nil
}

// Supports reports whether the manifest lists platform as os/arch.
func (m Manifest) Supports(platform string) bool {
	return slices.Contains(m.Platforms, platform)
}
