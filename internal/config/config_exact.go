// Copyright 2026 Blink Labs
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

package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"gopkg.in/yaml.v3"
)

// LoadConfigFileExact loads one explicit YAML file over built-in defaults
// without consulting or publishing process-global configuration, applying the
// caller's ambient environment, or reading file-backed secrets. It is intended
// for controllers that prepare state for a separately declared child process
// whose ProcessSpec admits no configuration flags or environment overrides.
func LoadConfigFileExact(configFile string) (*Config, error) {
	if !filepath.IsAbs(configFile) {
		return nil, errors.New("exact config file path is not absolute")
	}
	cfg := newDefaultConfig()
	buf, err := os.ReadFile(configFile)
	if err != nil {
		return nil, fmt.Errorf("error reading config file: %w", err)
	}
	cfg.midnightYAMLFields = collectMidnightYAMLFields(buf)
	if err := checkSecretFileYAML(buf); err != nil {
		return nil, fmt.Errorf("config file %s: %w", configFile, err)
	}
	baseBuf, chainsNode, err := splitNamedChains(buf)
	if err != nil {
		return nil, fmt.Errorf(
			"error parsing config file %s: %w",
			configFile,
			err,
		)
	}
	var root map[string]yaml.Node
	if err := yaml.Unmarshal(baseBuf, &root); err != nil {
		return nil, fmt.Errorf(
			"error parsing config file %s: %w",
			configFile,
			err,
		)
	}
	if _, wrapped := root["config"]; wrapped {
		tempCfg := tempConfig{Config: cfg}
		decoder := yaml.NewDecoder(bytes.NewReader(baseBuf))
		decoder.KnownFields(true)
		if err := decoder.Decode(&tempCfg); err != nil &&
			!errors.Is(err, io.EOF) {
			return nil, fmt.Errorf(
				"error parsing config section in %s: %w",
				configFile,
				err,
			)
		}
		if tempCfg.Config == nil {
			return nil, fmt.Errorf(
				"config section in %s must be a mapping",
				configFile,
			)
		}
	} else {
		decoder := yaml.NewDecoder(bytes.NewReader(baseBuf))
		decoder.KnownFields(true)
		if err := decoder.Decode(cfg); err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("error parsing config file %s: %w", configFile, err)
		}
	}
	cfg.namedChains, err = decodeNamedChains(cfg, chainsNode)
	if err != nil {
		return nil, fmt.Errorf(
			"error parsing config file %s: %w",
			configFile,
			err,
		)
	}
	if err = cfg.RecordSourceProvenance(configFile); err != nil {
		return nil, fmt.Errorf("recording config provenance: %w", err)
	}
	if err = cfg.rejectExactSecretFiles(); err != nil {
		return nil, err
	}
	applyMidnightNetworkDefaults(cfg)
	for _, chainCfg := range cfg.namedChains {
		applyMidnightNetworkDefaults(chainCfg)
	}
	cfg.ApplyDefaults()
	return cfg, nil
}

func (c *Config) rejectExactSecretFiles() error {
	check := func(prefix string, cfg *Config) error {
		if cfg == nil {
			return fmt.Errorf("%sconfiguration is absent", prefix)
		}
		for _, setting := range secretFileSettings {
			if configFieldValue(cfg, setting.fileField).String() != "" {
				return fmt.Errorf(
					"exact config cannot reference unattested %s%s",
					prefix,
					setting.fileYAML,
				)
			}
		}
		return nil
	}
	if err := check("", c); err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(c.namedChains)) {
		if err := check("chains."+name+".", c.namedChains[name]); err != nil {
			return err
		}
	}
	return nil
}
