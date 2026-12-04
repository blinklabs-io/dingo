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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ReferenceEventLog declares the stock GHC GC eventlog separately from JSON
// Resources samples. The output remains a native binary artifact.
type ReferenceEventLog struct {
	Path string `json:"path"`
}

// Validate binds GC events and RTS statistics to one explicit managed output.
// An inherited GHCRTS value cannot override the declared logging profile.
func (p ReferenceEventLog) Validate(spec ProcessSpec, directory string) error {
	if spec.Name == "" || strings.ContainsAny(spec.Name, "/\\\x00") ||
		!filepath.IsAbs(directory) ||
		p.Path != filepath.Join(directory, spec.Name+".rts.eventlog") {
		return errors.New(
			"reference eventlog requires its own native artifact path",
		)
	}
	environment := 0
	for _, entry := range spec.Environment {
		if strings.HasPrefix(entry, "GHCRTS=") {
			if entry != "GHCRTS=" {
				return errors.New(
					"reference eventlog cannot inherit an RTS override",
				)
			}
			environment++
		}
	}
	if environment != 1 {
		return errors.New(
			"reference eventlog requires one explicit empty GHCRTS",
		)
	}
	opened, closed, inside := false, false, false
	statistics, events, output := 0, 0, 0
	for _, argument := range spec.Arguments {
		if strings.HasPrefix(argument, "--nonmoving-gc") {
			return errors.New(
				"reference eventlog collection profile requires the moving collector",
			)
		}
		switch argument {
		case "+RTS":
			if opened || closed {
				return errors.New(
					"reference eventlog has ambiguous RTS sections",
				)
			}
			opened, inside = true, true
			continue
		case "-RTS":
			if !inside {
				return errors.New(
					"reference eventlog has an unmatched RTS terminator",
				)
			}
			inside, closed = false, true
			continue
		case "--RTS":
			return errors.New(
				"reference eventlog cannot disable RTS argument processing",
			)
		}
		if argument == "-T" {
			if !inside {
				return errors.New(
					"reference eventlog statistics flag is outside RTS",
				)
			}
			statistics++
		}
		if strings.HasPrefix(argument, "-l") {
			if !inside || argument != "-lg" {
				return errors.New(
					"reference eventlog has an unverified event filter",
				)
			}
			events++
		}
		if strings.HasPrefix(argument, "-ol") {
			if !inside || argument != "-ol"+p.Path {
				return errors.New(
					"reference eventlog has an ambiguous output argument",
				)
			}
			output++
		}
	}
	if !opened || !closed || inside || statistics != 1 || events != 1 ||
		output != 1 {
		return errors.New(
			"reference eventlog requires explicit GC logging, statistics and output",
		)
	}
	return nil
}

// ReferenceEventLogArtifact seals exact file bytes and the owning process.
// Complete certifies capture; the decoder separately verifies native semantics.
type ReferenceEventLogArtifact struct {
	Plan     ReferenceEventLog `json:"plan"`
	Identity ProcessIdentity   `json:"identity"`
	File     RawArtifact       `json:"file"`
}

// Capture seals a reaped managed process's output before journal finalization.
// A live process or a replaced file cannot masquerade as a completed eventlog.
func (p ReferenceEventLog) Capture(
	process *Process,
	j *Journal,
) (resultErr error) {
	result := ReferenceEventLogArtifact{
		Plan:     p,
		Identity: process.Identity,
		File: RawArtifact{
			Artifact:    filepath.Base(p.Path),
			Compression: "none",
		},
	}
	defer func() {
		result.File.Complete, result.File.Error = resultErr == nil, errorText(
			resultErr,
		)
		resultErr = errors.Join(
			resultErr,
			j.Append(
				process.Spec.Name,
				process.Spec.Generation,
				"reference.eventlog.final",
				time.Time{},
				result,
			),
		)
	}()
	if err := p.Validate(process.Spec, filepath.Dir(p.Path)); err != nil {
		return err
	}
	if process.cmd == nil {
		return errors.New(
			"reference eventlog finalization requires a managed process",
		)
	}
	if _, exited := process.CompletionTime(); !exited {
		return errors.New("reference eventlog process is still live")
	}
	declared, err := os.Lstat(p.Path)
	if err != nil {
		return err
	}
	if !declared.Mode().IsRegular() {
		return errors.New("reference eventlog is not a regular native file")
	}
	f, err := os.Open(p.Path)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, f.Close()) }()
	before, err := f.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(declared, before) {
		return errors.New("reference eventlog changed before capture")
	}
	digest := sha256.New()
	size, err := io.Copy(digest, f)
	if err != nil {
		return err
	}
	after, err := f.Stat()
	if err != nil {
		return err
	}
	current, err := os.Lstat(p.Path)
	if err != nil {
		return err
	}
	if size != before.Size() || after.Size() != size ||
		!before.ModTime().Equal(after.ModTime()) ||
		!os.SameFile(after, current) ||
		!current.Mode().IsRegular() {
		return errors.New("reference eventlog changed during capture")
	}
	result.File.Bytes, result.File.StoredBytes = size, size
	result.File.SHA256 = hex.EncodeToString(digest.Sum(nil))
	result.File.StoredSHA256 = result.File.SHA256
	return f.Sync()
}
