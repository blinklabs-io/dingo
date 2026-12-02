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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

func (n *resourceNodeCapture) observeReferenceEventLog(
	row experiment.Record,
	sourceDirectory, directory string,
) error {
	plan := n.plan.ReferenceEventLog
	if plan == nil || !n.plan.Endpoint.IsReference ||
		n.plan.Mode != "managed" ||
		row.Session != n.plan.Process.Generation ||
		n.result.ReferenceEventLog != nil ||
		n.result.Identity.PID == 0 {
		return errors.New(
			"undeclared, duplicate or misattributed reference eventlog",
		)
	}
	if err := plan.Validate(n.plan.Process, sourceDirectory); err != nil {
		return err
	}
	if err := requiredResourceFields(row.Data, "plan", "identity", "file"); err != nil {
		return err
	}
	var artifact experiment.ReferenceEventLogArtifact
	if err := json.Unmarshal(row.Data, &artifact); err != nil {
		return err
	}
	f := artifact.File
	if artifact.Plan != *plan ||
		!reflect.DeepEqual(artifact.Identity, n.result.Identity) ||
		!f.Complete ||
		f.Error != "" ||
		f.Compression != "none" ||
		f.Artifact != n.plan.Process.Name+".rts.eventlog" ||
		f.Bytes <= 0 ||
		f.StoredBytes != f.Bytes ||
		!referenceHash(f.SHA256) ||
		f.StoredSHA256 != f.SHA256 {
		return errors.New(
			"reference eventlog differs from its declared process or native bytes",
		)
	}
	path := filepath.Join(directory, f.Artifact)
	stat, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !stat.Mode().IsRegular() || stat.Size() != f.Bytes {
		return errors.New(
			"reference eventlog file is missing, substituted or truncated",
		)
	}
	pid := n.result.Identity.PID
	if pid <= 0 || uint64(pid) > math.MaxUint32 {
		return errors.New("GHC process identity exceeds the native PID range")
	}
	collections, err := readRecordedGHCFile(
		path,
		f,
		uint32(pid),
	)
	if err != nil {
		return err
	}
	n.result.GHCCollections = collections
	n.result.ReferenceEventLog = &artifact
	return nil
}

func readRecordedGHCFile(
	path string,
	artifact experiment.RawArtifact,
	pid uint32,
) (result *GHCCollections, resultErr error) {
	if artifact.Bytes <= 0 {
		return nil, errors.New("GHC artifact lacks a positive byte count")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, file.Close()) }()
	digest := sha256.New()
	log, err := ReadGHCEventLog(io.TeeReader(file, digest))
	if err != nil {
		return nil, err
	}
	if log.Bytes != uint64(artifact.Bytes) ||
		hex.EncodeToString(digest.Sum(nil)) != artifact.SHA256 {
		return nil, errors.New(
			"reference eventlog parsed bytes differ from capture",
		)
	}
	return ReduceGHCCollections(log, pid)
}
