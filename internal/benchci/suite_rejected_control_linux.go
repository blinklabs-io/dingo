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
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// SuiteRejectedControl identifies a deliberately failed source experiment.
// Kind selects the required observed failure, never a supplied passing verdict.
type SuiteRejectedControl struct {
	Kind      string `json:"kind"`
	Directory string `json:"directory"`
}

// VerifySuiteRejectedControl verifies the canonical journal and its original
// failure footer. It never publishes a successful receipt or reduces metrics.
// Peer loss additionally requires original frame bytes with finalized loss
// counters; an arbitrary failed operation cannot stand in for observer loss.
func VerifySuiteRejectedControl(control SuiteRejectedControl) (string, error) {
	if control.Kind != "observer_loss_rejected" &&
		control.Kind != "collector_overload_rejected" {
		return "", errors.New("unknown suite negative source control")
	}
	if _, err := os.Lstat(filepath.Join(control.Directory, "execution.complete.json")); !errors.Is(
		err,
		os.ErrNotExist,
	) {
		return "", errors.New(
			"negative source control has an acceptance receipt or inaccessible state",
		)
	}
	raw, err := os.ReadFile(filepath.Join(control.Directory, "execution.jsonl"))
	if err != nil {
		return "", err
	}
	normalized, failure, err := suiteRejectedJournal(raw)
	if err != nil {
		return "", err
	}
	lost := false
	boundedCollector := false
	var peerProcess *experiment.ProcessSpec
	err = experiment.ReadJournal(
		bytes.NewReader(normalized),
		func(row experiment.Record) error {
			if row.Kind == "trial.preparation" {
				var plan struct {
					Peer *experiment.PeerPlan `json:"peer"`
				}
				if err := json.Unmarshal(row.Data, &plan); err != nil {
					return err
				}
				if plan.Peer != nil {
					if peerProcess != nil {
						return errors.New(
							"negative source control declares duplicate peer plan",
						)
					}
					process := plan.Peer.Process
					if process.Name == "" || process.Generation == 0 {
						return errors.New(
							"negative source control peer lacks process generation",
						)
					}
					peerProcess = &process
				}
			}
			if row.Kind == "collector.roles" {
				var data struct {
					QueueCapacity int    `json:"queue_capacity"`
					Kind          string `json:"kind"`
				}
				if err := json.Unmarshal(row.Data, &data); err != nil {
					return err
				}
				boundedCollector = boundedCollector ||
					(row.Source == "body-collector" && data.Kind == "separate-body-fetch" && data.QueueCapacity > 0)
			}
			if control.Kind != "observer_loss_rejected" ||
				row.Kind != "stream.frame" {
				return nil
			}
			if peerProcess == nil {
				return errors.New(
					"loss control lacks original peer process declaration",
				)
			}
			var frame experiment.Frame
			if err := json.Unmarshal(row.Data, &frame); err != nil {
				return err
			}
			if !frame.JSON {
				return nil
			}
			data, err := suiteRejectedFrame(
				control.Directory,
				row.Source,
				row.Session,
				frame,
			)
			if err != nil {
				return err
			}
			if row.Source != peerProcess.Name+".stdout" ||
				row.Session != peerProcess.Generation {
				return nil
			}
			var peer experiment.PeerRecord
			if err := json.Unmarshal(data, &peer); err != nil {
				return err
			}
			if peer.Kind == "source_final" && peer.Stats != nil &&
				peer.Stats.Finalized &&
				peer.Stats.Produced != nil &&
				peer.Stats.Delivered != nil &&
				peer.Stats.Dropped != nil &&
				peer.Stats.Discarded != nil {
				stats := peer.Stats
				if *stats.Dropped > 0 || *stats.Discarded > 0 ||
					*stats.Delivered < *stats.Produced {
					lost = true
				}
			}
			return nil
		},
	)
	if err != nil {
		return "", err
	}
	switch control.Kind {
	case "collector_overload_rejected":
		if !boundedCollector ||
			!strings.Contains(
				failure,
				"body-fetch collector overflow invalidates outcome coverage",
			) {
			return "", errors.New(
				"negative control did not observe bounded body collector overflow",
			)
		}
	case "observer_loss_rejected":
		if !lost ||
			!strings.Contains(
				failure,
				"external peer source finalization is incomplete",
			) {
			return "", errors.New(
				"negative control lacks finalized peer loss and controller rejection",
			)
		}
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func suiteRejectedJournal(raw []byte) ([]byte, string, error) {
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		return nil, "", errors.New("failed journal lacks a complete footer")
	}
	end := len(raw) - 1
	start := bytes.LastIndexByte(raw[:end], '\n') + 1
	var row experiment.Record
	if err := json.Unmarshal(raw[start:end], &row); err != nil {
		return nil, "", err
	}
	canonical, err := json.Marshal(row)
	if err != nil || !bytes.Equal(canonical, raw[start:end]) ||
		row.Kind != "journal.final" {
		return nil, "", errors.New(
			"failed journal footer is noncanonical or missing",
		)
	}
	var footer struct {
		Records  uint64 `json:"records"`
		SHA256   string `json:"sha256"`
		Complete bool   `json:"complete"`
		Error    string `json:"error,omitempty"`
	}
	if err := json.Unmarshal(row.Data, &footer); err != nil {
		return nil, "", err
	}
	canonical, err = json.Marshal(footer)
	if err != nil || !bytes.Equal(canonical, row.Data) || footer.Complete ||
		footer.Error == "" {
		return nil, "", errors.New(
			"negative control lacks a canonical explicit failure",
		)
	}
	failure := footer.Error
	footer.Complete = true
	footer.Error = ""
	row.Data, err = json.Marshal(footer)
	if err != nil {
		return nil, "", err
	}
	final, err := json.Marshal(row)
	if err != nil {
		return nil, "", err
	}
	normalized := append(bytes.Clone(raw[:start]), final...)
	normalized = append(normalized, '\n')
	// Only the footer verdict changes in memory; ReadJournal still verifies the
	// original prefix hash, counts, sequence, source order and final identity.
	if err := experiment.ReadJournal(bytes.NewReader(normalized), nil); err != nil {
		return nil, "", err
	}
	return normalized, failure, nil
}

func suiteRejectedFrame(
	directory, source string,
	generation uint64,
	frame experiment.Frame,
) ([]byte, error) {
	name := strings.TrimSuffix(source, ".stdout")
	suffix := "stdout"
	if name == source {
		name = strings.TrimSuffix(source, ".stderr")
		suffix = "stderr"
	}
	if name == source || name == "" || strings.ContainsAny(name, "/\\\x00") ||
		generation == 0 ||
		frame.Offset < 0 ||
		frame.Bytes <= 0 {
		return nil, errors.New(
			"negative source frame lacks its original stream identity",
		)
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	file, err := root.Open(
		fmt.Sprintf("%s.%d.%s.raw.gz", name, generation, suffix),
	)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader, err := gzip.NewReader(file)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	if _, err = io.CopyN(io.Discard, reader, frame.Offset); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(reader, frame.Bytes))
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(data)
	if int64(len(data)) != frame.Bytes ||
		hex.EncodeToString(digest[:]) != frame.SHA256 ||
		!json.Valid(data) {
		return nil, errors.New(
			"negative source frame bytes do not match journal",
		)
	}
	return data, nil
}
