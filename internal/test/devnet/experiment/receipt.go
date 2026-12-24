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
	"io"
	"os"
	"path/filepath"
)

// RecordingFile supplies the final durability barriers for an owned journal.
type RecordingFile interface {
	Sync() error
	Close() error
}

type recordingReceipt struct {
	Version       int    `json:"version"`
	JournalSHA256 string `json:"journal_sha256"`
}

// FinishRecording publishes an acceptance receipt only after logical capture,
// journal sync/close and directory sync all succeed. Failure preserves the raw
// journal without certifying it as a completed trial.
func FinishRecording(
	j *Journal,
	file RecordingFile,
	directory string,
	executionErr error,
	cleanup func() error,
) error {
	err := errors.Join(j.Finish(executionErr), file.Sync(), file.Close())
	if err != nil {
		return err
	}
	if cleanup != nil {
		if err = cleanup(); err != nil {
			return err
		}
	}
	if err = syncRecordingDirectory(directory); err != nil {
		return err
	}
	digest, err := FileSHA256(filepath.Join(directory, "execution.jsonl"))
	if err != nil {
		return err
	}
	raw, err := json.Marshal(
		recordingReceipt{Version: 1, JournalSHA256: digest},
	)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	pending := filepath.Join(directory, ".execution.complete.pending")
	final := filepath.Join(directory, "execution.complete.json")
	if _, err = os.Lstat(final); !errors.Is(err, os.ErrNotExist) {
		return errors.New(
			"trial completion receipt already exists or is inaccessible",
		)
	}
	f, err := os.OpenFile(pending, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(pending) }()
	n, writeErr := f.Write(raw)
	if writeErr == nil && n != len(raw) {
		writeErr = io.ErrShortWrite
	}
	if err = errors.Join(writeErr, f.Sync(), f.Close()); err != nil {
		return err
	}
	if err = os.Rename(pending, final); err != nil {
		return err
	}
	if err = syncRecordingDirectory(directory); err != nil {
		return errors.Join(
			err,
			os.Remove(final),
			syncRecordingDirectory(directory),
		)
	}
	return nil
}

func syncRecordingDirectory(directory string) error {
	f, err := os.Open(directory)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// ReadCompletedTrial verifies the acceptance receipt and hashes the exact bytes
// consumed by ReadJournal. Visitor effects remain provisional until this call
// succeeds; a logical footer alone cannot certify a filesystem recording.
func ReadCompletedTrial(directory string, visit func(Record) error) error {
	raw, err := os.ReadFile(filepath.Join(directory, "execution.complete.json"))
	if err != nil {
		return err
	}
	var receipt recordingReceipt
	if err = json.Unmarshal(raw, &receipt); err != nil {
		return err
	}
	canonical, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	if receipt.Version != 1 || !fullHash(receipt.JournalSHA256) ||
		!bytes.Equal(raw, append(canonical, '\n')) {
		return errors.New("invalid trial completion receipt")
	}
	f, err := os.Open(filepath.Join(directory, "execution.jsonl"))
	if err != nil {
		return err
	}
	digest := sha256.New()
	err = errors.Join(ReadJournal(io.TeeReader(f, digest), visit), f.Close())
	if err != nil {
		return err
	}
	if hex.EncodeToString(digest.Sum(nil)) != receipt.JournalSHA256 {
		return errors.New("journal differs from its completed trial receipt")
	}
	return nil
}
