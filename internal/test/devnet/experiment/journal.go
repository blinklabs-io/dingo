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

// Package experiment records controlled daemon experiments independently of
// their statistical analysis. It is test infrastructure, not node runtime code.
package experiment

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"sync"
	"time"
	"unicode/utf8"
)

// Record retains collector order separately from source order and occurrence.
// ElapsedNS uses the collector's monotonic clock; At is a UTC diagnostic.
type Record struct {
	Version        int             `json:"version"`
	Sequence       uint64          `json:"sequence"`
	Source         string          `json:"source"`
	Session        uint64          `json:"session"`
	SourceSequence uint64          `json:"source_sequence"`
	Kind           string          `json:"kind"`
	At             time.Time       `json:"collected_at"`
	ElapsedNS      int64           `json:"elapsed_ns"`
	Occurrence     time.Time       `json:"occurrence"`
	Data           json.RawMessage `json:"data"`
}

type finalization struct {
	Records  uint64 `json:"records"`
	SHA256   string `json:"sha256"`
	Complete bool   `json:"complete"`
	Error    string `json:"error,omitempty"`
}

// Journal writes each record before returning. A failed write poisons the
// entire capture; callers must propagate Err even if later operations succeed.
type Journal struct {
	mu       sync.Mutex
	out      io.Writer
	start    time.Time
	digest   hash.Hash
	sequence uint64
	sources  map[string]uint64
	err      error
	closed   bool
}

// NewJournal starts a versioned capture on an exclusive, caller-owned stream.
// The caller owns closing and syncing the stream after Finish.
func NewJournal(out io.Writer) *Journal {
	return &Journal{
		out:     out,
		start:   time.Now(),
		digest:  sha256.New(),
		sources: make(map[string]uint64),
	}
}

// OpenJournal creates a private artifact without replacing another trial.
func OpenJournal(path string) (*Journal, *os.File, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, nil, err
	}
	return NewJournal(f), f, nil
}

// Append records a source boundary. A zero occurrence explicitly means that
// the source supplied no occurrence timestamp, rather than a collector estimate.
func (j *Journal) Append(
	source string,
	session uint64,
	kind string,
	occurrence time.Time,
	data any,
) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		return j.err
	}
	if j.closed {
		return errors.New("journal already finalized")
	}
	if source == "" || kind == "" || kind == "journal.final" ||
		!utf8.ValidString(source) ||
		!utf8.ValidString(kind) {
		j.err = errors.New("invalid source or reserved record kind")
		return j.err
	}
	payload, err := json.Marshal(data)
	if err != nil {
		j.err = err
		return err
	}
	now := time.Now()
	key := fmt.Sprintf("%s\x00%d", source, session)
	j.sources[key]++
	j.sequence++
	row := Record{
		Version: 1, Sequence: j.sequence, Source: source, Session: session,
		SourceSequence: j.sources[key], Kind: kind, At: now.UTC(), ElapsedNS: now.Sub(j.start).Nanoseconds(), Occurrence: occurrence.UTC(), Data: payload,
	}
	return j.write(row, true)
}

func (j *Journal) write(row Record, digest bool) error {
	raw, err := json.Marshal(row)
	if err != nil {
		j.err = err
		return err
	}
	raw = append(raw, '\n')
	n, err := j.out.Write(raw)
	if err == nil && n != len(raw) {
		err = io.ErrShortWrite
	}
	if err != nil {
		j.err = err
		return err
	}
	if digest {
		_, _ = j.digest.Write(raw)
	}
	return nil
}

// Finish closes the logical recording. An execution failure produces a
// readable but explicitly invalid footer; a broken writer may prevent it.
func (j *Journal) Finish(executionErr error) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return errors.Join(j.err, errors.New("journal already finalized"))
	}
	j.closed = true
	if j.err != nil {
		return j.err
	}
	f := finalization{
		Records:  j.sequence,
		SHA256:   hex.EncodeToString(j.digest.Sum(nil)),
		Complete: executionErr == nil,
	}
	if executionErr != nil {
		f.Error = executionErr.Error()
	}
	raw, err := json.Marshal(f)
	if err != nil {
		j.err = err
		return err
	}
	now := time.Now()
	err = j.write(
		Record{
			Version:   1,
			Sequence:  j.sequence + 1,
			Source:    "collector",
			Kind:      "journal.final",
			At:        now.UTC(),
			ElapsedNS: now.Sub(j.start).Nanoseconds(),
			Data:      raw,
		},
		false,
	)
	return errors.Join(executionErr, err)
}

// Err returns the first serialization or output failure.
func (j *Journal) Err() error { j.mu.Lock(); defer j.mu.Unlock(); return j.err }

// ReadJournal verifies framing, order, digest and finalization before accepting
// a recording. visit can stream records into a reducer without retaining them.
// Any partial effects of visit must be discarded if this function fails.
// Filesystem trial acceptance additionally requires ReadCompletedTrial.
func ReadJournal(in io.Reader, visit func(Record) error) error {
	reader := bufio.NewReaderSize(in, 64*1024)
	digest := sha256.New()
	var count uint64
	var elapsed int64
	sources := make(map[string]uint64)
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			return fmt.Errorf("journal missing finalization: %w", err)
		}
		raw := line[:len(line)-1]
		var row Record
		d := json.NewDecoder(bytes.NewReader(raw))
		d.DisallowUnknownFields()
		if err := d.Decode(&row); err != nil {
			return err
		}
		if row.Version != 1 || row.Sequence != count+1 ||
			row.ElapsedNS < elapsed ||
			row.ElapsedNS < 0 ||
			row.At.IsZero() ||
			row.Source == "" ||
			row.Kind == "" {
			return errors.New("invalid journal identity, order or clock")
		}
		elapsed = row.ElapsedNS
		canonical, err := json.Marshal(row)
		if err != nil {
			return err
		}
		if !bytes.Equal(raw, canonical) {
			return errors.New("noncanonical journal record")
		}
		if row.Kind == "journal.final" {
			if row.Source != "collector" || row.Session != 0 ||
				row.SourceSequence != 0 || !row.Occurrence.IsZero() {
				return errors.New("invalid journal finalizer identity")
			}
			var f finalization
			if err := json.Unmarshal(row.Data, &f); err != nil {
				return err
			}
			payload, err := json.Marshal(f)
			if err != nil {
				return err
			}
			if !bytes.Equal(row.Data, payload) {
				return errors.New("noncanonical journal finalization")
			}
			if !f.Complete || f.Error != "" || f.Records != count ||
				f.SHA256 != hex.EncodeToString(digest.Sum(nil)) {
				return errors.New("incomplete or corrupt journal")
			}
			if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
				return errors.New("journal has a lost or unexpected tail")
			}
			return nil
		}
		key := fmt.Sprintf("%s\x00%d", row.Source, row.Session)
		sources[key]++
		if row.SourceSequence != sources[key] {
			return errors.New("source sequence discontinuity")
		}
		_, _ = digest.Write(line)
		count++
		if visit != nil {
			if err := visit(row); err != nil {
				return err
			}
		}
	}
}
