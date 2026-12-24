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
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/blinklabs-io/gouroboros/ledger"
)

// RecordedBodyHeader is the header identity independently checked against CBOR.
// Era is retained explicitly; a header's protocol major cannot decide its era.
type RecordedBodyHeader struct {
	Slot     uint64 `json:"slot"`
	Number   uint64 `json:"block"`
	Era      string `json:"era"`
	Hash     []byte `json:"hash"`
	Parent   []byte `json:"prevHash"`
	BodySize uint64 `json:"bodySize"`
}

// RecordedBody retains exact collector provenance. Corpus reads are not evidence
// of measured-node serving, application or confirmation. Durations belong to
// the external collector, not to the measured node's native clock.
type RecordedBody struct {
	Source          string             `json:"source"`
	BlockType       uint               `json:"block_type"`
	Archive         *BlockArtifact     `json:"archive,omitempty"`
	Node            string             `json:"node"`
	FetchSession    uint64             `json:"fetch_session"`
	HeaderSession   uint64             `json:"header_session"`
	Request         uint64             `json:"request"`
	Header          RecordedBodyHeader `json:"header"`
	Transactions    []BodyTransaction  `json:"transactions"`
	Artifact        string             `json:"artifact"`
	Offset          uint64             `json:"offset"`
	Bytes           uint64             `json:"bytes"`
	SHA256          string             `json:"sha256"`
	HeaderAt        time.Time          `json:"header_at"`
	FetchStart      time.Time          `json:"fetch_start"`
	FetchEnd        time.Time          `json:"fetch_end"`
	FetchNS         int64              `json:"fetch_ns"`
	HeaderToFetchNS int64              `json:"header_to_fetch_ns"`
}

// BodyEvidence joins a journal declaration to its verified original block bytes.
// Visitor effects remain provisional until ReadCompletedBodies returns success.
type BodyEvidence struct {
	Body RecordedBody `json:"body"`
	CBOR []byte       `json:"cbor"`
}

type recordedBodyFinal struct {
	Records     uint64 `json:"records"`
	Unavailable uint64 `json:"node_unavailable"`
	Bytes       uint64 `json:"uncompressed_bytes"`
	Artifact    string `json:"artifact"`
	SHA256      string `json:"sha256"`
	Complete    bool   `json:"complete"`
	Error       string `json:"error"`
}

type recordedBodies struct {
	manifest recordedBodyFinal
	file     *os.File
	zip      *gzip.Reader
	stored   hash.Hash
	offset   uint64
	records  uint64
	final    bool
}

// ReadCompletedBodies verifies the recording receipt, every length-prefixed
// body, original and stored digests, decoded header and transaction identities,
// provenance and final body counts. It streams one block at a time. It does not
// infer canonicality, application or node timings from the collector's fetch.
func ReadCompletedBodies(
	directory string,
	visit func(Record, BodyEvidence) error,
) (resultErr error) {
	sources := make(map[string]*recordedBodies)
	if err := ReadCompletedTrial(directory, func(row Record) error {
		if row.Kind != "body.final" {
			return nil
		}
		if err := requireBodyFields(row.Data, "records", "node_unavailable", "uncompressed_bytes", "artifact", "sha256", "complete", "error"); err != nil {
			return err
		}
		var m recordedBodyFinal
		if err := json.Unmarshal(row.Data, &m); err != nil {
			return err
		}
		node := strings.TrimSuffix(row.Source, ".blockfetch")
		if node == row.Source || node == "" || strings.ContainsAny(node, "/\\\x00") || row.Session != 1 || sources[row.Source] != nil ||
			m.Artifact != node+".bodies.cbor.gz" || !m.Complete || m.Error != "" || !fullHash(m.SHA256) || m.Bytes > math.MaxInt64 {
			return errors.New("invalid body artifact finalization")
		}
		sources[row.Source] = &recordedBodies{manifest: m}
		return nil
	}); err != nil {
		return err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer func() {
		for _, s := range sources {
			if s.zip != nil {
				resultErr = errors.Join(resultErr, s.zip.Close())
			}
			if s.file != nil {
				resultErr = errors.Join(resultErr, s.file.Close())
			}
		}
		resultErr = errors.Join(resultErr, root.Close())
	}()
	err = ReadCompletedTrial(directory, func(row Record) error {
		if row.Kind != "body.fetched" && row.Kind != "body.final" {
			return nil
		}
		s := sources[row.Source]
		if s == nil || s.final {
			return errors.New("body record lacks its finalizer or follows finalization")
		}
		if s.file == nil {
			var err error
			s.file, err = root.Open(s.manifest.Artifact)
			if err != nil {
				return err
			}
			info, err := s.file.Stat()
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() {
				return errors.New("body artifact is not a regular file")
			}
			s.stored = sha256.New()
			s.zip, err = gzip.NewReader(io.TeeReader(s.file, s.stored))
			if err != nil {
				return err
			}
		}
		if row.Kind == "body.final" {
			var m recordedBodyFinal
			if err := json.Unmarshal(row.Data, &m); err != nil {
				return err
			}
			if m != s.manifest {
				return errors.New("body manifest changed during replay")
			}
			var tail [1]byte
			if n, err := io.ReadFull(s.zip, tail[:]); n != 0 || !errors.Is(err, io.EOF) {
				return errors.New("body artifact has a corrupt or unindexed tail")
			}
			if s.records != m.Records || s.offset != m.Bytes ||
				hex.EncodeToString(s.stored.Sum(nil)) != m.SHA256 {
				return errors.New("body artifact final count, length or stored digest mismatch")
			}
			s.final = true
			return nil
		}
		b, err := readRecordedBody(row)
		if err != nil {
			return err
		}
		if b.Artifact != s.manifest.Artifact || b.Offset != s.offset+8 || b.Bytes == 0 || b.Bytes > math.MaxInt64 ||
			s.offset > s.manifest.Bytes || s.manifest.Bytes-s.offset < 8 ||
			b.Bytes > s.manifest.Bytes-s.offset-8 {
			return errors.New("body artifact has a gap or invalid extent")
		}
		var length [8]byte
		if _, err = io.ReadFull(s.zip, length[:]); err != nil {
			return err
		}
		if binary.BigEndian.Uint64(length[:]) != b.Bytes {
			return errors.New("body length prefix differs from journal")
		}
		raw, err := io.ReadAll(io.LimitReader(s.zip, int64(b.Bytes)))
		if err != nil {
			return err
		}
		digest := sha256.Sum256(raw)
		if uint64(len(raw)) != b.Bytes || hex.EncodeToString(digest[:]) != b.SHA256 {
			return errors.New("body bytes differ from journal digest or length")
		}
		if err = verifyRecordedBody(b, raw); err != nil {
			return err
		}
		s.offset += 8 + b.Bytes
		s.records++
		if visit != nil {
			return visit(row, BodyEvidence{Body: b, CBOR: raw})
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, s := range sources {
		if !s.final {
			return errors.New("body artifact finalizer was not replayed")
		}
	}
	return nil
}

func requireBodyFields(raw json.RawMessage, keys ...string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	for _, key := range keys {
		if len(fields[key]) == 0 || bytes.Equal(fields[key], []byte("null")) {
			return fmt.Errorf("body recording lacks %s", key)
		}
	}
	return nil
}

func readRecordedBody(row Record) (RecordedBody, error) {
	var b RecordedBody
	if err := requireBodyFields(row.Data, "source", "block_type", "node", "fetch_session", "header_session", "request", "header", "artifact", "offset", "bytes", "sha256", "header_at", "fetch_start", "fetch_end", "fetch_ns", "header_to_fetch_ns"); err != nil {
		return b, err
	}
	if err := json.Unmarshal(row.Data, &b); err != nil {
		return b, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(row.Data, &fields); err != nil {
		return b, err
	}
	if len(fields["transactions"]) == 0 {
		return b, errors.New("body recording lacks transactions")
	}
	var transactions []json.RawMessage
	if err := json.Unmarshal(fields["transactions"], &transactions); err != nil {
		return b, err
	}
	for _, tx := range transactions {
		if err := requireBodyFields(tx, "hash", "declared_valid"); err != nil {
			return b, err
		}
	}
	if b.Archive != nil {
		if err := requireBodyFields(fields["archive"], "path", "sha256", "hash", "type"); err != nil {
			return b, err
		}
	}
	if err := requireBodyFields(fields["header"], "slot", "block", "era", "hash", "prevHash", "bodySize"); err != nil {
		return b, err
	}
	if row.Source != b.Node+".blockfetch" || row.Session == 0 || b.Node == "" ||
		b.HeaderSession == 0 || len(b.Header.Hash) != 32 || len(b.Header.Parent) != 32 || b.Header.Era == "" ||
		!fullHash(b.SHA256) || b.FetchNS < 0 || b.HeaderToFetchNS < 0 ||
		b.HeaderAt.IsZero() || b.FetchStart.IsZero() || b.FetchEnd.IsZero() {
		return b, errors.New("body recording lacks identity or collector boundaries")
	}
	switch b.Source {
	case "measured-node":
		if b.Archive != nil || b.FetchSession != row.Session || b.Request == 0 {
			return b, errors.New("measured-node body has invalid serving provenance")
		}
	case "corpus-archive":
		if b.Archive == nil || b.FetchSession != 0 || b.Request != 0 ||
			b.Archive.Type != b.BlockType ||
			b.Archive.Hash != hex.EncodeToString(b.Header.Hash) ||
			b.Archive.SHA256 != b.SHA256 ||
			b.Archive.Path == "" {
			return b, errors.New("corpus body has invalid archive provenance")
		}
	default:
		return b, errors.New("unknown body source provenance")
	}
	return b, nil
}

func verifyRecordedBody(b RecordedBody, raw []byte) error {
	block, err := ledger.NewBlockFromCbor(b.BlockType, raw)
	if err != nil {
		return err
	}
	if block.Hash().String() != hex.EncodeToString(b.Header.Hash) ||
		block.PrevHash().String() != hex.EncodeToString(b.Header.Parent) ||
		block.SlotNumber() != b.Header.Slot ||
		block.BlockNumber() != b.Header.Number ||
		block.Era().Name != b.Header.Era ||
		block.BlockBodySize() != b.Header.BodySize {
		return errors.New("retained body differs from its complete observed header")
	}
	txs := block.Transactions()
	expected := make([]BodyTransaction, 0, len(txs))
	for _, tx := range txs {
		expected = append(
			expected,
			BodyTransaction{Hash: tx.Hash().String(), DeclaredValid: tx.IsValid()},
		)
	}
	if !slices.Equal(expected, b.Transactions) {
		return errors.New("retained body transaction membership differs from journal")
	}
	return nil
}
