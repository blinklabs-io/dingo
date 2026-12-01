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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"strings"
)

type recordedStreamKey struct {
	source  string
	session uint64
}

type recordedStream struct {
	artifact RawArtifact
	file     *os.File
	zip      *gzip.Reader
	reader   io.Reader
	raw      *countWriter
	stored   *countWriter
	rawHash  hash.Hash
	fileHash hash.Hash
	final    bool
}

// ReadCompletedStreams replays a durable trial with its byte-exact stdout and
// stderr artifacts. Each JSON frame accompanies its journal record; other
// records have a nil frame. Visitor effects remain provisional until success.
// Memory use depends on the largest frame and number of streams, not run length.
// Native completeness, body artifacts and benchmark semantics require separate
// validation; a valid stream recording alone does not certify an experiment.
func ReadCompletedStreams(
	directory string,
	visit func(Record, *JSONRecord) error,
) (resultErr error) {
	streams := make(map[recordedStreamKey]*recordedStream)
	// Final manifests follow their frames. Read them from the verified journal
	// first so replay never guesses which file belongs to a source generation.
	if err := ReadCompletedTrial(directory, func(row Record) error {
		if row.Kind != "stream.final" {
			return nil
		}
		key := recordedStreamKey{row.Source, row.Session}
		if _, ok := streams[key]; ok {
			return errors.New("duplicate raw stream finalization")
		}
		var artifact RawArtifact
		if err := json.Unmarshal(row.Data, &artifact); err != nil {
			return err
		}
		stream := strings.TrimSuffix(row.Source, ".stdout")
		suffix := "stdout"
		if stream == row.Source {
			stream = strings.TrimSuffix(row.Source, ".stderr")
			suffix = "stderr"
		}
		want := fmt.Sprintf("%s.%d.%s.raw.gz", stream, row.Session, suffix)
		if stream == row.Source || stream == "" || row.Session == 0 ||
			strings.ContainsAny(stream, "/\\\x00") || artifact.Artifact != want ||
			!artifact.Complete || artifact.Error != "" ||
			artifact.Compression != "gzip" || artifact.Bytes < 0 ||
			artifact.StoredBytes <= 0 || !fullHash(artifact.SHA256) ||
			!fullHash(artifact.StoredSHA256) {
			return errors.New("invalid raw stream finalization")
		}
		streams[key] = &recordedStream{artifact: artifact}
		return nil
	}); err != nil {
		return err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer func() {
		for _, stream := range streams {
			resultErr = errors.Join(resultErr, stream.close())
		}
		resultErr = errors.Join(resultErr, root.Close())
	}()
	err = ReadCompletedTrial(directory, func(row Record) error {
		if row.Kind != "stream.frame" && row.Kind != "stream.final" {
			if visit != nil {
				return visit(row, nil)
			}
			return nil
		}
		stream := streams[recordedStreamKey{row.Source, row.Session}]
		if stream == nil || stream.final {
			return errors.New(
				"raw frame lacks a finalizer or follows finalization",
			)
		}
		if stream.reader == nil {
			if err := stream.open(root); err != nil {
				return err
			}
		}
		var frame *JSONRecord
		if row.Kind == "stream.final" {
			var artifact RawArtifact
			if err := json.Unmarshal(row.Data, &artifact); err != nil {
				return err
			}
			if artifact != stream.artifact {
				return errors.New("raw stream manifest changed during replay")
			}
			if err := stream.finish(); err != nil {
				return err
			}
		} else {
			var err error
			frame, err = stream.frame(row.Data)
			if err != nil {
				return err
			}
		}
		if visit != nil {
			return visit(row, frame)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, stream := range streams {
		if !stream.final {
			return errors.New("raw stream finalizer was not replayed")
		}
	}
	return nil
}

func (s *recordedStream) open(root *os.Root) error {
	var err error
	s.file, err = root.Open(s.artifact.Artifact)
	if err != nil {
		return err
	}
	info, err := s.file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != s.artifact.StoredBytes {
		return errors.New("raw stream stored length or file type mismatch")
	}
	s.fileHash, s.rawHash = sha256.New(), sha256.New()
	s.stored = &countWriter{Writer: s.fileHash}
	s.raw = &countWriter{Writer: s.rawHash}
	s.zip, err = gzip.NewReader(io.TeeReader(s.file, s.stored))
	if err != nil {
		return err
	}
	s.reader = io.TeeReader(s.zip, s.raw)
	return nil
}

func (s *recordedStream) frame(payload json.RawMessage) (*JSONRecord, error) {
	var frame Frame
	if err := json.Unmarshal(payload, &frame); err != nil {
		return nil, err
	}
	if frame.Offset != s.raw.bytes || frame.Bytes <= 0 ||
		frame.Bytes > s.artifact.Bytes-s.raw.bytes || !fullHash(frame.SHA256) {
		return nil, errors.New("raw stream frame has a gap or invalid extent")
	}
	raw, err := io.ReadAll(io.LimitReader(s.reader, frame.Bytes))
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	if int64(len(raw)) != frame.Bytes ||
		hex.EncodeToString(digest[:]) != frame.SHA256 {
		return nil, errors.New("raw stream frame length or digest mismatch")
	}
	trimmed := bytes.TrimLeft(raw, " \t\r\n")
	looksJSON := bytes.HasPrefix(trimmed, []byte("{")) ||
		bytes.HasPrefix(trimmed, []byte("["))
	if frame.JSON != looksJSON || (frame.JSON && !json.Valid(raw)) {
		return nil, errors.New("raw stream frame JSON classification mismatch")
	}
	if !frame.JSON {
		return nil, nil
	}
	return &JSONRecord{
		Frame: frame, Artifact: s.artifact.Artifact, Raw: raw,
	}, nil
}

func (s *recordedStream) finish() error {
	var tail [1]byte
	if n, err := io.ReadFull(s.reader, tail[:]); n != 0 ||
		!errors.Is(err, io.EOF) {
		return errors.New("raw stream has an unexpected or corrupt tail")
	}
	if s.raw.bytes != s.artifact.Bytes ||
		s.stored.bytes != s.artifact.StoredBytes ||
		hex.EncodeToString(s.rawHash.Sum(nil)) != s.artifact.SHA256 ||
		hex.EncodeToString(s.fileHash.Sum(nil)) != s.artifact.StoredSHA256 {
		return errors.New("raw stream final length or digest mismatch")
	}
	s.final = true
	return s.close()
}

func (s *recordedStream) close() error {
	var err error
	if s.zip != nil {
		err = s.zip.Close()
		s.zip = nil
	}
	if s.file != nil {
		err = errors.Join(err, s.file.Close())
		s.file = nil
	}
	return err
}
