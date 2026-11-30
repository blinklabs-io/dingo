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
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

// Frame points into a byte-exact stdout/stderr artifact. The journal stores
// offsets rather than duplicating large native span payloads on disk.
type Frame struct {
	Offset int64  `json:"offset"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
	JSON   bool   `json:"json"`
}

// JSONRecord borrows one complete JSON frame for the duration of its callback.
// Artifact is filled by a file-backed process capture, relative to its output
// directory. Retained payloads must be copied; journals can retain Frame alone.
type JSONRecord struct {
	Frame    Frame
	Artifact string
	Raw      json.RawMessage
}

// CaptureStream preserves all bytes and frames compact JSON, multiline OTel
// objects/arrays and ordinary log lines. It has no Scanner token-size limit.
// A malformed or interrupted JSON record invalidates the source.
func CaptureStream(
	in io.Reader,
	raw io.Writer,
	journal *Journal,
	source string,
	session uint64,
	onJSON func(JSONRecord) error,
) (resultErr error) {
	writer := &completeWriter{Writer: raw}
	r := bufio.NewReader(io.TeeReader(in, writer))
	defer func() {
		if resultErr != nil && writer.err == nil {
			_, drainErr := io.Copy(io.Discard, r)
			resultErr = errors.Join(resultErr, drainErr)
		}
	}()
	var offset int64
	for {
		start := offset
		var buffer bytes.Buffer
		isJSON, started, inString, escaped := false, false, false, false
		depth := 0
		for {
			b, err := r.ReadByte()
			if err != nil {
				if writer.err != nil {
					return writer.err
				}
				if !errors.Is(err, io.EOF) {
					return err
				}
				if buffer.Len() == 0 {
					return nil
				}
				if isJSON {
					return fmt.Errorf(
						"source %s: torn JSON at offset %d",
						source,
						start,
					)
				}
				break
			}
			buffer.WriteByte(b)
			if !started {
				if b == '\n' {
					break
				}
				if b == ' ' || b == '\t' || b == '\r' {
					continue
				}
				started = true
				isJSON = b == '{' || b == '['
			}
			if !isJSON {
				if b == '\n' {
					break
				}
				continue
			}
			if inString {
				if escaped {
					escaped = false
				} else if b == '\\' {
					escaped = true
				} else if b == '"' {
					inString = false
				}
				continue
			}
			switch b {
			case '"':
				inString = true
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
			if depth == 0 {
				break
			}
		}
		line := buffer.Bytes()
		offset += int64(len(line))
		if isJSON && !json.Valid(line) {
			return fmt.Errorf(
				"source %s: malformed JSON at offset %d",
				source,
				start,
			)
		}
		digest := sha256.Sum256(line)
		frame := Frame{
			Offset: start,
			Bytes:  int64(len(line)),
			SHA256: hex.EncodeToString(digest[:]),
			JSON:   isJSON,
		}
		if e := journal.Append(source, session, "stream.frame", time.Time{}, frame); e != nil {
			return e
		}
		if isJSON && onJSON != nil {
			if e := onJSON(JSONRecord{Frame: frame, Raw: json.RawMessage(line)}); e != nil {
				return e
			}
		}
	}
}

type completeWriter struct {
	io.Writer
	err error
}

func (w *completeWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	w.err = errors.Join(w.err, err)
	return n, err
}
