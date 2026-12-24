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
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"math"
)

// GHCEventType retains the eventlog's own framing declaration. Variable-sized
// payloads use 65535; their individual records supply a 16-bit length.
type GHCEventType struct {
	ID          uint16 `json:"id"`
	Size        uint16 `json:"size"`
	Description string `json:"description"`
	Extra       []byte `json:"extra"`
}

// GHCEvent keeps physical source order, native time and capability distinct.
// Global events use capability 65535. Native timestamps can move backwards in
// file order: GC_END is deliberately emitted with an earlier stats timestamp.
type GHCEvent struct {
	Sequence    uint64 `json:"sequence"`
	Offset      uint64 `json:"offset"`
	Type        uint16 `json:"type"`
	TimestampNS uint64 `json:"timestamp_ns,string"`
	Capability  uint16 `json:"capability"`
	Payload     []byte `json:"payload"`
}

// GHCEventBlock preserves the native buffer extent, including its marker.
type GHCEventBlock struct {
	Offset     uint64 `json:"offset"`
	Bytes      uint32 `json:"bytes"`
	Capability uint16 `json:"capability"`
	StartNS    uint64 `json:"start_ns,string"`
	EndNS      uint64 `json:"end_ns,string"`
}

// GHCEventLog retains the framing and GC/process/clock events needed for
// reduction. Counts cover every type; the original artifact retains all bytes.
type GHCEventLog struct {
	Types    []GHCEventType    `json:"types"`
	Blocks   []GHCEventBlock   `json:"blocks"`
	Events   []GHCEvent        `json:"events"`
	Counts   map[uint16]uint64 `json:"counts"`
	Bytes    uint64            `json:"bytes"`
	Complete bool              `json:"complete"`
}

type ghcLogReader struct {
	input  *bufio.Reader
	offset uint64
}

func (r *ghcLogReader) bytes(size uint32) ([]byte, error) {
	if size > 1<<20 {
		return nil, errors.New("GHC eventlog metadata exceeds reader budget")
	}
	raw := make([]byte, int(size))
	n, err := io.ReadFull(r.input, raw)
	if n < 0 {
		return nil, errors.New("invalid GHC eventlog read length")
	}
	if uint64(n) > math.MaxUint64-r.offset {
		return nil, errors.New("GHC eventlog offset overflows")
	}
	r.offset += uint64(n)
	return raw, err
}

func (r *ghcLogReader) word16() (uint16, error) {
	b, e := r.bytes(2)
	if e != nil {
		return 0, e
	}
	return binary.BigEndian.Uint16(b), nil
}

func (r *ghcLogReader) word32() (uint32, error) {
	b, e := r.bytes(4)
	if e != nil {
		return 0, e
	}
	return binary.BigEndian.Uint32(b), nil
}

// ReadGHCEventLog verifies header declarations, every buffer extent, record
// framing and the native end marker. An incomplete file never returns a result.
// It accepts nonmonotonic file timestamps without inventing chronological order.
func ReadGHCEventLog(input io.Reader) (*GHCEventLog, error) {
	r := ghcLogReader{input: bufio.NewReader(input)}
	marker := func(want uint32) error {
		got, err := r.word32()
		if err != nil {
			return err
		}
		if got != want {
			return errors.New("invalid GHC eventlog section marker")
		}
		return nil
	}
	if err := marker(0x68647262); err != nil {
		return nil, err
	}
	if err := marker(0x68657462); err != nil {
		return nil, err
	}
	result := &GHCEventLog{Counts: make(map[uint16]uint64)}
	types := make(map[uint16]uint16)
	for {
		section, err := r.word32()
		if err != nil {
			return nil, err
		}
		if section == 0x68657465 {
			break
		}
		if section != 0x65746200 {
			return nil, errors.New("invalid GHC event type declaration")
		}
		id, err := r.word16()
		if err != nil {
			return nil, err
		}
		size, err := r.word16()
		if err != nil {
			return nil, err
		}
		if _, exists := types[id]; exists || id == 65535 {
			return nil, errors.New("duplicate or reserved GHC event type")
		}
		length, err := r.word32()
		if err != nil {
			return nil, err
		}
		description, err := r.bytes(length)
		if err != nil {
			return nil, err
		}
		length, err = r.word32()
		if err != nil {
			return nil, err
		}
		extra, err := r.bytes(length)
		if err != nil {
			return nil, err
		}
		if err := marker(0x65746500); err != nil {
			return nil, err
		}
		types[id] = size
		result.Types = append(
			result.Types,
			GHCEventType{
				ID:          id,
				Size:        size,
				Description: string(description),
				Extra:       extra,
			},
		)
	}
	for id, size := range map[uint16]uint16{9: 0, 10: 0, 18: 14, 25: 6, 26: 4, 27: 6, 28: 6, 29: 65535, 32: 8, 43: 16, 51: 12, 52: 38, 53: 58, 54: 0} {
		if actual, present := types[id]; !present || actual != size {
			return nil, errors.New(
				"GHC eventlog lacks the declared native GC/process schema",
			)
		}
	}
	if err := marker(0x68647265); err != nil {
		return nil, err
	}
	if err := marker(0x64617462); err != nil {
		return nil, err
	}
	var blockEnd uint64
	capability := uint16(65535)
	var sequence uint64
	for {
		offset := r.offset
		kind, err := r.word16()
		if err != nil {
			return nil, err
		}
		if kind == 65535 {
			if blockEnd != r.offset || capability != 65535 {
				return nil, errors.New(
					"GHC eventlog terminator is outside its final global buffer",
				)
			}
			if _, err := r.input.ReadByte(); !errors.Is(err, io.EOF) {
				return nil, errors.New(
					"GHC eventlog has bytes after its terminator",
				)
			}
			result.Bytes, result.Complete = r.offset, true
			return result, nil
		}
		size, present := types[kind]
		if !present {
			return nil, errors.New("GHC eventlog uses an undeclared type")
		}
		timestamp, err := r.bytes(8)
		if err != nil {
			return nil, err
		}
		at := binary.BigEndian.Uint64(timestamp)
		if size == 65535 {
			size, err = r.word16()
			if err != nil {
				return nil, err
			}
		}
		payload, err := r.bytes(uint32(size))
		if err != nil {
			return nil, err
		}
		if kind == 18 {
			if blockEnd != 0 && offset != blockEnd {
				return nil, errors.New(
					"GHC eventlog buffer has a gap or overlap",
				)
			}
			bytes := binary.BigEndian.Uint32(payload[:4])
			if bytes < 24 || uint64(bytes) > math.MaxUint64-offset {
				return nil, errors.New("invalid GHC eventlog buffer extent")
			}
			blockEnd = offset + uint64(bytes)
			capability = binary.BigEndian.Uint16(payload[12:])
			result.Blocks = append(
				result.Blocks,
				GHCEventBlock{
					Offset:     offset,
					Bytes:      bytes,
					Capability: capability,
					StartNS:    at,
					EndNS:      binary.BigEndian.Uint64(payload[4:12]),
				},
			)
		} else if blockEnd == 0 || offset >= blockEnd || r.offset > blockEnd {
			return nil, errors.New("GHC eventlog record crosses its declared buffer")
		}
		sequence++
		result.Counts[kind]++
		switch kind {
		case 9, 10, 25, 26, 27, 28, 29, 32, 43, 51, 52, 53, 54:
			result.Events = append(
				result.Events,
				GHCEvent{
					Sequence:    sequence,
					Offset:      offset,
					Type:        kind,
					TimestampNS: at,
					Capability:  capability,
					Payload:     payload,
				},
			)
		}
	}
}
