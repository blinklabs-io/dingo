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
	"encoding/binary"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func ghcFixtureRecord(kind uint16, at uint64, payload []byte) []byte {
	b := binary.BigEndian.AppendUint16(nil, kind)
	b = binary.BigEndian.AppendUint64(b, at)
	if kind == 29 {
		b = binary.BigEndian.AppendUint16(b, uint16(len(payload)))
	}
	return append(b, payload...)
}

func ghcFixtureBlock(capability uint16, records []byte, final bool) []byte {
	size := 24 + len(records)
	if final {
		size += 2
	}
	payload := binary.BigEndian.AppendUint32(nil, uint32(size))
	payload = binary.BigEndian.AppendUint64(payload, 1000)
	payload = binary.BigEndian.AppendUint16(payload, capability)
	b := ghcFixtureRecord(18, 1, payload)
	b = append(b, records...)
	if final {
		b = binary.BigEndian.AppendUint16(b, 65535)
	}
	return b
}

func ghcFixturePair(first, second uint32) []byte {
	return binary.BigEndian.AppendUint32(
		binary.BigEndian.AppendUint32(nil, first),
		second,
	)
}

func ghcNativeFixture(pid uint32) []byte {
	b := binary.BigEndian.AppendUint32(nil, 0x68647262)
	b = binary.BigEndian.AppendUint32(b, 0x68657462)
	types := map[uint16]uint16{
		9:  0,
		10: 0,
		18: 14,
		25: 6,
		26: 4,
		27: 6,
		28: 6,
		29: 65535,
		32: 8,
		43: 16,
		51: 12,
		52: 38,
		53: 58,
		54: 0,
	}
	ids := make([]uint16, 0, len(types))
	for id := range types {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		b = binary.BigEndian.AppendUint32(b, 0x65746200)
		b = binary.BigEndian.AppendUint16(b, id)
		b = binary.BigEndian.AppendUint16(b, types[id])
		b = binary.BigEndian.AppendUint32(b, 0)
		b = binary.BigEndian.AppendUint32(b, 0)
		b = binary.BigEndian.AppendUint32(b, 0x65746500)
	}
	b = binary.BigEndian.AppendUint32(b, 0x68657465)
	b = binary.BigEndian.AppendUint32(b, 0x68647265)
	b = binary.BigEndian.AppendUint32(b, 0x64617462)
	var metadata []byte
	metadata = append(
		metadata,
		ghcFixtureRecord(
			25,
			2,
			binary.BigEndian.AppendUint16(
				binary.BigEndian.AppendUint32(nil, 0),
				2,
			),
		)...)
	metadata = append(
		metadata,
		ghcFixtureRecord(
			25,
			3,
			binary.BigEndian.AppendUint16(
				binary.BigEndian.AppendUint32(nil, 1),
				3,
			),
		)...)
	for _, id := range []uint32{0, 1} {
		metadata = append(
			metadata,
			ghcFixtureRecord(
				27,
				4,
				binary.BigEndian.AppendUint16(
					binary.BigEndian.AppendUint32(nil, id),
					0,
				),
			)...)
	}
	metadata = append(
		metadata,
		ghcFixtureRecord(32, 5, ghcFixturePair(0, pid))...)
	metadata = append(
		metadata,
		ghcFixtureRecord(
			29,
			6,
			append(
				binary.BigEndian.AppendUint32(nil, 0),
				[]byte("GHC-9.6.7 rts_thr")...),
		)...)
	wall := binary.BigEndian.AppendUint32(nil, 1)
	wall = binary.BigEndian.AppendUint64(wall, 1767225600)
	wall = binary.BigEndian.AppendUint32(wall, 123)
	metadata = append(metadata, ghcFixtureRecord(43, 20, wall)...)
	b = append(b, ghcFixtureBlock(65535, metadata, false)...)
	var collections []byte
	collections = append(collections, ghcFixtureRecord(9, 100, nil)...)
	collections = append(collections, ghcFixtureRecord(54, 145, nil)...)
	stats := make([]byte, 58)
	binary.BigEndian.PutUint16(stats[4:], 1)
	collections = append(collections, ghcFixtureRecord(53, 150, stats)...)
	collections = append(collections, ghcFixtureRecord(10, 140, nil)...)
	collections = append(
		collections,
		ghcFixtureRecord(
			51,
			160,
			binary.BigEndian.AppendUint64(
				binary.BigEndian.AppendUint32(nil, 0),
				4096,
			),
		)...)
	collections = append(collections, ghcFixtureRecord(9, 200, nil)...)
	collections = append(collections, ghcFixtureRecord(54, 245, nil)...)
	collections = append(
		collections,
		ghcFixtureRecord(53, 250, make([]byte, 58))...)
	collections = append(collections, ghcFixtureRecord(10, 240, nil)...)
	b = append(b, ghcFixtureBlock(0, collections, false)...)
	heap := make([]byte, 38)
	binary.BigEndian.PutUint16(heap[4:], 2)
	b = append(
		b,
		ghcFixtureBlock(65535, ghcFixtureRecord(52, 22, heap), true)...)
	return b
}

func TestGHCEventLogRetainsBackdatedEndsAndLateGlobalMetadata(t *testing.T) {
	t.Parallel()
	raw := ghcNativeFixture(42)
	log, err := ReadGHCEventLog(bytes.NewReader(raw))
	require.NoError(t, err)
	require.True(t, log.Complete)
	require.EqualValues(t, len(raw), log.Bytes)
	require.Len(t, log.Blocks, 3)
	result, err := ReduceGHCCollections(log, 42)
	require.NoError(t, err)
	require.Equal(t, uint16(2), result.Generations)
	require.Equal(t, "GHC-9.6.7 rts_thr", result.RTSIdentifier)
	require.Equal(t, uint64(1), result.MajorCollections)
	require.Equal(t, uint64(1), result.MinorCollections)
	require.Len(t, result.Collections, 2)
	major, minor := result.Collections[0], result.Collections[1]
	require.Equal(t, uint64(40), major.DurationNS)
	require.True(t, major.Major)
	require.NotNil(t, major.LiveBytes)
	require.Equal(t, uint64(4096), *major.LiveBytes)
	require.Greater(t, major.Statistics.TimestampNS, major.End.TimestampNS)
	require.Equal(t, uint64(40), minor.DurationNS)
	require.False(t, minor.Major)
	require.Nil(t, minor.LiveBytes)
	require.Nil(t, minor.LiveEvent)
	require.Len(t, result.WallAnchors, 1)
	require.Equal(t, uint64(20), result.WallAnchors[0].ReadSkewUpperNS)
}

func TestGHCEventLogRejectsBrokenFramingAndIncompleteTail(t *testing.T) {
	t.Parallel()
	raw := ghcNativeFixture(42)
	log, err := ReadGHCEventLog(bytes.NewReader(raw))
	require.NoError(t, err)
	for _, edit := range []func([]byte) []byte{
		func(b []byte) []byte { return b[:len(b)-1] },
		func(b []byte) []byte { return b[:len(b)-2] },
		func(b []byte) []byte { return append(b, 0) },
		func(b []byte) []byte { b[0] = 0; return b },
		func(b []byte) []byte { binary.BigEndian.PutUint16(b[log.Blocks[0].Offset+24:], 999); return b },
		func(b []byte) []byte {
			offset := log.Blocks[0].Offset + 10
			binary.BigEndian.PutUint32(b[offset:], log.Blocks[0].Bytes-1)
			return b
		},
	} {
		result, err := ReadGHCEventLog(bytes.NewReader(edit(bytes.Clone(raw))))
		require.Error(t, err)
		require.Nil(t, result)
	}
}

func TestGHCCollectionsSeparateParallelWorkersFromProcessCollections(
	t *testing.T,
) {
	t.Parallel()
	fixture := func() *GHCEventLog {
		log, err := ReadGHCEventLog(bytes.NewReader(ghcNativeFixture(42)))
		require.NoError(t, err)
		for _, capset := range []uint32{0, 1} {
			payload := binary.BigEndian.AppendUint16(
				binary.BigEndian.AppendUint32(nil, capset),
				1,
			)
			log.Events = append(
				log.Events,
				GHCEvent{Type: 27, Payload: payload},
			)
		}
		log.Events = append(log.Events,
			GHCEvent{Type: 9, Capability: 1, TimestampNS: 90},
			GHCEvent{Type: 10, Capability: 1, TimestampNS: 170})
		for i := range log.Events {
			log.Events[i].Sequence = uint64(i + 1)
		}
		return log
	}
	log := fixture()
	result, err := ReduceGHCCollections(log, 42)
	require.NoError(t, err)
	require.EqualValues(t, 1, result.MajorCollections)
	require.EqualValues(t, 1, result.MinorCollections)
	require.Len(t, result.Collections, 2)
	require.Len(t, result.Workers, 1)
	require.Equal(t, []uint64{0}, result.Workers[0].OverlappingCollections)
	require.EqualValues(t, 90, result.Workers[0].Start.TimestampNS)
	require.EqualValues(t, 170, result.Workers[0].End.TimestampNS)
	for _, kind := range []uint16{9, 10, 53, 54} {
		log = fixture()
		for i, event := range log.Events {
			if event.Type == kind {
				log.Events = append(log.Events[:i], log.Events[i+1:]...)
				break
			}
		}
		result, err = ReduceGHCCollections(log, 42)
		require.Error(t, err, "missing leader event %d", kind)
		require.Nil(t, result)
	}
	log = fixture()
	log.Events[len(log.Events)-2].TimestampNS = 300
	log.Events[len(log.Events)-1].TimestampNS = 350
	result, err = ReduceGHCCollections(log, 42)
	require.ErrorContains(t, err, "worker participation lacks")
	require.Nil(t, result)
}

func TestGHCCollectionsRejectCrossProcessAndIncorrectMajorMembership(
	t *testing.T,
) {
	t.Parallel()
	for _, edit := range []func(*GHCEventLog){
		func(log *GHCEventLog) { log.Counts[200] = 1 },
		func(log *GHCEventLog) {
			for i := range log.Events {
				if log.Events[i].Type == 32 {
					binary.BigEndian.PutUint32(log.Events[i].Payload[4:], 43)
				}
			}
		},
		func(log *GHCEventLog) {
			for i := range log.Events {
				if log.Events[i].Type == 51 {
					log.Events = append(log.Events[:i], log.Events[i+1:]...)
					return
				}
			}
		},
		func(log *GHCEventLog) {
			for i := range log.Events {
				if log.Events[i].Type == 53 {
					binary.BigEndian.PutUint16(log.Events[i].Payload[4:], 0)
					return
				}
			}
		},
		func(log *GHCEventLog) {
			for i := range log.Events {
				if log.Events[i].Type == 53 {
					binary.BigEndian.PutUint16(log.Events[i].Payload[4:], 2)
					return
				}
			}
		},
		func(log *GHCEventLog) {
			for i := range log.Events {
				if log.Events[i].Type == 53 {
					log.Events[i].Payload = nil
					return
				}
			}
		},
		func(log *GHCEventLog) {
			for i := range log.Events {
				if log.Events[i].Type == 10 {
					log.Events[i].TimestampNS = 90
					return
				}
			}
		},
	} {
		log, err := ReadGHCEventLog(bytes.NewReader(ghcNativeFixture(42)))
		require.NoError(t, err)
		edit(log)
		result, err := ReduceGHCCollections(log, 42)
		require.Error(t, err)
		require.Nil(t, result)
	}
}
