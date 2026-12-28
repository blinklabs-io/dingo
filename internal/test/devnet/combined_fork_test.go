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

package devnet

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func eraHdr(
	era string,
	slot, block uint64,
	body uint64,
) ObservedHeader {
	h := hdr(slot, block, 1)
	h.Era = era
	h.BodySize = body
	return h
}

func TestAssessCombinedForkCountsPostForkBlocks(t *testing.T) {
	t.Parallel()
	announced := eraHdr("Dijkstra", 320, 3, 0)
	announced.LeiosAnnouncementSize = 10
	certified := eraHdr("Dijkstra", 340, 4, 0)
	certified.LeiosCertified = true
	snap := ChainSnapshot{Node: "dingo-1", Headers: []ObservedHeader{
		eraHdr("Conway", 100, 1, 0),
		eraHdr("Conway", 290, 2, 500),
		announced,
		certified,
		eraHdr("Dijkstra", 360, 5, 900),
	}}

	got, err := AssessCombinedFork(snap, 300)

	require.NoError(t, err)
	require.Equal(t, CombinedForkAssessment{
		FirstDijkstraSlot:      320,
		DijkstraBlocks:         3,
		DijkstraBlocksWithBody: 1,
		ConwayBlocks:           2,
		Announcements:          1,
		Certifications:         1,
	}, got)
}

func TestAssessCombinedForkRejectsEraBoundaryViolations(t *testing.T) {
	t.Parallel()
	for name, headers := range map[string][]ObservedHeader{
		"dijkstra before fork slot": {
			eraHdr("Conway", 100, 1, 0),
			eraHdr("Dijkstra", 299, 2, 0),
		},
		"conway at fork slot": {
			eraHdr("Conway", 300, 1, 0),
		},
		"unknown era": {
			eraHdr("Babbage", 100, 1, 0),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := AssessCombinedFork(
				ChainSnapshot{Node: "dingo-1", Headers: headers}, 300,
			)
			require.Error(t, err)
		})
	}
}

func TestAssessCombinedForkIgnoresEmptyBlockBodies(t *testing.T) {
	t.Parallel()
	// An empty block body still encodes to a few bytes, so a small
	// non-zero BodySize must not count as carrying a transaction.
	snap := ChainSnapshot{Node: "dingo-1", Headers: []ObservedHeader{
		eraHdr("Dijkstra", 320, 1, 1),
		eraHdr("Dijkstra", 340, 2, minTxBearingBodySize),
		eraHdr("Dijkstra", 360, 3, minTxBearingBodySize+1),
	}}

	got, err := AssessCombinedFork(snap, 300)

	require.NoError(t, err)
	require.Equal(t, 3, got.DijkstraBlocks)
	require.Equal(t, 1, got.DijkstraBlocksWithBody)
}

func certHdr(slot, block uint64, hash byte) ObservedHeader {
	h := eraHdr("Dijkstra", slot, block, 0)
	h.Hash = []byte{hash}
	h.LeiosCertified = true
	return h
}

func TestAgreedCertifyingHeaderRequiresEveryNodeToHoldTheSameBlock(t *testing.T) {
	t.Parallel()
	ref := ChainSnapshot{Node: "reference", Headers: []ObservedHeader{
		certHdr(320, 1, 0xa1),
		certHdr(360, 2, 0xa2),
		eraHdr("Dijkstra", 380, 3, 0),
	}}
	dingo := ChainSnapshot{Node: "dingo-1", Headers: []ObservedHeader{
		certHdr(320, 1, 0xa1),
		certHdr(360, 2, 0xb2), // same slot, different block
	}}

	got, ok := AgreedCertifyingHeader(ref, []ChainSnapshot{dingo})

	require.True(t, ok)
	require.Equal(t, uint64(320), got.Slot)
}

func TestAgreedCertifyingHeaderPicksTheHighestAgreedSlot(t *testing.T) {
	t.Parallel()
	ref := ChainSnapshot{Node: "reference", Headers: []ObservedHeader{
		certHdr(320, 1, 0xa1),
		certHdr(360, 2, 0xa2),
	}}
	dingo := ChainSnapshot{Node: "dingo-1", Headers: ref.Headers}

	got, ok := AgreedCertifyingHeader(ref, []ChainSnapshot{dingo})

	require.True(t, ok)
	require.Equal(t, uint64(360), got.Slot)
}

func TestAgreedCertifyingHeaderIgnoresUncertifiedAndAbsentBlocks(t *testing.T) {
	t.Parallel()
	uncertified := eraHdr("Dijkstra", 320, 1, 0)
	uncertified.Hash = []byte{0xa1}
	ref := ChainSnapshot{Node: "reference", Headers: []ObservedHeader{
		uncertified,
		certHdr(360, 2, 0xa2),
	}}
	dingo := ChainSnapshot{Node: "dingo-1", Headers: []ObservedHeader{
		uncertified,
	}}

	_, ok := AgreedCertifyingHeader(ref, []ChainSnapshot{dingo})

	require.False(t, ok)
}
