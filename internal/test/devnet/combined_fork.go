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
	"bytes"
	"fmt"
)

// minTxBearingBodySize is the block body size above which a block is taken
// to be carrying transactions. An empty block body is a CBOR array of empty
// arrays, a handful of bytes, while the smallest transaction txpump submits
// is well over 200 bytes. It mirrors the threshold of the accelerated
// timeline scenario, which this package cannot import.
const minTxBearingBodySize = 128

// CombinedForkAssessment summarises the Dijkstra blocks one node observed
// around a scheduled Conway-to-Dijkstra hard fork.
type CombinedForkAssessment struct {
	// FirstDijkstraSlot is the slot of the first Dijkstra header.
	FirstDijkstraSlot uint64
	// DijkstraBlocks counts Dijkstra headers.
	DijkstraBlocks int
	// DijkstraBlocksWithBody counts Dijkstra headers declaring a body larger
	// than minTxBearingBodySize, which are blocks carrying transactions.
	DijkstraBlocksWithBody int
	// ConwayBlocks counts Conway headers.
	ConwayBlocks int
	// Announcements counts Dijkstra headers announcing an endorser block.
	Announcements int
	// Certifications counts Dijkstra headers certifying an endorser block.
	Certifications int
}

// AssessCombinedFork checks one node's observed headers against a hard fork
// scheduled at forkSlot. The era changes only at an epoch boundary, so every
// header before forkSlot must be Conway, every header from forkSlot on must
// be Dijkstra.
func AssessCombinedFork(
	snap ChainSnapshot,
	forkSlot uint64,
) (CombinedForkAssessment, error) {
	var out CombinedForkAssessment
	for _, h := range snap.Headers {
		switch h.Era {
		case "Conway":
			if h.Slot >= forkSlot {
				return out, fmt.Errorf(
					"%s: Conway header at slot %d on or after fork slot %d",
					snap.Node, h.Slot, forkSlot,
				)
			}
			out.ConwayBlocks++
		case "Dijkstra":
			if h.Slot < forkSlot {
				return out, fmt.Errorf(
					"%s: Dijkstra header at slot %d before fork slot %d",
					snap.Node, h.Slot, forkSlot,
				)
			}
			if out.DijkstraBlocks == 0 {
				out.FirstDijkstraSlot = h.Slot
			}
			out.DijkstraBlocks++
			if h.BodySize > minTxBearingBodySize {
				out.DijkstraBlocksWithBody++
			}
			if h.LeiosAnnouncementSize > 0 {
				out.Announcements++
			}
			if h.LeiosCertified {
				out.Certifications++
			}
		default:
			return out, fmt.Errorf(
				"%s: header at slot %d has era %q, want Conway or Dijkstra",
				snap.Node, h.Slot, h.Era,
			)
		}
	}
	return out, nil
}

// AgreedCertifyingHeader returns the highest header on ref that certifies an
// endorser block and that every other snapshot observed with the same hash at
// the same slot. The reference node serves only blocks it validated, so such
// a header is a certifying block the reference accepted and the others
// adopted too.
func AgreedCertifyingHeader(
	ref ChainSnapshot,
	others []ChainSnapshot,
) (ObservedHeader, bool) {
	var best ObservedHeader
	found := false
	for _, h := range ref.Headers {
		if h.Era != "Dijkstra" || !h.LeiosCertified {
			continue
		}
		if found && h.Slot <= best.Slot {
			continue
		}
		agreed := true
		for _, other := range others {
			hash, ok := other.HashAt(h.Slot)
			if !ok || !bytes.Equal(hash, h.Hash) {
				agreed = false
				break
			}
		}
		if agreed {
			best, found = h, true
		}
	}
	return best, found
}
