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

package ouroboros

import (
	"fmt"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// dijkstraHeaderWithIdentity preserves the concrete Dijkstra header through
// DijkstraHeader while selecting the block identity used by an older prototype
// chain. Embedding supplies the complete common.BlockHeader implementation.
type dijkstraHeaderWithIdentity struct {
	*gdijkstra.DijkstraBlockHeader
	hash lcommon.Blake2b256
}

func (h *dijkstraHeaderWithIdentity) Hash() lcommon.Blake2b256 {
	return h.hash
}

func (h *dijkstraHeaderWithIdentity) DijkstraHeader() *gdijkstra.DijkstraBlockHeader {
	if h == nil {
		return nil
	}
	return h.DijkstraBlockHeader
}

type dijkstraHeaderProvider interface {
	DijkstraHeader() *gdijkstra.DijkstraBlockHeader
}

func underlyingDijkstraHeader(
	header lcommon.BlockHeader,
) (*gdijkstra.DijkstraBlockHeader, bool) {
	switch h := header.(type) {
	case *gdijkstra.DijkstraBlockHeader:
		return h, h != nil
	case dijkstraHeaderProvider:
		ret := h.DijkstraHeader()
		return ret, ret != nil
	default:
		return nil, false
	}
}

func dijkstraHeaderWithHashEncoding(
	header *gdijkstra.DijkstraBlockHeader,
	encoding lcommon.DijkstraHeaderHashEncoding,
) lcommon.BlockHeader {
	if header == nil || encoding != lcommon.DijkstraHeaderHashFullCbor {
		return header
	}
	return &dijkstraHeaderWithIdentity{
		DijkstraBlockHeader: header,
		hash:                header.LegacyHash(),
	}
}

func (o *Ouroboros) dijkstraHeaderHashEncoding() lcommon.DijkstraHeaderHashEncoding {
	if state, ok := any(o.ledgerState).(lcommon.DijkstraHeaderHashEncodingState); ok &&
		state != nil {
		return state.DijkstraHeaderHashEncoding()
	}
	return lcommon.DijkstraHeaderHashBodyAndSignature
}

// guardedDecode runs decode over raw under safedecode.Guard, so a decoder
// panic on peer-supplied bytes becomes an error wrapping
// safedecode.ErrDecodePanic and leaves by the decode-failure route the caller
// already has. Nothing above the Leios decode sites recovers: each protocol
// worker runs on its own goroutine, and gouroboros' cbor.Value decoder
// recovers exactly one panic class (an unhashable Go map key) and re-panics
// every other one.
//
// decode is a parameter rather than a direct call so the containment can be
// driven by a decoder that genuinely panics instead of by a stubbed-out
// recover, matching how the the txsubmission
// guard. Production always supplies a real constructor, through the two
// wrappers below.
//
// Recovering is sound only because every decoder used here is a pure function
// of raw: it builds a fresh value, takes no lock, performs no I/O and mutates
// nothing the caller shares, so a contained panic cannot leave shared state
// half-updated. Do not widen this to work that mutates shared state.
func guardedDecode[T any](
	raw []byte,
	decode func([]byte) (T, error),
) (T, error) {
	return safedecode.Guard(func() (T, error) {
		return decode(raw)
	})
}

// decodeLeiosEndorserBlock decodes an endorser-block manifest. The manifest is
// peer-supplied on every path that produces one: leios-fetch and leios-notify
// deliver it directly, the in-memory endorser-block cache retains those bytes
// verbatim, and the blob store replays bytes a peer delivered earlier.
//
// The plain guard is used rather than the shared decode cache
// (decodeWithPanicSafeMetrics) for three reasons. LeiosEndorserBlock
// deliberately does not implement ledger.Block, so neither existing cache
// instance can hold it and "reuse" would in fact mean a third decodeCache plus
// its own metrics. storeLeiosEndorserBlock decodes while holding
// leiosAnnouncementsMu, and getOrDecode can park its caller on another
// goroutine's in-flight decode, which would introduce a wait-for-goroutine
// dependency under that lock. And the decoded manifest is consumed immediately
// at every call site, behind the (slot, hash)-keyed endorser-block cache that
// already deduplicates these bytes across connections.
func decodeLeiosEndorserBlock(
	raw []byte,
) (*lcommon.LeiosEndorserBlock, error) {
	return guardedDecode(raw, lcommon.NewLeiosEndorserBlockFromCbor)
}

// decodeLeiosAnnouncementHeader decodes the ranking-block header a LeiosNotify
// peer sends in a block announcement.
//
// The shared header decode cache is deliberately not used. Its key,
// hashDecodeInput(blockType, bytes), identifies the input and not the decoder,
// while the cache is populated by decodeChainsyncHeader -- whose choice of
// decoder depends on o.config.NetworkMagic and the block type, and which
// additionally warms header.Hash(). Leios networking is enabled by
// --run-mode leios or a Dijkstra start era on any network, not only on
// Musashi, so on those networks the identical header bytes would be decoded by
// two different decoders under one key and either path could be served the
// other's value.
func decodeLeiosAnnouncementHeader(
	raw []byte,
) (*gdijkstra.DijkstraBlockHeader, error) {
	return guardedDecode(raw, func(data []byte) (*gdijkstra.DijkstraBlockHeader, error) {
		header, err := decodeLeiosAnnouncementHeaderBody(data)
		if err != nil {
			return nil, err
		}
		// An announcement is carried in the Leios header fields, so a
		// ten-field header announces nothing on any network.
		if err := requireLeiosHeaderExtension(header); err != nil {
			return nil, err
		}
		return header, nil
	})
}

func decodeLeiosAnnouncementHeaderBody(
	data []byte,
) (*gdijkstra.DijkstraBlockHeader, error) {
	var parts []cbor.RawMessage
	bytesRead, err := cbor.Decode(data, &parts)
	if err == nil && bytesRead == len(data) && len(parts) == 2 {
		var era uint8
		if _, err := cbor.Decode(parts[0], &era); err == nil {
			if era != gledger.EraIdDijkstra {
				return nil, fmt.Errorf(
					"unexpected era in Leios announcement header: %d",
					era,
				)
			}
			return gdijkstra.NewDijkstraBlockHeaderFromCbor(parts[1])
		}
	}
	return gdijkstra.NewDijkstraBlockHeaderFromCbor(data)
}
