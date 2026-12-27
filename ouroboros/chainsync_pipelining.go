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

// Block diffusion pipelining: a node-to-node peer is sent the header of a
// block before the ledger has applied its body, so the peer can start fetching
// it. The rules are ouroboros-consensus's tentative header ones: at most one
// tentative header, extending the applied tip, and after one is dropped by the
// chain (a trap header) only a higher block, or another issuer at the same
// height, is announced early. The last is BlockSupportsDiffusionPipelining
// for Shelley blocks, which downstream cardano-node peers enforce.
package ouroboros

import (
	"bytes"
	"context"
	"sync"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/consensus/praos"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/protocol"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// hotIdentity identifies a block producer for the trap header rule. A new
// operational certificate is a new identity.
type hotIdentity struct {
	issuer  lcommon.IssuerVkey
	issueNo uint64
}

type tentativeHeader struct {
	point       ocommon.Point
	blockNumber uint64
	identity    hotIdentity
	// withdrawals is the chain's block-withdrawal generation when the header
	// was announced; a later value means blocks have since left the chain.
	withdrawals uint64
}

// tentativeHeaders is the node-wide pipelining state. It is safe for
// concurrent use.
type tentativeHeaders struct {
	mu      sync.Mutex
	current *tentativeHeader
	// refused is the last block found ineligible for a reason that cannot
	// change before the ledger applies it, so waiters do not decode it again.
	refused []byte
	// trapIssuers are the producers of the trap headers at trapBlockNumber;
	// nil until there has been one.
	trapBlockNumber uint64
	trapIssuers     map[hotIdentity]struct{}
}

func (t *tentativeHeaders) allows(blockNumber uint64, id hotIdentity) bool {
	if t.trapIssuers == nil || blockNumber > t.trapBlockNumber {
		return true
	}
	if blockNumber < t.trapBlockNumber {
		return false
	}
	_, bad := t.trapIssuers[id]
	return !bad
}

func (t *tentativeHeaders) trap(header *tentativeHeader) {
	if t.trapIssuers == nil || header.blockNumber > t.trapBlockNumber {
		t.trapBlockNumber = header.blockNumber
		t.trapIssuers = make(map[hotIdentity]struct{})
	}
	if header.blockNumber == t.trapBlockNumber {
		t.trapIssuers[header.identity] = struct{}{}
	}
}

// settleTentativeLocked reconciles the current tentative header with blocks
// that have left the chain. A header the chain still holds is kept while the
// ledger is behind it, and retired as applied once the ledger reaches it; one
// the chain dropped becomes a trap. A membership read that cannot settle
// changes nothing. o.tentative.mu must be held.
func (o *Ouroboros) settleTentativeLocked(
	ctx context.Context,
	primary *chain.Chain,
) {
	current := o.tentative.current
	if current == nil {
		return
	}
	// Read before the membership check, so a removal in between is seen by
	// the next call.
	withdrawals := primary.BlockWithdrawalGeneration()
	if withdrawals == current.withdrawals {
		return
	}
	held, settled := primary.HoldsPointSettled(ctx, current.point)
	if !settled {
		// A removal overlapped the read, so the point may still be held.
		// Leave the header and its generation for the next call to retry.
		return
	}
	if held {
		if o.ledgerTip().Point.Slot >= current.point.Slot {
			o.tentative.current = nil
		} else {
			current.withdrawals = withdrawals
		}
		return
	}
	o.tentative.current = nil
	o.tentative.trap(current)
}

// settleTentative settles the tentative header when a rollback is served, so a
// header the chain dropped is a trap even if its block is added back before the
// next announcement.
func (o *Ouroboros) settleTentative() {
	o.tentative.mu.Lock()
	defer o.tentative.mu.Unlock()
	o.settleTentativeLocked(context.Background(), o.ledgerState.Chain())
}

// chainsyncServerMayPipeline reports whether next may be sent to this server's
// peer before the ledger applies it, and records it as the tentative header if
// so. Local clients never qualify: they read ledger state at the points they
// are sent.
func (o *Ouroboros) chainsyncServerMayPipeline(
	ctx ochainsync.CallbackContext,
	next *chain.ChainIteratorResult,
) bool {
	if ctx.Server == nil || next == nil || next.Rollback {
		return false
	}
	proto := ctx.Server.ProtocolInstance()
	if proto == nil || proto.Mode() != protocol.ProtocolModeNodeToNode {
		return false
	}
	applied := o.ledgerTip()
	if len(applied.Point.Hash) == 0 ||
		next.Block.Number != applied.BlockNumber+1 ||
		!bytes.Equal(next.Block.PrevHash, applied.Point.Hash) {
		return false
	}
	primary := o.ledgerState.Chain()
	o.tentative.mu.Lock()
	defer o.tentative.mu.Unlock()
	o.settleTentativeLocked(context.Background(), primary)
	if current := o.tentative.current; current != nil &&
		bytes.Equal(current.point.Hash, next.Point.Hash) {
		return true
	}
	if bytes.Equal(o.tentative.refused, next.Point.Hash) {
		return false
	}
	// Read before the membership check, so a removal in between is seen.
	withdrawals := primary.BlockWithdrawalGeneration()
	if !primary.HoldsPoint(context.Background(), next.Point) {
		return false
	}
	id, ok := o.pipelineIdentity(next)
	if !ok || !o.tentative.allows(next.Block.Number, id) {
		o.tentative.refused = next.Point.Hash
		return false
	}
	o.tentative.current = &tentativeHeader{
		point:       next.Point,
		blockNumber: next.Block.Number,
		identity:    id,
		withdrawals: withdrawals,
	}
	return true
}

// pipelineIdentity returns the producer of next, and false for a block whose
// header must not be announced early: a Byron block, a header not yet
// cryptographically verified, or a Leios certifying block, whose header offers
// an endorser block as certified before the certificate has been checked.
func (o *Ouroboros) pipelineIdentity(
	next *chain.ChainIteratorResult,
) (hotIdentity, bool) {
	if o.ledgerState.HeaderVerificationPending(next.Point) {
		return hotIdentity{}, false
	}
	// The body hash was checked when the block was fetched or forged.
	block, err := next.Block.Decode(
		lcommon.VerifyConfig{SkipBodyHashValidation: true},
	)
	if err != nil {
		o.config.Logger.Debug(
			"chainsync server: not pipelining undecodable block",
			"slot", next.Point.Slot,
			"error", err,
		)
		return hotIdentity{}, false
	}
	header := block.Header()
	if certifier, ok := header.(interface{ LeiosCertified() (bool, bool) }); ok {
		if certified, present := certifier.LeiosCertified(); present && certified {
			return hotIdentity{}, false
		}
	}
	issueNo, ok := praos.HeaderIssueNo(header)
	if !ok {
		return hotIdentity{}, false
	}
	return hotIdentity{issuer: header.IssuerVkey(), issueNo: issueNo}, true
}

// isTentativeHeader reports whether point is the tentative header and still on
// the chain, so its block can be fetched before the ledger applies it.
func (o *Ouroboros) isTentativeHeader(point ocommon.Point) bool {
	o.tentative.mu.Lock()
	defer o.tentative.mu.Unlock()
	o.settleTentativeLocked(context.Background(), o.ledgerState.Chain())
	current := o.tentative.current
	return current != nil && current.point.Slot == point.Slot &&
		bytes.Equal(current.point.Hash, point.Hash)
}
