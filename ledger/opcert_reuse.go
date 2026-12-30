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

package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/issuer"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// Operational certificate reuse: a header may omit the cold key and signature
// of its operational certificate when an ancestor on the same chain
// introduced exactly that certificate. Authorization is therefore a property
// of the header's own ancestry, which its previous-block hash fixes, so
// nothing here is per-chain state that a rollback could leave stale: a
// rolled-back chain is simply a different ancestry. After a restart the
// ancestry is read back from the stored blocks.
//
// The rule is: walk back from the header's parent to the nearest block issued
// by the same pool. That block must carry the identical certificate (hot key,
// sequence number, KES period). A block that carried it without cold_auth was
// accepted under this same rule, so by induction the walk ends at an
// introduction whose signature was verified. A certificate is not valid
// before its KES period starts, so the walk gives up at that slot: an
// introduction cannot be older.
//
// The forger decides with the same walk, so a header it omits auth from is
// one every validator accepts.

// opCertAncestor is what the walk keeps of a block: where it sits and the
// certificate its issuer used.
type opCertAncestor struct {
	prev   []byte
	slot   uint64
	issued bool
	pool   lcommon.PoolKeyHash
	hot    []byte
	seq    uint64
	period uint64
}

func opCertAncestorOf(header ledger.BlockHeader) (opCertAncestor, bool) {
	cert, ok := opCertFromHeader(header)
	if !ok || cert == nil {
		return opCertAncestor{}, false
	}
	return opCertAncestor{
		prev:   bytes.Clone(header.PrevHash().Bytes()),
		slot:   header.SlotNumber(),
		issued: true,
		pool:   issuer.PoolKeyHash(header),
		hot:    bytes.Clone(cert.KesVkey),
		seq:    cert.IssueNumber,
		period: cert.KesPeriod,
	}, true
}

// opCertAncestorMemoLimit bounds the memo. It is cleared when full and refills
// from stored blocks.
const opCertAncestorMemoLimit = 1 << 16

// opCertAncestorMemo caches blocks by hash. A hash fixes a block's content,
// so an entry cannot go stale on a rollback.
type opCertAncestorMemo struct {
	mu      sync.Mutex
	entries map[string]opCertAncestor
}

func (m *opCertAncestorMemo) get(hash []byte) (opCertAncestor, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.entries[string(hash)]
	return a, ok
}

func (m *opCertAncestorMemo) put(hash []byte, a opCertAncestor) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.entries == nil || len(m.entries) >= opCertAncestorMemoLimit {
		m.entries = make(map[string]opCertAncestor)
	}
	m.entries[string(hash)] = a
}

// errOpCertLookupBudget reports a walk that stopped at its budget before it
// could decide. Only the forger sets a budget: for it, no answer means
// including the certificate's auth, which is valid whatever the chain holds.
var errOpCertLookupBudget = errors.New(
	"operational certificate lookup budget exhausted",
)

// The forger's walk runs inside the slot, so it is bounded independently of
// the chain's length: a pool with no earlier introduction would otherwise
// read every block back to the certificate's start. A block read and decode
// costs far more than a memo hit, so reads have the tighter bound.
const (
	opCertForgeLoadBudget = 64
	opCertForgeStepBudget = 1 << 13
)

// errOpCertAncestorMissing reports a block the walk needs that no source
// holds, so the verdict is unknown rather than negative.
var errOpCertAncestorMissing = errors.New("block is unavailable")

// opCertAncestry answers whether an ancestor introduced a certificate.
type opCertAncestry struct {
	memo        *opCertAncestorMemo
	slotsPerKES uint64
	// load reads a block that is not memoized. It returns
	// errOpCertAncestorMissing when the block is held nowhere.
	load func(ctx context.Context, hash []byte) (opCertAncestor, error)
	// maxSteps and maxLoads, when non-zero, bound the blocks the walk visits
	// and the blocks it reads; past either it returns errOpCertLookupBudget.
	maxSteps int
	maxLoads int
}

// introduced reports whether the nearest block issued by pool at or before
// prev carries exactly the given certificate.
func (a *opCertAncestry) introduced(
	ctx context.Context,
	prev []byte,
	pool lcommon.PoolKeyHash,
	hot []byte,
	seq, period uint64,
) (bool, error) {
	if a.slotsPerKES == 0 {
		return false, errors.New("slots per KES period unavailable")
	}
	floor := period * a.slotsPerKES
	hash := prev
	steps, loads := 0, 0
	for len(hash) > 0 {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		steps++
		if a.maxSteps > 0 && steps > a.maxSteps {
			return false, errOpCertLookupBudget
		}
		anc, ok := a.memo.get(hash)
		if !ok {
			loads++
			if a.maxLoads > 0 && loads > a.maxLoads {
				return false, errOpCertLookupBudget
			}
			var err error
			anc, err = a.load(ctx, hash)
			if err != nil {
				return false, err
			}
			a.memo.put(hash, anc)
		}
		if anc.slot < floor {
			return false, nil
		}
		if anc.issued && anc.pool == pool {
			return anc.seq == seq && anc.period == period &&
				bytes.Equal(anc.hot, hot), nil
		}
		hash = anc.prev
	}
	return false, nil
}

func (ls *LedgerState) opCertAncestry() *opCertAncestry {
	return &opCertAncestry{
		memo:        &ls.opCertAncestors,
		slotsPerKES: ls.SlotsPerKESPeriod(),
		load: func(ctx context.Context, hash []byte) (opCertAncestor, error) {
			return ls.loadOpCertAncestor(ctx, hash)
		},
	}
}

// loadOpCertAncestor reads a block from the chain, or failing that from the
// queued headers ahead of it.
func (ls *LedgerState) loadOpCertAncestor(
	ctx context.Context,
	hash []byte,
) (opCertAncestor, error) {
	if ls.chain == nil {
		return opCertAncestor{}, errOpCertAncestorMissing
	}
	if _, queued, ok := ls.chain.QueuedHeadersThrough(hash); ok {
		for _, h := range queued {
			anc, has := opCertAncestorOf(h)
			if !has {
				anc = opCertAncestor{
					prev: bytes.Clone(h.PrevHash().Bytes()),
					slot: h.SlotNumber(),
				}
			}
			ls.opCertAncestors.put(h.Hash().Bytes(), anc)
		}
		if anc, ok := ls.opCertAncestors.get(hash); ok {
			return anc, nil
		}
	}
	block, err := ls.chain.BlockByHash(ctx, hash)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return opCertAncestor{}, errOpCertAncestorMissing
		}
		return opCertAncestor{}, err
	}
	decoded, err := block.Decode(
		lcommon.VerifyConfig{SkipBodyHashValidation: true},
	)
	if err != nil {
		return opCertAncestor{}, fmt.Errorf("decode ancestor block: %w", err)
	}
	anc, has := opCertAncestorOf(decoded.Header())
	if !has {
		anc = opCertAncestor{
			prev: bytes.Clone(block.PrevHash),
			slot: block.Slot,
		}
	}
	return anc, nil
}

// OpCertIntroducedOnChain reports whether the chain ending at parentHash
// holds an introduction of the certificate for pool. The block forger asks
// before omitting auth from a header; a false or an error means include it.
// The walk is bounded so the answer arrives within the slot; when the budget
// runs out it returns errOpCertLookupBudget and the forger includes auth.
func (ls *LedgerState) OpCertIntroducedOnChain(
	ctx context.Context,
	parentHash []byte,
	pool lcommon.PoolKeyHash,
	hot []byte,
	seq, period uint64,
) (bool, error) {
	a := ls.opCertAncestry()
	a.maxSteps = opCertForgeStepBudget
	a.maxLoads = opCertForgeLoadBudget
	return a.introduced(ctx, parentHash, pool, hot, seq, period)
}

// opCertReuseLookup is the lookup VerifyBlock calls to authorize a header
// that reuses a certificate. VerifyBlock returns only a boolean, so a lookup
// that could not decide keeps its error for the caller to return in place of
// the validation failure: a block whose ancestry is unavailable is deferred,
// not rejected.
type opCertReuseLookup struct {
	ctx      context.Context
	ancestry *opCertAncestry
	prev     []byte
	err      error
}

func (ls *LedgerState) opCertReuseLookupFor(
	ctx context.Context,
	header ledger.BlockHeader,
) *opCertReuseLookup {
	return &opCertReuseLookup{
		ctx:      ctx,
		ancestry: ls.opCertAncestry(),
		prev:     header.PrevHash().Bytes(),
	}
}

func (l *opCertReuseLookup) lookup(
	pool lcommon.Blake2b224,
	hot []byte,
	seq, period uint64,
) bool {
	ok, err := l.ancestry.introduced(
		l.ctx, l.prev, lcommon.PoolKeyHash(pool), hot, seq, period,
	)
	if err != nil {
		l.err = err
		return false
	}
	return ok
}

// verdictError replaces a validation failure with the lookup's own error when
// the lookup could not decide.
func (l *opCertReuseLookup) verdictError(err error) error {
	if l == nil || l.err == nil {
		return err
	}
	if errors.Is(l.err, errOpCertAncestorMissing) {
		return fmt.Errorf(
			"%w: reused operational certificate ancestry: %w",
			ErrHeaderAncestryUnavailable,
			l.err,
		)
	}
	return fmt.Errorf(
		"%w: reused operational certificate ancestry: %w",
		errHeaderVerificationDeferred,
		l.err,
	)
}

// recordOpCertAncestor remembers a header that passed verification so a walk
// through it needs no block read.
func (ls *LedgerState) recordOpCertAncestor(header ledger.BlockHeader) {
	if anc, ok := opCertAncestorOf(header); ok {
		ls.opCertAncestors.put(header.Hash().Bytes(), anc)
	}
}
