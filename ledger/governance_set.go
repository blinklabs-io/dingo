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
	"cmp"
	"context"
	"encoding/binary"
	"slices"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/nodesettings"
)

// ProposalChange is a governance proposal row as the change at Slot leaves
// it. The row is keyed by its transaction hash and action index and carries
// the metadata store's row ID in Proposal.ID, which every put of it repeats.
type ProposalChange struct {
	Slot     uint64
	Proposal models.GovernanceProposal
}

// VoteChange is a vote row as the change at Slot leaves it, on the proposal
// named by TxHash and ActionIndex. Vote.ID and Vote.ProposalID are the
// metadata store's row IDs; the set does not keep the cast's position.
type VoteChange struct {
	Slot        uint64
	TxHash      []byte
	ActionIndex uint32
	Vote        models.GovernanceVote
}

// GovernanceReader serves governance proposals and votes from a live UTxO
// set that computes them. A read with at set returns the rows as a rollback
// to *at would leave them. Rows are returned soft-deleted ones included.
type GovernanceReader interface {
	GovernanceLoaded() (bool, error)
	ProposalAt(txHash []byte, actionIndex uint32, at *uint64) (*models.GovernanceProposal, error)
	ProposalsAt(at *uint64) ([]models.GovernanceProposal, error)
	VotesAt(txHash []byte, actionIndex uint32, at *uint64) ([]models.GovernanceVote, error)
	// NextGovernanceIDs returns the next proposal and vote row IDs. They
	// exceed every ID the reader has held a row under and never fall back,
	// whatever a rollback removes.
	NextGovernanceIDs() (proposal, vote uint64, err error)
}

func (ls *LedgerState) governanceReader(txn ledgerdb.Txn) GovernanceReader {
	if ls.accountReader(txn) == nil || ls.utxoSetFailed.Load() {
		return nil
	}
	r, ok := ls.readSet(txn).(GovernanceReader)
	if !ok {
		return nil
	}
	return r
}

func govKey(txHash []byte, actionIndex uint32) string {
	return string(binary.BigEndian.AppendUint32(bytes.Clone(txHash), actionIndex))
}

func voterKey(v models.GovernanceVote) string {
	return string(append([]byte{v.VoterType, v.VoterCredentialTag}, v.VoterCredential...))
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// cleanProposal deep-copies p.
func cleanProposal(p models.GovernanceProposal) models.GovernanceProposal {
	p.TxHash = bytes.Clone(p.TxHash)
	p.ParentTxHash = bytes.Clone(p.ParentTxHash)
	p.ParentActionIdx = clonePtr(p.ParentActionIdx)
	p.EnactedEpoch = clonePtr(p.EnactedEpoch)
	p.EnactedSlot = clonePtr(p.EnactedSlot)
	p.RatifiedEpoch = clonePtr(p.RatifiedEpoch)
	p.RatifiedSlot = clonePtr(p.RatifiedSlot)
	p.PolicyHash = bytes.Clone(p.PolicyHash)
	p.AnchorHash = bytes.Clone(p.AnchorHash)
	p.ReturnAddress = bytes.Clone(p.ReturnAddress)
	p.GovActionCbor = bytes.Clone(p.GovActionCbor)
	p.ExpiredEpoch = clonePtr(p.ExpiredEpoch)
	p.ExpiredSlot = clonePtr(p.ExpiredSlot)
	p.DroppedEpoch = clonePtr(p.DroppedEpoch)
	p.DroppedSlot = clonePtr(p.DroppedSlot)
	p.TxIndex = clonePtr(p.TxIndex)
	p.DeletedSlot = clonePtr(p.DeletedSlot)
	return p
}

// cleanVote deep-copies v without the cast's position, which the set does
// not keep and the metadata store does not read back.
func cleanVote(v models.GovernanceVote) models.GovernanceVote {
	v.CastTxHash, v.CastCertIndex = nil, 0
	v.VoterCredential = bytes.Clone(v.VoterCredential)
	v.AnchorHash = bytes.Clone(v.AnchorHash)
	v.VoteUpdatedSlot = clonePtr(v.VoteUpdatedSlot)
	v.DeletedSlot = clonePtr(v.DeletedSlot)
	return v
}

func samePtrT[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// sameProposal compares every field but the action CBOR. A
// rollback across an era translation restores the set's pre-translation
// bytes where the metadata store keeps the translated ones, so reads do not
// compare them.
func sameProposal(a, b *models.GovernanceProposal) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.ID == b.ID && bytes.Equal(a.TxHash, b.TxHash) &&
		a.ActionIndex == b.ActionIndex && a.ActionType == b.ActionType &&
		a.ProposedEpoch == b.ProposedEpoch && a.ExpiresEpoch == b.ExpiresEpoch &&
		bytes.Equal(a.ParentTxHash, b.ParentTxHash) &&
		samePtrT(a.ParentActionIdx, b.ParentActionIdx) &&
		samePtrT(a.EnactedEpoch, b.EnactedEpoch) &&
		samePtrT(a.EnactedSlot, b.EnactedSlot) &&
		samePtrT(a.RatifiedEpoch, b.RatifiedEpoch) &&
		samePtrT(a.RatifiedSlot, b.RatifiedSlot) &&
		bytes.Equal(a.PolicyHash, b.PolicyHash) &&
		a.AnchorURL == b.AnchorURL && bytes.Equal(a.AnchorHash, b.AnchorHash) &&
		a.Deposit == b.Deposit && bytes.Equal(a.ReturnAddress, b.ReturnAddress) &&
		samePtrT(a.ExpiredEpoch, b.ExpiredEpoch) &&
		samePtrT(a.ExpiredSlot, b.ExpiredSlot) &&
		samePtrT(a.DroppedEpoch, b.DroppedEpoch) &&
		samePtrT(a.DroppedSlot, b.DroppedSlot) &&
		samePtrT(a.TxIndex, b.TxIndex) &&
		a.AddedSlot == b.AddedSlot && samePtrT(a.DeletedSlot, b.DeletedSlot)
}

func sameVote(a, b *models.GovernanceVote) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.ID == b.ID && a.ProposalID == b.ProposalID &&
		a.VoterType == b.VoterType &&
		a.VoterCredentialTag == b.VoterCredentialTag &&
		bytes.Equal(a.VoterCredential, b.VoterCredential) &&
		a.Vote == b.Vote && a.AnchorURL == b.AnchorURL &&
		bytes.Equal(a.AnchorHash, b.AnchorHash) &&
		a.AddedSlot == b.AddedSlot &&
		samePtrT(a.VoteUpdatedSlot, b.VoteUpdatedSlot) &&
		samePtrT(a.DeletedSlot, b.DeletedSlot)
}

// govStaged returns the proposal and vote puts the batches txn sees, in
// order, without the ones a later staged rollback drops, and the lowest
// staged rollback target.
func (ls *LedgerState) govStaged(
	txn ledgerdb.Txn,
) (*uint64, []ProposalChange, []VoteChange) {
	var ceiling *uint64
	var props []ProposalChange
	var votes []VoteChange
	for _, o := range ls.stagedOps(txn) {
		if o.rollbackTo != nil {
			to := *o.rollbackTo
			if ceiling == nil || to < *ceiling {
				ceiling = &to
			}
			props = slices.DeleteFunc(props, func(c ProposalChange) bool {
				return c.Slot > to
			})
			votes = slices.DeleteFunc(votes, func(c VoteChange) bool {
				return c.Slot > to
			})
		}
		props = append(props, o.proposals...)
		votes = append(votes, o.votes...)
	}
	return ceiling, props, votes
}

// proposalView returns the proposal row as txn sees the set, soft-deleted
// or not, or nil.
func (ls *LedgerState) proposalView(
	r GovernanceReader,
	txn ledgerdb.Txn,
	txHash []byte,
	actionIndex uint32,
) (*models.GovernanceProposal, error) {
	ceiling, props, _ := ls.govStaged(txn)
	p, err := r.ProposalAt(txHash, actionIndex, ceiling)
	if err != nil {
		return nil, err
	}
	for _, c := range props {
		if c.Proposal.ActionIndex == actionIndex &&
			bytes.Equal(c.Proposal.TxHash, txHash) {
			row := c.Proposal
			p = &row
		}
	}
	return p, nil
}

// proposalsView returns every proposal row as txn sees the set.
func (ls *LedgerState) proposalsView(
	r GovernanceReader,
	txn ledgerdb.Txn,
) ([]models.GovernanceProposal, error) {
	ceiling, props, _ := ls.govStaged(txn)
	rows, err := r.ProposalsAt(ceiling)
	if err != nil {
		return nil, err
	}
	byKey := make(map[string]models.GovernanceProposal, len(rows))
	for _, p := range rows {
		byKey[govKey(p.TxHash, p.ActionIndex)] = p
	}
	for _, c := range props {
		byKey[govKey(c.Proposal.TxHash, c.Proposal.ActionIndex)] = c.Proposal
	}
	out := make([]models.GovernanceProposal, 0, len(byKey))
	for _, p := range byKey {
		out = append(out, p)
	}
	return out, nil
}

// votesView returns the vote rows on a proposal as txn sees the set,
// soft-deleted ones included.
func (ls *LedgerState) votesView(
	r GovernanceReader,
	txn ledgerdb.Txn,
	txHash []byte,
	actionIndex uint32,
) ([]models.GovernanceVote, error) {
	ceiling, _, staged := ls.govStaged(txn)
	return mergeVotes(r, ceiling, staged, txHash, actionIndex)
}

// votesViewByProposal returns votesView for each of proposals, keyed by
// govKey. It folds the staged batches once, however many proposals it reads.
func (ls *LedgerState) votesViewByProposal(
	r GovernanceReader,
	txn ledgerdb.Txn,
	proposals []*models.GovernanceProposal,
) (map[string][]models.GovernanceVote, error) {
	ceiling, _, staged := ls.govStaged(txn)
	byProposal := make(map[string][]VoteChange)
	for _, c := range staged {
		key := govKey(c.TxHash, c.ActionIndex)
		byProposal[key] = append(byProposal[key], c)
	}
	out := make(map[string][]models.GovernanceVote, len(proposals))
	for _, p := range proposals {
		if p == nil {
			continue
		}
		key := govKey(p.TxHash, p.ActionIndex)
		rows, err := mergeVotes(
			r, ceiling, byProposal[key], p.TxHash, p.ActionIndex,
		)
		if err != nil {
			return nil, err
		}
		out[key] = rows
	}
	return out, nil
}

// mergeVotes reads a proposal's vote rows from r and lays the staged votes
// on it, in order. Staged votes on other proposals are ignored.
func mergeVotes(
	r GovernanceReader,
	ceiling *uint64,
	staged []VoteChange,
	txHash []byte,
	actionIndex uint32,
) ([]models.GovernanceVote, error) {
	rows, err := r.VotesAt(txHash, actionIndex, ceiling)
	if err != nil {
		return nil, err
	}
	byVoter := make(map[string]models.GovernanceVote, len(rows))
	for _, v := range rows {
		byVoter[voterKey(v)] = v
	}
	for _, c := range staged {
		if c.ActionIndex == actionIndex && bytes.Equal(c.TxHash, txHash) {
			byVoter[voterKey(c.Vote)] = c.Vote
		}
	}
	out := make([]models.GovernanceVote, 0, len(byVoter))
	for _, v := range byVoter {
		out = append(out, v)
	}
	return out, nil
}

func cmpSubmission(a, b models.GovernanceProposal) int {
	ai, bi := 0, 0
	var at, bt uint32
	if a.TxIndex != nil {
		ai, at = 1, *a.TxIndex
	}
	if b.TxIndex != nil {
		bi, bt = 1, *b.TxIndex
	}
	return cmp.Or(
		cmp.Compare(ai, bi), cmp.Compare(at, bt),
		bytes.Compare(a.TxHash, b.TxHash),
		cmp.Compare(a.ActionIndex, b.ActionIndex),
	)
}

func cmpProposals(a, b models.GovernanceProposal) int {
	return cmp.Or(
		cmp.Compare(a.ProposedEpoch, b.ProposedEpoch),
		cmp.Compare(a.AddedSlot, b.AddedSlot),
		cmpSubmission(a, b),
	)
}

// cmpRatified orders as the metadata store orders ratified proposals; both
// ratification fields are set on the rows it compares.
func cmpRatified(a, b models.GovernanceProposal) int {
	return cmp.Or(
		cmp.Compare(deref(a.RatifiedEpoch), deref(b.RatifiedEpoch)),
		cmp.Compare(deref(a.RatifiedSlot), deref(b.RatifiedSlot)),
		cmpProposals(a, b),
	)
}

func deref(p *uint64) uint64 {
	if p == nil {
		return 0
	}
	return *p
}

// selectProposals returns the proposals keep accepts, in the order cmp
// gives.
func selectProposals(
	all []models.GovernanceProposal,
	keep func(models.GovernanceProposal) bool,
	order func(a, b models.GovernanceProposal) int,
) []models.GovernanceProposal {
	out := make([]models.GovernanceProposal, 0)
	for _, p := range all {
		if keep(p) {
			out = append(out, p)
		}
	}
	slices.SortFunc(out, order)
	return out
}

func slotAfter(p *uint64, slot uint64) bool { return p == nil || *p > slot }

// lastEnactedProposal selects the most recently enacted proposal of the
// given types that no enacted child of those types, enacted in the same
// transition, replaced. Ties are broken by row ID, as the metadata store
// breaks them.
func lastEnactedProposal(
	all []models.GovernanceProposal,
	types []uint8,
) *models.GovernanceProposal {
	inTypes := func(t uint8) bool { return slices.Contains(types, t) }
	var best *models.GovernanceProposal
	for i := range all {
		p := all[i]
		if !inTypes(p.ActionType) || p.EnactedEpoch == nil || p.DeletedSlot != nil {
			continue
		}
		replaced := slices.ContainsFunc(all, func(c models.GovernanceProposal) bool {
			return c.ParentTxHash != nil && bytes.Equal(c.ParentTxHash, p.TxHash) &&
				c.ParentActionIdx != nil && *c.ParentActionIdx == p.ActionIndex &&
				inTypes(c.ActionType) && c.DeletedSlot == nil &&
				samePtrT(c.EnactedEpoch, p.EnactedEpoch) &&
				samePtrT(c.EnactedSlot, p.EnactedSlot)
		})
		if replaced {
			continue
		}
		if best == nil || cmp.Or(
			cmp.Compare(deref(p.EnactedEpoch), deref(best.EnactedEpoch)),
			cmp.Compare(deref(p.EnactedSlot), deref(best.EnactedSlot)),
			cmp.Compare(p.ID, best.ID),
		) > 0 {
			best = &all[i]
		}
	}
	return best
}

// mergeProposal is the row SetGovernanceProposal leaves: an existing row
// takes the new base fields, a non-empty action CBOR, a position when
// given, and a lifecycle field only when the write sets it, as the upsert's
// COALESCE does; its added slot is kept.
func mergeProposal(
	prev *models.GovernanceProposal,
	in models.GovernanceProposal,
) models.GovernanceProposal {
	in = cleanProposal(in)
	if prev == nil {
		return in
	}
	next := cleanProposal(*prev)
	next.ActionType, next.ProposedEpoch, next.ExpiresEpoch =
		in.ActionType, in.ProposedEpoch, in.ExpiresEpoch
	next.ParentTxHash, next.ParentActionIdx = in.ParentTxHash, in.ParentActionIdx
	next.PolicyHash, next.AnchorURL, next.AnchorHash =
		in.PolicyHash, in.AnchorURL, in.AnchorHash
	next.Deposit, next.ReturnAddress = in.Deposit, in.ReturnAddress
	if len(in.GovActionCbor) > 0 {
		next.GovActionCbor = in.GovActionCbor
	}
	coalesce := func(dst **uint64, src *uint64) {
		if src != nil {
			*dst = src
		}
	}
	coalesce(&next.EnactedEpoch, in.EnactedEpoch)
	coalesce(&next.EnactedSlot, in.EnactedSlot)
	coalesce(&next.RatifiedEpoch, in.RatifiedEpoch)
	coalesce(&next.RatifiedSlot, in.RatifiedSlot)
	coalesce(&next.ExpiredEpoch, in.ExpiredEpoch)
	coalesce(&next.ExpiredSlot, in.ExpiredSlot)
	coalesce(&next.DroppedEpoch, in.DroppedEpoch)
	coalesce(&next.DroppedSlot, in.DroppedSlot)
	coalesce(&next.DeletedSlot, in.DeletedSlot)
	if in.TxIndex != nil {
		next.TxIndex = in.TxIndex
	}
	return next
}

// lifecycle is one set-never-clear group of a proposal's fields and the slot
// a rollback to before it undoes.
type lifecycle struct {
	slot  func(models.GovernanceProposal) *uint64
	apply func(dst *models.GovernanceProposal, src models.GovernanceProposal)
	clear func(dst *models.GovernanceProposal)
}

var proposalLifecycles = []lifecycle{
	{
		slot: func(p models.GovernanceProposal) *uint64 { return p.RatifiedSlot },
		apply: func(d *models.GovernanceProposal, s models.GovernanceProposal) {
			d.RatifiedEpoch, d.RatifiedSlot = s.RatifiedEpoch, s.RatifiedSlot
		},
		clear: func(d *models.GovernanceProposal) { d.RatifiedEpoch, d.RatifiedSlot = nil, nil },
	},
	{
		slot: func(p models.GovernanceProposal) *uint64 { return p.EnactedSlot },
		apply: func(d *models.GovernanceProposal, s models.GovernanceProposal) {
			d.EnactedEpoch, d.EnactedSlot = s.EnactedEpoch, s.EnactedSlot
		},
		clear: func(d *models.GovernanceProposal) { d.EnactedEpoch, d.EnactedSlot = nil, nil },
	},
	{
		slot: func(p models.GovernanceProposal) *uint64 { return p.ExpiredSlot },
		apply: func(d *models.GovernanceProposal, s models.GovernanceProposal) {
			d.ExpiredEpoch, d.ExpiredSlot = s.ExpiredEpoch, s.ExpiredSlot
		},
		clear: func(d *models.GovernanceProposal) { d.ExpiredEpoch, d.ExpiredSlot = nil, nil },
	},
	{
		slot: func(p models.GovernanceProposal) *uint64 { return p.DroppedSlot },
		apply: func(d *models.GovernanceProposal, s models.GovernanceProposal) {
			d.DroppedEpoch, d.DroppedSlot = s.DroppedEpoch, s.DroppedSlot
		},
		clear: func(d *models.GovernanceProposal) { d.DroppedEpoch, d.DroppedSlot = nil, nil },
	},
	{
		slot:  func(p models.GovernanceProposal) *uint64 { return p.DeletedSlot },
		apply: func(d *models.GovernanceProposal, s models.GovernanceProposal) { d.DeletedSlot = s.DeletedSlot },
		clear: func(d *models.GovernanceProposal) { d.DeletedSlot = nil },
	},
}

// proposalPuts returns the puts that take prev (nil for a new row) to next.
// Each lifecycle group the write sets is put at its own slot, so a rollback
// between two of them leaves the earlier ones, as the metadata store's
// per-slot rollback does; a new row is first put at its added slot without
// its lifecycle.
func proposalPuts(prev *models.GovernanceProposal, next models.GovernanceProposal) []ProposalChange {
	if prev != nil && sameProposal(prev, &next) &&
		bytes.Equal(prev.GovActionCbor, next.GovActionCbor) {
		return nil
	}
	var base models.GovernanceProposal
	out := make([]ProposalChange, 0, 2)
	if prev == nil {
		base = cleanProposal(next)
		for _, l := range proposalLifecycles {
			l.clear(&base)
		}
		out = append(out, ProposalChange{Slot: next.AddedSlot, Proposal: cleanProposal(base)})
	} else {
		base = cleanProposal(*prev)
	}
	slotOf := func(l lifecycle, p models.GovernanceProposal) uint64 {
		if s := l.slot(p); s != nil {
			return *s
		}
		return next.AddedSlot
	}
	var slots []uint64
	for _, l := range proposalLifecycles {
		changed := l.slot(next) != nil && !samePtrT(l.slot(next), l.slot(base))
		if changed && !slices.Contains(slots, slotOf(l, next)) {
			slots = append(slots, slotOf(l, next))
		}
	}
	slices.Sort(slots)
	for i, s := range slots {
		row := cleanProposal(base)
		for _, l := range proposalLifecycles {
			if l.slot(next) != nil && slotOf(l, next) <= s {
				l.apply(&row, next)
			}
		}
		if i == len(slots)-1 {
			row = cleanProposal(next)
		}
		out = append(out, ProposalChange{Slot: s, Proposal: row})
	}
	if len(slots) == 0 {
		// Nothing but base fields or the action CBOR differs: a new row's
		// first put already is the whole row, an existing row gets one put.
		if len(out) > 0 {
			out = out[:0]
		}
		out = append(out, ProposalChange{Slot: next.AddedSlot, Proposal: cleanProposal(next)})
	}
	return out
}

func (ls *LedgerState) stageGovernance(txn ledgerdb.Txn, lc LedgerChanges) {
	ls.stageLedgerChanges(txn, lc) //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
}

func (s stagingLedgerDB) SetGovernanceProposal(
	ctx context.Context,
	proposal *models.GovernanceProposal,
	txn ledgerdb.Txn,
) error {
	return s.stageProposal(proposal, txn) //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
}

func (s stagingLedgerDB) ClearGovernanceProposalRatification(
	ctx context.Context,
	txHash []byte,
	actionIndex uint32,
	transitionSlot uint64,
	txn ledgerdb.Txn,
) error {
	return s.stageRatificationClear( //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
		txHash, actionIndex, transitionSlot, txn,
	)
}

// proposalKeyByID finds the transaction hash and action index of the
// proposal with row ID id as txn sees the set, whatever its lifecycle state.
func (ls *LedgerState) proposalKeyByID(
	r GovernanceReader,
	txn ledgerdb.Txn,
	id uint,
) ([]byte, uint32, bool, error) {
	all, err := ls.proposalsView(r, txn)
	if err != nil {
		return nil, 0, false, err
	}
	for _, p := range all {
		if p.ID == id {
			return p.TxHash, p.ActionIndex, true, nil
		}
	}
	return nil, 0, false, nil
}

func (s stagingLedgerDB) SetGovernanceVote(
	ctx context.Context,
	vote *models.GovernanceVote,
	txn ledgerdb.Txn,
) error {
	return s.stageVote(vote, txn) //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
}

func (s stagingLedgerDB) DeleteGovernanceVotesForDrep(
	ctx context.Context,
	credentialTag uint8,
	credential []byte,
	epoch uint64,
	deletedSlot uint64,
	txn ledgerdb.Txn,
) (int, error) {
	r := s.ls.governanceReader(txn)
	if r == nil {
		return 0, s.ls.setFamilyUnserved(nodesettings.FamilyGovernance)
	}
	loaded, err := r.GovernanceLoaded()
	if err != nil {
		return 0, err
	}
	if !loaded {
		return 0, s.ls.setFamilyUnserved(nodesettings.FamilyGovernance)
	}
	changes, err := s.ls.drepVoteDeletions(
		r, txn, credentialTag, credential, epoch, deletedSlot,
	)
	if err != nil {
		return 0, err
	}
	if len(changes) > 0 {
		s.ls.stageGovernance(txn, LedgerChanges{Votes: changes}) //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
	}
	return len(changes), nil
}

func (s stagingLedgerDB) DeleteGovernanceVotesForPools(
	ctx context.Context,
	poolKeyHashes [][]byte,
	epoch uint64,
	deletedSlot uint64,
	txn ledgerdb.Txn,
) (int, error) {
	r := s.ls.governanceReader(txn)
	if r == nil {
		return 0, s.ls.setFamilyUnserved(nodesettings.FamilyGovernance)
	}
	loaded, err := r.GovernanceLoaded()
	if err != nil {
		return 0, err
	}
	if !loaded {
		return 0, s.ls.setFamilyUnserved(nodesettings.FamilyGovernance)
	}
	changes, err := s.ls.poolVoteDeletions(
		r, txn, poolKeyHashes, epoch, deletedSlot,
	)
	if err != nil {
		return 0, err
	}
	if len(changes) > 0 {
		s.ls.stageGovernance(txn, LedgerChanges{Votes: changes}) //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
	}
	return len(changes), nil
}

// poolVoteDeletions returns the soft deletions of the live votes of the given
// pools on the proposals still open at epoch, as the metadata store's update
// selects them.
func (ls *LedgerState) poolVoteDeletions(
	r GovernanceReader,
	txn ledgerdb.Txn,
	poolKeyHashes [][]byte,
	epoch uint64,
	deletedSlot uint64,
) ([]VoteChange, error) {
	proposals, err := ls.proposalsView(r, txn)
	var changes []VoteChange
	for i := 0; err == nil && i < len(proposals); i++ {
		p := proposals[i]
		if p.ExpiresEpoch < epoch || p.EnactedEpoch != nil ||
			p.ExpiredEpoch != nil || p.DeletedSlot != nil {
			continue
		}
		var votes []models.GovernanceVote
		votes, err = ls.votesView(r, txn, p.TxHash, p.ActionIndex)
		for _, v := range votes {
			if v.VoterType != models.VoterTypeSPO || v.DeletedSlot != nil ||
				!containsBytes(poolKeyHashes, v.VoterCredential) {
				continue
			}
			v.DeletedSlot = &deletedSlot
			changes = append(changes, VoteChange{
				Slot: deletedSlot, TxHash: bytes.Clone(p.TxHash),
				ActionIndex: p.ActionIndex, Vote: cleanVote(v),
			})
		}
	}
	return changes, err
}

func containsBytes(set [][]byte, b []byte) bool {
	for _, s := range set {
		if bytes.Equal(s, b) {
			return true
		}
	}
	return false
}

// drepVoteDeletions returns the soft deletions of a DRep's live votes on the
// proposals still open at epoch, as the metadata store's update selects them.
func (ls *LedgerState) drepVoteDeletions(
	r GovernanceReader,
	txn ledgerdb.Txn,
	credentialTag uint8,
	credential []byte,
	epoch uint64,
	deletedSlot uint64,
) ([]VoteChange, error) {
	proposals, err := ls.proposalsView(r, txn)
	var changes []VoteChange
	for i := 0; err == nil && i < len(proposals); i++ {
		p := proposals[i]
		if p.ExpiresEpoch < epoch || p.EnactedEpoch != nil ||
			p.ExpiredEpoch != nil || p.DeletedSlot != nil {
			continue
		}
		var votes []models.GovernanceVote
		votes, err = ls.votesView(r, txn, p.TxHash, p.ActionIndex)
		for _, v := range votes {
			if v.VoterType != models.VoterTypeDRep ||
				v.VoterCredentialTag != credentialTag ||
				!bytes.Equal(v.VoterCredential, credential) || v.DeletedSlot != nil {
				continue
			}
			v.DeletedSlot = &deletedSlot
			changes = append(changes, VoteChange{
				Slot: deletedSlot, TxHash: bytes.Clone(p.TxHash),
				ActionIndex: p.ActionIndex, Vote: cleanVote(v),
			})
		}
	}
	return changes, err
}

// proposalList selects proposals from the set using the read's predicate and
// order.
func (s stagingLedgerDB) proposalList(
	txn ledgerdb.Txn,
	keep func(models.GovernanceProposal) bool,
	order func(a, b models.GovernanceProposal) int,
) ([]*models.GovernanceProposal, error) {
	r, err := s.ls.governanceServing(txn)
	if err != nil {
		return nil, err
	}
	if r != nil {
		all, err := s.ls.proposalsView(r, txn)
		if err != nil {
			return nil, err
		}
		rows := selectProposals(all, keep, order)
		out := make([]*models.GovernanceProposal, len(rows))
		for i := range rows {
			c := cleanProposal(rows[i])
			out[i] = &c
		}
		return out, nil
	}
	return nil, s.ls.setFamilyUnserved(nodesettings.FamilyGovernance)
}

// GetGovernanceProposal is answered from the set.
func (s stagingLedgerDB) GetGovernanceProposal(
	ctx context.Context,
	txHash []byte,
	actionIndex uint32,
	txn ledgerdb.Txn,
) (*models.GovernanceProposal, error) {
	r, err := s.ls.governanceServing(txn)
	if err != nil {
		return nil, err
	}
	if r != nil {
		p, err := s.ls.proposalView(r, txn, txHash, actionIndex)
		if err != nil {
			return nil, err
		}
		if p == nil || p.DeletedSlot != nil {
			return nil, models.ErrGovernanceProposalNotFound
		}
		c := cleanProposal(*p)
		return &c, nil
	}
	return nil, s.ls.setFamilyUnserved(nodesettings.FamilyGovernance)
}

func (s stagingLedgerDB) GetActiveGovernanceProposals(
	ctx context.Context,
	epoch uint64,
	txn ledgerdb.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.proposalList(txn,
		func(p models.GovernanceProposal) bool {
			return p.ExpiresEpoch >= epoch && p.EnactedEpoch == nil &&
				p.ExpiredEpoch == nil && p.DeletedSlot == nil
		}, cmpProposals)
}

func (s stagingLedgerDB) GetGovernanceProposalSet(
	ctx context.Context,
	txn ledgerdb.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.proposalList(txn,
		func(p models.GovernanceProposal) bool {
			return p.EnactedEpoch == nil && p.DroppedEpoch == nil && p.DeletedSlot == nil
		}, cmpProposals)
}

func (s stagingLedgerDB) GetGovernanceProposalSetAtSlot(
	ctx context.Context,
	slot uint64,
	txn ledgerdb.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.proposalList(txn,
		func(p models.GovernanceProposal) bool {
			return p.AddedSlot <= slot && slotAfter(p.EnactedSlot, slot) &&
				slotAfter(p.DroppedSlot, slot) && slotAfter(p.DeletedSlot, slot)
		}, cmpProposals)
}

func (s stagingLedgerDB) GetExpiringGovernanceProposals(
	ctx context.Context,
	epoch uint64,
	txn ledgerdb.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.proposalList(txn,
		func(p models.GovernanceProposal) bool {
			return p.ExpiresEpoch < epoch && p.RatifiedEpoch == nil &&
				p.EnactedEpoch == nil && p.ExpiredEpoch == nil && p.DeletedSlot == nil
		}, cmpProposals)
}

func (s stagingLedgerDB) GetExpiredGovernanceProposalsAt(
	ctx context.Context,
	epoch, slot uint64,
	txn ledgerdb.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.proposalList(txn,
		func(p models.GovernanceProposal) bool {
			return samePtrT(p.ExpiredEpoch, &epoch) && samePtrT(p.ExpiredSlot, &slot) &&
				p.EnactedEpoch == nil && p.DeletedSlot == nil
		}, cmpProposals)
}

func (s stagingLedgerDB) GetExpiredAwaitingDropGovernanceProposals(
	ctx context.Context,
	epoch uint64,
	txn ledgerdb.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.proposalList(txn,
		func(p models.GovernanceProposal) bool {
			return p.ExpiredEpoch != nil && *p.ExpiredEpoch < epoch &&
				p.DroppedEpoch == nil && p.DeletedSlot == nil
		}, cmpProposals)
}

func (s stagingLedgerDB) GetDroppedGovernanceProposalsAt(
	ctx context.Context,
	epoch, slot uint64,
	txn ledgerdb.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.proposalList(txn,
		func(p models.GovernanceProposal) bool {
			return samePtrT(p.DroppedEpoch, &epoch) && samePtrT(p.DroppedSlot, &slot) &&
				p.DeletedSlot == nil
		}, cmpProposals)
}

func (s stagingLedgerDB) GetEnactedGovernanceProposalsAt(
	ctx context.Context,
	epoch, slot uint64,
	txn ledgerdb.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.proposalList(txn,
		func(p models.GovernanceProposal) bool {
			return p.RatifiedEpoch != nil && samePtrT(p.EnactedEpoch, &epoch) &&
				samePtrT(p.EnactedSlot, &slot) && p.DeletedSlot == nil
		}, cmpRatified)
}

func (s stagingLedgerDB) GetRatifiedGovernanceProposals(
	ctx context.Context,
	txn ledgerdb.Txn,
) ([]*models.GovernanceProposal, error) {
	return s.proposalList(txn,
		func(p models.GovernanceProposal) bool {
			return p.RatifiedEpoch != nil && p.EnactedEpoch == nil && p.DeletedSlot == nil
		}, cmpRatified)
}

// governanceServing returns the loaded governance reader or an error when the
// set cannot serve governance reads.
func (ls *LedgerState) governanceServing(
	txn ledgerdb.Txn,
) (GovernanceReader, error) {
	return ls.setGovernanceReader(txn)
}

// GetLastEnactedGovernanceProposal is answered from the set.
func (s stagingLedgerDB) GetLastEnactedGovernanceProposal(
	ctx context.Context,
	actionTypes []uint8,
	txn ledgerdb.Txn,
) (*models.GovernanceProposal, error) {
	r, err := s.ls.governanceServing(txn)
	if err != nil {
		return nil, err
	}
	if r != nil {
		all, err := s.ls.proposalsView(r, txn)
		if err != nil {
			return nil, err
		}
		p := lastEnactedProposal(all, actionTypes)
		if p == nil {
			return nil, nil
		}
		c := cleanProposal(*p)
		return &c, nil
	}
	return nil, s.ls.setFamilyUnserved(nodesettings.FamilyGovernance)
}

// liveVotesOn returns the votes on the proposal (txHash, idx) as txn sees
// the set, in row ID order, with the soft-deleted ones left out, as the
// metadata store reads them.
func (ls *LedgerState) liveVotesOn(
	r GovernanceReader,
	txn ledgerdb.Txn,
	txHash []byte,
	idx uint32,
) ([]models.GovernanceVote, error) {
	rows, err := ls.votesView(r, txn, txHash, idx)
	if err != nil {
		return nil, err
	}
	out := make([]models.GovernanceVote, 0, len(rows))
	for _, v := range rows {
		if v.DeletedSlot == nil {
			out = append(out, cleanVote(v))
		}
	}
	slices.SortFunc(out, func(a, b models.GovernanceVote) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return out, nil
}

// GetGovernanceVotes is answered from the set.
func (s stagingLedgerDB) GetGovernanceVotes(
	ctx context.Context,
	proposalID uint,
	txn ledgerdb.Txn,
) ([]*models.GovernanceVote, error) {
	r, err := s.ls.governanceServing(txn)
	if err != nil {
		return nil, err
	}
	if r != nil {
		var rows []models.GovernanceVote
		txHash, idx, found, err := s.ls.proposalKeyByID(r, txn, proposalID)
		if err == nil && found {
			rows, err = s.ls.liveVotesOn(r, txn, txHash, idx)
		}
		if err != nil {
			return nil, err
		}
		out := make([]*models.GovernanceVote, len(rows))
		for i := range rows {
			out[i] = &rows[i]
		}
		return out, nil
	}
	return nil, s.ls.setFamilyUnserved(nodesettings.FamilyGovernance)
}
