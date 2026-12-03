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
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"
)

// HeaderFact is the full ancestry observed for a node, including losing forks.
type HeaderFact struct {
	Hash   string `json:"hash"`
	Parent string `json:"parent"`
	Slot   uint64 `json:"slot"`
	Number uint64 `json:"number"`
}

// OfferIdentity retains a wire era when supplied by the peer. The reference
// generator's hash-only announcements leave Era nil rather than inventing one.
type OfferIdentity struct {
	Source   string    `json:"source"`
	Hash     string    `json:"hash"`
	Era      *uint16   `json:"era,omitempty"`
	RecordID string    `json:"record_id"`
	Index    uint64    `json:"index"`
	At       time.Time `json:"at"`
}

// AdmissionFact is an authoritative terminal native submission disposition.
// Empty Hash is retained separately when decoding never established a tx ID.
// The rejected outcome preserves a refusal whose reason is not exposed by the source.
type AdmissionFact struct {
	Source     string `json:"source"`
	Submission uint64 `json:"submission"`
	Hash       string `json:"hash"`
	Outcome    string `json:"outcome"`
}

// InclusionFact distinguishes canonical inclusion from losing/reincluded
// history. Stable is relative to the explicitly selected full chain point.
type InclusionFact struct {
	Header        HeaderFact `json:"header"`
	Canonical     bool       `json:"canonical"`
	Applied       bool       `json:"applied"`
	Stable        bool       `json:"stable"`
	DeclaredValid bool       `json:"declared_valid"`
}

// BodyTransaction retains the block's committed validity flag. Inclusion of a
// phase-2-invalid transaction must not become a successful-transaction count.
type BodyTransaction struct {
	Hash          string `json:"hash"`
	DeclaredValid bool   `json:"declared_valid"`
}

// TransactionOutcome partitions distinct offered ledger IDs at one stable
// point. Repeated wire offers and native attempts remain separate populations;
// they never inflate the number of distinct confirmed ledger transactions.
// CohortOffer identifies the actual ingress announcement for a workload ID.
// Other nodes may adopt that ID after relay propagation without a direct offer.
type CohortOffer struct {
	Target     string        `json:"target,omitempty"`
	Candidates []string      `json:"candidates,omitempty"`
	Offer      OfferIdentity `json:"offer"`
}

type TransactionOutcome struct {
	Hash       string          `json:"hash"`
	Cohort     []CohortOffer   `json:"cohort"`
	Offers     []OfferIdentity `json:"offers"`
	Pulls      uint64          `json:"pulls"`
	Admissions []AdmissionFact `json:"admissions"`
	Inclusions []InclusionFact `json:"inclusions"`
	State      string          `json:"state"`
}

type transactionBlock struct {
	header       HeaderFact
	body         bool
	transactions []BodyTransaction
}

type transactionNode struct {
	blocks       map[string]*transactionBlock
	tip          string
	offers       map[string][]OfferIdentity
	pulls        map[string]uint64
	admissions   map[string][]AdmissionFact
	unattributed []AdmissionFact
}

// TransactionAccounting retains full fork history independently of the
// observer's bounded readiness window. Headers alone never prove inclusion.
type TransactionAccounting struct {
	mu       sync.Mutex
	nodes    map[string]*transactionNode
	verdicts map[string]bool
	cohort   map[string][]CohortOffer
}

func fullHash(hash string) bool {
	raw, err := hex.DecodeString(hash)
	return err == nil && len(raw) == 32 && hex.EncodeToString(raw) == hash
}

func (a *TransactionAccounting) node(name string) *transactionNode {
	if a.nodes == nil {
		a.nodes = make(map[string]*transactionNode)
		a.verdicts = make(map[string]bool)
		a.cohort = make(map[string][]CohortOffer)
	}
	n := a.nodes[name]
	if n == nil {
		n = &transactionNode{
			blocks:     make(map[string]*transactionBlock),
			offers:     make(map[string][]OfferIdentity),
			pulls:      make(map[string]uint64),
			admissions: make(map[string][]AdmissionFact),
		}
		a.nodes[name] = n
	}
	return n
}

// Header extends exactly the current branch. Reintersection must be recorded
// before catch-up; an unexplained parent switch is missing evidence.
func (a *TransactionAccounting) Header(node string, h HeaderFact) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if node == "" || !fullHash(h.Hash) || !fullHash(h.Parent) ||
		h.Hash == h.Parent {
		return errors.New("invalid full header ancestry")
	}
	n := a.node(node)
	if existing := n.blocks[h.Hash]; existing != nil && existing.header != h {
		return errors.New("contradictory header identity")
	}
	if n.tip != "" && h.Parent != n.tip {
		return errors.New(
			"header parent does not extend the current observed branch",
		)
	}
	if parent := n.blocks[h.Parent]; parent != nil &&
		(h.Slot < parent.header.Slot || h.Number < parent.header.Number) {
		return errors.New("negative chain progress")
	}
	if n.blocks[h.Hash] == nil {
		n.blocks[h.Hash] = &transactionBlock{header: h}
	}
	n.tip = h.Hash
	return nil
}

// Rewind selects a full known ancestor or origin without deleting losing data.
func (a *TransactionAccounting) Rewind(node, hash string, slot uint64) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := a.node(node)
	if hash == "" && slot == 0 {
		n.tip = ""
		return nil
	}
	if !fullHash(hash) || n.blocks[hash] == nil ||
		n.blocks[hash].header.Slot != slot ||
		!ancestor(n, hash, n.tip) {
		return errors.New("rollback/intersection is not a known full ancestor")
	}
	n.tip = hash
	return nil
}

func ancestor(n *transactionNode, wanted, tip string) bool {
	for steps := 0; tip != "" && steps <= len(n.blocks); steps++ {
		if tip == wanted {
			return true
		}
		b := n.blocks[tip]
		if b == nil {
			return false
		}
		tip = b.header.Parent
	}
	return false
}

// Body records transactions only after actual body retrieval/verification.
func (a *TransactionAccounting) Body(
	node, hash string,
	transactions []BodyTransaction,
) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := a.node(node)
	b := n.blocks[hash]
	if b == nil {
		return errors.New("body has no observed full header")
	}
	for _, tx := range transactions {
		if !fullHash(tx.Hash) {
			return errors.New("body contains an invalid transaction identity")
		}
	}
	if b.body && !slices.Equal(b.transactions, transactions) {
		return errors.New(
			"one full block identity has conflicting transaction membership",
		)
	}
	b.body = true
	b.transactions = slices.Clone(transactions)
	return nil
}

// Offer records an actual ID announcement, preserving the source and wire
// identity capabilities. Queue insertion stays in the driver's raw records.
func (a *TransactionAccounting) Offer(node string, offer OfferIdentity) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if node == "" || offer.Source == "" || offer.RecordID == "" ||
		offer.At.IsZero() ||
		!fullHash(offer.Hash) {
		return errors.New("offer lacks an authoritative identity")
	}
	if offer.Era != nil {
		era := *offer.Era
		offer.Era = &era
	}
	n := a.node(node)
	n.offers[offer.Hash] = append(n.offers[offer.Hash], offer)
	a.cohort[offer.Hash] = append(
		a.cohort[offer.Hash],
		CohortOffer{Target: node, Offer: offer},
	)
	return nil
}

// CandidateOffer retains a generator announcement whose detailed trace names
// its submission thread but not that thread's destination. The exact candidate
// set is the independently verified Benchmark destination list; no node gets a
// fabricated direct offer or pull.
func (a *TransactionAccounting) CandidateOffer(
	targets []string,
	offer OfferIdentity,
) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(targets) < 2 || offer.Source == "" || offer.RecordID == "" ||
		offer.At.IsZero() || !fullHash(offer.Hash) {
		return errors.New("candidate offer lacks an authoritative identity")
	}
	seen := make(map[string]bool, len(targets))
	for _, target := range targets {
		if target == "" || seen[target] {
			return errors.New("candidate offer has missing or duplicate targets")
		}
		seen[target] = true
	}
	a.node(targets[0])
	a.cohort[offer.Hash] = append(a.cohort[offer.Hash], CohortOffer{
		Candidates: slices.Clone(targets),
		Offer:      offer,
	})
	return nil
}

// Pull records an actual body request, independently of body return/admission.
func (a *TransactionAccounting) Pull(node, hash string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if node == "" || !fullHash(hash) {
		return errors.New("pull lacks a full transaction identity")
	}
	n := a.node(node)
	n.pulls[hash]++
	return nil
}

// Admission retains terminal effects without turning cancellation, transport
// errors or serving a body into a semantic ledger rejection.
func (a *TransactionAccounting) Admission(node string, v AdmissionFact) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if node == "" || v.Source == "" || v.Submission == 0 ||
		(v.Hash != "" && !fullHash(v.Hash)) {
		return errors.New("native submission lacks a complete identity")
	}
	switch v.Outcome {
	case "admitted",
		"duplicate",
		"already_applied",
		"invalid",
		"rejected",
		"capacity",
		"transient",
		"infrastructure",
		"cancelled":
	default:
		return errors.New("unclassified native terminal outcome")
	}
	n := a.node(node)
	key := fmt.Sprintf("%s\x00%s\x00%d", node, v.Source, v.Submission)
	if a.verdicts[key] {
		return errors.New("duplicate native submission identity")
	}
	a.verdicts[key] = true
	if v.Hash == "" {
		n.unattributed = append(n.unattributed, v)
	} else {
		n.admissions[v.Hash] = append(n.admissions[v.Hash], v)
	}
	return nil
}

// Outcomes requires every observed body and a selected canonical point with
// the declared block-number stability depth. An orphan is never confirmed;
// reinclusion retains both occurrences while counting one ledger ID.
func (a *TransactionAccounting) Outcomes(
	node, stableHash, appliedTipHash string,
	depth uint64,
) ([]TransactionOutcome, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := a.node(node)
	stable := n.blocks[stableHash]
	tip := n.blocks[n.tip]
	appliedTip := n.blocks[appliedTipHash]
	if depth == 0 || stable == nil || tip == nil || appliedTip == nil ||
		!ancestor(n, stableHash, n.tip) ||
		!ancestor(n, stableHash, appliedTipHash) ||
		tip.header.Number < stable.header.Number ||
		tip.header.Number-stable.header.Number < depth ||
		appliedTip.header.Number < stable.header.Number ||
		appliedTip.header.Number-stable.header.Number < depth {
		return nil, errors.New(
			"selected outcome point is not canonical and stable in the applied ledger",
		)
	}
	canonical, err := ancestry(n, n.tip)
	if err != nil {
		return nil, err
	}
	applied, err := ancestry(n, appliedTipHash)
	if err != nil {
		return nil, err
	}
	stablePrefix, err := ancestry(n, stableHash)
	if err != nil {
		return nil, err
	}
	inclusions := make(map[string][]InclusionFact)
	for hash, b := range n.blocks {
		if !b.body {
			return nil, errors.New(
				"missing body invalidates transaction outcome coverage",
			)
		}
		for _, tx := range b.transactions {
			inclusions[tx.Hash] = append(
				inclusions[tx.Hash],
				InclusionFact{
					Header:        b.header,
					Canonical:     canonical[hash],
					Applied:       applied[hash],
					Stable:        stablePrefix[hash],
					DeclaredValid: tx.DeclaredValid,
				},
			)
		}
	}
	var rows []TransactionOutcome
	for hash, cohort := range a.cohort {
		row := TransactionOutcome{
			Hash:       hash,
			Cohort:     slices.Clone(cohort),
			Offers:     slices.Clone(n.offers[hash]),
			Pulls:      n.pulls[hash],
			Admissions: slices.Clone(n.admissions[hash]),
			Inclusions: inclusions[hash],
			State:      "outstanding",
		}
		for i, offer := range row.Offers {
			if offer.Era != nil {
				era := *offer.Era
				row.Offers[i].Era = &era
			}
		}
		for i, entry := range row.Cohort {
			row.Cohort[i].Candidates = slices.Clone(entry.Candidates)
			if entry.Offer.Era != nil {
				era := *entry.Offer.Era
				row.Cohort[i].Offer.Era = &era
			}
		}
		accepted, rejected := false, false
		for _, v := range row.Admissions {
			switch v.Outcome {
			case "admitted", "duplicate", "already_applied":
				accepted = true
			case "invalid", "capacity", "rejected":
				rejected = true
			}
		}
		if rejected && !accepted {
			row.State = "rejected"
		}
		for _, inclusion := range row.Inclusions {
			if inclusion.Stable {
				row.State = "confirmed"
			}
		}
		sort.Slice(
			row.Inclusions,
			func(i, j int) bool { return row.Inclusions[i].Header.Hash < row.Inclusions[j].Header.Hash },
		)
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Hash < rows[j].Hash })
	return rows, nil
}

func ancestry(n *transactionNode, tip string) (map[string]bool, error) {
	chain := make(map[string]bool)
	for hash := tip; n.blocks[hash] != nil; hash = n.blocks[hash].header.Parent {
		if chain[hash] {
			return nil, errors.New("cyclic header ancestry")
		}
		chain[hash] = true
	}
	return chain, nil
}

// Unattributed returns native results whose decoder established no ledger ID.
// They remain evidence rather than being guessed onto an advertised identity.
func (a *TransactionAccounting) Unattributed(node string) []AdmissionFact {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.node(node).unattributed)
}

// HasHeader reports whether a full authoritative point can be joined to the
// observed ancestry before a source is finalized.
func (a *TransactionAccounting) HasHeader(node, hash string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.node(node).blocks[hash] != nil
}

// IsCanonical tests full ancestry at the observer's retained point. A missing
// ancestry record is an error, rather than proof that a block was superseded.
func (a *TransactionAccounting) IsCanonical(node, hash string) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := a.node(node)
	if n.blocks[hash] == nil {
		return false, errors.New(
			"canonical membership lacks an observed header",
		)
	}
	chain, err := ancestry(n, n.tip)
	if err != nil {
		return false, err
	}
	return chain[hash], nil
}

// VerifyAppliedHeader joins a ledger query to the independently observed header.
func (a *TransactionAccounting) VerifyAppliedHeader(
	node, hash string,
	slot, number uint64,
) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	block := a.node(node).blocks[hash]
	if block == nil || block.header.Slot != slot ||
		block.header.Number != number {
		return errors.New(
			"applied ledger point and block number do not match the observed header",
		)
	}
	return nil
}

// VerifyRequiredPoint checks the declared corpus target against full canonical
// and applied ancestry, independently of a pair of nodes agreeing on an old tip.
func (a *TransactionAccounting) VerifyRequiredPoint(
	node string,
	want HeaderFact,
	appliedHash string,
) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := a.node(node)
	block := n.blocks[want.Hash]
	if block == nil || block.header != want || !ancestor(n, want.Hash, n.tip) ||
		!ancestor(n, want.Hash, appliedHash) {
		return errors.New(
			"declared corpus point is not in the canonical applied ancestry",
		)
	}
	return nil
}
