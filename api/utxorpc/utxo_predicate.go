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

package utxorpc

import (
	"github.com/blinklabs-io/dingo/database/models"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	utxorpcCardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	query "github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
)

// utxoPredicateNode is a SearchUtxos UtxoPredicate converted once at the API
// boundary. As for TxPredicate, its match, not, all_of and any_of parts must
// all hold, and a node with none of them matches every output.
type utxoPredicateNode struct {
	match *utxorpcCardano.TxOutputPattern
	// matchNonCardano is true when the predicate had a match for another
	// chain. Such a node is unevaluable and never matches.
	matchNonCardano bool
	not             []*utxoPredicateNode
	allOf           []*utxoPredicateNode
	anyOf           []*utxoPredicateNode
}

func utxoPredicateFromProto(p *query.UtxoPredicate) *utxoPredicateNode {
	return utxoPredicateFromProtoWithDepth(p, 0)
}

func utxoPredicateFromProtoWithDepth(
	p *query.UtxoPredicate,
	depth int,
) *utxoPredicateNode {
	if p == nil {
		return nil
	}
	if depth >= maxTxPredicateDepth {
		return &utxoPredicateNode{matchNonCardano: true}
	}
	n := &utxoPredicateNode{}
	if m := p.GetMatch(); m != nil {
		if c := m.GetCardano(); c != nil {
			n.match = c
		} else {
			n.matchNonCardano = true
		}
	}
	children := func(group []*query.UtxoPredicate) []*utxoPredicateNode {
		var out []*utxoPredicateNode
		for _, c := range group {
			if c != nil {
				out = append(out, utxoPredicateFromProtoWithDepth(c, depth+1))
			}
		}
		return out
	}
	n.not = children(p.GetNot())
	n.allOf = children(p.GetAllOf())
	n.anyOf = children(p.GetAnyOf())
	return n
}

// plainMatch reports whether the node is a lone Cardano match, which the
// address and asset fields of a query express exactly.
func (n *utxoPredicateNode) plainMatch() bool {
	return n.match != nil &&
		len(n.not) == 0 && len(n.allOf) == 0 && len(n.anyOf) == 0
}

// evalUtxoPredicate applies match, not, all_of and any_of to one output with
// the TxPredicate combination rules: not negates only a definite outcome, and
// an unevaluable subtree never matches.
func (u *Utxorpc) evalUtxoPredicate(
	out gledger.TransactionOutput,
	n *utxoPredicateNode,
	depth int,
) predOutcome {
	if n == nil {
		return predNoMatch
	}
	if depth >= maxTxPredicateDepth {
		return predUnevaluable
	}
	parts := make([]predOutcome, 0, 4)
	if n.matchNonCardano {
		parts = append(parts, predUnevaluable)
	} else if n.match != nil {
		parts = append(parts, u.txOutputPatternMatches(out, n.match))
	}
	for _, c := range n.not {
		parts = append(parts, notOutcome(u.evalUtxoPredicate(out, c, depth+1)))
	}
	if len(n.allOf) > 0 {
		sub := make([]predOutcome, 0, len(n.allOf))
		for _, c := range n.allOf {
			sub = append(sub, u.evalUtxoPredicate(out, c, depth+1))
		}
		parts = append(parts, combineANDBranches(sub))
	}
	if len(n.anyOf) > 0 {
		sub := make([]predOutcome, 0, len(n.anyOf))
		for _, c := range n.anyOf {
			sub = append(sub, u.evalUtxoPredicate(out, c, depth+1))
		}
		parts = append(parts, combineORBranches(sub))
	}
	return combineANDBranches(parts)
}

// utxoCandidates is a superset of the outputs a predicate can match, in the
// form a query's address and asset fields take: every live output, none, or
// those matching any of patterns, narrowed to the outputs holding any of
// assets when assets is non-empty.
type utxoCandidates struct {
	all      bool
	patterns []models.UtxoAddressPattern
	assets   []models.UtxoAssetPattern
}

func (c utxoCandidates) none() bool {
	return !c.all && len(c.patterns) == 0
}

// narrower reports whether c bounds a node by address at least as tightly as
// other.
func (c utxoCandidates) narrower(other utxoCandidates) bool {
	if c.all {
		return false
	}
	return other.all || len(c.patterns) < len(other.patterns)
}

// intersect bounds outputs that both c and other admit. Either side's address
// and asset bounds each hold for them, so it keeps the narrower of each.
func (c utxoCandidates) intersect(other utxoCandidates) utxoCandidates {
	out := c
	if other.narrower(c) {
		out.all, out.patterns = other.all, other.patterns
	}
	if assetsNarrower(other.assets, c.assets) {
		out.assets = other.assets
	}
	return out
}

// utxoPredicateCandidates returns the candidates a node can match and rejects
// a malformed pattern anywhere in it, including under not. A not part bounds
// nothing; an all_of child or the match bounds the whole node, since every
// part must hold; an any_of part is the union of its children, bounded by
// address or by asset only when every child that can match is.
func utxoPredicateCandidates(
	n *utxoPredicateNode,
	depth int,
) (utxoCandidates, error) {
	if n == nil || depth >= maxTxPredicateDepth {
		return utxoCandidates{}, nil
	}
	if n.matchNonCardano {
		// The node never matches, but a malformed pattern beneath it is
		// still rejected.
		if err := validateUtxoPredicateChildren(n, depth); err != nil {
			return utxoCandidates{}, err
		}
		return utxoCandidates{}, nil
	}
	var bound *utxoCandidates
	consider := func(c utxoCandidates) {
		if bound == nil {
			bound = &c
			return
		}
		*bound = bound.intersect(c)
	}
	if n.match != nil {
		c, err := outputPatternCandidates(n.match)
		if err != nil {
			return utxoCandidates{}, err
		}
		consider(c)
	}
	for _, c := range n.not {
		if _, err := utxoPredicateCandidates(c, depth+1); err != nil {
			return utxoCandidates{}, err
		}
		consider(utxoCandidates{all: true})
	}
	for _, c := range n.allOf {
		sub, err := utxoPredicateCandidates(c, depth+1)
		if err != nil {
			return utxoCandidates{}, err
		}
		consider(sub)
	}
	if len(n.anyOf) > 0 {
		var union utxoCandidates
		matchable, assetUnbounded := false, false
		for _, c := range n.anyOf {
			sub, err := utxoPredicateCandidates(c, depth+1)
			if err != nil {
				return utxoCandidates{}, err
			}
			if sub.none() {
				continue
			}
			matchable = true
			if sub.all {
				union.all = true
			} else {
				union.patterns = append(union.patterns, sub.patterns...)
			}
			if len(sub.assets) == 0 {
				assetUnbounded = true
			} else {
				union.assets = append(union.assets, sub.assets...)
			}
		}
		if union.all {
			union.patterns = nil
		}
		if assetUnbounded || !matchable {
			union.assets = nil
		}
		consider(union)
	}
	if bound == nil {
		// No part bounds the node, so it matches every output.
		return utxoCandidates{all: true}, nil
	}
	return *bound, nil
}

func validateUtxoPredicateChildren(n *utxoPredicateNode, depth int) error {
	for _, group := range [][]*utxoPredicateNode{n.not, n.allOf, n.anyOf} {
		for _, c := range group {
			if _, err := utxoPredicateCandidates(c, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

// outputPatternCandidates bounds a TxOutputPattern by its address and by its
// asset pattern, which bounds the outputs to those holding a native asset
// even when it names neither a policy nor an asset name. A pattern with
// neither an address nor an asset bounds nothing; an address pattern with no
// field set is unevaluable and matches no output.
func outputPatternCandidates(
	pat *utxorpcCardano.TxOutputPattern,
) (utxoCandidates, error) {
	var assets []models.UtxoAssetPattern
	if asset := pat.GetAsset(); asset != nil {
		assets = []models.UtxoAssetPattern{utxoAssetPattern(asset)}
	}
	addr := pat.GetAddress()
	if addr == nil {
		return utxoCandidates{all: true, assets: assets}, nil
	}
	patterns, err := searchUtxoAddressPatterns(addr)
	if err != nil {
		return utxoCandidates{}, err
	}
	return utxoCandidates{patterns: patterns, assets: assets}, nil
}

// utxoAssetPattern is the asset holding query form of an AssetPattern. An
// empty policy id or asset name matches every value, as
// assetPatternFieldMatches describes.
func utxoAssetPattern(asset *utxorpcCardano.AssetPattern) models.UtxoAssetPattern {
	var p models.UtxoAssetPattern
	if len(asset.GetPolicyId()) > 0 {
		p.PolicyID = asset.GetPolicyId()
	}
	if len(asset.GetAssetName()) > 0 {
		p.Name = asset.GetAssetName()
	}
	return p
}

// assetsNarrower reports whether the asset bound a admits fewer outputs than
// b is likely to. An empty bound admits every output, and a bound with a
// pattern that admits any native asset admits every output holding one.
func assetsNarrower(a, b []models.UtxoAssetPattern) bool {
	if len(a) == 0 {
		return false
	}
	if len(b) == 0 {
		return true
	}
	aAny, bAny := holdsAnyAssetPattern(a), holdsAnyAssetPattern(b)
	if aAny != bAny {
		return bAny
	}
	return len(a) < len(b)
}

func holdsAnyAssetPattern(patterns []models.UtxoAssetPattern) bool {
	for _, p := range patterns {
		if len(p.PolicyID) == 0 && p.Name == nil {
			return true
		}
	}
	return false
}
