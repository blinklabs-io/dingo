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
	"context"
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/internal/issuer"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
)

// LeiosAnnouncementOCINStaleness reports whether an otherwise-valid dangling
// Leios announcement uses an operational-certificate issue number accepted by
// the chain-dependent state at the immutable tip. An issuer with no recorded
// counter there has baseline zero, as in block validation.
type LeiosAnnouncementOCINStaleness uint8

const (
	// LeiosAnnouncementFreshOCIN means the announcement counter is equal to or
	// ahead of the immutable-tip counter (zero when none is recorded) and may
	// be processed and relayed.
	LeiosAnnouncementFreshOCIN LeiosAnnouncementOCINStaleness = iota
	// LeiosAnnouncementStaleOCIN means the announcement counter is lower than
	// the immutable-tip counter. The peer message is accepted, but networking
	// must not process or relay it.
	LeiosAnnouncementStaleOCIN
)

// opCertFromHeader extracts the operational certificate from a Praos/TPraos
// block header. The Shelley-family headers carry the opcert fields flat on the
// header body; the Babbage-family headers (Babbage/Conway/Dijkstra) nest them
// under a BabbageOpCert. Byron and unknown headers have no opcert, so ok is
// false.
func opCertFromHeader(header ledger.BlockHeader) (*ledger.OpCert, bool) {
	header = unwrapDijkstraHeader(header)
	switch h := header.(type) {
	case *dijkstra.DijkstraBlockHeader:
		// Distinct concrete type embedding BabbageBlockHeader; a type
		// switch won't fall through to the Babbage case, so it needs an
		// explicit entry or opcert validation is skipped for Dijkstra blocks.
		return babbageOpCert(h.Body.OpCert), true
	case *shelley.ShelleyBlockHeader:
		return shelleyOpCert(
			h.Body.OpCertHotVkey,
			uint64(h.Body.OpCertSequenceNumber),
			uint64(h.Body.OpCertKesPeriod),
			h.Body.OpCertSignature,
		), true
	case *allegra.AllegraBlockHeader:
		return shelleyOpCert(
			h.Body.OpCertHotVkey,
			uint64(h.Body.OpCertSequenceNumber),
			uint64(h.Body.OpCertKesPeriod),
			h.Body.OpCertSignature,
		), true
	case *mary.MaryBlockHeader:
		return shelleyOpCert(
			h.Body.OpCertHotVkey,
			uint64(h.Body.OpCertSequenceNumber),
			uint64(h.Body.OpCertKesPeriod),
			h.Body.OpCertSignature,
		), true
	case *alonzo.AlonzoBlockHeader:
		return shelleyOpCert(
			h.Body.OpCertHotVkey,
			uint64(h.Body.OpCertSequenceNumber),
			uint64(h.Body.OpCertKesPeriod),
			h.Body.OpCertSignature,
		), true
	case *babbage.BabbageBlockHeader:
		return babbageOpCert(h.Body.OpCert), true
	case *conway.ConwayBlockHeader:
		return babbageOpCert(h.Body.OpCert), true
	default:
		return nil, false
	}
}

// shelleyOpCert takes the counter and KES period as uint64 because that is
// what cardano-ledger decodes them as (Word64 and KESPeriod{Word}) and what
// ledger.OpCert already carries. The TPraos header bodies they come from are
// gouroboros types whose declared width is the release's to choose, so the
// call sites convert; widening this signature keeps that conversion the only
// place a release change is visible and keeps it lossless in either direction.
func shelleyOpCert(
	hotVkey []byte,
	sequenceNumber uint64,
	kesPeriod uint64,
	signature []byte,
) *ledger.OpCert {
	return &ledger.OpCert{
		KesVkey:       hotVkey,
		IssueNumber:   sequenceNumber,
		KesPeriod:     kesPeriod,
		ColdSignature: signature,
	}
}

func babbageOpCert(oc babbage.BabbageOpCert) *ledger.OpCert {
	return &ledger.OpCert{
		KesVkey:       oc.HotVkey,
		IssueNumber:   uint64(oc.SequenceNumber),
		KesPeriod:     uint64(oc.KesPeriod),
		ColdSignature: oc.Signature,
		Compact:       oc.Compact,
		ColdVkey:      oc.ColdVkey,
	}
}

// opCertNoGapRuleApplies reports whether the operational-certificate
// over-increment (no-gap) counter rule applies to a block in the given era.
// That rule — reject a counter that skips ahead of the last seen by more than
// one — is part of the Praos protocol (Babbage onward). TPraos eras
// (Shelley–Alonzo) enforce only counter monotonicity, so a valid TPraos block
// may advance its opcert counter by more than one.
func opCertNoGapRuleApplies(eraId uint8) bool {
	return eraId >= babbage.EraIdBabbage
}

// validateOpCertCounter enforces operational-certificate counter rules for the
// pool's issuer. A counter below the last-seen value (candidate < stored)
// signals a stale or stolen hot key and is rejected in every era. A counter
// that skips ahead (candidate > stored+1) is the Praos over-increment case and
// is rejected only when enforceNoGap is set — the rule is Praos-only (Babbage
// onward); TPraos eras (Shelley–Alonzo) accept any candidate >= stored, so the
// gap check must be scoped by era rather than by validation mode. See
// opCertNoGapRuleApplies.
//
// When the pool has no recorded counter (found is false), the reference rules
// use zero as the baseline for a registered active pool. Header validation
// establishes producer eligibility before block application reaches this
// stateful check. Mithril-restored counters are read from the certified
// boundary by latestOpCertCounterForValidation and therefore retain their
// actual baseline; a restored database that never imported them fails that
// read rather than reaching here with found false.
func validateOpCertCounter(
	stored uint64,
	found bool,
	candidate uint64,
	enforceNoGap bool,
) error {
	return eras.ValidateOpCertCounter(stored, found, candidate, enforceNoGap)
}

// ValidateLeiosAnnouncementHeader validates the announcement's header crypto
// before classifying its op-cert counter against the selected primary chain's
// immutable-tip state. Counter equality and arbitrary forward movement are
// fresh because this lagging view cannot enforce an upper bound. A lower
// counter is stale, not invalid. A chain shallower than k is the genesis state
// and an issuer with no counter at the immutable tip has baseline zero, so
// neither is stale: header crypto has already established that the issuer is a
// registered pool with stake.
//
// The result is deliberately a ledger verdict only. The Ouroboros composition
// layer owns whether a stale peer message is recorded, published, or relayed.
func (ls *LedgerState) ValidateLeiosAnnouncementHeader(
	header ledger.BlockHeader,
) (LeiosAnnouncementOCINStaleness, error) {
	if err := ls.ValidateBlockHeaderCrypto(header); err != nil {
		return LeiosAnnouncementFreshOCIN, err
	}
	return ls.leiosAnnouncementOCINStaleness(header)
}

func (ls *LedgerState) leiosAnnouncementOCINStaleness(
	header ledger.BlockHeader,
) (LeiosAnnouncementOCINStaleness, error) {
	opCert, ok := opCertFromHeader(header)
	if !ok || opCert == nil {
		return LeiosAnnouncementFreshOCIN, errors.New(
			"leios announcement header has no operational certificate",
		)
	}
	ls.RLock()
	primaryChain := ls.chain
	eraID := ls.currentEra.Id
	ls.RUnlock()
	if primaryChain == nil {
		return LeiosAnnouncementFreshOCIN, errors.New(
			"primary chain unavailable for leios announcement validation",
		)
	}
	if ls.db == nil {
		return LeiosAnnouncementFreshOCIN, errors.New(
			"database unavailable for leios announcement validation",
		)
	}
	k, ok := ls.securityParamForEra(eraID)
	if !ok {
		return LeiosAnnouncementFreshOCIN, errors.New(
			"security parameter unavailable for leios announcement validation",
		)
	}
	immutablePoint, found, err := primaryChain.PointAtDepth(
		context.Background(),
		k,
	)
	if err != nil {
		return LeiosAnnouncementFreshOCIN, fmt.Errorf(
			"resolve immutable tip for leios announcement: %w",
			err,
		)
	}
	if !found {
		// Shallower than k: the settled state is genesis, with no counters.
		return LeiosAnnouncementFreshOCIN, nil
	}
	poolKeyHash := issuer.PoolKeyHash(header)
	stored, found, err := ls.ledgerDB().LatestPoolOpCertSequenceAtOrBefore(
		context.Background(),
		poolKeyHash,
		immutablePoint.Slot,
		nil,
	)
	if err != nil {
		return LeiosAnnouncementFreshOCIN, fmt.Errorf(
			"read immutable-tip opcert counter for pool %x: %w",
			poolKeyHash.Bytes(),
			err,
		)
	}
	if !found {
		stored = 0
	}
	if opCert.IssueNumber < stored {
		return LeiosAnnouncementStaleOCIN, nil
	}
	return LeiosAnnouncementFreshOCIN, nil
}

// verifyOpCertColdSignature verifies the pool cold-key signature over the
// operational certificate.
//
// The signed message is the cardano-ledger OCertSignable representation: the
// raw concatenation of the KES (hot) verification key, the issue counter as a
// big-endian uint64, and the KES period as a big-endian uint64 — NOT a CBOR
// encoding. This matches what cardano-node signs (verified byte-for-byte
// against a real cardano-cli NodeOperationalCertificate; see
// TestVerifyOpCertColdSignature_RealCardanoCliCert) and the forging-side check
// in ledger/forging/keys.go ValidateOpCert.
//
// gouroboros' ledger.VerifyOpCertSignature builds this same raw
// representation (via ledger/common.OpCertSignableBytes), so this delegates
// to it directly instead of re-deriving the byte layout locally. That was not
// always true: gouroboros previously hashed a CBOR array
// ([kes_vkey, issue_number, kes_period]) here, which does not match real
// opcerts and would have rejected every inbound block.
func verifyOpCertColdSignature(
	opCert *ledger.OpCert,
	coldVkey []byte,
	pq *pqcrypto.Config,
) error {
	return ledger.VerifyOpCertSignatureWithConfig(opCert, coldVkey, pq)
}

// verifyOpCertHeaderCrypto performs the stateless inbound operational
// certificate checks for a block header: the cold-key signature and the KES
// period expiry. The cold verification key is the header's issuer vkey — a
// registered pool's cold key is, by construction, the vkey whose Blake2b224
// hash is its pool id, so verifying against header.IssuerVkey() is verifying
// against the registered cold key.
//
// The counter-monotonicity check is intentionally NOT done here: it depends on
// per-pool ledger state and must be a read-before-write inside the block-apply
// transaction (see ledgerProcessBlock), where ordering and rollback are
// correct.
//
// Byron and unknown headers carry no opcert and return nil.
func verifyOpCertHeaderCrypto(
	header ledger.BlockHeader,
	slot uint64,
	slotsPerKesPeriod uint64,
	maxKesEvolutions uint64,
	pq *pqcrypto.Config,
) error {
	opCert, ok := opCertFromHeader(header)
	if !ok {
		return nil
	}
	if opCert.Compact || pq.OpCertReuseActive() {
		// An empty auth is authorized against the ancestry by the caller's
		// VerifyBlock lookup, not here.
		if _, err := ledger.VerifyOpCertAuth(
			opCert,
			lcommon.Blake2b224(issuer.PoolKeyHash(header)),
			pq,
		); err != nil {
			return fmt.Errorf("opcert cold-key signature invalid: %w", err)
		}
	} else if err := verifyOpCertColdSignature(
		opCert,
		issuer.VkeyBytes(header),
		pq,
	); err != nil {
		return fmt.Errorf("opcert cold-key signature invalid: %w", err)
	}
	// KES expiry needs both genesis parameters. Unlike an absent opcert
	// (handled above), a missing or zero genesis parameter here is a
	// configuration failure, not a case to validate around: fail closed
	// rather than falling back to the lighter future-cert-only KES guard
	// VerifyKesComponents already ran inside VerifyBlock, which never
	// rejects an expired opcert.
	if slotsPerKesPeriod == 0 || maxKesEvolutions == 0 {
		return fmt.Errorf(
			"opcert KES period validation requires slotsPerKesPeriod and maxKesEvolutions from Shelley genesis, got %d and %d",
			slotsPerKesPeriod,
			maxKesEvolutions,
		)
	}
	if _, err := ledger.ValidateKesPeriod(
		opCert.KesPeriod,
		slot,
		slotsPerKesPeriod,
		maxKesEvolutions,
	); err != nil {
		return fmt.Errorf("opcert KES period invalid: %w", err)
	}
	return nil
}

// BlockOpCertCounter returns the pool that issued block and the operational
// certificate issue number its header carries. ok is false for a block whose
// header has no certificate (Byron).
func BlockOpCertCounter(
	block ledger.Block,
) (pool lcommon.PoolKeyHash, issueNumber uint64, ok bool, err error) {
	opCert, has := opCertFromHeader(block.Header())
	if !has {
		return pool, 0, false, nil
	}
	if opCert == nil {
		return pool, 0, false, errors.New(
			"block header reported an operational certificate but returned nil",
		)
	}
	return issuer.PoolKeyHash(block), opCert.IssueNumber,
		true, nil
}

// PQConfig returns the network's post-quantum setting from genesis, or nil
// when the network is classical. It implements
// lcommon.PQConfigProvider so transaction validation reads the same gate.
func (ls *LedgerState) PQConfig() *pqcrypto.Config {
	if ls == nil {
		return nil
	}
	return ls.config.CardanoNodeConfig.PQConfig()
}

// vrfFree reports that the selected consensus provider's headers carry no
// VRF certificate, so the header checks require it empty and skip the VRF.
func (ls *LedgerState) vrfFree() bool {
	return ls != nil && ls.config.Consensus != nil &&
		ls.config.Consensus.VRFFree()
}
