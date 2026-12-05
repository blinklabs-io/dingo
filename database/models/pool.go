// Copyright 2025 Blink Labs Software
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

package models

import (
	"errors"
	"net"

	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

var ErrPoolNotFound = errors.New("pool not found")

// Error 1170 (42000): BLOB/TEXT column 'staking_key' used in key specification without a key length
type Pool struct {
	Margin               *types.Rat
	PoolKeyHash          []byte
	VrfKeyHash           []byte
	RewardAccount        []byte
	LatestOpCertSequence uint64
	// RewardAccountCredentialTag is the stake credential type of the pool's
	// reward account: 0 = key hash, 1 = script hash. The on-chain pool cert
	// encodes the reward_account as a 29-byte reward address (header + 28-byte
	// hash). The gouroboros library stores only the first 28 bytes in
	// RewardAccount (AddrKeyHash), discarding the header. We decode the raw
	// cert CBOR to preserve the credential type here.
	RewardAccountCredentialTag uint8
	// LeiosKeyPublic and LeiosKeyPossessionProof are the pool's registered
	// Dijkstra/Leios BLS voting key (96-byte compressed G2 public key) and
	// its proof of possession (48-byte compressed G1 signature), as decoded
	// from the on-chain leios_key pool-cert field. Both are nil only when
	// the pool has no leios_key. This is raw registration data -- the proof
	// is not checked here or anywhere in this package; a key with an
	// invalid proof is still stored as-is, and only excluded when read back
	// out for committee construction in ledger/leios, matching upstream's
	// "invalid proofs are treated as absent" rule.
	LeiosKeyPublic          []byte
	LeiosKeyPossessionProof []byte
	// Owners and Relays are query-only associations (no CASCADE).
	// The actual parent-child relationship is PoolRegistration -> Owners/Relays.
	// When Pool is deleted, PoolRegistrations cascade, which then cascade to Owners/Relays.
	Owners       []PoolRegistrationOwner
	Relays       []PoolRegistrationRelay
	Registration []PoolRegistration
	Retirement   []PoolRetirement
	ID           uint
	Pledge       types.Uint64
	Cost         types.Uint64
}

// PoolOpCertSequence records the operational-certificate issue number a pool
// minted each of its blocks under. It takes a row per block for the life of
// the chain and is pruned only by rollback, so reads over the whole table have
// to be served from an index rather than from its rows.
//
// idx_pool_opcert_sequence_pool_sequence exists for one of those: the
// highest-sequence-per-pool fold behind GetChainDepState's counters, which has
// no slot bound to narrow it because every row it holds is at or below the tip.
// Carrying the sequence beside the pool key hash lets that fold run without
// reading a single row, and in the index's own order, so the GROUP BY needs no
// sort.
//
// It does not make the fold sublinear everywhere. MySQL 8 can skip through the
// index a pool at a time; SQLite has no loose index scan and reads it end to
// end, so there the win is dropping the row fetches rather than dropping the
// scan. Worth the write cost for a one-shot query behind
// `leadership-schedule`; it would not be for something on a hot path.
//
// The per-pool slot-bounded lookups (LatestPoolOpCertSequenceAfter,
// AtOrBefore and InRange) read it too, and those do sit on header and block
// validation. Each takes a lone MAX(sequence), descends the pool's entries
// from the highest counter, and stops at the first row inside the slot bound.
// Counters rise with slot on a valid chain, so the cost is the pool's rows
// above the bound rather than every row at or below it.
//
// Migration v1 declares it; the schema lives in SQL rather than in tags on this
// struct.
type PoolOpCertSequence struct {
	PoolKeyHash []byte
	ID          uint
	Slot        uint64
	Sequence    uint64
}

// PoolOpCertCounter is a pool's highest observed op-cert sequence, the
// highest slot of any of its op-cert rows, and the sequence of the row at that
// slot.
type PoolOpCertCounter struct {
	PoolKeyHash  []byte
	Sequence     uint64
	Slot         uint64
	LastSequence uint64
}

type PoolRegistration struct {
	Margin                     *types.Rat
	Pool                       *Pool // Belongs-to relationship; CASCADE is defined on Pool.Registration
	MetadataUrl                string
	VrfKeyHash                 []byte
	PoolKeyHash                []byte
	RewardAccount              []byte
	RewardAccountCredentialTag uint8
	MetadataHash               []byte
	// MetadataPresent records whether the certificate carried pool metadata,
	// which may have an empty URL and an empty hash. It is nil for rows
	// written before the presence migration, where HasMetadata infers it.
	MetadataPresent           *bool
	LeiosKeyPublic            []byte
	LeiosKeyPossessionProof   []byte
	LeiosKeyRegistrationEpoch *uint64
	// LeiosKeyRegistrationAgeUnknown marks imported pool parameters whose
	// original registration slot is unavailable. AddedSlot is the import slot
	// for those rows and must not restart the voting-key TTL.
	LeiosKeyRegistrationAgeUnknown bool
	Owners                         []PoolRegistrationOwner
	Relays                         []PoolRegistrationRelay
	Pledge                         types.Uint64
	Cost                           types.Uint64
	CertificateID                  uint
	RegistrationIndex              uint
	ID                             uint
	PoolID                         uint
	AddedSlot                      uint64
	// EffectiveSlot is the slot a Leios closure's certificate takes effect at,
	// the closure's context slot, when it differs from AddedSlot. Zero means
	// the certificate takes effect at AddedSlot. Only the pool loads fill it.
	EffectiveSlot uint64
	DepositAmount types.Uint64
}

type PoolRegistrationOwner struct {
	KeyHash            []byte
	ID                 uint
	PoolRegistrationID uint
	PoolID             uint
}

type PoolRegistrationRelay struct {
	Ipv4 *net.IP
	Ipv6 *net.IP
	// Type preserves the relay constructor. It is nil for legacy rows written
	// before the relay-type migration, where callers infer it from the fields.
	Type *int
	// PortPresent records whether the relay carried a port, which may be 0.
	// It is nil for rows written before the presence migration, where
	// HasPort infers it.
	PortPresent *bool
	Hostname    string
	// PoolKeyHash is the owning pool's key hash. It is filled by
	// GetActivePoolRelays and is not stored on the relay row.
	PoolKeyHash        []byte `gorm:"-"`
	ID                 uint
	PoolRegistrationID uint
	PoolID             uint
	Port               uint
}

// HasMetadata reports whether the registration carried pool metadata. Rows
// written before the presence migration count metadata with a URL or a hash;
// for such a row with neither, whose presence MetadataPresenceKnown reports
// as unknown, it reports none.
func (r *PoolRegistration) HasMetadata() bool {
	if r.MetadataPresent != nil {
		return *r.MetadataPresent
	}
	return r.MetadataUrl != "" || len(r.MetadataHash) > 0
}

// MetadataPresenceKnown reports whether the stored row establishes whether
// the registration carried pool metadata. A row written before the presence
// migration with an empty URL and an empty hash does not: the certificate may
// have had no metadata or metadata with both empty, which the ledger allows
// (conway.cddl pool_metadata = [url, bytes], url = text .size (0 .. 128)).
// Such a row with a URL or a hash had metadata, as only present metadata was
// stored.
func (r *PoolRegistration) MetadataPresenceKnown() bool {
	return r.MetadataPresent != nil ||
		r.MetadataUrl != "" || len(r.MetadataHash) > 0
}

// PresenceKnown reports whether the stored row establishes both the
// metadata presence and every relay's port presence, so that the parameters
// rebuilt from it are the registered ones.
func (r *PoolRegistration) PresenceKnown() bool {
	if !r.MetadataPresenceKnown() {
		return false
	}
	for i := range r.Relays {
		if !r.Relays[i].PortPresenceKnown() {
			return false
		}
	}
	return true
}

// HasPort reports whether the relay carried a port. Rows written before the
// presence migration count a non-zero port; for such a row with port 0, whose
// presence PortPresenceKnown may report as unknown, it reports none.
func (r *PoolRegistrationRelay) HasPort() bool {
	if r.PortPresent != nil {
		return *r.PortPresent
	}
	return r.Port != 0
}

// PortPresenceKnown reports whether the stored row establishes whether the
// relay carried a port. A row written before the presence migration with
// port 0 does not, as 0 is a valid port (conway.cddl port = uint .le 65535
// inside port / nil), unless its stored type is a multi-host name relay,
// which never carries a port (multi_host_name = (2, dns_name)).
func (r *PoolRegistrationRelay) PortPresenceKnown() bool {
	return r.PortPresent != nil || r.Port != 0 ||
		(r.Type != nil &&
			*r.Type == int(lcommon.PoolRelayTypeMultiHostName))
}

// PoolRetiringRow is one pending-retirement entry returned by
// GetRetiringPools: the latest retirement certificate for a pool that
// has not been cancelled by a later registration and whose epoch is
// still in the future.
type PoolRetiringRow struct {
	PoolKeyHash []byte
	Epoch       uint64
}

type PoolRetirement struct {
	PoolKeyHash   []byte
	CertificateID uint
	ID            uint
	PoolID        uint
	Epoch         uint64
	AddedSlot     uint64
	// EffectiveSlot is the closure context slot of a certified retirement,
	// zero when the retirement takes effect at AddedSlot.
	EffectiveSlot uint64
}

// PoolRetirementRefund identifies a pool retiring at an epoch boundary along
// with the reward account and deposit needed to refund its POOLREAP deposit.
// It is a query result, not a persisted table.
//
// DepositHeld is the amount the pool's effective registration retains
// (`pool_registration.deposit_held`), not the deposit the current protocol
// parameters would charge: a re-registration of a pool that is still
// registered pays no new pool deposit, so the refundable amount is the one
// paid by the first registration since the pool's most recent completed reap.
type PoolRetirementRefund struct {
	PoolKeyHash                []byte
	RewardAccount              []byte
	RewardAccountCredentialTag uint8
	DepositHeld                types.Uint64
}

// PoolStatus is a pool's lifecycle as GetPool(includeInactive=false) and the
// ledger view report it, read without the pool's certificate history.
type PoolStatus struct {
	// Exists is true when a pool row is stored, whether or not it has
	// certificates.
	Exists bool
	// Active is true when the pool has a registration and its newest
	// certificate is not a retirement whose epoch has been reached.
	Active bool
	// RetirementEpoch is the epoch of the pool's pending retirement. It is nil
	// when the newest retirement was cancelled by a later registration, which
	// replaces the pending retirement exactly as a later retirement replaces an
	// earlier one: the newest certificate in chain order wins, not the one with
	// the latest epoch.
	RetirementEpoch *uint64
}
