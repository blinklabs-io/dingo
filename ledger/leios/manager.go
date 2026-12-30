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

package leios

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/issuer"
	"github.com/blinklabs-io/dingo/internal/ratewindow"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	oleiosvotes "github.com/blinklabs-io/gouroboros/protocol/leiosvotes"
	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	// voteStoreTTL bounds how long collected votes are retained,
	// mirroring the endorser block cache in the ouroboros component.
	voteStoreTTL = 10 * time.Minute
	// voteStoreMaxEntries bounds the serving store size. A stored vote
	// is ~100 bytes of fields plus ~120 bytes of raw CBOR and map/log
	// overhead, so this is roughly a 2-3 MiB ceiling.
	voteStoreMaxEntries = 8192
	// voteRecordMaxEntries bounds the dedup record ledger. Records are
	// ~100 bytes each (16-byte map key, 64-byte value, bucket
	// overhead), so this is roughly a 3.3 MiB ceiling. Records must
	// outlive serving entries (votesById is a subset of voteRecords),
	// hence the multiple of the serving store bound. The cap is an
	// admission bound for unverified peer votes only -- the kind that
	// needs no valid signature while key registration is partial and
	// whose only effect is observed-stake visibility. When the ledger
	// is full those are rejected rather than evicting old records,
	// since evicting a record would let a re-received vote re-count
	// its stake into a still-live tally. Verified and locally emitted
	// votes bypass the cap: they are unforgeable, and dedup bounds
	// them to one record per (slot, registered voter) inside the slot
	// window.
	voteRecordMaxEntries = 4 * voteStoreMaxEntries
	// slotWindowFutureTolerance bounds how far ahead of the current (or
	// tip) slot a vote is accepted, allowing for clock skew and diffusion
	// delay. Relayed votes use the pipeline's certification deadline as their
	// past bound because they can still complete a usable certificate after
	// local vote production closes. Both bounds keep the forgeable vote-id
	// space (window x committee size) small.
	slotWindowFutureTolerance = 60
	// voteVerificationMaxPerPeer bounds the signature verifications per
	// connection and window, except that a prototype or CIP-0164 vote
	// stored after verification returns its unit (see creditVerifiedVote).
	// voteVerificationMaxProcess bounds every verification across all
	// connections.
	voteVerificationWindow     = time.Minute
	voteVerificationMaxPerPeer = 128
	voteVerificationMaxProcess = 4096
	voteVerificationMaxPeers   = 1024
	voteInvalidPeerLimit       = 16
	// committeeInFlightMaxEpochs bounds how many distinct epochs may be
	// computing a committee at once, so the coalescing map in
	// committeeAndParamsForEpoch is size-bounded like every other admission
	// structure here rather than growing with whatever epochs peers ask
	// about. With the slot window enforced (production always wires a
	// SlotProvider; see node_leios.go) the reachable set is the two epochs a
	// vote window can straddle plus the announcement epoch, so this is well
	// clear of legitimate demand -- it only bites in the private
	// harness/devnet mode where slotProvider is nil and EpochForSlot
	// projects arbitrarily far.
	committeeInFlightMaxEpochs = 16
	// announcementArrivalMaxEntries bounds the header arrival stamps kept
	// for announcements the chain has not armed yet. Only crypto-verified
	// ranking-block headers are stamped, so the live set is about one per
	// leader election inside voteStoreTTL; when it is full a new stamp is
	// dropped and that announcement falls back to its chain admission time.
	announcementArrivalMaxEntries = 4096
)

var (
	errVoteVerificationProcessBudget = errors.New(
		"process vote verification budget exhausted",
	)
	errVoteVerificationPeerTrackingBudget = errors.New(
		"vote verification peer tracking capacity exhausted",
	)
	errVoteVerificationPeerBudget = errors.New(
		"peer vote verification budget exhausted",
	)
	errVoteEquivocation = errors.New("vote equivocation")
	// errVoteWindowClosed marks a vote whose slot is behind the applicable
	// local-production or peer-acceptance bound. Honest relays forward aged
	// votes without an age check, so the drop is not counted toward the
	// per-connection invalid-vote limit.
	errVoteWindowClosed = errors.New("vote window closed")
	// errVoteKeylessSeat marks a vote from a committee seat with no
	// authoritative key. It cannot be verified, so it is dropped rather
	// than stored or relayed. Peers can legitimately disagree on a pool's
	// key status, so it is not counted toward the invalid-vote limit.
	errVoteKeylessSeat = errors.New("committee seat has no verified voting key")
)

// Reasons recorded by dingo_metrics_leios_votes_not_emitted_total. They
// partition every path on which this node declines to emit its own vote for
// an announcement it has both observed and acquired the endorser block for.
// An announcement armed while its vote window was open, and that no emission
// attempt decided by the window's end -- its endorser block has no
// validation result -- is counted once when the window ends, as
// not_validated unless an earlier check applies (see voteWindowRecord).
//
// The reason is first-match in the order the checks run, not the full set of
// reasons that apply, and the order is chosen by cost: the cheap local checks
// come before the ones that can reach the stake provider. In particular
// slot_window is evaluated before seating, so a node that is both outside the
// window and unseated is counted as slot_window. That matters when reading the
// metric on a node that is not on the committee -- a syncing relay is almost
// always outside the window, so its silence is attributed to timing, and
// not_seated counts only the announcements it did see inside the window.
// Deciding seating first would put a committee computation, and so a possible
// stake-provider read, on every out-of-window announcement; catch-up replays
// every announcement, which is the load this ordering exists to avoid.
const (
	// voteNotEmittedDuplicate: a vote for this announcing ranking block was
	// already emitted. Expected -- an announcement is armed from the header
	// and again when the block applies.
	voteNotEmittedDuplicate = "duplicate"
	// Rollback cannot reopen an election in which this node emitted a vote.
	voteNotEmittedRoundConcluded = "round_concluded"
	// voteNotEmittedNoKey: local vote emission is not configured (no pool
	// key hash or no signing key).
	voteNotEmittedNoKey = "no_key"
	// voteNotEmittedSlotWindow: the announcing ranking block is outside the
	// vote window.
	voteNotEmittedSlotWindow = "slot_window"
	// voteNotEmittedLateHeader: the announcing RB header missed L_hdr.
	voteNotEmittedLateHeader = "late_header"
	// voteNotEmittedRbEquivocation: the announcing pool issued two RB
	// headers for the slot.
	voteNotEmittedRbEquivocation = "rb_equivocation"
	// voteNotEmittedValidationDeadline: EB validation finished, but after
	// the vote deadline.
	voteNotEmittedValidationDeadline = "validation_deadline"
	// voteNotEmittedNotValidated: the vote window ended with no validation
	// result for the EB -- it was not acquired, its validation was
	// cancelled, found its parent unavailable or superseded, or it
	// validated as invalid, which the validator does not report to this
	// manager.
	voteNotEmittedNotValidated = "not_validated"
	// voteNotEmittedTooLate: the EB validated in time, but the vote deadline
	// passed before this node could sign and commit its vote.
	voteNotEmittedTooLate = "too_late"
	// voteNotEmittedNotLatestRb: a later RB announcement is on the chain.
	voteNotEmittedNotLatestRb = "not_latest_rb"
	// voteNotEmittedTimingUnavailable: protocol timing could not be resolved.
	voteNotEmittedTimingUnavailable = "timing_unavailable"
	// voteNotEmittedCommitteeUnavailable: the epoch's committee could not be
	// computed.
	voteNotEmittedCommitteeUnavailable = "committee_unavailable"
	// voteNotEmittedNotSeated: the local pool holds no seat this epoch.
	voteNotEmittedNotSeated = "not_seated"
	// voteNotEmittedUnknownMember: the resolved voter id has no committee
	// member entry.
	voteNotEmittedUnknownMember = "unknown_member"
	// voteNotEmittedKeyMismatch: the configured key no longer matches the
	// public key resolved for this pool.
	voteNotEmittedKeyMismatch = "key_mismatch"
	// A safety refusal and a storage failure have different operator actions.
	voteNotEmittedSigningHistory     = "signing_history"
	voteNotEmittedSigningStateFailed = "signing_state_failed"
	// voteNotEmittedSigningFailed: signing the vote failed.
	voteNotEmittedSigningFailed = "signing_failed"
	// voteNotEmittedNotInserted: the signed vote was refused by the store
	// (dedup or equivocation guard).
	voteNotEmittedNotInserted = "not_inserted"
	// voteNotEmittedSuperseded: the announcement was rolled back, or the
	// manager stopped, between the decision to vote and its commit, or the
	// announcement was rolled back before its window ended undecided.
	voteNotEmittedSuperseded = "superseded"
)

// voteNotEmittedReasons is every label the counter can carry, so all of them
// can be materialized at startup.
var voteNotEmittedReasons = []string{
	voteNotEmittedSigningHistory,
	voteNotEmittedSigningStateFailed,
	voteNotEmittedDuplicate,
	voteNotEmittedRoundConcluded,
	voteNotEmittedNoKey,
	voteNotEmittedSlotWindow,
	voteNotEmittedLateHeader,
	voteNotEmittedRbEquivocation,
	voteNotEmittedValidationDeadline,
	voteNotEmittedNotValidated,
	voteNotEmittedTooLate,
	voteNotEmittedNotLatestRb,
	voteNotEmittedTimingUnavailable,
	voteNotEmittedCommitteeUnavailable,
	voteNotEmittedNotSeated,
	voteNotEmittedUnknownMember,
	voteNotEmittedKeyMismatch,
	voteNotEmittedSigningFailed,
	voteNotEmittedNotInserted,
	voteNotEmittedSuperseded,
}

// ErrVoteManagerStopped is returned by blocking calls when the vote
// manager is not running. committeeAndParamsForEpoch also returns it to a
// caller waiting on another caller's in-flight committee computation when the
// manager stops before that computation finishes.
var ErrVoteManagerStopped = errors.New("leios vote manager stopped")

// ErrPeerMisbehavior is returned after a connection repeatedly submits
// structurally invalid, equivocal, or over-budget votes within one window.
var ErrPeerMisbehavior = errors.New("repeated invalid leios votes")

// ErrCommitteeComputationBacklog is returned when committeeInFlightMaxEpochs
// distinct epochs are already computing a committee, so a further distinct
// epoch is refused rather than admitted into unbounded concurrent work. It is
// not memoized: the next caller retries.
var ErrCommitteeComputationBacklog = errors.New(
	"too many leios committee computations in flight",
)

// ErrCommitteeComputationAborted is delivered to waiters when a committee
// computation panics, so they are released with a failure instead of parked
// on a claim nobody will ever complete. The panic itself keeps unwinding to
// the leader's caller.
var ErrCommitteeComputationAborted = errors.New(
	"leios committee computation aborted",
)

// VotingConfigurationStatus reports the outcome of configuring local Leios
// vote emission.
type VotingConfigurationStatus uint8

const (
	// VotingConfigurationFailed accompanies a non-nil configuration error.
	VotingConfigurationFailed VotingConfigurationStatus = iota
	// VotingConfigurationEnabled means local vote emission is active.
	VotingConfigurationEnabled
	// VotingConfigurationAwaitingKey means the configured pool has no usable
	// on-chain voting key in the current snapshot yet.
	VotingConfigurationAwaitingKey
	// VotingConfigurationRetryPending means activation preparation failed but
	// the configuration remains deferred for a later epoch-transition retry.
	VotingConfigurationRetryPending
	// VotingConfigurationSuperseded means a newer configuration or retry owns
	// the voting state, so this request must not interpret that state as its own.
	VotingConfigurationSuperseded
)

// StakeDistributionProvider supplies the active stake distribution for a
// snapshot epoch: lowercase-hex pool key hash -> stake plus the total
// active stake used as the quorum denominator.
type StakeDistributionProvider interface {
	GetStakeDistribution(
		epoch uint64,
	) (poolStakes map[string]uint64, totalActiveStake uint64, err error)
}

// LeiosKeyProvider supplies each active pool's raw (unverified) registered
// Dijkstra/Leios BLS key, keyed by lowercase-hex pool key hash.
// Implementations must not verify proof of possession themselves --
// VoteManager does that once per epoch and caches only the keys that pass,
// so a pool with no usable key is simply absent from the resolved map (a
// "keyless" committee seat: it still occupies a stake-weighted voter id,
// but can never contribute a verified signature).
//
// The lookup is frozen to snapshotEpoch: implementations must return the key
// stored with the same historical stake snapshot used to select the committee.
// A key registered or rotated after that boundary is not visible until a later
// snapshot captures it.
//
// poolKeyHashes names exactly the epoch's committee members (the
// stake-coverage prefix ComputeCommittee already selected from the
// snapshot committeeAndParamsForEpoch fetched), not every pool in the
// stake distribution: resolveVoterKey never looks up a non-member, so
// verifying keys for pools that cannot make the committee only spends
// pairing work on results that are never read. Implementations must look
// up keys for exactly the given set rather than re-fetching the stake
// distribution themselves -- doing so would duplicate a DB round
// trip on every new-epoch committee computation.
type LeiosKeyProvider interface {
	GetLeiosKeys(
		snapshotEpoch uint64,
		poolKeyHashes []string,
	) (map[string]*lcommon.LeiosKey, error)
}

// EpochProvider supplies epoch information from the ledger.
type EpochProvider interface {
	CurrentEpoch() uint64
	EpochForSlot(slot uint64) (uint64, error)
}

// SlotProvider supplies the current slot for the vote acceptance window:
// the wall-clock slot when the slot clock is available, otherwise the
// chain tip slot. *ledger.LedgerState satisfies this directly via
// CurrentOrTipSlot. A node that is far behind the network sees only its
// tip slot and rejects live votes as too far in the future; that is
// acceptable, since votes are unusable to a syncing node and expire from
// peers' stores before it catches up.
type SlotProvider interface {
	CurrentOrTipSlot() uint64
}

// SlotTimeProvider resolves the wall-clock onset of a slot. CIP-164 local
// voting uses wall-clock protocol durations rather than slot offsets.
type SlotTimeProvider interface {
	SlotToTime(slot uint64) (time.Time, error)
}

// CommitteeParamsProvider supplies the committee size and the quorum
// threshold, which are read from different epochs: membership is frozen with
// the stake snapshot, while the quorum is the protocol parameter in force in
// the epoch a certificate or vote belongs to.
type CommitteeParamsProvider interface {
	// LeiosCommitteeSize returns the committee size captured by the mark
	// snapshot used for the requested snapshot epoch.
	LeiosCommitteeSize(snapshotEpoch uint64) (committeeSize uint16, err error)
	// LeiosQuorumThreshold returns the quorum stake threshold of the
	// protocol parameters in force in epoch.
	LeiosQuorumThreshold(epoch uint64) (tau *big.Rat, err error)
}

// VotingParamsProvider supplies the wall-clock voting periods captured by the
// protocol parameters for an announcing RB's epoch.
type VotingParamsProvider interface {
	LeiosVotingParameters(
		epoch uint64,
	) (headerPeriod time.Duration, votePeriod time.Duration, err error)
}

// VoteManagerConfig configures a VoteManager.
type VoteManagerConfig struct {
	// LocalVoteSafety reserves signing decisions outside rollbackable state.
	// Nil is the private in-memory test seam.
	LocalVoteSafety      LocalVoteSafetyStore
	Logger               *slog.Logger
	EventBus             *event.EventBus
	StakeProvider        StakeDistributionProvider
	EpochProvider        EpochProvider
	ParamsProvider       CommitteeParamsProvider
	VotingParamsProvider VotingParamsProvider
	// KeyProvider is required and supplies on-chain registered BLS keys.
	// A key absent from its proof-verified result is a keyless seat.
	KeyProvider LeiosKeyProvider
	// PQVoteAlg selects post-quantum votes: when non-zero, votes are
	// signatures of this scheme and a certificate lists them. Zero keeps
	// BLS votes with one aggregated signature.
	PQVoteAlg pqcrypto.AlgID
	// KeyProofDomain selects the single domain under which registered key
	// proofs of possession are verified. The zero value is the IETF BLS_POP
	// domain.
	KeyProofDomain lcommon.DijkstraBlsProofDomain
	// SlotProvider is required and supplies the current slot for vote admission.
	// For local vote emission it must also implement SlotTimeProvider, and
	// VotingParamsProvider must supply the configured wall-clock periods.
	SlotProvider SlotProvider
	PromRegistry prometheus.Registerer
	// CertifyByDeadlineSlots is the offset after an EB's produce slot at
	// which a relayed vote can no longer contribute to a usable certificate.
	// Zero falls back to DefaultPipelineTiming().CertifyByDeadlineSlots.
	CertifyByDeadlineSlots uint64
	// CertificationGap is PipelineManagerConfig.CertificationGap: the
	// deadline above is moved out to stay past it.
	CertificationGap func(announcingSlot uint64) (uint64, error)
}

// resolvedVote is a vote resolved to the election it counts in: the
// election slot and the endorser block voted for. A CIP-0164 vote names only
// its announcing ranking block, so both come from that block's announcement;
// a legacy vote carries them itself. Votes are deduplicated and tallied by
// these fields.
type resolvedVote struct {
	slotNo    uint64
	ebHash    lcommon.Blake2b256
	voterId   uint64
	signature []byte
}

// voteVerificationReservation is one vote id's in-flight signature
// verification: the endorser block it names, for the equivocation check, and
// the connection and time its verification budget was admitted, so a vote
// that verifies can return that connection's per-peer unit.
type voteVerificationReservation struct {
	ebHash     lcommon.Blake2b256
	connKey    string
	admittedAt time.Time
}

// storedVote is one retained vote with its serving metadata. wire and raw
// hold the CIP-0164 form served over leios-votes and leios-fetch; raw is nil
// for a legacy vote, which has no announcing ranking block to name and whose
// signature does not cover one, so it is tallied but never served.
type storedVote struct {
	vote             resolvedVote
	wire             lcommon.LeiosVote
	raw              cbor.RawMessage
	originConn       string // empty for locally emitted votes
	announcingRbHash lcommon.Blake2b256
	verified         bool
	seq              uint64
	epoch            uint64
	insertedAt       time.Time
}

// voteRecord is the authoritative dedup and tally-accounting entry for
// one accepted (slot, voter) vote id. Records are decoupled from the
// size-capped serving store (votesById/voteLog): serving entries may be
// evicted to bound raw-CBOR memory, but the record keeps the vote's
// stake from being re-counted into a still-live tally and keeps
// first-wins equivocation detection durable. Invariants:
//   - votesById is a subset of voteRecords (as id sets): records are
//     pruned by the same-or-looser predicates in the same critical
//     sections, and size eviction only shrinks the serving store.
//   - a record's tally always has lastUpdated >= the record's
//     insertedAt, so TTL pruning can drop a record only once its tally
//     is gone (see pruneExpiredLocked).
//   - every tally is created together with a record, so
//     len(tallies) <= len(voteRecords) and voteRecordMaxEntries bounds
//     both maps.
type voteRecord struct {
	ebHash           lcommon.Blake2b256
	announcingRbHash lcommon.Blake2b256
	epoch            uint64
	insertedAt       time.Time
}

// tallyKey identifies the vote tally for one endorser block.
type tallyKey struct {
	slotNo           uint64
	ebHash           lcommon.Blake2b256
	announcingRbHash lcommon.Blake2b256
}

type announcementRecord struct {
	slot  uint64
	epoch uint64
	// issuer is the announcing header's pool, or zero when it was armed
	// through ObserveAnnouncement, which carries none.
	issuer    lcommon.PoolKeyHash
	ebHash    lcommon.Blake2b256
	seenAt    time.Time
	arrivedAt time.Time
	// arrivalAuthenticated is whether arrivedAt is the arrival of a header
	// whose cryptography this node verified: chain header admission, block
	// application, or an authenticated arrival stamp. It is false for a time
	// ObserveAnnouncement supplied, which carries no proof of the header.
	// Only an authenticated arrival outlives a discard; see
	// retainDiscardedArrivalLocked.
	arrivalAuthenticated bool
	// headerSeq is the chain-mutation sequence number of the header
	// admission that armed this announcement, or zero when it was armed
	// from the apply-path backstop rather than the ordered header stream.
	// It is what lets handleRollback tell state belonging to the chain
	// this rollback abandons from state belonging to the chain that
	// replaced it. Never decreases: re-observing the same announcing
	// ranking block keeps the highest sequence seen.
	headerSeq uint64
}

// observedRbKey identifies one Praos election: a slot and the pool that
// issued a header for it. A second distinct header under the same key is RB
// equivocation; a header from another pool in the same slot is not.
type observedRbKey struct {
	slot   uint64
	issuer lcommon.PoolKeyHash
}

type observedRbRecord struct {
	rbHash lcommon.Blake2b256
	epoch  uint64
}

type readyAnnouncement struct {
	rbHash lcommon.Blake2b256
	record announcementRecord
}

// votingConfigurationSnapshot is what a local vote was decided under. insertVote
// commits the vote only if all of it still holds under mu, and records in
// rejection why it did not.
type votingConfigurationSnapshot struct {
	generation uint64
	pool       []byte
	key        *VoteSigningKey
	// keySet marks a vote decided under ConfigureVotingKeys: generation is
	// then the key set's generation, pool is unused, and the commit requires
	// key to still be in the set.
	keySet bool
	// lifecycle is the manager lifecycle the vote belongs to; Stop advances
	// it, so a vote decided before Stop never commits after it.
	lifecycle uint64
	// deadline is the end of the CIP-164 vote period.
	deadline time.Time
	// rejection is set by insertVote to the not-emitted reason when the
	// vote is refused for one of the conditions above.
	rejection string
}

type pendingPrototypeVote struct {
	connKey string
	vote    lcommon.LeiosPrototypeVote
	seenAt  time.Time
}

type acquiredEbRecord struct {
	slot   uint64
	epoch  uint64
	seenAt time.Time
}

type validatedAnnouncementRecord struct {
	ebHash lcommon.Blake2b256
	seenAt time.Time
}

// announcementArrivalRecord is the earliest time an authenticated
// ranking-block header reached this node while the chain has no armed
// announcement for it: either a reception outside the chain's header stream
// (see ObserveAnnouncementArrival), or the arrival of an announcement the
// chain discarded (see retainDiscardedArrivalLocked). It is kept until the
// chain arms the announcement it carries, or until it expires.
type announcementArrivalRecord struct {
	ebHash    lcommon.Blake2b256
	arrivedAt time.Time
	seenAt    time.Time
}

// maxPendingPrototypeCandidatesPerVoter bounds alternate signatures retained
// while an announcing ranking block is unknown. More than one candidate is
// required because signatures cannot be verified until the announcement maps
// the vote to an epoch committee; retaining only the first lets a forged vote
// suppress the real voter's later valid vote.
const maxPendingPrototypeCandidatesPerVoter = 4

// ebTally accumulates vote stake for one endorser block. observedStake
// counts every membership-valid, deduplicated vote; verifiedStake counts
// only signature-verified votes. Certificates are built exclusively from
// verified votes.
type ebTally struct {
	epoch                uint64
	observedStake        uint64
	verifiedStake        uint64
	verifiedVotes        []VerifiedVote
	certBuilt            bool
	observedQuorumLogged bool
	lastUpdated          time.Time
}

// epochEntry memoizes the committee, quorum threshold, and resolved,
// PoP-verified on-chain voter keys for an epoch. tau is the epoch's own
// quorum threshold, not the snapshot's. onChainKeys holds only
// keys whose proof verified under the manager's KeyProofDomain; a member
// absent from it has no usable on-chain key for the epoch and is keyless.
//
// tauFinal records that the entry was built once the epoch had begun, when its
// parameters were enacted. An entry built for a future epoch carries the
// threshold in force before enactment and is never memoized, so every memoized
// entry is final.
type epochEntry struct {
	committee   *Committee
	tau         *big.Rat
	tauFinal    bool
	onChainKeys map[string]*bls12381.G2Affine
	// onChainPQKeys holds the same for a post-quantum network: proof-verified
	// public key objects. Exactly one of the two maps is used, by scheme.
	onChainPQKeys map[string][]byte
}

// voterKey is a committee member's proof-verified registered voting key, a
// BLS point or a post-quantum public key object by the network's scheme.
type voterKey struct {
	bls *bls12381.G2Affine
	pq  []byte
}

// matches reports whether key is the secret of this registered key.
func (k voterKey) matches(key *VoteSigningKey) bool {
	if key.IsPQ() {
		return k.pq != nil && bytes.Equal(k.pq, key.PublicKeyBytes())
	}
	return k.bls != nil && k.bls.Equal(key.PublicKey())
}

// identity returns the bytes that name the key, for matching a configured
// key to a seat.
func (k voterKey) identity() []byte {
	if k.pq != nil {
		return k.pq
	}
	raw := k.bls.Bytes()
	return raw[:]
}

// verify checks a vote signature over msg.
func (k voterKey) verify(msg, sig []byte) error {
	if k.pq != nil {
		return VerifyPQVoteSignature(k.pq, msg, sig)
	}
	return VerifyVoteSignature(k.bls, msg, sig)
}

// committeeComputation is one epoch's in-flight committee computation. Waiters park
// on done and read result once it closes; the close is the happens-before edge
// that makes result safe to read without the manager lock.
//
// There is one unbuffered done channel per epoch, not one channel per waiter;
// completeCommitteeComputation closes it once for every waiter.
type committeeComputation struct {
	done   chan struct{}
	result committeeResult
}

type committeeResult struct {
	entry *epochEntry
	err   error
}

// committeeResult carries a committee computation's outcome directly to the
// callers waiting on it, rather than having each of them re-read m.committees
// after waking. Exactly one of entry/err is meaningful.

// VoteManager collects, validates, serves, and emits Leios votes. It
// memoizes per-epoch voting committees from stake snapshots, tallies vote
// stake per endorser block, and builds a certificate when verified votes
// meet the stake quorum. Raw votes live in a TTL- and size-bounded memory
// store, dedup/tally accounting is pruned with tallies (see voteRecord), and
// committees are recomputed on demand. Configured LocalVoteSafetyStore
// retains authoritative local signing decisions outside rollbackable state.
type VoteManager struct {
	localVoteSafety        LocalVoteSafetyStore
	localVoteReservationMu sync.Mutex
	logger                 *slog.Logger
	eventBus               *event.EventBus
	stakeProvider          StakeDistributionProvider
	epochProvider          EpochProvider
	paramsProvider         CommitteeParamsProvider
	votingParamsProvider   VotingParamsProvider
	keyProvider            LeiosKeyProvider
	keyProofDomain         lcommon.DijkstraBlsProofDomain
	pqVoteAlg              pqcrypto.AlgID
	slotProvider           SlotProvider
	// certifyByDeadlineSlots is the past bound for peer vote acceptance.
	// Relayed votes remain useful after local vote production closes, while
	// the pipeline can still build and accept a certificate.
	certifyByDeadlineSlots uint64
	certificationGap       func(uint64) (uint64, error)
	metrics                *voteManagerMetrics
	// scheduledVotes holds the timer of each announcement waiting for its
	// vote window to open, guarded by mu. A timer fires at most once, and
	// only while its entry is still present, so stopping clears the map.
	scheduledVotes map[lcommon.Blake2b256]scheduledVote
	// voteWindows holds the window-end accounting of each announcement armed
	// while its vote window was open, guarded by mu; see voteWindowRecord.
	// Bounded by voteWindowMaxEntries and pruned with voteStoreTTL.
	voteWindows               map[lcommon.Blake2b256]*voteWindowRecord
	nextVoteTimer             uint64
	voteVerificationBudget    *ratewindow.FixedWindow
	voteVerificationsInFlight map[lcommon.LeiosVoteId]voteVerificationReservation
	// keylessSeatDrops remembers (slot, voter) ids whose vote was dropped
	// because the seat has no verified key. Such votes are never stored, so
	// without this a repeated copy would pass the dedup check and spend the
	// shared verification budget every time. Bounded by the vote record
	// capacity and TTL; protected by mu.
	keylessSeatDrops  map[lcommon.LeiosVoteId]time.Time
	voteInvalidBudget *ratewindow.FixedWindow

	mu sync.Mutex
	// localEmissionMu keeps activation replay ahead of ordinary local emission
	// without blocking rollback while a signature is being prepared.
	localEmissionMu sync.Mutex
	// prototypeEmissionMu linearizes local vote commit/publication with
	// rollback pruning. This avoids holding mu while publishing an EventBus
	// event, whose subscribers are outside the manager's lock hierarchy.
	prototypeEmissionMu sync.Mutex
	running             bool
	stopping            bool
	// lifecycle advances on every stop. Local emission captures it where it
	// decides to vote, and a vote whose lifecycle has ended is not committed:
	// a check of running alone would accept it after a later Start.
	lifecycle uint64
	cancel    context.CancelFunc
	loopWg    sync.WaitGroup
	subs      []managerSubscription

	committees map[uint64]*epochEntry
	// committeeInFlight coalesces concurrent computation of one epoch's
	// committee: the presence of an epoch key means some caller has claimed
	// the computation, and its committeeComputation carries the one
	// completion channel every waiter for that epoch parks on. The entry is
	// deleted and that channel closed by completeCommitteeComputation -- on
	// success, on error, and on panic unwind alike -- after which each waiter
	// reads the result inline rather than re-reading the memo. Bounded by
	// committeeInFlightMaxEpochs.
	committeeInFlight map[uint64]*committeeComputation
	// committeeStopCh releases committeeInFlight waiters at shutdown so one
	// cannot stay parked on a leader blocked in a provider call. Closed by
	// stopLocked and recreated by Start, like wakeCh.
	committeeStopCh chan struct{}
	// votingRoundFloor survives rollback: observing a newer round makes older
	// rounds obsolete even when no vote was emitted for the newer one.
	votingRoundFloor  uint64
	votingRoundCtx    context.Context
	votingRoundCancel context.CancelFunc

	// committeeGeneration is bumped by handleRollback when it clears the
	// committee memo, and by stopLocked. A computation records the generation
	// it started under and is not installed if the generation has moved on,
	// so neither a rollback's invalidation nor a lifecycle boundary can be
	// undone by an in-flight computation landing afterwards -- the rollback
	// case derived from a pre-rollback stake snapshot, the stop case from the
	// stopped lifecycle's providers.
	committeeGeneration    uint64
	votesById              map[lcommon.LeiosVoteId]*storedVote
	voteLog                []*storedVote // ascending seq order
	voteRecords            map[lcommon.LeiosVoteId]voteRecord
	nextSeq                uint64
	cursors                map[string]uint64 // connection key -> next seq to serve
	wakeCh                 chan struct{}     // closed and replaced on every insert
	tallies                map[tallyKey]*ebTally
	announcements          map[lcommon.Blake2b256]announcementRecord
	equivocatingRbs        map[observedRbKey]uint64
	observedRbs            map[observedRbKey]observedRbRecord
	latestRbSlot           uint64
	latestRbHash           lcommon.Blake2b256 // see recordLatestRb
	latestRbSeq            uint64
	acquiredEbs            map[lcommon.Blake2b256]acquiredEbRecord
	validatedAnnouncements map[lcommon.Blake2b256]validatedAnnouncementRecord
	announcementArrivals   map[lcommon.Blake2b256]announcementArrivalRecord
	votedAnnouncements     map[lcommon.Blake2b256]struct{}
	// Local signing history survives rollback and TTL pruning within this
	// manager instance. Keeping only its newest emitted election bounds it
	// to that committee's seats.
	lastLocalVote *localVoteHistory
	pendingVotes  map[lcommon.Blake2b256]map[uint64][]pendingPrototypeVote
	// pendingVoteCount is the sum of all pending candidate slices;
	// pendingVoteCountByConn partitions that same total by origin connection.
	// Every admission and removal must update both counters together.
	pendingVoteCount       int
	pendingVoteCountByConn map[string]int

	votingKeys           []*VoteSigningKey
	votingKeysGeneration uint64
	votingPool           []byte // local pool key hash; nil disables voting
	votingKey            *VoteSigningKey
	// deferredVotingPool/deferredVotingKey retain an operator-configured
	// signing key while the authoritative historical on-chain key snapshot is
	// not available locally yet. They never participate in vote emission;
	// retryDeferredVoting promotes them to votingPool/votingKey only after the
	// key provider returns a PoP-verified matching public key.
	deferredVotingPool []byte
	deferredVotingKey  *VoteSigningKey
	// deferredVotingAuthorized records that the current deferred generation's
	// key matched its on-chain registration. Only replay preparation, not
	// authorization, remains pending while this is true.
	deferredVotingAuthorized bool
	// votingLookupGeneration orders provider lookups for the deferred
	// configuration. Every initial lookup or retry receives a generation when
	// it starts; only the newest generation may change voting state.
	votingLookupGeneration uint64
}

type managerSubscription struct {
	eventType event.EventType
	id        event.EventSubscriberId
}

// NewVoteManager creates a vote manager.
func NewVoteManager(cfg VoteManagerConfig) (*VoteManager, error) {
	if cfg.EventBus == nil {
		return nil, errors.New("leios vote manager: nil event bus")
	}
	if cfg.StakeProvider == nil {
		return nil, errors.New("leios vote manager: nil stake provider")
	}
	if cfg.EpochProvider == nil {
		return nil, errors.New("leios vote manager: nil epoch provider")
	}
	if cfg.ParamsProvider == nil {
		return nil, errors.New("leios vote manager: nil params provider")
	}
	if cfg.KeyProvider == nil {
		return nil, errors.New("leios vote manager: nil key provider")
	}
	if cfg.SlotProvider == nil {
		return nil, errors.New("leios vote manager: nil slot provider")
	}
	if _, err := keyProofDST(cfg.KeyProofDomain); err != nil {
		return nil, fmt.Errorf("leios vote manager: %w", err)
	}
	if cfg.PQVoteAlg != 0 && cfg.PQVoteAlg != pqcrypto.AlgFNDSA512 {
		return nil, fmt.Errorf(
			"leios vote manager: unsupported post-quantum vote scheme %s",
			cfg.PQVoteAlg,
		)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	certifyByDeadlineSlots := cfg.CertifyByDeadlineSlots
	if certifyByDeadlineSlots == 0 {
		certifyByDeadlineSlots = DefaultPipelineTiming().CertifyByDeadlineSlots
	}
	m := &VoteManager{
		localVoteSafety:        cfg.LocalVoteSafety,
		logger:                 logger.With("component", "leios"),
		eventBus:               cfg.EventBus,
		stakeProvider:          cfg.StakeProvider,
		epochProvider:          cfg.EpochProvider,
		paramsProvider:         cfg.ParamsProvider,
		votingParamsProvider:   cfg.VotingParamsProvider,
		keyProvider:            cfg.KeyProvider,
		keyProofDomain:         cfg.KeyProofDomain,
		pqVoteAlg:              cfg.PQVoteAlg,
		slotProvider:           cfg.SlotProvider,
		scheduledVotes:         make(map[lcommon.Blake2b256]scheduledVote),
		voteWindows:            make(map[lcommon.Blake2b256]*voteWindowRecord),
		certifyByDeadlineSlots: certifyByDeadlineSlots,
		certificationGap:       cfg.CertificationGap,
		committees:             make(map[uint64]*epochEntry),
		committeeInFlight:      make(map[uint64]*committeeComputation),
		committeeStopCh:        make(chan struct{}),
		votesById:              make(map[lcommon.LeiosVoteId]*storedVote),
		voteLog:                make([]*storedVote, 0),
		voteRecords:            make(map[lcommon.LeiosVoteId]voteRecord),
		cursors:                make(map[string]uint64),
		wakeCh:                 make(chan struct{}),
		tallies:                make(map[tallyKey]*ebTally),
		announcements:          make(map[lcommon.Blake2b256]announcementRecord),
		equivocatingRbs:        make(map[observedRbKey]uint64),
		observedRbs:            make(map[observedRbKey]observedRbRecord),
		acquiredEbs:            make(map[lcommon.Blake2b256]acquiredEbRecord),
		validatedAnnouncements: make(
			map[lcommon.Blake2b256]validatedAnnouncementRecord,
		),
		announcementArrivals: make(
			map[lcommon.Blake2b256]announcementArrivalRecord,
		),
		votedAnnouncements: make(map[lcommon.Blake2b256]struct{}),
		pendingVotes: make(
			map[lcommon.Blake2b256]map[uint64][]pendingPrototypeVote,
		),
		pendingVoteCountByConn: make(map[string]int),
		voteVerificationBudget: ratewindow.NewFixedWindow(
			voteVerificationWindow,
			voteVerificationMaxPerPeer,
			voteVerificationMaxProcess,
			voteVerificationMaxPeers,
		),
		keylessSeatDrops: make(map[lcommon.LeiosVoteId]time.Time),
		voteVerificationsInFlight: make(
			map[lcommon.LeiosVoteId]voteVerificationReservation,
		),
		voteInvalidBudget: ratewindow.NewFixedWindow(
			voteVerificationWindow,
			0,
			0,
			voteVerificationMaxPeers,
		),
	}
	if cfg.PromRegistry != nil {
		m.metrics = initVoteManagerMetrics(cfg.PromRegistry)
	}
	return m, nil
}

// Start subscribes to epoch transition and chain update events.
func (m *VoteManager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.running {
		return nil
	}
	if m.stopping {
		return errors.New(
			"leios vote manager: Stop in progress, cannot Start",
		)
	}
	if ctx == nil {
		return errors.New("leios vote manager: nil context")
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf(
			"leios vote manager: parent context already done: %w",
			err,
		)
	}
	childCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.running = true
	m.wakeCh = make(chan struct{})
	m.committeeStopCh = make(chan struct{})

	epochSubId, epochCh := m.eventBus.Subscribe(
		event.EpochTransitionEventType,
	)
	chainSubId, chainCh := m.eventBus.Subscribe(chain.ChainUpdateEventType)
	headerSubId, headerCh := m.subscribeHeaderStream()
	m.subs = []managerSubscription{
		{eventType: event.EpochTransitionEventType, id: epochSubId},
		{eventType: chain.ChainUpdateEventType, id: chainSubId},
		{eventType: chain.ChainHeaderEventType, id: headerSubId},
	}
	m.loopWg.Go(func() {
		m.eventLoop(childCtx, epochCh, chainCh, headerCh)
		// If the loop exits because the parent context was cancelled
		// (not via Stop), reset running and unsubscribe so Start can
		// be called again without leaking a stale subscriber.
		m.mu.Lock()
		if !m.stopping {
			m.stopLocked()
		}
		m.mu.Unlock()
	})
	m.logger.Info("leios vote manager started")
	return nil
}

// stopLocked tears down running state. Callers must hold m.mu.
func (m *VoteManager) stopLocked() {
	if !m.running {
		return
	}
	m.running = false
	m.cancelVotingRoundLocked()
	m.lifecycle++
	for _, v := range m.scheduledVotes {
		v.timer.Stop()
	}
	m.scheduledVotes = make(map[lcommon.Blake2b256]scheduledVote)
	m.stopVoteWindowsLocked()
	if m.cancel != nil {
		m.cancel()
		m.cancel = nil
	}
	for _, sub := range m.subs {
		m.eventBus.Unsubscribe(sub.eventType, sub.id)
	}
	m.subs = nil
	// Wake any blocked NextVotes callers so they observe the stop
	close(m.wakeCh)
	// Release anyone waiting on another caller's in-flight committee
	// computation. The leader may be blocked inside the stake or key
	// provider on a read with no deadline, and a waiter must not hold a
	// protocol worker there past shutdown.
	close(m.committeeStopCh)
	// Drop the claims too. A leader blocked in a provider outlives this
	// Stop, and leaving its claim in the map would let a caller in the NEXT
	// lifecycle join the previous lifecycle's computation and park on the
	// fresh stop channel until that leader returned -- or forever, if it
	// never does. The leader still completes and still closes its own call.
	m.committeeInFlight = make(map[uint64]*committeeComputation)
	// Advance the generation for the same reason the rollback path does:
	// clearing the claim stops a NEW caller joining the old leader, but not
	// the old leader from installing. That result was derived under the
	// stopped lifecycle's providers and configuration, and must not become
	// the next lifecycle's memoized committee.
	m.committeeGeneration++
}

// Stop stops the vote manager, drains local signing-state reservations,
// and unblocks any NextVotes waiters.
func (m *VoteManager) Stop() error {
	m.mu.Lock()
	if !m.running {
		m.mu.Unlock()
		m.drainLocalVoteReservations()
		return nil
	}
	m.stopping = true
	m.stopLocked()
	m.mu.Unlock()
	m.drainLocalVoteReservations()

	// Wait outside the lock so the event loop's cleanup path can
	// re-acquire it.
	m.loopWg.Wait()

	m.mu.Lock()
	m.stopping = false
	m.mu.Unlock()
	m.logger.Info("leios vote manager stopped")
	return nil
}

// EnableVoting enables local vote emission for the given pool using the
// given signing key. Votes are emitted for endorser blocks observed while
// the pool is a member of the epoch's committee; enabling voting itself,
// however, does not require current committee membership (see
// resolveOnChainKeyForPool) -- a pool not selected this epoch must still
// be able to get ready for an epoch that does select it.
func (m *VoteManager) EnableVoting(
	poolKeyHash lcommon.PoolKeyHash,
	key *VoteSigningKey,
) error {
	if key == nil {
		return errors.New("nil leios vote signing key")
	}
	// Check the current registration again in case an epoch transition
	// rotated the key since ValidateVotingKey.
	onChain, onChainKnown, err := m.resolveOnChainKeyForPool(poolKeyHash[:])
	if err != nil {
		return fmt.Errorf(
			"resolve on-chain leios key for pool %s: %w",
			poolKeyHash.String(),
			err,
		)
	}
	if !onChainKnown {
		return fmt.Errorf(
			"no usable on-chain leios voting key for pool %s",
			poolKeyHash.String(),
		)
	}
	if !onChain.matches(key) {
		return fmt.Errorf(
			"configured leios voting key does not match the on-chain registered key for pool %s",
			poolKeyHash.String(),
		)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.votingPool = slices.Clone(poolKeyHash[:])
	m.votingKey = key
	m.clearVotingKeysLocked()
	return nil
}

// ConfigureVotingKeys replaces the set of signing keys the node votes with,
// as the reference node does for a key file holding several envelopes. Unlike
// ConfigureVoting, no key is bound to a pool: at each announcement every key
// is matched against the epoch's resolved committee keys and votes at the
// smallest seat that holds it, so a rotation pair keeps a pool voting through
// the epoch in which its registered key changes, and a bundle of many pools'
// keys votes for every seat it covers. A key that holds no seat casts
// nothing. A nil or empty slice stops key-set voting.
//
// A non-empty key set supersedes any pool-bound configuration made by
// ConfigureVoting or EnableVoting, and those supersede a key set: the latest
// configuration is the only one in force.
//
// Announcements that were ready before the call are replayed, as they are when
// ConfigureVoting activates a deferred key.
func (m *VoteManager) ConfigureVotingKeys(keys []*VoteSigningKey) error {
	unique := make([]*VoteSigningKey, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for i, key := range keys {
		if key == nil {
			return fmt.Errorf("nil leios vote signing key at index %d", i)
		}
		id := string(key.PublicKeyBytes())
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, key)
	}

	m.localEmissionMu.Lock()
	defer m.localEmissionMu.Unlock()
	m.mu.Lock()
	m.votingKeys = unique
	m.votingKeysGeneration++
	if len(unique) > 0 {
		m.clearPoolBoundVotingLocked()
	}
	var ready []readyAnnouncement
	lifecycle := m.lifecycle
	if len(unique) > 0 {
		ready = m.readyAnnouncementsForEpochLocked(
			m.epochProvider.CurrentEpoch(),
		)
	}
	m.mu.Unlock()

	sort.Slice(ready, func(i, j int) bool {
		if ready[i].record.slot != ready[j].record.slot {
			return ready[i].record.slot < ready[j].record.slot
		}
		return slices.Compare(ready[i].rbHash[:], ready[j].rbHash[:]) < 0
	})
	for _, item := range ready {
		m.emitPrototypeVoteLocked(item.rbHash, item.record, lifecycle)
	}
	return nil
}

// VotingKeyCount returns how many distinct keys ConfigureVotingKeys holds.
func (m *VoteManager) VotingKeyCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.votingKeys)
}

// clearPoolBoundVotingLocked drops the ConfigureVoting state, including a
// deferred configuration, and supersedes lookups still in flight. It requires
// m.mu.
func (m *VoteManager) clearPoolBoundVotingLocked() {
	m.votingPool = nil
	m.votingKey = nil
	m.deferredVotingPool = nil
	m.deferredVotingKey = nil
	m.deferredVotingAuthorized = false
	m.votingLookupGeneration++
}

// clearVotingKeysLocked drops the ConfigureVotingKeys set. It requires m.mu.
func (m *VoteManager) clearVotingKeysLocked() {
	m.votingKeys = nil
	m.votingKeysGeneration++
}

// ConfigureVoting configures local vote emission for a pool. Production
// composition calls this during startup, when a node may still be behind the
// snapshot containing its pool's on-chain Leios key registration. In that
// case the signing key is retained only as deferred configuration and voting
// remains disabled until an epoch transition makes a matching, PoP-verified
// key resolvable. A key that is already resolvable but mismatches remains a
// hard configuration error.
//
// The returned status distinguishes immediate activation, an on-chain key that
// is not visible yet, a retryable activation-preparation failure, and a request
// superseded by a newer configuration or retry.
func (m *VoteManager) ConfigureVoting(
	poolKeyHash lcommon.PoolKeyHash,
	key *VoteSigningKey,
) (VotingConfigurationStatus, error) {
	if key == nil {
		return VotingConfigurationFailed,
			errors.New("nil leios vote signing key")
	}
	m.mu.Lock()
	m.clearVotingKeysLocked()
	m.votingPool = nil
	m.votingKey = nil
	m.deferredVotingPool = slices.Clone(poolKeyHash[:])
	m.deferredVotingKey = key
	m.deferredVotingAuthorized = false
	m.votingLookupGeneration++
	lookupGeneration := m.votingLookupGeneration
	m.mu.Unlock()

	currentEpoch := m.epochProvider.CurrentEpoch()
	registered, ok, err := m.resolveOnChainKeyForPoolAtEpoch(
		poolKeyHash[:],
		currentEpoch,
	)
	m.localEmissionMu.Lock()
	defer m.localEmissionMu.Unlock()

	if err != nil {
		if !m.clearDeferredVoting(
			poolKeyHash[:],
			key,
			lookupGeneration,
		) {
			return m.currentVotingConfigurationStatus(
				poolKeyHash[:],
				key,
				lookupGeneration,
			), nil
		}
		return VotingConfigurationFailed, fmt.Errorf(
			"resolve on-chain leios key for pool %s: %w",
			poolKeyHash.String(),
			err,
		)
	}
	if !ok {
		if !m.isCurrentVotingLookup(
			poolKeyHash[:],
			key,
			lookupGeneration,
		) {
			return m.currentVotingConfigurationStatus(
				poolKeyHash[:],
				key,
				lookupGeneration,
			), nil
		}
		return VotingConfigurationAwaitingKey, nil
	}
	if !registered.matches(key) {
		if !m.clearDeferredVoting(
			poolKeyHash[:],
			key,
			lookupGeneration,
		) {
			return m.currentVotingConfigurationStatus(
				poolKeyHash[:],
				key,
				lookupGeneration,
			), nil
		}
		return VotingConfigurationFailed, fmt.Errorf(
			"configured leios voting key does not match the on-chain registered key for pool %s",
			poolKeyHash.String(),
		)
	}
	enabled, err := m.activateDeferredVotingLocked(
		poolKeyHash[:],
		key,
		currentEpoch,
		lookupGeneration,
	)
	if err != nil {
		status := m.currentVotingConfigurationStatus(
			poolKeyHash[:],
			key,
			lookupGeneration,
		)
		m.logger.Error(
			"cannot prepare leios voting activation; voting remains disabled",
			"pool",
			poolKeyHash.String(),
			"error",
			err,
		)
		return status, nil
	}
	if !enabled {
		return m.currentVotingConfigurationStatus(
			poolKeyHash[:],
			key,
			lookupGeneration,
		), nil
	}
	return VotingConfigurationEnabled, nil
}

func (m *VoteManager) clearDeferredVoting(
	poolKeyHash []byte,
	key *VoteSigningKey,
	lookupGeneration uint64,
) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.votingLookupGeneration == lookupGeneration &&
		m.deferredVotingKey == key &&
		slices.Equal(m.deferredVotingPool, poolKeyHash) {
		m.deferredVotingPool = nil
		m.deferredVotingKey = nil
		m.deferredVotingAuthorized = false
		return true
	}
	return false
}

func (m *VoteManager) isCurrentVotingLookup(
	poolKeyHash []byte,
	key *VoteSigningKey,
	lookupGeneration uint64,
) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.votingLookupGeneration == lookupGeneration &&
		m.deferredVotingKey == key &&
		slices.Equal(m.deferredVotingPool, poolKeyHash)
}

func (m *VoteManager) currentVotingConfigurationStatus(
	poolKeyHash []byte,
	key *VoteSigningKey,
	lookupGeneration uint64,
) VotingConfigurationStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.votingLookupGeneration != lookupGeneration {
		return VotingConfigurationSuperseded
	}
	if m.votingKey == key && slices.Equal(m.votingPool, poolKeyHash) {
		return VotingConfigurationEnabled
	}
	if m.deferredVotingKey == key &&
		slices.Equal(m.deferredVotingPool, poolKeyHash) {
		if m.deferredVotingAuthorized {
			return VotingConfigurationRetryPending
		}
		return VotingConfigurationAwaitingKey
	}
	return VotingConfigurationSuperseded
}

// activateDeferredVoting promotes a matching deferred configuration and
// replays every ready current-epoch announcement before releasing ordinary
// local emission. Any provider failure needed to prepare that replay leaves
// voting disabled and the deferred configuration intact so a later epoch
// transition can retry the complete activation.
func (m *VoteManager) activateDeferredVoting(
	poolKeyHash []byte,
	key *VoteSigningKey,
	currentEpoch uint64,
	lookupGeneration uint64,
) (bool, error) {
	m.localEmissionMu.Lock()
	defer m.localEmissionMu.Unlock()
	return m.activateDeferredVotingLocked(
		poolKeyHash,
		key,
		currentEpoch,
		lookupGeneration,
	)
}

// activateDeferredVotingLocked requires localEmissionMu to be held.
func (m *VoteManager) activateDeferredVotingLocked(
	poolKeyHash []byte,
	key *VoteSigningKey,
	currentEpoch uint64,
	lookupGeneration uint64,
) (bool, error) {
	replayPrepared := false
	var ready []readyAnnouncement
	var lifecycle uint64
	for {
		m.mu.Lock()
		if m.votingLookupGeneration != lookupGeneration ||
			m.deferredVotingKey != key ||
			!slices.Equal(m.deferredVotingPool, poolKeyHash) {
			enabled := m.votingKey == key &&
				slices.Equal(m.votingPool, poolKeyHash)
			m.mu.Unlock()
			return enabled, nil
		}
		m.deferredVotingAuthorized = true
		ready = m.readyAnnouncementsForEpochLocked(currentEpoch)
		lifecycle = m.lifecycle
		if len(ready) == 0 || replayPrepared {
			m.votingPool = slices.Clone(poolKeyHash)
			m.votingKey = key
			m.mu.Unlock()
			break
		}
		m.mu.Unlock()

		// Resolve and cache every provider-backed input emission will need
		// before exposing the voting key. Failures are deliberately not
		// cached by committeeAndParamsForEpoch, so the complete activation
		// remains retryable.
		if _, err := m.committeeAndParamsForEpoch(currentEpoch); err != nil {
			return false, fmt.Errorf(
				"prepare current-epoch announcement replay: %w",
				err,
			)
		}
		replayPrepared = true
	}

	sort.Slice(ready, func(i, j int) bool {
		if ready[i].record.slot != ready[j].record.slot {
			return ready[i].record.slot < ready[j].record.slot
		}
		return slices.Compare(ready[i].rbHash[:], ready[j].rbHash[:]) < 0
	})
	for _, item := range ready {
		m.emitPrototypeVoteLocked(item.rbHash, item.record, lifecycle)
	}

	m.mu.Lock()
	if m.votingLookupGeneration == lookupGeneration &&
		m.deferredVotingKey == key &&
		slices.Equal(m.deferredVotingPool, poolKeyHash) {
		m.deferredVotingPool = nil
		m.deferredVotingKey = nil
		m.deferredVotingAuthorized = false
	}
	enabled := m.votingKey == key &&
		slices.Equal(m.votingPool, poolKeyHash)
	m.mu.Unlock()
	return enabled, nil
}

func (m *VoteManager) readyAnnouncementsForEpochLocked(
	currentEpoch uint64,
) []readyAnnouncement {
	ready := make([]readyAnnouncement, 0, len(m.announcements))
	for rbHash, record := range m.announcements {
		if record.epoch != currentEpoch {
			continue
		}
		validated, ok := m.validatedAnnouncements[rbHash]
		if !ok || validated.ebHash != record.ebHash {
			continue
		}
		if _, voted := m.votedAnnouncements[rbHash]; voted {
			continue
		}
		ready = append(ready, readyAnnouncement{
			rbHash: rbHash,
			record: record,
		})
	}
	return ready
}

// retryDeferredVoting rechecks deferred startup configuration after an epoch
// transition. Historical Leios keys are frozen into epoch snapshots, so these
// boundaries are the only chain updates that can make an unavailable key
// resolvable. Provider failures, invalid proofs, and mismatches leave voting
// disabled and retain the configuration for a later snapshot.
func (m *VoteManager) retryDeferredVoting(currentEpoch uint64) {
	m.mu.Lock()
	pool := slices.Clone(m.deferredVotingPool)
	key := m.deferredVotingKey
	if len(pool) == 0 || key == nil {
		m.mu.Unlock()
		return
	}
	m.votingLookupGeneration++
	lookupGeneration := m.votingLookupGeneration
	m.deferredVotingAuthorized = false
	if m.votingKey == key && slices.Equal(m.votingPool, pool) {
		m.votingPool = nil
		m.votingKey = nil
	}
	m.mu.Unlock()

	registered, ok, err := m.resolveOnChainKeyForPoolAtEpoch(
		pool,
		currentEpoch,
	)
	if !m.isCurrentVotingLookup(pool, key, lookupGeneration) {
		return
	}
	if err != nil {
		m.logger.Error(
			"cannot resolve deferred leios voting key; voting remains disabled",
			"pool", hex.EncodeToString(pool),
			"error", err,
		)
		return
	}
	if !ok {
		m.logger.Debug(
			"deferred leios voting key is not available in the on-chain snapshot; voting remains disabled",
			"pool",
			hex.EncodeToString(pool),
		)
		return
	}
	if !registered.matches(key) {
		m.logger.Error(
			"configured leios voting key does not match the on-chain registered key; voting remains disabled",
			"pool",
			hex.EncodeToString(pool),
		)
		return
	}

	enabled, err := m.activateDeferredVoting(
		pool,
		key,
		currentEpoch,
		lookupGeneration,
	)
	if err != nil {
		m.logger.Error(
			"cannot replay deferred leios voting announcements; voting remains disabled",
			"pool",
			hex.EncodeToString(pool),
			"error",
			err,
		)
		return
	}
	if !enabled {
		return
	}
	m.logger.Info(
		"leios voting enabled after resolving the on-chain registration",
		"pool", hex.EncodeToString(pool),
	)
}

// ValidateVotingKey verifies that an operator-supplied voting key matches a
// proof-verified on-chain registration for the pool.
//
// Deliberately not scoped to the current epoch's committee: resolution
// goes through resolveOnChainKeyForPool, not the epoch-cached (and, since
// this pool may not be a committee member today, potentially empty)
// resolveVoterKey path -- a pool outside this epoch's stake-coverage
// selection must still be able to validate and enable its key ahead of an
// epoch that does select it.
func (m *VoteManager) ValidateVotingKey(
	poolKeyHash lcommon.PoolKeyHash,
	key *VoteSigningKey,
) error {
	if key == nil {
		return errors.New("nil leios vote signing key")
	}
	registered, ok, err := m.resolveOnChainKeyForPool(poolKeyHash[:])
	if err != nil {
		return fmt.Errorf(
			"resolve on-chain leios key for pool %x: %w",
			poolKeyHash.Bytes(),
			err,
		)
	}
	if !ok {
		return fmt.Errorf(
			"no usable on-chain leios voting public key for pool %x",
			poolKeyHash.Bytes(),
		)
	}
	if !registered.matches(key) {
		return fmt.Errorf(
			"configured leios voting key does not match the resolved public key for pool %x",
			poolKeyHash.Bytes(),
		)
	}
	return nil
}

// CommitteeForEpoch returns the memoized voting committee for an epoch,
// computing it from the stake snapshot on first use.
func (m *VoteManager) CommitteeForEpoch(epoch uint64) (*Committee, error) {
	entry, err := m.committeeAndParamsForEpoch(epoch)
	if err != nil {
		return nil, err
	}
	// committeeAndParamsForEpoch returns a nil entry only alongside a
	// non-nil error: computeCommitteeEntry's nil-entry returns are all error
	// returns, and completeCommitteeComputation memoizes an entry only when
	// err is nil. The err check above therefore rules out a nil entry, which
	// nilaway cannot correlate.
	//nolint:nilaway // entry is non-nil whenever err is nil
	return entry.committee, nil
}

// CommitteeSeat is one seat of an epoch's voting committee as served over
// local state query: the seat's share of the active stake, the BLS key that
// votes for it, and the pool holding it.
type CommitteeSeat struct {
	// Weight is the member's stake over the total active stake, the same
	// fraction certificate quorum is measured against.
	Weight *big.Rat
	// PublicKey is the compressed BLS verification key, nil while the seat
	// has no resolved key.
	PublicKey []byte
	// PoolKeyHash is the key hash of the pool holding the seat.
	PoolKeyHash lcommon.PoolKeyHash
}

// CommitteeSeatsForEpoch returns the seats of an epoch's voting committee in
// voter id order, which is the order votes and certificates index.
func (m *VoteManager) CommitteeSeatsForEpoch(
	epoch uint64,
) ([]CommitteeSeat, error) {
	entry, err := m.committeeAndParamsForEpoch(epoch)
	if err != nil {
		return nil, err
	}
	// committeeAndParamsForEpoch returns a nil entry only alongside a non-nil
	// error, as CommitteeForEpoch relies on; the guard keeps a broken
	// invariant an error instead of a nil dereference.
	if entry == nil || entry.committee == nil {
		return nil, errors.New("leios committee unavailable")
	}
	committee := entry.committee
	if committee.TotalActiveStake == 0 {
		return nil, ErrZeroTotalActiveStake
	}
	seats := make([]CommitteeSeat, 0, len(committee.Members))
	for _, member := range committee.Members {
		poolKeyHash, err := lcommon.NewBlake2b224Checked(member.PoolKeyHash)
		if err != nil {
			return nil, fmt.Errorf(
				"leios committee voter %d pool key hash: %w",
				member.VoterId,
				err,
			)
		}
		seat := CommitteeSeat{
			Weight: new(big.Rat).SetFrac(
				new(big.Int).SetUint64(member.Stake),
				new(big.Int).SetUint64(committee.TotalActiveStake),
			),
			PoolKeyHash: poolKeyHash,
		}
		if pub, ok := m.resolveVoterKey(entry, member.PoolKeyHash); ok {
			seat.PublicKey = pub.identity()
		}
		seats = append(seats, seat)
	}
	return seats, nil
}

// KeyProofDomain returns the domain under which registered key proofs are
// verified.
func (m *VoteManager) KeyProofDomain() lcommon.DijkstraBlsProofDomain {
	return m.keyProofDomain
}

// ValidateDijkstraCertificate verifies a Dijkstra certificate against the
// historical committee and keys resolved for epoch, and against the quorum
// threshold of epoch's own protocol parameters. Unlike vote admission,
// block admission is strict: every selected signer must have a verified key.
// A verdict on the certificate wraps ErrInvalidCertificate; an error that does
// not means the committee, its keys, or its threshold could not be resolved.
// The signature is valid when it covers any one of messages.
func (m *VoteManager) ValidateDijkstraCertificate(
	epoch uint64,
	signers []byte,
	aggregatedSignature []byte,
	messages ...[]byte,
) error {
	if len(messages) == 0 {
		return errors.New("no certificate message to verify against")
	}
	entry, err := m.committeeAndParamsForEpoch(epoch)
	if err != nil {
		return fmt.Errorf("resolve Leios committee for epoch %d: %w", epoch, err)
	}
	if err := lcommon.ValidateLeiosSignature(
		"Dijkstra Leios certificate aggregated signature",
		aggregatedSignature,
	); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidCertificate, err)
	}
	if err := lcommon.ValidateLeiosSignerBitfield(signers, entry.committee.Size()); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidCertificate, err)
	}
	if m.metrics != nil {
		started := time.Now()
		defer func() {
			m.metrics.certificateVerifySeconds.Observe(
				time.Since(started).Seconds(),
			)
		}()
	}
	if m.pqVoteAlg != 0 {
		return m.validatePQCertificate(entry, signers, aggregatedSignature, messages)
	}
	var signerStake uint64
	signerPubs := make([]*bls12381.G2Affine, 0, len(entry.committee.Members))
	for _, member := range entry.committee.Members {
		if !lcommon.LeiosSignerBit(signers, member.VoterId) {
			continue
		}
		pub, ok := m.resolveVoterKey(entry, member.PoolKeyHash)
		if !ok {
			return fmt.Errorf(
				"%w: signer %d has no usable key",
				ErrInvalidCertificate,
				member.VoterId,
			)
		}
		// Member stakes sum to at most the snapshot's total stake, itself a
		// uint64, so overflow means inconsistent local snapshot data rather
		// than anything about the certificate.
		if ^uint64(0)-signerStake < member.Stake {
			return errors.New("leios certificate signer stake overflows uint64")
		}
		signerStake += member.Stake
		signerPubs = append(signerPubs, pub.bls)
	}
	quorumMet, err := MeetsStakeQuorum(
		signerStake,
		entry.committee.TotalActiveStake,
		entry.tau,
	)
	if err != nil {
		return err
	}
	if !quorumMet {
		return fmt.Errorf(
			"%w: %w: epoch %d, snapshot epoch %d, "+
				"signer stake %d of total stake %d, threshold %s",
			ErrInvalidCertificate,
			ErrQuorumNotMet,
			epoch,
			entry.committee.SnapshotEpoch,
			signerStake,
			entry.committee.TotalActiveStake,
			entry.tau.RatString(),
		)
	}
	var verifyErr error
	for _, message := range messages {
		verifyErr = VerifyAggregateSignature(
			signerPubs,
			message,
			aggregatedSignature,
		)
		if verifyErr == nil {
			return nil
		}
	}
	return fmt.Errorf(
		"%w: verify aggregate signature: %w",
		ErrInvalidCertificate,
		verifyErr,
	)
}

// validatePQCertificate checks a post-quantum certificate: its vote list
// matches the signers bitfield, every listed seat has a registered key, the
// signers' stake meets the quorum, and each vote verifies against its
// signer's key. Stake is tallied before any signature is verified, so a
// certificate below quorum costs no signature checks.
func (m *VoteManager) validatePQCertificate(
	entry *epochEntry,
	signers []byte,
	list []byte,
	messages [][]byte,
) error {
	votes, err := decodePQVoteList(signers, list, entry.committee.Size())
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidCertificate, err)
	}
	var signerStake uint64
	keys := make([]voterKey, len(votes))
	for i, vote := range votes {
		member, ok := entry.committee.Member(vote.voterId)
		if !ok {
			return fmt.Errorf(
				"%w: signer %d is not a committee member",
				ErrInvalidCertificate,
				vote.voterId,
			)
		}
		keys[i], ok = m.resolveVoterKey(entry, member.PoolKeyHash)
		if !ok {
			return fmt.Errorf(
				"%w: signer %d has no usable key",
				ErrInvalidCertificate,
				vote.voterId,
			)
		}
		if ^uint64(0)-signerStake < member.Stake {
			return errors.New("leios certificate signer stake overflows uint64")
		}
		signerStake += member.Stake
	}
	quorumMet, err := MeetsStakeQuorum(
		signerStake,
		entry.committee.TotalActiveStake,
		entry.tau,
	)
	if err != nil {
		return err
	}
	if !quorumMet {
		return fmt.Errorf("%w: %w", ErrInvalidCertificate, ErrQuorumNotMet)
	}
	var verifyErr error
	for _, message := range messages {
		verifyErr = verifyPQVotes(votes, keys, message)
		if verifyErr == nil {
			return nil
		}
	}
	return fmt.Errorf(
		"%w: verify vote signatures: %w",
		ErrInvalidCertificate,
		verifyErr,
	)
}

// verifyPQVotes verifies every listed vote over msg, in parallel, and
// returns the failure of the lowest-numbered vote.
func verifyPQVotes(votes []pqCertVote, keys []voterKey, msg []byte) error {
	errs := make([]error, len(votes))
	parallelFor(len(votes), func(i int) {
		errs[i] = keys[i].verify(msg, votes[i].signature)
	})
	for i, err := range errs {
		if err != nil {
			return fmt.Errorf("voter %d: %w", votes[i].voterId, err)
		}
	}
	return nil
}

// committeeAndParamsForEpoch returns the memoized epochEntry (committee,
// quorum threshold, and resolved on-chain voter keys) for an epoch,
// computing it from the stake snapshot on first use. Failures (snapshot
// unavailable, invalid parameters) are not memoized so later calls can
// recover.
//
// Concurrent callers for the same epoch share one computation. Every path
// into this function is peer-driven (HandleVote and
// handleResolvedPrototypeVote run on the connection's protocol worker), so
// on a cold memo one endorser-block announcement diffused to N peers used to
// start N identical computations: N parameter lookups, N stake-distribution
// database reads, N committee sorts, and N x committee-size proof-of-
// possession pairing verifications at roughly 0.75ms each, of which N-1
// results were then discarded by the install-time double check. Coalescing
// makes the cost independent of peer count.
func (m *VoteManager) committeeAndParamsForEpoch(
	epoch uint64,
) (*epochEntry, error) {
	// An epoch that begins after a computation read its threshold leaves that
	// entry non-final: it carries the pre-enactment value, which must not
	// reach a caller once the epoch is running. The epoch cannot un-begin
	// short of a rollback, so the second pass reads a final entry; a third
	// stale result means the chain is moving under the caller, which retries.
	for range 2 {
		entry, err := m.committeeAndParamsForEpochOnce(epoch)
		if err != nil || entry == nil || entry.tauFinal ||
			epoch > m.epochProvider.CurrentEpoch() {
			return entry, err
		}
	}
	return nil, fmt.Errorf(
		"%w: epoch %d began while its quorum threshold was read",
		ErrCommitteeComputationAborted,
		epoch,
	)
}

func (m *VoteManager) committeeAndParamsForEpochOnce(
	epoch uint64,
) (*epochEntry, error) {
	m.mu.Lock()
	if entry, ok := m.committees[epoch]; ok {
		m.mu.Unlock()
		return entry, nil
	}
	if call, claimed := m.committeeInFlight[epoch]; claimed {
		stopCh := m.committeeStopCh
		m.mu.Unlock()
		select {
		case <-call.done:
			result := call.result
			// The outcome is delivered inline rather than re-read from
			// m.committees after waking: handleRollback clears that map
			// wholesale, and it can do so between the leader's install and a
			// descheduled waiter resuming, which would leave the waiter
			// observing a miss instead of the result it waited for.
			return result.entry, result.err
		case <-stopCh:
			// Released, not left parked. The leader can be blocked inside the
			// stake or key provider -- a database read carrying no deadline of
			// its own -- and a waiter must not hold a connection's protocol
			// worker there across shutdown. The leader still runs to
			// completion and still releases its claim; done is closed when the
			// leader finishes, and the waiter returns here on stop.
			return nil, ErrVoteManagerStopped
		}
	}
	if len(m.committeeInFlight) >= committeeInFlightMaxEpochs {
		m.mu.Unlock()
		return nil, fmt.Errorf(
			"%w: %d epochs already computing",
			ErrCommitteeComputationBacklog,
			committeeInFlightMaxEpochs,
		)
	}
	// Claim the epoch.
	call := &committeeComputation{done: make(chan struct{})}
	m.committeeInFlight[epoch] = call
	// The generation this computation is derived from. handleRollback bumps
	// it when it clears the memo, so a computation that started before a
	// rollback can tell that its inputs may no longer be current.
	generation := m.committeeGeneration
	m.mu.Unlock()

	completed := false
	defer func() {
		if completed {
			return
		}
		// A panic unwinding through the leader must not leave the epoch
		// claimed (which would make it permanently uncomputable: every later
		// caller would join a computation that no longer exists) or its
		// waiters parked. Release them with an error and let the panic keep
		// unwinding: unlike a CBOR decode panic on adversarial bytes, which
		// decodeCache.getOrDecode deliberately converts into a cached
		// "these bytes do not decode" result, a panic in parameter, stake, or
		// key resolution is a defect in this node's own ledger handling
		// rather than a fact about untrusted input, so it must not be
		// laundered into a routine per-epoch error that hides it.
		m.completeCommitteeComputation(
			epoch,
			call,
			generation,
			nil,
			ErrCommitteeComputationAborted,
		)
	}()
	entry, snapshotEpoch, err := m.computeCommitteeEntry(epoch)
	completed = true
	result, installed := m.completeCommitteeComputation(
		epoch,
		call,
		generation,
		entry,
		err,
	)
	if !installed {
		return result.entry, result.err
	}
	// Metrics and logging stay outside m.mu, and are reached only by the
	// leader that actually installed the memo, so they are not amplified by
	// the callers it served.
	if m.metrics != nil {
		m.metrics.committeeSize.Set(float64(result.entry.committee.Size()))
	}
	m.logger.Info(
		"computed leios voting committee",
		"epoch", epoch,
		"snapshot_epoch", snapshotEpoch,
		"members", result.entry.committee.Size(),
		"committee_stake", result.entry.committee.CommitteeStake,
		"total_active_stake", result.entry.committee.TotalActiveStake,
	)
	return result.entry, result.err
}

// committeeSnapshotEpoch returns the snapshot epoch seating the committee of
// epoch, following the epoch provider's election distribution when it names
// one.
func (m *VoteManager) committeeSnapshotEpoch(epoch uint64) uint64 {
	if p, ok := m.epochProvider.(CommitteeSnapshotProvider); ok {
		return p.LeaderStakeSnapshotEpoch(epoch)
	}
	return CommitteeSnapshotEpoch(epoch)
}

// computeCommitteeEntry builds an epoch's entry from the stake snapshot. It
// touches no VoteManager state and holds no lock: the parameter lookup, the
// stake-distribution read, and the proof-of-possession verifications all
// reach the database or the pairing engine, and none of them may run under
// m.mu. It also returns the snapshot epoch it used, for the caller's log.
func (m *VoteManager) computeCommitteeEntry(
	epoch uint64,
) (*epochEntry, uint64, error) {
	snapshotEpoch := m.committeeSnapshotEpoch(epoch)
	committeeSize, err := m.paramsProvider.LeiosCommitteeSize(snapshotEpoch)
	if err != nil {
		return nil, snapshotEpoch, fmt.Errorf(
			"leios committee size for snapshot epoch %d: %w",
			snapshotEpoch,
			err,
		)
	}
	// The quorum is not part of the frozen membership: the reference pairs
	// the snapshot committee with the quorum threshold of the ledger view of
	// the epoch being validated, so a threshold change applies to an epoch
	// whose committee was seated from an earlier snapshot.
	// Read before the threshold: an epoch that begins after this read leaves
	// the entry non-final, so it is not memoized.
	tauFinal := epoch <= m.epochProvider.CurrentEpoch()
	tau, err := m.paramsProvider.LeiosQuorumThreshold(epoch)
	if err != nil {
		return nil, snapshotEpoch, fmt.Errorf(
			"leios quorum threshold for epoch %d: %w",
			epoch,
			err,
		)
	}
	// An unusable threshold must not seat the epoch: a memoized entry would
	// make every later lookup yield a committee that refuses every quorum.
	if !validQuorumThreshold(tau) {
		return nil, snapshotEpoch, fmt.Errorf(
			"leios quorum threshold for epoch %d: %w",
			epoch,
			ErrInvalidQuorumStakeThreshold,
		)
	}
	poolStakes, totalActiveStake, err := m.stakeProvider.GetStakeDistribution(
		snapshotEpoch,
	)
	if err != nil {
		return nil, snapshotEpoch, fmt.Errorf(
			"stake distribution for snapshot epoch %d: %w",
			snapshotEpoch,
			err,
		)
	}
	committee, err := ComputeCommittee(
		epoch,
		snapshotEpoch,
		poolStakes,
		totalActiveStake,
		uint64(committeeSize), // #nosec G115 -- uint16 always fits uint64
	)
	if err != nil {
		return nil, snapshotEpoch, fmt.Errorf(
			"compute committee for epoch %d: %w",
			epoch,
			err,
		)
	}
	// Resolve keys only for committee members, not every pool in the stake
	// distribution: resolveVoterKey only ever looks up a member.PoolKeyHash,
	// and ComputeCommittee already trimmed poolStakes down to the
	// top-N members that make the committee. Verifying a
	// proof of possession is a pairing operation (measured ~0.75ms/key on
	// this branch); at Cardano's pool counts, verifying every registered
	// pool instead of just the committee would burn seconds of pairing
	// work per epoch computation on results that could never be read back.
	poolKeyHashes := make([]string, 0, len(committee.Members))
	for _, member := range committee.Members {
		poolKeyHashes = append(
			poolKeyHashes,
			hex.EncodeToString(member.PoolKeyHash),
		)
	}
	// A failure here must not be cached: caching an empty onChainKeys map
	// for this epoch would make every seat keyless until the process
	// restarts or a rollback clears the memo, even after the underlying
	// store recovers from what may be a transient failure. Returning the
	// error instead means the next call retries from scratch.
	if m.pqVoteAlg != 0 {
		onChainPQKeys, err := m.resolveOnChainPQKeys(
			snapshotEpoch,
			poolKeyHashes,
		)
		if err != nil {
			return nil, snapshotEpoch, err
		}
		return &epochEntry{
			committee:     committee,
			tau:           tau,
			tauFinal:      tauFinal,
			onChainPQKeys: onChainPQKeys,
		}, snapshotEpoch, nil
	}
	onChainKeys, err := m.resolveOnChainKeys(snapshotEpoch, poolKeyHashes)
	if err != nil {
		return nil, snapshotEpoch, err
	}
	return &epochEntry{
		committee:   committee,
		tau:         tau,
		tauFinal:    tauFinal,
		onChainKeys: onChainKeys,
	}, snapshotEpoch, nil
}

// completeCommitteeComputation installs a successful computation in the memo,
// releases the epoch's in-flight claim, and hands the outcome to every waiter
// parked on that claim. It is the single exit for a leader: the normal-return
// path and the panic-unwind path both go through it, so neither can leave the
// claim held or a waiter parked. installed reports whether the memo was
// actually written.
//
// A failure is released to waiters but never memoized, preserving the
// contract that a transient snapshot or key-store failure is retried by the
// next caller instead of pinning the epoch to a keyless committee.
func (m *VoteManager) completeCommitteeComputation(
	epoch uint64,
	call *committeeComputation,
	generation uint64,
	entry *epochEntry,
	err error,
) (committeeResult, bool) {
	installed := false
	m.mu.Lock()
	switch {
	case err != nil:
		// Not memoized; see the function comment.
	case entry == nil || !entry.tauFinal:
		// The epoch had not begun when the threshold was read, so the value is
		// the one carried forward from the previous epoch, not the one the
		// epoch enacts. Memoizing it would keep serving that threshold after
		// the epoch begins and before the transition event is handled.
	case m.committeeGeneration != generation:
		// A rollback cleared the memo while this computation was in flight,
		// so its stake snapshot may be one the rollback invalidated.
		// Installing it now would silently undo that invalidation and pin the
		// stale committee for the rest of the epoch. The value is still
		// handed to this call and its waiters -- they are no worse off than a
		// caller that completed just before the rollback landed -- and the
		// next caller recomputes from the post-rollback snapshot.
	default:
		m.committees[epoch] = entry
		installed = true
	}
	// Identity-checked: stopLocked clears the map wholesale, and a later
	// lifecycle may have claimed this epoch again. Deleting by key alone
	// would drop the new lifecycle's claim and make the epoch permanently
	// uncomputable.
	if m.committeeInFlight[epoch] == call {
		delete(m.committeeInFlight, epoch)
	}
	result := committeeResult{entry: entry, err: err}
	call.result = result
	m.mu.Unlock()
	// Releases every waiter at once, including waiters of a lifecycle that
	// has already stopped -- they left through committeeStopCh and read
	// nothing.
	close(call.done)
	return result, installed
}

// resolveOnChainKeys fetches raw registered Leios keys from keyProvider for
// a snapshot epoch and returns only those whose proof of possession
// verifies. A provider error is returned so the caller does not
// cache an empty result for a transient failure, since that would make
// every seat keyless for the rest of the epoch even after the store
// recovers (see committeeAndParamsForEpoch).
func (m *VoteManager) resolveOnChainKeys(
	snapshotEpoch uint64,
	poolKeyHashes []string,
) (map[string]*bls12381.G2Affine, error) {
	verified := make(map[string]*bls12381.G2Affine)
	raw, err := m.keyProvider.GetLeiosKeys(snapshotEpoch, poolKeyHashes)
	if err != nil {
		return nil, fmt.Errorf(
			"resolve on-chain leios keys for snapshot epoch %d: %w",
			snapshotEpoch,
			err,
		)
	}
	// Each key's proof check costs a pairing; a committee's keys verify in
	// parallel, and keys verified for an earlier epoch come from the cache.
	pools := make([]string, 0, len(raw))
	for poolHashHex := range raw {
		pools = append(pools, poolHashHex)
	}
	pubs := make([]*bls12381.G2Affine, len(pools))
	errs := make([]error, len(pools))
	parallelFor(len(pools), func(i int) {
		key := raw[pools[i]]
		if key != nil && len(key.PossessionProof) == 0 {
			// A key from a snapshot import: its proof was checked when it
			// was registered and the ledger state does not keep it.
			pubs[i], errs[i] = trustedLeiosKey(key)
			return
		}
		pubs[i], errs[i] = verifiedLeiosKey(key, m.keyProofDomain)
	})
	for i, poolHashHex := range pools {
		if errs[i] != nil {
			m.logger.Warn(
				"registered leios key failed proof of possession, treating as absent",
				"pool",
				poolHashHex,
				"error",
				errs[i],
			)
			continue
		}
		verified[poolHashHex] = pubs[i]
	}
	return verified, nil
}

// resolveOnChainKeyForPool resolves and PoP-verifies a single pool's
// on-chain key, independent of committee membership. This is deliberately
// not committee-scoped like resolveOnChainKeys' epoch cache:
// ValidateVotingKey/EnableVoting must work for a pool that isn't a member
// of the *current* epoch's committee, since ComputeCommittee re-selects
// every epoch from that epoch's stake snapshot -- a pool outside today's
// selection can still be selected once its stake (or others') shifts, and
// an operator must be able to enable voting in advance of that rather than
// getting rejected today for a reason that has nothing to do with the
// validity of their key.
//
// A key-provider error is returned, not swallowed into "no on-chain key
// found": a transient lookup failure is not the same as a genuine absence,
// and both block voting.
func (m *VoteManager) resolveOnChainKeyForPool(
	poolKeyHash []byte,
) (voterKey, bool, error) {
	return m.resolveOnChainKeyForPoolAtEpoch(
		poolKeyHash,
		m.epochProvider.CurrentEpoch(),
	)
}

func (m *VoteManager) resolveOnChainKeyForPoolAtEpoch(
	poolKeyHash []byte,
	currentEpoch uint64,
) (voterKey, bool, error) {
	poolHashHex := hex.EncodeToString(poolKeyHash)
	snapshotEpoch := m.committeeSnapshotEpoch(currentEpoch)
	if m.pqVoteAlg != 0 {
		keys, err := m.resolveOnChainPQKeys(
			snapshotEpoch,
			[]string{poolHashHex},
		)
		if err != nil {
			return voterKey{}, false, err
		}
		pub, ok := keys[poolHashHex]
		return voterKey{pq: pub}, ok, nil
	}
	keys, err := m.resolveOnChainKeys(snapshotEpoch, []string{poolHashHex})
	if err != nil {
		return voterKey{}, false, err
	}
	pub, ok := keys[poolHashHex]
	return voterKey{bls: pub}, ok, nil
}

// resolveVoterKey resolves a committee member's proof-verified key.
func (m *VoteManager) resolveVoterKey(
	entry *epochEntry,
	poolKeyHash []byte,
) (voterKey, bool) {
	if entry == nil {
		return voterKey{}, false
	}
	hashHex := hex.EncodeToString(poolKeyHash)
	if m.pqVoteAlg != 0 {
		key, ok := entry.onChainPQKeys[hashHex]
		return voterKey{pq: key}, ok
	}
	key, ok := entry.onChainKeys[hashHex]
	return voterKey{bls: key}, ok && key != nil
}

// resolveOnChainPQKeys is resolveOnChainKeys for a post-quantum network:
// the registered keys whose proof of possession verifies.
func (m *VoteManager) resolveOnChainPQKeys(
	snapshotEpoch uint64,
	poolKeyHashes []string,
) (map[string][]byte, error) {
	raw, err := m.keyProvider.GetLeiosKeys(snapshotEpoch, poolKeyHashes)
	if err != nil {
		return nil, fmt.Errorf(
			"resolve on-chain leios keys for snapshot epoch %d: %w",
			snapshotEpoch,
			err,
		)
	}
	verified := make(map[string][]byte, len(raw))
	for poolHashHex, key := range raw {
		pub, err := verifiedPQLeiosKey(key)
		if err != nil {
			m.logger.Warn(
				"registered leios key failed proof of possession, treating as absent",
				"pool",
				poolHashHex,
				"error",
				err,
			)
			continue
		}
		verified[poolHashHex] = pub
	}
	return verified, nil
}

// voteAdmissionSlots is how far behind the current slot a vote for the
// endorser block announced at slot is still admitted: its certification
// deadline.
func (m *VoteManager) voteAdmissionSlots(slot uint64) uint64 {
	return timingForSlot(
		PipelineTiming{CertifyByDeadlineSlots: m.certifyByDeadlineSlots},
		slot,
		m.slotProvider.CurrentOrTipSlot(),
		m.epochProvider,
		m.certificationGap,
	).CertifyByDeadlineSlots
}

// slotWindowCheck reports whether a vote slot falls within the supplied past
// bound and the shared future bound around the current (or tip) slot.
func (m *VoteManager) slotWindowCheck(slot, pastBound uint64) error {
	cur := m.slotProvider.CurrentOrTipSlot()
	if slot < cur && cur-slot >= pastBound {
		return fmt.Errorf(
			"%w: vote slot %d is %d or more slots behind current slot %d",
			errVoteWindowClosed,
			slot,
			pastBound,
			cur,
		)
	}
	if slot > cur && slot-cur > slotWindowFutureTolerance {
		return fmt.Errorf(
			"vote slot %d is more than %d slots ahead of current slot %d",
			slot,
			uint64(slotWindowFutureTolerance),
			cur,
		)
	}
	return nil
}

// rejectVote logs and counts a dropped vote.
func (m *VoteManager) rejectVote(
	reason string,
	vote resolvedVote,
	err error,
) {
	if m.metrics != nil {
		m.metrics.votesRejectedTotal.WithLabelValues(reason).Inc()
	}
	m.logger.Debug(
		"dropping leios vote",
		"reason", reason,
		"slot", vote.slotNo,
		"voter_id", vote.voterId,
		"endorser_block_hash", vote.ebHash.String(),
		"error", err,
	)
}

func (m *VoteManager) reserveIncomingVoteVerification(
	connKey string,
	vote resolvedVote,
) (bool, error) {
	id := lcommon.LeiosVoteId{SlotNo: vote.slotNo, VoterId: vote.voterId}
	m.mu.Lock()
	now := time.Now()
	if record, ok := m.voteRecords[id]; ok &&
		now.Sub(record.insertedAt) < voteStoreTTL {
		m.mu.Unlock()
		if record.ebHash != vote.ebHash {
			return false, fmt.Errorf(
				"%w for an existing voter and slot",
				errVoteEquivocation,
			)
		}
		return false, nil
	}
	m.pruneExpiredLocked(now)
	if droppedAt, ok := m.keylessSeatDrops[id]; ok &&
		now.Sub(droppedAt) < voteStoreTTL {
		// The seat was already found keyless: drop the repeat before it can
		// spend verification budget. Not a stored vote, so no equivocation.
		m.mu.Unlock()
		return false, nil
	}
	if inFlight, ok := m.voteVerificationsInFlight[id]; ok {
		m.mu.Unlock()
		if inFlight.ebHash != vote.ebHash {
			return false, fmt.Errorf(
				"%w during verification",
				errVoteEquivocation,
			)
		}
		return false, nil
	}
	switch m.voteVerificationBudget.Admit(connKey, now) {
	case ratewindow.Admitted:
	case ratewindow.ProcessBudgetExceeded:
		m.mu.Unlock()
		return false, errVoteVerificationProcessBudget
	case ratewindow.PeerBudgetExceeded:
		m.mu.Unlock()
		return false, errVoteVerificationPeerBudget
	case ratewindow.PeerTrackingCapacityExceeded:
		m.mu.Unlock()
		return false, errVoteVerificationPeerTrackingBudget
	}
	m.voteVerificationsInFlight[id] = voteVerificationReservation{
		ebHash:     vote.ebHash,
		connKey:    connKey,
		admittedAt: now,
	}
	m.mu.Unlock()
	return true, nil
}

// creditVerifiedVote returns the per-peer verification unit of a prototype
// or CIP-0164 vote that verified and was stored by insertVote. Such a vote's
// slot comes from an observed announcement and each vote id is stored at most
// once per voteStoreTTL, so one connection's refunds are bounded by the
// committee size times the announcements in the window. The process-wide unit
// is kept. Legacy votes name their own slot and are never credited.
func (m *VoteManager) creditVerifiedVote(vote resolvedVote) {
	id := lcommon.LeiosVoteId{SlotNo: vote.slotNo, VoterId: vote.voterId}
	m.mu.Lock()
	defer m.mu.Unlock()
	inFlight, ok := m.voteVerificationsInFlight[id]
	if !ok || inFlight.ebHash != vote.ebHash {
		return
	}
	m.voteVerificationBudget.ReleasePeer(inFlight.connKey, inFlight.admittedAt)
}

// rejectKeylessSeatVote drops a vote for a seat without a verified key and
// remembers the (slot, voter) id so repeats are dropped before admission.
func (m *VoteManager) rejectKeylessSeatVote(
	connKey string,
	vote resolvedVote,
) error {
	id := lcommon.LeiosVoteId{SlotNo: vote.slotNo, VoterId: vote.voterId}
	m.mu.Lock()
	if _, ok := m.keylessSeatDrops[id]; ok ||
		len(m.keylessSeatDrops) < voteRecordMaxEntries {
		m.keylessSeatDrops[id] = time.Now()
	}
	m.mu.Unlock()
	return m.rejectIncomingVote(connKey, "no_key", vote, errVoteKeylessSeat)
}

func (m *VoteManager) rejectIncomingVote(
	connKey string,
	reason string,
	vote resolvedVote,
	err error,
) error {
	m.rejectVote(reason, vote, err)
	if errors.Is(err, errVoteVerificationProcessBudget) ||
		errors.Is(err, errVoteVerificationPeerTrackingBudget) ||
		errors.Is(err, errVoteVerificationPeerBudget) ||
		errors.Is(err, errVoteEquivocation) ||
		errors.Is(err, errVoteKeylessSeat) ||
		errors.Is(err, errVoteWindowClosed) {
		return nil
	}
	now := time.Now()
	m.mu.Lock()
	count, tracked := m.voteInvalidBudget.Record(connKey, now)
	penalize := tracked && count >= voteInvalidPeerLimit
	m.mu.Unlock()
	if penalize {
		return fmt.Errorf("%w: connection %s exceeded the vote rejection limit", ErrPeerMisbehavior, connKey)
	}
	return nil
}

func (m *VoteManager) releaseIncomingVoteVerification(
	vote resolvedVote,
) {
	id := lcommon.LeiosVoteId{SlotNo: vote.slotNo, VoterId: vote.voterId}
	m.mu.Lock()
	delete(m.voteVerificationsInFlight, id)
	m.mu.Unlock()
}

// HandleVote validates and stores a CIP-0164 vote received from a peer
// connection over leios-votes or leios-fetch. The vote names its announcing
// ranking block and signs that block's hash, exactly as a prototype vote
// does, so it takes the same path: its election slot and endorser block are
// resolved from the announcement, and it waits for an announcement not yet
// seen. Isolated invalid votes are logged and dropped; repeated invalid
// votes can identify a misbehaving connection.
func (m *VoteManager) HandleVote(
	connKey string,
	vote lcommon.LeiosVote,
) error {
	return m.HandlePrototypeVote(connKey, lcommon.LeiosPrototypeVote{
		AnnouncingRbHash: vote.AnnouncingRbHash,
		VoterId:          uint64(vote.VoterId),
		VoteSignature:    vote.VoteSignature,
	})
}

// HandleLegacyVote validates and stores a vote in the earlier CIP-0164
// draft shape, which LeiosNotify offers may still carry. It names its slot
// and endorser block itself and signs VoteMessageBytes of them. Such a vote
// is tallied but never served, since the current wire shape cannot carry
// it.
func (m *VoteManager) HandleLegacyVote(
	connKey string,
	legacy lcommon.LeiosLegacyVote,
) error {
	if m.metrics != nil {
		m.metrics.votesReceivedTotal.Inc()
	}
	vote := resolvedVote{
		slotNo:    legacy.SlotNo,
		ebHash:    legacy.EndorserBlockHash,
		voterId:   legacy.VoterId,
		signature: legacy.VoteSignature,
	}
	if err := legacy.Validate(); err != nil {
		return m.rejectIncomingVote(connKey, "structural", vote, err)
	}
	// Window the vote slot before any epoch or committee work:
	// EpochForSlot projects future slots indefinitely and committee
	// computation reaches the stake snapshot in the database, so
	// out-of-window slots must not get that far.
	if err := m.slotWindowCheck(
		vote.slotNo,
		m.voteAdmissionSlots(vote.slotNo),
	); err != nil {
		return m.rejectIncomingVote(connKey, "slot_window", vote, err)
	}
	reserved, err := m.reserveIncomingVoteVerification(connKey, vote)
	if err != nil {
		return m.rejectIncomingVote(connKey, "admission", vote, err)
	}
	if !reserved {
		return nil
	}
	defer m.releaseIncomingVoteVerification(vote)
	epoch, err := m.epochProvider.EpochForSlot(vote.slotNo)
	if err != nil {
		m.rejectVote("epoch", vote, err)
		return nil
	}
	entry, err := m.committeeAndParamsForEpoch(epoch)
	if err != nil {
		m.rejectVote("committee", vote, err)
		return nil
	}
	committee := entry.committee
	member, ok := committee.Member(vote.voterId)
	if !ok {
		return m.rejectIncomingVote(connKey,
			"membership",
			vote,
			fmt.Errorf(
				"voter id %d out of range for committee size %d",
				vote.voterId,
				committee.Size(),
			),
		)
	}
	// A keyless committee seat has no key to verify against, so its vote
	// is dropped: storing it would let any peer fill the seat's first-wins
	// slot with an unverifiable signature and have it relayed.
	pub, ok := m.resolveVoterKey(entry, member.PoolKeyHash)
	if !ok {
		return m.rejectKeylessSeatVote(connKey, vote)
	}
	if err := m.verifyVote(
		pub,
		VoteMessageBytes(vote.slotNo, vote.ebHash),
		vote.signature,
	); err != nil {
		return m.rejectIncomingVote(connKey, "signature", vote, err)
	}
	const verified = true
	m.insertVote(
		connKey,
		vote,
		epoch,
		committee,
		member,
		verified,
		entry.tau,
		lcommon.Blake2b256{},
		nil,
	)
	return nil
}

// verifyVote verifies one received vote and records how long it took.
func (m *VoteManager) verifyVote(pub voterKey, msg, sig []byte) error {
	started := time.Now()
	err := pub.verify(msg, sig)
	if m.metrics != nil {
		m.metrics.voteVerifySeconds.Observe(time.Since(started).Seconds())
	}
	return err
}

// observeVoteBytes records the wire size of a vote. An encoding failure is
// not a reason to refuse the vote, so it records nothing.
func observeVoteBytes(
	m *voteManagerMetrics,
	vote lcommon.LeiosPrototypeVote,
	bytesTotal prometheus.Counter,
) {
	raw, err := cbor.Encode(vote)
	if err != nil {
		return
	}
	m.voteBytes.Observe(float64(len(raw)))
	bytesTotal.Add(float64(len(raw)))
}

// HandlePrototypeVote validates the current three-field prototype vote after
// resolving its announcing ranking block to the slot and EB identity.
func (m *VoteManager) HandlePrototypeVote(
	connKey string,
	vote lcommon.LeiosPrototypeVote,
) error {
	if m.metrics != nil {
		m.metrics.votesReceivedTotal.Inc()
		observeVoteBytes(m.metrics, vote, m.metrics.voteReceivedBytesTotal)
	}
	if err := vote.Validate(); err != nil {
		return m.rejectIncomingVote(
			connKey,
			"structural",
			resolvedVote{voterId: vote.VoterId},
			err,
		)
	}
	m.mu.Lock()
	record, ok := m.announcements[vote.AnnouncingRbHash]
	if !ok {
		m.queuePrototypeVoteLocked(connKey, vote)
	}
	m.mu.Unlock()
	if !ok {
		m.logger.Debug(
			"queued leios vote pending announcing ranking block",
			"announcing_rb_hash", vote.AnnouncingRbHash.String(),
			"voter_id", vote.VoterId,
		)
		return nil
	}
	return m.handleResolvedPrototypeVote(connKey, vote, record)
}

func (m *VoteManager) handleResolvedPrototypeVote(
	connKey string,
	vote lcommon.LeiosPrototypeVote,
	record announcementRecord,
) error {
	resolved := resolvedVote{
		slotNo:    record.slot,
		ebHash:    record.ebHash,
		voterId:   vote.VoterId,
		signature: vote.VoteSignature,
	}
	if err := m.slotWindowCheck(
		record.slot,
		m.voteAdmissionSlots(record.slot),
	); err != nil {
		return m.rejectIncomingVote(
			connKey,
			"slot_window",
			resolved,
			err,
		)
	}
	reserved, err := m.reserveIncomingVoteVerification(connKey, resolved)
	if err != nil {
		return m.rejectIncomingVote(connKey, "admission", resolved, err)
	}
	if !reserved {
		return nil
	}
	defer m.releaseIncomingVoteVerification(resolved)
	entry, err := m.committeeAndParamsForEpoch(record.epoch)
	if err != nil {
		m.rejectVote(
			"committee",
			resolved,
			err,
		)
		return nil
	}
	committee := entry.committee
	member, ok := committee.Member(vote.VoterId)
	if !ok {
		return m.rejectIncomingVote(
			connKey,
			"membership",
			resolved,
			errors.New("voter id outside committee"),
		)
	}
	// A keyless seat has no key to verify against: drop the vote rather
	// than store it first-wins and relay it.
	pub, ok := m.resolveVoterKey(entry, member.PoolKeyHash)
	if !ok {
		return m.rejectKeylessSeatVote(connKey, resolved)
	}
	if err := m.verifyVote(
		pub,
		PrototypeVoteMessageBytes(vote.AnnouncingRbHash),
		vote.VoteSignature,
	); err != nil {
		return m.rejectIncomingVote(connKey, "signature", resolved, err)
	}
	const verified = true
	inserted := m.insertVote(
		connKey,
		resolved,
		record.epoch,
		committee,
		member,
		verified,
		entry.tau,
		vote.AnnouncingRbHash,
		nil,
	)
	// Re-diffuse a newly accepted peer vote the same way a locally emitted
	// one is diffused. insertVote's dedup/equivocation gate above means this
	// fires exactly once per distinct vote, so a relay forwards it to its
	// other peers instead of stopping it at the connection that delivered
	// it, without re-broadcasting a resubmission or an equivocation attempt.
	if inserted {
		m.creditVerifiedVote(resolved)
		m.eventBus.Publish(VoteReceivedEventType, event.NewEvent(
			VoteReceivedEventType,
			VoteReceivedEvent{Vote: vote, OriginConnKey: connKey},
		))
	}
	return nil
}

func (m *VoteManager) queuePrototypeVoteLocked(
	connKey string,
	vote lcommon.LeiosPrototypeVote,
) {
	now := time.Now()
	// Reject a resubmission before pruning: pruning scans all retained
	// state, so doing it first lets repeated copies of one queued vote buy
	// work proportional to that state. Only an unexpired match counts; an
	// expired one is about to be pruned and the copy queued afresh. Every
	// candidate pruning keeps is unexpired, so no second check is needed.
	cutoff := now.Add(-voteStoreTTL)
	queued := m.pendingVotes[vote.AnnouncingRbHash][vote.VoterId]
	for _, candidate := range queued {
		if !candidate.seenAt.Before(cutoff) &&
			slices.Equal(candidate.vote.VoteSignature, vote.VoteSignature) {
			return
		}
	}
	m.prunePrototypeStateLocked(now)
	byVoter := m.pendingVotes[vote.AnnouncingRbHash]
	if byVoter == nil {
		byVoter = make(map[uint64][]pendingPrototypeVote)
		m.pendingVotes[vote.AnnouncingRbHash] = byVoter
	}
	candidates := byVoter[vote.VoterId]
	if len(candidates) >= maxPendingPrototypeCandidatesPerVoter {
		// Prefer recent alternatives over permanently reserving this voter id
		// for the first unverified arrivals. Verification is impossible until
		// the ranking block resolves the epoch committee.
		evictedConn := candidates[0].connKey
		candidates = candidates[1:]
		m.pendingVoteCount--
		m.decrementPendingConnectionLocked(evictedConn)
		if m.metrics != nil {
			m.metrics.votesRejectedTotal.WithLabelValues("pending_candidates").
				Inc()
		}
	}
	if m.pendingVoteCount >= voteRecordMaxEntries {
		mostRepresentedConn := ""
		mostRepresentedCount := 0
		for candidateConn, count := range m.pendingVoteCountByConn {
			if count > mostRepresentedCount {
				mostRepresentedConn = candidateConn
				mostRepresentedCount = count
			}
		}
		// At capacity, make room when the incoming connection is less
		// represented than the largest incumbent. This lets the queue use its
		// full capacity with one healthy peer while preventing that peer from
		// excluding later peers entirely.
		if mostRepresentedCount > m.pendingVoteCountByConn[connKey] {
			if !m.evictOldestPendingForConnectionLocked(mostRepresentedConn) {
				if m.metrics != nil {
					m.metrics.votesRejectedTotal.WithLabelValues("pending_capacity").
						Inc()
				}
				return
			}
			byVoter = m.pendingVotes[vote.AnnouncingRbHash]
			if byVoter == nil {
				byVoter = make(map[uint64][]pendingPrototypeVote)
				m.pendingVotes[vote.AnnouncingRbHash] = byVoter
			}
			candidates = byVoter[vote.VoterId]
		} else {
			if m.metrics != nil {
				m.metrics.votesRejectedTotal.WithLabelValues("pending_capacity").
					Inc()
			}
			return
		}
	}
	copyVote := vote
	copyVote.VoteSignature = slices.Clone(vote.VoteSignature)
	byVoter[vote.VoterId] = append(candidates, pendingPrototypeVote{
		connKey: connKey,
		vote:    copyVote,
		seenAt:  now,
	})
	m.pendingVoteCount++
	m.pendingVoteCountByConn[connKey]++
}

func (m *VoteManager) evictOldestPendingForConnectionLocked(
	connKey string,
) bool {
	var oldestRb lcommon.Blake2b256
	var oldestVoter uint64
	oldestIndex := -1
	var oldestTime time.Time
	for rbHash, byVoter := range m.pendingVotes {
		for voterId, candidates := range byVoter {
			for idx, candidate := range candidates {
				if candidate.connKey != connKey ||
					(oldestIndex >= 0 && !candidate.seenAt.Before(oldestTime)) {
					continue
				}
				oldestRb = rbHash
				oldestVoter = voterId
				oldestIndex = idx
				oldestTime = candidate.seenAt
			}
		}
	}
	if oldestIndex < 0 {
		return false
	}
	byVoter, ok := m.pendingVotes[oldestRb]
	if !ok {
		return false
	}
	candidates, ok := byVoter[oldestVoter]
	if !ok || oldestIndex >= len(candidates) {
		return false
	}
	candidates = slices.Delete(candidates, oldestIndex, oldestIndex+1)
	if len(candidates) == 0 {
		delete(byVoter, oldestVoter)
	} else {
		byVoter[oldestVoter] = candidates
	}
	if len(byVoter) == 0 {
		delete(m.pendingVotes, oldestRb)
	}
	m.pendingVoteCount--
	m.decrementPendingConnectionLocked(connKey)
	return true
}

func (m *VoteManager) decrementPendingConnectionLocked(connKey string) {
	if m.pendingVoteCountByConn[connKey] <= 1 {
		delete(m.pendingVoteCountByConn, connKey)
		return
	}
	m.pendingVoteCountByConn[connKey]--
}

func (m *VoteManager) removePendingAnnouncementLocked(
	rbHash lcommon.Blake2b256,
) map[uint64][]pendingPrototypeVote {
	pendingMap := m.pendingVotes[rbHash]
	delete(m.pendingVotes, rbHash)
	for _, candidates := range pendingMap {
		for _, candidate := range candidates {
			m.pendingVoteCount--
			m.decrementPendingConnectionLocked(candidate.connKey)
		}
	}
	return pendingMap
}

func (m *VoteManager) prunePrototypeStateLocked(now time.Time) {
	cutoff := now.Add(-voteStoreTTL)
	m.pruneVoteWindowsLocked(cutoff)
	for rbHash, record := range m.announcements {
		if record.seenAt.Before(cutoff) {
			m.cancelLocalVoteTimerLocked(rbHash)
			delete(m.announcements, rbHash)
			delete(m.validatedAnnouncements, rbHash)
			delete(m.votedAnnouncements, rbHash)
			m.removePendingAnnouncementLocked(rbHash)
		}
	}
	for rbHash, record := range m.validatedAnnouncements {
		if record.seenAt.Before(cutoff) {
			delete(m.validatedAnnouncements, rbHash)
		}
	}
	for rbHash, record := range m.announcementArrivals {
		if record.seenAt.Before(cutoff) {
			delete(m.announcementArrivals, rbHash)
		}
	}
	for ebHash, record := range m.acquiredEbs {
		if record.seenAt.Before(cutoff) {
			delete(m.acquiredEbs, ebHash)
		}
	}
	for rbHash, byVoter := range m.pendingVotes {
		for voterId, candidates := range byVoter {
			kept := candidates[:0]
			for _, pending := range candidates {
				if pending.seenAt.Before(cutoff) {
					m.pendingVoteCount--
					m.decrementPendingConnectionLocked(pending.connKey)
					continue
				}
				kept = append(kept, pending)
			}
			if len(kept) == 0 {
				delete(byVoter, voterId)
			} else {
				byVoter[voterId] = kept
			}
		}
		if len(byVoter) == 0 {
			delete(m.pendingVotes, rbHash)
		}
	}
}

// cancelLocalVoteTimerLocked stops the scheduled vote of an announcement
// that left the manager's state. A timer that already fired finds its entry
// gone and casts nothing. Callers must hold mu.
func (m *VoteManager) cancelLocalVoteTimerLocked(
	rbHash lcommon.Blake2b256,
) {
	if scheduled, ok := m.scheduledVotes[rbHash]; ok {
		scheduled.timer.Stop()
		delete(m.scheduledVotes, rbHash)
	}
}

// insertVote stores a validated vote, updates the endorser block tally,
// and publishes a quorum event when verified stake crosses the threshold.
func (m *VoteManager) insertVote(
	originConn string,
	vote resolvedVote,
	epoch uint64,
	committee *Committee,
	member CommitteeMember,
	verified bool,
	tau *big.Rat,
	announcingRbHash lcommon.Blake2b256,
	expectedVoting *votingConfigurationSnapshot,
) bool {
	var (
		wire lcommon.LeiosVote
		raw  cbor.RawMessage
	)
	if announcingRbHash != (lcommon.Blake2b256{}) {
		var err error
		wire, raw, err = encodeServedVote(announcingRbHash, vote)
		if err != nil {
			m.rejectVote("encoding", vote, err)
			return false
		}
	}
	voteId := lcommon.LeiosVoteId{
		SlotNo:  vote.slotNo,
		VoterId: vote.voterId,
	}

	m.mu.Lock()
	// Read the clock under the lock: the vote deadline below must hold at
	// the commit, not before waiting for the lock.
	now := time.Now()
	if expectedVoting != nil {
		if expectedVoting.keySet {
			if m.votingKeysGeneration != expectedVoting.generation ||
				!slices.Contains(m.votingKeys, expectedVoting.key) {
				m.mu.Unlock()
				return false
			}
		} else if m.votingLookupGeneration != expectedVoting.generation ||
			m.votingKey != expectedVoting.key ||
			!slices.Equal(m.votingPool, expectedVoting.pool) {
			m.mu.Unlock()
			return false
		}
		if m.lifecycle != expectedVoting.lifecycle {
			expectedVoting.rejection = voteNotEmittedSuperseded
			m.mu.Unlock()
			return false
		}
		if !now.Before(expectedVoting.deadline) {
			expectedVoting.rejection = voteNotEmittedTooLate
			m.mu.Unlock()
			return false
		}
	}
	if announcingRbHash != (lcommon.Blake2b256{}) {
		current, ok := m.announcements[announcingRbHash]
		if !ok || current.slot != vote.slotNo || current.epoch != epoch ||
			current.ebHash != vote.ebHash {
			if expectedVoting != nil {
				expectedVoting.rejection = voteNotEmittedSuperseded
			}
			m.mu.Unlock()
			return false
		}
		if originConn == "" {
			validated, ok := m.validatedAnnouncements[announcingRbHash]
			if !ok || validated.ebHash != current.ebHash {
				if expectedVoting != nil {
					expectedVoting.rejection = voteNotEmittedSuperseded
				}
				m.mu.Unlock()
				return false
			}
			// The CIP-164 chain-choice rules can change while the vote is
			// signed outside mu: a competing header or a newer RB may have
			// arrived since emission checked them.
			if expectedVoting != nil {
				if reason := m.localVoteChainReasonLocked(
					announcingRbHash, current, validated,
					expectedVoting.deadline,
				); reason != "" {
					expectedVoting.rejection = reason
					m.mu.Unlock()
					return false
				}
			}
			seatVoted := false
			if last := m.lastLocalVote; last != nil && last.slot == vote.slotNo {
				_, seatVoted = last.seats[vote.voterId]
			}
			concluded := m.localVoteRoundConcludedLocked(
				vote.slotNo, announcingRbHash,
			)
			if concluded || seatVoted {
				if expectedVoting != nil {
					expectedVoting.rejection = voteNotEmittedDuplicate
					if concluded {
						expectedVoting.rejection = voteNotEmittedRoundConcluded
					}
				}
				m.mu.Unlock()
				return false
			}
			// A key set votes for several seats of one announcement, so
			// the first committed seat must not refuse the others; the
			// per-seat dedup against voteRecords below still holds.
			if _, voted := m.votedAnnouncements[announcingRbHash]; voted &&
				(expectedVoting == nil || !expectedVoting.keySet) {
				m.mu.Unlock()
				return false
			}
		}
	}
	// Prune before the dedup check so an expired entry cannot block a
	// fresh vote with the same id.
	m.pruneExpiredLocked(now)
	// Dedup against the record ledger, not the serving store: serving
	// entries are size-evicted, and re-counting an evicted vote would
	// inflate its tally and wedge certificate building on a duplicate
	// voter id.
	if record, ok := m.voteRecords[voteId]; ok {
		m.mu.Unlock()
		if record.ebHash == vote.ebHash {
			// Identical resubmission. Deliberately not re-stored for
			// serving: a size-evicted vote stays unservable until its
			// record dies, which avoids serving-store churn under
			// re-delivery.
			return false
		}
		// Equivocation: same voter and slot, different endorser
		// block. The first vote wins for as long as its record
		// lives, even after its serving entry is evicted.
		if verified && m.metrics != nil {
			m.metrics.votesEquivocationTotal.Inc()
		}
		m.logger.Warn(
			"dropping equivocating leios vote",
			"slot", vote.slotNo,
			"voter_id", vote.voterId,
			"kept_endorser_block_hash", record.ebHash.String(),
			"dropped_endorser_block_hash", vote.ebHash.String(),
		)
		return false
	}
	if originConn != "" && !verified &&
		len(m.voteRecords) >= voteRecordMaxEntries {
		// Reject rather than evict: dropping a record would let a
		// re-received vote re-count its stake (see voteRecord). The
		// cap gates only unverified peer votes, which anyone can
		// fabricate for committee members without registered keys.
		// Verified votes bypass it -- each requires a valid BLS
		// signature from a registered committee key and dedup bounds
		// them to one record per (slot, registered voter) -- so a
		// flood of unverifiable noise cannot starve the votes that
		// feed certificates. Locally emitted votes bypass it so a
		// flood cannot suppress the node's own committee
		// participation; local volume is bounded by the endorser
		// block cache.
		m.mu.Unlock()
		m.rejectVote(
			"capacity",
			vote,
			errors.New("vote record ledger full"),
		)
		return false
	}
	if originConn == "" && announcingRbHash != (lcommon.Blake2b256{}) {
		m.votedAnnouncements[announcingRbHash] = struct{}{}
		if m.lastLocalVote == nil || vote.slotNo > m.lastLocalVote.slot {
			m.lastLocalVote = &localVoteHistory{
				slot: vote.slotNo, rbHash: announcingRbHash,
				seats: make(map[uint64]struct{}),
			}
		}
		m.lastLocalVote.seats[vote.voterId] = struct{}{}
	}
	m.voteRecords[voteId] = voteRecord{
		ebHash:           vote.ebHash,
		announcingRbHash: announcingRbHash,
		epoch:            epoch,
		insertedAt:       now,
	}
	m.updateRecordsGaugeLocked()
	stored := &storedVote{
		vote:             vote,
		wire:             wire,
		raw:              raw,
		originConn:       originConn,
		announcingRbHash: announcingRbHash,
		verified:         verified,
		seq:              m.nextSeq,
		epoch:            epoch,
		insertedAt:       now,
	}
	m.nextSeq++
	m.votesById[voteId] = stored
	m.voteLog = append(m.voteLog, stored)
	m.enforceSizeLocked()

	key := tallyKey{
		slotNo: vote.slotNo, ebHash: vote.ebHash,
		announcingRbHash: announcingRbHash,
	}
	tally, ok := m.tallies[key]
	if !ok {
		tally = &ebTally{epoch: epoch}
		m.tallies[key] = tally
	}
	tally.observedStake += member.Stake
	if verified {
		tally.verifiedStake += member.Stake
		tally.verifiedVotes = append(tally.verifiedVotes, VerifiedVote{
			VoterId:   vote.voterId,
			Signature: vote.signature,
		})
	}
	tally.lastUpdated = now
	quorumEvt := m.evaluateQuorumLocked(key, tally, committee, tau)

	// Wake blocked NextVotes callers
	if m.running {
		close(m.wakeCh)
		m.wakeCh = make(chan struct{})
	}
	m.mu.Unlock()

	if quorumEvt != nil {
		if m.metrics != nil {
			m.metrics.ebQuorumReachedTotal.Inc()
			m.metrics.certificatesBuiltTotal.Inc()
		}
		m.logger.Info(
			"leios endorser block reached stake quorum",
			"slot", quorumEvt.SlotNo,
			"certificate_bytes", certificateBytes(quorumEvt.Certificate),
			"endorser_block_hash", quorumEvt.EndorserBlockHash.String(),
			"verified_stake", quorumEvt.VerifiedStake,
			"observed_stake", quorumEvt.ObservedStake,
			"total_active_stake", quorumEvt.TotalActiveStake,
		)
		m.eventBus.Publish(
			EbQuorumEventType,
			event.NewEvent(EbQuorumEventType, *quorumEvt),
		)
	}
	return true
}

// encodeServedVote returns the CIP-0164 form of a vote announced by
// announcingRbHash, as leios-votes and leios-fetch carry it, with its
// encoding attached so serving re-encodes nothing.
func encodeServedVote(
	announcingRbHash lcommon.Blake2b256,
	vote resolvedVote,
) (lcommon.LeiosVote, cbor.RawMessage, error) {
	// The wire voter id is a 16-bit seat index; the committee size is a
	// 16-bit protocol parameter, so a larger id names no seat.
	if vote.voterId > math.MaxUint16 {
		return lcommon.LeiosVote{}, nil, fmt.Errorf(
			"voter id %d exceeds the 16-bit seat index",
			vote.voterId,
		)
	}
	wire := lcommon.LeiosVote{
		AnnouncingRbHash: announcingRbHash,
		VoterId:          uint16(vote.voterId),
		VoteSignature:    vote.signature,
	}
	raw, err := wire.MarshalCBOR()
	if err != nil {
		return lcommon.LeiosVote{}, nil, err
	}
	wire.SetCbor(raw)
	return wire, raw, nil
}

// evaluateQuorumLocked checks the tally against the quorum threshold and
// builds a certificate from verified votes when it is met. Callers must
// hold m.mu; the returned event is published after the lock is released.
func (m *VoteManager) evaluateQuorumLocked(
	key tallyKey,
	tally *ebTally,
	committee *Committee,
	tau *big.Rat,
) *EbQuorumEvent {
	if tally.certBuilt {
		return nil
	}
	verifiedMet, err := MeetsStakeQuorum(
		tally.verifiedStake,
		committee.TotalActiveStake,
		tau,
	)
	if err != nil {
		m.logger.Error(
			"leios stake quorum evaluation failed",
			"slot", key.slotNo,
			"error", err,
		)
		return nil
	}
	if !verifiedMet {
		// Visibility for lenient mode: quorum may be observed without
		// enough verified stake to certify.
		if !tally.observedQuorumLogged {
			observedMet, err := MeetsStakeQuorum(
				tally.observedStake,
				committee.TotalActiveStake,
				tau,
			)
			if err == nil && observedMet {
				tally.observedQuorumLogged = true
				m.logger.Info(
					"leios stake quorum observed but not certifiable: unverified voter signatures",
					"slot",
					key.slotNo,
					"endorser_block_hash",
					key.ebHash.String(),
					"observed_stake",
					tally.observedStake,
					"verified_stake",
					tally.verifiedStake,
				)
			}
		}
		return nil
	}
	buildCertificate := BuildEbCertificate
	if m.pqVoteAlg != 0 {
		buildCertificate = BuildPQEbCertificate
	}
	cert, err := buildCertificate(
		key.slotNo,
		key.ebHash,
		committee,
		tally.verifiedVotes,
	)
	if err != nil {
		m.logger.Error(
			"failed to build leios EB certificate",
			"slot", key.slotNo,
			"endorser_block_hash", key.ebHash.String(),
			"error", err,
		)
		return nil
	}
	tally.certBuilt = true
	return &EbQuorumEvent{
		SlotNo:            key.slotNo,
		EndorserBlockHash: key.ebHash,
		Epoch:             tally.epoch,
		AnnouncingRbHash:  key.announcingRbHash,
		Certificate:       cert,
		VerifiedStake:     tally.verifiedStake,
		ObservedStake:     tally.observedStake,
		TotalActiveStake:  committee.TotalActiveStake,
	}
}

// pruneExpiredLocked drops votes, tallies, and dedup records older than
// the TTL. Callers must hold m.mu.
func (m *VoteManager) pruneExpiredLocked(now time.Time) {
	cutoff := now.Add(-voteStoreTTL)
	m.filterVotesLocked(func(sv *storedVote) bool {
		return !sv.insertedAt.Before(cutoff)
	})
	for key, tally := range m.tallies {
		if tally.lastUpdated.Before(cutoff) {
			delete(m.tallies, key)
		}
	}
	// Records are pruned after tallies, in the same pass: an expired
	// record is dropped only once its tally is gone, so a vote whose
	// tally is still accumulating can never be re-counted. The reverse
	// direction also holds within this pass: a tally with
	// lastUpdated < cutoff implies every one of its records has
	// insertedAt <= lastUpdated < cutoff, so a dead tally's records all
	// drop with it and a re-created tally re-counts from a clean slate.
	for id, rec := range m.voteRecords {
		if !rec.insertedAt.Before(cutoff) {
			continue
		}
		if _, ok := m.tallies[tallyKey{
			slotNo:           id.SlotNo,
			ebHash:           rec.ebHash,
			announcingRbHash: rec.announcingRbHash,
		}]; ok {
			continue
		}
		delete(m.voteRecords, id)
	}
	for id, droppedAt := range m.keylessSeatDrops {
		if droppedAt.Before(cutoff) {
			delete(m.keylessSeatDrops, id)
		}
	}
	m.updateRecordsGaugeLocked()
}

// updateRecordsGaugeLocked refreshes the record-ledger size gauge.
// Callers must hold m.mu.
func (m *VoteManager) updateRecordsGaugeLocked() {
	if m.metrics != nil {
		m.metrics.voteRecordsCount.Set(float64(len(m.voteRecords)))
	}
}

// enforceSizeLocked evicts the oldest votes beyond the store bound.
// Callers must hold m.mu.
func (m *VoteManager) enforceSizeLocked() {
	excess := len(m.voteLog) - voteStoreMaxEntries
	if excess <= 0 {
		return
	}
	// voteLog is in ascending seq (and so insertion) order
	for _, sv := range m.voteLog[:excess] {
		delete(m.votesById, lcommon.LeiosVoteId{
			SlotNo:  sv.vote.slotNo,
			VoterId: sv.vote.voterId,
		})
	}
	m.voteLog = slices.Delete(m.voteLog, 0, excess)
}

// filterVotesLocked retains only votes matching keep, removing the rest
// from both the log and the id index. It intentionally does not touch
// voteRecords -- callers own record pruning, with predicates that keep
// votesById a subset of voteRecords. Callers must hold m.mu.
func (m *VoteManager) filterVotesLocked(keep func(*storedVote) bool) {
	kept := m.voteLog[:0]
	for _, sv := range m.voteLog {
		if keep(sv) {
			kept = append(kept, sv)
			continue
		}
		delete(m.votesById, lcommon.LeiosVoteId{
			SlotNo:  sv.vote.slotNo,
			VoterId: sv.vote.voterId,
		})
	}
	clear(m.voteLog[len(kept):])
	m.voteLog = kept
}

// ErrVoteRequestCount is returned by NextVotes when the requested count
// is zero or exceeds the leios-votes protocol maximum, before any
// allocation or wait.
var ErrVoteRequestCount = errors.New("invalid leios vote request count")

// NextVotes blocks until count votes not originating from connKey are
// available and returns exactly count votes, tracking a per-connection
// cursor so each vote is served at most once per connection. It returns
// an error when done is closed or the manager stops.
func (m *VoteManager) NextVotes(
	done <-chan struct{},
	connKey string,
	count uint64,
) ([]lcommon.LeiosVote, error) {
	if count == 0 || count > oleiosvotes.MaxRequestNextCount {
		return nil, fmt.Errorf(
			"%w: %d (must be 1..%d)",
			ErrVoteRequestCount,
			count,
			oleiosvotes.MaxRequestNextCount,
		)
	}
	collected := make([]lcommon.LeiosVote, 0, count)
	// Track the cursor locally and persist it only on successful
	// delivery: an aborted wait must not permanently skip votes that
	// were collected but never returned to the peer.
	cursorLoaded := false
	var cursor uint64
	for {
		m.mu.Lock()
		if !m.running {
			m.mu.Unlock()
			return nil, ErrVoteManagerStopped
		}
		m.pruneExpiredLocked(time.Now())
		if !cursorLoaded {
			cursor = m.cursors[connKey]
			cursorLoaded = true
		}
		startIdx := sort.Search(len(m.voteLog), func(i int) bool {
			return m.voteLog[i].seq >= cursor
		})
		for _, sv := range m.voteLog[startIdx:] {
			cursor = sv.seq + 1
			if sv.originConn == connKey {
				continue
			}
			// leios-votes carries the CIP-0164 shape, which names the
			// announcing ranking block; a legacy vote has none to name.
			if sv.raw == nil {
				continue
			}
			collected = append(collected, sv.wire)
			if uint64(len(collected)) == count {
				break
			}
		}
		if uint64(len(collected)) == count {
			m.cursors[connKey] = cursor
			m.mu.Unlock()
			return collected, nil
		}
		wake := m.wakeCh
		m.mu.Unlock()
		select {
		case <-wake:
		case <-done:
			return nil, errors.New("leios vote request aborted")
		}
	}
}

// VotesByIds returns the raw CBOR for the requested votes. Unknown ids
// are omitted.
func (m *VoteManager) VotesByIds(
	ids []lcommon.LeiosVoteId,
) []cbor.RawMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	ret := make([]cbor.RawMessage, 0, len(ids))
	for _, id := range ids {
		if sv, ok := m.votesById[id]; ok && sv.raw != nil {
			ret = append(ret, slices.Clone(sv.raw))
		}
	}
	return ret
}

// HandleValidatedEndorserBlock records an endorser block that passed semantic
// validation for the named ranking-block announcement. Local votes are scoped
// to that exact announcement.
func (m *VoteManager) HandleValidatedEndorserBlock(
	slot uint64,
	rbHash lcommon.Blake2b256,
	ebHash lcommon.Blake2b256,
) {
	record, lifecycle, ready := m.recordValidatedEndorserBlock(slot, rbHash, ebHash)
	if ready {
		m.emitPrototypeVote(rbHash, record, lifecycle)
	}
}

// recordValidatedEndorserBlock stores semantic validation and identifies the
// announcement and lifecycle it can unlock for voting.
func (m *VoteManager) recordValidatedEndorserBlock(
	slot uint64,
	rbHash lcommon.Blake2b256,
	ebHash lcommon.Blake2b256,
) (announcementRecord, uint64, bool) {
	epoch, err := m.epochProvider.EpochForSlot(slot)
	if err != nil {
		m.logger.Debug(
			"cannot resolve validated endorser block epoch",
			"error",
			err,
		)
		return announcementRecord{}, 0, false
	}
	m.mu.Lock()
	now := time.Now()
	m.prunePrototypeStateLocked(now)
	m.acquiredEbs[ebHash] = acquiredEbRecord{
		slot: slot, epoch: epoch, seenAt: now,
	}
	m.validatedAnnouncements[rbHash] = validatedAnnouncementRecord{
		ebHash: ebHash, seenAt: now,
	}
	record, ready := m.announcements[rbHash]
	ready = ready && record.ebHash == ebHash
	lifecycle := m.lifecycle
	m.mu.Unlock()
	return record, lifecycle, ready
}

// emitPrototypeVote signs and commits the local vote for an announcement. The
// caller passes the lifecycle it observed the announcement under, so a
// decision made before Stop cannot commit after it.
func (m *VoteManager) emitPrototypeVote(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
	lifecycle uint64,
) {
	m.localEmissionMu.Lock()
	defer m.localEmissionMu.Unlock()
	m.emitPrototypeVoteLocked(rbHash, record, lifecycle)
}

// localVoteReadiness applies the node-local CIP-164 timing and chain-choice
// rules. A positive wait means the equivocation-detection period is still
// running; a non-empty reason means this announcement must not be voted on.
// The returned deadline ends the vote period when the timing is available.
func (m *VoteManager) localVoteReadiness(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
) (time.Duration, time.Time, string, error) {
	if m.votingParamsProvider == nil {
		return 0, time.Time{}, voteNotEmittedTimingUnavailable,
			errors.New("leios voting protocol parameters are unavailable")
	}
	slotTimes, ok := m.slotProvider.(SlotTimeProvider)
	if !ok {
		return 0, time.Time{}, voteNotEmittedTimingUnavailable,
			errors.New("leios slot-time conversion is unavailable")
	}
	headerPeriod, votePeriod, err := m.votingParamsProvider.LeiosVotingParameters(record.epoch)
	if err != nil {
		return 0, time.Time{}, voteNotEmittedTimingUnavailable, err
	}
	if headerPeriod <= 0 || votePeriod <= 0 {
		return 0, time.Time{}, voteNotEmittedTimingUnavailable, fmt.Errorf(
			"invalid leios voting periods: header %s, vote %s",
			headerPeriod,
			votePeriod,
		)
	}
	slotStart, err := slotTimes.SlotToTime(record.slot)
	if err != nil {
		return 0, time.Time{}, voteNotEmittedTimingUnavailable,
			fmt.Errorf("resolve announcing slot onset: %w", err)
	}
	// The caller's copy of the announcement can predate an earlier
	// authenticated arrival stamped since: take the stored arrival time as
	// it is when the L_hdr decision is made. A record rolled back or
	// replaced meanwhile keeps the copy's time and is declined as
	// superseded below, so a stale record never gains an arrival time.
	m.mu.Lock()
	if current, ok := m.announcements[rbHash]; ok &&
		current.slot == record.slot && current.ebHash == record.ebHash &&
		!current.arrivedAt.IsZero() &&
		(record.arrivedAt.IsZero() ||
			current.arrivedAt.Before(record.arrivedAt)) {
		record.arrivedAt = current.arrivedAt
	}
	m.mu.Unlock()
	if record.arrivedAt.IsZero() {
		return 0, time.Time{}, voteNotEmittedTimingUnavailable,
			errors.New("announcing header arrival time is unavailable")
	}
	if record.arrivedAt.After(slotStart.Add(headerPeriod)) {
		return 0, time.Time{}, voteNotEmittedLateHeader, nil
	}
	voteStart := slotStart.Add(3 * headerPeriod)
	voteDeadline := voteStart.Add(votePeriod)
	now := time.Now()

	m.mu.Lock()
	validated, validatedOK := m.validatedAnnouncements[rbHash]
	validatedOK = validatedOK && validated.ebHash == record.ebHash
	reason := ""
	if validatedOK {
		reason = m.localVoteChainReasonLocked(
			rbHash, record, validated, voteDeadline,
		)
	}
	m.mu.Unlock()

	if !validatedOK {
		// Emission is only started for a validated announcement, so it was
		// rolled back or replaced since: a timer outliving a rollback.
		return 0, voteDeadline, voteNotEmittedSuperseded, nil
	}
	if reason != "" {
		return 0, voteDeadline, reason, nil
	}
	if !now.Before(voteDeadline) {
		return 0, voteDeadline, voteNotEmittedTooLate, nil
	}
	if now.Before(voteStart) {
		return voteStart.Sub(now), voteDeadline, "", nil
	}
	return 0, voteDeadline, "", nil
}

// localVoteChainReasonLocked reports which CIP-164 chain-choice rule forbids a
// local vote for the announcement, or "" when none does: its issuer
// equivocated in its slot, it is not the latest RB (matched by header hash,
// since two pools can issue headers for one slot), or its EB validated at or
// after the vote deadline. Callers must hold mu.
func (m *VoteManager) localVoteChainReasonLocked(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
	validated validatedAnnouncementRecord,
	deadline time.Time,
) string {
	if m.rbEquivocatedLocked(record.slot, record.issuer) {
		return voteNotEmittedRbEquivocation
	}
	if record.slot < m.votingRoundFloor ||
		record.slot != m.latestRbSlot || rbHash != m.latestRbHash {
		return voteNotEmittedNotLatestRb
	}
	if !validated.seenAt.Before(deadline) {
		return voteNotEmittedValidationDeadline
	}
	return ""
}

// rbEquivocatedLocked reports whether the Praos election of slot and issuer
// carries RB equivocation. Equivocation by another pool in the same slot does
// not taint this election. An unknown (zero) issuer cannot be told apart from
// an equivocating pool, so any equivocation in the slot counts. Callers must
// hold mu.
func (m *VoteManager) rbEquivocatedLocked(
	slot uint64,
	issuer lcommon.PoolKeyHash,
) bool {
	if issuer != (lcommon.PoolKeyHash{}) {
		_, ok := m.equivocatingRbs[observedRbKey{slot: slot, issuer: issuer}]
		return ok
	}
	for key := range m.equivocatingRbs {
		if key.slot == slot {
			return true
		}
	}
	return false
}

func (m *VoteManager) declineLocalVote(
	reason string,
	rbHash lcommon.Blake2b256,
	record announcementRecord,
	err error,
) {
	m.noteVoteNotEmitted(reason)
	m.logger.Debug(
		"leios announcement is not eligible for a local vote",
		"reason", reason,
		"slot", record.slot,
		"announcing_rb_hash", rbHash.String(),
		"error", err,
	)
}

type localVoteHistory struct {
	slot   uint64
	rbHash lcommon.Blake2b256
	seats  map[uint64]struct{}
}

// localVoteRoundConcludedLocked refuses an older election or a competing
// announcement in the newest election this node voted in. Callers hold mu.
func (m *VoteManager) localVoteRoundConcludedLocked(
	slot uint64, rbHash lcommon.Blake2b256,
) bool {
	last := m.lastLocalVote
	return last != nil && (slot < last.slot ||
		(slot == last.slot && rbHash != last.rbHash))
}

// localVoteCandidate is one committee seat this node may vote for with one
// of its keys.
type localVoteCandidate struct {
	key    *VoteSigningKey
	member CommitteeMember
	// keySet marks a seat found by matching a ConfigureVotingKeys key against
	// the seats' registered keys, as opposed to the pool-bound key of
	// ConfigureVoting. generation and pool snapshot whichever configuration
	// produced it.
	keySet     bool
	generation uint64
	pool       []byte
}

// localVotePlan carries the eligibility decision across signing, so commit can
// reject votes whose deadline, chain, configuration or lifecycle changed.
type localVotePlan struct {
	safetyReserved bool
	safetyFailed   bool
	rbHash         lcommon.Blake2b256
	record         announcementRecord
	lifecycle      uint64
	deadline       time.Time
	entry          *epochEntry
	candidates     []localVoteCandidate
}

func (m *VoteManager) emitPrototypeVoteLocked(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
	lifecycle uint64,
) {
	if m.voteWindowCountedAtEnd(rbHash, record) {
		// The window's end already counted this announcement's reason,
		// and an attempt after it cannot vote.
		return
	}
	defer m.decideVoteWindow(rbHash, record, lifecycle)
	plan, ok := m.prepareLocalVote(rbHash, record, lifecycle)
	if !ok {
		return
	}
	for _, candidate := range plan.candidates {
		// A timer outlives a rollback or a Stop. Signing is the expensive
		// step, so recheck the announcement before it; insertVote checks
		// again at the commit, which covers state that moves while signing.
		if !m.localVoteCurrent(rbHash, record, lifecycle) {
			m.noteVoteNotEmitted(voteNotEmittedSuperseded)
			return
		}
		sig, ok := m.signLocalVote(&plan, candidate)
		if !ok {
			// A failed reservation covers every seat in the plan; retrying
			// it per candidate could let a later seat vote alone.
			if plan.safetyFailed {
				return
			}
			continue
		}
		m.commitLocalVote(&plan, candidate, sig)
	}
}

// prepareLocalVote snapshots the eligible seats and the commit requirements,
// or schedules another attempt if the vote window has yet to open. The
// caller holds localEmissionMu.
func (m *VoteManager) prepareLocalVote(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
	lifecycle uint64,
) (localVotePlan, bool) {
	m.mu.Lock()
	votingPool := slices.Clone(m.votingPool)
	votingKey := m.votingKey
	votingGeneration := m.votingLookupGeneration
	keySet := slices.Clone(m.votingKeys)
	keySetGeneration := m.votingKeysGeneration
	_, alreadyVoted := m.votedAnnouncements[rbHash]
	concluded := m.localVoteRoundConcludedLocked(record.slot, rbHash)
	m.mu.Unlock()
	if alreadyVoted {
		m.noteVoteNotEmitted(voteNotEmittedDuplicate)
		return localVotePlan{}, false
	}
	if concluded {
		m.noteVoteNotEmitted(voteNotEmittedRoundConcluded)
		return localVotePlan{}, false
	}
	poolBound := len(votingPool) != 0 && votingKey != nil
	if !poolBound && len(keySet) == 0 {
		m.noteVoteNotEmitted(voteNotEmittedNoKey)
		return localVotePlan{}, false
	}
	wait, deadline, reason, timingErr := m.localVoteReadiness(rbHash, record)
	if timingErr != nil || reason != "" {
		m.declineLocalVote(reason, rbHash, record, timingErr)
		return localVotePlan{}, false
	}
	if wait > 0 {
		m.scheduleVote(rbHash, record, lifecycle, wait)
		return localVotePlan{}, false
	}
	entry, err := m.committeeAndParamsForEpoch(record.epoch)
	if err != nil {
		m.noteVoteNotEmitted(voteNotEmittedCommitteeUnavailable)
		m.logger.Debug(
			"leios committee unavailable, not voting",
			"slot", record.slot,
			"epoch", record.epoch,
			"error", err,
		)
		return localVotePlan{}, false
	}
	var candidates []localVoteCandidate
	if poolBound {
		candidate, ok := m.poolBoundVoteCandidate(
			entry, record, votingPool, votingKey, votingGeneration,
		)
		if ok {
			candidates = append(candidates, candidate)
		}
	}
	candidates = append(
		candidates,
		m.keySetVoteCandidates(entry, keySet, keySetGeneration)...,
	)
	if len(candidates) == 0 {
		if !poolBound {
			m.noteVoteNotEmitted(voteNotEmittedNotSeated)
			m.logger.Debug(
				"no configured leios voting key holds a committee seat, not voting",
				"slot",
				record.slot,
				"epoch",
				record.epoch,
			)
		}
		return localVotePlan{}, false
	}
	return localVotePlan{
		rbHash: rbHash, record: record, lifecycle: lifecycle,
		deadline: deadline, entry: entry, candidates: candidates,
	}, true
}

// poolBoundVoteCandidate resolves the seat of the pool ConfigureVoting bound
// a key to. It counts and logs the reason when the pool cannot vote.
func (m *VoteManager) poolBoundVoteCandidate(
	entry *epochEntry,
	record announcementRecord,
	votingPool []byte,
	votingKey *VoteSigningKey,
	votingGeneration uint64,
) (localVoteCandidate, bool) {
	committee := entry.committee
	voterId, ok := committee.VoterIdFor(votingPool)
	if !ok {
		m.noteVoteNotEmitted(voteNotEmittedNotSeated)
		m.logger.Debug(
			"local pool is not a leios committee member, not voting",
			"slot", record.slot,
			"epoch", record.epoch,
		)
		return localVoteCandidate{}, false
	}
	member, ok := committee.Member(voterId)
	if !ok {
		m.noteVoteNotEmitted(voteNotEmittedUnknownMember)
		return localVoteCandidate{}, false
	}
	// A vote this node marks verified=true is trusted without a
	// signature check by every local consumer (tallying, certificate
	// aggregation). That trust is only sound if votingKey is what the
	// rest of the network would actually resolve for this pool right
	// now -- otherwise a stale local key (e.g. after an on-chain
	// rotation) would let this node certify a vote no honest peer's
	// signature check would accept.
	resolved, resolvedOK := m.resolveVoterKey(entry, member.PoolKeyHash)
	if !resolvedOK || !resolved.matches(votingKey) {
		m.noteVoteNotEmitted(voteNotEmittedKeyMismatch)
		m.logger.Error(
			"configured leios voting key no longer matches the resolved public key for this pool, not voting",
			"slot",
			record.slot,
			"voter_id",
			voterId,
		)
		return localVoteCandidate{}, false
	}
	return localVoteCandidate{
		key:        votingKey,
		member:     member,
		generation: votingGeneration,
		pool:       votingPool,
	}, true
}

// keySetVoteCandidates matches each configured key against the committee's
// resolved voting keys. A key votes at the smallest seat that holds it and a
// key that holds none is skipped, so only the currently registered key of a
// rotation pair finds a seat. Each seat is returned at most once.
func (m *VoteManager) keySetVoteCandidates(
	entry *epochEntry,
	keySet []*VoteSigningKey,
	generation uint64,
) []localVoteCandidate {
	if len(keySet) == 0 {
		return nil
	}
	seats := make(map[string]CommitteeMember, len(entry.committee.Members))
	for _, member := range entry.committee.Members {
		pub, ok := m.resolveVoterKey(entry, member.PoolKeyHash)
		if !ok {
			continue
		}
		id := string(pub.identity())
		if held, dup := seats[id]; dup && held.VoterId <= member.VoterId {
			continue
		}
		seats[id] = member
	}
	voted := make(map[uint64]struct{}, len(keySet))
	var candidates []localVoteCandidate
	for _, key := range keySet {
		member, ok := seats[string(key.PublicKeyBytes())]
		if !ok {
			continue
		}
		if _, dup := voted[member.VoterId]; dup {
			continue
		}
		voted[member.VoterId] = struct{}{}
		candidates = append(candidates, localVoteCandidate{
			key:        key,
			member:     member,
			keySet:     true,
			generation: generation,
		})
	}
	return candidates
}

// Stop drains only disk reservations, not a provider lookup or BLS work.
// Once stopped, work queued behind this gate cannot touch the old data path.
func (m *VoteManager) drainLocalVoteReservations() {
	m.localVoteReservationMu.Lock()
	//nolint:staticcheck // Joining the in-flight reservation is the barrier.
	m.localVoteReservationMu.Unlock()
}

func (m *VoteManager) reserveLocalVotePlan(
	plan *localVotePlan, candidate localVoteCandidate,
) error {
	m.localVoteReservationMu.Lock()
	defer m.localVoteReservationMu.Unlock()
	m.mu.Lock()
	current := m.running && m.lifecycle == plan.lifecycle
	m.mu.Unlock()
	if !current {
		return ErrVoteManagerStopped
	}
	batch, batchOK := m.localVoteSafety.(interface {
		ReserveBatch([][]byte, uint64, lcommon.Blake2b256) error
	})
	if len(plan.candidates) > 1 && !batchOK {
		// Reserving seat by seat could publish one vote before a later
		// seat's reservation fails.
		return errLocalVoteBatchUnsupported
	}
	var err error
	if len(plan.candidates) > 1 {
		keys := make([][]byte, 0, len(plan.candidates))
		for _, seat := range plan.candidates {
			keys = append(keys, seat.key.PublicKeyBytes())
		}
		err = batch.ReserveBatch(keys, plan.record.slot, plan.rbHash)
		plan.safetyReserved = err == nil
	} else {
		err = m.localVoteSafety.Reserve(
			candidate.key.PublicKeyBytes(), plan.record.slot, plan.rbHash,
		)
	}
	return err
}

func (m *VoteManager) signLocalVote(
	plan *localVotePlan,
	candidate localVoteCandidate,
) ([]byte, bool) {
	if m.localVoteSafety != nil && !plan.safetyReserved {
		err := m.reserveLocalVotePlan(plan, candidate)
		if err != nil {
			plan.safetyFailed = true
			if errors.Is(err, ErrVoteManagerStopped) {
				m.noteVoteNotEmitted(voteNotEmittedSuperseded)
				return nil, false
			}
			reason := voteNotEmittedSigningStateFailed
			if errors.Is(err, ErrLocalVoteConflict) {
				reason = voteNotEmittedSigningHistory
			}
			m.noteVoteNotEmitted(reason)
			m.logger.Error(
				"cannot reserve local leios signing decision",
				"slot", plan.record.slot, "error", err,
			)
			return nil, false
		}
	}
	msg := PrototypeVoteMessageBytes(plan.rbHash)
	signStarted := time.Now()
	sig, err := SignVote(candidate.key, msg)
	if err == nil && m.metrics != nil {
		m.metrics.voteSignSeconds.Observe(time.Since(signStarted).Seconds())
	}
	if err != nil {
		m.noteVoteNotEmitted(voteNotEmittedSigningFailed)
		m.logger.Error(
			"failed to sign leios vote",
			"slot", plan.record.slot,
			"voter_id", candidate.member.VoterId,
			"error", err,
		)
		return nil, false
	}
	return sig, true
}

// commitLocalVote revalidates and publishes a signed vote while linearized
// against rollback. The caller holds localEmissionMu.
func (m *VoteManager) commitLocalVote(
	plan *localVotePlan,
	candidate localVoteCandidate,
	sig []byte,
) {
	voterId := candidate.member.VoterId
	record := plan.record
	vote := resolvedVote{
		slotNo:    record.slot,
		ebHash:    record.ebHash,
		voterId:   voterId,
		signature: sig,
	}
	m.prototypeEmissionMu.Lock()
	snapshot := &votingConfigurationSnapshot{
		generation: candidate.generation,
		pool:       candidate.pool,
		key:        candidate.key,
		keySet:     candidate.keySet,
		lifecycle:  plan.lifecycle,
		deadline:   plan.deadline,
	}
	inserted := m.insertVote(
		"", vote, record.epoch, plan.entry.committee, candidate.member, true,
		plan.entry.tau, plan.rbHash, snapshot,
	)
	if inserted {
		if m.metrics != nil {
			m.metrics.votesReceivedTotal.Inc()
			observeVoteBytes(
				m.metrics,
				lcommon.LeiosPrototypeVote{
					AnnouncingRbHash: plan.rbHash,
					VoterId:          voterId,
					VoteSignature:    sig,
				},
				m.metrics.voteEmittedBytesTotal,
			)
		}
		m.logger.Info(
			"emitting leios vote",
			"slot", record.slot,
			"voter_id", voterId,
			"announcing_rb_hash", plan.rbHash.String(),
			"endorser_block_hash", record.ebHash.String(),
		)
		m.eventBus.Publish(VoteEmittedEventType, event.NewEvent(
			VoteEmittedEventType,
			VoteEmittedEvent{Vote: lcommon.LeiosPrototypeVote{
				AnnouncingRbHash: plan.rbHash,
				VoterId:          voterId,
				VoteSignature:    sig,
			}},
		))
	} else if snapshot.rejection != "" {
		m.noteVoteNotEmitted(snapshot.rejection)
	} else {
		m.noteVoteNotEmitted(voteNotEmittedNotInserted)
	}
	m.prototypeEmissionMu.Unlock()
}

// localVoteCurrent reports whether a local vote decided under lifecycle for
// record is still wanted: the manager has not stopped since, and the
// announcement is neither rolled back, replaced, nor already voted.
func (m *VoteManager) localVoteCurrent(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
	lifecycle uint64,
) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lifecycle != lifecycle {
		return false
	}
	current, ok := m.announcements[rbHash]
	if !ok || current.slot != record.slot || current.epoch != record.epoch ||
		current.ebHash != record.ebHash {
		return false
	}
	validated, ok := m.validatedAnnouncements[rbHash]
	return ok && validated.ebHash == record.ebHash
}

// scheduledVote is a pending timer for an announcement whose vote window has
// not opened.
type scheduledVote struct {
	id    uint64
	timer *time.Timer
}

// scheduleVote arms a single timer per announcement that re-runs emission
// once the equivocation-detection period ends. The timer carries the
// lifecycle that armed it, and emission reapplies the CIP-164 rules and
// revalidates both it and the announcement before signing and again at the
// commit, so a timer outliving a rollback or a Stop casts nothing.
func (m *VoteManager) scheduleVote(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
	lifecycle uint64,
	delay time.Duration,
) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lifecycle != lifecycle {
		return
	}
	if _, pending := m.scheduledVotes[rbHash]; pending {
		return
	}
	m.nextVoteTimer++
	id := m.nextVoteTimer
	timer := time.AfterFunc(delay, func() {
		m.runScheduledVote(rbHash, record, lifecycle, id)
	})
	m.scheduledVotes[rbHash] = scheduledVote{id: id, timer: timer}
}

// runScheduledVote consumes the timer's pending entry before retrying emission.
func (m *VoteManager) runScheduledVote(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
	lifecycle uint64,
	id uint64,
) {
	if !m.takeScheduledVote(rbHash, id) {
		// Cancelled by Stop, a rollback or pruning after it fired. Hold
		// localEmissionMu, as closeVoteWindow does, so the window cannot
		// end between this count and the decision, and count nothing if
		// it already ended with a counted reason.
		m.localEmissionMu.Lock()
		defer m.localEmissionMu.Unlock()
		if m.voteWindowCountedAtEnd(rbHash, record) {
			return
		}
		m.noteVoteNotEmitted(voteNotEmittedSuperseded)
		m.decideVoteWindow(rbHash, record, lifecycle)
		return
	}
	m.emitPrototypeVote(rbHash, record, lifecycle)
}

// takeScheduledVote claims the timer that fired without taking a newer
// timer's place if the announcement was already rearmed.
func (m *VoteManager) takeScheduledVote(rbHash lcommon.Blake2b256, id uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.scheduledVotes[rbHash]
	if !ok || current.id != id {
		return false
	}
	delete(m.scheduledVotes, rbHash)
	return true
}

// noteVoteNotEmitted counts one declined local vote emission. The reasons
// partition every early return in emitPrototypeVoteLocked, and closeVoteWindow
// counts announcements emission never reached, so the sum of this counter plus
// dingo_metrics_leios_votes_received_total's locally produced votes accounts
// for every announcement this node considered voting on.
func (m *VoteManager) noteVoteNotEmitted(reason string) {
	if m.metrics == nil {
		return
	}
	m.metrics.votesNotEmittedTotal.WithLabelValues(reason).Inc()
}

// RemoveConnection drops the vote-serving cursor for a closed connection.
func (m *VoteManager) RemoveConnection(connKey string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.cursors, connKey)
}

// eventLoop processes epoch transition, chain update and header announcement
// events until the context is cancelled or a subscription closes.
func (m *VoteManager) eventLoop(
	ctx context.Context,
	epochCh <-chan event.Event,
	chainCh <-chan event.Event,
	headerCh <-chan event.Event,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case evt, ok := <-epochCh:
			if !ok {
				return
			}
			if data, ok := evt.Data.(event.EpochTransitionEvent); ok {
				m.handleEpochTransition(data)
				m.retryDeferredVoting(data.NewEpoch)
			}
		case evt, ok := <-chainCh:
			if !ok {
				return
			}
			switch data := evt.Data.(type) {
			case chain.ChainRollbackEvent:
				m.handleRollback(data)
			case chain.ChainBlockEvent:
				m.handleChainBlock(data)
			}
		case evt, ok := <-headerCh:
			if !ok {
				// The header stream is ordering-critical: losing it
				// silently would put the node back to never voting,
				// which is the failure this stream exists to fix. It
				// is subscribed with SubscriberBackpressureBlock so
				// the bus does not detach it under load, leaving Stop
				// (which closes it after clearing running) as the
				// expected closer. Anything else is recovered.
				replacement, ok := m.replaceHeaderStream()
				if !ok {
					return
				}
				headerCh = replacement
				continue
			}
			switch data := evt.Data.(type) {
			case chain.ChainHeaderObservedEvent:
				m.handleChainHeaderObserved(data)
			case chain.ChainHeaderAnnouncementEvent:
				m.handleChainHeaderAnnouncement(data)
			case chain.ChainHeaderInvalidationEvent:
				m.handleChainHeaderInvalidation(data)
			}
		}
	}
}

// subscribeHeaderStream subscribes to the ordered header-lifecycle stream.
//
// The buffer and the blocking backpressure policy match what ledger/state.go
// uses for chain.update, and for the same reason: this stream is
// ordering-critical. An announcement and the invalidation that voids it are
// only safe to act on in the order the chain produced them, so a subscriber
// that the bus detached mid-stream (the default policy) could arm a vote for a
// ranking block that had already left our chain. Blocking backpressures the
// publisher instead, and the buffer is sized for bulk catch-up, where every
// admitted header is replayed through this stream.
func (m *VoteManager) subscribeHeaderStream() (
	event.EventSubscriberId,
	<-chan event.Event,
) {
	return m.eventBus.SubscribeWithBufferPolicy(
		chain.ChainHeaderEventType,
		event.EventQueueSize,
		event.SubscriberBackpressureBlock,
	)
}

// replaceHeaderStream re-subscribes after the header channel closed
// unexpectedly. It reports false when the manager is stopping or the bus is
// gone, in which case the closure was the expected teardown and the event loop
// should exit.
func (m *VoteManager) replaceHeaderStream() (<-chan event.Event, bool) {
	m.mu.Lock()
	stopping := m.stopping || !m.running
	m.mu.Unlock()
	if stopping {
		return nil, false
	}
	subId, ch := m.subscribeHeaderStream()
	if ch == nil {
		// The bus is stopped or closed; nothing to recover to.
		return nil, false
	}
	if !m.registerReplacementHeaderSubscription(subId) {
		return nil, false
	}
	if m.metrics != nil {
		m.metrics.headerStreamResubscribeTotal.Inc()
	}
	m.logger.Warn(
		"leios header stream closed unexpectedly, resubscribed; announcements in the gap are armed only when their ranking block applies",
	)
	return ch, true
}

// registerReplacementHeaderSubscription records subId as the manager's header
// subscription, reporting false when the manager stopped while the
// subscription was being created.
//
// The lifecycle check in replaceHeaderStream is made before subscribing, and
// the lock is released across the subscribe call, so a Stop landing in that
// gap has already snapshotted and unsubscribed m.subs without this id in it.
// Registering it then would leave a subscriber nothing drains, and because the
// header stream is subscribed with SubscriberBackpressureBlock the bus does
// not detach it under load: the next publisher on this event type would block
// on the orphan forever instead of having its event dropped. So the check is
// repeated here, under the same lock that guards the registration, and the
// subscription is undone rather than recorded.
func (m *VoteManager) registerReplacementHeaderSubscription(
	subId event.EventSubscriberId,
) bool {
	m.mu.Lock()
	if m.stopping || !m.running {
		m.mu.Unlock()
		m.eventBus.Unsubscribe(chain.ChainHeaderEventType, subId)
		return false
	}
	replaced := false
	for i := range m.subs {
		if m.subs[i].eventType == chain.ChainHeaderEventType {
			m.subs[i].id = subId
			replaced = true
			break
		}
	}
	if !replaced {
		m.subs = append(m.subs, managerSubscription{
			eventType: chain.ChainHeaderEventType,
			id:        subId,
		})
	}
	m.mu.Unlock()
	return true
}

// handleChainHeaderInvalidation drops announcements for ranking blocks that
// left our chain without becoming blocks -- a rollback, or the header queue
// being discarded -- together with everything derived from them: the votes
// this node emitted for them, their tallies, their dedup records, and the
// endorser-block acquisitions no surviving announcement still needs. See
// dropAnnouncementDerivedStateLocked, which does that cleanup keyed by
// announcing ranking block rather than by slot.
//
// It is the counterpart to handleChainHeaderAnnouncement and arrives on the
// same event type, so the two can never be observed out of order: an
// announcement re-armed after an invalidation was genuinely re-admitted to the
// chain, and one armed before it is genuinely gone.
//
// The block-level rollback on chain.update (handleRollback) still performs its
// own slot-keyed sweep for state this handler cannot see -- peer votes for
// slots above the rollback point that no local announcement accounts for. The
// two are delivered on independent channels, so neither may depend on running
// before the other; both are therefore idempotent, and handleRollback is
// additionally sequence-guarded so it cannot undo what this handler has
// already let through. Local signing history is independent of both sweeps:
// neither rollback nor expiry makes an emitted vote safe to contradict.
func (m *VoteManager) handleChainHeaderInvalidation(
	evt chain.ChainHeaderInvalidationEvent,
) {
	// prototypeEmissionMu linearizes this against an in-flight local
	// emission, exactly as handleRollback does: without it a vote being
	// signed for an announcement invalidated here could be committed after
	// the cleanup ran.
	m.prototypeEmissionMu.Lock()
	defer m.prototypeEmissionMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	if evt.Seq >= m.latestRbSeq {
		m.setLatestRbPointLocked(evt.Point)
		m.latestRbSeq = evt.Seq
	}
	// Two rules, because a chain can lose headers by shrinking or by
	// growing past them. Point covers the shrink (rollback, discarded
	// queue): everything above it is gone. RbHashes covers the grow (a
	// locally forged block replacing queued peer headers), where the
	// discarded headers can sit at or below the new tip and no point-based
	// rule can name them.
	named := make(map[lcommon.Blake2b256]struct{}, len(evt.RbHashes))
	for _, rbHash := range evt.RbHashes {
		named[rbHash] = struct{}{}
		delete(m.validatedAnnouncements, rbHash)
		// A named header's unconsumed arrival stamp stays: the header
		// was authenticated when it was stamped, and none of the reasons
		// a header leaves the queue makes it unauthentic. See
		// retainDiscardedArrivalLocked.
	}
	invalidated := make(map[lcommon.Blake2b256]struct{})
	for rbHash, record := range m.announcements {
		_, byHash := named[rbHash]
		if !byHash && record.slot <= evt.Point.Slot {
			continue
		}
		delete(m.announcements, rbHash)
		m.retainDiscardedArrivalLocked(rbHash, record)
		m.cancelLocalVoteTimerLocked(rbHash)
		delete(m.validatedAnnouncements, rbHash)
		delete(m.votedAnnouncements, rbHash)
		m.removePendingAnnouncementLocked(rbHash)
		invalidated[rbHash] = struct{}{}
	}
	if len(invalidated) == 0 {
		return
	}
	droppedVotes := m.dropAnnouncementDerivedStateLocked(invalidated)
	m.updateRecordsGaugeLocked()
	m.logger.Debug(
		"dropped leios announcements for headers no longer on our chain",
		"point_slot", evt.Point.Slot,
		"reason", evt.Reason,
		"named_headers", len(evt.RbHashes),
		"dropped_announcements", len(invalidated),
		"dropped_votes", droppedVotes,
	)
}

func (m *VoteManager) handleChainHeaderObserved(
	evt chain.ChainHeaderObservedEvent,
) {
	m.recordLatestRb(evt.Slot, evt.RbHash, evt.Issuer, evt.Seq)
}

// recordLatestRb tracks the latest authenticated RB and detects RB
// equivocation. A zero issuer is unknown -- ObserveAnnouncement carries none
// -- and records no equivocation evidence, because two headers for one slot
// equivocate only when one pool issued both.
//
// The latest RB is identified by its hash, not its slot: headers from two
// pools can share a slot without either equivocating, and CIP-164 votes only
// for the EB announced by the latest RB itself. A zero latestRbHash names no
// RB, so no announcement matches it.
func (m *VoteManager) recordLatestRb(
	slot uint64,
	rbHash lcommon.Blake2b256,
	issuer lcommon.PoolKeyHash,
	seq uint64,
) {
	epoch, epochErr := m.epochProvider.EpochForSlot(slot)
	m.mu.Lock()
	changed := false
	defer func() {
		m.mu.Unlock()
		if changed && m.eventBus != nil {
			m.eventBus.PublishAsync(event.LeiosVotingRoundChangedEventType,
				event.NewEvent(event.LeiosVotingRoundChangedEventType,
					event.LeiosVotingRoundChangedEvent{
						Slot: slot, Hash: rbHash.Bytes(),
					}))
		}
	}()
	if epochErr == nil && issuer != (lcommon.PoolKeyHash{}) {
		key := observedRbKey{slot: slot, issuer: issuer}
		if observed, ok := m.observedRbs[key]; ok &&
			observed.rbHash != rbHash {
			m.equivocatingRbs[key] = epoch
		} else if !ok {
			m.observedRbs[key] = observedRbRecord{
				rbHash: rbHash,
				epoch:  epoch,
			}
		}
	}
	if seq != 0 && seq < m.latestRbSeq {
		return
	}
	if seq == 0 && slot < m.latestRbSlot {
		return
	}
	changed = slot != m.latestRbSlot || rbHash != m.latestRbHash
	if changed {
		m.cancelVotingRoundLocked()
	}
	m.votingRoundFloor = max(m.votingRoundFloor, slot)
	m.latestRbSlot = slot
	m.latestRbHash = rbHash
	if seq != 0 {
		m.latestRbSeq = seq
	}
}

// setLatestRbPointLocked makes the tip a rollback or header invalidation left
// behind the latest RB. The origin point carries no hash and names no RB.
// Callers must hold mu.
func (m *VoteManager) setLatestRbPointLocked(point ocommon.Point) {
	if point.Slot != m.latestRbSlot ||
		!slices.Equal(point.Hash, m.latestRbHash.Bytes()) {
		m.cancelVotingRoundLocked()
	}
	m.latestRbSlot = point.Slot
	m.latestRbHash = lcommon.Blake2b256{}
	if len(point.Hash) == len(m.latestRbHash) {
		m.latestRbHash = lcommon.NewBlake2b256(point.Hash)
	}
}

// dropAnnouncementDerivedStateLocked removes the votes, tallies and dedup
// records that belong to the given announcing ranking blocks, and the
// endorser-block acquisitions those announcements were the only reason to
// keep. Callers must hold mu.
//
// It is keyed by announcing ranking block, not by slot, so a competing
// announcement at the same slot -- the replacement chain's -- keeps its own
// vote, tally and record. That is stricter than the slot-wide sweep
// handleRollback performs for block rollbacks, and it is what frees the
// (slot, voter) vote id so a re-vote on the replacement chain is accepted
// rather than being read as equivocation.
//
// A local vote already published to peers is not retracted: the prototype has
// no vote-retraction message, and none is needed. A vote names the announcing
// ranking block, so a peer whose chain does not hold that block does not tally
// it; peers that do hold it are on the fork we abandoned. Dropping the local
// copy is what matters, because it is what would otherwise keep occupying the
// vote id and be served to peers as if it were current.
func (m *VoteManager) dropAnnouncementDerivedStateLocked(
	invalidated map[lcommon.Blake2b256]struct{},
) int {
	droppedIds := make(map[lcommon.LeiosVoteId]struct{})
	keptEbs := make(map[lcommon.Blake2b256]struct{})
	for id, rec := range m.voteRecords {
		if _, ok := invalidated[rec.announcingRbHash]; ok {
			delete(m.voteRecords, id)
			droppedIds[id] = struct{}{}
		}
	}
	for key := range m.tallies {
		if _, ok := invalidated[key.announcingRbHash]; ok {
			delete(m.tallies, key)
		}
	}
	for rbHash := range invalidated {
		delete(m.validatedAnnouncements, rbHash)
	}
	if len(droppedIds) > 0 {
		m.filterVotesLocked(func(sv *storedVote) bool {
			_, dropped := droppedIds[lcommon.LeiosVoteId{
				SlotNo:  sv.vote.slotNo,
				VoterId: sv.vote.voterId,
			}]
			return !dropped
		})
	}
	// An acquired endorser block is kept while any surviving announcement
	// still refers to it: the same EB can be announced by more than one
	// ranking block, and re-fetching it would be wasted work.
	for _, record := range m.announcements {
		keptEbs[record.ebHash] = struct{}{}
	}
	for _, rec := range m.voteRecords {
		keptEbs[rec.ebHash] = struct{}{}
	}
	for ebHash := range m.acquiredEbs {
		if _, keep := keptEbs[ebHash]; !keep {
			delete(m.acquiredEbs, ebHash)
		}
	}
	return len(droppedIds)
}

// handleChainHeaderAnnouncement arms an announcement from the chainsync
// roll-forward header, roughly thirty slots before the announcing ranking
// block finishes applying.
//
// The announcing ranking block has not been validated or applied here and may
// still be rolled back. That is deliberate and matches what a Leios vote
// attests to: the vote binds the announced endorser block to the announcing
// ranking block's hash, not to that block's ledger validity. The header's
// *cryptography* is not optional, though: chain.Chain publishes this event
// only for a header it was given as crypto-verified, so a peer cannot arm a
// vote here for a ranking block nobody authenticated. If the header is
// later rolled back, handleRollback drops the announcement, the emitted vote,
// and its dedup marker together, exactly as it already does for announcements
// armed from block application, which also permits a re-vote on the
// replacement chain.
func (m *VoteManager) handleChainHeaderAnnouncement(
	evt chain.ChainHeaderAnnouncementEvent,
) {
	m.observeIssuedAnnouncement(
		evt.Slot,
		evt.RbHash,
		evt.EbHash,
		evt.Issuer,
		evt.Seq,
		evt.ArrivedAt,
	)
}

// handleChainBlock arms an announcement from an applied ranking block. It is a
// backstop for blocks that reach the chain without a chainsync roll-forward
// header (local forging, block replay); for announcements that did arrive by
// header, ObserveAnnouncement is idempotent and emitPrototypeVoteLocked
// dedups, so this is a no-op.
func (m *VoteManager) handleChainBlock(evt chain.ChainBlockEvent) {
	block, err := evt.Block.Decode()
	if err != nil {
		m.logger.Debug(
			"cannot decode chain block for leios announcement",
			"error",
			err,
		)
		return
	}
	header := block.Header()
	// The chain point carries the configured ranking-block identity; the
	// header's own hash is always the body-and-signature form, which differs
	// on full-CBOR networks.
	if len(evt.Point.Hash) != len(lcommon.Blake2b256{}) {
		return
	}
	rbHash := lcommon.NewBlake2b256(evt.Point.Hash)
	issuer := issuer.PoolKeyHash(header)
	announcer, ok := header.(interface {
		LeiosAnnouncement() (lcommon.Blake2b256, uint64, bool)
	})
	if !ok {
		m.recordLatestRb(header.SlotNumber(), rbHash, issuer, 0)
		return
	}
	ebHash, _, ok := announcer.LeiosAnnouncement()
	if !ok {
		m.recordLatestRb(header.SlotNumber(), rbHash, issuer, 0)
		return
	}
	m.observeIssuedAnnouncement(
		header.SlotNumber(), rbHash, ebHash, issuer, 0, time.Now(),
	)
}

// AnnouncementVotes reports the votes collected so far for the endorser block
// announced by the ranking block rbHash at slot, measured against the
// committee and quorum threshold of the epoch the announcement was made in.
// An error means that committee is unavailable, and the outcome of the
// announcement is then unknown rather than empty.
func (m *VoteManager) AnnouncementVotes(
	slot uint64,
	rbHash lcommon.Blake2b256,
	ebHash lcommon.Blake2b256,
) (AnnouncementVotes, error) {
	epoch, err := m.epochProvider.EpochForSlot(slot)
	if err != nil {
		return AnnouncementVotes{}, fmt.Errorf(
			"resolve announcing ranking block epoch: %w", err,
		)
	}
	entry, err := m.committeeAndParamsForEpoch(epoch)
	if err != nil {
		return AnnouncementVotes{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	votes := AnnouncementVotes{
		TotalActiveStake: entry.committee.TotalActiveStake,
		Threshold:        new(big.Rat).Set(entry.tau),
	}
	// Legacy slot-plus-EB-hash votes are tallied under a zero announcing
	// hash. A network votes with one scheme, so the larger tally is the
	// announcement's, never their sum.
	for _, announcing := range []lcommon.Blake2b256{
		rbHash, {},
	} {
		if tally, ok := m.tallies[tallyKey{
			slotNo:           slot,
			ebHash:           ebHash,
			announcingRbHash: announcing,
		}]; ok {
			votes.VerifiedStake = max(
				votes.VerifiedStake, tally.verifiedStake,
			)
		}
	}
	return votes, nil
}

// ObserveAnnouncement records the ranking-block identity used by current
// prototype votes and connects it to the announced EB.
func (m *VoteManager) ObserveAnnouncement(
	slot uint64,
	rbHash lcommon.Blake2b256,
	ebHash lcommon.Blake2b256,
) {
	m.observeAnnouncement(slot, rbHash, ebHash, 0, time.Now())
}

// ObserveAnnouncementArrival records when the ranking-block header rbHash,
// announcing endorser block ebHash at slot, reached this node outside the
// chain's header stream. The caller must have verified the header's
// cryptography (VRF, KES and operational certificate) before calling: the
// stamp moves the CIP-164 L_hdr header-arrival check, so an unauthenticated
// header must never set it.
//
// It never arms an announcement. Arming stays with the chain's
// crypto-verified header admission and with block application
// (handleChainHeaderAnnouncement, handleChainBlock); the stamp only lets
// that announcement keep the earliest authenticated arrival time. If the
// chain already armed the announcement, an earlier stamp lowers its
// arrival time in place.
//
// A report can reach the manager after the chain discarded the header it is
// for (invalidation or rollback). It is still an authenticated arrival of that
// header and is kept like any other, so a re-admission is timed from the
// header's earliest authenticated arrival; see retainDiscardedArrivalLocked.
func (m *VoteManager) ObserveAnnouncementArrival(
	slot uint64,
	rbHash lcommon.Blake2b256,
	ebHash lcommon.Blake2b256,
	arrivedAt time.Time,
) {
	if arrivedAt.IsZero() {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	m.prunePrototypeStateLocked(now)
	if record, ok := m.announcements[rbHash]; ok {
		if record.slot == slot && record.ebHash == ebHash &&
			arrivedAt.Before(record.arrivedAt) {
			record.arrivedAt = arrivedAt
			record.arrivalAuthenticated = true
			m.announcements[rbHash] = record
		}
		return
	}
	if existing, ok := m.announcementArrivals[rbHash]; ok {
		if existing.ebHash == ebHash && arrivedAt.Before(existing.arrivedAt) {
			existing.arrivedAt = arrivedAt
			m.announcementArrivals[rbHash] = existing
		}
		return
	}
	if len(m.announcementArrivals) >= announcementArrivalMaxEntries {
		return
	}
	m.announcementArrivals[rbHash] = announcementArrivalRecord{
		ebHash: ebHash, arrivedAt: arrivedAt, seenAt: now,
	}
}

// retainDiscardedArrivalLocked keeps the arrival time of an announcement the
// chain discarded (rollback, header invalidation) as an unconsumed stamp, so a
// re-admission of the same header is timed from its earliest authenticated
// arrival rather than from the re-admission.
//
// This matches the Haskell node, where the L_hdr check (AnnouncedLate) reads
// the announcement's age at first acceptance (Leios/AnnounceState.hs
// acceptedAnnouncementAge), and the accepted set is pruned only at the
// immutable tip, so a fork switch does not restart it; that set only ever
// holds validated announcements. Only an authenticated arrival is kept
// (record.arrivalAuthenticated): a time ObserveAnnouncement supplied proves
// nothing about the header and is dropped with the announcement, so a
// re-admission is then timed from the re-admission. No discard reason says
// the header was unauthentic, so a kept time stays an authenticated one. It
// only times the same header's own endorser block, and expires with
// voteStoreTTL and is bounded like any other stamp. Arming consumed any
// earlier stamp into record.arrivedAt, and a report for an armed header lowers
// the record in place, so the record's time is the earliest known one.
//
// Callers must hold m.mu.
func (m *VoteManager) retainDiscardedArrivalLocked(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
) {
	if record.arrivedAt.IsZero() || !record.arrivalAuthenticated {
		return
	}
	if _, ok := m.announcementArrivals[rbHash]; !ok &&
		len(m.announcementArrivals) >= announcementArrivalMaxEntries {
		return
	}
	m.announcementArrivals[rbHash] = announcementArrivalRecord{
		ebHash:    record.ebHash,
		arrivedAt: record.arrivedAt,
		seenAt:    record.seenAt,
	}
}

// observeAnnouncement is ObserveAnnouncement with the chain-mutation sequence
// number of the header admission that produced it. headerSeq is zero for
// announcements that did not come from the ordered header stream. Like
// ObserveAnnouncement it carries no proof of the header, so arrivedAt is not
// an authenticated arrival.
func (m *VoteManager) observeAnnouncement(
	slot uint64,
	rbHash lcommon.Blake2b256,
	ebHash lcommon.Blake2b256,
	headerSeq uint64,
	arrivedAt time.Time,
) {
	m.armAnnouncement(
		slot, rbHash, ebHash, lcommon.PoolKeyHash{}, headerSeq, arrivedAt,
		false,
	)
}

// observeIssuedAnnouncement arms an announcement from a header whose
// cryptography the chain verified (header admission, block application), with
// the header's issuer, which RB equivocation detection keys on. arrivedAt is
// an authenticated arrival.
func (m *VoteManager) observeIssuedAnnouncement(
	slot uint64,
	rbHash lcommon.Blake2b256,
	ebHash lcommon.Blake2b256,
	issuer lcommon.PoolKeyHash,
	headerSeq uint64,
	arrivedAt time.Time,
) {
	m.armAnnouncement(
		slot, rbHash, ebHash, issuer, headerSeq, arrivedAt, true,
	)
}

// armAnnouncement arms the announcement; authenticated says whether
// arrivedAt is the arrival of a crypto-verified header (see
// announcementRecord.arrivalAuthenticated).
func (m *VoteManager) armAnnouncement(
	slot uint64,
	rbHash lcommon.Blake2b256,
	ebHash lcommon.Blake2b256,
	issuer lcommon.PoolKeyHash,
	headerSeq uint64,
	arrivedAt time.Time,
	authenticated bool,
) {
	m.recordLatestRb(slot, rbHash, issuer, headerSeq)
	epoch, err := m.epochProvider.EpochForSlot(slot)
	if err != nil {
		m.logger.Debug(
			"cannot resolve announcing ranking block epoch",
			"error",
			err,
		)
		return
	}
	seenAt := time.Now()
	if arrivedAt.IsZero() {
		arrivedAt = seenAt
	}
	window, windowOpen := m.resolveVoteWindow(slot, epoch, seenAt)
	record := announcementRecord{
		slot: slot, epoch: epoch, issuer: issuer, ebHash: ebHash,
		seenAt: seenAt, arrivedAt: arrivedAt, headerSeq: headerSeq,
		arrivalAuthenticated: authenticated,
	}
	m.mu.Lock()
	m.prunePrototypeStateLocked(record.seenAt)
	// An authenticated header that reached this node before the chain armed
	// it -- a LeiosNotify announcement, or an earlier admission the chain
	// has since discarded -- arrived when it was first received, not when
	// the chain admitted it. The stamp is consumed here; a later discard
	// keeps the announcement's arrival time as a stamp again.
	if stamp, ok := m.announcementArrivals[rbHash]; ok {
		delete(m.announcementArrivals, rbHash)
		if stamp.ebHash == ebHash && stamp.arrivedAt.Before(record.arrivedAt) {
			record.arrivedAt = stamp.arrivedAt
			record.arrivalAuthenticated = true
		}
	}
	// The apply-path backstop re-observes announcements the header stream
	// already armed; keep the sequence that records where on the chain
	// this announcement came from rather than clearing it to zero.
	if existing, ok := m.announcements[rbHash]; ok {
		if existing.headerSeq > record.headerSeq {
			record.headerSeq = existing.headerSeq
		}
		if existing.arrivedAt.Before(record.arrivedAt) {
			record.arrivedAt = existing.arrivedAt
			record.arrivalAuthenticated = existing.arrivalAuthenticated
		}
		if record.issuer == (lcommon.PoolKeyHash{}) {
			record.issuer = existing.issuer
		}
	}
	m.announcements[rbHash] = record
	if windowOpen {
		m.openVoteWindowLocked(rbHash, record, window)
	}
	validated, ok := m.validatedAnnouncements[rbHash]
	ready := ok && validated.ebHash == ebHash
	pendingMap := m.removePendingAnnouncementLocked(rbHash)
	lifecycle := m.lifecycle
	m.mu.Unlock()
	if ready {
		m.emitPrototypeVote(rbHash, record, lifecycle)
	}
	for _, candidates := range pendingMap {
		for _, pending := range candidates {
			if err := m.handleResolvedPrototypeVote(
				pending.connKey,
				pending.vote,
				record,
			); err != nil {
				m.logger.Debug(
					"failed to handle queued prototype leios vote",
					"announcing_rb_hash", rbHash.String(),
					"voter_id", pending.vote.VoterId,
					"error", err,
				)
			}
		}
	}
}

// handleEpochTransition prunes committees, votes, and tallies older than
// the previous epoch. The previous epoch is retained so in-flight votes
// near the boundary remain servable.
func (m *VoteManager) handleEpochTransition(
	evt event.EpochTransitionEvent,
) {
	var keepFrom uint64
	if evt.NewEpoch >= 1 {
		keepFrom = evt.NewEpoch - 1
	}
	m.prototypeEmissionMu.Lock()
	defer m.prototypeEmissionMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.prunePrototypeStateLocked(time.Now())
	for epoch := range m.committees {
		if epoch < keepFrom {
			delete(m.committees, epoch)
		}
	}
	m.filterVotesLocked(func(sv *storedVote) bool {
		return sv.epoch >= keepFrom
	})
	for key, tally := range m.tallies {
		if tally.epoch < keepFrom {
			delete(m.tallies, key)
		}
	}
	// Records share the tally predicate (all votes in a tally share an
	// epoch), so record/tally pairs are dropped together.
	for id, rec := range m.voteRecords {
		if rec.epoch < keepFrom {
			delete(m.voteRecords, id)
		}
	}
	for rbHash, record := range m.announcements {
		if record.epoch < keepFrom {
			m.cancelLocalVoteTimerLocked(rbHash)
			delete(m.announcements, rbHash)
			delete(m.validatedAnnouncements, rbHash)
			delete(m.votedAnnouncements, rbHash)
			m.removePendingAnnouncementLocked(rbHash)
		}
	}
	for key, epoch := range m.equivocatingRbs {
		if epoch < keepFrom {
			delete(m.equivocatingRbs, key)
		}
	}
	for key, record := range m.observedRbs {
		if record.epoch < keepFrom {
			delete(m.observedRbs, key)
		}
	}
	for ebHash, record := range m.acquiredEbs {
		if record.epoch < keepFrom {
			delete(m.acquiredEbs, ebHash)
		}
	}
	m.updateRecordsGaugeLocked()
	m.logger.Debug(
		"pruned leios vote state at epoch transition",
		"new_epoch", evt.NewEpoch,
		"retained_votes", len(m.voteLog),
	)
}

// rollbackProtectedLocked returns the announcing ranking blocks, vote ids and
// endorser blocks that belong to announcements the ordered header stream armed
// *after* the chain mutation numbered rollbackSeq -- that is, state belonging
// to the chain that replaced the one being rolled back. A zero rollbackSeq
// means the rollback carries no sequence number and supersedes nothing, so
// nothing is protected. Callers must hold mu.
func (m *VoteManager) rollbackProtectedLocked(rollbackSeq uint64) (
	map[lcommon.Blake2b256]struct{},
	map[lcommon.LeiosVoteId]struct{},
	map[lcommon.Blake2b256]struct{},
) {
	rbs := make(map[lcommon.Blake2b256]struct{})
	ids := make(map[lcommon.LeiosVoteId]struct{})
	ebs := make(map[lcommon.Blake2b256]struct{})
	if rollbackSeq == 0 {
		return rbs, ids, ebs
	}
	for rbHash, record := range m.announcements {
		if record.headerSeq > rollbackSeq {
			rbs[rbHash] = struct{}{}
			ebs[record.ebHash] = struct{}{}
		}
	}
	if len(rbs) == 0 {
		return rbs, ids, ebs
	}
	for id, rec := range m.voteRecords {
		if _, ok := rbs[rec.announcingRbHash]; ok {
			ids[id] = struct{}{}
		}
	}
	return rbs, ids, ebs
}

// handleRollback drops votes and tallies past the rollback point and
// clears the committee memo: a rollback across an epoch boundary can
// change the stake snapshots committees derive from, and recomputation is
// cheap.
func (m *VoteManager) handleRollback(evt chain.ChainRollbackEvent) {
	m.prototypeEmissionMu.Lock()
	defer m.prototypeEmissionMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	if evt.Seq == 0 || evt.Seq >= m.latestRbSeq {
		m.setLatestRbPointLocked(evt.Point)
		if evt.Seq != 0 {
			m.latestRbSeq = evt.Seq
		}
	}
	// chain.update and the ordered header stream are delivered on
	// independent channels, so this rollback can arrive after the header
	// stream has already applied the matching invalidation *and* re-armed
	// the replacement chain's announcements -- which is systematic during
	// fork resolution, since it rolls back and then re-queues the peer's
	// fork headers. Everything below is keyed by slot, and the replacement
	// chain occupies the same slots, so an unguarded sweep would delete the
	// replacement chain's announcement, its vote, its tally and its dedup
	// record, losing serving and certificate inputs for a surviving vote.
	//
	// Protect exactly the state whose announcement the header stream armed
	// after this rollback. An unsequenced rollback (Seq 0) supersedes
	// nothing and protects nothing, so it prunes exactly as before.
	protectedRbs, protectedIds, protectedEbs := m.rollbackProtectedLocked(
		evt.Seq,
	)
	m.filterVotesLocked(func(sv *storedVote) bool {
		if sv.vote.slotNo <= evt.Point.Slot {
			return true
		}
		_, protected := protectedIds[lcommon.LeiosVoteId{
			SlotNo:  sv.vote.slotNo,
			VoterId: sv.vote.voterId,
		}]
		return protected
	})
	for key := range m.tallies {
		if key.slotNo <= evt.Point.Slot {
			continue
		}
		if _, protected := protectedRbs[key.announcingRbHash]; protected {
			continue
		}
		delete(m.tallies, key)
	}
	// Records share the tally predicate, so record/tally pairs are
	// dropped together and a re-vote for the replacement chain is
	// accepted instead of being mistaken for equivocation.
	for id, rec := range m.voteRecords {
		if id.SlotNo <= evt.Point.Slot {
			continue
		}
		if _, protected := protectedRbs[rec.announcingRbHash]; protected {
			continue
		}
		delete(m.voteRecords, id)
	}
	for rbHash, record := range m.announcements {
		if record.slot <= evt.Point.Slot {
			continue
		}
		if _, protected := protectedRbs[rbHash]; protected {
			continue
		}
		m.cancelLocalVoteTimerLocked(rbHash)
		delete(m.announcements, rbHash)
		m.retainDiscardedArrivalLocked(rbHash, record)
		delete(m.validatedAnnouncements, rbHash)
		delete(m.votedAnnouncements, rbHash)
		m.removePendingAnnouncementLocked(rbHash)
	}
	for ebHash, record := range m.acquiredEbs {
		if record.slot <= evt.Point.Slot {
			continue
		}
		if _, protected := protectedEbs[ebHash]; protected {
			continue
		}
		delete(m.acquiredEbs, ebHash)
	}
	m.updateRecordsGaugeLocked()
	m.committees = make(map[uint64]*epochEntry)
	// Bumping the generation extends the memo clear to computations already
	// in flight: one that started before this rollback read a stake snapshot
	// the rollback may have invalidated, and completeCommitteeComputation
	// declines to install it rather than letting it repopulate the memo that
	// was just cleared. In-flight claims themselves are left alone so their
	// waiters are still served and released.
	m.committeeGeneration++
	m.logger.Debug(
		"pruned leios vote state after rollback",
		"rollback_slot", evt.Point.Slot,
		"retained_votes", len(m.voteLog),
	)
}

// certificateBytes returns the CBOR size of a certificate, or zero when it
// cannot be encoded.
func certificateBytes(cert *lcommon.LeiosEbCertificate) int {
	if cert == nil {
		return 0
	}
	raw, err := cert.MarshalCBOR()
	if err != nil {
		return 0
	}
	return len(raw)
}
