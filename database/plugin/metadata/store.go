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

package metadata

import (
	"context"
	"errors"
	"math/big"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/nodesettings"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// ErrNotFound is the storage-neutral form of sql.ErrNoRows. Store
// implementations should use it internally and translate it to a
// model-specific error when the public method contract requires one.
var ErrNotFound = errors.New("metadata not found")

// ErrSyncStateTooLarge reports a sync_state value above the caller's byte
// limit. The value is not read.
var ErrSyncStateTooLarge = errors.New("sync state value exceeds size limit")

// ErrInterruptedBackfill refuses an API-mode store whose v0.94.2 Mithril
// bootstrap stopped while it was still writing API history. That history ends
// below the ledger tip and the pass leaves account rows it has yet to put
// back, so the store cannot be moved to the storage-role layout, and only the
// release that began the backfill can finish it. A store is refused before
// this version's schema migrations run: v0.94.2 does not open a store whose
// schema is newer than its own.
var ErrInterruptedBackfill = errors.New(
	"the database holds an interrupted Mithril metadata backfill " +
		"(sync_status is \"backfill\"), which this version cannot finish: " +
		"start dingo v0.94.2 on this database until it finishes the " +
		"backfill, then start this version again. Nothing was changed",
)

// The interfaces below are the compiled-in metadata provider contract
// (database/plugin/PLUGIN_DEVELOPMENT.md). A provider maintained outside this
// repository builds against a pinned module version, so adding a method or a
// parameter here breaks it at compile time on the version bump that carries
// the change.
//
// That break is the intended behaviour, not an oversight to be smoothed over.
// Several of these methods feed consensus-visible stake and reward
// arithmetic, where a provider that silently kept an older, narrower
// implementation would return an answer that is wrong rather than absent. A
// runtime capability probe or a defaulted shim would produce exactly that, so
// changes are made to the interface directly and a provider is required to
// fail the build until it implements them.

// LifecycleStore is the narrow lifecycle capability used by composition code.
type LifecycleStore interface {
	// Close closes the metadata store and releases all resources.
	Close() error
}

// SettingsStore owns singleton metadata about database and node state.
type SettingsStore interface {
	// GetNodeSettings returns the persisted immutable node settings, or
	// nil if the database has never been initialised.
	GetNodeSettings(ctx context.Context) (*types.NodeSettings, error)

	// SetNodeSettings persists the immutable node settings via an
	// idempotent insert that succeeds on repeated calls. If the row
	// already exists, implementations must not overwrite immutable
	// fields and should only populate network fields when they are
	// currently unset so callers like CheckNodeSettings can perform
	// a one-time network backfill.
	SetNodeSettings(context.Context, *types.NodeSettings) error

	// GetNodeSettingsGates returns the persisted node settings gate
	// values, keyed by gate name. These are the values enforced on every
	// startup by database/nodesettings.Evaluate; an empty result means no
	// gates have been recorded yet, which is normal before the first
	// successful start.
	GetNodeSettingsGates(ctx context.Context) (nodesettings.Values, error)

	// SetNodeSettingsGates persists gates, one row per gate, so that a
	// later call overwrites an earlier value for the same name. The
	// recorded epoch and slot are stamped on every row written by this
	// call and are zero when the write happens before the first block
	// has been processed. A nil or empty gates is a no-op.
	SetNodeSettingsGates(ctx context.Context,
		gates nodesettings.Values,
		recordedEpoch uint64,
		recordedSlot uint64,
	) error

	// InsertNodeSettingsGateIfAbsent persists a single gate only if no row
	// for name exists yet, returning whether this call created it. This is
	// SetNodeSettingsGates's conditional counterpart, used for a gate's
	// first-ever write specifically: two concurrent openers can both reach
	// SettingsStore with no gates persisted yet -- reachable in practice
	// only with a metadata plugin shared across processes by design
	// (postgres, mysql) -- and an unconditional upsert would let whichever
	// one commits last silently overwrite the other's value with no
	// record that a collision happened. A caller that gets inserted=false
	// lost the race and must re-read what is now actually persisted rather
	// than assume its own write took effect.
	InsertNodeSettingsGateIfAbsent(ctx context.Context,
		name string,
		value string,
		recordedEpoch uint64,
		recordedSlot uint64,
	) (inserted bool, err error)

	// InsertNodeSettingsGatesIfAbsent persists the complete first-fill set in
	// one metadata transaction. It returns false when another initializer
	// already claimed any member of the set; no partial set is committed.
	InsertNodeSettingsGatesIfAbsent(ctx context.Context,
		gates nodesettings.Values,
		recordedEpoch uint64,
		recordedSlot uint64,
	) (inserted bool, err error)
}

// TxnStore creates backend-owned read and write snapshots. It is named for
// database/types.Txn, the handle it hands out: TransactionStore is the
// chain-transaction domain, which is a different thing entirely.
type TxnStore interface {
	// Transaction creates a new metadata transaction on the write
	// connection pool, bound to ctx. Per database/sql's own BeginTx
	// contract, canceling ctx rolls the transaction back instead of
	// leaving it to a caller's eventual Commit/Rollback -- see the
	// sqlstore implementation's doc comment for exactly which
	// statements that covers today. Use ReadTransaction for read-only
	// access to avoid contending with writers. A nil ctx is treated as
	// context.Background().
	Transaction(ctx context.Context) types.Txn

	// ReadTransaction creates a read-only metadata transaction using
	// the read connection pool (when available), bound to ctx the same
	// way Transaction is. This avoids blocking on the write connection,
	// which is critical for operations like FindIntersect that must
	// complete within protocol timeouts.
	ReadTransaction(ctx context.Context) types.Txn
}

// SlotRangeStats is the canonical block coverage for an inclusive slot range.
// A zero Count means FirstSlot and LastSlot are also zero.
type SlotRangeStats struct {
	Count     int
	FirstSlot uint64
	LastSlot  uint64
}

// SlotRangeStore exposes the small aggregate surface used by API adapters.
// Keeping these queries here avoids leaking a concrete SQL or ORM handle out
// of a metadata provider.
type SlotRangeStore interface {
	CountTransactionsInSlotRange(
		startSlot uint64,
		endSlot uint64,
		txn types.Txn,
	) (int, error)

	GetBlockSlotRangeStats(
		startSlot uint64,
		endSlot uint64,
		txn types.Txn,
	) (SlotRangeStats, error)
}

// GovernanceStore owns the Conway governance surface: proposals and the
// votes cast on them, the constitutional committee, DReps, and the
// constitution. These are the tables a governance component needs and the
// only ones it should be able to reach.
//
// Treasury and reserves (SetNetworkState, the network-donation methods)
// stay on MetadataStore despite sitting among the governance sections
// there: they are ledger economics read by reward calculation, not
// governance state. ImportDrep likewise stays with the snapshot bulk-import
// cluster, and ClearDanglingDRepDelegations is a hardfork transition that
// updates both account state and the reverse delegator index.
type GovernanceStore interface {
	// Proposal and vote methods

	// GetGovernanceProposal retrieves a governance proposal by transaction hash and action index.
	GetGovernanceProposal(
		[]byte, // txHash
		uint32, // actionIndex
		types.Txn,
	) (*models.GovernanceProposal, error)

	// GetActiveGovernanceProposals retrieves all governance proposals that
	// are still in the active pool (not expired, not enacted, not marked
	// expired, not soft-deleted).
	GetActiveGovernanceProposals(
		uint64, // epoch
		types.Txn,
	) ([]*models.GovernanceProposal, error)

	// GetGovernanceProposalSet returns the Conway proposals set: every
	// proposal not yet enacted, dropped, or soft-deleted. An expired action
	// stays a member until the boundary that drops it.
	GetGovernanceProposalSet(
		types.Txn,
	) ([]*models.GovernanceProposal, error)

	// GetGovernanceProposalSetAtSlot is GetGovernanceProposalSet as the set
	// stood at slot: proposals added at or before it and not yet enacted,
	// dropped, or soft-deleted by then.
	GetGovernanceProposalSetAtSlot(
		uint64, // slot
		types.Txn,
	) ([]*models.GovernanceProposal, error)

	// GetRatifiedGovernanceProposals returns proposals that have been
	// ratified but not yet enacted. Used at epoch start by enactment.
	GetRatifiedGovernanceProposals(
		types.Txn,
	) ([]*models.GovernanceProposal, error)

	// GetEnactedGovernanceProposalsAt returns proposals that were enacted at
	// the given epoch-boundary slot. Used to replay enactment side effects when
	// stake reward pot reset is reapplied after a boundary commit crash.
	GetEnactedGovernanceProposalsAt(
		epoch uint64,
		slot uint64,
		txn types.Txn,
	) ([]*models.GovernanceProposal, error)

	// GetExpiringGovernanceProposals returns unratified proposals whose
	// `expires_epoch` is strictly less than the given epoch and that have
	// not yet been enacted, expired, or soft-deleted. Used at
	// epoch boundaries to mark proposals expired (ineligible for further
	// ratification). Their deposit is not returned yet -- see
	// GetExpiredAwaitingDropGovernanceProposals.
	GetExpiringGovernanceProposals(
		epoch uint64,
		txn types.Txn,
	) ([]*models.GovernanceProposal, error)

	// GetExpiredGovernanceProposalsAt returns proposals that were marked
	// expired at the given epoch-boundary slot. Used to replay the "mark
	// expired" side effect when a boundary commit crash requires
	// reprocessing the same boundary.
	GetExpiredGovernanceProposalsAt(
		epoch uint64,
		slot uint64,
		txn types.Txn,
	) ([]*models.GovernanceProposal, error)

	// GetExpiredAwaitingDropGovernanceProposals returns proposals that were
	// marked expired in a prior epoch but whose deposit has not yet been
	// returned. cardano-ledger does not refund an expired proposal's deposit
	// in the same epoch it is marked expired -- that happens one full epoch
	// later, the same one-epoch delay ratification has before enactment.
	// Used at epoch start, before marking any new proposals expired, to
	// return the deposit and finalize ("drop") proposals expired as of a
	// prior boundary. Only proposals whose expired_epoch is
	// strictly below the given epoch are returned, so a reprocessed
	// boundary cannot drop a proposal in the epoch that expired it.
	GetExpiredAwaitingDropGovernanceProposals(
		epoch uint64,
		txn types.Txn,
	) ([]*models.GovernanceProposal, error)

	// GetDroppedGovernanceProposalsAt returns proposals that were dropped
	// (deposit returned, finalized) at the given epoch-boundary slot. Used to
	// replay the deposit-return side effect when stake reward pot reset is
	// reapplied after a boundary commit crash.
	GetDroppedGovernanceProposalsAt(
		epoch uint64,
		slot uint64,
		txn types.Txn,
	) ([]*models.GovernanceProposal, error)

	// GetGovernanceProposalsRefundedAt returns the proposals whose deposit was
	// returned when epoch began: those enacted at epoch and those dropped at
	// epoch, excluding soft-deleted rows. Each is a refund candidate, not a
	// credited refund: a deposit whose return account was unregistered went
	// to the treasury and left no account credit. It reads by epoch alone,
	// unlike the replay getters above, because a reader outside the boundary
	// has no boundary slot to name. Each returned proposal carries the slot of
	// its own refund (EnactedSlot or DroppedSlot).
	GetGovernanceProposalsRefundedAt(
		epoch uint64,
		txn types.Txn,
	) ([]*models.GovernanceProposal, error)

	// GetLastEnactedGovernanceProposal returns the most recently enacted
	// proposal whose action_type is in the given set, or nil if none
	// exist. Callers pass the set of action types that share a chain
	// root per CIP-1694 (e.g., NoConfidence + UpdateCommittee together).
	// Used to resolve governance action chain roots at ratification
	// time.
	GetLastEnactedGovernanceProposal(
		actionTypes []uint8,
		txn types.Txn,
	) (*models.GovernanceProposal, error)

	// SetGovernanceProposal creates or updates a governance proposal.
	SetGovernanceProposal(
		*models.GovernanceProposal,
		types.Txn,
	) error

	// ClearGovernanceProposalRatification moves a proposal back to the active,
	// pending state at transitionSlot after a deterministic enactment
	// precondition failure.
	ClearGovernanceProposalRatification(
		txHash []byte,
		actionIndex uint32,
		transitionSlot uint64,
		txn types.Txn,
	) error

	// GetChildGovernanceProposals returns all active proposals whose parent
	// is the given proposal (matched by txHash + actionIndex). Only returns
	// proposals not yet enacted, expired, or soft-deleted. Used during
	// epoch boundary orphan sweeps to find dependents of enacted/expired
	// proposals and remove them transitively.
	GetChildGovernanceProposals(
		parentTxHash []byte,
		parentActionIdx uint32,
		txn types.Txn,
	) ([]*models.GovernanceProposal, error)

	// GetGovernanceVotes retrieves all votes for a governance proposal.
	GetGovernanceVotes(
		uint, // proposalID
		types.Txn,
	) ([]*models.GovernanceVote, error)

	// GetGovernanceVotesAtSlot is GetGovernanceVotes as the votes stood at
	// slot: votes cast at or before it and not deleted by then, each with
	// the value governance_vote_history records in effect at slot.
	GetGovernanceVotesAtSlot(
		uint, // proposalID
		uint64, // slot
		types.Txn,
	) ([]*models.GovernanceVote, error)

	// SetGovernanceVote records a vote on a governance proposal.
	SetGovernanceVote(
		*models.GovernanceVote,
		types.Txn,
	) error

	// DeleteGovernanceVotesForDrep removes current votes for one tagged DRep
	// from proposals active in the supplied epoch during deregistration.
	DeleteGovernanceVotesForDrep(
		uint8,
		[]byte,
		uint64,
		uint64,
		types.Txn,
	) (int, error)

	// DeleteGovernanceVotesForPools removes current votes of the given stake
	// pools from proposals active in the supplied epoch when the pools retire.
	DeleteGovernanceVotesForPools(
		[][]byte, // poolKeyHashes
		uint64, // epoch
		uint64, // deletedSlot
		types.Txn,
	) (int, error)

	// Committee methods

	// GetCommitteeMember retrieves a committee member by cold key.
	GetCommitteeMember(
		uint8, // cold credential tag
		[]byte, // coldKey
		uint64, // committee term start slot
		types.Txn,
	) (*models.AuthCommitteeHot, error)

	// GetActiveCommitteeMembers retrieves all active committee members.
	GetActiveCommitteeMembers(types.Txn) ([]*models.AuthCommitteeHot, error)
	// GetCommitteeHotAuthorizationsSince retrieves, per cold credential, the
	// latest authorization when it was recorded at or after the given slot.
	GetCommitteeHotAuthorizationsSince(
		uint64,
		types.Txn,
	) ([]*models.AuthCommitteeHot, error)

	// IsCommitteeMemberResigned checks if a committee member has resigned.
	IsCommitteeMemberResigned(
		uint8, // cold credential tag
		[]byte, // coldKey
		uint64, // committee term start slot
		types.Txn,
	) (bool, error)

	// GetResignedCommitteeMembers returns cold credentials with a resignation
	// recorded during each credential's selected membership term.
	GetResignedCommitteeMembers(
		[]models.CommitteeCredential,
		types.Txn,
	) (map[string]bool, error)

	// GetCommitteeAuthorizedCount returns the number of seated, non-resigned
	// committee members that hold a current hot-key authorization. Members
	// without a hot key are not counted and term expiry is not applied.
	GetCommitteeAuthorizedCount(types.Txn) (int, error)

	// Snapshot-imported committee member methods

	// SetCommitteeMembers stores committee members, both those imported from a
	// Mithril snapshot and those enacted by governance. The tagged cold
	// credential and added slot identify a historical membership row; later
	// removal and re-election create a new term.
	SetCommitteeMembers(
		[]*models.CommitteeMember,
		types.Txn,
	) error

	// SetCommitteeQuorum stores the quorum threshold enacted with a
	// committee update.
	SetCommitteeQuorum(*types.Rat, uint64, types.Txn) error

	// ClearCommitteeQuorum records that the committee has no
	// enacted quorum as of the given slot. Used by NoConfidence
	// enactment so GetCommitteeQuorum falls back to Conway genesis
	// until a subsequent UpdateCommittee sets a new quorum. A zero
	// quorum is a valid threshold and is distinct from this clear.
	ClearCommitteeQuorum(uint64, types.Txn) error

	// GetCommitteeQuorum retrieves the latest enacted committee quorum.
	// Returns (nil, nil) when no quorum has been enacted or when the
	// most recent record is a ClearCommitteeQuorum marker. A zero
	// threshold is returned as a non-nil rational.
	GetCommitteeQuorum(types.Txn) (*types.Rat, error)

	// GetAllGovernanceProposals returns every governance proposal row,
	// soft-deleted ones included, in no particular order.
	GetAllGovernanceProposals(
		types.Txn,
	) ([]*models.GovernanceProposal, error)

	// GetAllGovernanceVotes returns every governance vote row, soft-deleted
	// ones included, each with its proposal's transaction hash and action
	// index, in no particular order.
	GetAllGovernanceVotes(
		types.Txn,
	) ([]*models.GovernanceVoteRef, error)

	// LatestCommitteeQuorum returns the committee quorum row with the
	// highest added slot, whose Quorum is nil when it is a clear marker,
	// or nil when there is no row.
	LatestCommitteeQuorum(types.Txn) (*models.CommitteeQuorum, error)

	// LatestCommitteeResignations returns, for every cold credential with a
	// resignation, the resignation with the highest added slot.
	LatestCommitteeResignations(
		types.Txn,
	) ([]*models.ResignCommitteeCold, error)

	// GetCommitteeMembers retrieves all active (non-deleted)
	// snapshot-imported committee members.
	GetCommitteeMembers(types.Txn) ([]*models.CommitteeMember, error)

	// GetCommitteeMembersIncludeDeleted retrieves every committee
	// member row, including rows whose deleted_slot is set. Used to
	// distinguish "committee never seated" from "committee voted out
	// via NoConfidence" — the latter leaves every row soft-deleted,
	// which GetCommitteeMembers would hide.
	GetCommitteeMembersIncludeDeleted(
		types.Txn,
	) ([]*models.CommitteeMember, error)

	// DeleteCommitteeMembersAfterSlot removes committee state added
	// after the given slot and clears deleted_slot for any members
	// soft-deleted after that slot. Used during chain rollbacks.
	DeleteCommitteeMembersAfterSlot(uint64, types.Txn) error

	// SoftDeleteCommitteeMembers marks the given cold credentials
	// as removed by setting deleted_slot. Used by governance enactment
	// to remove members (UpdateCommittee/NoConfidence action).
	SoftDeleteCommitteeMembers(
		coldCredentials []models.CommitteeCredential,
		slot uint64,
		txn types.Txn,
	) error

	// SoftDeleteAllCommitteeMembers marks all active committee members as
	// removed. Used by governance enactment for NoConfidence actions.
	SoftDeleteAllCommitteeMembers(
		slot uint64,
		txn types.Txn,
	) error

	// DRep voting power and activity methods

	// InsertDrepIfAbsent inserts a minimal DRep row when no record
	// exists for the given full credential identity (tag + hash). If a
	// row already exists, it is left untouched: added_slot, anchor_url,
	// anchor_hash, and active are never overwritten. Used on the
	// vote-replay recovery path to recreate rows lost during
	// recovery/bootstrap without clobbering real registration metadata.
	InsertDrepIfAbsent(
		credentialTag uint8,
		cred []byte,
		slot uint64,
		url string,
		hash []byte,
		active bool,
		txn types.Txn,
	) error

	// GetDRepVotingPower calculates the voting power for a DRep by summing
	// the current stake of all delegated accounts, approximated from live
	// UTxO balance plus reward-account balance. credentialTag distinguishes
	// key (0) from script (1) DRep credentials that share the same hash.
	// expiryEpoch is the CIP-0163 reward-account inactivity gate: 0 excludes
	// no accounts (gate off, byte-identical to the pre-CIP query); >0
	// excludes accounts whose expiration_epoch is nonzero and less than
	// expiryEpoch.
	GetDRepVotingPower(
		uint8, // credentialTag
		[]byte, // drepCredential
		uint64, // expiryEpoch
		types.Txn,
	) (uint64, error)

	// GetDRepDelegators returns the stake credentials currently delegating
	// their voting power to the given DRep, in canonical (tag, hash) order.
	// This populates the `delegators` member of the GetDRepState ledger
	// query result. credentialTag distinguishes key (0) from script (1)
	// DRep credentials that share the same 28-byte hash.
	GetDRepDelegators(
		uint8, // credentialTag
		[]byte, // drepCredential
		types.Txn,
	) ([]models.StakeCredentialRef, error)

	// GetDRepDelegatorsAtSlot returns, for each of dreps (every DRep when
	// empty), the stake credentials delegating to it at slot, keyed by the
	// DRep's StakeCredentialRef.MapKey() and in canonical (tag, hash) order.
	// Accounts are read as GetAccountsByCredentialAtSlot reads them.
	GetDRepDelegatorsAtSlot(
		[]models.StakeCredentialRef, // dreps
		uint64, // slot
		types.Txn,
	) (map[string][]models.StakeCredentialRef, error)

	// GetDrepsAtSlot returns the given DReps (every DRep when refs is
	// empty) that were registered at slot, with the anchor and expiry they
	// had there. A row last written at or before slot with no later
	// drep_expiry_history entry is exact there; any other is derived as
	// RestoreDrepStateAtSlot derives it on rollback.
	GetDrepsAtSlot(
		[]models.StakeCredentialRef, // refs
		uint64, // slot
		types.Txn,
	) ([]*models.Drep, error)

	// GetDrepRegistrationDepositsAtSlot returns the deposit recorded against
	// the latest registration at or before slot of each of refs (every DRep
	// when empty), keyed by models.DrepDepositKey. A DRep with no such
	// registration, or a NULL deposit, is absent.
	GetDrepRegistrationDepositsAtSlot(
		[]models.StakeCredentialRef, // refs
		uint64, // slot
		types.Txn,
	) (map[string]uint64, error)

	// GetDRepVotingPowerBatch is the batch form of GetDRepVotingPower.
	// Returns a StakeCredentialRef.MapKey()-to-power map holding exactly the
	// credentials a counted account delegates to, at 0 when those delegators
	// hold no stake; a credential nobody delegates to is omitted. Use
	// StakeCredentialRef to carry both the tag and hash so that key-hash
	// and script-hash DReps sharing a 28-byte hash are tallied
	// independently. expiryEpoch is the CIP-0163
	// gate; see GetDRepVotingPower.
	GetDRepVotingPowerBatch(
		drepCredentials []models.StakeCredentialRef,
		expiryEpoch uint64,
		txn types.Txn,
	) (map[string]uint64, error)

	// GetDRepVotingPowerByType returns voting power grouped by DRep
	// delegation type. This is used for predefined DRep options such
	// as AlwaysAbstain and AlwaysNoConfidence, which do not have a
	// credential hash. Like GetDRepVotingPowerBatch, a type is present
	// exactly when a counted account delegates to it. expiryEpoch is the
	// CIP-0163 gate; see GetDRepVotingPower.
	GetDRepVotingPowerByType(
		drepTypes []uint64,
		expiryEpoch uint64,
		txn types.Txn,
	) (map[uint64]uint64, error)

	// UpdateDRepActivity updates the DRep's last activity epoch and
	// recalculates the expiry epoch. credentialTag distinguishes key (0)
	// from script (1) DRep credentials that share the same 28-byte hash.
	// slot is the slot of the activity; the new values are also recorded in
	// drep_expiry_history at it.
	UpdateDRepActivity(
		uint8, // credentialTag
		[]byte, // drepCredential
		uint64, // activityEpoch
		uint64, // inactivityPeriod
		uint64, // slot
		types.Txn,
	) error

	// BumpDormantDRepExpiries extends registered DRep expiries by one epoch
	// after a Conway epoch with no live governance proposals. The write is
	// recorded for rollback by RestoreDrepStateAtSlot.
	BumpDormantDRepExpiries(uint64, types.Txn) (int, error)

	// GetDormantDRepEpochs returns the consecutive no-proposal epoch count.
	GetDormantDRepEpochs(types.Txn) (uint64, error)

	// ResetDormantDRepEpochs clears the counter when a governance proposal is
	// processed and records the change for rollback.
	ResetDormantDRepEpochs(uint64, types.Txn) error

	// SetImportedDormantDRepEpochs initializes the counter from imported ledger
	// state at its anchor.
	SetImportedDormantDRepEpochs(uint64, types.Txn) error

	// GetExpiredDReps retrieves all active DReps whose expiry epoch is at
	// or before the given epoch.
	GetExpiredDReps(
		uint64, // epoch
		types.Txn,
	) ([]*models.Drep, error)

	// Constitution methods

	// GetConstitution retrieves the current constitution.
	GetConstitution(types.Txn) (*models.Constitution, error)

	// SetConstitution sets the constitution.
	SetConstitution(
		*models.Constitution,
		types.Txn,
	) error

	// DeleteConstitutionsAfterSlot removes constitutions added after the given slot
	// and clears deleted_slot for any that were soft-deleted after that slot.
	// This is used during chain rollbacks.
	DeleteConstitutionsAfterSlot(uint64, types.Txn) error

	// Proposal and vote rollback methods

	// DeleteGovernanceProposalsAfterSlot removes proposals added after the given slot
	// and clears deleted_slot for any that were soft-deleted after that slot.
	DeleteGovernanceProposalsAfterSlot(uint64, types.Txn) error

	// DeleteGovernanceVotesAfterSlot removes votes added after the given slot
	// and clears deleted_slot for any that were soft-deleted after that slot.
	DeleteGovernanceVotesAfterSlot(uint64, types.Txn) error

	// DRep registration and state methods

	// GetDrep retrieves a DRep by credential hash only (no tag filter).
	// Used for the protocol validation path where only a Blake2b224 hash
	// is available (e.g. LedgerView.DRepRegistration from gouroboros).
	GetDrep(
		[]byte, // credential
		bool, // includeInactive
		types.Txn,
	) (*models.Drep, error)

	// GetDrepByCredential retrieves a DRep using the full credential
	// identity: tag (0=key, 1=script) plus 28-byte hash. Use this for
	// all internal callers that know the credential type.
	GetDrepByCredential(
		uint8, // credentialTag
		[]byte, // credential
		bool, // includeInactive
		types.Txn,
	) (*models.Drep, error)

	// GetActiveDreps retrieves all active DReps.
	GetActiveDreps(types.Txn) ([]*models.Drep, error)

	// GetDreps retrieves every DRep row, including deregistered ones,
	// ordered by the credential's first on-chain appearance (earliest
	// registration, update, or delegation reference). Used by the
	// Blockfrost DRep list endpoint.
	GetDreps(types.Txn) ([]models.DrepListRow, error)
	GetDrepsPage(
		models.DrepListPageQuery,
		types.Txn,
	) ([]models.DrepListRow, int, error)

	// GetPredefinedDrepFirstSeenSlots returns the earliest delegation
	// added_slot per predefined DRep type (AlwaysAbstain,
	// AlwaysNoConfidence). Types never delegated to are absent.
	GetPredefinedDrepFirstSeenSlots(types.Txn) (map[uint64]uint64, error)

	// IsDrepDelegationTarget reports whether any vote-delegation
	// certificate names the key (tag 0) or script (tag 1) DRep credential.
	// A credential that was delegated to but never registered has no drep
	// row, yet Blockfrost still serves it as a DRep.
	IsDrepDelegationTarget(
		uint8, // credentialTag
		[]byte, // credential
		types.Txn,
	) (bool, error)

	// GetDrepRetirementSlot returns the slot of the deregistration
	// certificate that retired a DRep: its latest deregistration, when that
	// follows its latest registration by chain position. found is false when
	// no deregistration certificate retired it, including a DRep whose drep
	// row was made inactive without one (Mithril catch-up reconciliation).
	GetDrepRetirementSlot(
		credentialTag uint8,
		credential []byte,
		txn types.Txn,
	) (slot uint64, found bool, err error)

	// GetDrepLastRegistrationSlot returns the added_slot of the most
	// recent registration certificate for the DRep credential, or 0
	// when no registration certificate history exists. Blockfrost's
	// active_epoch reports the most recent registration, which the
	// mutable drep.added_slot cannot provide because update and
	// deregistration certificates overwrite it.
	GetDrepLastRegistrationSlot(
		uint8, // credentialTag
		[]byte, // credential
		types.Txn,
	) (uint64, error)

	// GetDrepLastRegistrationDeposit returns the deposit amount recorded
	// against the most recent registration certificate for the DRep
	// credential, or 0 when no registration certificate history exists.
	// The live drep row does not carry a deposit amount (registration and
	// deregistration certificates supply/refund it, but nothing persists
	// it on the current-state row), so deregistration-refund validation
	// must read it from the registration_drep history instead.
	GetDrepLastRegistrationDeposit(
		uint8, // credentialTag
		[]byte, // credential
		types.Txn,
	) (*uint64, error)

	// GetDrepLastRegistrationDeposits is the set form of
	// GetDrepLastRegistrationDeposit over the active DRep set: it returns
	// the most recent registration deposit of every DRep GetActiveDreps
	// reports, keyed by models.DrepDepositKey. Credentials with no
	// registration_drep row are absent from the map, which reads back as
	// the same 0 the singular form returns. Restricting it to the active
	// set matches the callers, which are all listing exactly that set, and
	// keeps the scan from growing with the registration history of DReps
	// that have since deregistered. Listing them one at a time otherwise
	// costs one query per DRep.
	GetDrepLastRegistrationDeposits(
		types.Txn,
	) (map[string]uint64, error)

	// GetDrepLastCertificateAnchors returns, for each DRep in credentials,
	// the anchor carried by its most recent registration or update
	// certificate, ordered by chain position, keyed by
	// models.StakeCredentialRef.MapKey. Unlike the drep row, whose anchor is
	// the ledger's and is empty once the DRep retires, this keeps the anchor
	// in force when the DRep retired. A DRep with neither certificate is
	// absent from the map; a certificate that carried no anchor yields an
	// empty URL. One query serves a whole list page.
	GetDrepLastCertificateAnchors(
		credentials []models.StakeCredentialRef,
		txn types.Txn,
	) (map[string]models.DrepCertificateAnchor, error)

	// CreateDrep inserts a Drep row directly. Used by callers (e.g.
	// fixture seeding from outside the plugin packages) that already
	// have a fully-populated model and want a single-row insert without
	// the registration-record side effects of ImportDrep.
	CreateDrep(types.Txn, *models.Drep) error

	// RestoreDrepStateAtSlot reverts DRep state to the given slot. DReps
	// registered only after the slot are deleted; remaining DReps have their
	// anchor and active status restored.
	RestoreDrepStateAtSlot(uint64, types.Txn) error
}

// UtxoStore owns the UTxO set: the ledger's live outputs, the spent-output
// history retained for rollback, and the address, credential, and asset
// lookups built over them. It is the whole of sqlstore's utxo.go, so a
// caller holding this interface can reach the utxo table and nothing else.
//
// Several methods here take or return a slot: the UTxO set is versioned by
// slot rather than replaced in place, so a spend marks a row deleted at a
// slot and a rollback un-marks it. Callers that only need the live set
// should prefer the Get/Iterate methods that already filter to it.
type UtxoStore interface {
	// AddUtxos adds one or more unspent transaction outputs to the database.
	AddUtxos(
		[]models.UtxoSlot,
		types.Txn,
	) error

	// ImportUtxos inserts UTxOs in bulk, ignoring duplicates.
	ImportUtxos([]models.Utxo, types.Txn) error

	// CreateUtxo inserts a Utxo row directly. The normal block-
	// application path uses AddUtxos with UtxoSlot inputs; this is
	// the simple-insert variant for callers that already have a
	// populated model.
	CreateUtxo(types.Txn, *models.Utxo) error

	// GetUtxo retrieves an unspent transaction output by transaction ID and index.
	GetUtxo(
		[]byte, // txId
		uint32, // idx
		types.Txn,
	) (*models.Utxo, error)

	// GetUtxoIncludingSpent retrieves a transaction output by
	// transaction ID and index, including spent outputs.
	GetUtxoIncludingSpent(
		[]byte, // txId
		uint32, // idx
		types.Txn,
	) (*models.Utxo, error)

	// GetUtxosByRefs retrieves multiple live unspent transaction outputs
	// by their (transaction ID, index) references in a single batch.
	// Refs with no matching live UTxO are simply absent from the result.
	GetUtxosByRefs(
		[]models.UtxoId, // refs
		types.Txn,
	) ([]models.Utxo, error)

	// GetUtxosByRefsAsOf retrieves the UTxOs matching refs as they stood at
	// atSlot: a row is included when its AddedSlot is at-or-before atSlot
	// and it was either never spent (DeletedSlot == 0) or was spent
	// strictly after atSlot. Refs with no matching row under that
	// predicate are simply absent from the result, the same as
	// GetUtxosByRefs.
	GetUtxosByRefsAsOf(
		refs []models.UtxoId,
		atSlot uint64,
		txn types.Txn,
	) ([]models.Utxo, error)

	// DeleteUtxo removes a single unspent transaction output.
	DeleteUtxo(models.UtxoId, types.Txn) error

	// DeleteUtxos removes multiple unspent transaction outputs.
	DeleteUtxos([]models.UtxoId, types.Txn) error

	// DeleteUtxosAfterSlot removes all UTxOs created after the given slot.
	DeleteUtxosAfterSlot(uint64, types.Txn) error

	// GetUtxosAddedAfterSlot retrieves all UTxOs added after the given slot.
	GetUtxosAddedAfterSlot(uint64, types.Txn) ([]models.Utxo, error)

	// GetLiveUtxosBySlot returns the references ({TxId, OutputIdx}) of all
	// live (unspent) UTxOs created at the given slot. Used by the
	// pruner to materialize block-referenced UTxO bytes before deleting the
	// source block.
	GetLiveUtxosBySlot(uint64, types.Txn) ([]models.UtxoId, error)

	// GetUtxosBySlot returns the references ({TxId, OutputIdx}) of every
	// UTxO created at the given slot, including rows with a spend
	// row. Used by the pruner in API storage mode to
	// materialize CBOR bytes for retained spent UTxOs before tombstoning
	// the source block, since API mode keeps spent rows past the stability
	// window for historical transaction queries.
	GetUtxosBySlot(uint64, types.Txn) ([]models.UtxoId, error)

	// GetUtxosByAddress retrieves coarse SQL candidates matching any of the
	// given address patterns (OR-joined, mirroring
	// GetUtxosByAddressWithOrdering). The database layer performs full
	// exact-address CBOR filtering when ExactAddress is set. An empty
	// patterns slice returns (nil, nil), matching the coordinated
	// Database.UtxosByAddress's empty-input handling. maxResults is an
	// optional bound on the number of candidate rows returned; zero or
	// negative means unbounded, and exceeding a positive bound yields
	// models.ErrTooManyUtxoResults instead of a silently truncated result.
	GetUtxosByAddress(
		[]models.UtxoAddressPattern,
		int,
		types.Txn,
	) ([]models.Utxo, error)

	// GetUtxosByAddressAsOf is GetUtxosByAddress as the outputs stood at
	// atSlot, using GetUtxosByRefsAsOf's predicate: a row is included when
	// its AddedSlot is at-or-before atSlot and it was either never spent or
	// was spent strictly after atSlot. It inherits GetUtxosByRefsAsOf's
	// ambiguity for an old atSlot, so callers must reject a point below
	// their retention floor before calling it.
	GetUtxosByAddressAsOf(
		patterns []models.UtxoAddressPattern,
		atSlot uint64,
		maxResults int,
		txn types.Txn,
	) ([]models.Utxo, error)

	// GetControlledAmountByCredential returns the sum of live UTxO
	// amounts controlled by the given stake credential.
	GetControlledAmountByCredential(uint8, []byte, types.Txn) (uint64, error)

	// HasUtxoByCredential reports whether any retained output, live or
	// spent, carries the given stake credential tag and hash. It reads only
	// metadata columns, never output CBOR.
	HasUtxoByCredential(uint8, []byte, types.Txn) (bool, error)

	// GetLiveUtxoLovelace returns the total lovelace of every live
	// (unspent) UTxO.
	GetLiveUtxoLovelace(types.Txn) (uint64, error)

	// GetUtxoPaymentScriptByCredential returns, for the given bounded set
	// of payment-key hashes previously observed under a stake credential,
	// whether each payment credential is a script hash (true) or a key
	// hash (false). Used by the Blockfrost account transactions endpoint
	// to reconstruct the exact address type for one page of (payment
	// address, transaction) rows without decoding UTxO CBOR or scanning
	// the credential's full history: paymentKeys is expected to be the
	// small (<= page size) distinct set drawn from an already-paginated
	// GetAddressTransactionsByCredential page. A payment key with no
	// matching UTxO row is omitted from the result; callers should
	// default to key-hash for any omitted key.
	GetUtxoPaymentScriptByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		[][]byte, // paymentKeys
		types.Txn,
	) (map[string]bool, error)

	// GetScriptLockedSupply returns the sum of lovelace held in live
	// UTxOs whose payment credential is a script. This is the network's
	// script-locked supply (blockfrost /network supply.locked), read from
	// the running total the UTxO writers maintain.
	GetScriptLockedSupply(types.Txn) (uint64, error)

	// GetUtxoBalanceByAddress returns the live-UTxO lovelace balance,
	// per-asset balances (ordered by policy id then name), and live UTxO
	// count for the given address. Payment-credential mode aggregates
	// across address forms. Exact mode returns
	// models.ErrExactAddressRequiresCbor; exact summaries use the coordinated
	// Database query path instead. The read stops with
	// models.ErrAddressBalanceLimit as soon as it visits more outputs or
	// accumulates more distinct assets than limits allow, and stops when the
	// transaction's context ends.
	GetUtxoBalanceByAddress(
		lcommon.Address,
		models.UtxoAddressMatchMode,
		models.AddressBalanceLimits,
		types.Txn,
	) (models.AddressBalance, error)
	// GetUtxoBalanceByExactAddress aggregates the lovelace, per-asset
	// balances (ordered by policy id then name) and count of the live
	// outputs whose utxo_address row holds the given rendered address. It
	// reads amount columns and asset_holding rows only, never output CBOR,
	// so it is exact only while utxo_address covers every output; see
	// Database.UtxoBalanceByExactAddress.
	GetUtxoBalanceByExactAddress(
		[]byte,
		types.Txn,
	) (models.AddressBalance, error)
	// GetUtxoBalanceByAddressAtSlot aggregates an exact address balance from
	// retained UTxOs that existed at the requested slot. It returns
	// models.ErrTooManyUtxoResults when more than maxResults UTxOs match.
	GetUtxoBalanceByAddressAtSlot(
		[]byte,
		uint64,
		int,
		types.Txn,
	) (models.AddressBalance, error)

	// GetUtxosByAddressWithOrdering runs q against live UTxOs with ordering
	// metadata. Snapshot-imported UTxOs without a producing transaction use
	// AddedSlot and block index zero. Keyset ordering uses the unique tuple
	// (slot, block_index, output_idx, tx_id). See
	// models.UtxoWithOrderingQuery. q must be non-nil.
	GetUtxosByAddressWithOrdering(
		*models.UtxoWithOrderingQuery,
		types.Txn,
	) ([]models.UtxoWithOrdering, error)

	// GetUtxoRefsByAddressWithOrdering returns the references of the UTxOs
	// GetUtxosByAddressWithOrdering would return for q, in the same order
	// and under the same bounds, reading no value columns or assets. q must
	// be non-nil.
	GetUtxoRefsByAddressWithOrdering(
		*models.UtxoWithOrderingQuery,
		types.Txn,
	) ([]models.UtxoId, error)

	// GetUtxosWithHistory returns both live and spent UTxOs matching q,
	// including their producing transaction position and producing/spending
	// block hashes. Snapshot-imported outputs without a producing transaction
	// retain AddedSlot as their position and have an empty producing block
	// hash. Exact-address patterns are coarse-filtered here by credential
	// and completed by the coordinated Database after it resolves output
	// CBOR, unless q.ExactAddressIndexed is set: then they are matched on the
	// utxo_address index, which drives the read when the query is a single
	// exact address. It sets an unset q.AssetPath to the asset access path
	// it chose, so later pages of q keep that path. q must be non-nil.
	GetUtxosWithHistory(
		*models.UtxoHistoryQuery,
		types.Txn,
	) ([]models.UtxoWithHistory, error)

	// CountUtxosByAddressWithOrdering returns the number of live UTxOs
	// matching q's SQL predicate, without materializing rows. It errors if
	// q's address patterns require CBOR-based exact-address filtering (see
	// models.RequiresExactAddressFilter), since that coarse predicate alone
	// would over-count. IndexedExactAddress is counted exactly in SQL.
	CountUtxosByAddressWithOrdering(
		*models.UtxoWithOrderingQuery,
		types.Txn,
	) (int, error)

	// GetUtxosByAssets retrieves all UTxOs that contain the specified assets.
	// Pass nil for assetName to match all assets under the policy, or empty []byte{} to match assets with empty names.
	GetUtxosByAssets(
		policyId []byte,
		assetName []byte,
		txn types.Txn,
	) ([]models.Utxo, error)
	GetAssetHolders(
		models.AssetHolderQuery,
		types.Txn,
	) ([]models.AssetHolder, int, error)
	GetUtxosMissingAddress(
		uint,
		int,
		types.Txn,
	) ([]models.Utxo, error)
	SetUtxoAddress(uint, []byte, types.Txn) error
	// GetUtxoAddresses returns the rendered address the API-mode utxo_address
	// index holds for each of the utxo row ids, keyed by id. An id without an
	// index row is absent from the map.
	GetUtxoAddresses([]uint, types.Txn) (map[uint][]byte, error)

	// SetUtxoDeletedAtSlot marks a UTxO as deleted at the given slot
	// and records the hash of the transaction that consumed it.
	SetUtxoDeletedAtSlot(
		input ledger.TransactionInput,
		deletedAtSlot uint64,
		spenderHash []byte,
		txn types.Txn,
	) error

	// SetUtxosNotDeletedAfterSlot marks all UTxOs created after the given slot as not deleted.
	SetUtxosNotDeletedAfterSlot(uint64, types.Txn) error
	GetSpentUtxosMissingAddressAfterSlot(
		uint64,
		uint,
		int,
		types.Txn,
	) ([]models.Utxo, error)

	// IterateLiveUtxos invokes fn once for each live UTxO row
	// (DeletedSlot == 0) in unspecified order. fn receives a
	// pointer to a row that is reused between callbacks — copy
	// out anything you intend to retain. Returning a non-nil
	// error from fn aborts iteration and that error is propagated
	// up. The intended callers iterate, classify, and (optionally)
	// hand a list of UtxoKeys to MarkUtxosDeletedAtSlot;
	// implementations are free to page or stream the underlying
	// query as long as the callback contract is honored.
	IterateLiveUtxos(
		txn types.Txn,
		fn func(*models.Utxo) error,
	) error

	// IterateAccounts invokes fn once for each account row, active or
	// not, in unspecified order.
	IterateAccounts(
		txn types.Txn,
		fn func(*models.Account) error,
	) error

	// ListPoolKeyHashes returns the key hash of every pool row,
	// registered or not.
	ListPoolKeyHashes(txn types.Txn) ([][]byte, error)

	// IterateDreps invokes fn once for each DRep row, active or not, in
	// unspecified order.
	IterateDreps(txn types.Txn, fn func(*models.Drep) error) error

	// IterateLiveDrepDelegators invokes fn once for each live
	// drep_delegator link.
	IterateLiveDrepDelegators(
		txn types.Txn,
		fn func(drep, stake models.StakeCredentialRef) error,
	) error

	// IterateAccountImportBaselines invokes fn once for each
	// account_import_baseline row, active or not, in unspecified order.
	IterateAccountImportBaselines(
		txn types.Txn,
		fn func(models.AccountImportBaselineRow) error,
	) error

	// IterateAccountWitnessSlots invokes fn once for each distinct slot at
	// which a credential has a witness: a row of a stake-witnessing
	// certificate table, an account_withdrawal_witness row or an
	// account_reward_delta withdrawal row, the set AccountLastWitnessSlots
	// reads, in unspecified order.
	IterateAccountWitnessSlots(
		txn types.Txn,
		fn func(ref models.StakeCredentialRef, slot uint64) error,
	) error

	// IterateStakeDelegationEvents invokes fn for each pool delegation
	// certificate of every stake credential, in unspecified order.
	IterateStakeDelegationEvents(
		txn types.Txn,
		fn func(models.StakeDelegationEventRow) error,
	) error

	// IterateAppliedTransactions invokes fn for each applied transaction, in
	// unspecified order. It is the source of the one-time move of the
	// transaction index into the LedgerDB.
	IterateAppliedTransactions(
		txn types.Txn,
		fn func(models.AppliedTransaction) error,
	) error

	// IterateLeiosClosureUtxoEffects invokes fn for each staked output a Leios
	// closure transaction created or spent whose context slot differs from
	// the slot it was applied at, in unspecified order.
	IterateLeiosClosureUtxoEffects(
		txn types.Txn,
		fn func(models.LeiosClosureUtxoEffect) error,
	) error

	// IterateAccountWitnessEffectiveSlots is IterateAccountWitnessSlots with
	// the slot each witness takes effect at, which a Leios closure's
	// transaction context moves before the slot it was applied at.
	IterateAccountWitnessEffectiveSlots(
		txn types.Txn,
		fn func(ref models.StakeCredentialRef, slot, effective uint64) error,
	) error

	// IterateAccountWithdrawalEffectiveSlots invokes fn once for each
	// distinct (credential, applied slot, effective slot) reward withdrawal
	// whose effective slot, the context slot of its Leios closure, is before
	// the slot it was applied at.
	IterateAccountWithdrawalEffectiveSlots(
		txn types.Txn,
		fn func(ref models.StakeCredentialRef, slot, effective uint64) error,
	) error

	// IterateUtxosAsOf invokes fn once for each UTxO row that was live as
	// of atSlot -- added at or before atSlot, and either never spent or
	// spent strictly after atSlot -- in unspecified order. fn receives a
	// pointer to a row that is reused between callbacks -- copy out
	// anything you intend to retain. Returning a non-nil error from fn
	// aborts iteration and that error is propagated up.
	//
	// Unlike IterateLiveUtxos, this has no indexed shortcut in this
	// schema: for atSlot near the live tip (the common caller, a pinned
	// LocalStateQuery point), "added_slot <= atSlot" matches nearly every
	// row ever created, live or already spent, so this is effectively a
	// full-table scan. A whole-UTxO walk on an acquired view pays it for a
	// tip acquire too, through UtxoRefsAsOfAfterID, so it can read in short
	// transactions as of the snapshot's tip.
	IterateUtxosAsOf(
		atSlot uint64,
		txn types.Txn,
		fn func(*models.Utxo) error,
	) error

	// IterateLiveUtxosContext is IterateLiveUtxos with the scan bound to
	// ctx, so cancellation stops it between rows while txn still supplies
	// the snapshot.
	IterateLiveUtxosContext(
		ctx context.Context,
		txn types.Txn,
		fn func(*models.Utxo) error,
	) error

	// IterateUtxosAsOfContext is IterateUtxosAsOf with the scan bound to
	// ctx, so cancellation stops it between rows while txn still supplies
	// the snapshot.
	IterateUtxosAsOfContext(
		ctx context.Context,
		atSlot uint64,
		txn types.Txn,
		fn func(*models.Utxo) error,
	) error

	// UtxoRefsAsOfAfterID returns up to limit UTxO rows live as of atSlot
	// (IterateUtxosAsOf's predicate) whose row id is greater than afterID,
	// in ascending id order, populating only ID, TxId and OutputIdx. Paging
	// on the row id lets a caller walk the whole set in short transactions:
	// a row keeps its id for its whole life, so a later page cannot return
	// a row an earlier page already did.
	UtxoRefsAsOfAfterID(
		ctx context.Context,
		atSlot uint64,
		afterID uint,
		limit int,
		txn types.Txn,
	) ([]models.Utxo, error)

	// MarkUtxosDeletedAtSlot marks every live UTxO row matching one
	// of refs as deleted at atSlot. Refs that don't match any live
	// row are silently ignored. Rollback un-deletion is handled by
	// SetUtxosNotDeletedAfterSlot.
	MarkUtxosDeletedAtSlot(
		txn types.Txn,
		refs []types.UtxoKey,
		atSlot uint64,
	) error
}

// LeiosClosureAccumulator identifies an accumulator that defers only API detail
// rows while keeping UTxO, stake, certificates and closure context immediate.
type LeiosClosureAccumulator interface {
	types.MetadataBatchAccumulator
	LeiosClosureRowsOnly() bool
}

// LeiosClosureBatcher is an optional performance capability. Providers without
// it keep the ordinary closure setter and exactly the same ledger effects.
type LeiosClosureBatcher interface {
	NewLeiosClosureBatchAccumulator() types.MetadataBatchAccumulator
	SetTransactionLeiosClosureBatched(
		lcommon.Transaction, ocommon.Point, uint32, map[int]uint64, bool,
		*uint64, types.MetadataBatchAccumulator, types.Txn, uint64,
	) error
}

// TransactionStore owns chain transactions: the transaction table, the
// per-transaction metadata it carries, and the address and metadata-label
// indexes derived from it.
//
// This is the chain-transaction domain, not TxnStore -- which creates the
// database transactions (database/types.Txn) that every method here takes
// as its final argument. The two names are close because the underlying
// concepts are, and mixing them up is the mistake this comment exists to
// prevent.
//
// CountTransactionsInSlotRange and GetBlockSlotRangeStats read the same
// tables but live on SlotRangeStore, which extracted them earlier for the
// API adapters.
type TransactionStore interface {
	// SumTransactionFeesInSlotRange sums the fee-pot contributions in the
	// inclusive slot range: declared fees of valid transactions plus
	// consumed collateral of phase-2-invalid transactions.
	SumTransactionFeesInSlotRange(
		uint64, // startSlot
		uint64, // endSlot
		types.Txn,
	) (uint64, error)

	// GetTransactionByHash retrieves a transaction by its hash.
	GetTransactionByHash(
		[]byte, // hash
		types.Txn,
	) (*models.Transaction, error)

	// GetTransactionSlotByHash returns the slot of the block that
	// contains the applied transaction with the given hash. The bool
	// result is false when no application row is recorded. Lighter than
	// GetTransactionByHash because it skips loading inputs/outputs/witnesses.
	GetTransactionSlotByHash(
		[]byte, // hash
		types.Txn,
	) (uint64, bool, error)

	// GetTransactionIDByHash returns the primary-key ID of the
	// transaction with the given hash. The bool result is false when
	// no such transaction is recorded. Used by UTxO recovery paths
	// that need to populate the producer transaction FK on rows they
	// re-import without paying the cost of loading every association.
	GetTransactionIDByHash(
		[]byte, // hash
		types.Txn,
	) (uint, bool, error)

	// GetTransactionMetadataByHash returns only the stored (API-mode)
	// CBOR metadata blob for the transaction with the given hash,
	// without loading any associations. Returns (nil, nil) when no such
	// transaction exists or when it has no metadata. Used by the asset
	// endpoint to resolve CIP-25 on-chain metadata without paying for
	// full transaction preloads.
	GetTransactionMetadataByHash(
		[]byte, // hash
		types.Txn,
	) ([]byte, error)

	// GetTransactionsByHashes retrieves transactions by their hashes.
	GetTransactionsByHashes(
		[][]byte, // hashes
		types.Txn,
	) ([]models.Transaction, error)

	// GetTransactionBlockHashes maps each applied transaction hash to the
	// hash of its block without loading the transactions' associations.
	// Keys are the raw transaction hash bytes as a string.
	GetTransactionBlockHashes(
		[][]byte, // hashes
		types.Txn,
	) (map[string][]byte, error)

	// GetTransactionsByBlockHash retrieves all transactions
	// for a given block hash, ordered by block_index.
	GetTransactionsByBlockHash(
		[]byte, // blockHash
		types.Txn,
	) ([]models.Transaction, error)

	// GetTransactionsByAddress retrieves transactions involving
	// the provided payment/staking credential pair with pagination and ordering,
	// optionally restricted to an inclusive (slot, block index) range.
	GetTransactionsByAddress(
		[]byte, // paymentKey
		uint8, // credentialTag
		[]byte, // stakingKey
		int, // limit
		int, // offset
		string, // order (asc|desc)
		*models.AddressTransactionPosition, // from (inclusive, nil = unbounded)
		*models.AddressTransactionPosition, // to (inclusive, nil = unbounded)
		types.Txn,
	) ([]models.Transaction, error)

	// CountTransactionsByAddress returns the total number of
	// transactions involving the provided payment/staking credential pair.
	CountTransactionsByAddress(
		[]byte, // paymentKey
		uint8, // credentialTag
		[]byte, // stakingKey
		types.Txn,
	) (int, error)

	// CountTransactionsByExactAddress returns the number of applied
	// transactions with an address_transaction row for the credential pair,
	// optionally within an inclusive (slot, block index) range, that produce,
	// spend, return as collateral or consume as collateral an output whose
	// utxo_address row holds the rendered address; a reference input does
	// not count. It reads only
	// utxo_address, so it is complete only in API storage mode once the
	// UTxO address backfill has finished.
	CountTransactionsByExactAddress(
		[]byte, // rendered address (Address.String())
		[]byte, // paymentKey
		uint8, // credentialTag
		[]byte, // stakingKey
		*models.AddressTransactionPosition, // from (inclusive, nil = unbounded)
		*models.AddressTransactionPosition, // to (inclusive, nil = unbounded)
		types.Txn,
	) (int, error)

	// GetTransactionsByExactAddress pages, in (slot, block index) order, the
	// transactions CountTransactionsByExactAddress counts. It has the same
	// utxo_address precondition.
	GetTransactionsByExactAddress(
		[]byte, // rendered address (Address.String())
		[]byte, // paymentKey
		uint8, // credentialTag
		[]byte, // stakingKey
		int, // limit
		int, // offset
		string, // order (asc|desc)
		*models.AddressTransactionPosition, // from (inclusive, nil = unbounded)
		*models.AddressTransactionPosition, // to (inclusive, nil = unbounded)
		types.Txn,
	) ([]models.Transaction, error)

	// CountTransactionsByPaymentCred returns the total number of
	// transactions involving the provided payment credential across every
	// address that carries it, regardless of staking part. paymentScript
	// selects a script credential rather than a key credential sharing the
	// hash. Used by the Blockfrost payment-credential (addr_vkh/script)
	// address lookups.
	CountTransactionsByPaymentCred(
		[]byte, // paymentKey
		bool, // paymentScript
		types.Txn,
	) (int, error)

	// CountTransactionsByPaymentKey returns the number of applied
	// transactions whose address_transaction rows carry the payment hash,
	// key or script, within an inclusive (slot, block index) range.
	CountTransactionsByPaymentKey(
		[]byte, // paymentKey
		*models.AddressTransactionPosition, // from (inclusive, nil = unbounded)
		*models.AddressTransactionPosition, // to (inclusive, nil = unbounded)
		types.Txn,
	) (int, error)

	// GetTransactionsByPaymentKey returns one page of the transactions
	// CountTransactionsByPaymentKey counts, each once, ordered by slot,
	// block index and transaction id.
	GetTransactionsByPaymentKey(
		[]byte, // paymentKey
		int, // limit
		int, // offset
		string, // order (asc|desc)
		*models.AddressTransactionPosition, // from (inclusive, nil = unbounded)
		*models.AddressTransactionPosition, // to (inclusive, nil = unbounded)
		types.Txn,
	) ([]models.Transaction, error)

	// GetAddressesByCredential retrieves the distinct payment credentials of
	// a stake credential, ordered by the first output paying each.
	GetAddressesByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		int, // limit
		int, // offset
		string, // order (asc|desc)
		types.Txn,
	) ([]models.AddressTransaction, error)

	// CountAddressesByCredential retrieves the total count of distinct address mappings for a stake credential.
	CountAddressesByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		types.Txn,
	) (int, error)

	// GetAddressTransactionsByCredential retrieves one page of (payment
	// address, transaction) association rows for a stake credential
	// tag/hash pair, ordered by (slot, tx_index, payment key hash) and
	// optionally bounded by an inclusive from/to (slot, tx_index) range
	// (nil = unconstrained on that side). This is the direct SQL page: no
	// caller-side fan-out or filtering is needed, so cost is bounded by
	// limit/offset rather than by the credential's full transaction
	// history.
	GetAddressTransactionsByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		int, // limit
		int, // offset
		string, // order (asc|desc)
		*models.AddressTransactionPosition, // from
		*models.AddressTransactionPosition, // to
		types.Txn,
	) ([]models.AccountTransactionAssociationRow, error)

	// CountAddressTransactionsByCredential retrieves the total count of
	// (payment address, transaction) association rows for a stake
	// credential tag/hash pair within the same optional from/to range.
	CountAddressTransactionsByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		*models.AddressTransactionPosition, // from
		*models.AddressTransactionPosition, // to
		types.Txn,
	) (int, error)

	// GetTransactionsByMetadataLabel retrieves transactions that include
	// metadata for the given label.
	GetTransactionsByMetadataLabel(
		uint64, // label
		int, // limit
		int, // offset
		bool, // descending
		types.Txn,
	) ([]models.Transaction, error)

	// CountTransactionsByMetadataLabel returns the total number of
	// transactions that include metadata for the given label.
	CountTransactionsByMetadataLabel(
		uint64, // label
		types.Txn,
	) (int, error)

	// ListMetadataLabelCounts returns the transaction metadata labels in use,
	// each with the number of transactions carrying it, in numeric label
	// order (highest first when descending). It skips offset labels and
	// returns at most limit; a limit of zero or less applies no limit.
	ListMetadataLabelCounts(
		int, // limit
		int, // offset
		bool, // descending
		types.Txn,
	) ([]models.MetadataLabelCount, error)

	// CountMetadataLabels returns the number of distinct transaction
	// metadata labels in use.
	CountMetadataLabels(types.Txn) (int, error)

	// SetTransaction stores a transaction with its metadata.
	SetTransaction(
		lcommon.Transaction,
		ocommon.Point,
		uint32, // idx
		map[int]uint64, // certDeposits: indexed by certificate position in tx.Certificates(); an absent key means the deposit is unknown and is stored as NULL, not zero
		bool, // skipWithdrawalWitness: elide the CIP-0163 account_withdrawal_witness insert (see BatchedTxIngestOpts.SkipWithdrawalWitnessWrite)
		types.Txn,
		uint64, // protocol major version
	) error

	// SetTransactionLeiosClosure stores a transaction on the Leios
	// endorser-block closure path. Identical to SetTransaction except a
	// consumed input already spent by a different transaction is a no-op
	// instead of ErrUtxoConflict, matching the reference ledger's
	// applyLeiosClosure (ValidateNone) on a legitimate cross-EB double-consume
	// (see BatchedTxIngestOpts.SkipConsumedInputRecovery).
	SetTransactionLeiosClosure(
		lcommon.Transaction,
		ocommon.Point,
		uint32, // idx
		map[int]uint64, // certDeposits
		bool, // skipWithdrawalWitness
		types.Txn,
		uint64, // protocol major version
	) error

	// SetTransactionLeiosClosureInContext applies a closure using the parent's
	// unticked slot while retaining point as its rollback owner.
	SetTransactionLeiosClosureInContext(
		lcommon.Transaction,
		ocommon.Point,
		uint32, // idx
		map[int]uint64, // certDeposits
		bool, // skipWithdrawalWitness
		uint64, // ledger context slot
		types.Txn,
		uint64, // protocol major version
	) error

	// NewBatchAccumulator creates a metadata-plugin-specific accumulator
	// for batched transaction ingestion.
	NewBatchAccumulator() types.MetadataBatchAccumulator

	// FlushBatch writes accumulated batched metadata rows.
	FlushBatch(
		types.MetadataBatchAccumulator,
		types.Txn,
	) error

	// SetTransactionBatched stores transaction metadata while accumulating
	// batchable rows into the provided accumulator for a later FlushBatch.
	SetTransactionBatched(
		lcommon.Transaction,
		ocommon.Point,
		uint32, // idx
		map[int]uint64, // certDeposits
		bool, // skipWithdrawalWitness: see SetTransaction
		types.MetadataBatchAccumulator,
		types.Txn,
		uint64, // protocol major version
	) error

	// SetGapBlockTransaction stores a mithril gap block's transaction and
	// its certificates, but no output rows or stake changes: the LedgerDB
	// UTxO set already reflects the block.
	SetGapBlockTransaction(
		lcommon.Transaction,
		ocommon.Point,
		uint32, // idx
		map[int]uint64, // certDeposits; see SetTransaction
		types.Txn,
		uint64, // protocol major version
	) error

	// SetGenesisTransaction stores a genesis transaction record.
	// Genesis transactions have no inputs, witnesses, or fees - just outputs.
	SetGenesisTransaction(
		hash []byte,
		blockHash []byte,
		outputs []models.Utxo,
		txn types.Txn,
	) error

	// GetTransactionHashesAfterSlot returns transaction hashes for transactions added after the given slot.
	// This is used for blob cleanup during rollback/truncation.
	GetTransactionHashesAfterSlot(uint64, types.Txn) ([][]byte, error)

	// DeleteTransactionsAfterSlot removes transaction records added after the given slot.
	// Child records are automatically removed via CASCADE constraints.
	DeleteTransactionsAfterSlot(uint64, types.Txn) error

	// DeleteAddressTransactionsAfterSlot removes address-transaction mappings
	// for transactions added after the given slot.
	DeleteAddressTransactionsAfterSlot(uint64, types.Txn) error

	// DeleteTransactionMetadataLabelsAfterSlot removes transaction metadata
	// label index records added after the given slot.
	DeleteTransactionMetadataLabelsAfterSlot(uint64, types.Txn) error
}

// EpochStore owns the epoch table: the per-epoch records that map slots to
// epochs and eras, and the rollback delete over them.
//
// Unlike the other domain interfaces this one is defined by its table
// rather than by an implementation file. sqlstore's operational.go holds
// these alongside tip, block nonces, datums, scripts, protocol parameters,
// network state, and sync state, so taking that file wholesale would
// produce something that is not a domain at all. Those other groups are
// their own future extractions.
type EpochStore interface {
	// SetEpoch sets epoch information.
	SetEpoch(
		uint64, // slot
		uint64, // epoch
		[]byte, // nonce
		[]byte, // evolvingNonce
		[]byte, // candidateNonce
		[]byte, // lastEpochBlockNonce
		uint, // era
		uint, // slotLength
		uint, // lengthInSlots
		types.Txn,
	) error

	// GetEpochsByEra retrieves all epochs for a given era.
	GetEpochsByEra(uint, types.Txn) ([]models.Epoch, error)

	// GetEpoch retrieves a single epoch by its ID.
	// Returns nil if the epoch is not found.
	GetEpoch(uint64, types.Txn) (*models.Epoch, error)

	// GetEpochs retrieves all epochs.
	GetEpochs(types.Txn) ([]models.Epoch, error)

	// GetLatestEpoch retrieves the epoch with the greatest ID without reading
	// the others. Returns nil if no epoch is stored.
	GetLatestEpoch(types.Txn) (*models.Epoch, error)

	// GetEpochBySlot retrieves the epoch containing the given slot.
	// Returns nil if no matching epoch exists.
	GetEpochBySlot(uint64, types.Txn) (*models.Epoch, error)

	// DeleteEpochsAfterSlot removes all epoch entries whose start slot
	// is after the given slot. Used during chain rollback to discard
	// epoch nonces that were computed from rolled-back blocks.
	DeleteEpochsAfterSlot(uint64, types.Txn) error
}

// StakeSnapshotStore owns the stake snapshots taken at epoch boundaries:
// per-pool snapshot rows, the epoch summaries computed from them, and the
// historical per-boundary stake used to reconstruct an earlier epoch's
// view.
//
// Live stake is not here. sqlstore's live_stake.go rebuilds
// reward_live_stake from the current utxo, account, and certificate tables
// to feed reward calculation; its subject is what the stake is now, not
// what a boundary recorded it as, and it migrates with the reward domain.
type StakeSnapshotStore interface {
	// GetStakeByPoolsAtSlot returns delegated stake for multiple pools at a
	// historical slot. It uses certificate history plus slot-aware UTxO
	// liveness so epoch-boundary stake snapshots do not read current live
	// stake for an older boundary. expiryEpoch and inactivityPeriod drive the
	// CIP-0163 reward-account inactivity gate: 0 disables it (result
	// byte-identical to pre-CIP); otherwise expiration is reconstructed from
	// witness history at slot and credentials expired before expiryEpoch are
	// excluded.
	GetStakeByPoolsAtSlot(
		[][]byte, // poolKeyHashes
		uint64, // slot
		uint64, // expiryEpoch (0 = gate off)
		uint64, // inactivityPeriod
		types.Txn,
	) (map[string]uint64, map[string]uint64, error)

	// GetEpochBoundaryStakeByPools is GetStakeByPoolsAtSlot with epoch-boundary
	// (SNAP) reward semantics: reward credits recorded at boundarySlot (which is
	// snapshotSlot+1) are retained unless they are marked
	// AccountRewardDelta.PostSnapshot. That reproduces what the authoritative
	// SNAP-point capture observes — the delayed reward update applied at the
	// boundary, and none of the POOLREAP/MIR/enactment credits that follow it.
	// Only the epoch-boundary mark-snapshot fallback may use this; use
	// GetStakeByPoolsAtSlot for a plain "stake at slot" query.
	// incomingEraID supplies the hard-fork result when the caller is inside the
	// rollover transaction before the incoming epoch row has been inserted;
	// nil resolves it from the epoch table.
	GetEpochBoundaryStakeByPools(
		[][]byte, // poolKeyHashes
		uint64, // snapshotSlot
		uint64, // boundarySlot
		*uint, // incomingEraID (nil resolves it from epoch rows)
		uint64, // expiryEpoch (0 = gate off)
		uint64, // inactivityPeriod
		types.Txn,
	) (map[string]uint64, map[string]uint64, error)

	// GetEpochBoundaryRewardStakeInputsForPools returns the positive
	// per-credential reward basis for the same epoch boundary as
	// GetEpochBoundaryStakeByPools, aggregated from the identical CTE. Pairing
	// the two keeps the reward basis and the leader-election pool totals in exact
	// agreement — same credential set, same slot-accurate values — regardless of
	// the CIP-0163 gate, instead of mixing a historical leader total with a live
	// reward aggregate.
	GetEpochBoundaryRewardStakeInputsForPools(
		[][]byte, // poolKeyHashes
		uint64, // snapshotSlot
		uint64, // boundarySlot
		*uint, // incomingEraID (nil resolves it from epoch rows)
		uint64, // expiryEpoch (0 = gate off)
		uint64, // inactivityPeriod
		types.Txn,
	) ([]*models.RewardStakeInput, error)

	// GetEpochBoundaryDelegatedPoolKeyHashes returns every pool key hash the
	// boundary reconstruction attributes stake to at the snapshot slot,
	// including pools that are no longer registered. It is the historical-path
	// counterpart of GetDelegatedPoolKeyHashes, and exists for the same reason:
	// the sigma_a denominator must be enumerated from delegations, not from the
	// stake-pool set.
	GetEpochBoundaryDelegatedPoolKeyHashes(
		uint64, // snapshotSlot
		uint64, // boundarySlot
		types.Txn,
	) ([][]byte, error)

	// GetPointerStakeInputsForPools returns the per-credential stake held at a
	// pointer address for pools in poolKeyHashes, resolved and delegated as of
	// slot. It is additive: the caller adds it to what
	// GetLiveStakeInputsForPools returned, because reward_live_stake never
	// carries pointer-derived UTxO stake -- attribution depends on certificate
	// history at slot, not on anything the live aggregate's incremental
	// maintenance can express. boundarySlot is the epoch-boundary era gate
	// (0 = no boundary; see GetEpochBoundaryStakeByPools), and expiryEpoch
	// drives the same live CIP-0163 gate GetLiveStakeInputsForPools applies.
	GetPointerStakeInputsForPools(
		[][]byte, // poolKeyHashes
		uint64, // slot
		uint64, // boundarySlot (0 = no boundary)
		uint64, // expiryEpoch (0 = gate off)
		types.Txn,
	) ([]*models.RewardStakeInput, error)

	// GetPoolOwnerStakeAtSlot returns historical stake for the requested pool
	// owner key hashes, keyed by pool plus credential. An owner is included only
	// when that credential was delegated to the pool at the requested slot.
	// expiryEpoch drives the CIP-0163 inactivity gate (0 = gate off), and
	// inactivityPeriod reconstructs expiration from historical witnesses.
	GetPoolOwnerStakeAtSlot(
		[][]byte, // ownerKeyHashes
		uint64, // slot
		uint64, // expiryEpoch (0 = gate off)
		uint64, // inactivityPeriod
		types.Txn,
	) (map[string]uint64, error)

	// SavePoolStakeSnapshot saves a single pool stake snapshot.
	SavePoolStakeSnapshot(
		*models.PoolStakeSnapshot,
		types.Txn,
	) error

	// SavePoolStakeSnapshots saves multiple pool stake snapshots in batch.
	SavePoolStakeSnapshots(
		[]*models.PoolStakeSnapshot,
		types.Txn,
	) error

	// GetPoolStakeSnapshot retrieves a specific pool's stake snapshot for an epoch.
	GetPoolStakeSnapshot(
		uint64, // epoch
		string, // snapshotType ("mark", "set", or "go")
		[]byte, // poolKeyHash
		types.Txn,
	) (*models.PoolStakeSnapshot, error)

	// GetPoolStakeSnapshotsByEpoch retrieves all pool stake snapshots for an epoch.
	GetPoolStakeSnapshotsByEpoch(
		uint64, // epoch
		string, // snapshotType
		types.Txn,
	) ([]*models.PoolStakeSnapshot, error)

	// GetPoolStakeSnapshotsByEpochBounded retrieves at most maxRows pool
	// stake snapshots for an epoch.
	GetPoolStakeSnapshotsByEpochBounded(
		uint64, // epoch
		string, // snapshotType
		int, // maxRows
		types.Txn,
	) ([]*models.PoolStakeSnapshot, error)

	// GetPoolStakeSnapshotsForPools retrieves the snapshot rows for just the
	// pools named, for a caller wanting a bounded subset rather than a whole
	// epoch. A pool the snapshot has no row for is absent from the result.
	// The read is chunked rather than issued once per pool named.
	GetPoolStakeSnapshotsForPools(
		uint64, // epoch
		string, // snapshotType
		[][]byte, // poolKeyHashes
		types.Txn,
	) ([]*models.PoolStakeSnapshot, error)

	// GetTotalActiveStake returns the sum of all pool stakes for an epoch.
	GetTotalActiveStake(
		uint64, // epoch
		string, // snapshotType
		types.Txn,
	) (uint64, error)

	// SaveEpochSummary saves an epoch summary.
	SaveEpochSummary(
		*models.EpochSummary,
		types.Txn,
	) error

	// GetEpochSummary retrieves the summary for a specific epoch.
	GetEpochSummary(
		uint64, // epoch
		types.Txn,
	) (*models.EpochSummary, error)

	// GetLatestEpochSummary retrieves the most recent epoch summary.
	GetLatestEpochSummary(types.Txn) (*models.EpochSummary, error)

	// DeletePoolStakeSnapshotsForEpoch deletes snapshots for a specific epoch and type.
	DeletePoolStakeSnapshotsForEpoch(
		uint64, // epoch
		string, // snapshotType
		types.Txn,
	) error

	// DeletePoolStakeSnapshotsAfterEpoch deletes all snapshots after a given epoch.
	DeletePoolStakeSnapshotsAfterEpoch(uint64, types.Txn) error

	// DeletePoolStakeSnapshotsBeforeEpoch deletes all snapshots before a given epoch.
	DeletePoolStakeSnapshotsBeforeEpoch(uint64, types.Txn) error

	// DeleteEpochSummariesAfterEpoch deletes all epoch summaries after a given
	// epoch, for discarding boundaries that a rollback rewound. Rollback calls
	// it with the newest surviving epoch so a summary for an epoch the chain no
	// longer reached cannot be served.
	//
	// There is deliberately no before-epoch counterpart. epoch_summary is one
	// small row per epoch and is retained for the life of the database, unlike
	// the per-pool snapshot and reward-input rows that cleanupOldSnapshots
	// prunes to the rotation window.
	DeleteEpochSummariesAfterEpoch(uint64, types.Txn) error
}

// CertificateStore owns on-chain certificates: the certs table and its
// per-certificate-type detail tables, move-instantaneous-rewards
// certificates, genesis delegations, and the rollback delete across them.
//
// The per-credential history readers here are certificate readers despite
// their Account names -- each joins certs to a stake_* certificate table.
// Their neighbours in sqlstore's account_history.go that read
// account_reward_delta or the account witness tables are account and
// reward state, not certificates, and stay on MetadataStore.
type CertificateStore interface {
	// GetMIRCertsInSlotRange returns the processed effects of all MIR
	// certificates whose added_slot is >= startSlot and < endSlot. Used to
	// apply the Shelley-era INSTANT rule at each epoch boundary.
	GetMIRCertsInSlotRange(
		startSlot, endSlot uint64,
		txn types.Txn,
	) ([]models.MIREffect, error)

	// GetStakeRegistrationsByCredential retrieves stake registration certificates
	// using the full credential identity: credential tag plus 28-byte hash.
	GetStakeRegistrationsByCredential(
		uint8, // credentialTag
		[]byte, // stakeKey
		types.Txn,
	) ([]lcommon.StakeRegistrationCertificate, error)

	// GetGenesisDelegationForSlot returns the latest genesis-key delegation
	// certificate for genesisHash that has taken effect by blockSlot: one
	// whose certificate slot plus stabilityWindow is at or below it.
	GetGenesisDelegationForSlot(
		[]byte, // genesisHash
		uint64, // blockSlot
		uint64, // stabilityWindow
		types.Txn,
	) (*models.GenesisDelegation, error)

	// GetGenesisDelegationsInSlotRange returns the genesis-key delegation
	// certificates with a certificate slot from fromSlot through uptoSlot
	// inclusive, oldest first.
	GetGenesisDelegationsInSlotRange(
		uint64, // fromSlot
		uint64, // uptoSlot
		types.Txn,
	) ([]models.GenesisDelegation, error)

	// GetAccountDelegationHistoryByCredential retrieves delegation history
	// rows for a stake credential tag/hash pair.
	GetAccountDelegationHistoryByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		int, // limit
		int, // offset
		string, // order (asc|desc)
		types.Txn,
	) ([]models.AccountDelegationHistoryRow, error)

	// CountAccountDelegationHistoryByCredential retrieves the total count of
	// delegation history rows for a stake credential tag/hash pair.
	CountAccountDelegationHistoryByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		types.Txn,
	) (int, error)

	// GetAccountRegistrationHistoryByCredential retrieves registration history
	// rows for a stake credential tag/hash pair.
	GetAccountRegistrationHistoryByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		int, // limit
		int, // offset
		string, // order (asc|desc)
		types.Txn,
	) ([]models.AccountRegistrationHistoryRow, error)

	// GetLatestAccountRegistrationAtOrBefore returns the newest registration
	// history row for a stake credential whose AddedSlot is at or before
	// slot, ordered as GetAccountRegistrationHistoryByCredential orders them,
	// or nil when there is none. It does not consult the import baseline.
	GetLatestAccountRegistrationAtOrBefore(
		credentialTag uint8,
		stakingKey []byte,
		slot uint64,
		txn types.Txn,
	) (*models.AccountRegistrationHistoryRow, error)

	// CountAccountRegistrationHistoryByCredential retrieves the total count of
	// registration history rows for a stake credential tag/hash pair.
	CountAccountRegistrationHistoryByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		types.Txn,
	) (int, error)

	// DeleteCertificatesAfterSlot removes all certificate records added after
	// the given slot. This is used during chain rollbacks to undo certificate
	// state changes.
	DeleteCertificatesAfterSlot(uint64, types.Txn) error

	// SetCommitteeAuthImmutableSlot records the live rollback-safe immutable
	// slot -- the slot of the block securityParam blocks behind the current
	// tip -- that committee hot-key authorization pruning uses to bound its
	// retention window. known false means no live value is available and
	// pruning falls back to its slot-window assumption alone. The
	// certificate store cannot resolve this itself (sqlstore cannot import
	// chain), so a periodic caller outside the database package pushes it in;
	// see committee_prune.go for the retention rule this feeds.
	SetCommitteeAuthImmutableSlot(slot uint64, known bool)
}

// MetadataStore composes every capability for callers that predate the
// split. New components should depend on the smallest domain interface they
// consume instead; this composition exists so that adding one does not break
// the callers and backends that still take the whole surface.
//
// What remains declared here is what has not been extracted yet: accounts,
// pools, rewards and live stake, protocol parameters, block nonces, datums
// and scripts, assets, treasury/reserves and donations, Midnight indexer
// state, sync state, and backfill checkpoints. Each is a future domain on
// the same terms as the ones above -- drawn to an sqlstore implementation
// file where one exists, composed back in here, and with its callers moved
// to the narrow interface in the same change.
type MetadataStore interface {
	LifecycleStore
	SettingsStore
	TxnStore
	CertificateStore
	EpochStore
	GovernanceStore
	StakeSnapshotStore
	TransactionStore
	UtxoStore
	HistoryStore

	// Bulk import methods (ledger state restore from snapshot)

	// ImportAccount upserts an account (insert or update delegation
	// fields on conflict).
	ImportAccount(*models.Account, types.Txn) error
	// GetAccountImportRegistrationByCredential returns the virtual
	// registration captured by an imported account baseline.
	GetAccountImportRegistrationByCredential(
		uint8,
		[]byte,
		types.Txn,
	) (*models.AccountImportRegistration, error)

	// ImportPool upserts a pool and creates a registration record.
	ImportPool(
		*models.Pool,
		*models.PoolRegistration,
		types.Txn,
	) error

	// ImportDrep upserts a DRep and creates a registration record.
	ImportDrep(
		*models.Drep,
		*models.RegistrationDrep,
		types.Txn,
	) error

	// CreateAccount inserts an Account row directly. See CreateDrep
	// for the rationale; this is the simple-insert sibling of
	// ImportAccount.
	CreateAccount(types.Txn, *models.Account) error

	// RenewAccountExpirations sets expiration_epoch for every existing
	// account row matching one of refs (CIP-0163 delegator-inactivity
	// mechanism). A ref with no matching account row is ignored: an
	// account must already be registered to have an expiration. Callers
	// handling an ordinary witness pass currentEpoch + delegatorInactivity,
	// which moves expiration forward. Rollback recomputation may instead lower
	// expiration or reset it to zero to restore the value at the rollback point.
	RenewAccountExpirations(
		refs []models.StakeCredentialRef,
		expirationEpoch uint64,
		txn types.Txn,
	) error

	// AccountLastWitnessSlots returns, per requested credential, the greatest
	// witnessing added_slot <= maxSlot across the stake-witnessing certificate
	// tables and reward-withdrawal history. Withdrawal history is the
	// account_reward_delta rows where withdrawal = TRUE, one per withdrawal
	// with zero-amount ones included, and account_withdrawal_witness rows —
	// together with the certificate tables, this is the CIP-0163 witness set.
	// The result is
	// keyed by StakeCredentialRef.MapKey(); a credential with no witness <=
	// maxSlot is absent from the map. Used by the ledger's rollback expiration
	// recomputation to find each affected account's surviving witness slot.
	AccountLastWitnessSlots(
		refs []models.StakeCredentialRef,
		maxSlot uint64,
		txn types.Txn,
	) (map[string]uint64, error)

	// AccountsWitnessedAfterSlot returns the distinct reward-account
	// credentials with a stake-witnessing certificate OR a reward withdrawal
	// at added_slot > slot — the CIP-0163 rollback affected set. Withdrawals
	// come from account_reward_delta withdrawal rows (zero-amount ones
	// included) and account_withdrawal_witness rows. Callers must invoke it
	// before deleting rolled-back certificate, withdrawal-witness, and
	// reward-delta rows, since those are exactly the rows it inspects.
	AccountsWitnessedAfterSlot(
		slot uint64,
		txn types.Txn,
	) ([]models.StakeCredentialRef, error)

	// StampAllActiveAccountExpirations sets expiration_epoch = expirationEpoch
	// for every active account. Used once at CIP-0163 activation to give every
	// pre-existing account a full inactivity window from the activation epoch,
	// including accounts witnessed before activation. Returns the number of
	// rows stamped.
	StampAllActiveAccountExpirations(
		expirationEpoch uint64,
		txn types.Txn,
	) (int64, error)

	// AccountInactivityActivationMembership returns the requested credentials
	// included in the one-time activation stamp, keyed by
	// StakeCredentialRef.MapKey().
	AccountInactivityActivationMembership(
		[]models.StakeCredentialRef,
		types.Txn,
	) (map[string]struct{}, error)

	// ResetAccountExpirationActivation clears expiration for the exact durable
	// activation-membership set, deletes that set, and returns its credentials
	// so the ledger can reconstruct any pre-activation witness expiration. Used
	// when rollback crosses back before the activation boundary.
	ResetAccountExpirationActivation(
		types.Txn,
	) ([]models.StakeCredentialRef, error)

	// CreateMidnightAssetCreate inserts a cNIGHT UTxO creation row.
	CreateMidnightAssetCreate(types.Txn, *models.MidnightAssetCreate) error

	// CreateMidnightAssetSpend inserts a cNIGHT UTxO spend row.
	CreateMidnightAssetSpend(types.Txn, *models.MidnightAssetSpend) error

	// CreateMidnightRegistration inserts a mapping-validator registration row.
	CreateMidnightRegistration(types.Txn, *models.MidnightRegistration) error

	// CreateMidnightDeregistration inserts a mapping-validator deregistration row.
	CreateMidnightDeregistration(
		types.Txn,
		*models.MidnightDeregistration,
	) error

	// FindUnspentMidnightAssetCreates returns cNIGHT UTxO create rows that
	// have no matching spend row. Used to restore the in-memory tracked-UTxO
	// set on startup.
	FindUnspentMidnightAssetCreates() ([]models.MidnightAssetCreate, error)

	// FindUnspentMidnightRegistrations returns registration rows that have no
	// matching deregistration row. Used to restore the in-memory tracked-UTxO
	// set on startup.
	FindUnspentMidnightRegistrations() ([]models.MidnightRegistration, error)

	// ResetMidnightRegistrationState clears registration and deregistration
	// history. The caller supplies a transaction so the clear can be committed
	// atomically with a pending rebuild marker.
	ResetMidnightRegistrationState(types.Txn) error
	// MidnightRegistrationStateExists reports whether either registration table
	// contains rows.
	MidnightRegistrationStateExists(types.Txn) (bool, error)

	// DeleteMidnightAssetCreatesByBlock removes all cNIGHT create rows for
	// the given block number and returns them so the caller can update the
	// in-memory tracked-UTxO set. Used during chain rollback.
	DeleteMidnightAssetCreatesByBlock(
		types.Txn,
		uint64,
	) ([]models.MidnightAssetCreate, error)

	// DeleteMidnightAssetSpendsByBlock removes all cNIGHT spend rows for the
	// given block number and returns them so the caller can restore the
	// in-memory tracked-UTxO set. Used during chain rollback.
	DeleteMidnightAssetSpendsByBlock(
		types.Txn,
		uint64,
	) ([]models.MidnightAssetSpend, error)

	// DeleteMidnightRegistrationsByBlock removes all registration rows for
	// the given block number and returns them so the caller can update the
	// in-memory tracked-UTxO set. Each row's FullDatum is the resolved datum
	// and FullDatumOffset the stored offset. Used during chain rollback.
	DeleteMidnightRegistrationsByBlock(
		types.Txn,
		uint64,
	) ([]models.MidnightRegistration, error)

	// DeleteMidnightDeregistrationsByBlock removes all deregistration rows
	// for the given block number and returns them so the caller can restore
	// the in-memory tracked-UTxO set. Each row's FullDatum is the resolved
	// datum and FullDatumOffset the stored offset. Used during chain rollback.
	DeleteMidnightDeregistrationsByBlock(
		types.Txn,
		uint64,
	) ([]models.MidnightDeregistration, error)

	// FindMidnightAssetCreatesFrom returns cNIGHT create rows ordered by
	// (block_number, tx_index) ascending, starting strictly after
	// (startBlock, startTxIndex). limit <= 0 means no SQL LIMIT is applied.
	// The result may hold more than limit rows: (block_number, tx_index) is
	// not a unique key (one tx can write several rows to the same table),
	// so implementations extend a page that would otherwise end mid-key to
	// include the rest of that key's rows, keeping the cursor gap-free.
	// Used to serve the MidnightState GetAssetCreates RPC.
	FindMidnightAssetCreatesFrom(
		startBlock uint64,
		startTxIndex uint32,
		limit int,
		txn types.Txn,
	) ([]models.MidnightAssetCreate, error)

	// FindMidnightAssetSpendsFrom returns cNIGHT spend rows ordered by
	// (block_number, tx_index) ascending, starting strictly after
	// (startBlock, startTxIndex). limit <= 0 means no SQL LIMIT is applied.
	// See FindMidnightAssetCreatesFrom for why the result may hold more
	// than limit rows. Used to serve the MidnightState GetAssetSpends RPC.
	FindMidnightAssetSpendsFrom(
		startBlock uint64,
		startTxIndex uint32,
		limit int,
		txn types.Txn,
	) ([]models.MidnightAssetSpend, error)

	// FindMidnightRegistrationsFrom returns registration rows ordered by
	// (block_number, tx_index) ascending, starting strictly after
	// (startBlock, startTxIndex). limit <= 0 means no SQL LIMIT is applied.
	// See FindMidnightAssetCreatesFrom for why the result may hold more
	// than limit rows. Used to serve the MidnightState GetRegistrations RPC.
	FindMidnightRegistrationsFrom(
		startBlock uint64,
		startTxIndex uint32,
		limit int,
		txn types.Txn,
	) ([]models.MidnightRegistration, error)

	// FindMidnightDeregistrationsFrom returns deregistration rows ordered by
	// (block_number, tx_index) ascending, starting strictly after
	// (startBlock, startTxIndex). limit <= 0 means no SQL LIMIT is applied.
	// See FindMidnightAssetCreatesFrom for why the result may hold more
	// than limit rows. Used to serve the MidnightState GetDeregistrations
	// RPC.
	FindMidnightDeregistrationsFrom(
		startBlock uint64,
		startTxIndex uint32,
		limit int,
		txn types.Txn,
	) ([]models.MidnightDeregistration, error)

	// EnsureOffchainMetadataPointers creates pending cache rows for
	// on-chain pool metadata and governance anchor URL/hash pointers.
	EnsureOffchainMetadataPointers(
		ctx context.Context,
		now time.Time,
		txn types.Txn,
	) (int, error)

	// GetOffchainMetadataFetchBatch returns pending or failed
	// off-chain metadata rows that are due to be fetched.
	GetOffchainMetadataFetchBatch(
		ctx context.Context,
		limit int,
		now time.Time,
		txn types.Txn,
	) ([]models.OffchainMetadata, error)

	// SetOffchainMetadataFetchResult updates a cache row after a fetch
	// attempt.
	SetOffchainMetadataFetchResult(
		ctx context.Context,
		doc *models.OffchainMetadata,
		txn types.Txn,
	) error

	// GetOffchainMetadata retrieves a cached off-chain document by its
	// source type and on-chain URL/hash pointer.
	GetOffchainMetadata(
		sourceType string,
		url string,
		hash []byte,
		txn types.Txn,
	) (*models.OffchainMetadata, error)

	// GetOffchainMetadataBatch retrieves cached off-chain documents for
	// many URLs of the given source type in a single query, rather than
	// one GetOffchainMetadata call per item. Used by callers that need
	// per-item off-chain metadata for a whole page of results (for
	// example, pool metadata for /pools/extended): the unique index on
	// (source_type, url, hash) covers source_type + url IN (...) as its
	// leading columns, so this is index-backed the same way
	// GetOffchainMetadata is. Because two documents can share a URL under
	// different hashes (metadata republished at the same URL with new
	// content), callers must still match each returned row against their
	// own (url, hash) pointer rather than assuming one row per URL.
	GetOffchainMetadataBatch(
		sourceType string,
		urls []string,
		txn types.Txn,
	) ([]models.OffchainMetadata, error)

	// GetOffchainMetadataByPointers retrieves the cached documents for exact
	// (url, hash) pointers under any of sourceTypes, so a caller resolving a
	// page of pointers neither issues one query per pointer and source nor
	// reads every other version cached at the same URL. Rows come back in no
	// particular order, at most one per (source_type, url, hash).
	GetOffchainMetadataByPointers(
		sourceTypes []string,
		pointers []models.OffchainMetadataPointer,
		txn types.Txn,
	) ([]models.OffchainMetadata, error)

	// Token registry methods

	// UpsertTokenRegistryEntries writes CIP-26 off-chain token registry
	// properties keyed by subject (hex policy ID followed by the
	// hex-encoded asset name) and returns the number of rows written.
	// Each entry replaces every property of an existing row for the same
	// subject, so a property the upstream registry has dropped stops
	// being served rather than surviving from an earlier sync. Written
	// only by the API-mode token registry sync.
	//
	// syncedAt stamps every written row with the timestamp of the
	// snapshot being applied, so PruneTokenRegistryEntriesBefore can
	// afterwards find rows that snapshot did not carry. Every batch of
	// one snapshot must pass the same value.
	UpsertTokenRegistryEntries(
		ctx context.Context,
		entries []models.TokenRegistryEntry,
		syncedAt time.Time,
		txn types.Txn,
	) (int, error)

	// PruneTokenRegistryEntriesBefore deletes registry rows last
	// confirmed by a snapshot older than cutoff and returns the number
	// removed. Callers pass the same timestamp they gave
	// UpsertTokenRegistryEntries for the snapshot just applied, so that
	// snapshot's rows survive and everything it did not carry is
	// removed. This is what retires a subject the upstream registry has
	// dropped. Run only after a snapshot has fully applied.
	PruneTokenRegistryEntriesBefore(
		ctx context.Context,
		cutoff time.Time,
		txn types.Txn,
	) (int, error)

	// GetTokenRegistryEntry returns the registry properties for a
	// subject, or nil when the registry has nothing for it. Backs the
	// `metadata` field of GET /assets/{asset}; an unknown subject is
	// absence rather than an error and yields a null field.
	GetTokenRegistryEntry(
		subject string,
		txn types.Txn,
	) (*models.TokenRegistryEntry, error)

	// GetRetiringPools returns pools whose latest retirement
	// certificate targets an epoch after currentEpoch and has not been
	// cancelled by a later registration certificate. Certificate
	// recency compares (added_slot, synthetic-import precedence,
	// block_index, cert_index). Results are ordered by retirement
	// epoch, then announcement position, matching Blockfrost.
	GetRetiringPools(
		currentEpoch uint64,
		txn types.Txn,
	) ([]models.PoolRetiringRow, error)
	// GetRetiringPoolsAtSlot is GetRetiringPools as the chain stood at the
	// slot: certificates added after it neither announce a retirement nor
	// cancel one.
	GetRetiringPoolsAtSlot(
		currentEpoch uint64,
		slot uint64,
		txn types.Txn,
	) ([]models.PoolRetiringRow, error)
	GetRetiringPoolsPage(
		currentEpoch uint64,
		limit, offset int,
		descending bool,
		txn types.Txn,
	) ([]models.PoolRetiringRow, int, error)

	// GetPoolRegistrations retrieves all registration certificates for a pool.
	GetPoolRegistrations(
		lcommon.PoolKeyHash,
		types.Txn,
	) ([]lcommon.PoolRegistrationCertificate, error)

	// HasPoolRegistrationByStakeCredential reports whether any retained pool
	// registration names the stake credential as its reward account or, for
	// a key credential, as an owner.
	HasPoolRegistrationByStakeCredential(
		uint8,
		[]byte,
		types.Txn,
	) (bool, error)

	// GetPool retrieves a pool by its key hash, optionally including inactive pools.
	GetPool(
		lcommon.PoolKeyHash,
		bool, // includeInactive
		types.Txn,
	) (*models.Pool, error)

	// GetPoolStatus returns the pool's lifecycle from its stored current
	// state, without scanning or loading its certificate history.
	GetPoolStatus(
		lcommon.PoolKeyHash,
		types.Txn,
	) (models.PoolStatus, error)

	UpdatePoolOpCertSequence(
		lcommon.PoolKeyHash,
		uint64, // sequence
		uint64, // slot
		types.Txn,
	) error
	UpdatePoolOpCertSequenceBatched(
		lcommon.PoolKeyHash,
		uint64, // sequence
		uint64, // slot
		types.MetadataBatchAccumulator,
		types.Txn,
	) error

	LatestPoolOpCertSequence(
		lcommon.PoolKeyHash,
		types.Txn,
	) (uint64, bool, error)

	// LatestPoolOpCertSequenceAfter returns the highest observed op-cert
	// sequence for a pool strictly after the given slot.
	LatestPoolOpCertSequenceAfter(
		lcommon.PoolKeyHash,
		uint64, // afterSlot
		types.Txn,
	) (uint64, bool, error)

	// LatestPoolOpCertSequenceAtOrBefore returns the highest op-cert sequence
	// observed for a pool no later than the supplied canonical-chain slot.
	// This is the chain-dependent counter view at a historical point; pools
	// with no issuer row by that point are absent rather than counter zero.
	LatestPoolOpCertSequenceAtOrBefore(
		lcommon.PoolKeyHash,
		uint64, // slot
		types.Txn,
	) (uint64, bool, error)

	// LatestPoolOpCertSequenceInRange returns the highest op-cert sequence
	// recorded for a pool between the inclusive slot bounds.
	LatestPoolOpCertSequenceInRange(
		lcommon.PoolKeyHash,
		uint64, // startSlot
		uint64, // endSlot
		types.Txn,
	) (uint64, bool, error)

	// PoolOpCertSequencesExistAtSlot reports whether any pool has an op-cert
	// sequence row recorded at exactly slot. A Mithril restore writes the
	// certified HeaderState counter map at its anchor slot and applies no
	// block there, so no row at a recorded trust boundary means the certified
	// counters were never imported.
	PoolOpCertSequencesExistAtSlot(
		uint64, // slot
		types.Txn,
	) (bool, error)

	// LatestPoolOpCertSequences returns the highest observed op-cert sequence
	// for every pool that has issued a block, keyed by pool key hash. Pools
	// that have never issued one are absent rather than reported as zero.
	//
	// The set is not restricted to currently registered pools: the chain's
	// accepted issue number for a cold key survives the pool leaving the
	// active set, and is still enforced against any block claiming that key.
	LatestPoolOpCertSequences(
		types.Txn,
	) (map[string]uint64, error)

	// LatestPoolOpCertCounters returns, for every pool that has issued a
	// block, its highest observed op-cert sequence and the highest slot of
	// any of its op-cert rows.
	LatestPoolOpCertCounters(
		types.Txn,
	) ([]models.PoolOpCertCounter, error)

	// LatestPoolOpCertSequencesAtOrBefore is LatestPoolOpCertSequences
	// restricted to rows at or before slot: the counters as they stood there.
	LatestPoolOpCertSequencesAtOrBefore(
		uint64, // slot
		types.Txn,
	) (map[string]uint64, error)

	// GetPoolBlockIssuersInSlotRange returns observed pool/op-cert issuer
	// rows in the inclusive slot range, ordered by slot and pool key hash.
	GetPoolBlockIssuersInSlotRange(
		uint64, // startSlot
		uint64, // endSlot
		types.Txn,
	) ([]models.PoolOpCertSequence, error)

	// CountPoolBlocksInSlotRange counts observed pool-issued blocks in the
	// inclusive slot range, grouped by pool key hash. The total return value
	// counts all observed pool blocks in the range, not only the requested
	// pools.
	CountPoolBlocksInSlotRange(
		[]lcommon.PoolKeyHash,
		uint64, // startSlot
		uint64, // endSlot
		types.Txn,
	) (map[string]uint64, uint64, error)

	// CountPoolBlocksByPoolInSlotRange is CountPoolBlocksInSlotRange without
	// the total over every pool.
	CountPoolBlocksByPoolInSlotRange(
		[]lcommon.PoolKeyHash,
		uint64, // startSlot
		uint64, // endSlot
		types.Txn,
	) (map[string]uint64, error)

	// GetPools retrieves pools by key hash in batch.
	GetPools(
		[]lcommon.PoolKeyHash,
		types.Txn,
	) ([]models.Pool, error)

	// GetPoolRegistrationsAppliedAtSlot retrieves the latest registration
	// for each requested pool whose effective slot is at or before slot and
	// that was added at or before appliedSlot. Same-slot ordering must use
	// block_index and cert_index, not the current denormalized pool row.
	// With both slots equal it is the ledger as of the slot, as a rollback to
	// it would leave it: a certified Leios closure's registration takes
	// effect at its context slot, before the slot it was added at. An
	// appliedSlot of math.MaxUint64 ranks by effective slot alone.
	GetPoolRegistrationsAppliedAtSlot(
		[]lcommon.PoolKeyHash,
		uint64, // slot
		uint64, // appliedSlot
		types.Txn,
	) ([]models.PoolRegistration, error)

	// GetTransactionLedgerContextSlot returns the ledger context slot of a
	// certified Leios closure transaction, the slot its certificates take
	// effect at, and false for any other transaction.
	GetTransactionLedgerContextSlot(
		uint, // transaction row ID
		types.Txn,
	) (uint64, bool, error)

	// GetPoolRetirementsBeforeSlot returns the retirement certificates of the
	// pool with the given row ID that take effect before slot and were added
	// at or before appliedSlot, newest first. AddedSlot is the slot each
	// takes effect at: a certified closure's ledger context slot, as the
	// registration reads rank it. GetPool carries only a pool's latest
	// retirement, which says nothing about the pool's state at an earlier
	// certificate.
	GetPoolRetirementsBeforeSlot(
		uint, // pool row ID
		uint64, // slot
		uint64, // appliedSlot
		types.Txn,
	) ([]models.PoolRetirement, error)

	// GetPoolRegistrationsEffectiveForEpoch retrieves the registration
	// selected for each pool by the supplied epoch window. It considers the
	// latest registration or retirement before epochStartSlot, then uses the
	// earliest registration in [epochStartSlot, snapshotSlot] for pools without
	// a pre-epoch registration selected, including pools whose latest prior
	// event is a retirement. Callers whose SNAP follows POOLREAP
	// set epochStartSlot to the incoming boundary so registrations from the
	// just-ended epoch are included in the pre-epoch selection.
	GetPoolRegistrationsEffectiveForEpoch(
		[]lcommon.PoolKeyHash,
		uint64, // epochStartSlot
		uint64, // endedEpoch
		uint64, // snapshotSlot
		types.Txn,
	) ([]models.PoolRegistration, error)

	// GetPoolRegistrationsAppliedEffectiveForEpoch is
	// GetPoolRegistrationsEffectiveForEpoch over the registrations and
	// retirements also added at or before snapshotSlot: the selection the
	// ledger as of snapshotSlot makes, as a rollback to it would leave it. A
	// certified Leios closure's certificate takes effect at its context slot,
	// before the slot it was added at, and
	// GetPoolRegistrationsEffectiveForEpoch counts it from the context slot.
	GetPoolRegistrationsAppliedEffectiveForEpoch(
		[]lcommon.PoolKeyHash,
		uint64, // epochStartSlot
		uint64, // endedEpoch
		uint64, // snapshotSlot
		types.Txn,
	) ([]models.PoolRegistration, error)

	// GetPoolDepositsHeld returns, for each requested pool with a
	// registration, the deposit its latest registration retains: the
	// deposit_held column, or deposit_amount for a row written before that
	// column existed. A re-registration of a still-registered pool carries
	// the earlier deposit forward, so this is not the latest certificate's
	// own charge. Pools without a registration, or whose deposit is unknown
	// (both columns NULL), are absent from the map.
	GetPoolDepositsHeld(
		[]lcommon.PoolKeyHash,
		types.Txn,
	) (map[string]uint64, error)

	// GetPoolDepositsHeldAtSlot is GetPoolDepositsHeld over the
	// registrations added at or before the slot.
	GetPoolDepositsHeldAtSlot(
		[]lcommon.PoolKeyHash,
		uint64, // slot
		types.Txn,
	) (map[string]uint64, error)

	// GetPoolByVrfKeyHash retrieves the pool that currently claims the
	// given VRF key hash, as of the given epoch's start slot. Returns nil
	// if no active pool claims it.
	//
	// A pool re-registering with a new VRF key mid-epoch does not free its
	// old key until epochStartSlot advances past that re-registration
	// (cardano-ledger defers a re-registration through
	// psFutureStakePoolParams until the next epoch boundary; only a pool's
	// first-ever registration is immediate). Callers must pass the current
	// epoch's start slot, not an arbitrary point in the past.
	GetPoolByVrfKeyHash(
		vrfKeyHash []byte,
		epochStartSlot uint64,
		txn types.Txn,
	) (*models.Pool, error)

	// GetFuturePoolByVrfKeyHash retrieves the pool whose latest deferred
	// same-epoch parameters claim the given VRF key hash. A pool's first
	// registration is effective immediately and is therefore not future state.
	GetFuturePoolByVrfKeyHash(
		vrfKeyHash []byte,
		epochStartSlot uint64,
		txn types.Txn,
	) (*models.Pool, error)

	// GetPoolByLeiosKey retrieves the pool whose active parameters claim the
	// given BLS public key as of the current epoch's start slot.
	GetPoolByLeiosKey(
		publicKey []byte,
		epochStartSlot uint64,
		txn types.Txn,
	) (*models.Pool, error)

	// GetFuturePoolByLeiosKey retrieves the pool whose latest deferred
	// parameters claim the given BLS public key.
	GetFuturePoolByLeiosKey(
		publicKey []byte,
		epochStartSlot uint64,
		txn types.Txn,
	) (*models.Pool, error)

	// GetActivePoolRelays retrieves all relays from currently active pools.
	// This is used for ledger peer discovery.
	GetActivePoolRelays(types.Txn) ([]models.PoolRegistrationRelay, error)

	// GetActivePoolKeyHashes retrieves the key hashes of all currently active pools.
	// A pool is active if it has a registration and either no retirement or
	// the retirement epoch is in the future.
	GetActivePoolKeyHashes(types.Txn) ([][]byte, error)

	// GetActivePoolKeyHashesPage returns one pool-key-ordered page of the
	// currently active pools and the total active pool count.
	GetActivePoolKeyHashesPage(
		int, // limit
		int, // offset
		bool, // descending
		types.Txn,
	) ([][]byte, int, error)

	// GetActivePoolKeyHashesOrdered retrieves the key hashes of all
	// currently active pools (same active-pool semantics as
	// GetActivePoolKeyHashes), ordered oldest-first by each pool's
	// earliest on-chain registration certificate: added_slot ascending,
	// then block_index and cert_index ascending to disambiguate
	// certificates recorded in the same slot. This backs the Blockfrost
	// pool_list endpoint's documented "oldest first, newest last"
	// ordering. See poolorder.GetActivePoolKeyHashesOrdered for the full
	// rationale, including why "oldest" is keyed on first registration
	// rather than the most recent one.
	GetActivePoolKeyHashesOrdered(types.Txn) ([][]byte, error)

	// GetPoolCertificateHistory returns the transaction hashes of a pool's
	// registration and retirement certificates, in chronological order
	// (added_slot, block_index, cert_index ascending). Certificates with no
	// linked transaction — rows synthesized by the Mithril ledger-state
	// import, which carry certificate_id = 0 — are excluded since they have
	// no originating transaction to report.
	GetPoolCertificateHistory(
		lcommon.PoolKeyHash,
		types.Txn,
	) (registrationTxHashes [][]byte, retirementTxHashes [][]byte, err error)

	// GetActivePoolKeyHashesAtSlot retrieves the key hashes of pools that were
	// active at the given slot. A pool was active at a slot if:
	// 1. It had a registration with added_slot <= slot
	// 2. Either:
	//    a. No retirement with added_slot <= slot, OR
	//    b. The most recent retirement was for an epoch that hadn't started yet, OR
	//    c. A registration occurred AFTER the most recent retirement (re-registration
	//       cancels a pending retirement)
	//
	// When determining order of events in the same slot, block_index (transaction
	// index within block) and cert_index (certificate index within transaction)
	// are used as tie-breakers since cert_index resets per transaction. The full
	// ordering is: added_slot DESC, block_index DESC, cert_index DESC.
	// This handles cases where registration and retirement occur in different
	// transactions within the same block.
	//
	// This is used for stake snapshot calculations at historical points.
	//
	// Returns types.ErrNoEpochData (wrapped) if epoch data has not been synced
	// for the requested slot. Callers should use errors.Is() to check.
	GetActivePoolKeyHashesAtSlot(uint64, types.Txn) ([][]byte, error)

	// GetActivePoolKeyHashesAppliedAtSlot is GetActivePoolKeyHashesAtSlot
	// over the certificates also added at or before the slot: the ledger as
	// of the slot, as a rollback to it would leave it. A certified Leios
	// closure's certificate takes effect at its context slot, before the slot
	// it was added at, and GetActivePoolKeyHashesAtSlot counts it from the
	// context slot.
	GetActivePoolKeyHashesAppliedAtSlot(uint64, types.Txn) ([][]byte, error)

	// GetEpochBoundaryActivePoolKeyHashes excludes boundary retirements in
	// Dijkstra, while retaining the pre-boundary transaction certificate cut.
	GetEpochBoundaryActivePoolKeyHashes(
		slot uint64,
		boundarySlot uint64,
		txn types.Txn,
	) ([][]byte, error)

	// GetPoolVrfKeyHashAtSlot returns the VRF key hash the pool had
	// registered as of a slot, using the same latest-certificate-wins
	// ordering as GetActivePoolKeyHashesAtSlot. The bool reports whether any
	// registration exists at or before that slot.
	GetPoolVrfKeyHashAtSlot(
		[]byte, // poolKeyHash
		uint64, // slot
		types.Txn,
	) ([]byte, bool, error)

	// GetPoolsRetiringAtEpoch returns the pools whose effective retirement
	// (the latest retirement not cancelled by a later re-registration, as of
	// the boundary slot) takes effect at the given epoch, along with the
	// reward account and deposit from their latest registration, a
	// re-registration still waiting for the boundary included. Used to apply
	// POOLREAP deposit refunds at the epoch boundary; from the Dijkstra era the
	// refund's reward account is that of the registration in effect in the
	// ended epoch, from GetPoolRegistrationsEffectiveForEpoch.
	GetPoolsRetiringAtEpoch(
		epoch uint64,
		boundarySlot uint64,
		txn types.Txn,
	) ([]models.PoolRetirementRefund, error)

	// GetPoolEarliestVrfKeyHashAtSlot returns the VRF key hash from the
	// pool's earliest registration at or before the given slot, which is what
	// cardano-ledger's psStakePools holds for a pool that first registered
	// inside the captured epoch: the POOL rule inserts a first registration
	// directly and defers only a re-registration through
	// psFutureStakePoolParams. Contrast GetPoolVrfKeyHashAtSlot, which
	// returns the latest such registration.
	GetPoolEarliestVrfKeyHashAtSlot(
		[]byte, // poolKeyHash
		uint64, // slot
		types.Txn,
	) ([]byte, bool, error)

	// GetPoolKeyHashesRetiredByEpoch returns the key hashes of pools whose
	// effective retirement takes effect at or *before* the given epoch,
	// under the same cancellation rule GetPoolsRetiringAtEpoch applies: the
	// pool's latest certificate as of the boundary slot must be a
	// retirement, so a later re-registration puts the pool back and excludes
	// it. Where GetPoolsRetiringAtEpoch answers "which pools leave at this
	// exact boundary" for POOLREAP deposit refunds, this answers "which
	// pools had already left by this epoch" -- the question the Koios parity
	// checker asks about an epoch it reaches long after the fact.
	// pool_registration/pool_retirement are retained for the life of the
	// database, so this evidence outlives the pool_stake_snapshot retention
	// window a trailing observer runs behind.
	GetPoolKeyHashesRetiredByEpoch(
		epoch uint64,
		boundarySlot uint64,
		txn types.Txn,
	) ([][]byte, error)

	// GetStakeByPool returns the total delegated stake and delegator count for a pool.
	// This aggregates all accounts delegated to the pool and sums their UTxO values.
	GetStakeByPool(
		[]byte, // poolKeyHash
		types.Txn,
	) (uint64, uint64, error) // (totalStake, delegatorCount, error)

	// GetStakeByPools returns delegated stake for multiple pools in a single query.
	// Returns maps of pool key hash -> total stake and pool key hash -> delegator count.
	GetStakeByPools(
		[][]byte, // poolKeyHashes
		types.Txn,
	) (map[string]uint64, map[string]uint64, error)

	// GetActivePoolStakeTotal returns the total delegated stake across every
	// currently active pool: the sum GetStakeByPools reports for the pools
	// GetActivePoolKeyHashes returns. It reads one maintained per-pool row
	// for each active pool, so its cost does not grow with the number of
	// delegators.
	GetActivePoolStakeTotal(types.Txn) (uint64, error)

	// GetActiveAccountDepositTotal returns the deposits the registered
	// stake accounts hold: for each active account, the deposit of its most
	// recent registration, a certificate in one of the five registering
	// tables or its active import or genesis baseline. unknown counts the
	// active accounts whose held deposit is not recorded (no registration,
	// or a NULL deposit), which total leaves out rather than counting as
	// zero.
	GetActiveAccountDepositTotal(
		types.Txn,
	) (total uint64, unknown uint64, err error)

	// GetRewardBalanceByPools returns, per pool key hash, the sum of the
	// reward balances of the active accounts delegated to that pool: the
	// unwithdrawn rewards GetStakeByPools leaves out. A reward balance is
	// account.reward plus the credential's pending reward credits, the rows
	// GetPendingRewardAccountOutputsForCredential returns. A pool with no
	// delegated reward balance is absent from the map.
	GetRewardBalanceByPools(
		[][]byte, // poolKeyHashes
		types.Txn,
	) (map[string]uint64, error)

	// GetActivePoolRewardBalanceTotal returns the sum of the reward balances,
	// as GetRewardBalanceByPools defines them, of the active accounts
	// delegated to a currently active pool: the reward counterpart of
	// GetActivePoolStakeTotal.
	GetActivePoolRewardBalanceTotal(types.Txn) (uint64, error)

	// GetPoolLiveStakes returns, per requested pool key hash, the pool's
	// live stake as Blockfrost reports it (the GetStakeByPools stake plus
	// the GetRewardBalanceByPools balance) and its delegator count, from one
	// maintained row per pool. A requested pool with no delegators maps to
	// zero in both.
	GetPoolLiveStakes(
		[][]byte, // poolKeyHashes
		types.Txn,
	) (map[string]uint64, map[string]uint64, error)

	// GetLiveStakeInputsForPools returns every registered credential (including
	// zero-stake credentials) from the transactionally maintained live reward
	// aggregate for the requested pools. expiryEpoch applies the live
	// CIP-0163 account-expiration filter when nonzero.
	GetLiveStakeInputsForPools(
		[][]byte, // poolKeyHashes
		uint64, // expiryEpoch (0 = gate off)
		types.Txn,
	) ([]*models.RewardStakeInput, error)

	// GetPostSnapshotRewardCredits returns each stake credential's total of
	// the credits recorded at slot and marked AccountRewardDelta.PostSnapshot:
	// what a boundary at slot credited after its SNAP point.
	GetPostSnapshotRewardCredits(
		slot uint64,
		txn types.Txn,
	) ([]*models.AccountRewardDelta, error)

	// GetPostSnapshotRewardCreditEvents returns every credit recorded at slot
	// and marked AccountRewardDelta.PostSnapshot as its own row, with the
	// source hash that identifies the event. Unlike
	// GetPostSnapshotRewardCredits it does not total per credential, which
	// loses the distinction between a deposit refund, a treasury withdrawal
	// and a pool deposit refund credited to the same account at one boundary.
	GetPostSnapshotRewardCreditEvents(
		slot uint64,
		txn types.Txn,
	) ([]*models.AccountRewardDelta, error)

	// GetDelegatedPoolKeyHashes returns every pool key hash the live reward
	// stake aggregate attributes stake to, including pools that are no longer
	// registered. cardano-ledger's ssTotalActiveStake sums registered
	// credentials holding a delegation without consulting the stake-pool set,
	// so the snapshot's sigma_a denominator must cover these pools too or every
	// reward on the node is under-credited by their share.
	GetDelegatedPoolKeyHashes(types.Txn) ([][]byte, error)

	// RebuildRewardLiveStake rebuilds the live reward stake aggregate from
	// canonical account and live UTxO metadata.
	RebuildRewardLiveStake(uint64, types.Txn) error

	// HealRewardLiveStake refreshes the reward_live_stake rows that disagree
	// with their accounts (missing, without UTxO stake, or registered to
	// another pool or to an inactive account), moving their pool_live_stake shares, stamps
	// them with the slot, and returns how many it refreshed.
	HealRewardLiveStake(uint64, types.Txn) (int, error)

	// GetTip retrieves the current chain tip.
	GetTip(types.Txn) (ochainsync.Tip, error)

	// GetAccountByCredential retrieves an account using the full stake credential identity.
	// The credential tag separates key and script credentials that share the same hash.
	GetAccountByCredential(
		uint8, // credentialTag
		[]byte, // stakeKey
		bool, // includeInactive
		types.Txn,
	) (*models.Account, error)

	// GetAccountsByCredential retrieves accounts in batch using tag-aware stake credentials.
	// The returned map is keyed by StakeCredentialRef.MapKey() for tag plus hash lookups.
	GetAccountsByCredential(
		[]models.StakeCredentialRef, // stakeCredentials
		bool, // includeInactive
		types.Txn,
	) (map[string]*models.Account, error)

	// GetAccountsByCredentialAtSlot is GetAccountsByCredential with
	// includeInactive false, answered as the accounts stood at slot: the
	// accounts registered then, with the pool, DRep and reward balance they
	// held. Pool and DRep come from the live row when it was last written at
	// or before slot, otherwise from the derivation RestoreAccountStateAtSlot
	// applies on rollback. Reward is the balance reconstructed from the
	// account_reward_delta journal and the folded reward_account_output rows
	// of credited rounds at or above the journal watermark, which have no
	// journal row, including credits of a pending reward round applied at or
	// before slot.
	GetAccountsByCredentialAtSlot(
		[]models.StakeCredentialRef, // stakeCredentials
		uint64, // slot
		types.Txn,
	) (map[string]*models.Account, error)

	// GetAccountsActiveAtSlot returns the subset of stake credentials that
	// were registered and not subsequently deregistered at or before the given
	// slot. The returned map is keyed by StakeCredentialRef.MapKey().
	GetAccountsActiveAtSlot(
		[]models.StakeCredentialRef, // stakeCredentials
		uint64, // slot
		types.Txn,
	) (map[string]struct{}, error)

	// ApplyAccountRewardWithdrawal clears a registered reward account after a
	// validated transaction withdrawal and records rollback state. txHash must
	// identify the withdrawing transaction; callers that pass nil cannot safely
	// apply more than one hashless withdrawal for the same credential.
	ApplyAccountRewardWithdrawal(
		uint8, // credentialTag
		[]byte, // stakeKey
		uint64, // amount
		uint64, // slot
		[]byte, // txHash
		types.Txn,
	) error

	// AddAccountRewardByCredential credits rewards using the full stake credential identity.
	// The credential tag prevents key and script reward accounts with the same hash from merging.
	//
	// sourceHash uniquely identifies the credit event that produced this
	// reward (the refunded governance proposal identity hash, the reaped pool
	// key hash, or a synthetic MIR event discriminator). It is recorded in the
	// delta journal's tx_hash column so each distinct credit at an epoch
	// boundary is its own rollback-aware row, while re-applying the same
	// boundary on a crash-replay maps onto the existing row and is skipped
	// idempotently instead of colliding on the unique index. Pass nil for
	// callers without a natural per-event discriminator.
	AddAccountRewardByCredential(
		uint8, // credentialTag
		[]byte, // stakeKey
		uint64, // amount
		uint64, // slot
		[]byte, // sourceHash
		types.Txn,
	) error

	// AddAccountRewardsByCredential applies a batch of credits with exactly
	// the effect of calling AddAccountRewardByCredential for each in order:
	// a credit whose journal row already exists is skipped, a repeated credit
	// counts once, every other credit is journaled and added to its account's
	// reward balance, and the credited credentials' reward_live_stake rows
	// are refreshed. A credit whose FoldedRoundEpoch is at or above the
	// store's journal watermark (models.RewardCreditJournalWatermarkKey) is
	// added without a journal row: its folded reward_account_output row is
	// its record. It fails
	// with models.ErrAccountNotFound before writing anything when a credited
	// account is missing or inactive.
	AddAccountRewardsByCredential(
		[]models.AccountRewardCredit,
		types.Txn,
	) error

	// AddPostSnapshotAccountRewardByCredential is AddAccountRewardByCredential
	// for a boundary credit that cardano-ledger applies after the epoch-boundary
	// stake snapshot (SNAP): POOLREAP deposit refunds, enacted treasury
	// withdrawals and proposal-deposit refunds. It is identical except that the
	// journal row is stamped AccountRewardDelta.PostSnapshot, which is what lets
	// the epoch-boundary stake reconstruction exclude these credits from a mark
	// snapshot while retaining the pre-SNAP credits — the delayed reward update
	// and MIR — recorded at the same boundary slot.
	AddPostSnapshotAccountRewardByCredential(
		uint8, // credentialTag
		[]byte, // stakeKey
		uint64, // amount
		uint64, // slot
		[]byte, // sourceHash
		types.Txn,
	) error

	// DeleteAccountRewardsAfterSlot reverts reward balance changes recorded
	// after the given slot and deletes their journal entries.
	DeleteAccountRewardsAfterSlot(uint64, types.Txn) error

	// DeleteAccountRewardJournalForCredentialsAfterSlot deletes reward
	// journal entries recorded after the given slot for exactly the given
	// credentials, without reversing any balance. Used by ledger-state
	// import for credentials an authoritative snapshot re-import has just
	// overwritten; see the sqlstore implementation for why reversal is
	// unsafe there.
	DeleteAccountRewardJournalForCredentialsAfterSlot(
		uint64, // slot
		[]models.StakeCredentialRef, // refs
		types.Txn,
	) error

	// GetBlockNonce retrieves a block nonce for a given point.
	GetBlockNonce(
		ocommon.Point,
		types.Txn,
	) ([]byte, error)

	// GetBlockNoncesInSlotRange retrieves all block nonces in [startSlot, endSlot).
	GetBlockNoncesInSlotRange(
		startSlot uint64,
		endSlot uint64,
		txn types.Txn,
	) ([]models.BlockNonce, error)

	// GetLastBlockNonceInRange retrieves the block nonce with the highest slot
	// in [startSlot, endSlot). Returns nil nonce and no error if none found.
	GetLastBlockNonceInRange(
		startSlot uint64,
		endSlot uint64,
		txn types.Txn,
	) ([]byte, error)

	// GetLatestBlockNonce returns the block_nonce row with the highest slot,
	// using its ID to preserve application order for same-slot rows.
	// block_nonce is written in the same metadata transaction as a block's
	// UTxO/certificate effects and the ledger tip, so the latest row is the
	// authoritative high-water mark of durably applied ledger state. The bool
	// is false (with a zero row and nil error) when the table is empty.
	GetLatestBlockNonce(
		txn types.Txn,
	) (models.BlockNonce, bool, error)

	// GetDatum retrieves a datum by its hash, returning nil if not found.
	GetDatum(
		lcommon.Blake2b256,
		types.Txn,
	) (*models.Datum, error)

	// GetRedeemerData returns the CBOR of redeemer data by the hash of
	// that data, or nil if no stored redeemer carries it. Plutus data a
	// transaction passes only as a redeemer argument is in no datum row, so
	// a datum lookup falls back to this. API storage mode only.
	GetRedeemerData(
		lcommon.Blake2b256,
		types.Txn,
	) ([]byte, error)

	// GetActiveAccountCredentials returns the stake credentials (tag + key) of
	// every currently active account. Used by Mithril v2 catch-up
	// reconciliation to find accounts absent from a newer snapshot's live set.
	GetActiveAccountCredentials(
		types.Txn,
	) ([]models.StakeCredentialRef, error)

	// GetActiveDelegatorCountsByPool counts the active accounts delegated to
	// each requested pool with one grouped query. Pools without a delegator
	// are absent from the map.
	GetActiveDelegatorCountsByPool(
		[]lcommon.PoolKeyHash,
		types.Txn,
	) (map[string]uint64, error)

	// GetActiveDelegatorCredentialsByPool returns the stake credentials of the
	// active accounts delegated to each requested pool, in the ledger's
	// credential order (script credentials first, then by hash). Pools
	// without a delegator are absent from the map.
	GetActiveDelegatorCredentialsByPool(
		[]lcommon.PoolKeyHash,
		types.Txn,
	) (map[string][]models.StakeCredentialRef, error)

	// ClearDelegationsToRetiredPool removes every account delegation pointing
	// at the given reaped pool, stamping added_slot with the epoch-boundary
	// slot so the clear is rollback-safe. The delegation half of POOLREAP; see
	// the sqlstore implementation for why the import baseline is left alone.
	ClearDelegationsToRetiredPool([]byte, uint64, types.Txn) error

	// DeactivateAccounts records the imported snapshot's inactive state for the
	// given accounts at the supplied slot. Used by Mithril v2 catch-up
	// reconciliation; credentials that match no row are ignored.
	DeactivateAccounts(types.Txn, []models.StakeCredentialRef, uint64) error

	// DeactivateDreps marks the given DReps inactive (Active=false). Used by
	// Mithril v2 catch-up reconciliation; rows are never deleted, only
	// tombstoned via the active flag. Credentials that match no row are ignored.
	DeactivateDreps(types.Txn, []models.StakeCredentialRef, uint64) error

	// RetirePools records a retirement at the given epoch (and added slot) for
	// each supplied pool key hash, mirroring a retirement certificate. Used by
	// Mithril v2 catch-up reconciliation to retire pools absent from a newer
	// snapshot's active set; registrations are preserved. Key hashes that match
	// no pool are ignored.
	RetirePools(
		txn types.Txn,
		poolKeyHashes [][]byte,
		epoch uint64,
		addedSlot uint64,
	) error

	// GetPParams retrieves the latest protocol-parameters row at
	// epoch <= the supplied epoch whose stored era_id matches the
	// supplied era. The era filter is required: at era boundaries the
	// rollover path writes both an old-era row (post-pparams-update)
	// and a new-era row (transitionToEra) at the same epoch, and an
	// unfiltered query collapses them to whichever was inserted last
	// — which is the new-era shape. Callers commit to a specific
	// era's struct decoder, so the row's era_id must match the chosen
	// decoder for the CBOR to decode.
	GetPParams(
		uint64, // epoch
		uint, // eraId
		types.Txn,
	) ([]models.PParams, error)

	// ListPParamsForEra returns every stored protocol-parameter row for an era
	// in insertion order. Callers that need the era's initial parameters use
	// the first row rather than substituting a later parameter update.
	ListPParamsForEra(
		uint, // eraId
		types.Txn,
	) ([]models.PParams, error)

	// ListPParamUpdates returns every stored protocol parameter update
	// proposal in insertion order.
	ListPParamUpdates(
		types.Txn,
	) ([]models.PParamUpdate, error)

	// GetPParamUpdates retrieves protocol parameter updates for a given epoch.
	GetPParamUpdates(
		uint64, // epoch
		types.Txn,
	) ([]models.PParamUpdate, error)

	// GetAccountWithdrawalHistoryByCredential retrieves withdrawal history
	// rows for a stake credential tag/hash pair.
	GetAccountWithdrawalHistoryByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		int, // limit
		int, // offset
		string, // order (asc|desc)
		types.Txn,
	) ([]models.AccountWithdrawalHistoryRow, error)

	// CountAccountWithdrawalHistoryByCredential retrieves the total count of
	// withdrawal history rows for a stake credential tag/hash pair.
	CountAccountWithdrawalHistoryByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		types.Txn,
	) (int, error)

	// GetAccountSumsByCredential retrieves the aggregated withdrawal, reserves,
	// and treasury lovelace totals for a stake credential tag/hash pair. The
	// withdrawal total is coin and unsigned; the two MIR pot totals are
	// delta_coin and signed, and are never returned nil.
	GetAccountSumsByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		types.Txn,
	) (models.AccountSums, error)

	// AssetHeld reports whether any retained holding of the asset exists,
	// live or spent and not yet pruned. An asset whose holdings were all
	// removed is not held, even though its identity is still recorded.
	AssetHeld(
		lcommon.Blake2b224,
		[]byte, // assetName
		types.Txn,
	) (bool, error)

	// PolicyHeld reports whether any retained holding of any asset under the
	// policy exists, live or spent and not yet pruned. It is AssetHeld for a
	// whole policy.
	PolicyHeld(
		[]byte, // policyID
		types.Txn,
	) (bool, error)

	// GetAssetQuantityByPolicyAndName returns the sum of live quantities for
	// the provided policy ID and asset name across all matching UTxOs. The
	// sum is exact and can exceed 64 bits; it is never nil.
	GetAssetQuantityByPolicyAndName(
		lcommon.Blake2b224,
		[]byte, // assetName
		types.Txn,
	) (*big.Int, error)

	// GetAssetQuantitiesByPolicyAndName returns the sum of live quantities
	// for each asset, aligned with the input; an asset with no live holding
	// totals zero. Each sum is exact, can exceed 64 bits, and is never nil.
	// It reads every asset with a bounded number of statements rather than
	// one per asset.
	GetAssetQuantitiesByPolicyAndName(
		[]models.MintedAsset,
		types.Txn,
	) ([]*big.Int, error)

	// GetAssetMintBurnInfo returns the hash of the earliest transaction that
	// minted the asset (its initial mint) and the total number of recorded
	// mint/burn events for the asset. Returns (nil, 0, nil) when the asset has
	// no recorded mint/burn history (e.g. running in core storage mode).
	GetAssetMintBurnInfo(
		lcommon.Blake2b224,
		[]byte, // assetName
		types.Txn,
	) (initialMintTxHash []byte, mintOrBurnCount int, err error)

	// ListMintedAssets returns the distinct assets with a recorded mint or
	// burn event, ordered by their first event (oldest first, or newest first
	// when descending) and restricted to one policy when policyID is not nil.
	// A limit of zero or less applies no limit. API storage mode only: the
	// mint/burn history is not recorded in core mode.
	ListMintedAssets(
		policyID []byte,
		limit int,
		offset int,
		descending bool,
		txn types.Txn,
	) ([]models.MintedAsset, error)

	// CountMintedAssets returns the number of distinct assets
	// ListMintedAssets would list for the same policy filter. API storage
	// mode only: core mode records no mint/burn history and returns zero.
	CountMintedAssets(policyID []byte, txn types.Txn) (int, error)
	// CountMintedAssetsFirstIn counts the assets whose first recorded mint
	// or burn lies in the slots after afterSlot through throughSlot.
	CountMintedAssetsFirstIn(
		afterSlot uint64,
		throughSlot uint64,
		txn types.Txn,
	) (int, error)
	// GetAssetHoldingChange returns, keyed by policy ID followed by asset
	// name, the quantity of each asset in outputs added in the slots after
	// afterSlot through throughSlot less its quantity in outputs spent in
	// those slots: the change to its live holdings over the range.
	GetAssetHoldingChange(
		afterSlot uint64,
		throughSlot uint64,
		txn types.Txn,
	) (map[string]*big.Int, error)

	// GetAssetMintBurnHistory returns the mint and burn events of one asset
	// in chain order (oldest first, or newest first when descending). A limit
	// of zero or less applies no limit. API storage mode only: the mint/burn
	// history is not recorded in core mode, which returns no events.
	GetAssetMintBurnHistory(
		policyID lcommon.Blake2b224,
		assetName []byte,
		limit int,
		offset int,
		descending bool,
		txn types.Txn,
	) ([]models.AssetMintBurn, error)

	// GetAssetLatestMintTxWithMetadataLabel returns the hash of the latest
	// transaction, in chain order, that mints a positive quantity of the
	// asset and carries the given metadata label, or nil if there is none.
	// API storage mode only, like GetAssetMintBurnHistory.
	GetAssetLatestMintTxWithMetadataLabel(
		policyID lcommon.Blake2b224,
		assetName []byte,
		label uint64,
		txn types.Txn,
	) ([]byte, error)

	// CountAssetMintBurnHistory returns the number of mint and burn events
	// of one asset. API storage mode only: core mode records none and
	// returns zero.
	CountAssetMintBurnHistory(
		policyID lcommon.Blake2b224,
		assetName []byte,
		txn types.Txn,
	) (int, error)

	// GetAssetTransactions returns the transactions that mint or burn an
	// asset, create an output holding it, or spend such an output, in chain
	// order (oldest first, or newest first when descending), optionally
	// restricted to an inclusive (slot, block index) range. Only the hash,
	// block hash, slot and block index of each transaction are populated. A
	// limit of zero or less applies no limit.
	GetAssetTransactions(
		policyID lcommon.Blake2b224,
		assetName []byte,
		from *models.AddressTransactionPosition,
		to *models.AddressTransactionPosition,
		limit int,
		offset int,
		descending bool,
		txn types.Txn,
	) ([]models.Transaction, error)

	// CountAssetTransactions returns the number of transactions
	// GetAssetTransactions would list for the same range.
	CountAssetTransactions(
		policyID lcommon.Blake2b224,
		assetName []byte,
		from *models.AddressTransactionPosition,
		to *models.AddressTransactionPosition,
		txn types.Txn,
	) (int, error)

	// ListScriptHashes returns the hashes of the stored scripts in the order
	// they were first recorded (oldest first, or newest first when
	// descending). A limit of zero or less applies no limit.
	ListScriptHashes(
		limit int,
		offset int,
		descending bool,
		txn types.Txn,
	) ([][]byte, error)

	// CountScripts returns the number of stored scripts.
	CountScripts(txn types.Txn) (int, error)

	// GetScriptRedeemers returns the redeemers that executed a script,
	// vote and propose redeemers excluded as Blockfrost does, in chain order (oldest
	// first, or newest first when descending). API storage mode only, and
	// only for transactions applied after the redeemer_script index
	// existed. A limit of zero or less applies no limit.
	GetScriptRedeemers(
		hash lcommon.ScriptHash,
		limit int,
		offset int,
		descending bool,
		txn types.Txn,
	) ([]models.ScriptRedeemerRef, error)

	// CountScriptRedeemers returns the number of redeemers that executed a
	// script, vote and propose redeemers excluded.
	CountScriptRedeemers(hash lcommon.ScriptHash, txn types.Txn) (int, error)

	// GetScriptReferenceUtxos returns the live UTxOs carrying the script as a
	// reference script, in the order the outputs were recorded (oldest
	// first, or newest first when descending). API storage mode only, and
	// only for outputs recorded after the utxo_reference_script index
	// existed. A limit of zero or less applies no limit.
	GetScriptReferenceUtxos(
		hash lcommon.ScriptHash,
		limit int,
		offset int,
		descending bool,
		txn types.Txn,
	) ([]models.Utxo, error)

	// CountScriptReferenceUtxos returns the number of live UTxOs carrying the
	// script as a reference script.
	CountScriptReferenceUtxos(
		hash lcommon.ScriptHash,
		txn types.Txn,
	) (int, error)

	// GetScript retrieves a script by its hash.
	GetScript(
		lcommon.ScriptHash,
		types.Txn,
	) (*models.Script, error)

	// SetBlockNonce stores a block nonce for a given block hash and slot.
	SetBlockNonce(
		[]byte, // blockHash
		uint64, // slotNumber
		[]byte, // nonce
		bool, // isCheckpoint
		types.Txn,
	) error

	// SetDatum stores a datum with its hash and slot.
	SetDatum(
		lcommon.Blake2b256,
		[]byte,
		uint64, // slot
		types.Txn,
	) error

	// SetPParams stores protocol parameters.
	SetPParams(
		[]byte, // params
		uint64, // slot
		uint64, // epoch
		uint, // eraId
		types.Txn,
	) error

	// SetPParamUpdate stores a protocol parameter update.
	SetPParamUpdate(
		[]byte, // genesis
		[]byte, // update
		uint64, // slot
		uint64, // epoch
		types.Txn,
	) error

	// SetTip sets the current chain tip.
	SetTip(
		ochainsync.Tip,
		types.Txn,
	) error

	// SetGenesisStaking stores genesis pool registrations and stake
	// delegations from the shelley-genesis.json staking section.
	// pools maps pool key hash (hex) to its registration certificate.
	// stakeDelegations maps staking credential hash (hex) to pool key hash (hex).
	SetGenesisStaking(
		pools map[string]lcommon.PoolRegistrationCertificate,
		stakeDelegations map[string]string,
		keyDeposit uint64,
		blockHash []byte,
		txn types.Txn,
	) error

	// SetGenesisStakingWithDeposits also records the genesis pool deposit.
	SetGenesisStakingWithDeposits(
		pools map[string]lcommon.PoolRegistrationCertificate,
		stakeDelegations map[string]string,
		keyDeposit uint64,
		poolDeposit uint64,
		blockHash []byte,
		txn types.Txn,
	) error

	// SetGenesisGovernance stores the initial DReps and stake/vote
	// delegations from the conway-genesis.json governance bootstrap
	// section. Records are stamped with slot 0 so they appear in the
	// ledger as having been present since genesis.
	SetGenesisGovernance(
		initialDReps conway.ConwayGenesisInitialDReps,
		delegs conway.ConwayGenesisDelegs,
		blockHash []byte,
		txn types.Txn,
	) error

	// Helper methods

	// DeleteBlockNoncesBeforeSlot removes block nonces older than the given slot.
	DeleteBlockNoncesBeforeSlot(uint64, types.Txn) error

	// DeleteBlockNoncesBeforeSlotWithoutCheckpoints removes block nonces older than the given slot,
	// excluding checkpoint nonces.
	DeleteBlockNoncesBeforeSlotWithoutCheckpoints(
		uint64,
		types.Txn,
	) error

	// DeleteBlockNoncesAfterPoint removes block nonces after a rollback
	// point and competing nonces at the same slot.
	DeleteBlockNoncesAfterPoint(ocommon.Point, types.Txn) error

	// GetMidnightCandidates retrieves live committee-candidate UTxOs with
	// inline datum bytes from metadata rows, without materializing block CBOR.
	GetMidnightCandidates(ledger.Address, types.Txn) ([]models.Utxo, error)

	// Reward state methods

	// SaveRewardAdaPots saves reward-related ADA pots for an epoch.
	SaveRewardAdaPots(
		*models.RewardAdaPots,
		types.Txn,
	) error

	// GetRewardAdaPots retrieves reward-related ADA pots for an epoch.
	GetRewardAdaPots(
		uint64, // epoch
		types.Txn,
	) (*models.RewardAdaPots, error)

	// SaveRewardSnapshot saves reward snapshot metadata for an epoch,
	// overwriting any existing row for the (epoch, snapshot_type) pair
	// (including its authoritative flag). Used by the authoritative
	// epoch-rollover capture, which must always win over a fallback row.
	SaveRewardSnapshot(
		*models.RewardSnapshot,
		types.Txn,
	) error

	// GetRewardSnapshot retrieves reward snapshot metadata for an epoch.
	GetRewardSnapshot(
		uint64, // epoch
		string, // snapshotType
		types.Txn,
	) (*models.RewardSnapshot, error)

	// SaveRewardSeedFailure records why an imported reward basis could not be
	// persisted, allowing the later reward boundary to report the durable cause.
	SaveRewardSeedFailure(uint64, string, string, uint64, types.Txn) error

	// GetRewardSeedFailure returns the durable imported reward-basis failure,
	// or an empty string when no failure was recorded.
	GetRewardSeedFailure(uint64, string, types.Txn) (string, error)

	// DeleteRewardSeedFailure clears a failure after successful seeding or when
	// the corresponding imported snapshot is rolled back.
	DeleteRewardSeedFailure(uint64, string, types.Txn) error

	// SaveImportedPoolBlockCounts records the per-pool block counts a bootstrap
	// snapshot carries for one epoch, which is the only source of pool
	// performance for an epoch that ended below the trust anchor.
	SaveImportedPoolBlockCounts(
		[]models.ImportedPoolBlockCount,
		types.Txn,
	) error

	// SaveImportedEpochBlockTotal records that an epoch's block counts came
	// from a bootstrap snapshot and the total its per-pool rows sum to. It is
	// what tells a certified zero-block epoch from an epoch nothing was
	// imported for, which the per-pool rows alone cannot.
	SaveImportedEpochBlockTotal(uint64, uint64, uint64, types.Txn) error

	// GetImportedPoolBlockCounts returns an epoch's imported per-pool block
	// counts keyed by pool key hash, and the epoch total. The bool reports
	// whether counts were imported for the epoch at all; false means unknown,
	// which is distinct from every pool minting nothing.
	GetImportedPoolBlockCounts(
		uint64,
		types.Txn,
	) (map[string]uint64, uint64, bool, error)

	// DeleteImportedPoolBlockCountsForEpoch removes an epoch's imported counts
	// so a re-import replaces rather than merges into a stale set.
	DeleteImportedPoolBlockCountsForEpoch(uint64, types.Txn) error

	// DeleteProvisionalRewardSnapshot deletes a non-authoritative reward
	// snapshot for an epoch and type. Authoritative boundary state is retained.
	DeleteProvisionalRewardSnapshot(uint64, string, types.Txn) error

	// SaveRewardPoolInputs saves per-pool reward inputs for an epoch.
	SaveRewardPoolInputs(
		[]*models.RewardPoolInput,
		types.Txn,
	) error

	// GetRewardPoolInputs retrieves all per-pool reward inputs for an epoch.
	GetRewardPoolInputs(
		uint64, // epoch
		types.Txn,
	) ([]*models.RewardPoolInput, error)

	// GetPendingRewardCreditRounds returns applied reward rounds retained until
	// rollback crosses their boundary. Their outputs may already be folded.
	GetPendingRewardCreditRounds(types.Txn) ([]models.RewardCreditRound, error)

	// HasPendingRewardCreditRounds reports whether any applied round has
	// spendable, unguarded account outputs not yet folded into account balances.
	HasPendingRewardCreditRounds(types.Txn) (bool, error)

	// HasUnfoldedRewardCreditsThroughEpoch reports whether any applied round
	// through snapshotEpoch has spendable, unguarded outputs not yet folded.
	HasUnfoldedRewardCreditsThroughEpoch(uint64, types.Txn) (bool, error)

	// FoldUncreditedRewardOutputsBefore marks folded the spendable, unguarded
	// outputs of every epoch below beforeEpoch that has no applied round, and
	// drops the epoch's DRep pending-credit rows. It returns how many epochs it
	// folded.
	FoldUncreditedRewardOutputsBefore(uint64, types.Txn) (int, error)

	// AddAppliedRewardCreditRound registers an applied reward round in the
	// caller's transaction.
	AddAppliedRewardCreditRound(models.RewardCreditRound, types.Txn) error

	// HasAppliedRewardCreditRound reports whether the snapshot epoch has been
	// applied, regardless of whether its output rows have been folded.
	HasAppliedRewardCreditRound(uint64, types.Txn) (bool, error)

	// SetPendingRewardCreditRounds replaces the applied-round index.
	SetPendingRewardCreditRounds([]models.RewardCreditRound, types.Txn) error

	// RewardCreditsAlreadyApplied reports, for each credit, whether its
	// account_reward_delta journal row already exists.
	RewardCreditsAlreadyApplied(
		[]models.AccountRewardCredit,
		types.Txn,
	) ([]bool, error)

	// TakeRewardEligibilityRecheck returns and clears the credentials whose
	// registration a rollback restored since the last call.
	TakeRewardEligibilityRecheck(types.Txn) ([]models.StakeCredentialRef, error)

	// GetStakeCredentialsWithRegistrationEvents returns the credentials with
	// a registration or deregistration certificate in the inclusive slot
	// range.
	GetStakeCredentialsWithRegistrationEvents(
		uint64, // fromSlot
		uint64, // toSlot
		types.Txn,
	) ([]models.StakeCredentialRef, error)

	// FoldRewardAccountOutputs marks a credential's unfolded credits of the
	// given credited rounds as added to account.reward. Call it in the
	// transaction that establishes that balance.
	FoldRewardAccountOutputs(
		[]uint64, // snapshot epochs of the credited rounds
		uint8, // credentialTag
		[]byte, // stakingKey
		types.Txn,
	) error
	// GetRewardAccountOutputsForCredential returns one credential's unfolded
	// credits (spendable, unguarded, not folded) in the given snapshot epochs.
	GetRewardAccountOutputsForCredential(
		[]uint64, // epochs
		uint8, // credentialTag
		[]byte, // stakingKey
		types.Txn,
	) ([]*models.RewardAccountOutput, error)
	// GetRewardAccountOutputsForEligibility returns one credential's unfolded
	// outputs in the given snapshot epochs, including outputs currently marked
	// nonspendable so the boundary can recheck registration changes.
	GetRewardAccountOutputsForEligibility(
		[]uint64, // epochs
		uint8, // credentialTag
		[]byte, // stakingKey
		types.Txn,
	) ([]*models.RewardAccountOutput, error)

	// GetPendingRewardAccountOutputsForCredential returns unfolded outputs in
	// applied reward rounds for one credential.
	GetPendingRewardAccountOutputsForCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		types.Txn,
	) ([]*models.RewardAccountOutput, error)

	// IterateUnfoldedRewardAccountOutputs invokes fn with every spendable,
	// unguarded reward account output not yet folded, of any epoch.
	IterateUnfoldedRewardAccountOutputs(
		types.Txn,
		func(*models.RewardAccountOutput) error,
	) error

	// ClaimPendingRewardCreditsForCredential marks every unfolded credit of
	// one stake credential in the credited rounds folded and returns them,
	// for the caller to write to the account in the same transaction.
	ClaimPendingRewardCreditsForCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		types.Txn,
	) ([]*models.RewardAccountOutput, error)

	// ClaimUnfoldedRewardCredits marks up to limit unfolded credits of one
	// credited round folded and returns them, for the caller to write to
	// their accounts in the same transaction, or to acknowledge a certified
	// imported state that already covers those credits.
	ClaimUnfoldedRewardCredits(
		uint64, // snapshotEpoch
		int, // limit
		types.Txn,
	) ([]*models.RewardAccountOutput, error)

	// FoldPendingRewardAccountOutputs marks all of a credential's unfolded
	// applied reward outputs as added to its account balance.
	FoldPendingRewardAccountOutputs(uint8, []byte, types.Txn) error

	// GetRewardAccountOutputsInPoolKeyHashRange returns an epoch's reward
	// account outputs whose pool_key_hash is in the inclusive [lo, hi] range.
	GetRewardAccountOutputsInPoolKeyHashRange(
		uint64, // epoch
		[]byte, // lo
		[]byte, // hi
		types.Txn,
	) ([]*models.RewardAccountOutput, error)

	// GetRewardAccountOutputsAfter returns up to limit of an epoch's reward
	// account outputs that follow the given one in pool key hash, credential
	// tag, staking key and reward type order; nil starts at the first.
	GetRewardAccountOutputsAfter(
		epoch uint64,
		after *models.RewardAccountOutput,
		limit int,
		txn types.Txn,
	) ([]*models.RewardAccountOutput, error)

	// SaveRewardStakeInputs saves per-credential reward snapshot inputs.
	SaveRewardStakeInputs([]*models.RewardStakeInput, types.Txn) error

	// GetRewardStakeInputs retrieves all per-credential reward inputs for an epoch.
	GetRewardStakeInputs(uint64, types.Txn) ([]*models.RewardStakeInput, error)

	// GetRewardStakeInputsInPoolKeyHashRange retrieves per-credential reward
	// inputs for an epoch whose pool_key_hash falls in the inclusive [lo, hi]
	// range, so a caller can process a contiguous batch of pools' delegators
	// at a time instead of loading every pool's stake inputs at once.
	GetRewardStakeInputsInPoolKeyHashRange(
		epoch uint64,
		poolKeyHashLo []byte,
		poolKeyHashHi []byte,
		txn types.Txn,
	) ([]*models.RewardStakeInput, error)

	// DeleteRewardInputsForEpoch deletes reward-calculation input rows for an epoch.
	DeleteRewardInputsForEpoch(uint64, types.Txn) error

	// DeleteRewardOutputsForEpoch deletes reward-calculation output rows for an epoch.
	DeleteRewardOutputsForEpoch(uint64, types.Txn) error
	// DeleteRewardAccountOutputBatchForEpoch deletes at most limit
	// reward_account_output rows of an epoch and returns how many it deleted;
	// fewer than limit means none remain. A limit that is not positive is an
	// error.
	DeleteRewardAccountOutputBatchForEpoch(
		epoch uint64,
		limit int,
		txn types.Txn,
	) (int, error)

	// SaveRewardPoolOutputs saves per-pool reward calculation outputs.
	SaveRewardPoolOutputs([]*models.RewardPoolOutput, types.Txn) error

	// GetRewardPoolOutputs retrieves per-pool reward calculation outputs.
	GetRewardPoolOutputs(uint64, types.Txn) ([]*models.RewardPoolOutput, error)

	// SaveRewardAccountOutputs saves per-account reward calculation outputs.
	SaveRewardAccountOutputs([]*models.RewardAccountOutput, types.Txn) error

	// GetRewardAccountOutputs retrieves per-account reward calculation outputs.
	GetRewardAccountOutputs(
		uint64,
		types.Txn,
	) ([]*models.RewardAccountOutput, error)

	// GetRewardAccountOutputsByCredential retrieves reward account output
	// rows for a stake credential tag/hash pair across every epoch that has
	// not yet been pruned, paginated and ordered by epoch. Used by the
	// Blockfrost account reward-history endpoint.
	//
	// Only credited rows (spendable = true and guarded = false) are returned.
	// Either excluded state records a reward that never reached the account:
	// deregistration routes non-spendable value to the unspendable total,
	// while CIP-0163 expiry leaves guarded value undistributed.
	//
	// The history also holds the pool deposit refunds POOLREAP credited to
	// the account, as RewardTypePoolDepositRefund rows whose PoolKeyHash is
	// the retired pool and whose Epoch is its retirement epoch. Rows are
	// ordered by earned epoch (a calculated reward's Epoch plus one, a
	// refund's Epoch), then leader, member, refund, then pool.
	GetRewardAccountOutputsByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		int, // limit
		int, // offset
		string, // order (asc|desc)
		types.Txn,
	) ([]*models.RewardAccountOutput, error)

	// CountRewardAccountOutputsByCredential retrieves the total count of
	// reward account output rows for a stake credential tag/hash pair.
	//
	// Counts only spendable, unguarded rows and pool deposit refunds, matching
	// GetRewardAccountOutputsByCredential's filter. The two must agree, or
	// pagination advertises pages of rewards that were never paid.
	CountRewardAccountOutputsByCredential(
		uint8, // credentialTag
		[]byte, // stakingKey
		types.Txn,
	) (int, error)

	// DeleteRewardStateAfterSlot deletes reward-state rows captured from
	// rolled-back blocks.
	DeleteRewardStateAfterSlot(uint64, types.Txn) error

	// DeleteRewardStateBeforeEpoch deletes reward-state rows older than the
	// retained snapshot window, in every storage mode: it deletes both
	// reward_stake_input and reward_account_output, except a credited
	// round's unfolded account outputs. See snapshot.Manager's
	// cleanupOldSnapshots for the window.
	DeleteRewardStateBeforeEpoch(context.Context, uint64, types.Txn) error

	// Network state methods

	// SetNetworkState stores the treasury and reserves balances.
	SetNetworkState(
		treasury, reserves uint64,
		slot uint64,
		txn types.Txn,
	) error

	// GetNetworkState retrieves the most recent network state.
	GetNetworkState(types.Txn) (*models.NetworkState, error)

	// GetNetworkStateAsOfSlot retrieves the most recent network state
	// recorded at or before the given slot, for a historical
	// GetStakeDistribution answer rather than
	// GetNetworkState's always-latest row.
	GetNetworkStateAsOfSlot(uint64, types.Txn) (*models.NetworkState, error)

	// DeleteNetworkStateAfterSlot removes network state records
	// added after the given slot. This is used during chain
	// rollbacks.
	DeleteNetworkStateAfterSlot(uint64, types.Txn) error

	// Network donation methods

	// AddNetworkDonation records a block's total Conway treasury
	// donation for the given slot and epoch. Idempotent per slot.
	AddNetworkDonation(
		slot, epoch, amount uint64,
		txn types.Txn,
	) error

	// SumNetworkDonationsForEpoch returns the total donation
	// contributed by blocks in the given epoch.
	SumNetworkDonationsForEpoch(epoch uint64, txn types.Txn) (uint64, error)

	// ListNetworkDonations returns every donation record, in slot order.
	ListNetworkDonations(txn types.Txn) ([]models.NetworkDonation, error)

	// DeleteNetworkDonationsAfterSlot removes donation records added
	// after the given slot. This is used during chain rollbacks.
	DeleteNetworkDonationsAfterSlot(uint64, types.Txn) error

	// DeleteNetworkDonationsForEpoch removes every donation record tagged
	// with the given epoch. A ledger-state import uses it to replace the
	// anchor epoch's local rows with the snapshot's own total.
	DeleteNetworkDonationsForEpoch(epoch uint64, txn types.Txn) error

	// State rollback methods

	// RestoreAccountStateAtSlot reverts account delegation state to the given
	// slot. For accounts modified after the slot, this restores their Pool and
	// Drep delegations to the state they had at the given slot, or deletes
	// them if they were registered after that slot.
	RestoreAccountStateAtSlot(uint64, types.Txn) error

	// RestorePoolStateAtSlot reverts pool state to the given slot. Pools
	// registered only after the slot are deleted; remaining pools have their
	// denormalized fields restored from the most recent registration at or
	// before the slot.
	RestorePoolStateAtSlot(uint64, types.Txn) error

	// ClearDanglingDRepDelegations applies the Conway PV10 HARDFORK transition.
	// It clears credential-backed delegations to inactive DReps, then
	// rebuilds the reverse delegator index from active account state. Both
	// writes use atSlot history so rollback restores the pre-transition links.
	// Pseudo-DRep delegations are preserved. Returns the cleared account count.
	ClearDanglingDRepDelegations(atSlot uint64, txn types.Txn) (int, error)

	// DeletePParamsAfterSlot removes protocol parameter records added after
	// the given slot.
	DeletePParamsAfterSlot(uint64, types.Txn) error

	// DeletePParamUpdatesAfterSlot removes protocol parameter update records
	// added after the given slot.
	DeletePParamUpdatesAfterSlot(uint64, types.Txn) error

	// Sync state methods (ephemeral key-value for one-time operations)

	// GetSyncState retrieves a sync state value by key.
	// Returns empty string if the key does not exist.
	GetSyncState(string, types.Txn) (string, error)

	// GetSyncStateBounded retrieves a sync state value by key only when its
	// size is at most maxBytes; a larger value is not read and the call fails
	// with ErrSyncStateTooLarge. Returns empty string if the key does not
	// exist.
	GetSyncStateBounded(string, int, types.Txn) (string, error)

	// SetSyncState stores or updates a sync state value.
	SetSyncState(string, string, types.Txn) error

	// DeleteSyncState removes a sync state key.
	DeleteSyncState(string, types.Txn) error

	// ListSyncStateKeysByPrefix returns every sync_state key that begins with
	// the given prefix (used to enumerate the persisted deferred-header
	// markers so their retention floor survives a restart).
	ListSyncStateKeysByPrefix(string, types.Txn) ([]string, error)

	// Backfill checkpoint methods

	// GetBackfillCheckpoint retrieves a backfill checkpoint by phase.
	// Returns nil (not error) if no checkpoint exists for the phase.
	GetBackfillCheckpoint(
		phase string,
		txn types.Txn,
	) (*models.BackfillCheckpoint, error)

	// SetBackfillCheckpoint creates or updates a backfill checkpoint,
	// upserting on the Phase column.
	SetBackfillCheckpoint(
		checkpoint *models.BackfillCheckpoint,
		txn types.Txn,
	) error

	// DiskSize returns the on-disk size of the metadata store in bytes.
	// Returns 0 for remote databases where local size is not meaningful.
	DiskSize() (int64, error)

	// Midnight indexer methods
	InsertMidnightGovernanceDatum(
		types.Txn,
		*models.MidnightGovernanceDatum,
	) error
	DeleteMidnightGovernanceDatumsByBlock(types.Txn, uint64) error
	GetLatestMidnightGovernanceDatum(
		string,
		uint64,
		types.Txn,
	) (*models.MidnightGovernanceDatum, error)
	GetLatestMidnightAriadneParams(
		types.Txn,
	) (*models.MidnightAriadneParams, error)
	GetMidnightAriadneParamsByEpoch(
		uint64,
		types.Txn,
	) (*models.MidnightAriadneParams, error)
	GetMidnightAriadneParamsAtOrBeforeEpoch(
		uint64,
		types.Txn,
	) (*models.MidnightAriadneParams, error)
	UpsertMidnightAriadneParams(types.Txn, *models.MidnightAriadneParams) error
	DeleteMidnightAriadneParamsByEpoch(types.Txn, uint64) error
	CreateMidnightAriadneRollback(
		types.Txn,
		*models.MidnightAriadneRollback,
	) error
	FindMidnightAriadneRollbacksByBlock(
		types.Txn,
		uint64,
	) ([]models.MidnightAriadneRollback, error)
	DeleteMidnightAriadneRollbacksByBlock(types.Txn, uint64) error
	DeleteMidnightAriadneRollbacksBeforeBlock(types.Txn, uint64) error
	DeleteMidnightAriadneRollbacksAfterBlock(types.Txn, uint64) error
	CreateMidnightCandidateRemoval(
		types.Txn,
		*models.MidnightCandidateRemoval,
	) error
	FindMidnightCandidateRemovalsByBlock(
		types.Txn,
		uint64,
	) ([]models.MidnightCandidateRemoval, error)
	DeleteMidnightCandidateRemovalsByBlock(types.Txn, uint64) error
	DeleteMidnightCandidateRemovalsBeforeBlock(types.Txn, uint64) error
	DeleteMidnightCandidateRemovalsAfterBlock(types.Txn, uint64) error
	UpsertMidnightEpochTransition(
		types.Txn,
		*models.MidnightEpochTransition,
	) error
	GetMidnightEpochTransitionByBlock(
		types.Txn,
		uint64,
	) (*models.MidnightEpochTransition, error)
	DeleteMidnightEpochTransitionsByBlock(types.Txn, uint64) error
	DeleteMidnightEpochTransitionsBeforeBlock(types.Txn, uint64) error
	DeleteMidnightEpochTransitionsAfterBlock(types.Txn, uint64) error
	UpsertMidnightEpochCandidates(
		types.Txn,
		*models.MidnightEpochCandidates,
	) error
	DeleteMidnightEpochCandidatesByBlock(types.Txn, uint64) error
	GetMidnightEpochCandidatesByEpoch(
		uint64,
		types.Txn,
	) (*models.MidnightEpochCandidates, error)
	InsertMidnightCommitteeCandidateRegistration(
		types.Txn,
		*models.MidnightCommitteeCandidateRegistration,
	) error
	DeleteMidnightCommitteeCandidateRegistrationsByBlock(
		types.Txn,
		uint64,
	) error
	GetMidnightCommitteeCandidateRegistrationsByTxHashes(
		[][]byte,
		types.Txn,
	) ([]models.MidnightCommitteeCandidateRegistration, error)
}

// AddressTransactionIndexRebuilder upgrades the API-mode address index when
// persisted rows predate payment-credential kind tracking. The callback must
// reconstruct one transaction's complete address associations from retained
// ledger data; an error leaves the index unavailable for retry on next start.
type AddressTransactionIndexRebuilder interface {
	RebuildAddressTransactionIndex(
		context.Context,
		func(context.Context, models.Transaction) ([]models.AddressTransaction, error),
	) error
}

// DatumIndexer is the narrow optional capability used by a datum-only
// IndexerDB profile. It records the inline and witness datums carried by a
// transaction without writing the transaction's other API detail.
type DatumIndexer interface {
	IndexTransactionDatums(
		lcommon.Transaction,
		uint64,
		types.Txn,
	) error
	DeleteDatumsAtOrAfterSlot(uint64, types.Txn) error
	DeleteDatumsBeforeSlot(uint64, types.Txn) error
}

// ActivePayloadChecker is implemented by stores whose payload columns name
// block bytes. History expiry asks it whether a block still holds a payload in
// use before expiring the block.
type ActivePayloadChecker interface {
	BlockHoldsActivePayloads(
		ctx context.Context,
		slot uint64,
		hash []byte,
		currentEpoch uint64,
	) (bool, error)
}

// UtxoSpendStateReader optionally narrows consumed-input recovery reads. A nil
// result means the reference is absent, including from any pending UTxO overlay.
// Providers must observe the same transaction and overlay visibility as
// GetUtxoIncludingSpent. Providers without this capability keep the full lookup.
type UtxoSpendStateReader interface {
	GetUtxoSpendState([]byte, uint32, types.Txn) (*models.UtxoSpendState, error)
}

// BatchIdentityResolver optionally resolves, ahead of a batch's
// transactions, the identity rows of the transactions and blocks it will
// apply, so the batch writes them with a few multi-row statements instead of
// one per row. The resolution lasts until the accumulator's SQL transaction
// ends or rolls back; a transaction or block it did not cover is resolved as
// it is applied.
type BatchIdentityResolver interface {
	ResolveBatchIdentities(
		accumulator types.MetadataBatchAccumulator,
		txn types.Txn,
		transactionHashes [][]byte,
		blockHashes [][]byte,
	) error
}

// LeiosClosureUtxoOverlay optionally batches plain certified-closure UTxO
// writes in API mode while retaining spent rows and their address history.
// Eligibility is established without mutations in the caller's transaction;
// false leaves the ordinary closure writer selected. True requires that only
// the preflighted transactions use the accumulator until FlushBatch.
type LeiosClosureUtxoOverlay interface {
	EnableLeiosClosureUtxoOverlay(
		accumulator types.MetadataBatchAccumulator,
		txn types.Txn,
		transactions []lcommon.Transaction,
	) (bool, error)
}

// LeiosClosureBatchPreparer optionally chooses an ordered prefix of a closure
// for one accumulator window. Preparing the next window materializes the
// preceding UTxO overlay before validation; providers may flush its deferred
// API rows too. The caller flushes the complete closure at the end.
// A nonempty request returns a count in
// [1, len(txs)].
// Preparation does not apply transactions or change validation order.
type LeiosClosureBatchPreparer interface {
	PrepareLeiosClosureBatch(
		accumulator types.MetadataBatchAccumulator,
		txn types.Txn,
		txs []lcommon.Transaction,
	) (int, error)
}

// PlannerStatsUpdater is an optional interface for metadata stores that can
// collect query-planner statistics. SQLite and PostgreSQL run ANALYZE; MySQL
// refreshes statistics through deferred-index maintenance instead.
type PlannerStatsUpdater interface {
	UpdatePlannerStats() error
}

// ContextPlannerStatsUpdater refreshes planner statistics with cancellation.
type ContextPlannerStatsUpdater interface {
	UpdatePlannerStatsContext(context.Context) error
}

// IncrementalPlannerStatsUpdater is an optional interface for metadata stores
// whose planner statistics can be maintained incrementally while the node
// runs. trigger labels the run for metrics ("startup" or "epoch"). A store that does not implement it, or whose backend has no
// incremental form, leaves statistics untouched.
type IncrementalPlannerStatsUpdater interface {
	OptimizePlannerStatsContext(
		ctx context.Context,
		trigger string,
	) (types.PlannerStatsResult, error)
}

// PlannerStatsBackfillSyncKey records the completed backfill whose planner
// statistics were refreshed after rebuilding critical indexes.
const PlannerStatsBackfillSyncKey = "metadata_planner_stats_backfill"

// RewardSeedFailureSlotReader is implemented by a metadata store that returns
// the slot an imported reward-basis failure was captured at with its reason.
type RewardSeedFailureSlotReader interface {
	GetRewardSeedFailureSlot(
		epoch uint64,
		snapshotType string,
		txn types.Txn,
	) (string, uint64, error)
}

// RewardStakeInputSetStore is an optional capability of a metadata store: it
// stores the stake inputs of an epoch as the change from the preceding epoch.
type RewardStakeInputSetStore interface {
	// SaveRewardStakeInputSet replaces the complete stake input set of epoch
	// with inputs. Readers return exactly the rows SaveRewardStakeInputs
	// would have stored.
	SaveRewardStakeInputSet(
		epoch uint64,
		inputs []*models.RewardStakeInput,
		txn types.Txn,
	) error
}

// RewardStakeCaptureStore is an optional capability of a metadata store: it
// keeps the per-pool live stake and the credentials changed since the last
// epoch-boundary capture, so the capture reads the changes rather than every
// credential.
type RewardStakeCaptureStore interface {
	// BeginRewardStakeCapture starts the capture of epoch under the CIP-0163
	// gate expiryEpoch (zero for off) and empties the dirty set. It returns
	// nil when the capture must read every credential.
	BeginRewardStakeCapture(
		epoch uint64,
		expiryEpoch uint64,
		txn types.Txn,
	) (*models.RewardStakeCaptureBase, error)
	// GetLiveStakeInputsForCredentials returns the live stake input of each
	// of refs that is registered and delegated and that the CIP-0163 gate
	// expiryEpoch (zero for off) counts.
	GetLiveStakeInputsForCredentials(
		refs []models.StakeCredentialRef,
		expiryEpoch uint64,
		txn types.Txn,
	) ([]*models.RewardStakeInput, error)
	// GetLivePoolDelegators returns the registered credentials whose live row
	// names one of pools.
	GetLivePoolDelegators(
		pools [][]byte,
		txn types.Txn,
	) ([]models.StakeCredentialRef, error)
	// GetOpenRewardStakeInputs returns the stored stake inputs of refs in the
	// latest stored set.
	GetOpenRewardStakeInputs(
		refs []models.StakeCredentialRef,
		txn types.Txn,
	) ([]*models.RewardStakeInput, error)
	// SaveRewardStakeInputDelta stores the stake input set of epoch as the
	// latest stored set changed at candidates.
	SaveRewardStakeInputDelta(
		epoch uint64,
		capturedSlot uint64,
		boundarySlot uint64,
		inputs []*models.RewardStakeInput,
		candidates []models.StakeCredentialRef,
		excludedPools [][]byte,
		txn types.Txn,
	) error
	// FinalizeRewardStakeCapture marks the stored set of epoch as the base of
	// the next capture when valid.
	FinalizeRewardStakeCapture(
		epoch uint64,
		valid bool,
		sticky []models.StakeCredentialRef,
		txn types.Txn,
	) error
}
