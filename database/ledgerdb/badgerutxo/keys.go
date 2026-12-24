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

package badgerutxo

// Every row family in the store is keyed by a one-byte tag, and every
// marker key starts with 'm'. This file is the only place either is
// declared; internal/utxoset uses the exported names. Bootstrap's
// DropPrefix and the load code treat a tag as the whole of a family, so
// two families sharing a first byte would drop or misread each other's
// rows; TestKeyFamiliesDoNotOverlap fails when they do. Each byte is
// persisted in existing stores and must never change. The layout of each
// family is documented where it is read and written.

// Row family tags.
const (
	// UTxOTag keys live outputs: u <tx id:32> <index:4 BE>.
	UTxOTag = 'u'
	// JournalTag keys the UTxO journal: j <seq:8 BE>.
	JournalTag = 'j'
	// AggTag keys the aggregator's running sums: a <caller's key>.
	AggTag = 'a'
	// NonceTag keys block nonces: n <slot:8 BE> <hash>.
	NonceTag = 'n'
	// EpochTag keys epoch rows: e <epoch:8 BE>.
	EpochTag = 'e'
	// SnapshotTag keys pool stake snapshot rows: s <epoch:8 BE> ...
	SnapshotTag = 's'
	// SummaryTag keys epoch summary rows: f <epoch:8 BE>.
	SummaryTag = 'f'
	// NetworkStateTag keys treasury and reserves rows: t <slot:8 BE>.
	NetworkStateTag = 't'
	// DonationTag keys donation rows: d <slot:8 BE>.
	DonationTag = 'd'
	// PParamsTag keys protocol parameter rows: p <era> <epoch> <seq>.
	PParamsTag = 'p'
	// PParamsSlotTag keys the protocol parameter rollback index:
	// q <added slot:8 BE> <seq:8 BE>.
	PParamsSlotTag = 'q'
	// AccountTag keys accounts: c <tag:1> <key>.
	AccountTag = 'c'
	// AccountPoolTag keys the account-by-pool index: b <len:1> <pool> ...
	AccountPoolTag = 'b'
	// AccountDRepTag keys the account-by-DRep index:
	// v <type:1> <len:1> <DRep> ...
	AccountDRepTag = 'v'
	// StateJournalTag keys the state journal of the computed rows
	// (accounts, DReps, DRep delegator links, the dormancy counter):
	//
	//	k <slot:8 BE> <primary key>   the row before its first change at
	//	                              slot: 0 for absent, else 1 and its value
	//
	// A rollback restores every row changed after the target, newest slot
	// first, on either rollback path; journal pruning drops the entries
	// below the rollback window.
	StateJournalTag = 'k'
	// RewardRecordTag keys applied reward credits and withdrawals:
	// r <slot:8 BE> <kind:1> <len:1> <source> <tag:1> <key>. A record
	// makes the same credit or withdrawal at the same slot apply once, as
	// the metadata store's account_reward_delta uniqueness does.
	RewardRecordTag = 'r'
	// DRepTag keys DReps: g <tag:1> <credential>.
	DRepTag = 'g'
	// DRepLinkTag keys live DRep delegator links:
	// l <tag:1> <len:1> <DRep> <tag:1> <key>.
	DRepLinkTag = 'l'
	// DormancyTag is the first byte of DormancyKey, the only row it keys.
	DormancyTag = 'z'
	// PoolTag keys a pool's computed state: w <pool key hash>.
	PoolTag = 'w'
	// PoolHistoryTag keys a pool's certificate events, oldest first:
	// y <len:1> <pool> <slot:8 BE> <position:8 BE>. The position orders
	// events inside a slot.
	PoolHistoryTag = 'y'
	// StakeHistoryTag keys stake registration events:
	// h <tag:1> <len:1> <key> <slot:8 BE> <position:8 BE>.
	StakeHistoryTag = 'h'
	// DRepDepositTag keys a DRep's latest registration:
	// i <tag:1> <len:1> <credential>.
	DRepDepositTag = 'i'
	// OpCertTag keys a pool's op-cert counter: o <pool key hash>, valued
	// with the highest sequence observed, the slot of the latest
	// observation and the sequence observed at that slot, 8 bytes big-endian
	// each. legacyOpCertsKey marked counters without the last sequence, which
	// are reloaded rather than read.
	OpCertTag = 'o'
	// PParamUpdateTag keys protocol parameter update proposals:
	// x <slot:8 BE> <index:4 BE> <genesis key hash>, valued with the epoch
	// (8 bytes BE) then the CBOR. The slot is the one the proposal was
	// stored at, so a rollback restores the rows by slot.
	PParamUpdateTag = 'x'
	// GenesisDelegationTag keys genesis delegations:
	// G <slot:8 BE> <position:8 BE>.
	GenesisDelegationTag = 'G'
	// MIRCertTag keys MIR certificates: M <slot:8 BE> <position:8 BE>.
	MIRCertTag = 'M'
	// CommitteeMemberTag keys committee member rows:
	// C <slot:8> <tag:1> <cold hash>.
	CommitteeMemberTag = 'C'
	// CommitteeQuorumTag keys committee quorum rows: Q <slot:8>.
	CommitteeQuorumTag = 'Q'
	// ConstitutionTag keys constitution rows: N <slot:8>.
	ConstitutionTag = 'N'
	// HotAuthTag keys a cold credential's latest hot-key authorization:
	// H <tag:1> <cold credential>.
	HotAuthTag = 'H'
	// ResignTag keys a cold credential's latest resignation:
	// R <tag:1> <cold credential>.
	ResignTag = 'R'
	// ProposalTag keys governance proposals:
	// P <tx hash:32> <action index:4 BE>.
	ProposalTag = 'P'
	// VoteTag keys governance votes:
	// V <tx hash:32> <action index:4 BE> <voter ...>.
	VoteTag = 'V'
	// RewardOutputTag keys credit-eligible reward account outputs.
	RewardOutputTag = 'O'
	// RewardEpochTag keys the epoch index of a RewardOutputTag row.
	RewardEpochTag = 'F'
	// RewardRoundTag keys credited reward rounds: W <epoch:8 BE>.
	RewardRoundTag = 'W'
	// RewardPostSnapTag keys credits applied after the SNAP point.
	RewardPostSnapTag = 'X'
	// ImportBaselineTag keys an account's import baseline, the virtual
	// registration a snapshot import, genesis or a catch-up import
	// established: B <tag:1> <key>.
	ImportBaselineTag = 'B'
	// WitnessTag keys the slots a stake credential was witnessed at, by a
	// stake-witnessing certificate or a reward withdrawal:
	// K <tag:1> <len:1> <key> <slot:8 BE>, with no value; a witness of a
	// Leios closure, which takes effect at an earlier slot, appends that
	// effective slot as 8 more bytes BE to the key.
	WitnessTag = 'K'
	// DelegationTag keys the pool delegation certificates of a stake
	// credential: D <tag:1> <len:1> <key> <applied slot:8 BE> <position:8 BE>,
	// valued with the effective slot (8 bytes BE) and the pool key hash.
	DelegationTag = 'D'
	// ClosureUtxoTag keys the staked outputs a Leios closure created or
	// spent at a slot before the one it was applied at:
	// L <applied slot:8 BE> <kind:1> <tx hash:32> <index:4 BE>, valued with
	// the effective slot (8 bytes BE), the lovelace (8 bytes BE) and the
	// stake sum key. Kind 0 is a created output, kind 1 a spent one.
	ClosureUtxoTag = 'L'
	// RewardBlocksTag keys the per-epoch block and fee rows reward
	// calculation reads: E <epoch:8 BE> <kind:1> ..., one prefix per epoch
	// so pruning an epoch is a prefix delete.
	RewardBlocksTag = 'E'
	// RewardStakeInputTag keys the per-credential stake of a reward
	// snapshot: I <epoch:8 BE> <pool:28> <credential tag:1> <credential:28>.
	RewardStakeInputTag = 'I'
	// RewardStakeSpanTag keys one credential's stake input over a range of
	// epochs: 7 <pool:28> <credential tag:1> <credential:28> <first epoch:8 BE>.
	RewardStakeSpanTag = '7'
	// RewardStakeEpochTag keys the mark of an epoch whose stake inputs are
	// held as spans: 8 <epoch:8 BE>.
	RewardStakeEpochTag = '8'
	// RewardStakeClosedTag indexes the closed spans by their last epoch:
	// 9 <last epoch:8 BE> <span key without its tag>, with no value.
	RewardStakeClosedTag = '9'
	// RewardPoolInputTag keys a reward snapshot's per-pool inputs:
	// J <epoch:8 BE> <pool:28>.
	RewardPoolInputTag = 'J'
	// RewardSnapshotTag keys a reward snapshot's header and its imported
	// basis failure: S <epoch:8 BE> <kind:1> <snapshot type>.
	RewardSnapshotTag = 'S'
	// RewardPotsTag keys an epoch's ADA pots: A <epoch:8 BE>.
	RewardPotsTag = 'A'
	// RewardDerivedTag keys the reward outputs a precompute derives from the
	// snapshot inputs: U <epoch:8 BE> <kind:1> ...
	RewardDerivedTag = 'U'
	// RewardCursorTag keys an epoch's reward precompute cursor:
	// Z <epoch:8 BE>.
	RewardCursorTag = 'Z'
	// ImportedBlocksTag keys the block counts a snapshot import carried for
	// the epochs below its anchor, kept as imported rather than merged into
	// the windowed RewardBlocksTag rows: Y <epoch:8 BE> <kind:1> ...
	ImportedBlocksTag = 'Y'
	// GovernanceBoundaryTag keys the governance state of each Conway epoch
	// boundary: # <epoch:8 BE>, valued with the boundary slot (8 bytes BE)
	// and the encoded snapshot. Each row is journaled at its boundary slot.
	GovernanceBoundaryTag = '#'
	// InactivityTag keys the one-time CIP-0163 delegator inactivity
	// activation: 0 <kind:1> ..., kind 0 the epoch it ran at and kind 1 a
	// credential it stamped.
	InactivityTag = '0'
	// RatifyPendingTag keys the record of a boundary whose ratification
	// decision is not written yet, the only row under it.
	RatifyPendingTag = '1'
	// RewardLikelihoodTag keys the non-myopic pool-ranking state a reward
	// update installs: 2 <kind:1> <epoch:8 BE> [<pool:28>].
	RewardLikelihoodTag = '2'
	// TxIndexTag keys the transaction index, every transaction the ledger has
	// applied on its chain: 3 <tx hash:32>, valued with the slot of the block
	// the transaction was applied in (8 bytes BE), its position in that
	// block (4 bytes BE), its era id (1 byte), whether it is phase-2 valid
	// (1 byte) and the block's hash. A Leios closure transaction records the
	// ranking block that certified its endorser block.
	TxIndexTag = '3'
	// DRepPowerTag keys the maintained voting power of a DRep: 4 <type:1>
	// <len:1> <DRep>, valued with the lovelace its delegating accounts hold
	// as UTxO stake plus reward balance and the number of those accounts
	// (8 bytes BE each). It is derived from the account, stake sum and
	// reward output families by the writers of those, in their transaction,
	// and is not journaled: a rollback restores its inputs through the same
	// writers.
	DRepPowerTag = '4'
	// DRepContribTag keys what one account contributes to the DRep it
	// delegates to: 5 <tag:1> <key>, valued with the DRep type (1 byte), the
	// account's UTxO stake, reward balance and CIP-0163 expiration epoch
	// (8 bytes BE each) and the DRep credential.
	DRepContribTag = '5'
	// DRepPendingTag keys the unfolded reward outputs of an epoch held by the
	// accounts delegating to a DRep: 6 <epoch:8 BE> <type:1> <len:1> <DRep>,
	// valued with the lovelace (8 bytes BE). Only the epochs whose round is
	// credited count towards the DRep's power.
	DRepPendingTag = '6'
	// DRepExpiringTag keys the part of a DRep's power held by delegating
	// accounts with a CIP-0163 expiration epoch, per that epoch:
	// % <type:1> <len:1> <DRep> <expiration:8 BE>, valued as a DRepPowerTag
	// row. A read gated at epoch E subtracts the rows below E. It is derived
	// as DRepPowerTag is.
	DRepExpiringTag = '%'
	// DRepExpiringPendingTag keys the part of a DRepPendingTag row held by
	// accounts with a CIP-0163 expiration epoch, per that epoch:
	// ^ <epoch:8 BE> <type:1> <len:1> <DRep> <expiration:8 BE>, valued with
	// the lovelace (8 bytes BE).
	DRepExpiringPendingTag = '^'
	// PoolStakeTag keys the maintained live stake of a pool: ! <len:1> <pool>,
	// valued with the lovelace its delegating accounts hold as UTxO stake plus
	// reward balance, the number of those accounts and how many of them hold
	// a positive amount (8 bytes BE each). Unfolded reward outputs are not
	// part of it. Like the DRep power rows it is derived from the account and
	// stake sum families by the writers of those, in their transaction, and
	// is not journaled: a rollback restores its inputs through the same
	// writers.
	PoolStakeTag = '!'
	// PoolExpiringTag keys the part of a pool's maintained live stake held by
	// delegating accounts with a CIP-0163 expiration epoch, per that epoch:
	// ( <len:1> <pool> <expiration:8 BE>, valued as a PoolStakeTag row. A
	// capture gated at epoch E subtracts the rows below E. It is derived as
	// PoolStakeTag is.
	PoolExpiringTag = '('
	// AccountExpiryTag indexes the accounts delegating to a pool by their
	// nonzero CIP-0163 expiration epoch: ) <expiration:8 BE> <tag:1> <key>,
	// with no value. A capture reads again the accounts whose expiration lies
	// between the previous capture's gate and its own.
	AccountExpiryTag = ')'
	// StakeDirtyTag keys the credentials whose pool stake contribution changed:
	// & <seq:8 BE> <tag:1> <key>, with no value. seq is the journal sequence
	// the writing transaction began at, so every row of the commit that began
	// a stake capture is at or above that capture's cutoff, however the
	// commit's writes are ordered.
	StakeDirtyTag = '&'
	// StakeCaptureTag keys the one row that records the stored stake input
	// set the dirty rows are measured against: + .
	StakeCaptureTag = '+'
	// OpenSpanTag indexes the open stake spans by credential:
	// * <tag:1> <key>, valued with the span's pool and first epoch. It is
	// journaled with the span it names.
	OpenSpanTag = '*'

	// retiredSnapshotSlotTag and retiredDRepHistoryTag keyed families no
	// release reads. The layout migration deletes their rows, and no family
	// may take either byte while a store can still hold them.
	retiredSnapshotSlotTag = '$'
	retiredDRepHistoryTag  = 'T'
)

// MarkerPrefix starts every marker key. No row family tag may equal it.
const MarkerPrefix = 'm'

// DormancyKey holds the DRep dormancy counter. It is the one key outside
// the marker namespace, under DormancyTag.
var DormancyKey = []byte("zdormant")

// Marker keys. Each is set once the rows it names are complete, or holds a
// store-wide counter; a store without it reloads the rows.
var (
	tipKey   = []byte("mtip")
	countKey = []byte("mcount")
	// seqKey holds the next journal sequence number.
	seqKey = []byte("mseq")
	// formatKey holds formatVersion once the store's contents, journal and
	// sums are all in the current format.
	formatKey = []byte("mfmt")
	// bootstrapKey is written in the transaction that clears the markers a
	// bootstrap replaces and removed in the one that writes the new count,
	// format and tip. While it is present the contents are a partial
	// bootstrap and every read and write but Stale and BootstrapIncomplete
	// fails with ErrBootstrapIncomplete.
	bootstrapKey = []byte("mbootstrap")
	// noncesKey is set once the store holds every block nonce up to its tip.
	// legacyNoncesKey marked nonces written when a rewrite could clear a
	// checkpoint flag, which are reloaded rather than read.
	noncesKey       = []byte("mnonce2")
	legacyNoncesKey = []byte("mnonce")
	// accountsKey is set once the store holds every account up to its tip.
	// legacyAccountsKey marked accounts journaled under the earlier
	// account-only journal key, which are reloaded rather than read.
	accountsKey       = []byte("maccounts2")
	legacyAccountsKey = []byte("maccounts")
	// accountInactivityActivationKey is set once legacy account rows and
	// their retained journal states carry CIP-0163 activation provenance.
	accountInactivityActivationKey = []byte("maccountact")
	// epochStateKey is set once the store holds every epoch and pool stake
	// snapshot row up to its tip. legacyEpochStateKey marked rows without an
	// era field, which are reloaded rather than read. eraSwitchKey holds the
	// last mid-epoch era switch.
	epochStateKey       = []byte("mepoch2")
	legacyEpochStateKey = []byte("mepoch")
	eraSwitchKey        = []byte("mera")
	// pparamsKey is set once the store holds every protocol parameter row
	// up to its tip. pparamsSeqKey holds the next protocol parameter
	// sequence number.
	pparamsKey    = []byte("mpparams")
	pparamsSeqKey = []byte("mpseq")
	// syncMarkersKey is set once the store holds the protocol parameter sync
	// markers up to its tip. syntheticV2Key and syntheticV2ClearedKey hold
	// the synthetic PlutusV2 cost model marker and the epoch real data was
	// first confirmed at.
	syncMarkersKey        = []byte("mpmarkok")
	syntheticV2Key        = []byte("mpmarkv")
	syntheticV2ClearedKey = []byte("mpmarke")
	// inactivityKey is set once the store holds the delegator inactivity
	// activation, and ratifyPendingKey once it holds the pending
	// ratification record, up to its tip.
	inactivityKey    = []byte("minactivity")
	ratifyPendingKey = []byte("mratifypend")
	// networkStateKey is set once the store holds every network state and
	// donation row up to its tip.
	networkStateKey = []byte("mnet")
	summaryKey      = []byte("mesummary")
	committeeKey    = []byte("mcommittee")
	// governanceKey is set once the store holds every proposal and vote row
	// with its metadata store row IDs. legacyGovernanceKey marked rows
	// without them, which are reloaded rather than read.
	governanceKey       = []byte("mgov2")
	legacyGovernanceKey = []byte("mgov")
	// governanceSeqKey holds the next proposal and vote row IDs, which only
	// grow: a rollback removes rows but never lowers them.
	governanceSeqKey = []byte("mgvseq")
	// rewardRecordsKey is set once the store holds the reward records of the
	// journal up to its tip.
	rewardRecordsKey = []byte("mrwrecs")
	// addressIndexPrefix keys the output index, a derived row family under
	// the marker namespace (see address_index.go); addressIndexedKey is set
	// once every live output has its index rows, and addressIndexAfterKey
	// holds the last output a build wrote.
	addressIndexPrefix   = []byte("mai")
	addressIndexedKey    = []byte("mxaidone")
	addressIndexAfterKey = []byte("mxaiafter")
	drepsKey             = []byte("mdreps")
	poolsKey             = []byte("mpools")
	// poolHistoryKey is set once the store holds every pool certificate event
	// with its effective slot. legacyPoolHistoryKey marked events without it,
	// which are reloaded rather than read.
	poolHistoryKey       = []byte("mpoolhist2")
	legacyPoolHistoryKey = []byte("mpoolhist")
	opCertsKey           = []byte("mopcerts2")
	legacyOpCertsKey     = []byte("mopcerts")
	pparamUpdatesKey     = []byte("mppupd")
	// registrationHistoryKey is set once the store holds every stake
	// registration event with its effective slot. legacyRegistrationHistoryKey
	// marked events without it, which are reloaded rather than read.
	registrationHistoryKey       = []byte("mreghist2")
	legacyRegistrationHistoryKey = []byte("mreghist")
	genesisMIRKey                = []byte("mgenmir")
	rewardOutputsKey             = []byte("mrewardout")
	// importBaselinesKey is set once the store holds every import baseline
	// up to its tip, and witnessSlotsKey once it holds every witness slot.
	importBaselinesKey = []byte("mbaseline")
	// witnessSlotsKey is set once the witness rows carry the effective slot
	// of a closure's witness. legacyWitnessSlotsKey marked rows without it,
	// which are reloaded rather than read.
	witnessSlotsKey       = []byte("mwitness2")
	legacyWitnessSlotsKey = []byte("mwitness")
	// failedKey holds the lowest slot at which the ledger could not apply a
	// commit to the store, until startup has rewound and resumed it.
	failedKey = []byte("mfailed")
	// rollbackPendingKey holds the point a rollback in more than one
	// transaction is restoring, from before its first transaction that
	// leaves the set between two states it held until its last, which
	// clears it. A store that starts with it finishes the rollback.
	rollbackPendingKey = []byte("mrbpend")
	// journalFloorKey holds the lowest slot, as a big-endian uint64, whose
	// successors' changes the state journal still holds: a read as of slot
	// s is exact only when s+1 is at least the floor. Pruning and every
	// row load raise it before they drop journal entries.
	journalFloorKey = []byte("mjfloor")
	// reclaimKey lists the key ranges a reclaim of pruned journal rows is
	// dropping, from before it starts until it finishes. See reclaim.go.
	reclaimKey = []byte("mdropping")
	// pruneCursorPrefix starts the prune cursor of a pruned family: the
	// prefix, then the family's tag. A cursor holds the highest key journal
	// pruning has deleted from the family, after which its next scan
	// starts. See prunecursor.go.
	pruneCursorPrefix = []byte("mprune")
	// lateSlotPrefix starts a late slot marker: the prefix, the tag of the
	// state journal or the reward records, then a slot. It names a slot
	// that got a row of the family after a prune may have passed it. See
	// lateslot.go.
	lateSlotPrefix = []byte("mlate")
	// importKey marks a ledger-state import in progress. Its value is the
	// snapshot point followed by one byte, set once the snapshot's outputs
	// are all in the set. It is written before the import changes a row and
	// removed by EndImport, so a set that holds it is never a complete ledger
	// state.
	importKey = []byte("mimport")
	// loadFloorKey holds the tip slot plus one at the last load of a row
	// family a rollback undoes through the state journal, from rows with no
	// entries before it. A rollback below it, other than to the tip, would
	// leave the loaded rows the undone blocks wrote.
	loadFloorKey = []byte("mloadfloor")
	// rewardBlocksKey is set once the store holds the block counts and fees
	// of every epoch reward calculation can still read, up to its tip, with
	// the overlay-inclusive counts. legacyRewardBlocksKey marked rows without
	// them, which are reloaded rather than read.
	rewardBlocksKey       = []byte("mblkfee2")
	legacyRewardBlocksKey = []byte("mblkfee")
	// importedBlocksKey is set once the store holds the imported block counts
	// of every epoch a snapshot import carried them for.
	importedBlocksKey = []byte("mimpblocks")
	// delegationsKey is set once the store holds every pool delegation
	// certificate up to its tip.
	delegationsKey = []byte("mdelegations")
	// closureUtxoKey is set once the store holds every closure output effect
	// up to its tip.
	closureUtxoKey = []byte("mclosureutxo")
	// txIndexKey is set once the store holds the transaction index up to its
	// tip.
	txIndexKey = []byte("mtxindex")
	// txIndexBackfillKey holds the version-one tx_history_backfill cursor,
	// retained-history floor, completion flag and canonical lineage.
	txIndexBackfillKey = []byte("mtxbf1:tx_history_backfill")
	// txIndexBackfillOwnedPrefix keys historical transaction rows by slot,
	// block hash and transaction hash.
	txIndexBackfillOwnedPrefix = []byte("mtxbo1:")
	// rewardInputsKey is set once the store holds the reward inputs of every
	// epoch reward calculation can still read, up to its tip.
	rewardInputsKey = []byte("mrewardin")
	// rollbackSeqKey holds a big-endian counter every rollback increments in
	// the transaction that makes it, so a reader that recorded the counter
	// knows whether any rollback has run since.
	rollbackSeqKey = []byte("mrbseq")
	// rollbackAccountsPrefix keys, by rollback counter value, the credentials of
	// the accounts whose rows the rollback that set that value undid. Every
	// bump of the counter writes the entry in the same transaction, so a value
	// without one was not written by this code.
	rollbackAccountsPrefix = []byte("mrbacct:")
	// drepPowerKey is set once the DRepPowerTag, DRepContribTag,
	// DRepPendingTag, DRepExpiringTag and DRepExpiringPendingTag rows agree
	// with the account, stake sum and reward output rows. While it is absent
	// the writers leave those rows alone and a read is not served from them.
	// A store marked under the earlier name keeps contributions without an
	// expiration epoch, which are rebuilt rather than read.
	drepPowerKey       = []byte("mdrepexpiry")
	legacyDRepPowerKey = []byte("mdreppower")
	// poolStakeKey is set once the PoolStakeTag rows agree with the account
	// and stake sum rows. While it is absent the writers leave those rows
	// and the dirty rows alone and no stake capture reads them.
	// A store marked under legacyPoolStakeKey has no PoolExpiringTag or
	// AccountExpiryTag rows and builds the families again.
	poolStakeKey       = []byte("mpoolexpiry")
	legacyPoolStakeKey = []byte("mlivepool")
	// spanIndexKey is set once the OpenSpanTag rows name every open stake
	// span.
	spanIndexKey = []byte("mspanindex")
	// rewardDerivedKey is set once the store holds the derived reward outputs
	// and cursors of every epoch reward calculation can still read, up to
	// its tip.
	rewardDerivedKey = []byte("mroutputs")
)

// layoutKey is set once the store holds the current layout; see migrate.go.
var layoutKey = []byte("mlayout")

// retiredMarkers are the markers the layout migration deletes, and
// retiredPrefixes the key ranges it drops. Nothing reads or writes them.
var (
	retiredMarkers = [][]byte{
		[]byte("mrwseq"), []byte("mrwindexed"), []byte("mrwconsumer"),
		[]byte("mrwconsumed"), []byte("mrwthrough"), []byte("mexportfloor"),
		[]byte("mdrephist"), []byte("msnapslot"), []byte("mbasedelegs"),
	}
	retiredPrefixes = [][]byte{
		{retiredSnapshotSlotTag}, {retiredDRepHistoryTag}, []byte("mrwq"),
	}
)

// loadedMarker is the value of a family's load marker.
var loadedMarker = []byte{1}
