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

package ledgerstate

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/big"
	"net"
	"os"
	"slices"
	"sort"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/rewardlikelihood"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// SnapshotTip represents the chain tip recorded in the ledger state
// snapshot.
type SnapshotTip struct {
	Slot      uint64
	BlockHash []byte
}

// RawLedgerState holds partially-decoded ledger state data from a
// Cardano node snapshot file. Large sections are kept as
// cbor.RawMessage for deferred, streaming decoding.
type RawLedgerState struct {
	// EraIndex identifies the current era (0=Byron … 6=Conway).
	EraIndex int
	// Epoch is the epoch number at the time of the snapshot.
	Epoch uint64
	// Tip is the chain tip recorded in the snapshot.
	Tip *SnapshotTip
	// Treasury is the treasury balance in lovelace.
	Treasury uint64
	// Reserves is the reserves balance in lovelace.
	Reserves uint64
	// Fees is UTxOState.utxosFees, taken verbatim from the snapshot. Per
	// cardano-ledger's NEWEPOCH/SNAP rules this equals the SnapShots' own
	// ssFee (see ParsedSnapShots.Fee) plus the fees this epoch has collected
	// up to and including the snapshot's anchor block -- not a running total
	// for "the current epoch so far" in isolation. Fees minus ssFee is the
	// epoch's pre-anchor fee pot; see seedImportedRewardBasis.
	Fees uint64
	// Donation is UTxOState.utxosDonation: the treasury donations collected
	// in Epoch up to and including the anchor block, which the next epoch
	// boundary moves into the treasury. ImportLedgerState records it as the
	// epoch's network donations.
	Donation uint64
	// GenDelegs is the DState's current genesis delegates, keyed by the hex
	// genesis key hash, for a pre-Conway state. It is nil for Conway and
	// later; see RequireGenesisDelegates.
	GenDelegs map[string]GenesisDelegate
	// UTxOData is the deferred CBOR for the UTxO map.
	UTxOData cbor.RawMessage
	// CertStateData is the deferred CBOR for [VState, PState, DState].
	CertStateData cbor.RawMessage
	// GovStateData is the deferred CBOR for governance state.
	GovStateData cbor.RawMessage
	// PParamsData is the deferred CBOR for protocol parameters.
	PParamsData cbor.RawMessage
	// PrevPParamsData is the deferred CBOR for the protocol parameters that
	// were in force during the preceding epoch. Cardano ledger state keeps
	// this alongside the current parameters because delayed reward
	// calculation consumes it after the epoch has ended.
	PrevPParamsData cbor.RawMessage
	// SnapShotsData is the deferred CBOR for mark/set/go stake snapshots.
	SnapShotsData cbor.RawMessage
	// NonMyopicData is EpochState's per-pool likelihood history and reward pot.
	NonMyopicData cbor.RawMessage
	// PoolDistrData is the deferred CBOR for the active consensus pool
	// distribution in NewEpochState.pool-distr.
	PoolDistrData cbor.RawMessage
	// BlocksPrev and BlocksCur are NewEpochState.nesBprev and
	// NewEpochState.nesBcur: the blocks each pool minted during the epoch
	// before the snapshot's epoch, and during the snapshot's epoch up to and
	// including the anchor block. Keys are 28-byte pool cold-key hashes
	// encoded as strings; a pool absent from a map minted nothing.
	//
	// The ledger keeps both because pool performance for a reward round is
	// beta/sigma_a with beta the pool's share of the blocks minted in the
	// performance epoch, and a node that reconstructs its state from a
	// snapshot has no local history for those epochs to count. nesBprev is
	// the performance epoch of the first reward round the node crosses after
	// the import, and nesBcur is the pre-anchor half of the second one.
	BlocksPrev map[string]uint64
	BlocksCur  map[string]uint64
	// EraBounds holds the start boundaries of all eras extracted
	// from the telescope. Each entry gives the (Slot, Epoch) at
	// which that era began. Used to generate the full epoch
	// history needed for SlotToTime/TimeToSlot.
	EraBounds []EraBound
	// EraBoundSlot is the slot number at which the current era
	// started, extracted from the telescope Bound.
	EraBoundSlot uint64
	// EraBoundEpoch is the epoch number at which the current era
	// started, extracted from the telescope Bound.
	EraBoundEpoch uint64
	// EpochNonce is the epoch nonce from the consensus state,
	// used for VRF leader election. It is a 32-byte Blake2b hash,
	// or nil if the nonce is neutral.
	EpochNonce []byte
	// EvolvingNonce is the rolling nonce (eta_v) from the consensus
	// state, updated with each block's VRF output. Stored as the
	// tip block nonce so that subsequent block processing computes
	// correct rolling nonces after a mithril snapshot restore.
	EvolvingNonce []byte
	// CandidateNonce is the Praos candidate nonce as of the imported
	// tip. This is required to correctly continue nonce accumulation
	// from snapshot tip to epoch boundary.
	CandidateNonce []byte
	// LastEpochBlockNonce is the Praos last applied block hash from
	// consensus state (used in epoch nonce calculation).
	LastEpochBlockNonce []byte
	// OpCertCounters is the certified per-pool operational-certificate
	// counter state from the Praos HeaderState. Keys are 28-byte pool cold-key
	// hashes encoded as strings so they remain comparable.
	OpCertCounters map[string]uint64
	// EraBoundsWarning holds an error from era bounds extraction.
	// Import rejects the snapshot when this is set because a
	// contiguous epoch history cannot be reconstructed.
	EraBoundsWarning error
	// UTxOTablePath is the path to the UTxO table file (UTxO-HD
	// format). When set, UTxOs are streamed from this file instead
	// of from UTxOData.
	UTxOTablePath string
	// UTxOTableFile, when set, is an already-open handle on the UTxO table
	// that the import reads instead of resolving UTxOTablePath.
	//
	// A caller that vetted the snapshot tree needs this: resolving the
	// pathname here would read whatever occupies that name at import time,
	// which need not be the file the caller checked. UTxOTablePath stays set
	// alongside it for messages. The caller keeps ownership and must hold the
	// file open for the duration of the import.
	UTxOTableFile *os.File
	// UTxOTableDigest, when set, is the hex SHA-256 the table's contents must
	// have, checked against the mapped bytes immediately before they are
	// decoded.
	//
	// A caller holding a signature over the table needs this rather than
	// hashing UTxOTableFile itself: the table is mapped rather than read, so a
	// digest taken from the descriptor beforehand describes a read that then
	// happens again. Handing the digest down means the bytes that are checked
	// and the bytes that are decoded are one mapping.
	//
	// Empty means nothing signed this table — v1, and any tree nothing
	// vouched for — and it is decoded unchecked, as it was before.
	UTxOTableDigest string
	// UTxOHD indicates that the snapshot used the UTxO-HD ledger
	// state wrapper. These snapshots keep the real UTxO set in an
	// external table file and the inline UTxO field is only a
	// placeholder.
	UTxOHD bool
}

// EraBound represents the start boundary of an era in the
// HardFork telescope. Slot is the first slot of the era and
// Epoch is the epoch number at that slot.
type EraBound struct {
	Slot  uint64
	Epoch uint64
}

// ParsedUTxO represents a parsed unspent transaction output ready
// for conversion to Dingo's database model.
type ParsedUTxO struct {
	TxHash          []byte // 32 bytes
	OutputIndex     uint32
	Cbor            []byte // serialized TxOut used by ledger replay
	Address         []byte // raw address bytes
	RenderedAddress []byte // canonical address text used by metadata queries
	PaymentKey      []byte // 28 bytes, extracted from address
	StakingKey      []byte // 28 bytes, extracted from address
	CredentialTag   uint8  // stake credential tag: 0 key hash, 1 script hash
	PaymentScript   bool   // true when payment credential is a script hash
	// Pointer is the certificate position named by a pointer address. Pointer
	// outputs have no staking credential in their address; the stake query
	// resolves this position against certificate history at the evaluation
	// slot.
	Pointer   *models.UtxoPointer
	Amount    uint64 // lovelace
	Assets    []ParsedAsset
	DatumHash []byte // optional
	Datum     []byte // optional inline datum CBOR
	ScriptRef []byte // optional reference script CBOR
	// ReferenceScriptHash is the hash of the reference script, when the
	// output carries one.
	ReferenceScriptHash []byte
}

// ParsedAsset represents a native asset within a UTxO.
type ParsedAsset struct {
	PolicyId []byte // 28 bytes
	Name     []byte
	Amount   uint64
}

// Credential type constants matching CBOR encoding.
// Types 0 and 1 are standard key/script credentials with a 28-byte hash.
// Types 2 and 3 are pseudo-DRep targets used only in DRep delegation
// (not valid as staking credentials); they carry no hash.
const (
	CredentialTypeKey          uint64 = 0 // Key hash credential
	CredentialTypeScript       uint64 = 1 // Script hash credential
	CredentialTypeAbstain      uint64 = 2 // AlwaysAbstain pseudo-DRep
	CredentialTypeNoConfidence uint64 = 3 // AlwaysNoConfidence pseudo-DRep
)

// Credential pairs a credential type with its hash.
// For types 0 (key) and 1 (script), Hash is a 28-byte Blake2b-224.
// For types 2 (AlwaysAbstain) and 3 (AlwaysNoConfidence), Hash is nil.
type Credential struct {
	Hash []byte
	Type uint64
}

// ParsedCertState holds the parsed delegation, pool, and DRep state.
type ParsedCertState struct {
	Accounts               []ParsedAccount
	Pools                  []ParsedPool
	PendingPoolRetirements map[uint64][][]byte
	DReps                  []ParsedDRep
	DormantEpochs          uint64
	CommitteeHotKeys       []ParsedCommitteeHotKey
	CommitteeResignations  []Credential
	// CommitteeResignationAnchors holds the anchor each resignation that
	// carries one names, keyed by committeeCredentialKey.
	CommitteeResignationAnchors map[string]ParsedAnchor
}

// ParsedAnchor is a governance anchor: a URL and its 32-byte data hash.
type ParsedAnchor struct {
	URL  string
	Hash []byte
}

// committeeCredentialKey identifies a committee credential by its type and
// hash.
func committeeCredentialKey(cred Credential) string {
	return string(append([]byte{byte(cred.Type & 1)}, cred.Hash...))
}

type ParsedCommitteeHotKey struct {
	Cold Credential
	Hot  Credential
}

// importedCommitteeTransaction carries snapshot committee certificates through
// the normal metadata certificate writer. Keeping this at the database
// boundary preserves the same tagged credential and rollback semantics as
// certificates received from the chain.
type importedCommitteeTransaction struct {
	lcommon.TransactionBodyBase
	hash  lcommon.Blake2b256
	certs []lcommon.Certificate
}

func (t importedCommitteeTransaction) Type() int { return 0 }

func (t importedCommitteeTransaction) Cbor() []byte { return t.hash[:] }

func (t importedCommitteeTransaction) Id() lcommon.Blake2b256 { return t.hash }

func (t importedCommitteeTransaction) Hash() lcommon.Blake2b256 { return t.hash }

func (t importedCommitteeTransaction) ProtocolParameterUpdates() (uint64, map[lcommon.Blake2b224]lcommon.ProtocolParameterUpdate) {
	return 0, nil
}

func (t importedCommitteeTransaction) LeiosHash() lcommon.Blake2b256 { return t.hash }

func (t importedCommitteeTransaction) Metadata() lcommon.TransactionMetadatum { return nil }

func (t importedCommitteeTransaction) AuxiliaryData() lcommon.AuxiliaryData { return nil }

func (t importedCommitteeTransaction) IsValid() bool { return true }

func (t importedCommitteeTransaction) Certificates() []lcommon.Certificate { return t.certs }

func (t importedCommitteeTransaction) Consumed() []lcommon.TransactionInput { return nil }

func (t importedCommitteeTransaction) Produced() []lcommon.Utxo { return nil }

func (t importedCommitteeTransaction) Witnesses() lcommon.TransactionWitnessSet { return nil }

// ParsedAccount represents a stake account with its delegation.
type ParsedAccount struct {
	StakingKey  Credential // staking credential (type + hash)
	PoolKeyHash []byte     // 28-byte pool key hash (delegation target)
	DRepCred    Credential // DRep credential (vote delegation)
	Reward      uint64     // reward balance in lovelace
	Deposit     *uint64    // deposit in lovelace; nil when absent from the source
	Active      bool
}

// ParsedPool represents a stake pool registration.
type ParsedPool struct {
	PoolKeyHash                []byte // 28 bytes
	VrfKeyHash                 []byte // 32 bytes
	Pledge                     uint64
	Cost                       uint64
	MarginNum                  uint64
	MarginDen                  uint64
	RewardAccount              []byte
	RewardAccountCredentialTag uint8
	Owners                     [][]byte // list of 28-byte key hashes
	Relays                     []ParsedRelay
	MetadataUrl                string
	MetadataHash               []byte // 32 bytes
	// MetadataPresent reports whether the pool params carry metadata, which
	// the ledger allows with an empty URL and an empty hash. It is nil when
	// the source shape has no metadata field, as the compact PoolDistr and
	// UTxO-HD snapshot shapes do not, so the presence is not known.
	MetadataPresent *bool
	Deposit         uint64
	// DepositUnknown is set by the PState parser when the snapshot names the
	// pool but carries no deposit for it, in which case Deposit is not the
	// amount the pool paid.
	DepositUnknown bool
	// depositSeen records that Deposit was read from the snapshot.
	depositSeen bool
	// RetiringEpoch is the epoch this pool is scheduled to retire at, from
	// the PState `retiring` map, or nil when no retirement is pending. The
	// pool is still live: it keeps its deposit, earns rewards and leads
	// slots until the boundary, so this only schedules the retirement.
	RetiringEpoch *uint64
	// FutureParams is a re-registration staged in the PState
	// futurePoolParams map: it takes effect at the next epoch boundary, so
	// the fields above are still the parameters in force. Nil when none is
	// pending. Its Deposit is the pool's current one.
	FutureParams *ParsedPool
	// LeiosKeyPublic and LeiosKeyPossessionProof are the pool's registered
	// Dijkstra/Leios BLS voting key and its proof of possession, or nil when
	// the snapshot's pool params carry no leiosKey field. Proof-of-possession
	// verification does not happen here (ledgerstate must not depend on
	// ledger/leios's BLS primitives); it happens where these keys are read
	// back out for committee construction.
	LeiosKeyPublic            []byte // 96 bytes
	LeiosKeyPossessionProof   []byte // 48 bytes
	LeiosKeyRegistrationEpoch *uint64
	// NumDelegators is the ledger's count of the accounts delegated to the
	// pool in a stake snapshot (spssNumDelegators), zero-stake ones
	// included, or nil when the record does not carry it: a plain pool
	// registration, as a cert state and the three-element
	// [Stake, Delegations, PoolParams] snapshot layout hold, or a pool
	// distribution entry.
	NumDelegators *uint64
}

// ParsedRelay represents a pool relay from the stake pool
// registration certificate.
type ParsedRelay struct {
	Type uint8 // 0=SingleHostAddr, 1=SingleHostName, 2=MultiHostName
	// Port is nil when the relay carries no port. The ledger allows 0.
	Port     *uint16
	IPv4     []byte // 4 bytes, nil if not specified
	IPv6     []byte // 16 bytes, nil if not specified
	Hostname string // for SingleHostName and MultiHostName
}

// ParsedDRep represents a DRep registration.
type ParsedDRep struct {
	Credential  Credential // credential (type + hash)
	AnchorURL   string
	AnchorHash  []byte
	Deposit     uint64
	ExpiryEpoch uint64 // epoch when this DRep expires (0 = unknown)
	Active      bool
	Delegators  []Credential
}

// ParsedSnapShots holds the three stake distribution snapshots
// (mark, set, go) from the ledger state.
type ParsedSnapShots struct {
	Mark ParsedSnapShot
	Set  ParsedSnapShot
	Go   ParsedSnapShot
	Fee  uint64
}

// ParsedSnapShot represents a single stake distribution snapshot.
type ParsedSnapShot struct {
	// Stake maps credential-hex to staked lovelace.
	Stake map[string]uint64
	// StakeTags maps the same credential-hex to the credential type
	// (0 = key hash, 1 = script hash). The Stake key is the hash alone, and
	// a script credential can share a hash with a key credential, so the
	// type has to be carried separately or per-credential reward and
	// leadership stake attach to the wrong one.
	//
	// Both parsed shapes populate it, the compact UTxO-HD map included --
	// that shape does encode the type, and dropping it there was the defect
	// this field exists to prevent. An entry can still be missing, though,
	// so a credential absent from this map is treated as a key hash; that
	// default is a fallback, not a statement about any particular shape.
	StakeTags map[string]uint8
	// Delegations maps credential-hex to pool key hash.
	Delegations map[string][]byte
	// PoolParams maps pool-hex to pool parameters.
	PoolParams map[string]*ParsedPool
}

// ParsedActivePoolStake represents one pool in NewEpochState.pool-distr.
// StakeNumerator/StakeDenominator are the exact sigma fraction used by
// Praos leader eligibility.
type ParsedActivePoolStake struct {
	PoolKeyHash               []byte
	StakeNumerator            uint64
	StakeDenominator          uint64
	VrfKeyHash                []byte
	LeiosKeyPublic            []byte
	LeiosKeyPossessionProof   []byte
	LeiosKeyRegistrationEpoch *uint64
}

// ImportProgress reports progress during ledger state import.
type ImportProgress struct {
	Stage       string
	Current     int
	Total       int
	Percent     float64
	Description string
}

// EpochLengthFunc resolves the slot length (ms) and epoch length
// (in slots) for a given era ID using the Cardano node config.
// Returns (0, 0, err) if the era is unknown or the config does
// not contain the needed genesis parameters.
type EpochLengthFunc func(eraId uint) (
	slotLength, epochLength uint, err error,
)

// ImportConfig holds configuration for the ledger state import.
type ImportConfig struct {
	Database   *database.Database
	State      *RawLedgerState
	Logger     *slog.Logger
	OnProgress func(ImportProgress)
	// EpochLength resolves era parameters from the node config.
	EpochLength EpochLengthFunc
	// ImportKey identifies this import for resume tracking.
	// Format: "{digest}:{slot}". If empty, resume is disabled.
	ImportKey string
	// Reconcile enables Mithril v2 catch-up reconciliation: after the import
	// completes, every live database row absent from this (newer) snapshot's
	// live set is marked inactive (UTxOs tombstoned, accounts/DReps
	// deactivated, pools retired). It is false for a fresh bootstrap, where
	// there is nothing stale to reconcile. Reconcile requires resume to be
	// disabled (empty ImportKey) so the import pass always runs in full and the
	// snapshot key set is complete.
	Reconcile bool
	// reconcileKeys accumulates the snapshot's live keys during the import pass
	// when Reconcile is set. It is populated by the import phases and consumed
	// by reconcileStaleLedgerState. Not caller-settable.
	reconcileKeys *reconcileKeys
	// UtxoSet is the live UTxO set, the only copy of it, and is required. It
	// receives the snapshot's UTxO set: the import writes no utxo rows or
	// output CBOR to the metadata and blob stores, and reads UTxO stake from
	// the set. A Reconcile import keeps the set's older ledger-state families
	// when the set is also a CatchUpLoader.
	UtxoSet UtxoSetLoader
	// LedgerDB is the LedgerDB the import writes the snapshot's ledger state
	// through, over UtxoSet. It is required.
	LedgerDB ImportLedgerDB
}

// ImportLedgerDB is the LedgerDB an import writes a snapshot through: the
// ledger's own reads and writes, plus the rows only a snapshot carries, which
// no certificate wrote.
type ImportLedgerDB interface {
	ledgerdb.LedgerDB
	ledgerdb.RewardLikelihoodStore
	// ImportAccount writes an account as the snapshot holds it, with the
	// baseline its later history is measured from.
	ImportAccount(account *models.Account, txn ledgerdb.Txn) error
	// ImportPool writes a pool's registration as the snapshot holds it.
	// future marks a re-registration that takes effect at the next epoch
	// boundary; it is written after the parameters in force.
	ImportPool(
		registration *models.PoolRegistration,
		future bool,
		txn ledgerdb.Txn,
	) error
	// ImportPoolsInForce adds to the pool history that registrations, the
	// parameters the snapshot in epoch holds in force, were in force when
	// epoch began at epochStart, for each pool whose kept history says
	// otherwise. It follows ImportPool.
	ImportPoolsInForce(
		registrations []*models.PoolRegistration,
		epoch, epochStart uint64,
		txn ledgerdb.Txn,
	) error
	// RetirePools schedules pools to retire at epoch, as of slot.
	RetirePools(pools [][]byte, epoch, slot uint64, txn ledgerdb.Txn) error
	// ImportDrep writes a DRep as the snapshot holds it, with its deposit
	// and the accounts that delegate to it.
	ImportDrep(drep *models.Drep, deposit uint64, txn ledgerdb.Txn) error
	// SetImportedDormantDRepEpochs sets the count of consecutive dormant
	// epochs, as of slot.
	SetImportedDormantDRepEpochs(epochs, slot uint64, txn ledgerdb.Txn) error
	// ReplaceImportedBlockCounts replaces an epoch's per-pool block counts
	// with the snapshot's, keyed by pool key hash, and records their total.
	// The total is written for an epoch no pool minted in too: it tells a
	// certified zero-block epoch from one the snapshot said nothing about.
	ReplaceImportedBlockCounts(
		epoch uint64,
		pools map[string]uint64,
		total, capturedSlot uint64,
		txn ledgerdb.Txn,
	) error
	// DeleteNetworkDonationsForEpoch removes the donations recorded for
	// epoch, which the snapshot's total for that epoch replaces.
	DeleteNetworkDonationsForEpoch(epoch uint64, txn ledgerdb.Txn) error
	// DeactivateAccounts marks accounts inactive as of slot, with no
	// delegation.
	DeactivateAccounts(
		refs []models.StakeCredentialRef,
		slot uint64,
		txn ledgerdb.Txn,
	) error
	// ImportCertificates applies the certificates of tx, which the snapshot
	// implies rather than a block carries, as of point.
	ImportCertificates(
		tx lcommon.Transaction,
		point ocommon.Point,
		txn ledgerdb.Txn,
	) error
	// ImportRewardBlocks writes the block counts and fees of the newest
	// epochs as reward calculation reads them, the snapshot's counts standing
	// in for the blocks at or below anchorSlot, its tip.
	ImportRewardBlocks(ctx context.Context, anchorSlot uint64) error
	// Err returns the first write the LedgerDB set refused after its
	// transaction committed, or nil.
	Err() error
	// DeactivateDreps marks DReps inactive as of slot.
	DeactivateDreps(
		refs []models.StakeCredentialRef,
		slot uint64,
		txn ledgerdb.Txn,
	) error
}

// UtxoSetLoader is a live UTxO set an import loads, which serves the metadata
// store's UTxO reads during the import.
type UtxoSetLoader interface {
	types.LiveUtxoSource
	// LoadUtxoSet starts an import of the ledger state at point: it marks
	// the set as holding a partial import and replaces its outputs with the
	// ones feed puts. A set a stopped import of the same point left with its
	// outputs complete keeps them, and feed is not called.
	LoadUtxoSet(
		point ocommon.Point,
		feed func(put func(txID []byte, index uint32, cbor []byte) error) error,
	) error
	// FinishImport removes the mark LoadUtxoSet left, once the import has
	// written the whole ledger state.
	FinishImport() error
}

// CatchUpLoader is a live UTxO set that keeps the ledger-state families it
// holds when a catch-up replaces its outputs, so a catch-up keeps the history
// older than the snapshot.
type CatchUpLoader interface {
	UtxoSetLoader
	// LoadUtxoSetCatchUp starts a catch-up import as LoadUtxoSet does,
	// keeping the families.
	LoadUtxoSetCatchUp(
		point ocommon.Point,
		feed func(put func(txID []byte, index uint32, cbor []byte) error) error,
	) error
	// CatchUpReaches reports whether LoadUtxoSetCatchUp can load a snapshot
	// at point, without changing the set.
	CatchUpReaches(point ocommon.Point) (bool, error)
}

func requiredImportEraParams(
	cfg ImportConfig,
	eraIndex int,
) (uint, uint, error) {
	if cfg.EpochLength == nil {
		return 0, 0, errors.New("era parameter resolver is nil")
	}
	// #nosec G115 -- callers validate eraIndex against the era-bound slice.
	slotLength, epochLength, err := cfg.EpochLength(uint(eraIndex))
	if err != nil {
		return 0, 0, fmt.Errorf(
			"resolving %s era parameters: %w",
			EraName(eraIndex), err,
		)
	}
	if slotLength == 0 || epochLength == 0 {
		return 0, 0, fmt.Errorf(
			"invalid %s era parameters: slot length %d, epoch length %d",
			EraName(eraIndex), slotLength, epochLength,
		)
	}
	return slotLength, epochLength, nil
}

func validateImportEraHistory(cfg ImportConfig) error {
	state := cfg.State
	if state.Tip == nil {
		return errors.New("snapshot tip is nil")
	}
	if state.EraBoundsWarning != nil {
		return fmt.Errorf(
			"extracting era bounds: %w",
			state.EraBoundsWarning,
		)
	}
	if state.EraIndex < 0 {
		return fmt.Errorf("invalid current era index %d", state.EraIndex)
	}
	bounds := state.EraBounds
	expectedBounds := state.EraIndex + 1
	if len(bounds) != expectedBounds {
		return fmt.Errorf(
			"era bounds are required from genesis through %s: got %d, want %d",
			EraName(state.EraIndex), len(bounds), expectedBounds,
		)
	}
	if bounds[0] != (EraBound{}) {
		return fmt.Errorf(
			"era history must start at slot 0 epoch 0: got slot %d epoch %d",
			bounds[0].Slot, bounds[0].Epoch,
		)
	}
	var currentEpochLength uint
	for eraIndex, start := range bounds {
		if eraIndex+1 == len(bounds) {
			_, epochLength, err := requiredImportEraParams(cfg, eraIndex)
			if err != nil {
				return err
			}
			currentEpochLength = epochLength
			continue
		}

		end := bounds[eraIndex+1]
		_, epochLength, err := requiredImportEraParams(cfg, eraIndex)
		if err != nil {
			return err
		}
		if end.Epoch < start.Epoch {
			return fmt.Errorf(
				"era history epoch decreases from %d to %d between %s and %s",
				start.Epoch, end.Epoch,
				EraName(eraIndex), EraName(eraIndex+1),
			)
		}
		epochSpan := end.Epoch - start.Epoch
		if epochSpan == 0 {
			if end.Slot != start.Slot {
				return fmt.Errorf(
					"era history is not contiguous between %s and %s: got slot %d, want %d",
					EraName(eraIndex), EraName(eraIndex+1),
					end.Slot, start.Slot,
				)
			}
			continue
		}
		length := uint64(epochLength)
		if epochSpan > (^uint64(0)-start.Slot)/length {
			return fmt.Errorf(
				"era history slot overflows between %s and %s",
				EraName(eraIndex), EraName(eraIndex+1),
			)
		}
		expectedSlot := start.Slot + epochSpan*length
		if end.Slot != expectedSlot {
			return fmt.Errorf(
				"era history is not contiguous between %s and %s: got slot %d, want %d",
				EraName(eraIndex), EraName(eraIndex+1),
				end.Slot, expectedSlot,
			)
		}
	}
	lastBound := bounds[len(bounds)-1]
	if state.Epoch < lastBound.Epoch {
		return fmt.Errorf(
			"snapshot epoch %d precedes current-era bound epoch %d",
			state.Epoch, lastBound.Epoch,
		)
	}
	epochSpan := state.Epoch - lastBound.Epoch
	length := uint64(currentEpochLength)
	if epochSpan > (^uint64(0)-lastBound.Slot)/length {
		return errors.New("current epoch start slot overflows")
	}
	epochStart := lastBound.Slot + epochSpan*length
	if epochStart > ^uint64(0)-length {
		return errors.New("current epoch end slot overflows")
	}
	epochEnd := epochStart + length
	if state.Tip.Slot < epochStart || state.Tip.Slot >= epochEnd {
		return fmt.Errorf(
			"snapshot tip slot %d is outside current epoch %d range [%d, %d)",
			state.Tip.Slot, state.Epoch, epochStart, epochEnd,
		)
	}
	return nil
}

// ImportLedgerState writes the parsed ledger state into the LedgerDB set
// through cfg.LedgerDB.
//
// The set is marked as holding a partial import from the moment the import
// first changes it until the last write, so a node never opens a set an
// import stopped part way through. Running the same import again resumes it:
// a set whose outputs are complete for the snapshot keeps them, and every
// other family is written again from the start.
func ImportLedgerState(
	ctx context.Context,
	cfg ImportConfig,
) error {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Database == nil {
		return errors.New("database is nil")
	}
	if cfg.State == nil {
		return errors.New("ledger state is nil")
	}
	if err := requireWholeLedgerState(cfg.State); err != nil {
		return err
	}
	if cfg.UtxoSet == nil {
		return errors.New("ledger-state import requires the LedgerDB UTxO set")
	}
	if cfg.LedgerDB == nil {
		return errors.New("ledger-state import requires the LedgerDB")
	}
	if cfg.State.Tip == nil {
		return errors.New("snapshot tip is nil")
	}
	if err := validateImportEraHistory(cfg); err != nil {
		return fmt.Errorf("validating imported era history: %w", err)
	}
	slot := cfg.State.Tip.Slot
	if cfg.Reconcile {
		if _, ok := cfg.UtxoSet.(CatchUpLoader); !ok {
			return errors.New(
				"a catch-up import needs a LedgerDB set that keeps its families",
			)
		}
		if err := validateReconcileImportConfig(cfg); err != nil {
			return err
		}
		// Accumulate the snapshot's live keys as the import phases run, so the
		// post-import reconcile can mark every absent live row inactive.
		cfg.reconcileKeys = newReconcileKeys()
	}

	progress := func(p ImportProgress) {
		if cfg.OnProgress != nil {
			cfg.OnProgress(p)
		}
	}

	cfg.Logger.Info(
		"starting ledger state import",
		"component", "ledgerstate",
		"epoch", cfg.State.Epoch,
		"era", EraName(cfg.State.EraIndex),
		"slot", slot,
	)

	// Every phase persists as it goes, so a malformed input found by a later
	// phase would leave the earlier phases' state behind.
	if err := validateImportState(cfg); err != nil {
		return fmt.Errorf("validating ledger state: %w", err)
	}

	if cfg.State.UTxOHD && cfg.State.UTxOTablePath == "" {
		return errors.New(
			"UTxO-HD ledger state requires external UTxO table file",
		)
	}
	if err := cfg.Database.SetLiveUtxoSource(cfg.UtxoSet); err != nil {
		return fmt.Errorf("read UTxOs from the live UTxO set: %w", err)
	}
	defer func() { _ = cfg.Database.SetLiveUtxoSource(nil) }()

	if err := importUTxOs(ctx, cfg, progress); err != nil {
		return fmt.Errorf("importing UTxOs: %w", err)
	}
	if err := setCheckpoint(ctx, cfg, models.ImportPhaseUTxO); err != nil {
		return err
	}
	if err := cfg.checkPhaseWrites(models.ImportPhaseUTxO); err != nil {
		return err
	}
	if err := cfg.LedgerDB.Run(nil, func(txn ledgerdb.Txn) error {
		return seedImportedEpochDonations(cfg, slot, txn)
	}); err != nil {
		return err
	}

	// Import cert state (accounts, pools, DReps)
	poolsImported, err := importCertState(ctx, cfg, slot, progress)
	if err != nil {
		return fmt.Errorf("importing cert state: %w", err)
	}
	if err := foldImportedRewardCredits(ctx, cfg, slot); err != nil {
		return err
	}
	if err := setCheckpoint(
		ctx, cfg, models.ImportPhaseCertState,
	); err != nil {
		return err
	}
	if err := cfg.checkPhaseWrites(models.ImportPhaseCertState); err != nil {
		return err
	}

	// Import stake snapshots
	if cfg.State.SnapShotsData != nil {
		if err := importSnapShots(
			ctx, cfg, slot, progress, poolsImported == 0,
		); err != nil {
			return fmt.Errorf("importing stake snapshots: %w", err)
		}
	}
	if err := setCheckpoint(
		ctx, cfg, models.ImportPhaseSnapshots,
	); err != nil {
		return err
	}
	if err := cfg.checkPhaseWrites(models.ImportPhaseSnapshots); err != nil {
		return err
	}

	// Import protocol parameters
	if err := importPParams(ctx, cfg); err != nil {
		return fmt.Errorf("importing protocol parameters: %w", err)
	}
	if err := setCheckpoint(ctx, cfg, models.ImportPhasePParams); err != nil {
		return err
	}
	if err := cfg.checkPhaseWrites(models.ImportPhasePParams); err != nil {
		return err
	}

	// Import governance state (constitution, committee, proposals)
	if cfg.State.GovStateData != nil && cfg.State.EraIndex >= EraConway {
		if err := importGovState(ctx, cfg, progress); err != nil {
			return fmt.Errorf("importing governance state: %w", err)
		}
	}
	if err := setCheckpoint(ctx, cfg, models.ImportPhaseGovState); err != nil {
		return err
	}
	if err := cfg.checkPhaseWrites(models.ImportPhaseGovState); err != nil {
		return err
	}

	// A catch-up snapshot is the complete ledger state at its tip, so any
	// live row absent from it was spent, deregistered or retired by then.
	// Those rows are marked inactive, never deleted, before the import ends.
	if cfg.Reconcile {
		if err := reconcileStaleLedgerState(
			ctx,
			cfg.LedgerDB,
			cfg.reconcileKeys,
			slot,
			importedSnapshotCaptureSlot(cfg, cfg.State.Epoch, slot),
			cfg.State.Epoch,
			cfg.Logger,
		); err != nil {
			return fmt.Errorf("reconciling stale ledger state: %w", err)
		}
	}

	if err := importTip(ctx, cfg); err != nil {
		return fmt.Errorf("setting tip: %w", err)
	}
	if err := setCheckpoint(ctx, cfg, models.ImportPhaseTip); err != nil {
		return err
	}
	if err := cfg.checkPhaseWrites(models.ImportPhaseTip); err != nil {
		return err
	}
	// The last write: until it, the set refuses to be opened.
	if err := cfg.UtxoSet.FinishImport(); err != nil {
		return err
	}

	cfg.Logger.Info(
		"ledger state import complete",
		"component", "ledgerstate",
		"epoch", cfg.State.Epoch,
		"slot", slot,
	)
	return nil
}

// requireWholeLedgerState refuses a ledger state without a UTxO map or
// certificate state. A snapshot carries both, empty or not. Loading the map
// is what replaces the LedgerDB set with the snapshot, so an import without
// one would finish over the set's earlier state and discard what it
// imported; the certificate state is where the set takes its accounts,
// pools, DReps and dormant epoch count from.
func requireWholeLedgerState(state *RawLedgerState) error {
	if state.UTxOTablePath == "" && state.UTxOData == nil {
		return errors.New("ledger state has no UTxO map")
	}
	if state.CertStateData == nil {
		return errors.New("ledger state has no certificate state")
	}
	return nil
}

// validateStateContents parses and checks the inputs of state that need
// neither the node configuration nor the database: the tip hash, nonces,
// operational certificate counters, blocks made, certificate state, stake
// snapshots and active pool distribution. The import runs it before its first
// write, and parseSnapshotData runs it for a pre-Conway state, where a refusal
// must be known before a bootstrap chooses import over a ledger replay.
func validateStateContents(state *RawLedgerState) error {
	if n := len(state.Tip.BlockHash); n != lcommon.Blake2b256Size {
		return fmt.Errorf(
			"tip hash has %d bytes, expected %d", n, lcommon.Blake2b256Size,
		)
	}
	for _, nonce := range []struct {
		name  string
		value []byte
	}{
		{"epoch", state.EpochNonce},
		{"evolving", state.EvolvingNonce},
		{"candidate", state.CandidateNonce},
		{"last epoch block", state.LastEpochBlockNonce},
	} {
		if err := validateNonce(nonce.name, nonce.value); err != nil {
			return err
		}
	}
	if err := validateOpCertCounters(state.OpCertCounters); err != nil {
		return err
	}
	for _, blocks := range []map[string]uint64{
		state.BlocksPrev, state.BlocksCur,
	} {
		if err := validateBlocksMadeKeys(blocks); err != nil {
			return err
		}
	}
	// Any parse warning is a rejection: a partial parse drops or zeroes
	// entries, and the import would persist the remainder as the ledger state.
	if state.CertStateData != nil {
		_, err := ParseCertState(state.CertStateData)
		if err != nil {
			return fmt.Errorf("parsing cert state: %w", err)
		}
	}
	if state.SnapShotsData != nil {
		snapshots, err := ParseSnapShots(state.SnapShotsData)
		if err != nil {
			return fmt.Errorf("parsing stake snapshots: %w", err)
		}
		// seedImportedRewardBasis refuses the same inconsistency, but only
		// in the snapshots phase, after the UTxO phase has persisted.
		if state.Fees < snapshots.Fee {
			return fmt.Errorf(
				"imported UTxO state fees %d are less than the snapshot "+
					"fee pot %d for epoch %d",
				state.Fees,
				snapshots.Fee,
				state.Epoch,
			)
		}
		if state.PoolDistrData != nil {
			if _, err := ParseActivePoolDistribution(
				state.PoolDistrData,
			); err != nil {
				return fmt.Errorf("parsing active pool distribution: %w", err)
			}
		}
	}
	return nil
}

// validateImportState parses and checks the consensus inputs the import
// phases consume, so that a malformed one fails the import before any phase
// persists state. It holds nothing it parses: the phases parse again, which
// trades CPU for not keeping the cert state, stake snapshots and governance
// state in memory throughout the UTxO import.
func validateImportState(cfg ImportConfig) error {
	state := cfg.State
	if err := validateStateContents(state); err != nil {
		return err
	}
	if state.GovStateData != nil && state.EraIndex >= EraConway {
		if _, _, err := parseImportedGovState(cfg); err != nil {
			return err
		}
	}
	if len(state.PParamsData) > 0 {
		pparamsErr := validatePParamsData(state.EraIndex, state.PParamsData)
		if pparamsErr != nil {
			// A valid stored row stands in for an incompatible payload,
			// which importPParams relies on during catch-up.
			stored, err := storedValidPParams(
				heldLedgerState(cfg), nil, state.Epoch, state.EraIndex,
			)
			if err != nil {
				return fmt.Errorf(
					"checking stored protocol parameters for epoch %d: %w",
					state.Epoch, err,
				)
			}
			if stored == nil {
				return fmt.Errorf(
					"validating protocol parameters for epoch %d: %w",
					state.Epoch, pparamsErr,
				)
			}
		}
	}
	if state.Epoch > 0 && len(state.PrevPParamsData) > 0 {
		previousEpoch := state.Epoch - 1
		previousEra, known := importedEraForEpoch(state, previousEpoch)
		if !known {
			if state.SnapShotsData != nil {
				return fmt.Errorf(
					"validating previous protocol parameters for epoch %d: era cannot be determined",
					previousEpoch,
				)
			}
		} else {
			previous, err := previousPParamsForEra(
				state.EraIndex,
				state.PrevPParamsData,
				previousEra,
			)
			if err == nil {
				err = validatePParamsData(previousEra, previous)
			}
			if err != nil {
				stored, storedErr := storedValidPParams(
					heldLedgerState(cfg), nil, previousEpoch, previousEra,
				)
				if storedErr != nil {
					return fmt.Errorf(
						"checking stored previous protocol parameters for epoch %d: %w",
						previousEpoch,
						storedErr,
					)
				}
				if stored == nil {
					return fmt.Errorf(
						"validating previous protocol parameters for epoch %d: %w",
						previousEpoch,
						err,
					)
				}
			}
		}
	}
	if state.SnapShotsData != nil {
		if err := validateImportedRewardBases(cfg); err != nil {
			return err
		}
	}
	return nil
}

// heldLedgerState is the LedgerDB whose rows a check made before the import
// writes may rely on: a catch-up into a set that holds a ledger state keeps
// its families, and any other import replaces them, so it has none.
func heldLedgerState(cfg ImportConfig) ImportLedgerDB {
	if !cfg.Reconcile {
		return nil
	}
	if h, ok := cfg.UtxoSet.(interface {
		HoldsLedgerState() (bool, error)
	}); ok {
		if held, err := h.HoldsLedgerState(); err != nil || !held {
			return nil
		}
	}
	return cfg.LedgerDB
}

// validateImportedRewardBases runs, before any phase persists, the
// protocol-parameter check seedImportedRewardInputs makes for each Mark/Set/Go
// epoch it would seed. That check depends only on the imported state and the
// rows already stored, unlike the basis reconciliation, which needs the pool
// registrations the cert-state phase writes.
func validateImportedRewardBases(cfg ImportConfig) error {
	cfg.LedgerDB = heldLedgerState(cfg)
	store := cfg.LedgerDB
	epoch := cfg.State.Epoch
	for back := uint64(0); back <= 2 && back <= epoch; back++ {
		rewardEpoch := epoch - back
		// Only a catch-up keeps a basis the set already holds; any other
		// import replaces the whole set, so it has no basis to keep.
		if store != nil {
			existing, err := store.GetRewardSnapshot(rewardEpoch, "mark", nil)
			if err != nil {
				return fmt.Errorf(
					"checking existing reward snapshot for epoch %d: %w",
					rewardEpoch, err,
				)
			}
			complete, err := importedAuthoritativeRewardBasisComplete(
				store,
				nil,
				existing,
			)
			if err != nil {
				return err
			}
			if complete {
				continue
			}
		}
		if err := validateImportedRewardPParams(
			cfg, nil, rewardEpoch,
		); err != nil {
			return fmt.Errorf(
				"imported reward basis for epoch %d: %w", rewardEpoch, err,
			)
		}
	}
	return nil
}

func validateReconcileImportConfig(cfg ImportConfig) error {
	if cfg.ImportKey != "" {
		return errors.New("reconcile import requires ImportKey to be empty")
	}
	if cfg.State.UTxOHD && cfg.State.UTxOTablePath == "" {
		return errors.New(
			"reconcile import requires the external UTxO-HD table file",
		)
	}
	if cfg.State.UTxOTablePath == "" && len(cfg.State.UTxOData) == 0 {
		return errors.New("reconcile import requires complete UTxO data")
	}
	if len(cfg.State.CertStateData) == 0 {
		return errors.New("reconcile import requires cert-state data")
	}
	if cfg.State.EraIndex >= EraConway && len(cfg.State.GovStateData) == 0 {
		return errors.New(
			"reconcile import requires Conway governance state data",
		)
	}
	return nil
}

// checkPhaseWrites reports a write failure retained by the import LedgerDB.
func (cfg ImportConfig) checkPhaseWrites(phase string) error {
	if err := cfg.LedgerDB.Err(); err != nil {
		return fmt.Errorf("writing the %s phase into the LedgerDB set: %w", phase, err)
	}
	return nil
}

// setCheckpoint records the phase the import has written when ImportKey is
// set. It reports progress only: a resumed import runs every phase again.
func setCheckpoint(_ context.Context, cfg ImportConfig, phase string) error {
	if cfg.ImportKey == "" {
		return nil
	}
	if err := cfg.Database.SetImportCheckpoint(
		cfg.ImportKey, phase,
	); err != nil {
		return fmt.Errorf("saving checkpoint for phase %q: %w", phase, err)
	}
	cfg.Logger.Info(
		"checkpoint saved",
		"component", "ledgerstate",
		"phase", phase,
		"import_key", cfg.ImportKey,
	)
	return nil
}

// seedImportedEpochDonations records the snapshot's utxosDonation as the
// anchor epoch's network donations. The boundary out of that epoch credits
// the treasury, and seeds RATIFY, from SumNetworkDonationsForEpoch, which
// otherwise sees only donations this node applied after the anchor.
//
// The snapshot total covers every block of the epoch up to the anchor, so it
// replaces rather than adds to any rows local replay wrote for that epoch
// before a catch-up import.
func seedImportedEpochDonations(
	cfg ImportConfig,
	slot uint64,
	txn ledgerdb.Txn,
) error {
	meta := cfg.LedgerDB
	if err := meta.DeleteNetworkDonationsForEpoch(
		cfg.State.Epoch,
		txn,
	); err != nil {
		return fmt.Errorf("replacing imported epoch donations: %w", err)
	}
	if cfg.State.Donation == 0 {
		return nil
	}
	if err := meta.AddNetworkDonation(
		slot,
		cfg.State.Epoch,
		cfg.State.Donation,
		txn,
	); err != nil {
		return fmt.Errorf("seeding imported epoch donations: %w", err)
	}
	return nil
}

// importUTxOs loads the snapshot's UTxO map into the live UTxO set. Supports
// both inline UTxO data and file-based UTxO-HD tvar format.
func importUTxOs(
	ctx context.Context,
	cfg ImportConfig,
	progress func(ImportProgress),
) error {
	source := "inline"
	if cfg.State.UTxOTablePath != "" {
		source = cfg.State.UTxOTablePath
	}
	cfg.Logger.Info(
		"importing UTxOs from ledger state",
		"component", "ledgerstate",
		"source", source,
	)

	return loadUtxoSet(ctx, cfg, progress)
}

// parseImportUTxOs streams the snapshot's UTxOs to batchCallback in batches.
func parseImportUTxOs(
	cfg ImportConfig,
	batchCallback func([]ParsedUTxO) error,
	progress func(ImportProgress),
) error {
	lastProgressLog := time.Time{}
	lastLoggedPercent := -5.0
	reportProgress := func(p UTxOParseProgress) {
		now := time.Now()
		if !lastProgressLog.IsZero() &&
			now.Sub(lastProgressLog) < 10*time.Second &&
			p.Percent < 100 &&
			p.Percent-lastLoggedPercent < 5.0 {
			return
		}
		lastProgressLog = now
		lastLoggedPercent = p.Percent
		progress(ImportProgress{
			Stage:       "utxo",
			Current:     p.EntriesProcessed,
			Total:       p.TotalEntries,
			Percent:     p.Percent,
			Description: "UTxO import progress",
		})
	}

	var err error
	switch {
	case cfg.State.UTxOTableFile != nil:
		// UTxO-HD format, read through the handle the caller vetted the tree
		// with rather than by re-resolving UTxOTablePath.
		_, err = parseUTxOsFromOpenFileWithProgress(
			cfg.State.UTxOTableFile,
			cfg.State.UTxOTableDigest,
			cfg.Database.DataDir(),
			batchCallback,
			reportProgress,
		)
		if err != nil {
			return fmt.Errorf(
				"parsing UTxOs from file %s: %w",
				cfg.State.UTxOTablePath, err,
			)
		}
	case cfg.State.UTxOTablePath != "":
		// UTxO-HD format: stream from tvar file
		_, err = parseUTxOsFromFileWithProgress(
			cfg.State.UTxOTablePath,
			batchCallback,
			reportProgress,
		)
		if err != nil {
			return fmt.Errorf(
				"parsing UTxOs from file %s: %w",
				cfg.State.UTxOTablePath, err,
			)
		}
	default:
		// Legacy format: decode from inline CBOR
		_, err = parseUTxOsStreamingWithProgress(
			cfg.State.UTxOData,
			batchCallback,
			reportProgress,
		)
		if err != nil {
			return fmt.Errorf(
				"parsing inline UTxOs: %w", err,
			)
		}
	}
	return nil
}

// loadUtxoSet loads the snapshot's UTxOs into cfg.UtxoSet as of the
// snapshot's tip.
func loadUtxoSet(
	ctx context.Context,
	cfg ImportConfig,
	progress func(ImportProgress),
) error {
	point := ocommon.Point{
		Slot: cfg.State.Tip.Slot,
		Hash: cfg.State.Tip.BlockHash,
	}
	total := 0
	load := cfg.UtxoSet.LoadUtxoSet
	if cl, ok := cfg.UtxoSet.(CatchUpLoader); ok && cfg.Reconcile {
		load = cl.LoadUtxoSetCatchUp
	}
	if err := load(point,
		func(put func([]byte, uint32, []byte) error) error {
			return parseImportUTxOs(cfg, func(batch []ParsedUTxO) error {
				if err := ctx.Err(); err != nil {
					return fmt.Errorf("UTxO import cancelled: %w", err)
				}
				for i := range batch {
					if len(batch[i].Cbor) == 0 {
						return fmt.Errorf(
							"UTxO %x#%d has no serialized output",
							batch[i].TxHash,
							batch[i].OutputIndex,
						)
					}
					if err := put(
						batch[i].TxHash, batch[i].OutputIndex, batch[i].Cbor,
					); err != nil {
						return err
					}
				}
				total += len(batch)
				return nil
			}, progress)
		},
	); err != nil {
		return fmt.Errorf("loading the live UTxO set: %w", err)
	}
	cfg.Logger.Info(
		"finished loading UTxOs into the live UTxO set",
		"component", "ledgerstate",
		"count", total,
	)
	return nil
}

// importCertState imports accounts, pools, and DReps from the
// cert state data.
func importCertState(
	ctx context.Context,
	cfg ImportConfig,
	slot uint64,
	progress func(ImportProgress),
) (int, error) {
	cfg.Logger.Info(
		"parsing cert state",
		"component", "ledgerstate",
	)

	certState, err := ParseCertState(cfg.State.CertStateData)
	if err != nil {
		if certState == nil {
			return 0, fmt.Errorf(
				"parsing cert state: %w", err,
			)
		}
		// A partial cert-state parse cannot feed the reconcile: the missing
		// entries would be treated as stale and mass-deactivated. By this
		// point earlier phases have already written to the database and
		// reconcile forbids checkpoint resume, so a re-run fails here again —
		// tell the operator how to get unstuck instead of looping.
		if cfg.Reconcile {
			return 0, fmt.Errorf(
				"parsing cert state for reconcile: %w; catch-up cannot "+
					"continue with a partial cert state and the database may "+
					"contain a partial import — perform a full Mithril "+
					"resync (remove the database and run `dingo mithril "+
					"sync` again)", err,
			)
		}
		// A skipped or partially decoded entry would import an account,
		// pool or DRep set that differs from the ledger state, and every
		// stake distribution and reward derived from it would be wrong.
		return 0, fmt.Errorf(
			"parsing cert state: %w; the ledger state cannot be "+
				"imported with skipped or partially decoded entries",
			err,
		)
	}
	if err := cfg.LedgerDB.SetImportedDormantDRepEpochs(
		certState.DormantEpochs, slot, nil,
	); err != nil {
		return 0, fmt.Errorf("importing dormant DRep epochs: %w", err)
	}

	// Catch-up reconcile: record the snapshot's live cert-state keys (the
	// registered accounts/pools/DReps at this tip) so the post-import reconcile
	// can deactivate/retire any live row absent from this set. Entries whose
	// credential type is unrepresentable are skipped here; importAccounts/
	// importDReps surface that as an error on the same entry.
	if cfg.reconcileKeys != nil {
		for i := range certState.Accounts {
			tag, tagErr := models.CredentialTagFromUint(
				uint(certState.Accounts[i].StakingKey.Type),
			)
			if tagErr != nil {
				continue
			}
			cfg.reconcileKeys.addAccount(
				tag, certState.Accounts[i].StakingKey.Hash,
			)
		}
		for i := range certState.Pools {
			cfg.reconcileKeys.addPool(certState.Pools[i].PoolKeyHash)
		}
		for i := range certState.DReps {
			tag, tagErr := models.CredentialTagFromUint(
				uint(certState.DReps[i].Credential.Type),
			)
			if tagErr != nil {
				continue
			}
			cfg.reconcileKeys.addDrep(
				tag, certState.DReps[i].Credential.Hash,
			)
		}
		cfg.reconcileKeys.markCertStateComplete()
	}

	// Import accounts
	if len(certState.Accounts) > 0 {
		if err := importAccounts(
			ctx, cfg, certState.Accounts, slot,
		); err != nil {
			return 0, fmt.Errorf(
				"importing accounts: %w",
				err,
			)
		}
		progress(ImportProgress{
			Stage:   "accounts",
			Current: len(certState.Accounts),
			Total:   len(certState.Accounts),
			Percent: 100,
			Description: fmt.Sprintf(
				"%d accounts imported",
				len(certState.Accounts),
			),
		})
	}

	// Import pools
	importedPools := 0
	if len(certState.Pools) > 0 {
		if err := importPools(
			ctx, cfg, certState.Pools, slot,
			certState.PendingPoolRetirements,
		); err != nil {
			return 0, fmt.Errorf("importing pools: %w", err)
		}
		importedPools = len(certState.Pools)
		progress(ImportProgress{
			Stage:   "pools",
			Current: len(certState.Pools),
			Total:   len(certState.Pools),
			Percent: 100,
			Description: fmt.Sprintf(
				"%d pools imported",
				len(certState.Pools),
			),
		})
	}

	// Import DReps
	if len(certState.DReps) > 0 {
		if err := importDReps(
			ctx, cfg, certState.DReps, slot,
		); err != nil {
			return 0, fmt.Errorf("importing DReps: %w", err)
		}
		progress(ImportProgress{
			Stage:   "dreps",
			Current: len(certState.DReps),
			Total:   len(certState.DReps),
			Percent: 100,
			Description: fmt.Sprintf(
				"%d DReps imported",
				len(certState.DReps),
			),
		})
	}
	if err := persistImportedCommitteeCertificates(
		cfg.LedgerDB,
		certState,
		snapshotEpochAnchorSlot(cfg, cfg.State.Epoch),
		nil,
	); err != nil {
		return 0, fmt.Errorf("importing committee authorizations: %w", err)
	}

	return importedPools, nil
}

// importAccounts imports parsed accounts into the metadata store.
func importAccounts(
	ctx context.Context,
	cfg ImportConfig,
	accounts []ParsedAccount,
	slot uint64,
) error {
	cfg.Logger.Info(
		"importing accounts",
		"component", "ledgerstate",
		"count", len(accounts),
	)

	const accountBatchSize = 10000

	store := cfg.LedgerDB
	txn := cfg.LedgerDB.Begin(ctx, true)
	defer func() {
		if txn != nil {
			txn.Release()
		}
	}()

	inBatch := 0
	for _, acct := range accounts {
		select {
		case <-ctx.Done():
			return fmt.Errorf(
				"account import cancelled: %w", ctx.Err(),
			)
		default:
		}

		credentialTag, err := models.CredentialTagFromUint(
			uint(acct.StakingKey.Type),
		)
		if err != nil {
			return fmt.Errorf(
				"importing account %x credential type %d: %w",
				acct.StakingKey.Hash,
				acct.StakingKey.Type,
				err,
			)
		}

		// CreatedSlot is left at 0: the account's registration slot predates
		// the snapshot and is not recoverable from it.
		model := &models.Account{
			StakingKey:    acct.StakingKey.Hash,
			CredentialTag: credentialTag,
			Pool:          acct.PoolKeyHash,
			Drep:          acct.DRepCred.Hash,
			DrepType:      acct.DRepCred.Type,
			AddedSlot:     slot,
			Reward:        types.Uint64(acct.Reward),
			Active:        acct.Active,
		}
		if acct.Deposit != nil {
			deposit := types.Uint64(*acct.Deposit)
			model.ImportDeposit = &deposit
		} else if acct.Active {
			return fmt.Errorf(
				"importing account %x: snapshot entry has no stake deposit",
				acct.StakingKey.Hash,
			)
		}

		if err := store.ImportAccount(
			model, txn,
		); err != nil {
			return fmt.Errorf(
				"importing account %x: %w",
				acct.StakingKey.Hash,
				err,
			)
		}

		inBatch++
		if inBatch >= accountBatchSize {
			if err := txn.Commit(); err != nil {
				return fmt.Errorf(
					"committing account batch: %w",
					err,
				)
			}
			inBatch = 0
			txn.Release()
			txn = cfg.LedgerDB.Begin(ctx, true)
		}
	}

	if inBatch > 0 {
		if err := txn.Commit(); err != nil {
			return fmt.Errorf(
				"committing account batch: %w",
				err,
			)
		}
		txn.Release()
		txn = nil
	}
	return nil
}

// poolImportModels builds the pool row and the registration row for a parsed
// pool registered at slot.
func poolImportModels(
	pool ParsedPool,
	slot uint64,
) (*models.Pool, *models.PoolRegistration) {
	var margin *types.Rat
	if pool.MarginDen > 0 {
		r := new(big.Rat).SetFrac(
			new(big.Int).SetUint64(pool.MarginNum),
			new(big.Int).SetUint64(pool.MarginDen),
		)
		margin = &types.Rat{Rat: r}
	}

	model := &models.Pool{
		PoolKeyHash:                pool.PoolKeyHash,
		VrfKeyHash:                 pool.VrfKeyHash,
		Pledge:                     types.Uint64(pool.Pledge),
		Cost:                       types.Uint64(pool.Cost),
		Margin:                     margin,
		RewardAccount:              pool.RewardAccount,
		RewardAccountCredentialTag: pool.RewardAccountCredentialTag,
		LeiosKeyPublic:             pool.LeiosKeyPublic,
		LeiosKeyPossessionProof:    pool.LeiosKeyPossessionProof,
	}

	owners := make([]models.PoolRegistrationOwner, 0, len(pool.Owners))
	for _, owner := range pool.Owners {
		owners = append(
			owners,
			models.PoolRegistrationOwner{KeyHash: owner},
		)
	}

	var metadataPresent *bool
	if pool.MetadataPresent != nil {
		present := *pool.MetadataPresent
		metadataPresent = &present
	}
	relays := make([]models.PoolRegistrationRelay, 0, len(pool.Relays))
	for _, r := range pool.Relays {
		relayType := int(r.Type)
		portPresent := r.Port != nil
		relay := models.PoolRegistrationRelay{
			Type:        &relayType,
			PortPresent: &portPresent,
			Hostname:    r.Hostname,
		}
		if portPresent {
			relay.Port = uint(*r.Port)
		}
		if r.IPv4 != nil {
			ip := net.IP(r.IPv4)
			relay.Ipv4 = &ip
		}
		if r.IPv6 != nil {
			ip := net.IP(r.IPv6)
			relay.Ipv6 = &ip
		}
		relays = append(relays, relay)
	}

	reg := &models.PoolRegistration{
		PoolKeyHash:                pool.PoolKeyHash,
		VrfKeyHash:                 pool.VrfKeyHash,
		Pledge:                     types.Uint64(pool.Pledge),
		Cost:                       types.Uint64(pool.Cost),
		Margin:                     margin,
		RewardAccount:              pool.RewardAccount,
		RewardAccountCredentialTag: pool.RewardAccountCredentialTag,
		LeiosKeyPublic:             pool.LeiosKeyPublic,
		LeiosKeyPossessionProof:    pool.LeiosKeyPossessionProof,
		LeiosKeyRegistrationAgeUnknown: (len(pool.LeiosKeyPublic) > 0 ||
			len(pool.LeiosKeyPossessionProof) > 0) &&
			pool.LeiosKeyRegistrationEpoch == nil,
		LeiosKeyRegistrationEpoch: pool.LeiosKeyRegistrationEpoch,
		AddedSlot:                 slot,
		DepositAmount:             types.Uint64(pool.Deposit),
		Owners:                    owners,
		Relays:                    relays,
		MetadataUrl:               pool.MetadataUrl,
		MetadataHash:              pool.MetadataHash,
		MetadataPresent:           metadataPresent,
	}

	return model, reg
}

// importPools imports parsed pools into the metadata store.
func importPools(
	ctx context.Context,
	cfg ImportConfig,
	pools []ParsedPool,
	slot uint64,
	retirements map[uint64][][]byte,
) error {
	cfg.Logger.Info(
		"importing pools",
		"component", "ledgerstate",
		"count", len(pools),
	)

	const poolBatchSize = 5000

	store := cfg.LedgerDB
	txn := cfg.LedgerDB.Begin(ctx, true)
	defer func() {
		if txn != nil {
			txn.Release()
		}
	}()

	inBatch := 0
	inForce := make([]*models.PoolRegistration, 0, len(pools))
	pendingRetirements := make(map[uint64][][]byte)
	for epoch, keyHashes := range retirements {
		pendingRetirements[epoch] = append(
			pendingRetirements[epoch], slices.Clone(keyHashes)...,
		)
	}
	for _, pool := range pools {
		select {
		case <-ctx.Done():
			return fmt.Errorf(
				"pool import cancelled: %w", ctx.Err(),
			)
		default:
		}

		if retirements == nil && pool.RetiringEpoch != nil {
			epoch := *pool.RetiringEpoch
			pendingRetirements[epoch] = append(
				pendingRetirements[epoch],
				slices.Clone(pool.PoolKeyHash),
			)
		}

		// A pool with a re-registration staged in futurePoolParams gets two
		// registration rows, like a live re-registration: the parameters in
		// force, then the staged ones, which the epoch boundary promotes.
		// Stable indexes preserve this order when both synthetic rows share
		// the snapshot anchor and make replay of the snapshot idempotent.
		if pool.DepositUnknown {
			// A pool already in the set keeps the deposit it was written
			// with; one the set does not hold has none to import.
			held, err := store.GetPoolDepositsHeld(
				[]lcommon.PoolKeyHash{
					lcommon.PoolKeyHash(
						lcommon.NewBlake2b224(pool.PoolKeyHash),
					),
				},
				txn,
			)
			if err != nil {
				return fmt.Errorf(
					"importing pool %x: reading its deposit: %w",
					pool.PoolKeyHash, err,
				)
			}
			deposit, ok := held[string(pool.PoolKeyHash)]
			if !ok {
				return fmt.Errorf(
					"importing pool %x: snapshot entry has no pool deposit",
					pool.PoolKeyHash,
				)
			}
			pool.Deposit = deposit
		}
		imports := []ParsedPool{pool}
		if pool.FutureParams != nil {
			imports = append(imports, *pool.FutureParams)
		}
		for i, p := range imports {
			_, reg := poolImportModels(p, slot)
			reg.RegistrationIndex = uint(i)
			if i == 0 {
				inForce = append(inForce, reg)
			}
			if err := store.ImportPool(reg, i > 0, txn); err != nil {
				return fmt.Errorf(
					"importing pool %x: %w",
					pool.PoolKeyHash,
					err,
				)
			}
		}

		inBatch++
		if inBatch >= poolBatchSize {
			if err := txn.Commit(); err != nil {
				return fmt.Errorf(
					"committing pool batch: %w",
					err,
				)
			}
			inBatch = 0
			txn.Release()
			txn = cfg.LedgerDB.Begin(ctx, true)
		}
	}

	if inBatch > 0 {
		if err := txn.Commit(); err != nil {
			return fmt.Errorf(
				"committing pool batch: %w",
				err,
			)
		}
		txn.Release()
		txn = nil
	}

	if err := importPoolsInForce(ctx, cfg, inForce); err != nil {
		return err
	}

	return importPendingPoolRetirements(
		ctx, cfg, pendingRetirements, slot,
	)
}

// importPoolsInForce dates the parameters the snapshot holds in force to the
// start of its epoch, for the pools whose history a catch-up kept from before
// a change it skipped. The first boundary after the import reads the
// registration in effect in the snapshot's epoch, and the rows importPools
// writes at the snapshot's slot come after that epoch began. An era history
// that cannot place the epoch leaves the rows as they are.
func importPoolsInForce(
	ctx context.Context,
	cfg ImportConfig,
	inForce []*models.PoolRegistration,
) error {
	if cfg.State == nil {
		return nil
	}
	epochStart, ok := importedEpochStartSlot(cfg, cfg.State.Epoch)
	if !ok {
		return nil
	}
	txn := cfg.LedgerDB.Begin(ctx, true)
	defer txn.Release()
	if err := cfg.LedgerDB.ImportPoolsInForce(
		inForce, cfg.State.Epoch, epochStart, txn,
	); err != nil {
		return fmt.Errorf(
			"recording pools in force in epoch %d: %w", cfg.State.Epoch, err,
		)
	}
	if err := txn.Commit(); err != nil {
		return fmt.Errorf("committing pools in force: %w", err)
	}
	return nil
}

// importPendingPoolRetirements records the retirements the snapshot has
// already scheduled but not yet applied, from the PState `retiring` map.
// It runs after every pool batch has committed because RetirePools resolves
// each key hash against the pool table and so needs the registrations
// written first.
//
// These pools are still live -- they keep their deposit, earn rewards and
// lead slots until the retirement epoch -- so only the retirement row is
// written here. Without it the node holds the deposit past the boundary
// where the network refunds it to the pool's reward account, the two
// ledgers then disagree about that account's balance, and the node rejects
// the first block withdrawing from it.
func importPendingPoolRetirements(
	ctx context.Context,
	cfg ImportConfig,
	byEpoch map[uint64][][]byte,
	slot uint64,
) error {
	if len(byEpoch) == 0 {
		return nil
	}

	epochs := make([]uint64, 0, len(byEpoch))
	for epoch := range byEpoch {
		epochs = append(epochs, epoch)
	}
	slices.Sort(epochs)

	store := cfg.LedgerDB
	txn := cfg.LedgerDB.Begin(ctx, true)
	defer txn.Release()
	metaTxn := txn

	total := 0
	for _, epoch := range epochs {
		select {
		case <-ctx.Done():
			return fmt.Errorf(
				"pool retirement import cancelled: %w", ctx.Err(),
			)
		default:
		}
		keyHashes := byEpoch[epoch]
		if cfg.State != nil && epoch <= cfg.State.Epoch {
			return fmt.Errorf(
				"pool retirement epoch %d is not after snapshot epoch %d",
				epoch,
				cfg.State.Epoch,
			)
		}
		if err := assertPoolsImported(ctx, store, metaTxn, keyHashes); err != nil {
			return fmt.Errorf(
				"checking pools scheduled to retire at epoch %d: %w",
				epoch,
				err,
			)
		}
		// The snapshot carries no certificate slot for a pending
		// retirement, so the registrations' own added slot is reused.
		// Cert ordering ties break on added_slot, which keeps these rows
		// sorting with the rest of the import and behind any retirement
		// certificate seen in a later live block.
		if err := store.RetirePools(
			keyHashes, epoch, slot, metaTxn,
		); err != nil {
			return fmt.Errorf(
				"retiring pools scheduled for epoch %d: %w",
				epoch,
				err,
			)
		}
		total += len(keyHashes)
	}

	if err := txn.Commit(); err != nil {
		return fmt.Errorf(
			"committing pool retirements: %w", err,
		)
	}
	cfg.Logger.Info(
		"imported pending pool retirements",
		"component", "ledgerstate",
		"pools", total,
		"epochs", len(epochs),
	)
	return nil
}

// assertPoolsImported fails the import when a pool carrying a scheduled
// retirement has no row in the pool table. RetirePools silently skips a key
// hash it cannot resolve, which would reproduce the very gap these rows
// exist to close, so the mismatch is surfaced instead of logged.
func assertPoolsImported(
	ctx context.Context,
	store ImportLedgerDB,
	metaTxn ledgerdb.Txn,
	keyHashes [][]byte,
) error {
	poolKeyHashSize := len(lcommon.PoolKeyHash{})
	lookup := make([]lcommon.PoolKeyHash, 0, len(keyHashes))
	for _, keyHash := range keyHashes {
		if len(keyHash) != poolKeyHashSize {
			return fmt.Errorf(
				"malformed pool key hash %x (%d bytes, want %d)",
				keyHash,
				len(keyHash),
				poolKeyHashSize,
			)
		}
		var pkh lcommon.PoolKeyHash
		copy(pkh[:], keyHash)
		lookup = append(lookup, pkh)
	}
	existing, err := store.GetPools(ctx, lookup, metaTxn)
	if err != nil {
		return fmt.Errorf("loading pools: %w", err)
	}
	present := make(map[string]struct{}, len(existing))
	for i := range existing {
		present[string(existing[i].PoolKeyHash)] = struct{}{}
	}
	for _, keyHash := range keyHashes {
		if _, ok := present[string(keyHash)]; !ok {
			return fmt.Errorf(
				"pool %x not found in the pool table", keyHash,
			)
		}
	}
	return nil
}

// importDReps imports parsed DReps into the metadata store.
func importDReps(
	ctx context.Context,
	cfg ImportConfig,
	dreps []ParsedDRep,
	slot uint64,
) error {
	cfg.Logger.Info(
		"importing DReps",
		"component", "ledgerstate",
		"count", len(dreps),
	)

	const drepBatchSize = 10000

	store := cfg.LedgerDB
	txn := cfg.LedgerDB.Begin(ctx, true)
	defer func() {
		if txn != nil {
			txn.Release()
		}
	}()

	inBatch := 0
	for _, drep := range dreps {
		select {
		case <-ctx.Done():
			return fmt.Errorf(
				"DRep import cancelled: %w", ctx.Err(),
			)
		default:
		}

		credentialTag, err := models.CredentialTagFromUint(
			uint(drep.Credential.Type),
		)
		if err != nil {
			return fmt.Errorf(
				"importing DRep %x credential type %d: %w",
				drep.Credential.Hash,
				drep.Credential.Type,
				err,
			)
		}
		model := &models.Drep{
			CredentialTag: credentialTag,
			Credential:    drep.Credential.Hash,
			AnchorURL:     drep.AnchorURL,
			AnchorHash:    drep.AnchorHash,
			AddedSlot:     slot,
			ExpiryEpoch:   drep.ExpiryEpoch,
			Active:        drep.Active,
		}
		for _, delegator := range drep.Delegators {
			tag, err := models.CredentialTagFromUint(uint(delegator.Type))
			if err != nil {
				return fmt.Errorf(
					"importing DRep %x delegator credential type %d: %w",
					drep.Credential.Hash,
					delegator.Type,
					err,
				)
			}
			model.Delegators = append(model.Delegators, models.NewStakeCredentialRef(
				tag,
				delegator.Hash,
			))
		}

		if err := store.ImportDrep(model, drep.Deposit, txn); err != nil {
			return fmt.Errorf(
				"importing DRep %x: %w",
				drep.Credential.Hash,
				err,
			)
		}

		inBatch++
		if inBatch >= drepBatchSize {
			if err := txn.Commit(); err != nil {
				return fmt.Errorf(
					"committing DRep batch: %w",
					err,
				)
			}
			inBatch = 0
			txn.Release()
			txn = cfg.LedgerDB.Begin(ctx, true)
		}
	}

	if inBatch > 0 {
		if err := txn.Commit(); err != nil {
			return fmt.Errorf(
				"committing DRep batch: %w",
				err,
			)
		}
		txn.Release()
		txn = nil
	}
	return nil
}

// importSnapShots imports the mark/set/go stake snapshots.
func importSnapShots(
	ctx context.Context,
	cfg ImportConfig,
	slot uint64,
	progress func(ImportProgress),
	allowPoolFallback bool,
) error {
	cfg.Logger.Info(
		"parsing stake snapshots",
		"component", "ledgerstate",
	)

	snapshots, err := ParseSnapShots(cfg.State.SnapShotsData)
	if err != nil {
		if snapshots == nil {
			return fmt.Errorf(
				"parsing stake snapshots: %w",
				err,
			)
		}
		// A skipped entry drops stake, a delegation or a pool from the
		// snapshot, which changes the leader schedule and rewards derived
		// from it.
		return fmt.Errorf(
			"parsing stake snapshots: %w; the ledger state cannot be "+
				"imported with skipped entries",
			err,
		)
	}

	epoch := cfg.State.Epoch

	if allowPoolFallback {
		// Fallback pool import path runs BEFORE snapshot processing so
		// that pool rows exist in the DB when ResolvePoolRewardAccountAutoVotes
		// runs for the current-epoch snapshot. Importing pools after
		// snapshot processing would leave the current-epoch snapshot rows
		// resolved against an empty pool table, producing false
		// Resolved=true, AutoVote=None entries.
		snapshotPools := collectPoolsFromSnapshots(snapshots)
		if len(snapshotPools) > 0 {
			// Catch-up reconcile: fallback-imported pools are live snapshot
			// state exactly like cert-state pools. Record their keys, or the
			// post-import reconcile would see an empty pool key set and
			// retire the very pools this run just imported.
			if cfg.reconcileKeys != nil {
				for i := range snapshotPools {
					cfg.reconcileKeys.addPool(snapshotPools[i].PoolKeyHash)
				}
			}
			if err := importPools(ctx, cfg, snapshotPools, slot, nil); err != nil {
				return fmt.Errorf(
					"importing pools from snapshots: %w",
					err,
				)
			}
			progress(ImportProgress{
				Stage:   "pools",
				Current: len(snapshotPools),
				Total:   len(snapshotPools),
				Percent: 100,
				Description: fmt.Sprintf(
					"%d pools imported from snapshots",
					len(snapshotPools),
				),
			})
		}
	}

	// Mithril exports the current epoch's Mark/Set/Go bundle, but
	// Dingo persists only Mark snapshots and resolves Set/Go via
	// epoch offsets:
	//   - Mark for epoch N     = current mark snapshot
	//   - Mark for epoch N-1   = imported set snapshot
	//   - Mark for epoch N-2   = imported go snapshot
	//
	// Import the bundle into those historical epochs so leader schedule
	// queries can read mark[E-1], the stake captured at the end of E-2,
	// immediately after a Mithril restore. Preserve the semantic boundary
	// capture slot from NewEpochState.SnapShots rather than stamping the rows
	// with the mid-epoch ledger-state tip.
	for _, st := range snapshotImportTargets(epoch, snapshots) {
		select {
		case <-ctx.Done():
			return fmt.Errorf(
				"snapshot import cancelled: %w", ctx.Err(),
			)
		default:
		}

		capturedSlot := importedSnapshotCaptureSlot(
			cfg,
			st.targetEpoch,
			slot,
		)
		poolSnapshots := AggregatePoolStake(
			st.snap,
			st.targetEpoch,
			"mark",
			capturedSlot,
		)

		if err := persistImportedSnapshot(
			ctx,
			cfg,
			slot,
			st,
			poolSnapshots,
		); err != nil {
			return fmt.Errorf(
				"importing %s snapshots: %w",
				st.name,
				err,
			)
		}

		var totalStake uint64
		for _, ps := range poolSnapshots {
			totalStake += uint64(ps.TotalStake)
		}

		cfg.Logger.Info(
			"imported stake snapshot",
			"snapshot", st.name,
			"stored_as", "mark",
			"target_epoch", st.targetEpoch,
			"captured_slot", capturedSlot,
			"pools", len(poolSnapshots),
			"total_stake", totalStake,
			"component", "ledgerstate",
		)

		progress(ImportProgress{
			Stage:   "snapshots",
			Current: len(poolSnapshots),
			Total:   len(poolSnapshots),
			Percent: 100,
			Description: fmt.Sprintf(
				"%s: %d pools",
				st.name,
				len(poolSnapshots),
			),
		})
	}

	if cfg.State.PoolDistrData != nil {
		activePoolDistr, err := ParseActivePoolDistribution(
			cfg.State.PoolDistrData,
		)
		if err != nil {
			return fmt.Errorf(
				"parsing active pool distribution: %w",
				err,
			)
		}
		activeSnapshots := ActivePoolDistributionSnapshots(
			activePoolDistr,
			epoch,
			slot,
		)
		if err := persistImportedActivePoolDistribution(
			ctx,
			cfg,
			activeSnapshots,
		); err != nil {
			return fmt.Errorf(
				"importing active pool distribution: %w",
				err,
			)
		}

		cfg.Logger.Info(
			"imported active pool distribution",
			"snapshot", "pool-distr",
			"stored_as", models.PoolStakeSnapshotTypeActive,
			"target_epoch", epoch,
			"pools", len(activeSnapshots),
			"component", "ledgerstate",
		)

		progress(ImportProgress{
			Stage:   "snapshots",
			Current: len(activeSnapshots),
			Total:   len(activeSnapshots),
			Percent: 100,
			Description: fmt.Sprintf(
				"active pool distribution: %d pools",
				len(activeSnapshots),
			),
		})

		if err := synthesizeRetiredScheduledPools(
			ctx,
			cfg,
			activePoolDistr,
			epoch,
			slot,
		); err != nil {
			return fmt.Errorf(
				"synthesizing retired scheduled pools: %w",
				err,
			)
		}
	}

	if err := seedImportedRewardBasis(
		ctx,
		cfg, snapshots, epoch, slot,
	); err != nil {
		return fmt.Errorf("seeding imported reward inputs: %w", err)
	}

	return nil
}

// seedImportedRewardBasis writes the ADA pots and reward inputs for the
// epochs an imported snapshot covers. Without them the first reward rounds
// after a bootstrap find no RewardSnapshot and are skipped, and a skipped
// round is never made up -- reward balances, and the leadership stake derived
// from them, stay short for the life of the database. A basis that does not
// reconcile is dropped rather than written; see seedImportedRewardInputs.
//
// It runs last in importSnapShots, after every stage that can create a pool
// registration: cert state before it, then the fallback pool import and the
// retired-but-scheduled synthesis. The basis is derived from those
// registrations, so seeding ahead of any of them describes a pool set the
// import had not finished building -- on the fallback path, which exists for
// a resume where cert state completed in an earlier run, that meant deriving
// against an empty pool table.
func seedImportedRewardBasis(
	ctx context.Context,
	cfg ImportConfig,
	snapshots *ParsedSnapShots,
	epoch uint64,
	slot uint64,
) error {
	txn := cfg.LedgerDB.Begin(ctx, true)
	defer func() {
		if txn != nil {
			txn.Release()
		}
	}()
	// Every pool any of the three snapshots delegates to. Parameters are
	// looked up for these, and come from the registration history rather
	// than the snapshot: current snapshots carry only the compact pool-distr
	// shape inside SnapShots, with no margin, cost, pledge, reward account
	// or owners.
	keys := make([]lcommon.PoolKeyHash, 0, len(snapshots.Mark.PoolParams))
	seen := make(map[string]struct{}, len(snapshots.Mark.PoolParams))
	for _, snap := range []*ParsedSnapShot{
		&snapshots.Mark, &snapshots.Set, &snapshots.Go,
	} {
		for credHex, poolKey := range snap.Delegations {
			key, err := lcommon.NewBlake2b224Checked(poolKey)
			if err != nil {
				return fmt.Errorf(
					"seeding imported reward basis: delegation of %s: %w",
					credHex,
					err,
				)
			}
			if _, dup := seen[string(poolKey)]; dup {
				continue
			}
			seen[string(poolKey)] = struct{}{}
			keys = append(keys, lcommon.PoolKeyHash(key))
		}
	}
	// Seed the ADA pots for the imported epoch alongside the reward
	// basis: a reward round at the boundary into N reads this node's
	// pots row for N-1, and a node bootstrapping here never saw that
	// boundary, so without it the first round is skipped and never made
	// up.
	//
	// The fee pot comes from SnapShots' own ssFee, not from UTxOState.
	// UTxOState's utxosFees is ssFee plus the fees collected so far in
	// the current epoch, so it equals ssFee only when the snapshot sits
	// exactly on a boundary; ssFee is the value captured at the
	// boundary, which is what the reward pot's fee addend means. Seeding
	// the live figure would compute the round at the wrong amount rather
	// than visibly not running it.
	pots := &models.RewardAdaPots{
		Epoch:        epoch,
		Treasury:     types.Uint64(cfg.State.Treasury),
		Reserves:     types.Uint64(cfg.State.Reserves),
		Fees:         types.Uint64(snapshots.Fee),
		CapturedSlot: slot,
	}
	// ImportedEpochFees carries the fees this epoch collected up to and
	// including the anchor block (UTxOState.utxosFees minus SnapShots'
	// ssFee), so a later local boundary calculation can add the fees it
	// observes after the anchor instead of silently omitting everything
	// before it. cardano-ledger's NEWEPOCH rule leaves
	// utxosFees equal to the new ssFee after every boundary and only
	// transactions add to it within an epoch, so State.Fees below
	// snapshots.Fee means the snapshot was not decoded as a consistent
	// ledger state. Refusing it is the only fail-closed choice: an unset
	// field is indistinguishable from a live-computed row, so the next
	// boundary would credit its round short without any record of why.
	if cfg.State.Fees < snapshots.Fee {
		return fmt.Errorf(
			"imported UTxO state fees %d are less than the snapshot fee "+
				"pot %d for epoch %d",
			cfg.State.Fees,
			snapshots.Fee,
			epoch,
		)
	}
	preAnchorFees := types.Uint64(cfg.State.Fees - snapshots.Fee)
	pots.ImportedEpochFees = &preAnchorFees
	if err := cfg.LedgerDB.SaveRewardAdaPots(
		pots,
		txn,
	); err != nil {
		return fmt.Errorf("seeding imported epoch ADA pots: %w", err)
	}

	// Resolved per epoch rather than once, and from the registration
	// history rather than the pool rows. mark, set and go are three
	// different epochs, and a pool that changed its margin, cost or
	// pledge between them had different parameters in each; the pool row
	// only remembers the latest, so seeding all three from it credits two
	// of them against parameters that were not in force. This is the same
	// lookup the live reward path uses at an epoch boundary, so a
	// bootstrapped node and a synced one derive the same basis.
	//
	// On a fresh bootstrap every registration lands at the import slot,
	// so all three epochs resolve to the same row and this matches what
	// reading the pool rows would have given. It diverges -- correctly --
	// when the import runs against a database that already holds
	// registration history.
	resolveParams := func(
		target uint64,
	) (map[string]*ParsedPool, error) {
		epochStartSlot, ok := importedEpochStartSlot(cfg, target)
		if !ok {
			return nil, fmt.Errorf(
				"%w: epoch %d is not covered by the imported era bounds",
				errRewardParamsWindowUnknown,
				target,
			)
		}
		registrations, err := cfg.LedgerDB.
			GetPoolRegistrationsEffectiveForEpoch(
				keys,
				epochStartSlot,
				target,
				slot,
				txn,
			)
		if err != nil {
			return nil, err
		}
		return rewardPoolParamsFromRegistrations(registrations), nil
	}
	if err := seedImportedRewardInputs(
		cfg.LedgerDB,
		txn,
		snapshots,
		resolveParams,
		func(target uint64) error {
			return validateImportedRewardPParams(
				cfg, txn, target,
			)
		},
		epoch,
		slot,
		cfg.Logger,
	); err != nil {
		return err
	}
	if err := seedImportedNonMyopicState(
		cfg,
		epoch,
		slot,
		txn,
	); err != nil {
		return err
	}
	// Release stays with the defer for both outcomes: nilling the handle
	// here to signal "committed" would skip it on the success path.
	return txn.Commit()
}

// decodeImportedNonMyopic decodes EpochState's NonMyopic, [likelihoods,
// rewardPot], into the per-pool likelihood rows of epoch and the reward pot.
func decodeImportedNonMyopic(
	data cbor.RawMessage,
	epoch uint64,
) ([]*models.RewardPoolLikelihood, uint64, error) {
	items, err := decodeRawArray(data)
	if err != nil {
		return nil, 0, fmt.Errorf("decode imported non-myopic state: %w", err)
	}
	if len(items) != 2 {
		return nil, 0, fmt.Errorf(
			"decode imported non-myopic state: got %d fields, want 2",
			len(items),
		)
	}
	var likelihoods map[gledger.Blake2b224][]float32
	if _, err := cbor.Decode(items[0], &likelihoods); err != nil {
		return nil, 0, fmt.Errorf("decode imported pool likelihoods: %w", err)
	}
	var rewardPot uint64
	if _, err := cbor.Decode(items[1], &rewardPot); err != nil {
		return nil, 0, fmt.Errorf("decode imported non-myopic reward pot: %w", err)
	}
	pools := make([]*models.RewardPoolLikelihood, 0, len(likelihoods))
	for key, values := range likelihoods {
		if len(values) != rewardlikelihood.SampleCount {
			return nil, 0, fmt.Errorf(
				"decode imported likelihood for pool %x: got %d samples, want %d",
				key.Bytes(),
				len(values),
				rewardlikelihood.SampleCount,
			)
		}
		encoded, err := rewardlikelihood.Encode(values)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"decode imported likelihood for pool %x: %w",
				key.Bytes(),
				err,
			)
		}
		performance, err := rewardlikelihood.Performance(values)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"decode imported likelihood for pool %x: %w",
				key.Bytes(),
				err,
			)
		}
		pools = append(pools, &models.RewardPoolLikelihood{
			Epoch:               epoch,
			PoolKeyHash:         key.Bytes(),
			LogWeights:          encoded,
			PerformanceEstimate: performance,
		})
	}
	return pools, rewardPot, nil
}

func seedImportedNonMyopicState(
	cfg ImportConfig,
	epoch uint64,
	slot uint64,
	txn ledgerdb.Txn,
) error {
	if len(cfg.State.NonMyopicData) == 0 {
		return nil
	}
	pools, rewardPot, err := decodeImportedNonMyopic(
		cfg.State.NonMyopicData, epoch,
	)
	if err != nil {
		return err
	}
	if err := cfg.LedgerDB.SaveRewardLikelihoodState(
		&models.RewardLikelihoodState{
			Epoch:        epoch,
			RewardPot:    types.Uint64(rewardPot),
			CapturedSlot: slot,
			BoundarySlot: slot,
			Complete:     true,
		},
		pools,
		txn,
	); err != nil {
		return fmt.Errorf("seed imported non-myopic state: %w", err)
	}
	return nil
}

// importedMarkRewardAccounts returns the reward accounts a Dijkstra mark
// snapshot froze, keyed by pool key hash. It is nil for earlier eras, whose
// default votes read the parameters adopted at the boundary, and leaves out a
// pool whose snapshot entry carries no reward account, as the compact shapes
// do; those pools resolve from their imported registration.
func importedMarkRewardAccounts(
	eraIndex int,
	mark *ParsedSnapShot,
) map[string]models.StakeCredentialRef {
	if eraIndex < int(dijkstra.EraIdDijkstra) || mark == nil {
		return nil
	}
	ret := make(map[string]models.StakeCredentialRef, len(mark.PoolParams))
	for _, pool := range mark.PoolParams {
		if pool == nil || len(pool.RewardAccount) == 0 {
			continue
		}
		ret[string(pool.PoolKeyHash)] = models.StakeCredentialRef{
			Tag: pool.RewardAccountCredentialTag,
			Key: pool.RewardAccount,
		}
	}
	return ret
}

func persistImportedSnapshot(
	ctx context.Context,
	cfg ImportConfig,
	slot uint64,
	st snapshotImportTarget,
	poolSnapshots []*models.PoolStakeSnapshot,
) error {
	store := cfg.LedgerDB
	txn := cfg.LedgerDB.Begin(ctx, true)
	defer txn.Release()
	metaTxn := txn

	if err := store.DeletePoolStakeSnapshotsForEpoch(
		st.targetEpoch,
		"mark",
		metaTxn,
	); err != nil {
		return fmt.Errorf(
			"deleting existing %s snapshot import for epoch %d: %w",
			st.name,
			st.targetEpoch,
			err,
		)
	}

	if len(poolSnapshots) > 0 {
		// CIP-1694 reward-account auto-vote resolution.
		//
		// Current-epoch (N): live Pool/Account rows in the DB match the
		// N-epoch boundary (imported from the snapshot's own cert-state,
		// or from the snapshot-pool fallback which runs before this loop),
		// so we resolve directly against them. A Dijkstra boundary froze the
		// votes with its mark, before adopting the re-registrations waiting
		// for it, so there each pool's reward account is the mark's own where
		// the snapshot carries it.
		//
		// Historical N-1/N-2 (stored as "mark" rows for older target
		// epochs): faithful resolution needs the reward account's DRep
		// delegation AS OF the historical boundary. That state is not
		// available after a Mithril restore — cert history tables are
		// empty for pre-snapshot epochs and the persisted reward
		// state does not capture reward-account DRep delegation. Resolving
		// against live DRep delegation and marking the row authoritative
		// would freeze a possibly-changed value onto a historical boundary.
		// We therefore leave these rows RewardAccountAutoVoteResolved=false
		// so the tally treats them as PoolRewardAccountAutoVoteNone
		// (implicit no), matching pre-CIP-1694 behaviour, until per-boundary
		// DRep-delegation state is persisted.
		if st.targetEpoch == cfg.State.Epoch {
			if err := store.ResolvePoolRewardAccountAutoVotes(
				ctx,
				poolSnapshots,
				importedMarkRewardAccounts(cfg.State.EraIndex, st.snap),
				txn,
			); err != nil {
				return fmt.Errorf(
					"resolving reward-account auto-votes for "+
						"%s snapshot epoch %d: %w",
					st.name,
					st.targetEpoch,
					err,
				)
			}
		}
		if err := store.SavePoolStakeSnapshots(
			poolSnapshots, metaTxn,
		); err != nil {
			return fmt.Errorf(
				"saving %s snapshot import for epoch %d: %w",
				st.name,
				st.targetEpoch,
				err,
			)
		}
	}

	totalStake, totalDelegators := summarizePoolSnapshots(
		poolSnapshots,
	)
	existingSummary, err := store.GetEpochSummary(
		st.targetEpoch, metaTxn,
	)
	if err != nil {
		return fmt.Errorf(
			"getting existing epoch summary for %s snapshot epoch %d: %w",
			st.name,
			st.targetEpoch,
			err,
		)
	}
	summary := importedEpochSummary(
		existingSummary,
		cfg.State.Epoch,
		st.targetEpoch,
		slot,
		cfg.State.EpochNonce,
		totalStake,
		uint64(len(poolSnapshots)),
		totalDelegators,
	)

	if err := store.SaveEpochSummary(summary, metaTxn); err != nil {
		return fmt.Errorf(
			"saving epoch summary for %s snapshot epoch %d: %w",
			st.name,
			st.targetEpoch,
			err,
		)
	}

	if err := txn.Commit(); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

func persistImportedActivePoolDistribution(
	ctx context.Context,
	cfg ImportConfig,
	poolSnapshots []*models.PoolStakeSnapshot,
) error {
	store := cfg.LedgerDB
	txn := cfg.LedgerDB.Begin(ctx, true)
	defer txn.Release()
	metaTxn := txn

	if err := store.DeletePoolStakeSnapshotsForEpoch(
		cfg.State.Epoch,
		models.PoolStakeSnapshotTypeActive,
		metaTxn,
	); err != nil {
		return fmt.Errorf(
			"deleting existing active pool distribution for epoch %d: %w",
			cfg.State.Epoch,
			err,
		)
	}

	if len(poolSnapshots) > 0 {
		if err := store.SavePoolStakeSnapshots(
			poolSnapshots, metaTxn,
		); err != nil {
			return fmt.Errorf(
				"saving active pool distribution for epoch %d: %w",
				cfg.State.Epoch,
				err,
			)
		}
	}

	if err := txn.Commit(); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

// synthesizeRetiredScheduledPools registers, as retired tombstones, any pool
// that appears in the imported active pool distribution but is absent from the
// live pool table. Such a pool retired at (or before) the snapshot's epoch
// boundary and so is gone from cardano-node's live psStakePoolParams, yet it
// remains in the operative pool distribution the leader schedule for this epoch
// was fixed against roughly two epochs earlier, so it continues to lead and
// produce valid blocks through the end of the epoch. A genesis-synced node
// keeps the pool resolvable through its on-chain retirement tombstone; a
// Mithril-imported node, which imports only currently-registered pools,
// otherwise cannot resolve the producer's registered VRF key and rejects the
// first post-snapshot block forever (verifyRegisteredVrfKey ->
// GetPool(includeInactive=true) -> "pool not found").
//
// The synthesized pool and registration carry only the pool key hash and the
// VRF key hash from the pool distribution -- the fields GetPool /
// verifyRegisteredVrfKey read to bind a block's header VRF key to the pool's
// registered key. Pledge, cost, margin, reward account and stake are left at
// their zero values: a paired retirement tombstone keeps the pool out of the
// active-pool, stake-snapshot and reward paths, so no fabricated economic value
// can leak into leader-eligibility or reward math. The retirement is recorded
// at the snapshot epoch so live-pool queries continue to exclude it. Both rows
// are dated to the last slot before that epoch, because the pool was reaped at
// the boundary into it: dated inside the epoch, the placeholder would be the
// pool's first registration there and hide the real one of a pool that
// registers again before the next boundary. They keep the snapshot's
// ledger-state slot when the era history cannot place the epoch.
func synthesizeRetiredScheduledPools(
	ctx context.Context,
	cfg ImportConfig,
	activePoolDistr []ParsedActivePoolStake,
	epoch uint64,
	slot uint64,
) error {
	if len(activePoolDistr) == 0 {
		return nil
	}

	// A malformed entry fails the import: skipping it would leave a pool
	// the leader schedule elects with no registered VRF key to check its
	// blocks against.
	keyHashes := make([]lcommon.PoolKeyHash, 0, len(activePoolDistr))
	for i := range activePoolDistr {
		pkh, err := lcommon.NewBlake2b224Checked(
			activePoolDistr[i].PoolKeyHash,
		)
		if err != nil {
			return fmt.Errorf(
				"active pool distribution entry %d pool key hash: %w",
				i,
				err,
			)
		}
		if _, err := lcommon.NewBlake2b256Checked(
			activePoolDistr[i].VrfKeyHash,
		); err != nil {
			return fmt.Errorf(
				"active pool distribution entry %d (pool %x) VRF key hash: %w",
				i,
				activePoolDistr[i].PoolKeyHash,
				err,
			)
		}
		keyHashes = append(keyHashes, lcommon.PoolKeyHash(pkh))
	}
	if len(keyHashes) == 0 {
		return nil
	}

	store := cfg.LedgerDB
	txn := cfg.LedgerDB.Begin(ctx, true)
	defer txn.Release()
	metaTxn := txn

	existing, err := store.GetPools(ctx, keyHashes, metaTxn)
	if err != nil {
		return fmt.Errorf("loading existing pools: %w", err)
	}
	present := make(map[string]struct{}, len(existing))
	for i := range existing {
		present[string(existing[i].PoolKeyHash)] = struct{}{}
	}

	reapedSlot := importedSnapshotCaptureSlot(cfg, epoch, slot)
	retiredKeyHashes := make([][]byte, 0, len(activePoolDistr))
	for i := range activePoolDistr {
		select {
		case <-ctx.Done():
			return fmt.Errorf(
				"retired scheduled pool import cancelled: %w", ctx.Err(),
			)
		default:
		}
		pool := activePoolDistr[i]
		if _, ok := present[string(pool.PoolKeyHash)]; ok {
			continue
		}
		// Deduplicate: the active pool distribution is keyed by pool, so a
		// repeat would only arise from malformed input, but a second
		// ImportPool + RetirePools for the same key would be redundant.
		present[string(pool.PoolKeyHash)] = struct{}{}

		reg := &models.PoolRegistration{
			PoolKeyHash: slices.Clone(pool.PoolKeyHash),
			VrfKeyHash:  slices.Clone(pool.VrfKeyHash),
			AddedSlot:   reapedSlot,
		}
		if err := store.ImportPool(reg, false, metaTxn); err != nil {
			return fmt.Errorf(
				"importing retired scheduled pool %x: %w",
				pool.PoolKeyHash,
				err,
			)
		}
		retiredKeyHashes = append(
			retiredKeyHashes,
			slices.Clone(pool.PoolKeyHash),
		)
	}

	if len(retiredKeyHashes) == 0 {
		return nil
	}

	// Tombstone the synthesized pools so they resolve via
	// GetPool(includeInactive=true) but are excluded from every active-pool,
	// stake and reward query. RetirePools matches against the pool rows just
	// inserted in this same transaction.
	if err := store.RetirePools(
		retiredKeyHashes, epoch, reapedSlot, metaTxn,
	); err != nil {
		return fmt.Errorf("retiring scheduled pools: %w", err)
	}

	if err := txn.Commit(); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	cfg.Logger.Info(
		"synthesized retired-but-scheduled pools from active pool distribution",
		"component", "ledgerstate",
		"count", len(retiredKeyHashes),
		"epoch", epoch,
		"slot", reapedSlot,
	)
	return nil
}

type snapshotImportTarget struct {
	name        string
	targetEpoch uint64
	snap        *ParsedSnapShot
}

func summarizePoolSnapshots(
	poolSnapshots []*models.PoolStakeSnapshot,
) (uint64, uint64) {
	var totalStake uint64
	var totalDelegators uint64
	for _, ps := range poolSnapshots {
		totalStake += uint64(ps.TotalStake)
		totalDelegators += ps.DelegatorCount
	}
	return totalStake, totalDelegators
}

func importedEpochSummary(
	existing *models.EpochSummary,
	currentEpoch uint64,
	targetEpoch uint64,
	importSlot uint64,
	currentEpochNonce []byte,
	totalStake uint64,
	totalPoolCount uint64,
	totalDelegators uint64,
) *models.EpochSummary {
	summary := &models.EpochSummary{
		Epoch:            targetEpoch,
		TotalActiveStake: types.Uint64(totalStake),
		TotalPoolCount:   totalPoolCount,
		TotalDelegators:  totalDelegators,
		SnapshotReady:    true,
	}
	if targetEpoch == currentEpoch {
		summary.BoundarySlot = importSlot
		if len(currentEpochNonce) > 0 {
			summary.EpochNonce = slices.Clone(currentEpochNonce)
		}
	}
	if existing == nil {
		return summary
	}
	if targetEpoch != currentEpoch && existing.BoundarySlot != 0 {
		summary.BoundarySlot = existing.BoundarySlot
	}
	if targetEpoch != currentEpoch && len(existing.EpochNonce) > 0 {
		summary.EpochNonce = slices.Clone(existing.EpochNonce)
	}
	return summary
}

// ActivePoolDistributionSnapshots converts NewEpochState.pool-distr entries
// into pool_stake_snapshot rows under the "actv" type. TotalStake stores the
// rational numerator and StakeDenominator stores the matching denominator.
func ActivePoolDistributionSnapshots(
	pools []ParsedActivePoolStake,
	epoch uint64,
	capturedSlot uint64,
) []*models.PoolStakeSnapshot {
	snapshots := make([]*models.PoolStakeSnapshot, 0, len(pools))
	for _, pool := range pools {
		// The ledger's calculatePoolDistr keeps every pool with a
		// delegator, so a zero numerator is a pool whose delegators hold
		// nothing and stays; only a ratio without a divisor is unusable.
		if pool.StakeDenominator == 0 {
			continue
		}
		snapshots = append(snapshots, &models.PoolStakeSnapshot{
			Epoch:            epoch,
			SnapshotType:     models.PoolStakeSnapshotTypeActive,
			PoolKeyHash:      slices.Clone(pool.PoolKeyHash),
			TotalStake:       types.Uint64(pool.StakeNumerator),
			StakeDenominator: types.Uint64(pool.StakeDenominator),
			CapturedSlot:     capturedSlot,
			VrfKeyHash:       slices.Clone(pool.VrfKeyHash),
			LeiosKeyPublic: append(
				[]byte(nil), pool.LeiosKeyPublic...,
			),
			LeiosKeyPossessionProof: append(
				[]byte(nil), pool.LeiosKeyPossessionProof...,
			),
			LeiosKeyRegistrationEpoch: pool.LeiosKeyRegistrationEpoch,
			CalculationVersion:        models.RewardStakeCalculationVersion,
		})
	}
	return snapshots
}

func snapshotImportTargets(
	currentEpoch uint64,
	snapshots *ParsedSnapShots,
) []snapshotImportTarget {
	if snapshots == nil {
		return nil
	}
	targets := []snapshotImportTarget{
		{
			name:        "mark",
			targetEpoch: currentEpoch,
			snap:        &snapshots.Mark,
		},
	}
	if currentEpoch > 0 {
		targets = append(targets, snapshotImportTarget{
			name:        "set",
			targetEpoch: currentEpoch - 1,
			snap:        &snapshots.Set,
		})
	}
	if currentEpoch > 1 {
		targets = append(targets, snapshotImportTarget{
			name:        "go",
			targetEpoch: currentEpoch - 2,
			snap:        &snapshots.Go,
		})
	}
	return targets
}

func collectPoolsFromSnapshots(
	snapshots *ParsedSnapShots,
) []ParsedPool {
	type poolMap map[string]*ParsedPool
	seen := make(map[string]ParsedPool)
	for _, pm := range []poolMap{
		snapshots.Mark.PoolParams,
		snapshots.Set.PoolParams,
		snapshots.Go.PoolParams,
	} {
		for _, pool := range pm {
			if pool == nil || len(pool.PoolKeyHash) != 28 {
				continue
			}
			hexKey := hex.EncodeToString(pool.PoolKeyHash)
			// First-seen wins: Mark is iterated first, so Mark-era pool
			// params (including the reward account) take precedence over
			// older Set/Go params when a pool appears in multiple
			// snapshots. The fallback import feeds the current-epoch
			// auto-vote resolver, which must read the current (Mark)
			// reward account, not a historical one.
			if _, ok := seen[hexKey]; !ok {
				p := *pool
				// Snapshot pool parameters carry no deposit.
				p.Deposit, p.DepositUnknown = 0, true
				seen[hexKey] = p
			}
		}
	}
	ret := make([]ParsedPool, 0, len(seen))
	keys := make([]string, 0, len(seen))
	for hexKey := range seen {
		keys = append(keys, hexKey)
	}
	sort.Strings(keys)
	for _, hexKey := range keys {
		ret = append(ret, seen[hexKey])
	}
	return ret
}

// importTip sets the chain tip to the snapshot's tip and generates
// the full epoch history from genesis using era boundaries.
func importTip(ctx context.Context, cfg ImportConfig) error {
	tip := cfg.State.Tip
	if tip == nil {
		return errors.New("snapshot tip is nil")
	}

	cfg.Logger.Info(
		"setting chain tip from ledger state",
		"component", "ledgerstate",
		"slot", tip.Slot,
		"hash", hex.EncodeToString(tip.BlockHash),
	)

	store := cfg.LedgerDB
	txn := cfg.LedgerDB.Begin(ctx, true)
	defer txn.Release()

	oTip := ochainsync.Tip{
		Point: ocommon.Point{
			Slot: tip.Slot,
			Hash: tip.BlockHash,
		},
		BlockNumber: 0, // Not available from snapshot
	}

	if err := store.SetTip(oTip, txn); err != nil {
		return fmt.Errorf("setting tip: %w", err)
	}

	// The HeaderState counters are certified at the snapshot tip. Persist them
	// in the same transaction as the tip so post-snapshot block validation has
	// the authoritative baseline and never treats an arbitrary first replayed
	// certificate as one.
	if err := importOpCertCounters(
		ctx, store, cfg.State.OpCertCounters, tip.Slot, txn,
	); err != nil {
		return err
	}

	// The BlocksMade maps are certified at the same point and describe epochs
	// this node will never be able to count for itself, so they are persisted
	// in the same transaction.
	if err := importBlocksMade(
		store,
		cfg.State.Epoch,
		cfg.State.BlocksPrev,
		cfg.State.BlocksCur,
		tip.Slot,
		txn,
	); err != nil {
		return err
	}
	cfg.Logger.Info(
		"imported certified pool block counts",
		"component", "ledgerstate",
		"epoch", cfg.State.Epoch,
		"previous_epoch_pools", len(cfg.State.BlocksPrev),
		"previous_epoch_blocks", sumBlocksMade(cfg.State.BlocksPrev),
		"current_epoch_pools", len(cfg.State.BlocksCur),
		"current_epoch_blocks", sumBlocksMade(cfg.State.BlocksCur),
	)

	// Store evolving nonce as the tip block nonce so that
	// subsequent block processing starts from the correct rolling
	// nonce. Without this, the node falls back to the Shelley
	// genesis hash, producing wrong block nonces and eventually a
	// wrong epoch nonce that causes VRF verification to fail.
	if len(cfg.State.EvolvingNonce) > 0 {
		if err := validateNonce("evolving", cfg.State.EvolvingNonce); err != nil {
			return err
		}
		if err := store.SetBlockNonce(
			tip.BlockHash,
			tip.Slot,
			cfg.State.EvolvingNonce,
			true, // checkpoint
			txn,
		); err != nil {
			return fmt.Errorf(
				"setting tip block nonce: %w", err,
			)
		}
		cfg.Logger.Info(
			"stored evolving nonce for tip block",
			"component", "ledgerstate",
			"slot", tip.Slot,
			"nonce", hex.EncodeToString(
				cfg.State.EvolvingNonce,
			),
		)
	}

	// Store treasury and reserves balances
	if err := store.SetNetworkState(
		cfg.State.Treasury,
		cfg.State.Reserves,
		tip.Slot,
		txn,
	); err != nil {
		return fmt.Errorf("setting network state: %w", err)
	}

	if err := txn.Commit(); err != nil {
		return fmt.Errorf(
			"commit transaction in importTip: %w",
			err,
		)
	}

	// Generate epoch history from era bounds
	epochCount, err := generateAndSaveEpochs(ctx, cfg)
	if err != nil {
		return fmt.Errorf("generating epoch history: %w", err)
	}
	cfg.Logger.Info(
		"generated epoch history",
		"component", "ledgerstate",
		"epoch_count", epochCount,
	)
	if err := store.ImportRewardBlocks(ctx, tip.Slot); err != nil {
		return err
	}
	return nil
}

// validateNonce accepts a neutral (empty) nonce or a 32-byte hash.
func validateNonce(name string, nonce []byte) error {
	if len(nonce) != 0 && len(nonce) != lcommon.Blake2b256Size {
		return fmt.Errorf(
			"invalid %s nonce length %d, expected %d",
			name, len(nonce), lcommon.Blake2b256Size,
		)
	}
	return nil
}

// validateBlocksMadeKeys checks that every key of a BlocksMade map is a pool
// key hash.
func validateBlocksMadeKeys(blocks map[string]uint64) error {
	for poolKey := range blocks {
		if len(poolKey) != len(lcommon.PoolKeyHash{}) {
			return fmt.Errorf(
				"certified block count pool key has length %d, expected 28",
				len(poolKey),
			)
		}
	}
	return nil
}

// importBlocksMade persists the snapshot's NewEpochState BlocksMade maps as
// this node's per-pool block counts for the two epochs they describe.
//
// nesBprev holds the blocks minted during the epoch before the snapshot's, and
// nesBcur the blocks minted during the snapshot's epoch up to and including the
// anchor block. Those are exactly the two epochs a bootstrapped node cannot
// count from its own history: pool performance is beta/sigma_a with beta the
// pool's share of the blocks minted in the performance epoch, the first reward
// round the node crosses has the pre-anchor epoch as its performance epoch, and
// the round after that has the anchor's own epoch, of which the node applied no
// block at or below the anchor.
//
// The reference keeps both fields for the same purpose and hands nesBprev to
// the reward update (Cardano.Ledger.Shelley.Rules.Tick's RupdEnv bprev es), so
// these are the ledger's own counts rather than a reconstruction from them.
//
// Existing rows for those epochs are dropped first: a catch-up import carries a
// later anchor, and merging a newer map into an older one would leave counts
// from two different anchors in one epoch.
func importBlocksMade(
	store ImportLedgerDB,
	epoch uint64,
	blocksPrev map[string]uint64,
	blocksCur map[string]uint64,
	slot uint64,
	txn ledgerdb.Txn,
) error {
	type epochBlocks struct {
		blocks map[string]uint64
		epoch  uint64
	}
	imports := []epochBlocks{{blocks: blocksCur, epoch: epoch}}
	// Epoch 0 has no preceding epoch, and nesBprev is empty there.
	if epoch > 0 {
		imports = append(
			imports,
			epochBlocks{blocks: blocksPrev, epoch: epoch - 1},
		)
	}
	for _, imported := range imports {
		if err := validateBlocksMadeKeys(imported.blocks); err != nil {
			return err
		}
		if err := store.ReplaceImportedBlockCounts(
			imported.epoch,
			imported.blocks,
			sumBlocksMade(imported.blocks),
			slot,
			txn,
		); err != nil {
			return err
		}
	}
	return nil
}

// sumBlocksMade totals a BlocksMade map the way the reference does when it
// derives the epoch's block total for pool performance (Map.foldr (+) 0 in
// Cardano.Ledger.Shelley.LedgerState.PulsingReward.startStep).
func sumBlocksMade(blocks map[string]uint64) uint64 {
	var total uint64
	for _, count := range blocks {
		total += count
	}
	return total
}

// validateOpCertCounters checks that every certified counter is keyed by a
// pool key hash.
func validateOpCertCounters(counters map[string]uint64) error {
	for poolKey := range counters {
		if len(poolKey) != len(lcommon.PoolKeyHash{}) {
			return fmt.Errorf(
				"certified opcert pool key has length %d, expected 28",
				len(poolKey),
			)
		}
	}
	return nil
}

func importOpCertCounters(
	ctx context.Context,
	store ImportLedgerDB,
	counters map[string]uint64,
	slot uint64,
	txn ledgerdb.Txn,
) error {
	if err := validateOpCertCounters(counters); err != nil {
		return err
	}
	for poolKey, sequence := range counters {
		var poolKeyHash lcommon.PoolKeyHash
		copy(poolKeyHash[:], poolKey)
		if err := store.UpdatePoolOpCertSequence(ctx, poolKeyHash, sequence, slot, txn); err != nil {
			return fmt.Errorf("storing certified opcert counter: %w", err)
		}
	}
	return nil
}

// importedEpochStartSlot reports the first slot of the given epoch, which is
// the lower bound of the window the per-epoch registration lookup uses.
//
// It cannot come from the epoch table. importTip generates epoch history and
// runs after the snapshots are imported, so on a fresh bootstrap there are no
// epoch rows to read at the point the reward basis is seeded. The era bounds
// on the parsed state are available, and are the same source
// generateAndSaveEpochs derives its epoch start slots from.
//
// The bool reports whether the validated history covers the requested epoch.
//
// The epoch is resolved against its own era, not the current one. mark, set
// and go span three epochs, so an import landing in the first two epochs of a
// new era has set or go in the era before it, with a different boundary slot
// and a different epoch length. Measuring from the current era's bound would
// put the window edge past those epochs entirely, and every registration made
// during one would then count as pre-epoch -- so the most recent would win and
// the epoch would be seeded with parameters that only took effect afterwards,
// which is the one-epoch-early error the lookup exists to avoid.
func importedEpochStartSlot(
	cfg ImportConfig,
	epoch uint64,
) (uint64, bool) {
	if cfg.State == nil {
		return 0, false
	}
	bounds := cfg.State.EraBounds
	// The last bound at or before the target epoch is its era. Taking the
	// last rather than the first also skips eras with no epochs, which is
	// how preview encodes several eras all starting at epoch 0.
	// An epoch before the first bound has no era to measure from. Reaching
	// this means era-bound extraction did not go back to genesis.
	if len(bounds) == 0 || epoch < bounds[0].Epoch {
		return 0, false
	}
	era := -1
	for i := range bounds {
		if bounds[i].Epoch <= epoch {
			era = i
		}
	}
	if era < 0 {
		return 0, false
	}
	_, epochLength, err := requiredImportEraParams(cfg, era)
	if err != nil {
		return 0, false
	}
	epochSpan := epoch - bounds[era].Epoch
	length := uint64(epochLength)
	if epochSpan > (^uint64(0)-bounds[era].Slot)/length {
		return 0, false
	}
	return bounds[era].Slot + epochSpan*length, true
}

// importedSnapshotCaptureSlot returns the semantic slot represented by one
// member of NewEpochState.SnapShots. A Dingo mark row for epoch N records the
// SNAP distribution taken immediately before the boundary into N, regardless
// of which later slot exported the ledger-state file. When the imported era
// history cannot place that boundary, retaining the import tip preserves the
// older import encoding; header validation recognizes the exact Mithril anchor
// as certified SnapShots provenance.
func importedSnapshotCaptureSlot(
	cfg ImportConfig,
	epoch uint64,
	importSlot uint64,
) uint64 {
	epochStart, ok := importedEpochStartSlot(cfg, epoch)
	if !ok {
		return importSlot
	}
	if epochStart == 0 {
		return 0
	}
	return epochStart - 1
}

// generateAndSaveEpochs creates epoch records for every epoch from
// genesis to the current epoch using the era boundaries extracted
// from the telescope. This is critical for the slot clock to
// correctly map between slots and wall-clock times.
func generateAndSaveEpochs(
	ctx context.Context,
	cfg ImportConfig,
) (int, error) {
	if err := validateImportEraHistory(cfg); err != nil {
		return 0, fmt.Errorf("validating imported era history: %w", err)
	}
	store := cfg.LedgerDB
	// The epochs commit in batches: one transaction holding a whole chain's
	// epochs is larger than the LedgerDB set takes in one write.
	const epochBatchSize = 200
	metaTxn := store.Begin(ctx, true)
	defer func() { metaTxn.Release() }()
	inBatch := 0
	next := func() error {
		inBatch++
		if inBatch < epochBatchSize {
			return nil
		}
		if err := metaTxn.Commit(); err != nil {
			return fmt.Errorf("committing epoch batch: %w", err)
		}
		metaTxn.Release()
		metaTxn = store.Begin(ctx, true)
		inBatch = 0
		return nil
	}
	totalEpochs := 0

	// SetEpoch uses OnConflict/upsert clauses in all backends,
	// so re-running this function after a partial failure is
	// safe: existing epochs are updated rather than duplicated.

	bounds := cfg.State.EraBounds

	// Generate epochs for each era defined by consecutive bounds.
	for i := 0; i < len(bounds)-1; i++ {
		if err := ctx.Err(); err != nil {
			return totalEpochs, fmt.Errorf(
				"cancelled: %w", err,
			)
		}
		startBound := bounds[i]
		endBound := bounds[i+1]

		// Skip eras with no epochs (e.g. preview where
		// multiple eras start at epoch 0).
		if startBound.Epoch == endBound.Epoch {
			continue
		}

		// #nosec G115
		eraId := uint(i)
		slotLength, epochLength, err := requiredImportEraParams(cfg, i)
		if err != nil {
			return totalEpochs, err
		}

		for e := startBound.Epoch; e < endBound.Epoch; e++ {
			if err := ctx.Err(); err != nil {
				return totalEpochs, fmt.Errorf(
					"cancelled: %w", err,
				)
			}
			startSlot := startBound.Slot +
				(e-startBound.Epoch)*uint64(epochLength)
			if err := store.SetEpoch(
				startSlot,
				e,
				nil, // historical epochs don't need nonce
				nil, // evolvingNonce not available from import
				nil, // candidateNonce not available from import
				nil, // lastEpochBlockNonce not available from import
				eraId,
				slotLength,
				epochLength,
				metaTxn,
			); err != nil {
				// #nosec G115
				return totalEpochs, fmt.Errorf(
					"setting epoch %d (era %s): %w",
					e, EraName(int(eraId)), err,
				)
			}
			totalEpochs++
			if err := next(); err != nil {
				return totalEpochs, err
			}
		}

		// #nosec G115
		cfg.Logger.Debug(
			"generated epochs for era",
			"era", EraName(int(eraId)),
			"start_epoch", startBound.Epoch,
			"end_epoch", endBound.Epoch-1,
			"component", "ledgerstate",
		)
	}

	// Generate epochs for the current (last) era: from the last
	// bound up to and including the current epoch.
	lastBound := bounds[len(bounds)-1]
	// #nosec G115
	currentEraId := uint(len(bounds) - 1)

	slotLength, epochLength, err := requiredImportEraParams(
		cfg,
		len(bounds)-1,
	)
	if err != nil {
		return totalEpochs, err
	}

	for e := lastBound.Epoch; e <= cfg.State.Epoch; e++ {
		if err := ctx.Err(); err != nil {
			return totalEpochs, fmt.Errorf(
				"cancelled: %w", err,
			)
		}
		startSlot := lastBound.Slot +
			(e-lastBound.Epoch)*uint64(epochLength)

		var nonce []byte
		var evolvingNonce []byte
		var candidateNonce []byte
		var lastEpochBlockNonce []byte
		if e == cfg.State.Epoch {
			nonce = cfg.State.EpochNonce
			// NOTE: tip-time EvolvingNonce (may be mid-epoch).
			// Corrected by the first full epoch rollover.
			evolvingNonce = cfg.State.EvolvingNonce
			candidateNonce = cfg.State.CandidateNonce
			lastEpochBlockNonce = cfg.State.LastEpochBlockNonce
		}

		if err := store.SetEpoch(
			startSlot,
			e,
			nonce,
			evolvingNonce,
			candidateNonce,
			lastEpochBlockNonce,
			currentEraId,
			slotLength,
			epochLength,
			metaTxn,
		); err != nil {
			// #nosec G115
			return totalEpochs, fmt.Errorf(
				"setting epoch %d (era %s): %w",
				e, EraName(int(currentEraId)), err,
			)
		}
		totalEpochs++
		if err := next(); err != nil {
			return totalEpochs, err
		}
	}

	// #nosec G115
	cfg.Logger.Debug(
		"generated epochs for current era",
		"era", EraName(int(currentEraId)),
		"start_epoch", lastBound.Epoch,
		"end_epoch", cfg.State.Epoch,
		"component", "ledgerstate",
	)

	if err := metaTxn.Commit(); err != nil {
		return totalEpochs, fmt.Errorf("committing epoch batch: %w", err)
	}
	return totalEpochs, nil
}

// validateImportedRewardPParams checks the parameter rows that will be read
// when one imported Mark basis is consumed. Mark for E needs only future live
// rows; Set for E-1 needs the imported current row E; Go for E-2 additionally
// needs historical row E-1. A valid row already in the database satisfies the
// same lookup and makes catch-up/reconcile re-entry safe.
func validateImportedRewardPParams(
	cfg ImportConfig,
	txn ledgerdb.Txn,
	rewardEpoch uint64,
) error {
	if cfg.State == nil {
		return errors.New(
			"checking imported reward pparams: ledger state is nil",
		)
	}
	currentEpoch := cfg.State.Epoch
	if rewardEpoch == currentEpoch {
		return nil
	}
	needsCurrent := currentEpoch > 0 && rewardEpoch == currentEpoch-1
	needsPrevious := currentEpoch > 1 && rewardEpoch == currentEpoch-2
	if !needsCurrent && !needsPrevious {
		return fmt.Errorf(
			"%w: reward epoch %d is outside snapshot epoch %d's Mark/Set/Go window",
			errRewardPParamsUnavailable,
			rewardEpoch,
			currentEpoch,
		)
	}
	store := cfg.LedgerDB
	currentAvailable, err := importedPParamsAvailable(
		store,
		txn,
		currentEpoch,
		cfg.State.EraIndex,
		[]byte(cfg.State.PParamsData),
	)
	if err != nil {
		return fmt.Errorf(
			"checking protocol parameters for epoch %d: %w",
			currentEpoch, err,
		)
	}
	if !currentAvailable {
		return fmt.Errorf(
			"%w: current protocol parameters for epoch %d are unavailable",
			errRewardPParamsUnavailable,
			currentEpoch,
		)
	}
	if !needsPrevious {
		return nil
	}

	previousEpoch := currentEpoch - 1
	previousEra, ok := importedEraForEpoch(cfg.State, previousEpoch)
	if !ok {
		return fmt.Errorf(
			"%w: era for historical protocol parameters epoch %d cannot be determined",
			errRewardPParamsUnavailable,
			previousEpoch,
		)
	}
	previousPayload, payloadErr := previousPParamsForEra(
		cfg.State.EraIndex,
		[]byte(cfg.State.PrevPParamsData),
		previousEra,
	)
	previousAvailable, err := importedPParamsAvailable(
		store,
		txn,
		previousEpoch,
		previousEra,
		previousPayload,
	)
	if err != nil {
		return fmt.Errorf(
			"checking historical protocol parameters for epoch %d: %w",
			previousEpoch, err,
		)
	}
	if !previousAvailable {
		if payloadErr != nil {
			return fmt.Errorf(
				"%w: historical protocol parameters for epoch %d are unavailable in era %s: %w",
				errRewardPParamsUnavailable,
				previousEpoch,
				EraName(previousEra),
				payloadErr,
			)
		}
		return fmt.Errorf(
			"%w: historical protocol parameters for epoch %d are unavailable in era %s",
			errRewardPParamsUnavailable,
			previousEpoch,
			EraName(previousEra),
		)
	}
	return nil
}

func importedPParamsAvailable(
	store ImportLedgerDB,
	txn ledgerdb.Txn,
	epoch uint64,
	era int,
	payload []byte,
) (bool, error) {
	if era < 0 {
		return false, nil
	}
	if len(payload) > 0 && pparamsDataIsValid(era, payload) {
		return true, nil
	}
	stored, err := storedValidPParams(store, txn, epoch, era)
	if err != nil {
		return false, err
	}
	return stored != nil, nil
}

func storedValidPParams(
	store ImportLedgerDB,
	txn ledgerdb.Txn,
	epoch uint64,
	era int,
) (*models.PParams, error) {
	if era < 0 || store == nil {
		return nil, nil
	}
	// #nosec G115 -- era was checked non-negative above.
	rows, err := store.ListPParamsForEra(uint(era), txn)
	if err != nil {
		return nil, err
	}
	// The latest row at or before epoch; of rows at one epoch, the last
	// written.
	var latest *models.PParams
	for i := range rows {
		if rows[i].Epoch <= epoch &&
			(latest == nil || rows[i].Epoch >= latest.Epoch) {
			latest = &rows[i]
		}
	}
	if latest == nil || !pparamsDataIsValid(era, latest.Cbor) {
		return nil, nil
	}
	return latest, nil
}

func pparamsDataIsValid(era int, payload []byte) bool {
	return validatePParamsData(era, payload) == nil
}

// importPParams validates and stores the snapshot's compatible protocol
// parameters. Eligibility for an imported reward basis is decided earlier,
// while that basis can still be skipped independently.
func importPParams(
	ctx context.Context,
	cfg ImportConfig,
) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("pparams import cancelled: %w", err)
	}

	cfg.Logger.Info(
		"importing protocol parameters",
		"component", "ledgerstate",
	)

	store := cfg.LedgerDB
	txn := cfg.LedgerDB.Begin(ctx, true)
	defer txn.Release()

	pparamsCbor := []byte(cfg.State.PParamsData)
	currentStored, err := storedValidPParams(
		store,
		txn,
		cfg.State.Epoch,
		cfg.State.EraIndex,
	)
	if err != nil {
		return fmt.Errorf(
			"checking stored protocol parameters for epoch %d: %w",
			cfg.State.Epoch, err,
		)
	}
	writeCurrent := false
	if len(pparamsCbor) > 0 {
		if err := validatePParamsData(cfg.State.EraIndex, pparamsCbor); err != nil {
			if currentStored == nil {
				return fmt.Errorf(
					"validating protocol parameters for epoch %d: %w",
					cfg.State.Epoch,
					err,
				)
			}
			cfg.Logger.Warn(
				"not importing incompatible current protocol parameters from snapshot; retaining the existing valid row",
				"component",
				"ledgerstate",
				"epoch",
				cfg.State.Epoch,
				"era",
				EraName(cfg.State.EraIndex),
				"error",
				err.Error(),
			)
		} else {
			writeCurrent = currentStored == nil ||
				!bytes.Equal(currentStored.Cbor, pparamsCbor)
		}
	}

	var (
		previousEpoch uint64
		previousEra   int
		previousCbor  []byte
		writePrevious bool
	)
	if cfg.State.Epoch > 0 && len(cfg.State.PrevPParamsData) > 0 {
		previousEpoch = cfg.State.Epoch - 1
		var (
			previousEraKnown bool
			conversionErr    error
		)
		previousEra, previousEraKnown = importedEraForEpoch(
			cfg.State, previousEpoch,
		)
		if previousEraKnown {
			previousCbor, conversionErr = previousPParamsForEra(
				cfg.State.EraIndex,
				[]byte(cfg.State.PrevPParamsData),
				previousEra,
			)
		}
		if !previousEraKnown {
			cfg.Logger.Warn(
				"not importing historical protocol parameters from snapshot because the epoch's era cannot be determined",
				"component",
				"ledgerstate",
				"epoch",
				previousEpoch,
			)
		} else if conversionErr != nil {
			cfg.Logger.Warn(
				"not importing historical protocol parameters from snapshot because they cannot be expressed in the epoch's era",
				"component", "ledgerstate",
				"epoch", previousEpoch,
				"era", EraName(previousEra),
				"error", conversionErr.Error(),
			)
		} else {
			previousStored, err := storedValidPParams(
				store,
				txn,
				previousEpoch,
				previousEra,
			)
			if err != nil {
				return fmt.Errorf(
					"checking stored historical protocol parameters for epoch %d: %w",
					previousEpoch, err,
				)
			}
			writePrevious = previousStored == nil ||
				!bytes.Equal(previousStored.Cbor, previousCbor)
		}
	}
	if !writePrevious && !writeCurrent {
		return nil
	}

	if writePrevious {
		previousSlot := snapshotEpochAnchorSlot(cfg, previousEpoch)
		// #nosec G115 -- previousEra is a non-negative era index returned by
		// importedEraForEpoch.
		if err := store.SetPParams(
			previousCbor,
			previousSlot,
			previousEpoch,
			uint(previousEra),
			txn,
		); err != nil {
			return fmt.Errorf(
				"storing historical protocol parameters for epoch %d: %w",
				previousEpoch,
				err,
			)
		}
	}

	if writeCurrent {
		pparamsSlot := snapshotEpochAnchorSlot(cfg, cfg.State.Epoch)
		// #nosec G115 -- the parser only accepts known non-negative era indexes.
		if err := store.SetPParams(
			pparamsCbor,
			pparamsSlot,
			cfg.State.Epoch,
			uint(cfg.State.EraIndex),
			txn,
		); err != nil {
			return fmt.Errorf("storing protocol parameters: %w", err)
		}
	}

	if err := txn.Commit(); err != nil {
		return fmt.Errorf("commit transaction in importPParams: %w", err)
	}
	return nil
}

// importedEraForEpoch resolves an imported epoch against the era telescope
// carried by the ledger state. The last bound at or before the epoch wins,
// which also handles zero-epoch eras on Preview. Without the full telescope,
// only epochs at or after the current era's known bound are defensible.
func importedEraForEpoch(state *RawLedgerState, epoch uint64) (int, bool) {
	if state == nil {
		return 0, false
	}
	if len(state.EraBounds) > 0 {
		if epoch < state.EraBounds[0].Epoch {
			return 0, false
		}
		era := -1
		for i := range state.EraBounds {
			if state.EraBounds[i].Epoch <= epoch {
				era = i
			}
		}
		return era, era >= 0
	}
	if epoch < state.EraBoundEpoch {
		return 0, false
	}
	return state.EraIndex, state.EraIndex >= 0
}

// parseImportedGovState parses the snapshot's governance state and rejects
// it when the committee or pulsing state failed to parse or the committee
// views disagree. Other parse problems come back as a warning with a usable
// state. It returns nil when the snapshot carries no governance state to
// import.
func parseImportedGovState(
	cfg ImportConfig,
) (govState *ParsedGovState, warning error, err error) {
	govState, warning = ParseGovState(
		cfg.State.GovStateData,
		cfg.State.EraIndex,
	)
	if govState == nil && warning != nil {
		return nil, nil, fmt.Errorf(
			"parsing governance state: %w", warning,
		)
	}
	if govState == nil {
		return nil, nil, nil
	}
	if govState.CommitteeParseError != nil {
		return nil, nil, fmt.Errorf(
			"parsing imported committee: %w",
			govState.CommitteeParseError,
		)
	}
	if govState.PulsingStateParseError != nil {
		return nil, nil, fmt.Errorf(
			"parsing imported governance pulsing state: %w",
			govState.PulsingStateParseError,
		)
	}
	if govState.ImportParseError != nil {
		// A skipped proposal or an undecodable constitution policy hash
		// would import governance state that differs from the ledger's.
		return nil, nil, fmt.Errorf(
			"parsing governance state: %w; the ledger state cannot be "+
				"imported with skipped entries",
			govState.ImportParseError,
		)
	}
	// cgsCommittee is the committee in force at the snapshot.
	// RatifyState.rsEnactState is not a second copy of it: RATIFY folds
	// every accepted action into rsEnactState via ENACT
	// (cardano-ledger Conway/Rules/Ratify.hs, ratifyTransition), and
	// ConwayEPOCH copies the result into cgsCommittee at the *next*
	// boundary (Conway/Rules/Epoch.hs, "cgsCommitteeL .~ ensCommittee").
	// Only NoConfidence and UpdateCommittee rewrite ensCommittee
	// (Conway/Rules/Enact.hs), so the two views corroborate each other
	// exactly when rsEnacted carries neither. A still-live committee action
	// in rsEnacted is expected to disagree, and the importer records it as
	// ratified so the next boundary enacts it. An exact UpdateCommittee that
	// expired before the imported epoch was consumed at the boundary into
	// that epoch; that narrower case imports rsEnactState below.
	if govState.EnactCommitteeSet &&
		!govState.EnactedCommitteeChange &&
		!govState.EnactedActionTypesUnknown &&
		!committeeStatesEqual(
			govState.Committee, govState.CommitteeQuorum,
			govState.EnactCommittee, govState.EnactCommitteeQuorum,
		) {
		return nil, nil, errors.New(
			"governance committee disagrees between cgsCommittee " +
				"and rsEnactState with no committee action in rsEnacted",
		)
	}
	return govState, warning, nil
}

// importGovState imports governance state (constitution, committee
// members, and proposals) from the snapshot.
func importGovState(
	ctx context.Context,
	cfg ImportConfig,
	progress func(ImportProgress),
) error {
	cfg.Logger.Info(
		"parsing governance state",
		"component", "ledgerstate",
	)
	govState, warning, err := parseImportedGovState(cfg)
	if err != nil {
		return err
	}
	if govState == nil {
		return nil
	}
	if cfg.reconcileKeys != nil {
		for _, proposal := range govState.Proposals {
			cfg.reconcileKeys.addGovernanceProposal(
				proposal.TxHash,
				proposal.ActionIndex,
			)
		}
		cfg.reconcileKeys.markGovernanceProposalsComplete()
	}
	if warning != nil {
		cfg.Logger.Warn(
			"governance state parsed with warnings",
			"component", "ledgerstate",
			"error", warning,
		)
	}
	store := cfg.LedgerDB
	currentEpochSlot := snapshotEpochAnchorSlot(
		cfg,
		cfg.State.Epoch,
	)
	enactedUpdateCommitteeIds, err := importedEnactedUpdateCommitteeIds(
		govState,
		cfg.State.Epoch,
	)
	if err != nil {
		return err
	}
	if govState.EnactedActionTypesUnknown {
		return errors.New(
			"imported governance state has incomplete rsEnacted action types",
		)
	}
	committee := govState.Committee
	committeeQuorum := govState.CommitteeQuorum
	if len(enactedUpdateCommitteeIds) > 0 {
		if !govState.EnactCommitteeSet || govState.EnactCommitteeQuorum == nil {
			return errors.New(
				"imported expired UpdateCommittee has incomplete enact-state committee",
			)
		}
		committee = govState.EnactCommittee
		committeeQuorum = govState.EnactCommitteeQuorum
	}

	// Import constitution
	if govState.Constitution != nil {
		if err := func() error {
			txn := cfg.LedgerDB.Begin(ctx, true)
			defer txn.Release()
			if err := store.SetConstitution(
				&models.Constitution{
					AnchorURL:  govState.Constitution.AnchorURL,
					AnchorHash: govState.Constitution.AnchorHash,
					PolicyHash: govState.Constitution.PolicyHash,
					AddedSlot:  currentEpochSlot,
				},
				txn,
			); err != nil {
				return fmt.Errorf(
					"importing constitution: %w", err,
				)
			}
			if err := txn.Commit(); err != nil {
				return fmt.Errorf(
					"committing constitution transaction: %w",
					err,
				)
			}
			return nil
		}(); err != nil {
			return fmt.Errorf("saving constitution: %w", err)
		}
		cfg.Logger.Info(
			"imported constitution",
			"component", "ledgerstate",
			"anchor_url", govState.Constitution.AnchorURL,
		)
	}

	// Import committee members and quorum.
	if len(committee) > 0 || committeeQuorum != nil {
		if err := func() error {
			txn := cfg.LedgerDB.Begin(ctx, true)
			defer txn.Release()
			if len(enactedUpdateCommitteeIds) > 0 {
				if err := store.SoftDeleteAllCommitteeMembers(ctx, currentEpochSlot,
					txn,
				); err != nil {
					return fmt.Errorf(
						"retiring superseded committee members: %w", err,
					)
				}
			}
			if len(committee) > 0 {
				members := make(
					[]*models.CommitteeMember,
					len(committee),
				)
				for i, cm := range committee {
					if len(cm.ColdCredential.Hash) != 28 {
						return fmt.Errorf(
							"committee member %d: credential hash is %d bytes, expected 28",
							i, len(cm.ColdCredential.Hash),
						)
					}
					credentialTag, tagErr := models.CredentialTagFromUint64(
						cm.ColdCredential.Type,
					)
					if tagErr != nil {
						return fmt.Errorf(
							"committee member %d: %w", i, tagErr,
						)
					}
					members[i] = &models.CommitteeMember{
						ColdCredentialTag: credentialTag,
						ColdCredHash:      cm.ColdCredential.Hash,
						ExpiresEpoch:      cm.ExpiresEpoch,
						TermStartSlot:     currentEpochSlot,
						TermStartSlotSet:  true,
						AddedSlot:         currentEpochSlot,
					}
				}
				if err := store.SetCommitteeMembers(ctx, members, txn); err != nil {
					return fmt.Errorf(
						"importing committee members: %w", err,
					)
				}
			}
			if committeeQuorum != nil {
				if committeeQuorum.Rat == nil {
					return errors.New("committee quorum present but missing Rat")
				}
				quorum := new(big.Rat).Set(committeeQuorum.Rat)
				if err := store.SetCommitteeQuorum(ctx, quorum, currentEpochSlot, txn); err != nil {
					return fmt.Errorf(
						"importing committee quorum: %w", err,
					)
				}
			}
			if err := txn.Commit(); err != nil {
				return fmt.Errorf(
					"committing committee state transaction: %w",
					err,
				)
			}
			return nil
		}(); err != nil {
			return fmt.Errorf(
				"saving committee state: %w", err,
			)
		}
		cfg.Logger.Info(
			"imported committee state",
			"component", "ledgerstate",
			"count", len(committee),
			"quorum", committeeQuorum != nil,
		)
	}

	// Import governance proposals
	if len(govState.Proposals) > 0 {
		ratifiedIds := ratifiedGovActionIdSet(
			govState.RatifiedGovActionIds,
		)
		expiredIds := make(
			map[string]struct{}, len(govState.ExpiredGovActionIds),
		)
		for _, id := range govState.ExpiredGovActionIds {
			expiredIds[govActionIdKey(id.TxHash, id.ActionIndex)] = struct{}{}
		}
		var ratifiedHFI *ParsedGovProposal
		if govState.RatifiedGovActionIds == nil {
			// Snapshot bootstrap close-the-1-epoch-lag fallback for
			// older or partial GovState payloads that don't expose
			// cgsDRepPulsingState's DRComplete result. Exact
			// RatifyState.rsEnacted IDs above are preferred.
			ratifiedHFI = findRatifiedHFICandidate(govState)
		}
		if len(ratifiedIds) > 0 {
			cfg.Logger.Info(
				"marking ratified governance proposals from snapshot DRep pulsing state",
				"component",
				"ledgerstate",
				"count",
				len(ratifiedIds),
				"ratified_epoch",
				cfg.State.Epoch,
			)
		}
		if ratifiedHFI != nil {
			cfg.Logger.Info(
				"marking active HFI as ratified at snapshot epoch (close 1-epoch lag)",
				"component",
				"ledgerstate",
				"tx_hash",
				hex.EncodeToString(ratifiedHFI.TxHash),
				"action_index",
				ratifiedHFI.ActionIndex,
				"ratified_epoch",
				cfg.State.Epoch,
			)
		}
		boundaryVotes := boundaryVoteValues(govState.BoundaryProposals)
		tipSlot := currentEpochSlot
		if cfg.State.Tip != nil {
			tipSlot = max(tipSlot, cfg.State.Tip.Slot)
		}
		ratifiedCommitteeActions := 0
		if err := func() error {
			txn := cfg.LedgerDB.Begin(ctx, true)
			defer txn.Release()
			metaTxn := txn
			for position, prop := range govState.Proposals {
				select {
				case <-ctx.Done():
					return fmt.Errorf(
						"governance import cancelled: %w",
						ctx.Err(),
					)
				default:
				}
				proposedSlot := snapshotEpochAnchorSlot(
					cfg,
					prop.ProposedIn,
				)
				orderIndex := uint32(position) //nolint:gosec // bounded by the decoded proposal array
				var ratifiedEpoch *uint64
				var ratifiedSlot *uint64
				var enactedEpoch *uint64
				var enactedSlot *uint64
				var expiredEpoch *uint64
				var expiredSlot *uint64
				propKey := govActionIdKey(prop.TxHash, prop.ActionIndex)
				if _, expired := expiredIds[propKey]; expired {
					// The completed pulser belongs to the anchor epoch. Its
					// expiration verdict is consumed at the next boundary,
					// independently of the proposal's original lifetime.
					ee := cfg.State.Epoch
					es := currentEpochSlot
					expiredEpoch = &ee
					expiredSlot = &es
				}
				_, ratified := ratifiedIds[propKey]
				if !ratified && ratifiedHFI != nil &&
					bytes.Equal(prop.TxHash, ratifiedHFI.TxHash) &&
					prop.ActionIndex == ratifiedHFI.ActionIndex {
					ratified = true
				}
				if ratified {
					re := cfg.State.Epoch
					rs := currentEpochSlot
					ratifiedEpoch = &re
					ratifiedSlot = &rs
					if prop.ActionType == govActionTypeNoConfidence ||
						prop.ActionType == govActionTypeUpdateCommittee {
						ratifiedCommitteeActions++
					}
				}
				if _, enacted := enactedUpdateCommitteeIds[propKey]; enacted {
					ee := cfg.State.Epoch
					es := currentEpochSlot
					enactedEpoch = &ee
					enactedSlot = &es
				}
				row := &models.GovernanceProposal{
					TxHash:          prop.TxHash,
					ActionIndex:     prop.ActionIndex,
					ActionType:      prop.ActionType,
					ProposedEpoch:   prop.ProposedIn,
					ExpiresEpoch:    prop.ExpiresAfter,
					Deposit:         prop.Deposit,
					ReturnAddress:   prop.ReturnAddr,
					AnchorURL:       prop.AnchorURL,
					AnchorHash:      prop.AnchorHash,
					ParentTxHash:    prop.ParentTxHash,
					ParentActionIdx: prop.ParentActionIdx,
					GovActionCbor:   prop.GovActionCbor,
					RatifiedEpoch:   ratifiedEpoch,
					RatifiedSlot:    ratifiedSlot,
					EnactedEpoch:    enactedEpoch,
					EnactedSlot:     enactedSlot,
					ExpiredEpoch:    expiredEpoch,
					ExpiredSlot:     expiredSlot,
					// The snapshot lists proposals in submission order,
					// and every proposal of one epoch shares its anchor
					// slot, so this position stands in for the block
					// order RATIFY needs.
					TxIndex:   &orderIndex,
					AddedSlot: proposedSlot,
				}
				if err := store.SetGovernanceProposal(
					ctx, row, metaTxn,
				); err != nil {
					return fmt.Errorf(
						"importing governance proposal: %w",
						err,
					)
				}
				if err := importGovernanceVotes(
					ctx,
					store,
					metaTxn,
					row,
					prop.Votes,
					boundaryVotes[propKey],
					currentEpochSlot,
					tipSlot,
				); err != nil {
					return err
				}
			}
			if err := txn.Commit(); err != nil {
				return fmt.Errorf(
					"committing governance proposals transaction: %w",
					err,
				)
			}
			return nil
		}(); err != nil {
			return fmt.Errorf(
				"saving governance proposals: %w", err,
			)
		}
		if ratifiedCommitteeActions > 0 {
			// The committee imported above is the one in force at the
			// snapshot; the ratified action only takes effect at the next
			// epoch boundary, so committee-dependent validation before then
			// sees the pre-action committee.
			cfg.Logger.Warn(
				"snapshot holds ratified committee actions not yet enacted",
				"component", "ledgerstate",
				"count", ratifiedCommitteeActions,
				"ratified_epoch", cfg.State.Epoch,
			)
		}
		cfg.Logger.Info(
			"imported governance proposals",
			"component", "ledgerstate",
			"count", len(govState.Proposals),
		)
	}

	// Seed per-purpose chain roots from cgsPrevGovActionIds. Without
	// these synthetic enacted rows, the next chained proposal that
	// references a parent enacted before the snapshot would be
	// rejected by validateParentChain (currentRoot is nil) and
	// silently expire. Genesis-synced nodes get
	// these rows from the normal enactment path; Mithril snapshots
	// don't surface them otherwise.
	if govState.PrevGovActionIds != nil {
		seeded, err := seedPrevGovActionIds(
			ctx,
			cfg,
			store,
			govState,
			currentEpochSlot,
		)
		if err != nil {
			return fmt.Errorf(
				"seeding per-purpose governance roots: %w",
				err,
			)
		}
		if seeded > 0 {
			cfg.Logger.Info(
				"seeded per-purpose governance chain roots",
				"component", "ledgerstate",
				"count", seeded,
			)
		}
		if err := verifyPrevGovActionIdsSeeded(
			ctx, cfg, store, govState.PrevGovActionIds,
		); err != nil {
			return fmt.Errorf(
				"verifying per-purpose governance roots: %w",
				err,
			)
		}
	}
	if err := importGovernanceBoundarySnapshot(
		ctx,
		cfg,
		govState,
		currentEpochSlot,
	); err != nil {
		return err
	}

	progress(ImportProgress{
		Stage:       "governance",
		Percent:     100,
		Description: "governance state imported",
	})

	return nil
}

// GovernanceBoundaryLoader is a live UTxO set that keeps the Conway epoch
// boundary snapshots. An import writes the snapshot's own boundary into it
// directly, since no metadata table holds them for a later load.
type GovernanceBoundaryLoader interface {
	// LoadGovernanceBoundarySnapshot replaces the boundary row of
	// snapshot.Epoch.
	LoadGovernanceBoundarySnapshot(*models.GovernanceBoundarySnapshot) error
	// GovernanceBoundarySnapshotAt returns the boundary snapshot of epoch as
	// a rollback to *at would leave it, or as it is now when at is nil.
	GovernanceBoundarySnapshotAt(
		epoch uint64,
		at *uint64,
	) (*models.GovernanceBoundarySnapshot, bool, error)
}

// importGovernanceBoundarySnapshot writes the boundary snapshot the imported
// DRep pulser holds into the live UTxO set. A UTxO set that does not implement
// GovernanceBoundaryLoader holds no boundary snapshots.
func importGovernanceBoundarySnapshot(
	_ context.Context,
	cfg ImportConfig,
	parsed *ParsedGovState,
	boundarySlot uint64,
) error {
	loader, ok := cfg.UtxoSet.(GovernanceBoundaryLoader)
	if !ok {
		return nil
	}
	govFields, err := decodeRawArray(cfg.State.GovStateData)
	if err != nil {
		return fmt.Errorf("decode imported governance boundary state: %w", err)
	}
	if len(govFields) != 7 {
		return fmt.Errorf("imported governance state has %d fields, expected 7", len(govFields))
	}
	pulsingFields, err := decodeRawArray(govFields[6])
	if err != nil {
		return fmt.Errorf("decode imported DRep pulsing state: %w", err)
	}
	if len(pulsingFields) != 2 {
		return fmt.Errorf("imported DRep pulsing state has %d fields, expected 2", len(pulsingFields))
	}
	snapshotFields, err := decodeRawArray(pulsingFields[0])
	if err != nil {
		return fmt.Errorf("decode imported pulsing snapshot: %w", err)
	}
	if len(snapshotFields) != 4 {
		return fmt.Errorf("imported pulsing snapshot has %d fields, expected 4", len(snapshotFields))
	}
	wrappedDistribution := append([]byte{0x81}, snapshotFields[1]...)
	var distribution olocalstatequery.DRepStakeDistrResult
	if _, err := cbor.DecodeExact(wrappedDistribution, &distribution); err != nil {
		return fmt.Errorf("decode imported DRep distribution: %w", err)
	}
	ratifyFields, err := decodeRawArray(pulsingFields[1])
	if err != nil {
		return fmt.Errorf("decode imported ratification state: %w", err)
	}
	if len(ratifyFields) != 4 {
		return fmt.Errorf("imported ratification state has %d fields, expected 4", len(ratifyFields))
	}
	var delayed bool
	if _, err := cbor.DecodeExact(ratifyFields[3], &delayed); err != nil {
		return fmt.Errorf("decode imported ratification delayed flag: %w", err)
	}
	enactFields, err := decodeRawArray(ratifyFields[0])
	if err != nil {
		return fmt.Errorf("decode imported ratification enact state: %w", err)
	}
	if len(enactFields) != 7 {
		return fmt.Errorf("imported ratification enact state has %d fields, expected 7", len(enactFields))
	}
	var treasury uint64
	if len(enactFields[4]) > 0 && enactFields[4][0] != 0xf6 {
		if _, err := cbor.DecodeExact(enactFields[4], &treasury); err != nil {
			return fmt.Errorf("decode imported ratification treasury: %w", err)
		}
	}
	snapshot := &models.GovernanceBoundarySnapshot{
		Epoch:                cfg.State.Epoch,
		BoundarySlot:         boundarySlot,
		PostEnactmentPParams: append([]byte(nil), govFields[3]...),
		FuturePParams:        append([]byte(nil), govFields[5]...),
		RatificationTreasury: treasury,
		Delayed:              delayed,
		ImportedRatifyState:  append([]byte(nil), pulsingFields[1]...),
		// DormantDRepEpochs stays nil: the snapshot's dormancy counter is
		// the streak at its tip, which a proposal submitted after the
		// boundary resets, so it cannot name the boundary's streak. The
		// pulser's own DRep registrations stand in for it.
		ImportedDRepState: append([]byte(nil), snapshotFields[2]...),
		DRepDistribution: make(
			[]models.DRepStakeDistributionEntry,
			0,
			len(distribution),
		),
		Ratified: make(
			[]models.GovernanceActionRef,
			0,
			len(parsed.RatifiedGovActionIds),
		),
		Expired: make(
			[]models.GovernanceActionRef,
			0,
			len(parsed.ExpiredGovActionIds),
		),
	}
	for _, entry := range distribution {
		if entry.Drep.Type < lcommon.DrepTypeAddrKeyHash ||
			entry.Drep.Type > lcommon.DrepTypeNoConfidence {
			return fmt.Errorf("imported DRep distribution type %d", entry.Drep.Type)
		}
		snapshot.DRepDistribution = append(
			snapshot.DRepDistribution,
			models.DRepStakeDistributionEntry{
				Credential:    append([]byte(nil), entry.Drep.Credential...),
				Stake:         entry.Stake,
				DRepType:      uint8(entry.Drep.Type), //nolint:gosec // checked above
				CredentialTag: uint8(entry.Drep.Type), //nolint:gosec // checked above
			},
		)
	}
	pools, err := decodeMapEntries(snapshotFields[3])
	if err != nil {
		return fmt.Errorf("decode imported pulser pool distribution: %w", err)
	}
	spoDistribution := make([]models.PoolStakeEntry, 0, len(pools))
	for _, pool := range pools {
		var entry models.PoolStakeEntry
		if _, err := cbor.DecodeExact(pool.KeyRaw, &entry.PoolKeyHash); err != nil {
			return fmt.Errorf("decode imported pulser pool: %w", err)
		}
		if _, err := cbor.DecodeExact(pool.ValueRaw, &entry.Stake); err != nil {
			return fmt.Errorf("decode imported pulser pool stake: %w", err)
		}
		spoDistribution = append(spoDistribution, entry)
	}
	snapshot.SPODistribution = &spoDistribution
	snapshot.SPODistributionDelegated = true
	for _, action := range parsed.RatifiedGovActionIds {
		snapshot.Ratified = append(snapshot.Ratified, models.GovernanceActionRef{
			TxHash:      append([]byte(nil), action.TxHash...),
			ActionIndex: action.ActionIndex,
		})
	}
	for _, action := range parsed.ExpiredGovActionIds {
		snapshot.Expired = append(snapshot.Expired, models.GovernanceActionRef{
			TxHash:      append([]byte(nil), action.TxHash...),
			ActionIndex: action.ActionIndex,
		})
	}
	if err := loader.LoadGovernanceBoundarySnapshot(snapshot); err != nil {
		return fmt.Errorf("save imported governance boundary snapshot: %w", err)
	}
	return nil
}

// committeeStatesEqual compares two decoded views of the same
// StrictMaybe (Committee era). The quorum carries the SNothing/SJust
// distinction: parseCommittee returns a nil quorum only for SNothing, so
// an absent committee and a seated committee with an empty member map do
// not compare equal.
func committeeStatesEqual(
	left []ParsedCommitteeMember,
	leftQuorum *cbor.Rat,
	right []ParsedCommitteeMember,
	rightQuorum *cbor.Rat,
) bool {
	if len(left) != len(right) {
		return false
	}
	leftKeys := committeeMemberKeys(left)
	rightKeys := committeeMemberKeys(right)
	for i := range leftKeys {
		if leftKeys[i] != rightKeys[i] {
			return false
		}
	}
	if (leftQuorum == nil) != (rightQuorum == nil) {
		return false
	}
	if leftQuorum == nil {
		return true
	}
	if (leftQuorum.Rat == nil) != (rightQuorum.Rat == nil) {
		return false
	}
	if leftQuorum.Rat == nil {
		return true
	}
	return leftQuorum.Cmp(rightQuorum.Rat) == 0
}

// committeeMemberKeys renders each member as a sortable key and returns
// them ordered, so the comparison does not depend on the order the CBOR
// member map was decoded in.
func committeeMemberKeys(members []ParsedCommitteeMember) []string {
	keys := make([]string, 0, len(members))
	for _, member := range members {
		keys = append(keys, committeeMemberKey(member))
	}
	sort.Strings(keys)
	return keys
}

func committeeMemberKey(member ParsedCommitteeMember) string {
	return fmt.Sprintf(
		"%d:%x:%d",
		member.ColdCredential.Type,
		member.ColdCredential.Hash,
		member.ExpiresEpoch,
	)
}

func persistImportedCommitteeCertificates(
	store ImportLedgerDB,
	certState *ParsedCertState,
	slot uint64,
	txn ledgerdb.Txn,
) error {
	if certState == nil ||
		(len(certState.CommitteeHotKeys) == 0 && len(certState.CommitteeResignations) == 0) {
		return nil
	}
	certs := make([]lcommon.Certificate, 0,
		len(certState.CommitteeHotKeys)+len(certState.CommitteeResignations))
	for _, authorization := range certState.CommitteeHotKeys {
		cold, hot := authorization.Cold, authorization.Hot
		if len(cold.Hash) != 28 || len(hot.Hash) != 28 {
			return errors.New(
				"committee authorization credentials must be 28 bytes",
			)
		}
		var coldHash, hotHash lcommon.Blake2b224
		copy(coldHash[:], cold.Hash)
		copy(hotHash[:], hot.Hash)
		certs = append(certs, &lcommon.AuthCommitteeHotCertificate{
			CertType: uint(lcommon.CertificateTypeAuthCommitteeHot),
			ColdCredential: lcommon.Credential{
				CredType: uint(cold.Type), Credential: coldHash,
			},
			HotCredential: lcommon.Credential{
				CredType: uint(hot.Type), Credential: hotHash,
			},
		})
	}
	for _, cold := range certState.CommitteeResignations {
		if len(cold.Hash) != 28 {
			return errors.New(
				"committee resignation credential must be 28 bytes",
			)
		}
		var coldHash lcommon.Blake2b224
		copy(coldHash[:], cold.Hash)
		cert := &lcommon.ResignCommitteeColdCertificate{
			CertType: uint(lcommon.CertificateTypeResignCommitteeCold),
			ColdCredential: lcommon.Credential{
				CredType: uint(cold.Type), Credential: coldHash,
			},
		}
		if anchor, ok := certState.CommitteeResignationAnchors[committeeCredentialKey(cold)]; ok {
			cert.Anchor = &lcommon.GovAnchor{Url: anchor.URL}
			copy(cert.Anchor.DataHash[:], anchor.Hash)
		}
		certs = append(certs, cert)
	}
	slotBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(slotBytes, slot)
	seed := append([]byte("mithril-committee"), slotBytes...)
	// Transaction identities on Cardano are Blake2b-256. A SHA-256 digest here
	// would hand consumers a hash that cannot be a transaction id.
	hash := lcommon.Blake2b256Hash(seed)
	tx := importedCommitteeTransaction{hash: hash, certs: certs}
	return store.ImportCertificates(
		&tx, ocommon.Point{Slot: slot, Hash: hash[:]}, txn,
	)
}

func ratifiedGovActionIdSet(
	ids []ParsedGovActionId,
) map[string]struct{} {
	if ids == nil {
		return nil
	}
	result := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		result[govActionIdKey(id.TxHash, id.ActionIndex)] = struct{}{}
	}
	return result
}

func importedEnactedUpdateCommitteeIds(
	govState *ParsedGovState,
	epoch uint64,
) (map[string]struct{}, error) {
	result := make(map[string]struct{})
	for _, id := range govState.RatifiedGovActionIds {
		if !id.ActionTypeSet || id.ActionType != govActionTypeUpdateCommittee {
			continue
		}
		if id.ExpiresAfter >= epoch {
			continue
		}
		matched := false
		for _, prop := range govState.Proposals {
			if !bytes.Equal(prop.TxHash, id.TxHash) ||
				prop.ActionIndex != id.ActionIndex {
				continue
			}
			matched = true
			if prop.ActionType != govActionTypeUpdateCommittee {
				return nil, fmt.Errorf(
					"rsEnacted UpdateCommittee %s#%d disagrees with proposal action type %d",
					hex.EncodeToString(id.TxHash), id.ActionIndex, prop.ActionType,
				)
			}
			if prop.ExpiresAfter != id.ExpiresAfter {
				return nil, fmt.Errorf(
					"rsEnacted UpdateCommittee %s#%d expires after epoch %d but proposal expires after %d",
					hex.EncodeToString(id.TxHash), id.ActionIndex,
					id.ExpiresAfter, prop.ExpiresAfter,
				)
			}
			result[govActionIdKey(id.TxHash, id.ActionIndex)] = struct{}{}
			break
		}
		if !matched {
			return nil, fmt.Errorf(
				"expired rsEnacted UpdateCommittee %s#%d is missing from imported proposals",
				hex.EncodeToString(id.TxHash), id.ActionIndex,
			)
		}
	}
	if len(result) == 0 {
		return result, nil
	}
	for _, id := range govState.RatifiedGovActionIds {
		if !id.ActionTypeSet ||
			(id.ActionType != govActionTypeUpdateCommittee &&
				id.ActionType != govActionTypeNoConfidence) {
			continue
		}
		if _, selected := result[govActionIdKey(id.TxHash, id.ActionIndex)]; !selected {
			return nil, fmt.Errorf(
				"expired UpdateCommittee import is ambiguous with rsEnacted committee action %s#%d (type %d)",
				hex.EncodeToString(id.TxHash), id.ActionIndex, id.ActionType,
			)
		}
	}
	return result, nil
}

func govActionIdKey(txHash []byte, actionIdx uint32) string {
	return fmt.Sprintf("%s#%d", hex.EncodeToString(txHash), actionIdx)
}

// boundaryVoteValues indexes the votes of the DRep pulser's epoch-start
// snapshot by proposal and voter.
func boundaryVoteValues(
	proposals []ParsedGovProposal,
) map[string]map[string]ParsedGovVote {
	out := make(map[string]map[string]ParsedGovVote, len(proposals))
	for _, prop := range proposals {
		votes := make(map[string]ParsedGovVote, len(prop.Votes))
		for _, vote := range prop.Votes {
			votes[govVoterKey(vote)] = vote
		}
		out[govActionIdKey(prop.TxHash, prop.ActionIndex)] = votes
	}
	return out
}

func govVoterKey(vote ParsedGovVote) string {
	return string(
		append([]byte{vote.VoterType, vote.CredentialTag}, vote.Credential...),
	)
}

// importGovernanceVotes writes a proposal's votes. The snapshot does not say
// when a vote was cast, only whether the epoch-start snapshot of the DRep
// pulser already held it. A vote held there with the same value took effect
// before the epoch began and is dated with the proposal; any other was cast
// or changed within the epoch and is dated at the epoch's start, so a read of
// the votes as the epoch began does not take its value for the boundary's. A
// vote the epoch-start snapshot holds that the proposal no longer does was
// removed within the epoch, by its DRep's deregistration, and is written as
// deleted at the epoch's start.
//
// A catch-up import finds the votes an earlier import or sync stored. One
// that neither the proposal nor the epoch-start snapshot holds was removed
// before the snapshot's tip. Dated before the epoch began, it was already
// gone from the epoch-start snapshot, so it is deleted at the last slot
// before the epoch: a vote deleted at the epoch's first slot was still held
// at its start. Dated within the epoch, it is deleted at the tip.
func importGovernanceVotes(
	ctx context.Context,
	store ImportLedgerDB,
	txn ledgerdb.Txn,
	proposal *models.GovernanceProposal,
	votes []ParsedGovVote,
	atBoundary map[string]ParsedGovVote,
	epochStartSlot uint64,
	tipSlot uint64,
) error {
	stored, err := store.GetGovernanceVotes(ctx, proposal.ID, txn)
	if err != nil {
		return fmt.Errorf("reading stored governance votes: %w", err)
	}
	write := func(vote ParsedGovVote, added, updated uint64, deleted *uint64) error {
		if err := store.SetGovernanceVote(ctx, &models.GovernanceVote{
			ProposalID:         proposal.ID,
			VoterType:          vote.VoterType,
			VoterCredentialTag: vote.CredentialTag,
			VoterCredential:    append([]byte(nil), vote.Credential...),
			Vote:               vote.Vote,
			AddedSlot:          added,
			VoteUpdatedSlot:    &updated,
			DeletedSlot:        deleted,
		}, txn); err != nil {
			return fmt.Errorf("importing governance vote: %w", err)
		}
		return nil
	}
	current := make(map[string]struct{}, len(votes))
	for _, vote := range votes {
		key := govVoterKey(vote)
		current[key] = struct{}{}
		added, updated := epochStartSlot, epochStartSlot
		if prev, ok := atBoundary[key]; ok {
			added = proposal.AddedSlot
			if prev.Vote == vote.Vote {
				updated = added
			}
		}
		if err := write(vote, added, updated, nil); err != nil {
			return err
		}
	}
	for _, key := range slices.Sorted(maps.Keys(atBoundary)) {
		if _, ok := current[key]; ok {
			continue
		}
		vote := atBoundary[key]
		deleted := epochStartSlot
		err := write(vote, proposal.AddedSlot, proposal.AddedSlot, &deleted)
		if err != nil {
			return err
		}
	}
	for _, prev := range stored {
		key := govVoterKey(ParsedGovVote{
			VoterType:     prev.VoterType,
			CredentialTag: prev.VoterCredentialTag,
			Credential:    prev.VoterCredential,
		})
		if _, ok := current[key]; ok {
			continue
		}
		if _, ok := atBoundary[key]; ok {
			continue
		}
		last := prev.AddedSlot
		if prev.VoteUpdatedSlot != nil {
			last = max(last, *prev.VoteUpdatedSlot)
		}
		deleted := max(tipSlot, last)
		if last < epochStartSlot {
			deleted = epochStartSlot - 1
		}
		removed := *prev
		removed.DeletedSlot = &deleted
		if err := store.SetGovernanceVote(ctx, &removed, txn); err != nil {
			return fmt.Errorf("removing governance vote: %w", err)
		}
	}
	return nil
}

// seedPrevGovActionIds writes synthetic enacted GovernanceProposal
// rows for each per-purpose root recorded in the snapshot's
// cgsPrevGovActionIds. These rows do not represent the full
// proposal payload (anchor, deposit, return address are placeholders)
// — they exist solely so GetLastEnactedGovernanceProposal returns a
// non-nil root for the purpose, allowing chained children whose
// parent is the on-chain enacted action to pass validateParentChain.
//
// AddedSlot is set to 0 so a normal rollback (which deletes rows
// with added_slot > slot) cannot remove the seeded root. The
// Mithril trust boundary blocks rollbacks past the snapshot anyway,
// but slot 0 is a defense-in-depth choice.
//
// EnactedSlot/EnactedEpoch are set to the snapshot's current epoch
// anchor so a later real enactment (which writes its own row with
// a higher enacted slot/epoch) sorts above this synthetic row in
// GetLastEnactedGovernanceProposal's ORDER BY.
func seedPrevGovActionIds(
	ctx context.Context,
	cfg ImportConfig,
	store ImportLedgerDB,
	govState *ParsedGovState,
	currentEpochSlot uint64,
) (int, error) {
	prev := govState.PrevGovActionIds
	if prev == nil {
		return 0, nil
	}

	// Committee root action_type heuristic: when the committee is
	// absent (no members and no quorum), the most recent enacted
	// committee-purpose action was a NoConfidence; otherwise an
	// UpdateCommittee. The action_type matters because epoch.go
	// reads committeeNoConfidenceState off the committee root to
	// pick CommitteeNoConfidence vs CommitteeNormal thresholds.
	committeeNoConfidence := len(govState.Committee) == 0 &&
		govState.CommitteeQuorum == nil

	type seed struct {
		id         *ParsedGovActionId
		actionType uint8
	}
	seeds := []seed{
		{
			id:         prev.PParamUpdate,
			actionType: govActionTypeParameterChange,
		},
		{
			id:         prev.HardFork,
			actionType: govActionTypeHardForkInitiation,
		},
		{
			id:         prev.Committee,
			actionType: committeeRootActionType(committeeNoConfidence),
		},
		{
			id:         prev.Constitution,
			actionType: govActionTypeNewConstitution,
		},
	}

	txn := cfg.LedgerDB.Begin(ctx, true)
	defer txn.Release()
	metaTxn := txn

	count := 0
	for _, s := range seeds {
		if s.id == nil {
			continue
		}
		// Defense-in-depth: an active proposal with the same
		// (txHash, actionIndex) would collide with the unique
		// index. Active proposals are pre-enactment, so a row
		// matching a root cannot exist; skip if it does to avoid
		// clobbering the live row's anchor/deposit data.
		existing, err := store.GetGovernanceProposal(ctx, s.id.TxHash, s.id.ActionIndex, metaTxn)
		if err != nil && !errors.Is(
			err, models.ErrGovernanceProposalNotFound,
		) {
			return count, fmt.Errorf(
				"checking existing proposal for root %s#%d: %w",
				hex.EncodeToString(s.id.TxHash),
				s.id.ActionIndex,
				err,
			)
		}
		if existing != nil {
			cfg.Logger.Warn(
				"per-purpose root already exists in proposals; skipping seed",
				"component", "ledgerstate",
				"tx_hash", hex.EncodeToString(s.id.TxHash),
				"action_index", s.id.ActionIndex,
				"existing_action_type", existing.ActionType,
			)
			continue
		}

		enactedEpoch := cfg.State.Epoch
		enactedSlot := currentEpochSlot
		row := &models.GovernanceProposal{
			TxHash:        s.id.TxHash,
			ActionIndex:   s.id.ActionIndex,
			ActionType:    s.actionType,
			ProposedEpoch: 0,
			ExpiresEpoch:  0,
			EnactedEpoch:  &enactedEpoch,
			EnactedSlot:   &enactedSlot,
			Deposit:       0,
			ReturnAddress: make([]byte, 29),
			AnchorURL:     "",
			AnchorHash:    make([]byte, 32),
			AddedSlot:     0,
		}
		if err := store.SetGovernanceProposal(ctx, row, metaTxn); err != nil {
			return count, fmt.Errorf(
				"seeding root %s#%d (action_type %d): %w",
				hex.EncodeToString(s.id.TxHash),
				s.id.ActionIndex,
				s.actionType,
				err,
			)
		}
		count++
	}

	if count == 0 {
		return 0, nil
	}
	if err := txn.Commit(); err != nil {
		return count, fmt.Errorf(
			"committing seeded roots: %w", err,
		)
	}
	return count, nil
}

// verifyPrevGovActionIdsSeeded fails unless every non-null per-purpose
// root in the snapshot is an enacted governance_proposal row that the tally
// resolves as that purpose's current root. Without it a skipped seed, or an
// enacted row left above the snapshot that outranks the seed, is only
// visible later as chained proposals that never ratify.
func verifyPrevGovActionIdsSeeded(
	ctx context.Context,
	cfg ImportConfig,
	store ImportLedgerDB,
	prev *ParsedPrevGovActionIds,
) error {
	roots := []struct {
		purpose     string
		id          *ParsedGovActionId
		actionTypes []uint8
	}{
		{
			"parameter-change", prev.PParamUpdate,
			[]uint8{govActionTypeParameterChange},
		},
		{
			"hard-fork", prev.HardFork,
			[]uint8{govActionTypeHardForkInitiation},
		},
		{
			"committee", prev.Committee,
			[]uint8{
				govActionTypeNoConfidence,
				govActionTypeUpdateCommittee,
			},
		},
		{
			"constitution", prev.Constitution,
			[]uint8{govActionTypeNewConstitution},
		},
	}
	txn := cfg.LedgerDB.Begin(ctx, false)
	defer txn.Release()
	for _, r := range roots {
		if r.id == nil {
			continue
		}
		row, err := store.GetGovernanceProposal(ctx, r.id.TxHash, r.id.ActionIndex, txn)
		if err != nil && !errors.Is(
			err, models.ErrGovernanceProposalNotFound,
		) {
			return fmt.Errorf(
				"looking up %s root %s#%d: %w",
				r.purpose,
				hex.EncodeToString(r.id.TxHash),
				r.id.ActionIndex,
				err,
			)
		}
		if row == nil || row.EnactedEpoch == nil {
			return fmt.Errorf(
				"%s root %s#%d is not an enacted governance proposal",
				r.purpose,
				hex.EncodeToString(r.id.TxHash),
				r.id.ActionIndex,
			)
		}
		current, err := store.GetLastEnactedGovernanceProposal(ctx, r.actionTypes, txn)
		if err != nil {
			return fmt.Errorf(
				"resolving current %s root: %w", r.purpose, err,
			)
		}
		if current == nil ||
			!bytes.Equal(current.TxHash, r.id.TxHash) ||
			current.ActionIndex != r.id.ActionIndex {
			return fmt.Errorf(
				"%s root %s#%d does not resolve as the current root",
				r.purpose,
				hex.EncodeToString(r.id.TxHash),
				r.id.ActionIndex,
			)
		}
	}
	return nil
}

// findRatifiedHFICandidate returns the unique active HFI proposal whose
// parent equals the snapshot's per-purpose HardFork root, or nil if no
// such proposal exists or more than one matches.
//
// The snapshot's PrevGovActionIds.HardFork is the action ID of the most
// recently enacted HFI before the snapshot. An active proposal whose
// parent equals that root is the next link in the chain — by canon's
// ratify ordering, when more than one such candidate exists at most one
// can be canonically ratified per epoch boundary (priority ties broken
// by submission order/IDs), and we cannot tell which without parsing
// cgsDRepPulsingState. Returning nil in the ambiguous case preserves
// correctness at the cost of a 1-epoch enactment lag for that boundary.
func findRatifiedHFICandidate(
	govState *ParsedGovState,
) *ParsedGovProposal {
	if govState == nil ||
		govState.PrevGovActionIds == nil ||
		govState.PrevGovActionIds.HardFork == nil {
		return nil
	}
	root := govState.PrevGovActionIds.HardFork
	var candidate *ParsedGovProposal
	matches := 0
	for i := range govState.Proposals {
		p := &govState.Proposals[i]
		if p.ActionType != govActionTypeHardForkInitiation {
			continue
		}
		if p.ParentTxHash == nil || p.ParentActionIdx == nil {
			continue
		}
		if !bytes.Equal(p.ParentTxHash, root.TxHash) {
			continue
		}
		if *p.ParentActionIdx != root.ActionIndex {
			continue
		}
		matches++
		candidate = p
	}
	if matches != 1 || candidate == nil {
		return nil
	}
	// An authoritative expired verdict must not become a ratification
	// merely because the legacy parent-chain heuristic has one candidate.
	for _, expired := range govState.ExpiredGovActionIds {
		if bytes.Equal(candidate.TxHash, expired.TxHash) &&
			candidate.ActionIndex == expired.ActionIndex {
			return nil
		}
	}
	return candidate
}

func committeeRootActionType(noConfidence bool) uint8 {
	if noConfidence {
		return govActionTypeNoConfidence
	}
	return govActionTypeUpdateCommittee
}

// Action type discriminators used when seeding synthetic per-purpose
// chain roots. Kept as untyped uint8 constants so this file does not
// need to depend on the gouroboros lcommon package — these match the
// CIP-1694 GovActionType wire values.
const (
	govActionTypeParameterChange     uint8 = 0
	govActionTypeHardForkInitiation  uint8 = 1
	govActionTypeTreasuryWithdrawals uint8 = 2
	govActionTypeNoConfidence        uint8 = 3
	govActionTypeUpdateCommittee     uint8 = 4
	govActionTypeNewConstitution     uint8 = 5
)

func snapshotEpochAnchorSlot(
	cfg ImportConfig,
	epoch uint64,
) uint64 {
	if cfg.State == nil {
		return 0
	}
	if len(cfg.State.EraBounds) > 0 &&
		epoch < cfg.State.EraBounds[0].Epoch {
		logSnapshotEpochAnchorFallback(
			cfg,
			epoch,
			"epoch precedes first era bound",
			nil,
		)
		return 0
	}
	for eraIndex, bound := range slices.Backward(cfg.State.EraBounds) {
		if epoch < bound.Epoch {
			continue
		}
		return snapshotEpochAnchorSlotFromBound(
			cfg,
			epoch,
			uint(eraIndex), //nolint:gosec // era index fits in uint
			bound.Epoch,
			bound.Slot,
		)
	}
	if epoch < cfg.State.EraBoundEpoch {
		logSnapshotEpochAnchorFallback(
			cfg,
			epoch,
			"era bounds unavailable; using single-bound fallback",
			nil,
		)
	}
	return snapshotEpochAnchorSlotFromBound(
		cfg,
		epoch,
		uint(cfg.State.EraIndex), //nolint:gosec // era ID fits in uint
		cfg.State.EraBoundEpoch,
		cfg.State.EraBoundSlot,
	)
}

func snapshotEpochAnchorSlotFromBound(
	cfg ImportConfig,
	epoch uint64,
	eraIndex uint,
	boundEpoch uint64,
	boundSlot uint64,
) uint64 {
	if epoch < boundEpoch {
		return boundSlot
	}
	if cfg.EpochLength == nil {
		logSnapshotEpochAnchorFallback(
			cfg,
			epoch,
			"epoch length unavailable (EpochLength is nil)",
			nil,
		)
		return boundSlot
	}
	_, epochLength, err := cfg.EpochLength(eraIndex)
	if err != nil {
		logSnapshotEpochAnchorFallback(
			cfg,
			epoch,
			"failed to resolve epoch length",
			err,
		)
		return boundSlot
	}
	if epochLength == 0 {
		logSnapshotEpochAnchorFallback(
			cfg,
			epoch,
			"epoch length is zero",
			nil,
		)
		return boundSlot
	}
	return boundSlot + (epoch-boundEpoch)*uint64(epochLength)
}

func logSnapshotEpochAnchorFallback(
	cfg ImportConfig,
	epoch uint64,
	msg string,
	err error,
) {
	if cfg.State == nil {
		return
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	args := []any{
		"component", "ledgerstate",
		"epoch", epoch,
		"era_bound_epoch", cfg.State.EraBoundEpoch,
	}
	if err != nil {
		args = append(args, "error", err)
	}
	logger.Warn("snapshotEpochAnchorSlot: "+msg, args...)
}
