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

package types

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"strconv"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
)

//nolint:recvcheck
type Rat struct {
	*big.Rat
}

func (r Rat) Value() (driver.Value, error) {
	if r.Rat == nil {
		return "", nil
	}
	return r.String(), nil
}

func (r *Rat) Scan(val any) error {
	if r.Rat == nil {
		r.Rat = new(big.Rat)
	}
	switch v := val.(type) {
	case nil:
		r.SetInt64(0)
		return nil
	case string:
		if v == "" {
			r.SetInt64(0)
			return nil
		}
		if _, ok := r.SetString(v); !ok {
			return fmt.Errorf("failed to set big.Rat value from string: %s", v)
		}
		return nil
	case []byte:
		if len(v) == 0 {
			r.SetInt64(0)
			return nil
		}
		if _, ok := r.SetString(string(v)); !ok {
			return fmt.Errorf("failed to set big.Rat value from string: %s", string(v))
		}
		return nil
	default:
		return fmt.Errorf(
			"value was not expected type, wanted string/[]byte, got %T",
			val,
		)
	}
}

//nolint:recvcheck
type Uint64 uint64

func (u Uint64) Value() (driver.Value, error) {
	return strconv.FormatUint(uint64(u), 10), nil
}

func (u *Uint64) Scan(val any) error {
	switch v := val.(type) {
	case nil:
		*u = 0
		return nil
	case uint64:
		*u = Uint64(v)
		return nil
	case int64:
		if v < 0 {
			return fmt.Errorf("invalid negative value for Uint64: %d", v)
		}
		*u = Uint64(v)
		return nil
	case []byte:
		if len(v) == 0 {
			*u = 0
			return nil
		}
		tmpUint, err := strconv.ParseUint(string(v), 10, 64)
		if err != nil {
			return err
		}
		*u = Uint64(tmpUint)
		return nil
	case string:
		if v == "" {
			*u = 0
			return nil
		}
		tmpUint, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return err
		}
		*u = Uint64(tmpUint)
		return nil
	default:
		return fmt.Errorf(
			"value was not expected type, wanted string/[]byte/uint64/int64, got %T",
			val,
		)
	}
}

// NullableHash is a byte slice that serializes to SQL NULL when empty,
// rather than to an empty blob. It is used for nullable foreign-key columns
// that reference transaction(hash) (e.g. a spend's spender) and are unset
// until the UTxO is spent/referenced.
//
// Without a custom driver.Valuer, an empty/nil []byte can be bound by some
// SQLite drivers as an empty blob instead of SQL NULL. SQLite
// enforces FK constraints against an empty blob (no transaction has an empty
// hash), so such a row fails with SQLITE_CONSTRAINT_FOREIGNKEY (787).
// This affects every UTxO not yet spent/referenced, including all genesis
// UTxOs. Returning a nil driver.Value guarantees SQL NULL on every driver
// version, so the FK is correctly skipped.
//
//nolint:recvcheck
type NullableHash []byte

// Value implements driver.Valuer. An empty (or nil) slice serializes to SQL
// NULL; a non-empty slice serializes to its bytes.
func (h NullableHash) Value() (driver.Value, error) {
	if len(h) == 0 {
		return nil, nil
	}
	return []byte(h), nil
}

// Scan implements sql.Scanner.
func (h *NullableHash) Scan(val any) error {
	switch v := val.(type) {
	case nil:
		*h = nil
		return nil
	case []byte:
		if len(v) == 0 {
			*h = nil
			return nil
		}
		// Copy so we do not retain the driver's buffer.
		*h = append(NullableHash(nil), v...)
		return nil
	case string:
		if v == "" {
			*h = nil
			return nil
		}
		*h = append(NullableHash(nil), v...)
		return nil
	default:
		return fmt.Errorf(
			"value was not expected type, wanted []byte/string, got %T",
			val,
		)
	}
}

// Storage mode constants shared by the metadata plugins.
const (
	// StorageModeCore stores only consensus and chain state data.
	StorageModeCore = "core"
	// StorageModeAPI stores everything needed for API queries.
	StorageModeAPI = "api"
)

// NodeSettings holds immutable node configuration that is persisted on first
// sync and enforced on every subsequent startup.
type NodeSettings struct {
	StorageMode string
	Network     string
}

// ErrBlobKeyNotFound is returned by blob operations when a key is missing
var ErrBlobKeyNotFound = errors.New("blob key not found")

// ErrBlobTooLarge is wrapped by a bounded blob read whose value is larger
// than the caller's limit. It distinguishes a value that exists but was not
// read from a read that failed.
var ErrBlobTooLarge = errors.New("blob object exceeds maximum size")

// ErrHistoryExpired is returned when a block's local CBOR has expired from
// history storage. Callers can use errors.Is(err, ErrHistoryExpired) for
// existence checks. To get the (slot, hash), use errors.As to extract a
// *HistoryExpiredError. Archive-proxy wrappers can intercept this typed
// error and resolve the block from remote history; unwrapped consumers should
// surface the condition as unavailable expired history.
var ErrHistoryExpired = errors.New("history expired")

// HistoryExpiredError is the typed form of ErrHistoryExpired, returned by
// blob plugins when GetBlock or iterator ValueCopy observe an expired block.
// It carries the (slot, hash) so archive-proxy wrappers can resolve it without
// parsing blob keys — the wrapper extracts it via:
//
//	var h *types.HistoryExpiredError
//	if errors.As(err, &h) { fetchFromArchive(h.Slot, h.Hash) }
type HistoryExpiredError struct {
	Slot uint64
	Hash []byte
}

func (e *HistoryExpiredError) Error() string {
	return fmt.Sprintf(
		"%s: slot=%d hash=%s",
		ErrHistoryExpired, e.Slot, hex.EncodeToString(e.Hash),
	)
}

// Unwrap returns ErrHistoryExpired so errors.Is(err, ErrHistoryExpired) keeps
// working for callers that only need to detect the condition.
func (e *HistoryExpiredError) Unwrap() error { return ErrHistoryExpired }

// ErrBlockTombstoned and BlockTombstonedError are retained as aliases for
// older callers. New code should use ErrHistoryExpired and HistoryExpiredError.
var ErrBlockTombstoned = ErrHistoryExpired

type BlockTombstonedError = HistoryExpiredError

// ErrTxnWrongType is returned when a transaction has the wrong type
var ErrTxnWrongType = errors.New("invalid transaction type")

// ErrNilTxn is returned when a nil transaction is provided where a valid transaction is required
var ErrNilTxn = errors.New("nil transaction")

// ErrNoStoreAvailable is returned when no blob or metadata store is available
var ErrNoStoreAvailable = errors.New("no store available")

// ErrBlobStoreUnavailable is returned when blob store cannot be accessed
var ErrBlobStoreUnavailable = errors.New("blob store unavailable")

// ErrNoEpochData is returned when epoch data has not been synced yet for the
// requested slot. Callers should distinguish this from "no active pools" and
// handle it appropriately (e.g., retry after sync progresses).
var ErrNoEpochData = errors.New(
	"no epoch data available for requested slot",
)

// ErrPartialCommit is returned when blob commits but metadata fails,
// leaving the database in an inconsistent state that requires recovery.
var ErrPartialCommit = errors.New(
	"partial commit: blob committed but metadata failed",
)

// ErrUtxoConflict is returned when a UTxO spend fails because the UTxO
// was already consumed by another transaction or restored by a rollback.
// This sentinel error allows callers to distinguish optimistic locking
// conflicts from other errors and retry or reject accordingly.
var ErrUtxoConflict = errors.New("UTxO already spent")

// ErrBatchUtxoOverlayConflict reports a UNIQUE constraint failure while a
// batch UTxO overlay wrote its rows. The overlay writes without conflict
// clauses, so a row it did not expect fails the batch.
var ErrBatchUtxoOverlayConflict = errors.New(
	"batch UTxO overlay write conflict",
)

// ErrUtxoNotFound is returned when a requested UTxO row does not exist.
var ErrUtxoNotFound = errors.New("utxo not found")

// UtxoKey identifies a UTxO row by its transaction id and output
// index. Used as a parameter type for batch UTxO operations across
// the metadata-store interface (e.g. MarkUtxosDeletedAtSlot). The
// fixed-size UtxoRef in database/cbor_cache.go is for in-memory map
// keys; this variable-length form matches the byte slices stored on
// the UTxO row directly.
type UtxoKey struct {
	TxId      []byte
	OutputIdx uint32
}

// BlobItem represents a value returned by an iterator
type BlobItem interface {
	Key() []byte
	ValueCopy(dst []byte) ([]byte, error)
}

// BlobIterator provides key iteration over the blob store.
//
// Important lifecycle constraint: items returned by `Item()` must only be
// accessed while the underlying transaction used to create the iterator is
// still active. Implementations may validate transaction state at access
// time (for example `ValueCopy` may fail if the transaction has been committed
// or rolled back). Typical usage iterates and accesses item values within the
// same transaction scope.
type BlobIterator interface {
	Rewind()
	Seek(prefix []byte)
	Valid() bool
	ValidForPrefix(prefix []byte) bool
	Next()
	Item() BlobItem
	Close()
	Err() error
}

// BlobIteratorOptions configures blob iterator creation
type BlobIteratorOptions struct {
	Prefix  []byte
	Reverse bool
}

// Txn is a simple transaction handle for commit/rollback only.
// Database layer (Txn) coordinates metadata and blob operations separately.
type Txn interface {
	Commit() error
	Rollback() error
}

// ReadReservation is a read-pool connection held on a caller's behalf,
// with the read transaction not yet begun on it. Begin turns it into a
// transaction without touching the pool again; Release returns the
// connection when the caller ends up not beginning one.
type ReadReservation interface {
	// Begin begins the reserved read transaction on the already-held
	// connection. It never waits for the pool, and it takes ownership of
	// the reservation: the returned Txn's Commit/Rollback returns the
	// connection, and Begin releases it itself if the transaction could
	// not be begun. Call it at most once.
	Begin() Txn
	// Release returns an unused reservation to the pool. It is a no-op
	// after Begin, so a caller can defer it unconditionally.
	Release()
}

// ReadReserver is implemented by metadata stores that can separate taking
// a read-pool connection from beginning a transaction on it.
//
// It exists for callers that must begin a read transaction while holding a
// process-wide exclusive lock. Beginning one directly blocks for as long as
// the read pool stays saturated, and a caller holding such a lock across
// that wait blocks every unrelated writer for the same unbounded time. A
// caller reserves first, outside the lock, and begins inside it.
//
// The interface is optional: a store that does not implement it is used
// through Txn/ReadTransaction exactly as before.
type ReadReserver interface {
	ReserveRead(ctx context.Context) (ReadReservation, error)
	// ReadSnapshotLimit is the maximum number of coordinated snapshots that
	// may hold read-pool connections concurrently while leaving capacity for
	// operational reads during rollback. It must be positive.
	ReadSnapshotLimit() int
}

// IrreversibleTxn identifies a transaction whose Rollback cannot undo writes
// already issued to its backing store.
//
// No current implementation reports true: the cloud plugins stage mutations and
// apply them only in Commit, so their Rollback discards staged work with no
// backing-store I/O. Callers must not infer "the store was mutated" from a
// failed transaction; check errors.Is(err, ErrPartialCommit) instead, which is
// the only case where a commit left the store partially applied.
type IrreversibleTxn interface {
	Txn
	RollbackIsNoop() bool
}

// MetadataBatchAccumulator is an opaque plugin-owned accumulator used by
// metadata stores that support batched transaction ingestion. Rows it holds
// are written by FlushBatch in the caller's transaction; Reset discards them,
// and a caller that rolls back that transaction must call it.
type MetadataBatchAccumulator interface {
	Reset()
}

// PreparedTransactionRows is the row content a metadata store derived from
// one transaction and its block's CBOR offsets, without reading stored state,
// ahead of the write transaction that applies it.
// EstimatedSizeBytes approximates the memory it holds.
type PreparedTransactionRows interface {
	EstimatedSizeBytes() int64
}

// PreparedRowsSetter is implemented by batch accumulators that take the rows
// prepared for the next transaction they apply. The accumulator uses them
// only for that transaction, and only where its own derivation would produce
// the same rows; nil clears them.
type PreparedRowsSetter interface {
	SetPreparedRows(PreparedTransactionRows)
}

// BlockMetadata contains metadata for a block stored in blob.
// IMPORTANT: Field order must remain [ID, Type, Height, PrevHash] because
// cbor.StructAsArray encodes/decodes by position. Changing the order would
// break deserialization of existing stored data.
type BlockMetadata struct {
	cbor.StructAsArray
	ID       uint64
	Type     uint
	Height   uint64
	PrevHash []byte
}

// BlockMetadataBinaryMagic is the four-byte prefix identifying the compact
// binary encoding of BlockMetadata. The badger plugin writes that encoding
// instead of CBOR when compact block metadata is enabled (run mode "serve"
// or "leios" with storage mode "core"), so the value stored at a block's
// BlockBlobMetadataKey is one of two encodings depending on how the node
// was configured when the block was written. Anything reading that key
// directly has to accept both: use UnmarshalBlockMetadata rather than
// decoding it as CBOR. The bytes "DBM1" cannot begin a CBOR-encoded
// BlockMetadata, which starts with an array header byte, so the two are
// unambiguous.
var BlockMetadataBinaryMagic = [4]byte{'D', 'B', 'M', '1'}

// BlockMetadataBinaryHeaderLen is the fixed part of the compact encoding:
// the magic, then ID, type, and height as big-endian uint64s, then the
// previous-hash length as a big-endian uint32.
const BlockMetadataBinaryHeaderLen = 32

// BlockMetadataPrevHashMaxLen bounds the previous-hash field of the
// compact encoding, whose length prefix must stay within a block hash.
const BlockMetadataPrevHashMaxLen = 32

// BlockMetadataBinarySize returns the length MarshalBlockMetadataInto
// needs for metadata carrying the given previous hash.
func BlockMetadataBinarySize(prevHash []byte) int {
	return BlockMetadataBinaryHeaderLen + len(prevHash)
}

// MarshalBlockMetadataInto writes the compact binary encoding of metadata
// into dst, which must be exactly BlockMetadataBinarySize long. Writing
// into a caller-supplied buffer lets the blob plugin pack the metadata
// value into the same allocation as the keys it writes alongside it.
func MarshalBlockMetadataInto(dst []byte, metadata BlockMetadata) error {
	prevHashLen := len(metadata.PrevHash)
	if prevHashLen > BlockMetadataPrevHashMaxLen {
		return fmt.Errorf(
			"invalid block metadata prev hash length: %d",
			prevHashLen,
		)
	}
	if len(dst) != BlockMetadataBinarySize(metadata.PrevHash) {
		return fmt.Errorf(
			"invalid block metadata buffer length: got %d, want %d",
			len(dst),
			BlockMetadataBinarySize(metadata.PrevHash),
		)
	}
	copy(dst[:4], BlockMetadataBinaryMagic[:])
	binary.BigEndian.PutUint64(dst[4:12], metadata.ID)
	binary.BigEndian.PutUint64(dst[12:20], uint64(metadata.Type))
	binary.BigEndian.PutUint64(dst[20:28], metadata.Height)
	binary.BigEndian.PutUint32(dst[28:32], uint32(prevHashLen))
	copy(dst[32:], metadata.PrevHash)
	return nil
}

// UnmarshalBlockMetadata decodes a block metadata value in either
// encoding, dispatching on BlockMetadataBinaryMagic and falling back to
// CBOR. This is the only supported way to read the value at a
// BlockBlobMetadataKey, since which encoding is there depends on the
// writing node's configuration rather than on the plugin being read.
func UnmarshalBlockMetadata(data []byte) (BlockMetadata, error) {
	if len(data) >= BlockMetadataBinaryHeaderLen &&
		bytes.Equal(data[:4], BlockMetadataBinaryMagic[:]) {
		prevHashLen := binary.BigEndian.Uint32(data[28:32])
		// The same bound the encoder enforces. A value carrying a longer
		// previous hash is one MarshalBlockMetadataInto could not have
		// written, so it is corrupt rather than merely unexpected, and
		// decoding it would propagate an impossible block record instead
		// of reporting the damage.
		if prevHashLen > BlockMetadataPrevHashMaxLen {
			return BlockMetadata{}, fmt.Errorf(
				"invalid block metadata prev hash length: got %d, max %d",
				prevHashLen,
				BlockMetadataPrevHashMaxLen,
			)
		}
		expectedLen := BlockMetadataBinaryHeaderLen + int(prevHashLen)
		if len(data) != expectedLen {
			return BlockMetadata{}, fmt.Errorf(
				"invalid block metadata length: got %d, want %d",
				len(data),
				expectedLen,
			)
		}
		prevHash := make([]byte, prevHashLen)
		copy(prevHash, data[BlockMetadataBinaryHeaderLen:])
		return BlockMetadata{
			ID:       binary.BigEndian.Uint64(data[4:12]),
			Type:     uint(binary.BigEndian.Uint64(data[12:20])),
			Height:   binary.BigEndian.Uint64(data[20:28]),
			PrevHash: prevHash,
		}, nil
	}
	var metadata BlockMetadata
	if _, err := cbor.Decode(data, &metadata); err != nil {
		return BlockMetadata{}, err
	}
	return metadata, nil
}

// SignedURL is a url that has been pre-signed and has an expiration time
type SignedURL struct {
	URL     url.URL
	Expires time.Time
}

// BlockTombstoneMagic is the four-byte prefix that identifies an expired
// history marker stored at a block's bp key. The bytes "DBT1" do not appear
// at the start of any valid Cardano block CBOR (blocks begin with a CBOR
// array header byte such as 0x82/0x83), so detection is unambiguous.
var BlockTombstoneMagic = [4]byte{'D', 'B', 'T', '1'}

// BlockTombstone returns a fresh copy of the tombstone marker that
// replaces a block's CBOR when the block has expired from local history.
// The marker carries no embedded (slot, hash) — the bp key already does,
// and surfacing the typed HistoryExpiredError is the responsibility of
// each blob plugin (which knows its own key format).
func BlockTombstone() []byte {
	out := make([]byte, len(BlockTombstoneMagic))
	copy(out, BlockTombstoneMagic[:])
	return out
}

// IsBlockTombstone reports whether the given bytes are a tombstone
// marker. Tested by prefix so any payload starting with the magic is
// treated as a tombstone — a partial or unexpectedly extended marker
// must never be misread as block CBOR.
func IsBlockTombstone(data []byte) bool {
	return bytes.HasPrefix(data, BlockTombstoneMagic[:])
}

// TxLocation is where the ledger applied a transaction: the block, the
// transaction's position in it, its era and its phase-2 validity. A Leios
// closure transaction is located by the ranking block that certified its
// endorser block.
type TxLocation struct {
	BlockHash  []byte
	Slot       uint64
	BlockIndex uint32
	Type       uint8
	Valid      bool
}

// TxIndexSource serves applied transactions for a database whose metadata
// store keeps no transaction rows, because the LedgerDB holds the
// transaction index. txn is the metadata transaction the caller is working
// in; the source answers as that transaction sees the index. txn may be nil.
type TxIndexSource interface {
	// TxHashesAfterSlot returns the hash of every transaction applied after
	// slot.
	TxHashesAfterSlot(txn Txn, slot uint64) ([][]byte, error)
	// TxLocation returns where the transaction with hash was applied, and
	// false when the ledger has applied none.
	TxLocation(txn Txn, hash []byte) (TxLocation, bool, error)
}

// LiveUtxoSource resolves live outputs for a metadata store that keeps no
// utxo rows, because the ledger holds the live UTxO set elsewhere. txn is the
// metadata transaction the store is writing in; the source answers as that
// transaction sees the live set, including outputs the transaction created.
type LiveUtxoSource interface {
	LiveUtxoCbor(txn Txn, txID []byte, index uint32) ([]byte, bool, error)
	// LiveUtxoStake returns the lovelace in live outputs whose address names
	// the stake credential (credentialTag, stakingKey), classified as utxo
	// rows classify outputs, as txn sees the live set. txn may be nil.
	LiveUtxoStake(
		txn Txn,
		credentialTag uint8,
		stakingKey []byte,
	) (uint64, error)
	// LivePointerStakes returns the lovelace in live outputs at pointer
	// addresses, per certificate position named, as txn sees the live set.
	// txn may be nil.
	LivePointerStakes(txn Txn) ([]PointerStake, error)
	// EachLiveUtxoStake calls fn for every stake credential with lovelace in
	// live outputs as LiveUtxoStake counts it, as txn sees the live set.
	// txn may be nil.
	EachLiveUtxoStake(
		txn Txn,
		fn func(credentialTag uint8, stakingKey []byte, lovelace uint64) error,
	) error
}

// LiveOutputReader is the read-only lookup of a live output's full CBOR in
// the ledger's live UTxO set. The IndexerDB reads through it to answer for an
// active output whose block history has expired.
type LiveOutputReader interface {
	// LiveUtxoCbor returns the CBOR of the live output at (txID, index), and
	// false when the output is not live. txn may be nil.
	LiveUtxoCbor(txn Txn, txID []byte, index uint32) ([]byte, bool, error)
}

// PointerStake is the lovelace in live outputs at pointer addresses naming
// the certificate at (Slot, TxIndex, CertIndex).
type PointerStake struct {
	Slot      uint64
	TxIndex   uint64
	CertIndex uint64
	Lovelace  uint64
}
