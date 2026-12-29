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
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"strings"

	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// Sentinel errors for UtxoWithOrderingQuery validation.
var (
	ErrNilUtxoWithOrderingQuery = errors.New(
		"nil UtxoWithOrderingQuery",
	)
	ErrNilUtxoHistoryQuery      = errors.New("nil UtxoHistoryQuery")
	ErrInvalidUtxoHistoryStatus = errors.New(
		"invalid UTxO history status",
	)
	ErrEmptyAssetPolicyID       = errors.New("empty asset policy id")
	ErrEmptyUtxoAddressPattern  = errors.New("empty UTxO address pattern")
	ErrExactAddressRequiresCbor = errors.New(
		"exact address matching requires output CBOR",
	)
	ErrOutputFilterRequiresPage = errors.New(
		"an output filter requires a bounded page scan",
	)
	ErrOffsetKeysetUnsupported = errors.New(
		"keyset pagination (After) does not support Offset",
	)
	ErrOffsetRequiresCoarseMatch = errors.New(
		"offset requires address patterns that do not need exact-address CBOR filtering",
	)
	ErrTooManyUtxoResults = errors.New(
		"utxo query exceeded the requested maxResults bound",
	)
)

// ErrExactAddressIndexIncomplete reports a read that matches exact addresses
// through the API-mode utxo_address index while that index does not cover
// every output: outside API storage mode, which never writes it, or before
// its startup backfill has finished. Exact identity is then available only
// from output CBOR.
var ErrExactAddressIndexIncomplete = errors.New(
	"exact address index is incomplete",
)

// UtxoAddressPattern carries explicit address-match intent through the shared
// query API. Fields within one pattern are ANDed; multiple patterns are ORed.
// ExactAddress is the complete serialized address, while PaymentPart and
// DelegationPart deliberately match credentials across address forms.
//
// PaymentScript, when set alongside PaymentPart, restricts the match to
// script (true) or key (false) payment credentials. Key and script hashes
// share one 28-byte namespace, so a bare credential lookup needs it to keep
// the two apart.
//
// DelegationTag, when set alongside DelegationPart, restricts the match to a
// key (0) or script (1) stake credential, the utxo credential_tag. A stake
// account is one credential of one kind, so an account lookup sets it to
// keep a key account from matching a script account with the same hash.
type UtxoAddressPattern struct {
	ExactAddress   []byte
	PaymentPart    []byte
	DelegationPart []byte
	PaymentScript  *bool
	DelegationTag  *uint8
}

// ExactUtxoAddressPattern builds an exact pattern from a decoded address.
func ExactUtxoAddressPattern(addr ledger.Address) (UtxoAddressPattern, error) {
	addrBytes, err := addr.Bytes()
	if err != nil {
		return UtxoAddressPattern{}, fmt.Errorf("encode exact address: %w", err)
	}
	return UtxoAddressPattern{ExactAddress: addrBytes}, nil
}

// UtxoAssetPattern names the native assets an output may hold. An empty
// PolicyID matches every policy and a nil Name every name, so a pattern with
// neither matches any native asset; a non-nil empty Name matches only the
// empty asset name.
type UtxoAssetPattern struct {
	PolicyID []byte
	Name     []byte
}

// RequiresExactAddressFilter reports whether candidate rows must be checked
// against decoded output CBOR after the coarse SQL credential predicate.
func RequiresExactAddressFilter(patterns []UtxoAddressPattern) bool {
	for i := range patterns {
		if len(patterns[i].ExactAddress) > 0 {
			return true
		}
	}
	return false
}

// MatchesUtxoAddressPatterns applies the full address-pattern contract to a
// decoded output address.
func MatchesUtxoAddressPatterns(
	addr ledger.Address,
	patterns []UtxoAddressPattern,
) (bool, error) {
	if len(patterns) == 0 {
		return false, nil
	}
	for i := range patterns {
		if len(patterns[i].ExactAddress) == 0 &&
			len(patterns[i].PaymentPart) == 0 &&
			len(patterns[i].DelegationPart) == 0 {
			return false, ErrEmptyUtxoAddressPattern
		}
	}
	addrBytes, err := addr.Bytes()
	if err != nil {
		return false, fmt.Errorf("encode output address: %w", err)
	}
	for i := range patterns {
		pattern := patterns[i]
		if len(pattern.ExactAddress) > 0 &&
			!bytes.Equal(addrBytes, pattern.ExactAddress) {
			continue
		}
		if len(pattern.PaymentPart) > 0 &&
			!bytes.Equal(addr.PaymentKeyHash().Bytes(), pattern.PaymentPart) {
			continue
		}
		if len(pattern.DelegationPart) > 0 &&
			!bytes.Equal(addr.StakeKeyHash().Bytes(), pattern.DelegationPart) {
			continue
		}
		if len(pattern.DelegationPart) > 0 && pattern.DelegationTag != nil {
			tag, ok := StakeCredentialTagFromAddress(addr)
			if !ok || tag != *pattern.DelegationTag {
				continue
			}
		}
		return true, nil
	}
	return false, nil
}

// CredentialIDSubquery selects the dictionary id of the credential hash bound
// to its placeholder. utxo and address_transaction name their credentials by
// id; the subquery is uncorrelated, so the planner evaluates it once, and a
// hash the dictionary does not hold yields NULL and matches no row.
const CredentialIDSubquery = "(SELECT id FROM credential WHERE hash = ?)" //nolint:gosec // SQL text, not a credential

// AppendUtxoAddressPatternOrBranch appends one coarse SQL branch. Exact
// addresses are narrowed by their stored credentials and later compared by
// complete serialized bytes after CBOR resolution.
func AppendUtxoAddressPatternOrBranch(
	ors *[]string,
	args *[]any,
	pattern UtxoAddressPattern,
) error {
	var ands []string
	var branchArgs []any
	if len(pattern.ExactAddress) > 0 {
		addr, err := lcommon.NewAddressFromBytes(pattern.ExactAddress)
		if err != nil {
			return fmt.Errorf("decode exact address: %w", err)
		}
		var exactOrs []string
		var exactArgs []any
		if err := AppendUtxoAddressOrBranchMode(
			&exactOrs,
			&exactArgs,
			addr,
			UtxoAddressMatchPaymentCred,
		); err != nil {
			return err
		}
		if len(exactOrs) == 0 {
			ands = append(
				ands,
				"(utxo.payment_key_id IS NULL AND utxo.staking_key_id IS NULL)",
			)
		} else {
			ands = append(ands, exactOrs[0])
			branchArgs = append(branchArgs, exactArgs...)
		}
	}
	if len(pattern.PaymentPart) > 0 {
		if len(pattern.PaymentPart) != lcommon.AddressHashSize {
			return fmt.Errorf(
				"payment part length %d, expected %d",
				len(pattern.PaymentPart),
				lcommon.AddressHashSize,
			)
		}
		ands = append(
			ands,
			paymentKeyPredicate(lcommon.NewBlake2b224(pattern.PaymentPart)),
		)
		branchArgs = append(branchArgs, pattern.PaymentPart)
		if pattern.PaymentScript != nil {
			ands = append(ands, "utxo.payment_script = ?")
			branchArgs = append(branchArgs, *pattern.PaymentScript)
		}
	}
	if len(pattern.DelegationPart) > 0 {
		if len(pattern.DelegationPart) != lcommon.AddressHashSize {
			return fmt.Errorf(
				"delegation part length %d, expected %d",
				len(pattern.DelegationPart),
				lcommon.AddressHashSize,
			)
		}
		ands = append(ands, "utxo.staking_key_id = "+CredentialIDSubquery)
		branchArgs = append(branchArgs, pattern.DelegationPart)
		if pattern.DelegationTag != nil {
			ands = append(ands, "utxo.credential_tag = ?")
			branchArgs = append(branchArgs, *pattern.DelegationTag)
		}
	}
	if len(ands) == 0 {
		return ErrEmptyUtxoAddressPattern
	}
	*ors = append(*ors, "("+strings.Join(ands, " AND ")+")")
	*args = append(*args, branchArgs...)
	return nil
}

// IndexedUtxoAddress returns the utxo_address key (rendered address) of
// patterns when they are exactly one bare exact address, the only shape a
// store reads from the address index alone. A single address keeps the read
// one idx_utxo_address_order range already in creation order; several would
// need a sort across ranges and one bind per address. ok is false otherwise.
func IndexedUtxoAddress(
	patterns []UtxoAddressPattern,
) (address []byte, ok bool, err error) {
	if len(patterns) != 1 {
		return nil, false, nil
	}
	p := patterns[0]
	if len(p.ExactAddress) == 0 || len(p.PaymentPart) > 0 ||
		len(p.DelegationPart) > 0 {
		return nil, false, nil
	}
	address, err = renderedUtxoAddress(p.ExactAddress)
	if err != nil {
		return nil, false, err
	}
	return address, true, nil
}

// renderedUtxoAddress is the utxo_address key of a serialized address: the
// rendered form UtxoLedgerToModel stores in Utxo.Address.
func renderedUtxoAddress(exact []byte) ([]byte, error) {
	addr, err := lcommon.NewAddressFromBytes(exact)
	if err != nil {
		return nil, fmt.Errorf("decode exact address: %w", err)
	}
	return []byte(addr.String()), nil
}

// AppendIndexedUtxoAddressPatternOrBranch is AppendUtxoAddressPatternOrBranch
// for a store whose utxo_address index is complete, for a query the address
// index cannot drive alone (see IndexedUtxoAddress): several exact addresses,
// or exact addresses mixed with credential patterns. An exact pattern's branch also
// requires the output's indexed rendered address, so outputs that share only
// its credentials are rejected in SQL instead of after their CBOR is
// resolved.
func AppendIndexedUtxoAddressPatternOrBranch(
	ors *[]string,
	args *[]any,
	pattern UtxoAddressPattern,
) error {
	if len(pattern.ExactAddress) == 0 {
		return AppendUtxoAddressPatternOrBranch(ors, args, pattern)
	}
	rendered, err := renderedUtxoAddress(pattern.ExactAddress)
	if err != nil {
		return err
	}
	var branch []string
	var branchArgs []any
	if err := AppendUtxoAddressPatternOrBranch(
		&branch,
		&branchArgs,
		pattern,
	); err != nil {
		return err
	}
	if len(branch) != 1 {
		return fmt.Errorf(
			"exact address pattern produced %d predicate branches, expected 1",
			len(branch),
		)
	}
	*ors = append(
		*ors,
		"("+branch[0]+" AND EXISTS (SELECT 1 FROM utxo_address"+
			" WHERE utxo_address.utxo_id = utxo.id"+
			" AND utxo_address.address_id ="+
			" (SELECT id FROM address WHERE address = ?)))",
	)
	*args = append(append(*args, branchArgs...), rendered)
	return nil
}

// UtxoAddressMatchMode selects how an address matches utxo rows.
type UtxoAddressMatchMode int

const (
	// UtxoAddressMatchExact requests full-address identity. Metadata-only
	// aggregate queries reject this mode because exact identity requires
	// output CBOR; use UtxoAddressPattern through the coordinated Database.
	UtxoAddressMatchExact UtxoAddressMatchMode = iota
	// UtxoAddressMatchPaymentCred aggregates across every address
	// form sharing the payment credential, mirroring Blockfrost's
	// bare-credential (addr_vkh/script) lookups.
	UtxoAddressMatchPaymentCred
)

// AppendUtxoAddressOrBranch appends an OR branch for the given address
// to the ors/args slices. It uses standard anonymous placeholders; the shared
// SQL dialect may rebind them. Payment-only addresses
// use payment-credential matching; see AppendUtxoAddressOrBranchMode
// for exact full-address semantics.
func AppendUtxoAddressOrBranch(
	ors *[]string,
	args *[]any,
	addr ledger.Address,
) error {
	return AppendUtxoAddressOrBranchMode(
		ors, args, addr, UtxoAddressMatchPaymentCred,
	)
}

// AppendUtxoAddressOrBranchMode appends an OR branch for the given
// address with an explicit match mode.
func AppendUtxoAddressOrBranchMode(
	ors *[]string,
	args *[]any,
	addr ledger.Address,
	mode UtxoAddressMatchMode,
) error {
	if mode == UtxoAddressMatchExact {
		return ErrExactAddressRequiresCbor
	}
	zeroHash := lcommon.NewBlake2b224(nil)
	pk := addr.PaymentKeyHash()
	sk := addr.StakeKeyHash()
	hasPayment := HasPaymentCredential(addr)
	hasStake := sk != zeroHash
	paymentScript := PaymentScriptFromAddress(addr)
	switch {
	case hasPayment && hasStake:
		credentialTag, ok := StakeCredentialTagFromAddress(addr)
		if !ok {
			return errors.New("derive stake credential tag from address")
		}
		*ors = append(
			*ors,
			"(utxo.payment_script = ? AND "+paymentKeyPredicate(pk)+
				" AND utxo.credential_tag = ? AND "+
				"utxo.staking_key_id = "+CredentialIDSubquery+")",
		)
		*args = append(
			*args,
			paymentScript,
			pk.Bytes(),
			credentialTag,
			sk.Bytes(),
		)
	case hasPayment:
		*ors = append(
			*ors,
			"(utxo.payment_script = ? AND "+paymentKeyPredicate(pk)+")",
		)
		*args = append(*args, paymentScript, pk.Bytes())
	case hasStake:
		credentialTag, ok := StakeCredentialTagFromAddress(addr)
		if !ok {
			return errors.New("derive stake credential tag from address")
		}
		*ors = append(
			*ors,
			"(utxo.credential_tag = ? AND utxo.staking_key_id = "+
				CredentialIDSubquery+")",
		)
		*args = append(*args, credentialTag, sk.Bytes())
	}
	return nil
}

// paymentKeyPredicate matches utxo.payment_key_id against the credential
// pk. An output whose payment hash is 28 zero bytes may be stored with no
// payment key, as older indexing treated that hash as no credential, so a zero
// pk also matches a NULL payment_key_id; the caller's other conditions still
// bound the match.
func paymentKeyPredicate(pk lcommon.Blake2b224) string {
	if pk == lcommon.NewBlake2b224(nil) {
		return "(utxo.payment_key_id = " + CredentialIDSubquery +
			" OR utxo.payment_key_id IS NULL)"
	}
	return "utxo.payment_key_id = " + CredentialIDSubquery
}

// UtxoSpendState records whether a stored output has been consumed, without
// loading its value, address, or assets.
type UtxoSpendState struct {
	DeletedSlot   uint64
	SpentAtTxHash types.NullableHash
}

// Utxo represents an unspent transaction output
type Utxo struct {
	// TransactionID is the row id of the producing transaction in the
	// transaction table. The store fills it on every row it returns and
	// resolves it from TxId on write when it is nil, so a caller that only
	// knows the hash leaves it unset.
	TransactionID *uint
	// CollateralReturnForTxID is set on the collateral return output, where
	// it equals TransactionID. Unique: a transaction has at most one
	// collateral return output.
	CollateralReturnForTxID *uint
	// BlockIndex is the producing transaction's position in its block when
	// the writer knows it. It is not stored on the row: it lets the address
	// index row take its page position when written instead of by a second
	// statement.
	BlockIndex *uint32 `json:"-"`
	// TxId is the hash of the producing transaction.
	TxId       []byte
	PaymentKey []byte
	// Address is the canonical rendered output address. Metadata stores use
	// its bytes as the exact holder identity and lexical pagination key.
	Address       []byte
	StakingKey    []byte
	CredentialTag uint8
	Assets        []Asset
	Cbor          []byte // This is here for convenience but not represented in the metadata DB
	DatumHash     []byte // Optional datum hash (32 bytes)
	Datum         []byte // Inline datum CBOR, not stored in metadata DB
	// DatumOffset is the stored CBOR offset of Datum. Only
	// GetMidnightCandidates sets it.
	DatumOffset []byte
	// CborOffset is the output's CBOR entry in the IndexerDB: an encoded
	// block offset, or the raw CBOR once the block has expired. A writer sets
	// it and the row is written with it; readers of the row leave it empty.
	CborOffset []byte
	ScriptRef  []byte // Reference script bytes, not stored in metadata DB
	// ReferenceScriptHash is the hash of the script the output carries as a
	// reference script. It is not a utxo column; API storage mode indexes it
	// in utxo_reference_script.
	ReferenceScriptHash []byte
	// SpentAtTxHash is the hash of the transaction that spent the output,
	// empty while it is unspent. utxo_spend stores the spender's row id
	// (SpentAtTxID); readers project the hash. types.NullableHash serializes
	// an empty value to SQL NULL.
	SpentAtTxHash types.NullableHash
	// SpentAtTxID is the transaction row id of the spender. Readers fill it;
	// writers may set either field.
	SpentAtTxID *uint
	ID          uint
	AddedSlot   uint64
	// DeletedSlot is the slot of the output's spend, 0 while it is unspent.
	DeletedSlot uint64
	Amount      types.Uint64
	OutputIdx   uint32
	// PaymentScript is true when the output's payment credential is a
	// script hash (as opposed to a key hash). It is derived from the
	// address type at index time and used to compute the network's
	// script-locked supply (see GetScriptLockedSupply), which the writers of
	// outputs and spend rows keep as a running total.
	PaymentScript bool
	// Pointer is set only for a pointer address (types 4 and 5), which
	// designates a stake registration certificate by position instead of
	// carrying a credential. StakingKey is left empty for such an output
	// because which credential the position resolves to depends on the
	// certificate history at the slot being evaluated, not on the address.
	// See UtxoPointer.
	Pointer *UtxoPointer
}

// UtxoPointer is the certificate position a pointer address names:
// the slot of the block holding the certificate, the transaction's index
// within that block, and the certificate's index within that transaction --
// the ledger's Ptr. It is persisted in utxo_pointer and resolved to a stake
// credential when stake is computed.
type UtxoPointer struct {
	Slot      uint64
	TxIndex   uint64
	CertIndex uint64
}

// UtxoWithOrdering includes UTxO with transaction ordering metadata
type UtxoWithOrdering struct {
	Utxo
	TxSlot       uint64
	TxBlockIndex uint32
}

// UtxoWithHistory includes the chain positions needed to expose a UTxO's
// complete lifecycle. CreatedBlockHash can be empty for snapshot-imported
// UTxOs that have no producing transaction row. SpentBlockHash is empty for
// live outputs.
type UtxoWithHistory struct {
	Utxo
	TxSlot           uint64
	TxBlockIndex     uint32
	CreatedBlockHash []byte
	SpentBlockHash   []byte
}

// UtxoHistoryStatus selects outputs by lifecycle state.
type UtxoHistoryStatus uint8

const (
	// UtxoHistoryStatusAll returns both live and spent outputs.
	UtxoHistoryStatusAll UtxoHistoryStatus = iota
	// UtxoHistoryStatusUnspent returns only live outputs.
	UtxoHistoryStatusUnspent
	// UtxoHistoryStatusSpent returns only spent outputs.
	UtxoHistoryStatusSpent
)

// UtxoHistoryAssetPath is the access path of a FilterByAsset history read
// with MatchAllAddresses. Both paths return the same rows.
type UtxoHistoryAssetPath uint8

const (
	// UtxoHistoryAssetPathUnset lets the store choose the path.
	UtxoHistoryAssetPathUnset UtxoHistoryAssetPath = iota
	// UtxoHistoryAssetPathHoldings reads the asset's holdings first.
	UtxoHistoryAssetPathHoldings
	// UtxoHistoryAssetPathCreationOrder reads outputs in creation order from
	// the cursor.
	UtxoHistoryAssetPathCreationOrder
)

// UtxoHistoryQuery selects historical UTxOs in producing-chain order.
// Created and spent slot bounds are inclusive. A non-nil AssetName matches
// that exact asset name; nil matches every name under AssetPolicyID. Spent
// bounds imply a spent-output predicate even when Status is All.
type UtxoHistoryQuery struct {
	MatchAllAddresses bool
	AddressPatterns   []UtxoAddressPattern
	FilterByAsset     bool
	AssetPolicyID     []byte
	AssetName         []byte
	TransactionID     []byte
	OutputIndex       *uint32
	MetadataLabel     *uint64
	CreatedAfter      *uint64
	CreatedBefore     *uint64
	SpentAfter        *uint64
	SpentBefore       *uint64
	Status            UtxoHistoryStatus
	Descending        bool
	After             *UtxoOrderingCursor
	Limit             int
	// ExactAddressIndexed tells the store that the API-mode utxo_address
	// index is complete, so an ExactAddress pattern is matched on its
	// rendered address in SQL rather than only coarsely by credential, and a
	// query of a single exact address is read from the address index. The
	// coordinated Database sets it; a store must not assume it otherwise,
	// because an incomplete index would drop rows.
	ExactAddressIndexed bool
	// SkipCbor leaves the output CBOR of the rows unloaded, for a caller that
	// reads only their stored columns and assets. The coordinated Database
	// still loads it where an exact address can be matched only on the
	// decoded output.
	SkipCbor bool
	// AssetPath is the access path of a FilterByAsset read with
	// MatchAllAddresses. When it is unset the store chooses one by counting
	// the asset's holdings, spent ones included, unless the query names a
	// transaction, and records the choice here, so a caller paging with the
	// same query keeps one path and counts once. A caller that changes any field other than After and
	// Limit resets it.
	AssetPath UtxoHistoryAssetPath
}

// UtxoOrderingCursor is the keyset position for SearchUtxos.
//
// Text form (non-empty): slot:block_index:output_idx:tx_id.
// GetUtxosByAddressWithOrdering uses the producing transaction position for
// ordering; a collateral return takes the position of the transaction it
// belongs to. Snapshot-imported UTxOs without a producing transaction use
// AddedSlot and block index zero. TxId makes the cursor unique when those
// fallback fields collide.
type UtxoOrderingCursor struct {
	Slot       uint64
	BlockIndex uint32
	OutputIdx  uint32
	TxId       []byte
}

// UtxoAddressPage contains matches and the last fully examined candidate.
// Progress includes nonmatches so an empty page can still resume a bounded
// scan without repeating candidates or skipping unexamined ones.
// Next is nil only when the candidate set was exhausted. Pages observe live
// ledger state independently; they do not form a cross-request snapshot.
type UtxoAddressPage struct {
	Utxos   []UtxoWithOrdering
	Next    *UtxoOrderingCursor
	Scanned int
}

// UtxoWithOrderingQuery drives GetUtxosByAddressWithOrdering (single MetadataStore entry).
//
// Address matching (exactly one of these applies):
//   - MatchAllAddresses true: do not filter by payment/stake keys (all live UTxOs, subject
//     to asset filter if set). SearchUtxos sets this when the predicate is nil or is
//     asset-only (no address pattern).
//   - MatchAllAddresses false and len(AddressPatterns) == 0: match no rows (caller uses this when
//     a predicate was given but no Cardano address parts could be decoded).
//   - MatchAllAddresses false and len(AddressPatterns) > 0: match UTxOs that
//     satisfy any pattern. Fields within a pattern are ANDed; patterns are ORed.
//
// IndexedExactAddress is an alternative exact match using a completed API-mode
// address index; it cannot be combined with MatchAllAddresses or patterns.
//
// After + Limit: keyset pagination; Limit <= 0 means no SQL LIMIT. SearchUtxos sets Limit to
// effective page size + 1. After follows the selected ascending or descending order and is
// mutually exclusive with Offset; GetUtxosByAddressWithOrdering errors if both are set.
//
// Offset: page-number pagination; > 0 means SQL OFFSET. Only valid when the address
// patterns do not require CBOR-based exact-address filtering (see
// RequiresExactAddressFilter): the coarse SQL predicate over-matches address forms sharing
// a payment/delegation credential (for example pointer addresses), so skipping rows in SQL
// would skip a different set of rows than skipping exact matches. Combine with Limit for a
// bounded page; GetUtxosByAddressWithOrdering errors if Offset is set on a query that
// requires exact-address filtering.
//
// Descending: reverses SQL ORDER BY direction (newest first) instead of the default
// ascending (oldest first) producing-transaction-position order.
//
// SkipAssets: when true, GetUtxosByAddressWithOrdering does not load each
// row's native assets. Set this for a candidate scan whose rows are
// discarded or only used to confirm an exact-address match (see
// RequiresExactAddressFilter) and never returned to a caller that reads
// Utxo.Assets, to avoid materializing asset data that is thrown away.
//
// FilterByAsset: when true, AssetPolicyID is required; AssetName nil matches any name under
// the policy (same semantics as GetUtxosByAssets).
//
// AnyAsset: when non-empty, a UTxO matches only if it also holds an asset
// matching at least one of the patterns. It is ANDed with FilterByAsset and,
// like it, read from the asset holdings rather than decoded from each output.
//
// CreatedFrom / CreatedTo: inclusive bounds on the producing transaction
// position (slot, block index), the same position the ordering uses. Nil
// leaves that side open. Both GetUtxosByAddressWithOrdering and
// CountUtxosByAddressWithOrdering apply them, so a ranged listing pages in SQL.
//
// OutputFilter: when non-nil, a candidate that satisfies the address and asset
// fields matches only if OutputFilter also reports true for its decoded
// output. It cannot be expressed in SQL, so only the page scans apply it
// (Database.UtxosByAddressPage, UtxosByAddressBoundedPage and
// ScanUtxosByAddress, and LedgerState.UtxosByAddressBoundedPage);
// GetUtxosByAddressWithOrdering and CountUtxosByAddressWithOrdering reject a
// query that sets it.
type UtxoWithOrderingQuery struct {
	MatchAllAddresses bool
	AddressPatterns   []UtxoAddressPattern
	// IndexedExactAddress applies an exact rendered-address predicate through
	// the API-mode utxo_address index. It is mutually exclusive with
	// MatchAllAddresses and AddressPatterns.
	IndexedExactAddress []byte
	After               *UtxoOrderingCursor
	Limit               int
	Offset              int
	Descending          bool
	SkipAssets          bool
	FilterByAsset       bool
	AssetPolicyID       []byte
	AssetName           []byte
	AnyAsset            []UtxoAssetPattern
	CreatedFrom         *AddressTransactionPosition
	CreatedTo           *AddressTransactionPosition
	OutputFilter        func(ledger.TransactionOutput) bool
}

func (u *Utxo) Decode() (ledger.TransactionOutput, error) {
	return ledger.NewTransactionOutputFromCbor(u.Cbor)
}

func UtxoLedgerToModel(
	utxo ledger.Utxo,
	slot uint64,
) (Utxo, error) {
	outAddr := utxo.Output.Address()
	amount, err := CheckedUint64FromBigInt(utxo.Output.Amount())
	if err != nil {
		return Utxo{}, fmt.Errorf("utxo amount: %w", err)
	}
	ret := Utxo{
		TxId:      utxo.Id.Id().Bytes(),
		Address:   []byte(outAddr.String()),
		Cbor:      utxo.Output.Cbor(),
		AddedSlot: slot,
		Amount:    types.Uint64(amount),
		OutputIdx: utxo.Id.Index(),
	}
	var zeroHash ledger.Blake2b224
	if HasPaymentCredential(outAddr) {
		ret.PaymentKey = outAddr.PaymentKeyHash().Bytes()
	}
	// The low bit of the address type distinguishes a script payment
	// credential from a key-hash credential. Byron addresses (type
	// 0b1000) never have this bit set, so they are correctly treated
	// as non-script.
	if PaymentScriptFromAddress(outAddr) {
		ret.PaymentScript = true
	}
	skh := outAddr.StakeKeyHash()
	if skh != zeroHash {
		ret.StakingKey = skh.Bytes()
		credentialTag, ok := StakeCredentialTagFromAddress(outAddr)
		if ok {
			ret.CredentialTag = credentialTag
		}
	}
	// A pointer address reports an empty StakeKeyHash, correctly: it names
	// the position of a registration certificate rather than a credential,
	// and resolving that position is the ledger's job. Keep the position so
	// the stake computation can resolve it against the certificate history
	// at the slot it is evaluating.
	if pointer, ok := outAddr.StakingPayload().(lcommon.AddressPayloadPointer); ok {
		ret.Pointer = &UtxoPointer{
			Slot:      pointer.Slot,
			TxIndex:   pointer.TxIndex,
			CertIndex: pointer.CertIndex,
		}
	}
	if dh := utxo.Output.DatumHash(); dh != nil {
		ret.DatumHash = append([]byte(nil), dh[:]...)
	}
	if scriptRef := utxo.Output.ScriptRef(); scriptRef != nil {
		hash := scriptRef.Hash()
		ret.ReferenceScriptHash = hash.Bytes()
	}
	if multiAsset := utxo.Output.Assets(); multiAsset != nil {
		assets, err := ConvertMultiAssetToModels(multiAsset)
		if err != nil {
			return Utxo{}, fmt.Errorf("utxo assets: %w", err)
		}
		ret.Assets = assets
	}

	return ret, nil
}

func StakeCredentialTagFromAddress(addr ledger.Address) (uint8, bool) {
	zeroHash := lcommon.NewBlake2b224(nil)
	if addr.StakeKeyHash() == zeroHash {
		return 0, false
	}
	switch addr.StakingPayload().(type) {
	case lcommon.AddressPayloadKeyHash:
		return 0, true
	case lcommon.AddressPayloadScriptHash:
		return 1, true
	default:
		return 0, false
	}
}

// HasPaymentCredential reports whether addr carries a payment credential.
// PaymentKeyHash returns the zero hash both for an address with no payment
// part and for a credential whose hash is 28 zero bytes, so it cannot tell the
// two apart. A Byron root hash counts only when non-zero.
func HasPaymentCredential(addr ledger.Address) bool {
	if addr.Type() == lcommon.AddressTypeByron {
		return addr.PaymentKeyHash() != lcommon.NewBlake2b224(nil)
	}
	switch addr.PayloadPayload().(type) {
	case lcommon.AddressPayloadKeyHash, lcommon.AddressPayloadScriptHash:
		return true
	default:
		return false
	}
}

func PaymentScriptFromAddress(addr ledger.Address) bool {
	return addr.Type()&lcommon.AddressTypeScriptBit == lcommon.AddressTypeScriptBit
}

// AddressBalanceLimits bounds the work of one address balance read. A zero
// field leaves that dimension unbounded.
type AddressBalanceLimits struct {
	// MaxUtxos is the most live outputs the read may visit.
	MaxUtxos int
	// MaxAssets is the most distinct assets the read may accumulate.
	MaxAssets int
}

// ErrAddressBalanceLimit reports an address balance read stopped by its
// AddressBalanceLimits before the whole balance was read.
var ErrAddressBalanceLimit = errors.New(
	"address balance read exceeds its limit",
)

// AddressBalance holds UTxO balances for an address.
type AddressBalance struct {
	Lovelace  uint64
	UtxoCount int64
	// Assets is ordered by (policy id, name) so callers emit
	// deterministic unit ordering without re-sorting.
	Assets []AssetBalance
}

// AssetBalance is one aggregated native-asset balance.
type AssetBalance struct {
	PolicyId []byte
	Name     []byte
	// Amount can exceed uint64 even when each output fits.
	Amount *big.Int
}

// UtxoSlot allows providing a slot number with a ledger.Utxo object
type UtxoSlot struct {
	Utxo ledger.Utxo
	Slot uint64
}
