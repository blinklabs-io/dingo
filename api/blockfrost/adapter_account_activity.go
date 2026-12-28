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

package blockfrost

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// AccountUTXOs returns the current UTxOs controlled by the stake
// credential behind stakeAddress. It models NodeAdapter.AddressUTXOs,
// reusing the same CBOR-derived datum/reference-script recovery so the
// fields stay consistent with /addresses/{address}/utxos and
// /txs/{hash}/utxos. Unlike a single-address query, each row's address
// must be recovered per-UTxO from decoded output CBOR, because a stake
// credential can be shared by many distinct payment addresses.
func (a *NodeAdapter) AccountUTXOs(ctx context.Context,
	stakeAddress string,
	params PaginationParams,
) ([]AccountUTXOInfo, int, error) {
	_, credentialTag, stakeKey, err := a.parseStakeAddress(stakeAddress)
	if err != nil {
		return nil, 0, err
	}
	// Shared across the existence check, count, and page fetch below so
	// the total and the returned page describe the same snapshot: two
	// separate (nil-txn) calls could otherwise straddle a concurrent
	// commit and return a page inconsistent with the reported total.
	txn := a.db().Transaction(ctx, false)
	defer txn.Release()

	if _, err := a.accountByCredential(
		ctx, credentialTag, stakeKey, txn,
	); err != nil {
		return nil, 0, err
	}

	// A stake credential's UTxO set is matched entirely by SQL (payment_key
	// is irrelevant; staking_key with its credential tag is exact, the tag
	// keeping a key account apart from a script account with the same
	// hash), so it does not need the
	// CBOR-based exact-address filtering that AddressUTXOs does. That makes
	// a cheap SQL COUNT and a LIMIT/OFFSET-bound fetch safe: unlike
	// AddressUTXOs, this query never has to materialize the full UTxO
	// history to page or total a large stake account.
	addressPatterns := []models.UtxoAddressPattern{
		{DelegationPart: stakeKey, DelegationTag: &credentialTag},
	}
	total, err := a.db().
		CountUtxosByAddressWithOrdering(
			ctx,
			&models.UtxoWithOrderingQuery{AddressPatterns: addressPatterns},
			txn,
		)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"count account UTxOs for %q: %w",
			stakeAddress,
			err,
		)
	}
	offset, ok := paginationOffset(params)
	if !ok || offset >= total {
		return []AccountUTXOInfo{}, total, nil
	}

	paged, err := a.db().
		UtxosByAddressWithOrdering(
			ctx,
			&models.UtxoWithOrderingQuery{
				AddressPatterns: addressPatterns,
				Limit:           params.Count,
				Offset:          offset,
				Descending:      params.Order == PaginationOrderDesc,
			},
			txn,
		)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get account UTxOs for %q: %w",
			stakeAddress,
			err,
		)
	}

	if a.afterUTXOPage != nil {
		a.afterUTXOPage()
	}
	// Block hashes are read in this snapshot so a rollback cannot leave a row
	// without one. Output CBOR resolves through reads of its own; holding the
	// snapshot's connection across them lets concurrent requests exhaust the
	// read pool waiting on each other.
	txBlockHashes, err := a.addressUtxoBlockHashes(ctx, paged, txn)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get block hashes for account UTxOs %q: %w",
			stakeAddress,
			err,
		)
	}
	txn.Release()
	// Inline datum, reference script, and the exact payment address are not
	// persisted in metadata rows, so resolve each paged UTxO's CBOR (hot
	// cache -> block LRU -> cold blob extract) and recover them from the
	// decoded output. Missing entries degrade to zero values rather than
	// failing the whole listing.
	utxoCbor, err := a.addressUtxoCbor(paged)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"resolve CBOR for account UTxOs %q: %w",
			stakeAddress,
			err,
		)
	}

	ret := make([]AccountUTXOInfo, 0, len(paged))
	for _, utxo := range paged {
		txKey := hex.EncodeToString(utxo.TxId)
		address := ""
		var inlineDatum, referenceScriptHash *string
		ref, err := utxoRef(utxo.Utxo)
		if err != nil {
			return nil, 0, err
		}
		if cborBytes := utxoCbor[ref]; len(cborBytes) > 0 {
			if output, decodeErr := gledger.NewTransactionOutputFromCbor(
				cborBytes,
			); decodeErr == nil {
				address = output.Address().String()
				inlineDatum, referenceScriptHash = utxoDatumAndScriptRef(output)
			}
		}
		ret = append(ret, AccountUTXOInfo{
			Address:             address,
			TxHash:              txKey,
			TxIndex:             utxo.OutputIdx,
			OutputIndex:         utxo.OutputIdx,
			Amount:              addressAmountsFromUtxo(utxo.Utxo),
			Block:               txBlockHashes[txKey],
			DataHash:            optionalHexString(utxo.DatumHash),
			InlineDatum:         inlineDatum,
			ReferenceScriptHash: referenceScriptHash,
		})
	}
	return ret, total, nil
}

// AccountWithdrawals returns withdrawal history rows for the stake
// credential behind stakeAddress.
func (a *NodeAdapter) AccountWithdrawals(ctx context.Context,
	stakeAddress string,
	params PaginationParams,
) ([]AccountWithdrawalInfo, int, error) {
	_, credentialTag, stakeKey, err := a.parseStakeAddress(stakeAddress)
	if err != nil {
		return nil, 0, err
	}
	if _, err := a.accountByCredential(
		ctx, credentialTag, stakeKey, nil,
	); err != nil {
		return nil, 0, err
	}

	offset := (params.Page - 1) * params.Count
	total, err := a.db().
		CountAccountWithdrawalHistoryByCredential(ctx, credentialTag, stakeKey, nil)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"count account withdrawal history: %w",
			err,
		)
	}
	if offset >= total {
		return []AccountWithdrawalInfo{}, total, nil
	}
	rows, err := a.db().
		GetAccountWithdrawalHistoryByCredential(
			ctx,
			credentialTag,
			stakeKey,
			params.Count,
			offset,
			params.Order,
			nil,
		)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get account withdrawal history: %w",
			err,
		)
	}

	blockNumbers := make(map[string]uint64, len(rows))
	ret := make([]AccountWithdrawalInfo, 0, len(rows))
	for _, row := range rows {
		txSlot, blockTime, blockHeight, err := a.accountHistoryBlockInfo(ctx,
			row.TxSlot,
			row.BlockHash,
			blockNumbers,
		)
		if err != nil {
			return nil, 0, err
		}
		ret = append(ret, AccountWithdrawalInfo{
			TxHash:      hex.EncodeToString(row.TxHash),
			Amount:      strconv.FormatUint(row.Amount, 10),
			TxSlot:      txSlot,
			BlockTime:   blockTime,
			BlockHeight: blockHeight,
		})
	}
	return ret, total, nil
}

// AccountTransactions returns transactions associated with addresses
// controlled by the stake credential behind stakeAddress, optionally
// filtered by an inclusive from/to block-range position.
//
// Every step here is bounded by the requested page size, not by the
// credential's full transaction history: the (payment address,
// transaction) association rows are paginated in SQL against
// address_transaction (which already carries slot/tx_index, so the
// from/to range is a SQL predicate, not an in-memory filter), and the
// payment-credential script/key bit and block height/time are then
// resolved only for the <= count rows on the page.
func (a *NodeAdapter) AccountTransactions(ctx context.Context,
	stakeAddress string,
	params TransactionRangeParams,
) (_ []AccountTransactionInfo, _ int, err error) {
	stakeAddr, credentialTag, stakeKey, err := a.parseStakeAddress(stakeAddress)
	if err != nil {
		return nil, 0, err
	}
	networkID, err := uintToUint8(
		stakeAddr.NetworkId(),
		"stake address network id",
	)
	if err != nil {
		return nil, 0, err
	}
	db := a.db()
	txn, err := a.openRangeSnapshot(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer txn.Release()
	defer finishRangeRead(ctx, txn, &err)
	if _, err := a.accountByCredential(
		ctx, credentialTag, stakeKey, txn,
	); err != nil {
		return nil, 0, err
	}
	from, fromSatisfiable, err := a.resolveBlockRangeBound(
		ctx, txn, params.From, true,
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"resolve account transactions from range: %w",
			err,
		)
	}
	if !fromSatisfiable {
		return []AccountTransactionInfo{}, 0, nil
	}
	to, toSatisfiable, err := a.resolveBlockRangeBound(
		ctx, txn, params.To, false,
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"resolve account transactions to range: %w",
			err,
		)
	}
	if !toSatisfiable {
		return []AccountTransactionInfo{}, 0, nil
	}

	offset := (params.Pagination.Page - 1) * params.Pagination.Count
	total, err := db.
		CountAddressTransactionsByCredential(
			ctx,
			credentialTag,
			stakeKey,
			from,
			to,
			txn,
		)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"count account transactions for %q: %w",
			stakeAddress,
			err,
		)
	}
	if offset >= total {
		return []AccountTransactionInfo{}, total, nil
	}
	rows, err := db.
		GetAddressTransactionsByCredential(
			ctx,
			credentialTag,
			stakeKey,
			params.Pagination.Count,
			offset,
			params.Pagination.Order,
			from,
			to,
			txn,
		)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get account transactions for %q: %w",
			stakeAddress,
			err,
		)
	}

	blockNumbers := make(map[string]uint64, len(rows))
	ret := make([]AccountTransactionInfo, 0, len(rows))
	for _, row := range rows {
		blockHashKey := hex.EncodeToString(row.BlockHash)
		blockHeight, ok := blockNumbers[blockHashKey]
		if !ok {
			block, err := a.ledgerState.BlockByHash(
				ctx,
				row.BlockHash,
			)
			if err != nil {
				return nil, 0, fmt.Errorf(
					"get block for transaction %x: %w",
					row.TxHash,
					err,
				)
			}
			blockHeight = block.Number
			blockNumbers[blockHashKey] = blockHeight
		}
		blockTime, err := a.ledgerState.SlotToTime(row.TxSlot)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"get block time for transaction %x: %w",
				row.TxHash,
				err,
			)
		}

		// The row's own payment_script names the address: a key and a
		// script credential may share hash bytes.
		addressType := credentialTag << 1
		if row.PaymentScript {
			addressType |= 1
		}
		addr, err := lcommon.NewAddressFromParts(
			addressType,
			networkID,
			row.PaymentKey,
			stakeKey,
		)
		if err != nil {
			return nil, 0, fmt.Errorf(
				"build account transaction address: %w",
				err,
			)
		}

		ret = append(ret, AccountTransactionInfo{
			Address:     addr.String(),
			TxHash:      hex.EncodeToString(row.TxHash),
			TxIndex:     row.TxIndex,
			BlockHeight: blockHeight,
			BlockTime:   blockTime.Unix(),
		})
	}
	return ret, total, nil
}

// resolveBlockRangeBound resolves a Blockfrost account-transactions
// from/to block-number position to an inclusive (slot, tx_index) bound
// for the address_transaction SQL filter. A nil pos is unconstrained
// (returns a nil bound, satisfiable=true).
//
// When the exact block number exists, its slot is used directly (the
// common case: callers pass a block number they actually observed). When
// it does not:
//   - for a lower ("from") bound, this falls forward to the next block
//     that does exist, which still correctly captures "at or after this
//     position" even though the literal target block is absent (a sparse
//     import gap). If no block at or after it exists at all (the position
//     is beyond every known block), the range is unsatisfiable and the
//     caller should return an empty result without querying further.
//   - for an upper ("to") bound in an import gap, the preceding existing
//     block is used. If there is no preceding block, the range is empty.
//     A bound beyond the latest block resolves to the latest block.
//
// The lookup runs in txn, which the caller also uses for the row queries the
// bound filters, so both see one chain state across a rollback on a block
// store with snapshot reads; otherwise the caller's finishRangeRead discards
// a result that a rollback overlapped. A rollback
// removes a block's metadata with its block index entry, so while the
// IndexerDB tip names a block the ledger rolled back, the tip lookup fails
// rather than resolving the bound on another chain.
//
// An explicit ":index" sub-position is honored only when the exact block
// was found; a gap-fallback ignores it and defaults to the start (from)
// or end (to) of the resolved block, since the requested index was
// scoped to a block that does not exist.
func (a *NodeAdapter) resolveBlockRangeBound(ctx context.Context,
	txn *database.Txn,
	pos *BlockRangePosition,
	lower bool,
) (*models.AddressTransactionPosition, bool, error) {
	if pos == nil {
		return nil, true, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	tip, err := a.db().GetTip(txn)
	if err != nil {
		return nil, false, fmt.Errorf("get chain tip for block range: %w", err)
	}
	blockNumber := pos.Block
	exactRequest := true
	if blockNumber > tip.BlockNumber {
		if lower {
			return nil, false, nil
		}
		blockNumber = tip.BlockNumber
		exactRequest = false
	}

	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if len(tip.Point.Hash) == 0 {
		return nil, false, nil
	}
	tipID, err := tipBlockID(txn, tip.Point)
	if err != nil {
		return nil, false, fmt.Errorf("resolve block range tip: %w", err)
	}
	bound := database.BlockNumberBound{
		HighestID: tipID, HighestNumber: tip.BlockNumber, Resolved: true,
	}
	block, err := database.BlockNumberBoundaryTxn(
		ctx, txn, blockNumber, bound, lower,
	)
	if cancelErr := ctx.Err(); cancelErr != nil {
		return nil, false, cancelErr
	}
	switch {
	case err == nil:
		txIndex := uint32(0)
		if !lower {
			txIndex = math.MaxUint32
		}
		if pos.Index != nil && exactRequest && block.Number == blockNumber {
			txIndex = *pos.Index
		}
		return &models.AddressTransactionPosition{
			Slot:    block.Slot,
			TxIndex: txIndex,
		}, true, nil
	case errors.Is(err, models.ErrBlockNotFound):
		return nil, false, nil
	default:
		return nil, false, fmt.Errorf(
			"resolve block %d: %w",
			pos.Block,
			err,
		)
	}
}

// openRangeSnapshot opens the read snapshot a block-range listing resolves its
// bounds and reads its rows in. A block store with snapshot reads has its
// view fixed together with the metadata view, so a commit cannot land between
// them. A store without them (S3, GCS) serves each block read live; the
// listing closes that gap with finishRangeRead.
func (a *NodeAdapter) openRangeSnapshot(
	ctx context.Context,
) (*database.Txn, error) {
	txn, _, err := database.NewReadSnapshotContext(ctx, a.db())
	if err != nil {
		return nil, fmt.Errorf("open block range snapshot: %w", err)
	}
	return txn, nil
}

// finishRangeRead runs after the last read of a block-range listing and
// replaces its outcome with a retryable ErrTipBlockUnavailable when a rollback
// began or finished since the snapshot opened, because the bounds and rows may
// then come from different chains. A cancelled request keeps its own error.
func finishRangeRead(ctx context.Context, txn *database.Txn, errp *error) {
	if ctx.Err() != nil {
		return
	}
	if err := txn.CheckNoDestructiveTransition(); err != nil {
		*errp = fmt.Errorf("%w: %w", ErrTipBlockUnavailable, err)
	}
}
