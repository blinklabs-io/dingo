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
	"fmt"
	"math/big"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/plutigo/data"
)

func decodePolicyID(policyID string) (lcommon.Blake2b224, error) {
	raw, err := hex.DecodeString(policyID)
	if err != nil {
		return lcommon.Blake2b224{}, fmt.Errorf(
			"decode asset policy ID %q: %w",
			policyID,
			err,
		)
	}
	hash, err := lcommon.NewBlake2b224Checked(raw)
	if err != nil {
		return lcommon.Blake2b224{}, fmt.Errorf(
			"asset policy ID %q: %w",
			policyID,
			err,
		)
	}
	return hash, nil
}

// assetKnown reports whether the metadata index has any record of an asset: a
// mint or burn event, or a UTxO that holds or held it. It tells an asset with
// an empty listing apart from one that does not exist.
func (a *NodeAdapter) assetKnown(
	policy lcommon.Blake2b224,
	assetName []byte,
	txn dbtypes.Txn,
) (bool, error) {
	meta := a.db().Metadata()
	events, err := meta.CountAssetMintBurnHistory(policy, assetName, txn)
	if err != nil {
		return false, fmt.Errorf("count asset events: %w", err)
	}
	if events > 0 {
		return true, nil
	}
	held, err := meta.AssetHeld(policy, assetName, txn)
	if err != nil {
		return false, fmt.Errorf("check asset holdings: %w", err)
	}
	return held, nil
}

func (a *NodeAdapter) listAssets(
	ctx context.Context,
	policyID []byte,
	params PaginationParams,
) ([]AssetListItemInfo, int, error) {
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	meta := db.Metadata()

	settled, fromBase, err := a.settledSlot(ctx, txn)
	if err != nil {
		return nil, 0, err
	}
	var total int
	if policyID == nil && fromBase {
		total, err = a.assetListCount(txn, settled)
	} else {
		total, err = meta.CountMintedAssets(policyID, txn.Metadata())
	}
	if err != nil {
		return nil, 0, fmt.Errorf("count assets: %w", err)
	}
	// As in assetKnown, a policy exists if it has a mint or burn event or a
	// retained holding: a database restored from a snapshot holds assets
	// with no recorded mint. An empty unfiltered listing is a valid page.
	if policyID != nil && total == 0 {
		held, err := meta.PolicyHeld(policyID, txn.Metadata())
		if err != nil {
			return nil, 0, fmt.Errorf("check policy holdings: %w", err)
		}
		if !held {
			return nil, 0, fmt.Errorf(
				"policy %x: %w", policyID, ErrAssetNotFound,
			)
		}
		return []AssetListItemInfo{}, 0, nil
	}
	offset, ok := paginationOffset(params)
	if !ok || offset >= total {
		return []AssetListItemInfo{}, total, nil
	}
	assets, err := meta.ListMintedAssets(
		policyID,
		params.Count,
		offset,
		params.Order == PaginationOrderDesc,
		txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("list assets: %w", err)
	}
	for _, asset := range assets {
		if _, err := lcommon.NewBlake2b224Checked(asset.PolicyId); err != nil {
			return nil, 0, fmt.Errorf("stored asset policy ID: %w", err)
		}
	}
	var quantities []*big.Int
	if fromBase {
		quantities, err = a.assetListQuantities(txn, settled, assets)
		if err != nil {
			return nil, 0, err
		}
	} else {
		quantities, err = meta.GetAssetQuantitiesByPolicyAndName(
			assets,
			txn.Metadata(),
		)
		if err != nil {
			return nil, 0, fmt.Errorf("get asset quantities: %w", err)
		}
	}
	ret := make([]AssetListItemInfo, 0, len(assets))
	for i, asset := range assets {
		ret = append(ret, AssetListItemInfo{
			Asset: hex.EncodeToString(asset.PolicyId) +
				hex.EncodeToString(asset.Name),
			Quantity: quantities[i].String(),
		})
	}
	return ret, total, nil
}

// Assets returns the assets with a recorded mint or burn, oldest first. The
// quantity of each is its live holdings, as in the single asset lookup.
func (a *NodeAdapter) Assets(
	ctx context.Context,
	params PaginationParams,
) ([]AssetListItemInfo, int, error) {
	return a.listAssets(ctx, nil, params)
}

// AssetsByPolicy returns the assets minted under one policy. A policy with no
// recorded mint or burn and no retained holding yields ErrAssetNotFound; one
// that is only held lists as an empty page.
func (a *NodeAdapter) AssetsByPolicy(
	ctx context.Context,
	policyID string,
	params PaginationParams,
) ([]AssetListItemInfo, int, error) {
	policy, err := decodePolicyID(policyID)
	if err != nil {
		return nil, 0, err
	}
	return a.listAssets(ctx, policy[:], params)
}

// AssetHistory returns the mint and burn events of an asset in chain order.
func (a *NodeAdapter) AssetHistory(
	ctx context.Context,
	policyID string,
	assetName []byte,
	params PaginationParams,
) ([]AssetHistoryItemInfo, int, error) {
	policy, err := decodePolicyID(policyID)
	if err != nil {
		return nil, 0, err
	}
	db := a.db()
	txn := db.Transaction(ctx, false)
	defer txn.Release()
	meta := db.Metadata()

	total, err := meta.CountAssetMintBurnHistory(
		policy, assetName, txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("count asset history: %w", err)
	}
	if total == 0 {
		known, err := a.assetKnown(policy, assetName, txn.Metadata())
		if err != nil {
			return nil, 0, err
		}
		if !known {
			return nil, 0, fmt.Errorf(
				"asset %s%x: %w",
				policyID,
				assetName,
				ErrAssetNotFound,
			)
		}
		return []AssetHistoryItemInfo{}, 0, nil
	}
	offset, ok := paginationOffset(params)
	if !ok || offset >= total {
		return []AssetHistoryItemInfo{}, total, nil
	}
	rows, err := meta.GetAssetMintBurnHistory(
		policy,
		assetName,
		params.Count,
		offset,
		params.Order == PaginationOrderDesc,
		txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get asset history: %w", err)
	}
	ret := make([]AssetHistoryItemInfo, 0, len(rows))
	for _, row := range rows {
		// Blockfrost reports a burn's amount with its minus sign, as the
		// ledger's mint field carries it, alongside the "burned" action.
		action := "minted"
		if strings.HasPrefix(row.Quantity, "-") {
			action = "burned"
		}
		ret = append(ret, AssetHistoryItemInfo{
			TxHash: hex.EncodeToString(row.TxHash),
			Action: action,
			Amount: row.Quantity,
		})
	}
	return ret, total, nil
}

// AssetTransactions returns the transactions involving an asset in chain
// order, within the optional block range.
func (a *NodeAdapter) AssetTransactions(
	ctx context.Context,
	policyID string,
	assetName []byte,
	params TransactionRangeParams,
) (_ []AssetTransactionInfo, _ int, err error) {
	policy, err := decodePolicyID(policyID)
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
	from, fromSatisfiable, err := a.resolveBlockRangeBound(
		ctx, txn, params.From, true,
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"resolve asset transactions from range: %w",
			err,
		)
	}
	to, toSatisfiable, err := a.resolveBlockRangeBound(
		ctx, txn, params.To, false,
	)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"resolve asset transactions to range: %w",
			err,
		)
	}
	meta := db.Metadata()

	total := 0
	if fromSatisfiable && toSatisfiable {
		total, err = meta.CountAssetTransactions(
			policy, assetName, from, to, txn.Metadata(),
		)
		if err != nil {
			return nil, 0, fmt.Errorf("count asset transactions: %w", err)
		}
	}
	if total == 0 {
		known, err := a.assetKnown(policy, assetName, txn.Metadata())
		if err != nil {
			return nil, 0, err
		}
		if !known {
			return nil, 0, fmt.Errorf(
				"asset %s%x: %w",
				policyID,
				assetName,
				ErrAssetNotFound,
			)
		}
		return []AssetTransactionInfo{}, 0, nil
	}
	offset, ok := paginationOffset(params.Pagination)
	if !ok || offset >= total {
		return []AssetTransactionInfo{}, total, nil
	}
	txs, err := meta.GetAssetTransactions(
		policy,
		assetName,
		from,
		to,
		params.Pagination.Count,
		offset,
		params.Pagination.Order == PaginationOrderDesc,
		txn.Metadata(),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get asset transactions: %w", err)
	}
	// Block lookups below run outside this snapshot; release its connection
	// first so concurrent requests cannot exhaust the read pool.
	txn.Release()
	infos, err := a.transactionPositionInfos(ctx, txs)
	if err != nil {
		return nil, 0, err
	}
	ret := make([]AssetTransactionInfo, 0, len(infos))
	for _, info := range infos {
		ret = append(ret, AssetTransactionInfo(info))
	}
	return ret, total, nil
}

// AssetUTXOs returns the current UTxOs holding an asset in producing order.
// A block range bounds the producing transaction's position; the count and
// the page are both cut in SQL.
func (a *NodeAdapter) AssetUTXOs(
	ctx context.Context,
	policyID string,
	assetName []byte,
	params TransactionRangeParams,
) (_ []AssetUTXOInfo, _ int, err error) {
	db := a.db()
	txn, err := a.openRangeSnapshot(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer txn.Release()
	defer finishRangeRead(ctx, txn, &err)
	query, policy, satisfiable, err := a.assetUTXOQuery(
		ctx, txn, policyID, assetName, params,
	)
	if err != nil {
		return nil, 0, err
	}

	var (
		page  []models.UtxoWithOrdering
		total int
	)
	if satisfiable {
		total, err = db.CountUtxosByAddressWithOrdering(ctx, &query, txn)
		if err != nil {
			return nil, 0, fmt.Errorf("count asset UTxOs: %w", err)
		}
		if offset, ok := paginationOffset(params.Pagination); ok &&
			offset < total {
			paged := query
			paged.Limit = params.Pagination.Count
			paged.Offset = offset
			paged.Descending = params.Pagination.Order == PaginationOrderDesc
			page, err = db.UtxosByAddressWithOrdering(ctx, &paged, txn)
			if err != nil {
				return nil, 0, fmt.Errorf("get asset UTxOs: %w", err)
			}
		}
	}
	if total == 0 {
		if err := a.requireAssetKnown(policy, assetName, txn); err != nil {
			return nil, 0, err
		}
	}
	if a.afterUTXOPage != nil {
		a.afterUTXOPage()
	}
	// Block hashes are read in this snapshot so a rollback cannot leave a
	// row without one. Output CBOR is resolved through reads of its own;
	// holding the snapshot's connection across them lets concurrent
	// requests exhaust the read pool waiting on each other.
	blockHashes, err := a.addressUtxoBlockHashes(ctx, page, txn)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get block hashes for asset UTxOs: %w", err,
		)
	}
	txn.Release()
	infos, err := a.assetUTXOInfos(ctx, page, blockHashes)
	if err != nil {
		return nil, 0, err
	}
	return infos, total, nil
}

// assetSwapScanBatch is the number of candidate UTxOs whose output CBOR is
// held at once while AssetSwapUTXOs reads prices. It sizes the scan, not the
// result: every candidate is still examined.
const assetSwapScanBatch = 128

// AssetSwapUTXOs returns the current UTxOs holding an asset whose inline
// datum carries a swap price, ordered by that price. Ties keep producing order
// in both directions. The price is a property of the datum, not of any
// indexed column, so every UTxO of the asset in the block range is decoded
// before the page is cut.
func (a *NodeAdapter) AssetSwapUTXOs(
	ctx context.Context,
	policyID string,
	assetName []byte,
	params TransactionRangeParams,
) ([]AssetUTXOInfo, int, error) {
	return a.assetSwapUTXOs(
		ctx, policyID, assetName, params, assetSwapScanBatch,
	)
}

// assetSwapUTXOs scans the asset's UTxOs in producing order, batch rows at a
// time without their native assets, and keeps only each swap's reference,
// position and price; a batch's CBOR is dropped before the next is read. Only
// the page cut from the sorted prices is read back in full, inside the same
// snapshot, so every row of the page is still live.
func (a *NodeAdapter) assetSwapUTXOs(
	ctx context.Context,
	policyID string,
	assetName []byte,
	params TransactionRangeParams,
	batch int,
) (_ []AssetUTXOInfo, _ int, err error) {
	db := a.db()
	txn, err := a.openRangeSnapshot(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer txn.Release()
	defer finishRangeRead(ctx, txn, &err)
	query, policy, satisfiable, err := a.assetUTXOQuery(
		ctx, txn, policyID, assetName, params,
	)
	if err != nil {
		return nil, 0, err
	}

	type swapCandidate struct {
		ref        database.UtxoRef
		slot       uint64
		blockIndex uint32
		price      *big.Rat
	}
	var (
		priced []swapCandidate
		found  bool
	)
	if satisfiable {
		scan := query
		scan.Limit = batch
		scan.SkipAssets = true
		for {
			rows, err := db.UtxosByAddressWithOrdering(ctx, &scan, txn)
			if err != nil {
				return nil, 0, fmt.Errorf("get asset UTxOs: %w", err)
			}
			found = found || len(rows) > 0
			for i := range rows {
				if err := ctx.Err(); err != nil {
					return nil, 0, err
				}
				price, ok := swapPrice(rows[i].Cbor)
				if !ok {
					continue
				}
				ref, err := utxoRef(rows[i].Utxo)
				if err != nil {
					return nil, 0, err
				}
				priced = append(priced, swapCandidate{
					ref:        ref,
					slot:       rows[i].TxSlot,
					blockIndex: rows[i].TxBlockIndex,
					price:      price,
				})
			}
			if len(rows) < batch {
				break
			}
			last := rows[len(rows)-1]
			scan.After = &models.UtxoOrderingCursor{
				Slot:       last.TxSlot,
				BlockIndex: last.TxBlockIndex,
				OutputIdx:  last.OutputIdx,
				TxId:       last.TxId,
			}
		}
	}
	if !found {
		if err := a.requireAssetKnown(policy, assetName, txn); err != nil {
			return nil, 0, err
		}
	}

	descending := params.Pagination.Order == PaginationOrderDesc
	slices.SortStableFunc(priced, func(x, y swapCandidate) int {
		if descending {
			return y.price.Cmp(x.price)
		}
		return x.price.Cmp(y.price)
	})
	total := len(priced)
	var page []models.UtxoWithOrdering
	if offset, ok := paginationOffset(params.Pagination); ok && offset < total {
		selected := priced[offset:min(offset+params.Pagination.Count, total)]
		refs := make([]models.UtxoId, 0, len(selected))
		for i := range selected {
			refs = append(refs, models.UtxoId{
				Hash: selected[i].ref.TxId[:],
				Idx:  selected[i].ref.OutputIdx,
			})
		}
		utxos, err := db.UtxosByRefs(ctx, refs, txn)
		if err != nil {
			return nil, 0, fmt.Errorf("get swap UTxOs: %w", err)
		}
		byRef := make(map[database.UtxoRef]models.Utxo, len(utxos))
		for _, utxo := range utxos {
			ref, err := utxoRef(utxo)
			if err != nil {
				return nil, 0, err
			}
			byRef[ref] = utxo
		}
		page = make([]models.UtxoWithOrdering, 0, len(selected))
		for _, c := range selected {
			utxo, ok := byRef[c.ref]
			if !ok {
				return nil, 0, fmt.Errorf(
					"swap UTxO %x#%d missing from its own snapshot",
					c.ref.TxId, c.ref.OutputIdx,
				)
			}
			page = append(page, models.UtxoWithOrdering{
				Utxo:         utxo,
				TxSlot:       c.slot,
				TxBlockIndex: c.blockIndex,
			})
		}
	}
	if a.afterUTXOPage != nil {
		a.afterUTXOPage()
	}
	blockHashes, err := a.addressUtxoBlockHashes(ctx, page, txn)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"get block hashes for asset UTxOs: %w", err,
		)
	}
	// assetUTXOInfos reads output CBOR on a connection of its own; see
	// AssetUTXOs.
	txn.Release()
	infos, err := a.assetUTXOInfos(ctx, page, blockHashes)
	if err != nil {
		return nil, 0, err
	}
	return infos, total, nil
}

// assetUTXOQuery builds the current-UTxO query for an asset bounded by the
// producing transaction's block range. satisfiable is false when a bound lies
// beyond the chain, so nothing can match.
func (a *NodeAdapter) assetUTXOQuery(
	ctx context.Context,
	txn *database.Txn,
	policyID string,
	assetName []byte,
	params TransactionRangeParams,
) (models.UtxoWithOrderingQuery, lcommon.Blake2b224, bool, error) {
	policy, err := decodePolicyID(policyID)
	if err != nil {
		return models.UtxoWithOrderingQuery{}, policy, false, err
	}
	from, fromSatisfiable, err := a.resolveBlockRangeBound(
		ctx, txn, params.From, true,
	)
	if err != nil {
		return models.UtxoWithOrderingQuery{}, policy, false, fmt.Errorf(
			"resolve asset UTxOs from range: %w",
			err,
		)
	}
	to, toSatisfiable, err := a.resolveBlockRangeBound(
		ctx, txn, params.To, false,
	)
	if err != nil {
		return models.UtxoWithOrderingQuery{}, policy, false, fmt.Errorf(
			"resolve asset UTxOs to range: %w",
			err,
		)
	}
	return models.UtxoWithOrderingQuery{
		MatchAllAddresses: true,
		FilterByAsset:     true,
		AssetPolicyID:     policy[:],
		AssetName:         nonNilAssetName(assetName),
		CreatedFrom:       from,
		CreatedTo:         to,
	}, policy, fromSatisfiable && toSatisfiable, nil
}

// requireAssetKnown returns ErrAssetNotFound when the index has no record of
// the asset, which separates an unknown asset from one with no current UTxOs.
func (a *NodeAdapter) requireAssetKnown(
	policy lcommon.Blake2b224,
	assetName []byte,
	txn *database.Txn,
) error {
	known, err := a.assetKnown(policy, assetName, txn.Metadata())
	if err != nil {
		return err
	}
	if !known {
		return fmt.Errorf("asset %x%x: %w", policy[:], assetName, ErrAssetNotFound)
	}
	return nil
}

// swapPrice reads the price Blockfrost sorts swap UTxOs by: the ninth field of
// an inline-datum constructor, itself a constructor whose first two fields
// are the integer numerator and denominator. That is the cardano-swaps
// one-way swap price and the two-way asset1 price. Outputs whose datum lacks
// that shape, including datum-hash-only outputs, are not swaps.
func swapPrice(outputCbor []byte) (*big.Rat, bool) {
	if len(outputCbor) == 0 {
		return nil, false
	}
	output, err := gledger.NewTransactionOutputFromCbor(outputCbor)
	if err != nil {
		return nil, false
	}
	datum := output.Datum()
	if datum == nil {
		return nil, false
	}
	constr, ok := datum.Data.(*data.Constr)
	if !ok {
		return nil, false
	}
	fields := constr.Fields()
	if len(fields) < 9 {
		return nil, false
	}
	priceConstr, ok := fields[8].(*data.Constr)
	if !ok {
		return nil, false
	}
	priceFields := priceConstr.Fields()
	if len(priceFields) < 2 {
		return nil, false
	}
	num, ok := priceFields[0].(*data.Integer)
	if !ok || num.Inner == nil {
		return nil, false
	}
	den, ok := priceFields[1].(*data.Integer)
	if !ok || den.Inner == nil || den.Inner.Sign() == 0 {
		return nil, false
	}
	return new(big.Rat).SetFrac(num.Inner, den.Inner), true
}

func nonNilAssetName(name []byte) []byte {
	if name == nil {
		return []byte{}
	}
	return name
}

// assetUTXOInfos builds the response rows for a page of UTxOs: the output
// address, datum and reference script come from the decoded output CBOR, the
// block from blockHashes, which the caller read in the page's snapshot.
func (a *NodeAdapter) assetUTXOInfos(
	ctx context.Context,
	page []models.UtxoWithOrdering,
	blockHashes map[string]string,
) ([]AssetUTXOInfo, error) {
	ret := make([]AssetUTXOInfo, 0, len(page))
	if len(page) == 0 {
		return ret, nil
	}
	outputCbor, err := a.addressUtxoCbor(page)
	if err != nil {
		return nil, fmt.Errorf("resolve CBOR for asset UTxOs: %w", err)
	}
	heights := map[string]uint64{}
	for _, utxo := range page {
		txKey := hex.EncodeToString(utxo.TxId)
		ref, err := utxoRef(utxo.Utxo)
		if err != nil {
			return nil, err
		}
		info := AssetUTXOInfo{
			TxHash:      txKey,
			OutputIndex: utxo.OutputIdx,
			Amount:      addressAmountsFromUtxo(utxo.Utxo),
			Block:       blockHashes[txKey],
			DataHash:    optionalHexString(utxo.DatumHash),
		}
		utxo.Cbor = outputCbor[ref]
		info.Address, err = a.addressFromUtxo(utxo.Utxo)
		if err != nil {
			return nil, fmt.Errorf(
				"resolve address of UTxO %s#%d: %w",
				txKey,
				utxo.OutputIdx,
				err,
			)
		}
		if len(utxo.Cbor) > 0 {
			if output, decodeErr := gledger.NewTransactionOutputFromCbor(
				utxo.Cbor,
			); decodeErr == nil {
				info.InlineDatum, info.ReferenceScriptHash = utxoDatumAndScriptRef(
					output,
				)
				if datum := output.Datum(); datum != nil &&
					len(datum.Cbor()) > 0 {
					info.InlineDatumJSON, err = plutusDataDetailedJSON(
						datum.Cbor(),
					)
					if err != nil {
						return nil, fmt.Errorf(
							"inline datum of UTxO %s#%d: %w",
							txKey,
							utxo.OutputIdx,
							err,
						)
					}
				}
			}
		}
		if info.Block != "" {
			height, ok := heights[info.Block]
			if !ok {
				blockHash, err := hex.DecodeString(info.Block)
				if err != nil {
					return nil, fmt.Errorf("block hash %q: %w", info.Block, err)
				}
				block, err := a.ledgerState.BlockByHash(ctx, blockHash)
				if err != nil {
					return nil, fmt.Errorf("get block %s: %w", info.Block, err)
				}
				height = block.Number
				heights[info.Block] = height
			}
			info.BlockHeight = height
		}
		blockTime, err := a.ledgerState.SlotToTime(utxo.TxSlot)
		if err != nil {
			return nil, fmt.Errorf(
				"convert slot %d to block time: %w",
				utxo.TxSlot,
				err,
			)
		}
		info.BlockTime = blockTime.Unix()
		ret = append(ret, info)
	}
	return ret, nil
}
