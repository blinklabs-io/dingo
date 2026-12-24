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

package database

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
)

// UtxosByAddressPage scans outputs in ascending ledger order, examining at
// most maxCandidates of them when that is positive (zero or negative leaves the
// scan unbounded), checking exact addresses against CBOR. Native assets are not loaded.
// On cancellation the partial page and last fully examined candidate accompany
// the error. A candidate that failed to load or decode is never skipped.
// SQL uses ctx; blob reads have no context parameter, so cancellation is checked
// between them and cannot impose a hard deadline on an in-flight blob read.
func (d *Database) UtxosByAddressPage(
	ctx context.Context,
	q *models.UtxoWithOrderingQuery,
	maxCandidates int,
) (models.UtxoAddressPage, error) {
	if q != nil && (q.MatchAllAddresses ||
		!models.RequiresExactAddressFilter(q.AddressPatterns)) {
		return models.UtxoAddressPage{}, errors.New(
			"address page requires exact address patterns",
		)
	}
	return d.utxosByAddressPage(ctx, q, maxCandidates, 0)
}

// UtxosByAddressBoundedPage scans an ordered page while bounding both the
// number of candidate rows examined and the CBOR retained for matches. A zero
// or negative limit leaves that dimension unbounded. A nil txn reads in a
// transaction of its own.
func (d *Database) UtxosByAddressBoundedPage(
	ctx context.Context,
	q *models.UtxoWithOrderingQuery,
	maxCandidates int,
	maxBytes int64,
	txn *Txn,
) (models.UtxoAddressPage, error) {
	if txn == nil {
		return d.utxosByAddressPage(ctx, q, maxCandidates, maxBytes)
	}
	return d.utxosByAddressPageTxn(ctx, txn, q, maxCandidates, maxBytes)
}

// ScanUtxosByAddress visits every UTxO matching q's exact address patterns
// in ascending ledger order, one page at a time, and returns the tip stored
// in the same read transaction. q.Limit is the page size and q.After must be
// nil; maxCandidates and maxBytes bound each page as in
// UtxosByAddressBoundedPage, so memory is bounded by one page however many
// outputs match. Every page and the tip come from one snapshot, so a block
// applied mid-scan neither duplicates nor drops an output, and the tip names
// the state the outputs belong to. The transaction stays open until the scan
// returns, including while visit runs. Native assets are not loaded. A
// non-nil error from visit ends the scan and is returned.
func (d *Database) ScanUtxosByAddress(
	ctx context.Context,
	q *models.UtxoWithOrderingQuery,
	maxCandidates int,
	maxBytes int64,
	visit func([]models.UtxoWithOrdering) error,
) (ochainsync.Tip, error) {
	if q == nil {
		return ochainsync.Tip{}, models.ErrNilUtxoWithOrderingQuery
	}
	if q.MatchAllAddresses ||
		!models.RequiresExactAddressFilter(q.AddressPatterns) {
		return ochainsync.Tip{}, errors.New(
			"address scan requires exact address patterns",
		)
	}
	if q.After != nil {
		return ochainsync.Tip{}, errors.New(
			"address scan requires no cursor",
		)
	}
	if err := ctx.Err(); err != nil {
		return ochainsync.Tip{}, err
	}
	txn := NewTxnContext(ctx, d, false)
	defer txn.Release()
	// The first read fixes the snapshot on engines that take it lazily.
	tip, err := d.GetTip(txn)
	if err != nil {
		return ochainsync.Tip{}, err
	}
	pageQuery := *q
	for {
		page, err := d.utxosByAddressPageTxn(
			ctx, txn, &pageQuery, maxCandidates, maxBytes,
		)
		if err != nil {
			return ochainsync.Tip{}, err
		}
		if len(page.Utxos) > 0 {
			if err := visit(page.Utxos); err != nil {
				return ochainsync.Tip{}, err
			}
		}
		if page.Next == nil {
			return tip, nil
		}
		pageQuery.After = page.Next
	}
}

// UtxoBalanceByExactAddress aggregates the live lovelace and native-asset
// balance held at exactly address, and returns the tip stored in the same
// read transaction, so the balance and tip describe one snapshot. It reads
// only metadata through the API-mode utxo_address index: no output is
// materialized and no output CBOR is resolved or decoded, however many the
// address holds. Outputs at other addresses that share address's
// credentials are excluded. When that index does not cover every output it
// returns models.ErrExactAddressIndexIncomplete, and ScanUtxosByAddress, which
// matches exact addresses against CBOR, remains the way to read the balance.
func (d *Database) UtxoBalanceByExactAddress(
	ctx context.Context,
	address lcommon.Address,
) (models.AddressBalance, ochainsync.Tip, error) {
	if ctx == nil {
		return models.AddressBalance{}, ochainsync.Tip{}, errors.New(
			"UTxO balance context must not be nil",
		)
	}
	if err := ctx.Err(); err != nil {
		return models.AddressBalance{}, ochainsync.Tip{}, err
	}
	if err := d.requireStore("UtxoBalanceByExactAddress"); err != nil {
		return models.AddressBalance{}, ochainsync.Tip{}, err
	}
	txn := NewTxnContext(ctx, d, false)
	defer txn.Release()
	// The first read fixes the snapshot on engines that take it lazily.
	tip, err := d.GetTip(txn)
	if err != nil {
		return models.AddressBalance{}, ochainsync.Tip{}, err
	}
	indexed, err := d.ExactAddressIndexComplete(txn)
	if err != nil {
		return models.AddressBalance{}, ochainsync.Tip{}, err
	}
	if !indexed {
		return models.AddressBalance{}, ochainsync.Tip{},
			models.ErrExactAddressIndexIncomplete
	}
	balance, err := d.utxoStore().GetUtxoBalanceByExactAddress(
		[]byte(address.String()), txn.Metadata(),
	)
	if err != nil {
		return models.AddressBalance{}, ochainsync.Tip{}, err
	}
	return balance, tip, nil
}

func (d *Database) utxosByAddressPage(
	ctx context.Context,
	q *models.UtxoWithOrderingQuery,
	maxCandidates int,
	maxBytes int64,
) (models.UtxoAddressPage, error) {
	if err := validateAddressPageQuery(q); err != nil {
		return models.UtxoAddressPage{}, err
	}
	if err := ctx.Err(); err != nil {
		return models.UtxoAddressPage{Next: q.After}, err
	}
	txn := NewTxnContext(ctx, d, false)
	defer txn.Release()
	return d.utxosByAddressPageTxn(ctx, txn, q, maxCandidates, maxBytes)
}

// pageCandidateMatches checks a candidate the store returned for q against
// what SQL cannot: exact address bytes and q.OutputFilter. Its CBOR must be
// loaded.
func pageCandidateMatches(
	u *models.UtxoWithOrdering,
	q *models.UtxoWithOrderingQuery,
) (bool, error) {
	checkAddress := !q.MatchAllAddresses && len(q.AddressPatterns) > 0
	if !q.MatchAllAddresses && !checkAddress {
		return false, nil
	}
	if !checkAddress && q.OutputFilter == nil {
		return true, nil
	}
	output, err := u.Decode()
	if err != nil {
		return false, fmt.Errorf("decode address candidate: %w", err)
	}
	if checkAddress {
		match, err := models.MatchesUtxoAddressPatterns(
			output.Address(),
			q.AddressPatterns,
		)
		if err != nil || !match {
			return false, err
		}
	}
	if q.OutputFilter != nil {
		return q.OutputFilter(output), nil
	}
	return true, nil
}

func validateAddressPageQuery(
	q *models.UtxoWithOrderingQuery,
) error {
	if q == nil {
		return models.ErrNilUtxoWithOrderingQuery
	}
	if q.Limit <= 0 || q.Offset != 0 || q.Descending {
		return errors.New(
			"address page requires a positive limit and ascending cursor pagination",
		)
	}
	return nil
}

func (d *Database) utxosByAddressPageTxn(
	ctx context.Context,
	txn *Txn,
	q *models.UtxoWithOrderingQuery,
	maxCandidates int,
	maxBytes int64,
) (models.UtxoAddressPage, error) {
	page := models.UtxoAddressPage{}
	if err := validateAddressPageQuery(q); err != nil {
		return page, err
	}
	if maxCandidates <= 0 {
		maxCandidates = math.MaxInt
	}
	page.Next = q.After
	if err := ctx.Err(); err != nil {
		return page, err
	}
	scan := *q
	scan.SkipAssets = true
	scan.OutputFilter = nil
	var retainedBytes int64
	for page.Scanned < maxCandidates && len(page.Utxos) < q.Limit {
		if err := ctx.Err(); err != nil {
			return page, err
		}
		scan.Limit = min(128, maxCandidates-page.Scanned)
		scan.After = page.Next
		batch, err := d.utxoStore().
			GetUtxosByAddressWithOrdering(&scan, txn.Metadata())
		if err != nil {
			if ctx.Err() != nil {
				return page, ctx.Err()
			}
			return page, err
		}
		for i := range batch {
			if err := ctx.Err(); err != nil {
				return page, err
			}
			u := &batch[i]
			if err := loadCbor(&u.Utxo, txn); err != nil {
				return page, err
			}
			if err := ctx.Err(); err != nil {
				return page, err
			}
			match, err := pageCandidateMatches(u, q)
			if err != nil {
				return page, err
			}
			cursor := &models.UtxoOrderingCursor{
				Slot: u.TxSlot, BlockIndex: u.TxBlockIndex,
				OutputIdx: u.OutputIdx, TxId: u.TxId,
			}
			if match {
				cborBytes := int64(len(u.Cbor))
				if maxBytes > 0 && len(page.Utxos) > 0 &&
					retainedBytes+cborBytes > maxBytes {
					return page, nil
				}
				retainedBytes += cborBytes
				page.Utxos = append(page.Utxos, *u)
			}
			page.Scanned++
			page.Next = cursor
			if len(page.Utxos) == q.Limit {
				// Only a short, fully processed batch proves exhaustion.
				if i == len(batch)-1 && len(batch) < scan.Limit {
					page.Next = nil
				}
				return page, ctx.Err()
			}
		}
		if len(batch) < scan.Limit {
			page.Next = nil
			return page, ctx.Err()
		}
	}
	return page, ctx.Err()
}
