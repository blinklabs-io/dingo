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

package mesh

import (
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"

	"github.com/blinklabs-io/dingo/database/models"
	dledger "github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/ledger"
)

// handleAccountBalance handles POST /account/balance.
func (s *Server) handleAccountBalance(
	w http.ResponseWriter,
	r *http.Request,
) {
	var req AccountBalanceRequest
	if meshErr := s.decodeAndValidate(
		w, r, &req,
	); meshErr != nil {
		writeError(w, meshErr)
		return
	}

	// The reported block and the balance are read in one snapshot: a
	// rollback that commits between two separate reads would otherwise
	// pair a block with a balance from a different chain.
	var (
		point    balancePoint
		balances []*Amount
		meshErr  *Error
		readErr  error
	)
	snapErr := s.config.Database.ReadSnapshot(
		r.Context(),
		func(ctx context.Context, snap MeshSnapshot) error {
			point, balances, meshErr, readErr = s.readAccountBalance(
				ctx, snap, &req,
			)
			return nil
		},
	)
	switch {
	case meshErr != nil:
		writeError(w, meshErr)
	case readErr != nil:
		s.writeAccountBalanceError(w, r, req, point, readErr)
	case snapErr != nil:
		s.writeAccountBalanceError(w, r, req, point, snapErr)
	default:
		writeJSON(w, http.StatusOK, &AccountBalanceResponse{
			BlockIdentifier: point.blockID,
			Balances:        balances,
		})
	}
}

// readAccountBalance resolves the balance point and reads the balance from
// snap. A client error is returned as the *Error; any other failure is the
// final error.
func (s *Server) readAccountBalance(
	ctx context.Context,
	snap MeshSnapshot,
	req *AccountBalanceRequest,
) (balancePoint, []*Amount, *Error, error) {
	// Resolve the point before reading any UTxO: a balance pinned
	// to a block the node cannot resolve must fail rather than fall
	// back to another point.
	point, meshErr := s.resolveBalancePoint(ctx, snap, req.BlockIdentifier)
	if meshErr != nil {
		return point, nil, meshErr, nil
	}
	addr, meshErr := s.parseAccountAddress(req.AccountIdentifier)
	if meshErr != nil {
		return point, nil, meshErr, nil
	}
	if point.historical {
		historical, err := snap.UtxoBalanceByAddressAtSlot(
			ctx, addr, point.slot,
		)
		if err != nil {
			return point, nil, nil, err
		}
		return point, aggregateAddressBalance(historical), nil, nil
	}
	utxos, err := snap.UtxosByAddress(ctx, []ledger.Address{addr})
	if err != nil {
		return point, nil, nil, err
	}
	return point, aggregateBalances(utxos), nil, nil
}

func (s *Server) writeAccountBalanceError(
	w http.ResponseWriter,
	r *http.Request,
	req AccountBalanceRequest,
	point balancePoint,
	err error,
) {
	if r.Context().Err() != nil {
		// The client is gone: there is nobody to read a response.
		s.logger.Debug("account balance read canceled", "error", err)
		return
	}
	// A snapshot that fails to open is reported before the account is
	// validated, so the identifier may be absent.
	var address string
	if req.AccountIdentifier != nil {
		address = req.AccountIdentifier.Address
	}
	s.logger.Error(
		"failed to query account balance",
		"address", address,
		"slot", point.slot,
		"historical", point.historical,
		"error", err,
	)
	if errors.Is(err, models.ErrTooManyUtxoResults) ||
		errors.Is(err, dledger.ErrHistoricalStateUnavailable) {
		writeError(w, wrapErr(ErrInvalidRequest, err))
	} else {
		writeError(w, wrapErr(ErrInternal, err))
	}
}

// parseAccountAddress validates the account identifier
// and parses the Cardano address.
func (s *Server) parseAccountAddress(
	acct *AccountIdentifier,
) (ledger.Address, *Error) {
	if acct == nil || acct.Address == "" {
		return ledger.Address{},
			ErrInvalidRequest
	}
	addr, err := ledger.NewAddress(acct.Address)
	if err != nil {
		return ledger.Address{},
			wrapErr(ErrInvalidRequest, err)
	}
	return addr, nil
}

// balancePoint is the chain point a balance response is pinned to: the
// identifier echoed back to the client, the slot the UTxO set is read
// at, and whether that point is an earlier block rather than the tip.
type balancePoint struct {
	blockID    *BlockIdentifier
	slot       uint64
	historical bool
}

// resolveBalancePoint determines the point a balance request is pinned
// to. A nil identifier, or one carrying neither a hash nor an index, is
// treated as the current tip -- clients commonly send the field
// unconditionally. Anything else is resolved through the same block
// lookup /block uses, so an unknown or rolled-back point fails with
// block-not-found instead of silently answering from the tip. The tip is the
// one snap was anchored at, so it matches the rows read from snap.
func (s *Server) resolveBalancePoint(
	ctx context.Context,
	snap MeshSnapshot,
	id *PartialBlockIdentifier,
) (balancePoint, *Error) {
	hasHash := id != nil && id.Hash != nil && *id.Hash != ""
	hasIndex := id != nil && id.Index != nil
	if !hasHash && !hasIndex {
		tip := snap.Tip()
		blockID, err := s.tipBlockID(tip)
		if err != nil {
			return balancePoint{}, wrapErr(ErrInternal, err)
		}
		return balancePoint{
			blockID: blockID,
			slot:    tip.Point.Slot,
		}, nil
	}

	block, meshErr := s.lookupBlock(ctx, snap, id)
	if meshErr != nil {
		return balancePoint{}, meshErr
	}
	blockID, err := blockIdentifier(block)
	if err != nil {
		return balancePoint{}, wrapErr(ErrInternal, err)
	}
	return balancePoint{
		blockID:    blockID,
		slot:       block.Slot,
		historical: true,
	}, nil
}

// aggregateBalances sums ADA and native asset amounts
// across all UTxOs into Mesh Amount entries.
func aggregateBalances(utxos []models.Utxo) []*Amount {
	var totalLovelace uint64
	type assetKey struct {
		policyHex string
		nameHex   string
	}
	assetTotals := make(map[assetKey]uint64)

	for i := range utxos {
		totalLovelace += uint64(utxos[i].Amount)
		for j := range utxos[i].Assets {
			asset := &utxos[i].Assets[j]
			key := assetKey{
				policyHex: hex.EncodeToString(
					asset.PolicyId,
				),
				nameHex: hex.EncodeToString(
					asset.Name,
				),
			}
			assetTotals[key] += uint64(asset.Amount)
		}
	}

	balances := make(
		[]*Amount, 1, 1+len(assetTotals),
	)
	balances[0] = convertAmount(totalLovelace)

	// Sort asset keys for deterministic ordering.
	keys := make([]assetKey, 0, len(assetTotals))
	for k := range assetTotals {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b assetKey) int {
		if c := cmp.Compare(
			a.policyHex, b.policyHex,
		); c != 0 {
			return c
		}
		return cmp.Compare(a.nameHex, b.nameHex)
	})
	for _, key := range keys {
		balances = append(balances, &Amount{
			Value: strconv.FormatUint(
				assetTotals[key], 10,
			),
			Currency: nativeAssetCurrency(
				key.policyHex,
				key.nameHex,
			),
		})
	}
	return balances
}

func aggregateAddressBalance(balance models.AddressBalance) []*Amount {
	balances := make([]*Amount, 1, len(balance.Assets)+1)
	balances[0] = convertAmount(balance.Lovelace)
	for i := range balance.Assets {
		asset := &balance.Assets[i]
		balances = append(balances, &Amount{
			Value: strconv.FormatUint(asset.Amount, 10),
			Currency: nativeAssetCurrency(
				hex.EncodeToString(asset.PolicyId),
				hex.EncodeToString(asset.Name),
			),
		})
	}
	return balances
}

// utxosToCoins converts UTxOs to Mesh Coin entries,
// including separate entries for each native asset.
func utxosToCoins(utxos []models.Utxo) []*Coin {
	coins := make([]*Coin, 0, len(utxos))
	for i := range utxos {
		utxo := &utxos[i]
		baseCoinID := fmt.Sprintf(
			"%s:%d",
			hex.EncodeToString(utxo.TxId),
			utxo.OutputIdx,
		)
		coins = append(coins, &Coin{
			CoinIdentifier: &CoinIdentifier{
				Identifier: baseCoinID,
			},
			Amount: convertAmount(
				uint64(utxo.Amount),
			),
		})
		for j := range utxo.Assets {
			asset := &utxo.Assets[j]
			policyHex := hex.EncodeToString(
				asset.PolicyId,
			)
			nameHex := hex.EncodeToString(
				asset.Name,
			)
			assetCoinID := fmt.Sprintf(
				"%s:%s:%s",
				baseCoinID, policyHex, nameHex,
			)
			coins = append(coins, &Coin{
				CoinIdentifier: &CoinIdentifier{
					Identifier: assetCoinID,
				},
				Amount: convertAssetAmount(
					asset.PolicyId,
					asset.Name,
					uint64(asset.Amount),
				),
			})
		}
	}
	return coins
}
