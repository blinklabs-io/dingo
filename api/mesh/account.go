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
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"slices"
	"strings"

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

	var (
		point    balancePoint
		balances []*Amount
		meshErr  *Error
		readErr  error
		snapErr  error
	)
	if balancePinned(req.BlockIdentifier) {
		// The pinned block and the balance at its slot are read in one
		// snapshot: a rollback that commits between two separate reads
		// would otherwise pair a block with a balance from a different
		// chain.
		snapErr = s.config.Database.ReadSnapshot(
			r.Context(),
			func(ctx context.Context, snap MeshSnapshot) error {
				point, balances, meshErr, readErr = s.readHistoricalBalance(
					ctx, snap, &req,
				)
				return nil
			},
		)
	} else {
		point, balances, meshErr, readErr = s.readCurrentBalance(
			r.Context(), &req,
		)
	}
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

// readHistoricalBalance resolves the pinned block in snap and reads the
// balance at its slot from the same snapshot. A client error is returned as
// the *Error; any other failure is the final error.
func (s *Server) readHistoricalBalance(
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
	addr, filter, meshErr := s.parseBalanceRequest(req)
	if meshErr != nil {
		return point, nil, meshErr, nil
	}
	balance, err := snap.UtxoBalanceByAddressAtSlot(ctx, addr, point.slot)
	if err != nil {
		return point, nil, nil, err
	}
	return point, aggregateAddressBalance(balance, filter), nil, nil
}

// readCurrentBalance reads the balance at the tip. The reported block comes
// from the same read as the balance.
func (s *Server) readCurrentBalance(
	ctx context.Context,
	req *AccountBalanceRequest,
) (balancePoint, []*Amount, *Error, error) {
	var point balancePoint
	addr, filter, meshErr := s.parseBalanceRequest(req)
	if meshErr != nil {
		return point, nil, meshErr, nil
	}
	pattern, err := models.ExactUtxoAddressPattern(addr)
	if err != nil {
		return point, nil, wrapErr(ErrInvalidRequest, err), nil
	}
	balance, blockID, err := s.currentBalance(ctx, addr, pattern)
	if err != nil {
		return point, nil, nil, err
	}
	point.blockID = blockID
	return point, aggregateAddressBalance(balance, filter), nil, nil
}

func (s *Server) parseBalanceRequest(
	req *AccountBalanceRequest,
) (ledger.Address, currencyFilter, *Error) {
	addr, meshErr := s.parseAccountAddress(req.AccountIdentifier)
	if meshErr != nil {
		return ledger.Address{}, nil, meshErr
	}
	filter, meshErr := requestedCurrencies(req.Currencies)
	if meshErr != nil {
		return ledger.Address{}, nil, meshErr
	}
	return addr, filter, nil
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
	logger := s.logger
	if point.historical {
		logger = logger.With("slot", point.slot)
	}
	logger.Error(
		"failed to query account balance",
		"address", address,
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

// balancePinned reports whether a balance request names a block. A nil
// identifier, or one carrying neither a hash nor an index, is the current
// tip -- clients commonly send the field unconditionally.
func balancePinned(id *PartialBlockIdentifier) bool {
	return id != nil &&
		(id.Hash != nil && *id.Hash != "" || id.Index != nil)
}

// resolveBalancePoint resolves a pinned balance request through the same
// block lookup /block uses, so an unknown or rolled-back point fails with
// block-not-found instead of silently answering from the tip.
func (s *Server) resolveBalancePoint(
	ctx context.Context,
	snap MeshSnapshot,
	id *PartialBlockIdentifier,
) (balancePoint, *Error) {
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

// scanAccount returns the tip of the snapshot that supplied every page.
func (s *Server) scanAccount(
	ctx context.Context,
	pattern models.UtxoAddressPattern,
	visit func([]models.Utxo) error,
) (*BlockIdentifier, error) {
	tip, err := s.config.Database.ScanUtxosByAddress(
		ctx,
		&models.UtxoWithOrderingQuery{
			AddressPatterns: []models.UtxoAddressPattern{pattern},
			Limit:           s.config.accountCoinsPageSize,
		},
		s.config.accountCoinsPageCandidates,
		s.config.accountCoinsPageBytes,
		func(page []models.UtxoWithOrdering) error {
			utxos := make([]models.Utxo, len(page))
			for i := range page {
				utxo := &utxos[i]
				*utxo = page[i].Utxo
				// The scan carries output CBOR without separate asset rows.
				if len(utxo.Assets) == 0 && len(utxo.Cbor) > 0 {
					assets, err := outputAssets(utxo)
					if err != nil {
						return fmt.Errorf(
							"decode assets of %x#%d: %w",
							utxo.TxId, utxo.OutputIdx, err,
						)
					}
					utxo.Assets = assets
				}
			}
			return visit(utxos)
		},
	)
	if err != nil {
		return nil, err
	}
	return s.tipBlockID(tip)
}

// currentBalance reads the tip balance as a metadata aggregate, and pages
// through the address's UTxOs only when the store cannot match the exact
// address without their CBOR.
func (s *Server) currentBalance(
	ctx context.Context,
	addr ledger.Address,
	pattern models.UtxoAddressPattern,
) (models.AddressBalance, *BlockIdentifier, error) {
	balance, tip, err := s.config.Database.UtxoBalanceByAddress(ctx, addr)
	if err == nil {
		blockID, err := s.tipBlockID(tip)
		if err != nil {
			return models.AddressBalance{}, nil, err
		}
		return balance, blockID, nil
	}
	if !errors.Is(err, models.ErrExactAddressIndexIncomplete) {
		return models.AddressBalance{}, nil, err
	}
	return s.scanBalance(ctx, pattern)
}

func (s *Server) scanBalance(
	ctx context.Context,
	pattern models.UtxoAddressPattern,
) (models.AddressBalance, *BlockIdentifier, error) {
	var balance models.AddressBalance
	type assetKey struct{ policy, name string }
	totals := make(map[assetKey]*big.Int)
	blockID, err := s.scanAccount(
		ctx,
		pattern,
		func(utxos []models.Utxo) error {
			for i := range utxos {
				u := &utxos[i]
				if uint64(u.Amount) > math.MaxUint64-balance.Lovelace {
					return errors.New("UTxO balance overflow")
				}
				balance.Lovelace += uint64(u.Amount)
				for j := range u.Assets {
					asset := &u.Assets[j]
					key := assetKey{string(asset.PolicyId), string(asset.Name)}
					total := totals[key]
					if total == nil {
						total = new(big.Int)
						totals[key] = total
					}
					total.Add(
						total,
						new(big.Int).SetUint64(uint64(asset.Amount)),
					)
				}
			}
			return nil
		},
	)
	if err != nil {
		return models.AddressBalance{}, nil, err
	}
	balance.Assets = make([]models.AssetBalance, 0, len(totals))
	for key, total := range totals {
		balance.Assets = append(balance.Assets, models.AssetBalance{
			PolicyId: []byte(key.policy), Name: []byte(key.name), Amount: total,
		})
	}
	slices.SortFunc(balance.Assets, func(a, b models.AssetBalance) int {
		if c := bytes.Compare(a.PolicyId, b.PolicyId); c != 0 {
			return c
		}
		return bytes.Compare(a.Name, b.Name)
	})
	return balance, blockID, nil
}

// A native asset's symbol is its hex name, which can recur under other policies.
type currencyKey struct {
	symbol   string
	decimals int32
	policy   string
}

type currencyFilter map[currencyKey]struct{}

func requestedCurrencies(currencies []*Currency) (currencyFilter, *Error) {
	if len(currencies) == 0 {
		return nil, nil
	}
	filter := make(currencyFilter, len(currencies))
	for _, c := range currencies {
		if c == nil || c.Decimals < 0 {
			return nil, ErrInvalidRequest
		}
		policy, ok := c.Metadata["policyId"].(string)
		if !ok && c.Metadata["policyId"] != nil {
			return nil, ErrInvalidRequest
		}
		symbol := c.Symbol
		if raw, exists := c.Metadata["assetName"]; exists && raw != symbol {
			name, ok := raw.(string)
			if !ok || policy == "" || !strings.EqualFold(name, symbol) {
				return nil, ErrInvalidRequest
			}
		}
		// Only native asset symbols are hex. Responses use lowercase hex.
		if policy != "" {
			symbol = strings.ToLower(symbol)
			policy = strings.ToLower(policy)
		}
		filter[currencyKey{symbol, c.Decimals, policy}] = struct{}{}
	}
	return filter, nil
}

func (f currencyFilter) matches(c *Currency) bool {
	if f == nil {
		return true
	}
	policy, _ := c.Metadata["policyId"].(string)
	_, ok := f[currencyKey{c.Symbol, c.Decimals, policy}]
	return ok
}

func aggregateAddressBalance(
	balance models.AddressBalance,
	filter currencyFilter,
) []*Amount {
	balances := make([]*Amount, 0, len(balance.Assets)+1)
	if filter.matches(adaCurrency()) {
		balances = append(balances, convertAmount(balance.Lovelace))
	}
	for i := range balance.Assets {
		asset := &balance.Assets[i]
		currency := nativeAssetCurrency(
			hex.EncodeToString(asset.PolicyId),
			hex.EncodeToString(asset.Name),
		)
		if filter.matches(currency) {
			balances = append(balances, &Amount{
				Value: asset.Amount.String(), Currency: currency,
			})
		}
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
