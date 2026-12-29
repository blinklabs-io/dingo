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
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/btcsuite/btcd/btcutil/bech32"
)

const (
	apiVersion = "0.1.0"

	// DRep credentials are Blake2b-224 hashes: 224 bits = 28 bytes.
	drepCredentialHashLen = 28
	// CIP-129 DRep identifiers include a one-byte voter header followed
	// by the 28-byte credential hash.
	drepCIP129PayloadLen = drepCredentialHashLen + 1
	// Hex encodes each byte as two characters, so a 28-byte credential
	// hash is represented by 56 hex characters.
	drepCredentialHexLen = drepCredentialHashLen * 2
)

// writeJSON writes a JSON response with the given status
// code. If encoding fails, it logs the error for
// diagnostics (the status code cannot be changed since
// headers have already been sent).
func writeJSON(
	w http.ResponseWriter,
	status int,
	v any,
) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		// Header is already sent so we cannot change the
		// status code, but we log the failure for
		// diagnostics.
		slog.Error(
			"failed to encode JSON response",
			"component", "blockfrost",
			"error", err,
		)
	}
}

// writeError writes a Blockfrost-format error response.
//
//nolint:unparam
func writeError(
	w http.ResponseWriter,
	status int,
	errStr string,
	message string,
) {
	writeJSON(w, status, ErrorResponse{
		StatusCode: status,
		Error:      errStr,
		Message:    message,
	})
}

// handleRoot handles GET / and returns API metadata.
func (b *Blockfrost) handleRoot(
	w http.ResponseWriter,
	_ *http.Request,
) {
	writeJSON(w, http.StatusOK, RootResponse{
		URL:     "https://blockfrost.io/",
		Version: apiVersion,
	})
}

// handleNotFound distinguishes documented unsupported operations from unknown paths.
func (b *Blockfrost) handleNotFound(
	w http.ResponseWriter,
	r *http.Request,
) {
	if b.writeUnsupportedOperation(w, r) {
		return
	}
	// Blockfrost answers every path it does not route, including a routed
	// path under the wrong method, with this 400.
	writeBadRequest(w, "Invalid path. Please check https://docs.blockfrost.io/")
}

// handleHealth handles GET /health and returns node health
// status.
func (b *Blockfrost) handleHealth(
	w http.ResponseWriter,
	_ *http.Request,
) {
	writeJSON(w, http.StatusOK, HealthResponse{
		IsHealthy: true,
	})
}

// handleLatestBlock handles GET /api/v0/blocks/latest and
// returns the latest block.
func (b *Blockfrost) handleLatestBlock(
	w http.ResponseWriter,
	r *http.Request,
) {
	info, err := b.node.LatestBlock(r.Context())
	if err != nil {
		if b.writeTipUnavailable(w, err) {
			return
		}
		b.logger.Error(
			"failed to get latest block",
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve latest block",
		)
		return
	}
	writeJSON(w, http.StatusOK, blockResponse(info))
}

// writeTipUnavailable answers a request that needed the chain tip block when
// that block was not stored, which a rollback in progress causes, with a
// retryable 503. It reports whether it wrote the response.
func (b *Blockfrost) writeTipUnavailable(
	w http.ResponseWriter,
	err error,
) bool {
	if !errors.Is(err, ErrTipBlockUnavailable) {
		return false
	}
	b.logger.Warn("chain tip block unavailable", "error", err)
	w.Header().Set("Retry-After", "1")
	writeError(
		w,
		http.StatusServiceUnavailable,
		"Service Unavailable",
		"chain tip is changing, try again",
	)
	return true
}

// handleBlock handles GET /api/v0/blocks/{hash_or_number}.
func (b *Blockfrost) handleBlock(
	w http.ResponseWriter,
	r *http.Request,
) {
	info, err := b.node.BlockByHashOrNumber(
		r.Context(),
		r.PathValue("hash_or_number"),
	)
	if err != nil {
		if b.writeTipUnavailable(w, err) {
			return
		}
		if errors.Is(err, ErrInvalidBlockID) {
			writeBadRequest(
				w,
				invalidBlockIDMessage(r.PathValue("hash_or_number")),
			)
			return
		}
		if errors.Is(err, ErrBlockNotFound) {
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return
		}
		b.logger.Error(
			"failed to get block",
			"block", r.PathValue("hash_or_number"),
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve block",
		)
		return
	}
	writeJSON(w, http.StatusOK, blockResponse(info))
}

// handleLatestBlockTxs handles
// GET /api/v0/blocks/latest/txs and returns transaction
// hashes from the latest block.
func (b *Blockfrost) handleLatestBlockTxs(
	w http.ResponseWriter,
	r *http.Request,
) {
	params, ok := parsePaginationOrWriteError(w, r)
	if !ok {
		return
	}
	hashes, err := b.node.LatestBlockTxHashes(r.Context())
	if err != nil {
		if b.writeTipUnavailable(w, err) {
			return
		}
		b.logger.Error(
			"failed to get latest block txs",
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve latest block transactions",
		)
		return
	}
	SetPaginationHeaders(w, len(hashes), params)
	page := make([]string, 0)
	offset, ok := paginationOffset(params)
	if ok && offset < len(hashes) {
		count := min(params.Count, len(hashes)-offset)
		page = make([]string, count)
		for i := range count {
			index := offset + i
			if params.Order == PaginationOrderDesc {
				index = len(hashes) - 1 - index
			}
			page[i] = hashes[index]
		}
	}
	writeJSON(w, http.StatusOK, page)
}

// handleLatestEpoch handles GET /api/v0/epochs/latest and
// returns the current epoch info.
func (b *Blockfrost) handleLatestEpoch(
	w http.ResponseWriter,
	r *http.Request,
) {
	info, err := b.node.CurrentEpoch(r.Context())
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		b.logger.Error(
			"failed to get current epoch",
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve current epoch",
		)
		return
	}
	writeJSON(w, http.StatusOK, epochResponse(info))
}

// handleLatestEpochParams handles
// GET /api/v0/epochs/latest/parameters and returns the
// current protocol parameters.
func (b *Blockfrost) handleLatestEpochParams(
	w http.ResponseWriter,
	_ *http.Request,
) {
	var (
		info ProtocolParamsInfo
		body []byte
		err  error
	)
	if encoder, ok := b.node.(latestProtocolParamsEncoder); ok {
		body, err = encoder.LatestProtocolParamsJSON()
	} else {
		info, err = b.node.CurrentProtocolParams()
	}
	if err != nil {
		// A Byron prefix carries no protocol parameters, which is an
		// expected stage of a from-genesis sync rather than a node fault.
		// Reporting 500 here reads as an outage and trips alerting, so
		// answer 404 as the absent-epoch path already does.
		if errors.Is(err, ErrProtocolParamsUnavailable) {
			b.logger.Debug(
				"no protocol params for current era",
				"error", err,
			)
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"Protocol parameters are not available for the "+
					"current era.",
			)
			return
		}
		b.logger.Error(
			"failed to get protocol params",
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve protocol parameters",
		)
		return
	}
	if body != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(body); err != nil {
			b.logger.Error("failed to write protocol params", "error", err)
		}
		return
	}
	writeJSON(w, http.StatusOK, protocolParamsResponse(info))
}

// latestProtocolParamsEncoder is implemented by a node that keeps the encoded
// body of GET /epochs/latest/parameters between requests.
type latestProtocolParamsEncoder interface {
	LatestProtocolParamsJSON() ([]byte, error)
}

// handleEpochParams handles GET /api/v0/epochs/{number}/parameters and
// returns the protocol parameters for a specific epoch.
func (b *Blockfrost) handleEpochParams(
	w http.ResponseWriter,
	r *http.Request,
) {
	epoch, ok := epochNumberOrWriteError(w, r)
	if !ok {
		return
	}
	info, err := b.node.EpochProtocolParams(r.Context(), epoch)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		// Log after classifying, not before: an epoch the node does not
		// hold and a Byron epoch that has no parameters are both expected
		// answers, and logging them at error level fills the log with
		// alerts for ordinary queries. This mirrors handleLatestEpochParams.
		if errors.Is(err, ErrProtocolParamsUnavailable) {
			b.logger.Debug(
				"no protocol params for epoch era",
				"epoch", epoch,
				"error", err,
			)
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return
		}
		if errors.Is(err, ErrEpochNotFound) {
			b.logger.Debug(
				"epoch not found",
				"epoch", epoch,
				"error", err,
			)
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return
		}
		b.logger.Error(
			"failed to get protocol params for epoch",
			"epoch", epoch,
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve protocol parameters",
		)
		return
	}
	writeJSON(w, http.StatusOK, protocolParamsResponse(info))
}

// handleNetwork handles GET /api/v0/network and returns
// network supply and stake information.
func (b *Blockfrost) handleNetwork(
	w http.ResponseWriter,
	r *http.Request,
) {
	info, err := b.node.Network(r.Context())
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		b.logger.Error(
			"failed to get network info",
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve network information",
		)
		return
	}
	writeJSON(w, http.StatusOK, NetworkResponse{
		Supply: NetworkSupply{
			Max:         info.Supply.Max,
			Total:       info.Supply.Total,
			Circulating: info.Supply.Circulating,
			Locked:      info.Supply.Locked,
			Treasury:    info.Supply.Treasury,
			Reserves:    info.Supply.Reserves,
		},
		Stake: NetworkStake{
			Live:   info.Stake.Live,
			Active: info.Stake.Active,
		},
	})
}

// handleNetworkEras handles GET /api/v0/network/eras.
func (b *Blockfrost) handleNetworkEras(
	w http.ResponseWriter,
	r *http.Request,
) {
	eras, err := b.node.NetworkEras(r.Context())
	if err != nil {
		// The client is gone, so there is nobody to answer.
		if errors.Is(err, context.Canceled) {
			return
		}
		b.logger.Error(
			"failed to get network eras",
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve network eras",
		)
		return
	}
	resp := make([]NetworkEraResponse, 0, len(eras))
	for _, era := range eras {
		var end *NetworkEraBound
		if era.End != nil {
			end = &NetworkEraBound{
				Time:  era.End.Time,
				Slot:  era.End.Slot,
				Epoch: era.End.Epoch,
			}
		}
		resp = append(resp, NetworkEraResponse{
			Start: NetworkEraBound{
				Time:  era.Start.Time,
				Slot:  era.Start.Slot,
				Epoch: era.Start.Epoch,
			},
			End: end,
			Parameters: NetworkEraParameters{
				EpochLength: era.Params.EpochLength,
				SlotLength:  era.Params.SlotLength,
				SafeZone:    era.Params.SafeZone,
			},
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleGenesis handles GET /api/v0/genesis.
func (b *Blockfrost) handleGenesis(
	w http.ResponseWriter,
	_ *http.Request,
) {
	info, err := b.node.Genesis()
	if err != nil {
		b.logger.Error(
			"failed to get genesis info",
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve genesis information",
		)
		return
	}
	writeJSON(w, http.StatusOK, GenesisResponse(info))
}

// writeAssetLookupLimitError answers the failures an admitted asset lookup can
// hit because of its bounds, and reports whether it did. A disconnected client
// gets no response, a lookup past its deadline is retryable, and an asset held
// by more UTxOs than one lookup may read exceeds the service limit.
func (b *Blockfrost) writeAssetLookupLimitError(
	w http.ResponseWriter,
	err error,
) bool {
	switch {
	case errors.Is(err, context.Canceled):
		// The client is gone, so there is nobody to answer.
	case isUtxoQueryBudgetError(err):
		writeError(
			w,
			http.StatusBadRequest,
			"Bad Request",
			"The requested asset holdings exceed the service limit.",
		)
	default:
		return false
	}
	return true
}

// handleAsset handles GET /api/v0/assets/{asset} and
// returns native asset information.
func (b *Blockfrost) handleAsset(
	w http.ResponseWriter,
	r *http.Request,
) {
	policyID, assetName, err := parseAssetIdentifier(
		r.PathValue("asset"),
	)
	if errors.Is(err, errUpperCaseHex) {
		writeComponentNotFound(w)
		return
	}
	if err != nil {
		writeAssetIdentifierError(w, err, true)
		return
	}

	asset, err := b.node.Asset(r.Context(), policyID, assetName)
	if err != nil {
		if b.writeAssetLookupLimitError(w, err) {
			return
		}
		if errors.Is(err, ErrAssetNotFound) {
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return
		}
		b.logger.Error(
			"failed to get asset",
			"asset", r.PathValue("asset"),
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve asset",
		)
		return
	}

	writeJSON(w, http.StatusOK, AssetResponse{
		Asset:                   asset.Asset,
		PolicyID:                asset.PolicyID,
		AssetName:               optionalResponseString(asset.AssetName),
		Fingerprint:             asset.Fingerprint,
		Quantity:                asset.Quantity,
		InitialMintTxHash:       asset.InitialMintTxHash,
		MintOrBurnCount:         asset.MintOrBurnCount,
		OnchainMetadata:         asset.OnchainMetadata,
		OnchainMetadataStandard: asset.OnchainMetadataStandard,
		OnchainMetadataExtra:    asset.OnchainMetadataExtra,
		Metadata:                asset.Metadata,
	})
}

// handleAssetAddresses handles GET /api/v0/assets/{asset}/addresses and
// returns paginated addresses currently holding the given asset.
func (b *Blockfrost) handleAssetAddresses(
	w http.ResponseWriter,
	r *http.Request,
) {
	params, ok := parsePaginationOrWriteError(w, r)
	if !ok {
		return
	}
	policyID, assetName, err := parseAssetIdentifier(
		r.PathValue("asset"),
	)
	if errors.Is(err, errUpperCaseHex) {
		writeComponentNotFound(w)
		return
	}
	if err != nil {
		writeAssetIdentifierError(w, err, false)
		return
	}
	holders, total, err := b.node.AssetAddresses(
		r.Context(),
		policyID,
		assetName,
		params,
	)
	if err != nil {
		if isUtxoQueryBudgetError(err) {
			writeError(
				w,
				http.StatusBadRequest,
				"Bad Request",
				"The requested UTxO query exceeds the service limit.",
			)
			return
		}
		if errors.Is(err, ErrAssetNotFound) {
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return
		}
		b.logger.Error(
			"failed to get asset addresses",
			"asset", r.PathValue("asset"),
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve asset addresses",
		)
		return
	}
	SetPaginationHeaders(w, total, params)
	resp := make([]AssetAddressResponse, 0, len(holders))
	for _, h := range holders {
		resp = append(resp, AssetAddressResponse(h))
	}
	writeJSON(w, http.StatusOK, resp)
}

// handlePoolsRetiring handles GET /api/v0/pools/retiring and returns
// the paginated list of pools with a pending retirement.
func (b *Blockfrost) handlePoolsRetiring(
	w http.ResponseWriter,
	r *http.Request,
) {
	params, errMsg := ParsePaginationStrict(r)
	if errMsg != "" {
		writeError(w, http.StatusBadRequest, "Bad Request", errMsg)
		return
	}
	release, ok := b.admitPoolList(w, r)
	if !ok {
		return
	}
	defer release()
	pools, total, err := b.node.PoolsRetiring(r.Context(), params)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		b.logger.Error(
			"failed to list retiring pools",
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve retiring pools",
		)
		return
	}
	SetPaginationHeaders(w, total, params)
	resp := make([]PoolRetiringResponse, 0, len(pools))
	for _, pool := range pools {
		resp = append(resp, PoolRetiringResponse(pool))
	}
	writeJSON(w, http.StatusOK, resp)
}

// handlePoolMetadata handles GET /api/v0/pools/{pool_id}/metadata and
// returns the pool's registered metadata.
func (b *Blockfrost) handlePoolMetadata(
	w http.ResponseWriter,
	r *http.Request,
) {
	poolID := r.PathValue("pool_id")
	info, err := b.node.PoolMetadata(r.Context(), poolID)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		if errors.Is(err, ErrInvalidPoolID) {
			writeError(
				w,
				http.StatusBadRequest,
				"Bad Request",
				"Invalid or malformed pool id format.",
			)
			return
		}
		if errors.Is(err, models.ErrPoolNotFound) {
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return
		}
		b.logger.Error(
			"failed to get pool metadata",
			"pool_id", poolID,
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve pool metadata",
		)
		return
	}
	// A pool without a registered metadata anchor answers with an
	// empty JSON object, matching hosted Blockfrost.
	if info.URL == nil {
		writeJSON(w, http.StatusOK, struct{}{})
		return
	}
	resp := PoolMetadataResponse{
		PoolID:      info.PoolID,
		Hex:         info.Hex,
		URL:         info.URL,
		Hash:        info.Hash,
		Ticker:      info.Ticker,
		Name:        info.Name,
		Description: info.Description,
		Homepage:    info.Homepage,
	}
	if info.Error != nil {
		respErr := OffchainFetchErrorResponse(*info.Error)
		resp.Error = &respErr
	}
	writeJSON(w, http.StatusOK, resp)
}

// handlePoolsExtended handles GET /api/v0/pools/extended
// and returns active pools with extended details.
func (b *Blockfrost) handlePoolsExtended(
	w http.ResponseWriter,
	r *http.Request,
) {
	params, ok := parsePaginationOrWriteError(w, r)
	if !ok {
		return
	}

	pools, totalItems, err := b.node.PoolsExtended(r.Context(), params)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		b.logger.Error(
			"failed to get extended pools",
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve pools",
		)
		return
	}

	SetPaginationHeaders(w, totalItems, params)

	resp := make([]PoolExtendedResponse, 0, len(pools))
	for _, pool := range pools {
		var metadata *PoolExtendedMetadataResponse
		if pool.Metadata != nil {
			metadata = &PoolExtendedMetadataResponse{
				URL:         pool.Metadata.URL,
				Hash:        pool.Metadata.Hash,
				Ticker:      pool.Metadata.Ticker,
				Name:        pool.Metadata.Name,
				Description: pool.Metadata.Description,
				Homepage:    pool.Metadata.Homepage,
			}
			if pool.Metadata.Error != nil {
				respErr := OffchainFetchErrorResponse(*pool.Metadata.Error)
				metadata.Error = &respErr
			}
		}
		resp = append(resp, PoolExtendedResponse{
			PoolID:         pool.PoolID,
			Hex:            pool.Hex,
			ActiveStake:    pool.ActiveStake,
			LiveStake:      pool.LiveStake,
			BlocksMinted:   pool.BlocksMinted,
			LiveSaturation: pool.LiveSaturation,
			DeclaredPledge: pool.DeclaredPledge,
			MarginCost:     pool.MarginCost,
			FixedCost:      pool.FixedCost,
			Metadata:       metadata,
		})
	}

	writeJSON(w, http.StatusOK, resp)
}

// handleDRep handles GET /api/v0/governance/dreps/{drep_id}
// and returns DRep governance information.
func (b *Blockfrost) handleDRep(
	w http.ResponseWriter,
	r *http.Request,
) {
	credential, err := parseDRepIdentifier(r.PathValue("drep_id"))
	if err != nil {
		writeError(
			w,
			http.StatusBadRequest,
			"Bad Request",
			"Invalid or malformed drep id.",
		)
		return
	}

	drep, err := b.node.DRep(r.Context(), credential)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		if errors.Is(err, context.DeadlineExceeded) {
			w.Header().Set("Retry-After", "1")
			writeError(
				w,
				http.StatusServiceUnavailable,
				"Service Unavailable",
				"DRep detail deadline exceeded, try again later",
			)
			return
		}
		if errors.Is(err, ErrDRepNotFound) {
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return
		}
		b.logger.Error(
			"failed to get drep",
			"drep_id", r.PathValue("drep_id"),
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve DRep",
		)
		return
	}

	writeJSON(w, http.StatusOK, DRepResponse(drep))
}

// handleDReps handles GET /api/v0/governance/dreps and returns the
// paginated list of registered DReps.
func (b *Blockfrost) handleDReps(
	w http.ResponseWriter,
	r *http.Request,
) {
	pagination, errMsg := ParsePaginationStrict(r)
	if errMsg != "" {
		writeError(w, http.StatusBadRequest, "Bad Request", errMsg)
		return
	}
	params := DRepListParams{Pagination: pagination}

	query := r.URL.Query()
	switch query.Get("order_by") {
	case "", "amount":
		params.OrderByAmount = query.Get("order_by") == "amount"
	default:
		writeError(
			w,
			http.StatusBadRequest,
			"Bad Request",
			"querystring/order_by must be equal to one of the allowed values",
		)
		return
	}
	for _, flag := range []struct {
		name string
		dest **bool
	}{
		{"retired", &params.Retired},
		{"expired", &params.Expired},
	} {
		switch query.Get(flag.name) {
		case "":
		case "true":
			v := true
			*flag.dest = &v
		case "false":
			v := false
			*flag.dest = &v
		default:
			writeError(
				w,
				http.StatusBadRequest,
				"Bad Request",
				"querystring/"+flag.name+" must be boolean",
			)
			return
		}
	}

	items, total, err := b.node.DReps(r.Context(), params)
	if err != nil {
		b.logger.Error(
			"failed to list dreps",
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve DReps",
		)
		return
	}

	SetPaginationHeaders(w, total, pagination)
	resp := make([]DRepListItemResponse, 0, len(items))
	for _, item := range items {
		var metadata *DRepMetadataResponse
		if item.Metadata != nil {
			metadata = &DRepMetadataResponse{
				URL:          item.Metadata.URL,
				Hash:         item.Metadata.Hash,
				JSONMetadata: item.Metadata.JSONMetadata,
				Bytes:        item.Metadata.Bytes,
			}
		}
		resp = append(resp, DRepListItemResponse{
			DRepID:          item.DRepID,
			Hex:             item.Hex,
			Amount:          item.Amount,
			HasScript:       item.HasScript,
			Retired:         item.Retired,
			Expired:         item.Expired,
			LastActiveEpoch: item.LastActiveEpoch,
			Metadata:        metadata,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleAddress handles GET /api/v0/addresses/{address}
// and returns summary information for an address.
func (b *Blockfrost) handleAddress(
	w http.ResponseWriter,
	r *http.Request,
) {
	address := r.PathValue("address")
	info, err := b.node.Address(r.Context(), address)
	if err != nil {
		b.writeAddressQueryError(w, err, address, "address")
		return
	}

	writeJSON(w, http.StatusOK, AddressResponse{
		Address:      info.Address,
		Amount:       convertAddressAmounts(info.Amount),
		StakeAddress: info.StakeAddress,
		Type:         info.Type,
		Script:       info.Script,
	})
}

// handleAddressUTXOs handles GET /api/v0/addresses/{address}/utxos
// and returns the current UTxOs for an address.
func (b *Blockfrost) handleAddressUTXOs(
	w http.ResponseWriter,
	r *http.Request,
) {
	params, ok := parsePaginationOrWriteError(w, r)
	if !ok {
		return
	}
	address := r.PathValue("address")
	utxos, total, err := b.node.AddressUTXOs(r.Context(), address, params)
	if err != nil {
		b.writeAddressQueryError(w, err, address, "address UTxOs")
		return
	}

	if total >= 0 {
		SetPaginationHeaders(w, total, params)
	}
	resp := make([]AddressUTXOResponse, 0, len(utxos))
	for _, utxo := range utxos {
		resp = append(resp, AddressUTXOResponse{
			Address:             utxo.Address,
			TxHash:              utxo.TxHash,
			TxIndex:             int(utxo.TxIndex),
			OutputIndex:         int(utxo.OutputIndex),
			Amount:              convertAddressAmounts(utxo.Amount),
			Block:               utxo.Block,
			DataHash:            utxo.DataHash,
			InlineDatum:         utxo.InlineDatum,
			ReferenceScriptHash: utxo.ReferenceScriptHash,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleAddressTransactions handles GET /api/v0/addresses/{address}/transactions
// and returns transaction history for an address.
func (b *Blockfrost) handleAddressTransactions(
	w http.ResponseWriter,
	r *http.Request,
) {
	pagination, ok := parsePaginationOrWriteError(w, r)
	if !ok {
		return
	}
	params, ok := parseTransactionRangeOrWriteError(w, r, pagination)
	if !ok {
		return
	}
	address := r.PathValue("address")
	txs, total, err := b.node.AddressTransactions(r.Context(), address, params)
	if err != nil {
		b.writeAddressQueryError(w, err, address, "address transactions")
		return
	}

	SetPaginationHeaders(w, total, pagination)
	resp := make([]AddressTransactionResponse, 0, len(txs))
	for _, tx := range txs {
		resp = append(resp, AddressTransactionResponse{
			TxHash:      tx.TxHash,
			TxIndex:     int(tx.TxIndex),
			BlockHeight: tx.BlockHeight,
			BlockTime:   int(tx.BlockTime),
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleMetadataTransactions handles
// GET /api/v0/metadata/txs/labels/{label} and returns metadata values for the
// requested label in JSON form.
func (b *Blockfrost) handleMetadataTransactions(
	w http.ResponseWriter,
	r *http.Request,
) {
	params, ok := parsePaginationOrWriteError(w, r)
	if !ok {
		return
	}
	label, ok := parseMetadataLabelOrWriteError(w, r)
	if !ok {
		return
	}

	rows, total, err := b.node.MetadataTransactions(
		r.Context(),
		label,
		params,
	)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		if errors.Is(err, ErrMetadataLabelNotFound) {
			writeComponentNotFound(w)
			return
		}
		b.logger.Error(
			"failed to get metadata transactions",
			"label", label,
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve transaction metadata",
		)
		return
	}

	SetPaginationHeaders(w, total, params)
	resp := make([]MetadataTransactionJSONResponse, 0, len(rows))
	for _, row := range rows {
		resp = append(resp, MetadataTransactionJSONResponse(row))
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleMetadataTransactionsCBOR handles
// GET /api/v0/metadata/txs/labels/{label}/cbor and returns metadata values
// for the requested label in CBOR-hex form.
func (b *Blockfrost) handleMetadataTransactionsCBOR(
	w http.ResponseWriter,
	r *http.Request,
) {
	params, ok := parsePaginationOrWriteError(w, r)
	if !ok {
		return
	}
	label, ok := parseMetadataLabelOrWriteError(w, r)
	if !ok {
		return
	}

	rows, total, err := b.node.MetadataTransactionsCBOR(
		r.Context(),
		label,
		params,
	)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		if errors.Is(err, ErrMetadataLabelNotFound) {
			writeComponentNotFound(w)
			return
		}
		b.logger.Error(
			"failed to get CBOR metadata transactions",
			"label", label,
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve transaction metadata",
		)
		return
	}

	resp := make([]MetadataTransactionCBORResponse, 0, len(rows))
	for _, row := range rows {
		metadata, err := labelledMetadataCbor(label, row.Metadata)
		if err != nil {
			b.logger.Error(
				"failed to encode CBOR metadata",
				"label", label,
				"error", err,
			)
			writeError(
				w,
				http.StatusInternalServerError,
				"Internal Server Error",
				"failed to retrieve transaction metadata",
			)
			return
		}
		resp = append(resp, MetadataTransactionCBORResponse{
			TxHash:       row.TxHash,
			CborMetadata: byteaHex(metadata),
			Metadata:     metadata,
		})
	}
	SetPaginationHeaders(w, total, params)
	writeJSON(w, http.StatusOK, resp)
}

// handleTransaction handles GET /api/v0/txs/{hash} and returns
// transaction summary details.
func (b *Blockfrost) handleTransaction(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	tx, err := b.node.Transaction(r.Context(), hash)
	if err != nil {
		if errors.Is(err, ErrTransactionNotFound) {
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return
		}
		b.logger.Error(
			"failed to get transaction",
			"hash", r.PathValue("hash"),
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve transaction",
		)
		return
	}

	treasuryDonation := tx.TreasuryDonation
	if treasuryDonation == "" {
		treasuryDonation = "0"
	}

	writeJSON(w, http.StatusOK, TransactionResponse{
		Hash:               tx.Hash,
		Block:              tx.Block,
		Slot:               tx.Slot,
		BlockHeight:        tx.BlockHeight,
		BlockTime:          tx.BlockTime,
		Index:              int(tx.Index),
		OutputAmount:       convertAddressAmounts(tx.OutputAmount),
		Fees:               tx.Fees,
		Deposit:            tx.Deposit,
		TreasuryDonation:   treasuryDonation,
		Size:               tx.Size,
		UtxoCount:          tx.UtxoCount,
		WithdrawalCount:    tx.WithdrawalCount,
		MirCertCount:       tx.MirCertCount,
		DelegationCount:    tx.DelegationCount,
		StakeCertCount:     tx.StakeCertCount,
		PoolUpdateCount:    tx.PoolUpdateCount,
		PoolRetireCount:    tx.PoolRetireCount,
		AssetMintBurnCount: tx.AssetMintBurnCount,
		RedeemerCount:      tx.RedeemerCount,
		ValidContract:      tx.ValidContract,
		InvalidBefore:      tx.InvalidBefore,
		InvalidHereafter:   tx.InvalidHereafter,
	})
}

// transactionRejectionReason returns the reason the mempool declined a
// transaction. The typed rejection carries the cause as a separate error, so
// a rejection wrapped with additional context still reports the mempool's
// reason instead of the wrapper's text. Trimming the sentinel off the front
// of the message is only a fallback for a BlockfrostNode that reports the
// bare sentinel and so has no cause to read.
func transactionRejectionReason(err error) string {
	if rejected, ok := errors.AsType[*TransactionRejectedError](err); ok &&
		rejected.Cause != nil {
		return rejected.Cause.Error()
	}
	return strings.TrimPrefix(
		err.Error(),
		ErrTransactionRejected.Error()+": ",
	)
}

// submitUnsupportedMediaTypeMessage returns the message Blockfrost gives
// when tx/submit refuses a content type. Blockfrost names the refused type
// only for the types its server has a body parser for (JSON, plain text and
// multipart form data) and gives the bare phrase for every other type,
// including a missing or unparseable header.
func submitUnsupportedMediaTypeMessage(mediaType string, err error) string {
	const msg = "Unsupported Media Type"
	if err != nil {
		return msg
	}
	switch mediaType {
	case "application/json", "text/plain", "multipart/form-data":
		return msg + ": " + mediaType
	}
	return msg
}

// handleTransactionSubmit handles POST /api/v0/tx/submit and submits raw
// signed transaction CBOR to the mempool.
func (b *Blockfrost) handleTransactionSubmit(
	w http.ResponseWriter,
	r *http.Request,
) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/cbor" {
		writeError(
			w,
			http.StatusUnsupportedMediaType,
			"Unsupported Media Type",
			submitUnsupportedMediaTypeMessage(mediaType, err),
		)
		return
	}

	txCbor, err := b.readRequestBody(w, r)
	if err != nil {
		// An oversized body is a client error, not a node fault.
		level := slog.LevelError
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			level = slog.LevelDebug
		}
		b.logger.Log(
			r.Context(), level,
			"failed to read transaction submit body",
			"error", err,
		)
		writeBodyReadError(w, err)
		return
	}
	if len(txCbor) == 0 {
		writeError(
			w,
			http.StatusBadRequest,
			"Bad Request",
			"transaction body is empty",
		)
		return
	}

	hash, err := b.node.TransactionSubmit(r.Context(), txCbor)
	if err != nil {
		// Classify node conditions before the rejection: admission runs
		// ledger validation against storage, so a storage fault arrives on
		// the same return as a verdict on the transaction, and answering it
		// 400 would tell the caller to fix a transaction that was never
		// judged.
		if errors.Is(err, ErrLedgerUnavailable) {
			b.logger.Error(
				"transaction submit failed on ledger storage",
				"error", err,
			)
			writeError(
				w,
				http.StatusServiceUnavailable,
				"Service Unavailable",
				"ledger state unavailable",
			)
			return
		}
		if errors.Is(err, ErrTransactionRejected) {
			// The transaction decoded; the mempool declined it. Reporting
			// that as malformed CBOR sends callers looking at their
			// serialization instead of at the rejection, so name the
			// reason. Blockfrost likewise passes the node's rejection
			// through, and an off-chain SDK surfaces this message verbatim
			// to whoever ran the transaction.
			//
			// A rejection is an ordinary client-side condition -- a fee too
			// small, a validity interval that has not started, a script that
			// failed -- so it is logged at Debug for the same reason
			// handleEpochParams logs its expected answers there: at Error
			// level a caller probing submissions fills the log with alerts.
			b.logger.Debug(
				"transaction rejected by the mempool",
				"error", err,
			)
			if rejected, ok := errors.AsType[*TransactionRejectedError](err); ok &&
				rejected.AllInputsSpent {
				writeBadRequest(w, allInputsSpentMessage)
				return
			}
			writeBadRequest(
				w,
				"Transaction rejected: "+transactionRejectionReason(err),
			)
			return
		}
		if errors.Is(err, ErrInvalidTransaction) {
			if message, ok := notACBORListMessage(txCbor); ok {
				writeBadRequest(w, message)
				return
			}
			writeBadRequest(w, "Invalid transaction CBOR.")
			return
		}
		if errors.Is(err, ErrMempoolUnavailable) {
			writeError(
				w,
				http.StatusServiceUnavailable,
				"Service Unavailable",
				"mempool unavailable",
			)
			return
		}
		if errors.Is(err, ErrMempoolFull) {
			writeError(
				w,
				425,
				"Mempool Full",
				"mempool is full, try again later",
			)
			return
		}
		b.logger.Error(
			"failed to submit transaction",
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to submit transaction",
		)
		return
	}

	writeJSON(w, http.StatusOK, hash)
}

// handleTransactionCBOR handles GET /api/v0/txs/{hash}/cbor and returns
// the raw signed transaction CBOR as a hex string.
func (b *Blockfrost) handleTransactionCBOR(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	txCbor, err := b.node.TransactionCBOR(r.Context(), hash)
	if err != nil {
		if errors.Is(err, ErrTransactionNotFound) {
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return
		}
		b.logger.Error(
			"failed to get transaction CBOR",
			"hash", r.PathValue("hash"),
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve transaction CBOR",
		)
		return
	}

	writeJSON(w, http.StatusOK, TransactionCBORResponse{
		CBOR: hex.EncodeToString(txCbor),
	})
}

// handleTransactionMetadata handles GET /api/v0/txs/{hash}/metadata and
// returns transaction metadata labels as JSON values.
func (b *Blockfrost) handleTransactionMetadata(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	rows, err := b.node.TransactionMetadata(r.Context(), hash)
	if err != nil {
		if errors.Is(err, ErrTransactionNotFound) {
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return
		}
		b.logger.Error(
			"failed to get transaction metadata",
			"hash", r.PathValue("hash"),
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve transaction metadata",
		)
		return
	}

	resp := make([]TransactionMetadataResponse, 0, len(rows))
	for _, row := range rows {
		resp = append(resp, TransactionMetadataResponse(row))
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleTransactionMetadataCBOR handles GET /api/v0/txs/{hash}/metadata/cbor
// and returns transaction metadata labels as CBOR values.
func (b *Blockfrost) handleTransactionMetadataCBOR(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	rows, err := b.node.TransactionMetadataCBOR(r.Context(), hash)
	if err != nil {
		if errors.Is(err, ErrTransactionNotFound) {
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return
		}
		b.logger.Error(
			"failed to get transaction metadata CBOR",
			"hash", r.PathValue("hash"),
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve transaction metadata CBOR",
		)
		return
	}

	resp := make([]TransactionMetadataCBORResponse, 0, len(rows))
	for _, row := range rows {
		label, err := strconv.ParseUint(row.Label, 10, 64)
		if err != nil {
			b.logger.Error(
				"failed to parse transaction metadata label",
				"label", row.Label,
				"error", err,
			)
			writeError(
				w,
				http.StatusInternalServerError,
				"Internal Server Error",
				"failed to retrieve transaction metadata CBOR",
			)
			return
		}
		metadata, err := labelledMetadataCbor(label, row.CBORMetadata)
		if err != nil {
			b.logger.Error(
				"failed to encode transaction metadata CBOR",
				"hash", r.PathValue("hash"),
				"error", err,
			)
			writeError(
				w,
				http.StatusInternalServerError,
				"Internal Server Error",
				"failed to retrieve transaction metadata CBOR",
			)
			return
		}
		resp = append(resp, TransactionMetadataCBORResponse{
			Label:        row.Label,
			CborMetadata: byteaHex(metadata),
			Metadata:     metadata,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleTransactionUTXOs handles GET /api/v0/txs/{hash}/utxos and returns
// transaction inputs and outputs.
func (b *Blockfrost) handleTransactionUTXOs(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	utxos, err := b.node.TransactionUTXOs(r.Context(), hash)
	if err != nil {
		if errors.Is(err, ErrTransactionNotFound) {
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return
		}
		b.logger.Error(
			"failed to get transaction UTxOs",
			"hash", r.PathValue("hash"),
			"error", err,
		)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to retrieve transaction UTxOs",
		)
		return
	}

	resp := TransactionUTXOsResponse{
		Hash:    utxos.Hash,
		Inputs:  make([]TransactionInputResponse, 0, len(utxos.Inputs)),
		Outputs: make([]TransactionOutputResponse, 0, len(utxos.Outputs)),
	}
	for _, input := range utxos.Inputs {
		resp.Inputs = append(resp.Inputs, TransactionInputResponse{
			Address:             input.Address,
			Amount:              convertAddressAmounts(input.Amount),
			TxHash:              input.TxHash,
			OutputIndex:         int(input.OutputIndex),
			DataHash:            input.DataHash,
			Collateral:          input.Collateral,
			InlineDatum:         input.InlineDatum,
			ReferenceScriptHash: input.ReferenceScriptHash,
			Reference:           input.Reference,
		})
	}
	for _, output := range utxos.Outputs {
		resp.Outputs = append(resp.Outputs, TransactionOutputResponse{
			Address:             output.Address,
			Amount:              convertAddressAmounts(output.Amount),
			OutputIndex:         int(output.OutputIndex),
			DataHash:            output.DataHash,
			InlineDatum:         output.InlineDatum,
			ReferenceScriptHash: output.ReferenceScriptHash,
			Collateral:          output.Collateral,
			ConsumedByTx:        output.ConsumedByTx,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleTransactionDelegations handles GET /api/v0/txs/{hash}/delegations and
// returns delegation certificates in the transaction.
func (b *Blockfrost) handleTransactionDelegations(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	rows, err := b.node.TransactionDelegations(r.Context(), hash)
	if err != nil {
		b.writeTransactionEndpointError(
			w,
			r,
			err,
			"failed to get transaction delegations",
			"failed to retrieve transaction delegations",
		)
		return
	}

	resp := make([]TransactionDelegationResponse, 0, len(rows))
	for _, row := range rows {
		resp = append(resp, TransactionDelegationResponse(row))
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleTransactionStakeAddresses handles GET /api/v0/txs/{hash}/stakes and
// returns stake registration/deregistration certificates in the transaction.
func (b *Blockfrost) handleTransactionStakeAddresses(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	rows, err := b.node.TransactionStakeAddresses(r.Context(), hash)
	if err != nil {
		b.writeTransactionEndpointError(
			w,
			r,
			err,
			"failed to get transaction stake addresses",
			"failed to retrieve transaction stake addresses",
		)
		return
	}

	resp := make([]TransactionStakeAddressResponse, 0, len(rows))
	for _, row := range rows {
		resp = append(resp, TransactionStakeAddressResponse(row))
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleTransactionWithdrawals handles GET /api/v0/txs/{hash}/withdrawals
// and returns reward withdrawals in the transaction.
func (b *Blockfrost) handleTransactionWithdrawals(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	rows, err := b.node.TransactionWithdrawals(r.Context(), hash)
	if err != nil {
		b.writeTransactionEndpointError(
			w,
			r,
			err,
			"failed to get transaction withdrawals",
			"failed to retrieve transaction withdrawals",
		)
		return
	}

	resp := make([]TransactionWithdrawalResponse, 0, len(rows))
	for _, row := range rows {
		resp = append(resp, TransactionWithdrawalResponse(row))
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleTransactionMIRs handles GET /api/v0/txs/{hash}/mirs and returns MIR
// certificates in the transaction.
func (b *Blockfrost) handleTransactionMIRs(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	rows, err := b.node.TransactionMIRs(r.Context(), hash)
	if err != nil {
		b.writeTransactionEndpointError(
			w,
			r,
			err,
			"failed to get transaction MIR certificates",
			"failed to retrieve transaction MIR certificates",
		)
		return
	}

	resp := make([]TransactionMIRResponse, 0, len(rows))
	for _, row := range rows {
		resp = append(resp, TransactionMIRResponse(row))
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleTransactionPoolUpdates handles GET /api/v0/txs/{hash}/pool_updates
// and returns pool registration certificates in the transaction.
func (b *Blockfrost) handleTransactionPoolUpdates(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	rows, err := b.node.TransactionPoolUpdates(r.Context(), hash)
	if err != nil {
		b.writeTransactionEndpointError(
			w,
			r,
			err,
			"failed to get transaction pool updates",
			"failed to retrieve transaction pool updates",
		)
		return
	}

	resp := make([]TransactionPoolUpdateResponse, 0, len(rows))
	for _, row := range rows {
		resp = append(resp, TransactionPoolUpdateResponse{
			ActiveEpoch:   row.ActiveEpoch,
			CertIndex:     row.CertIndex,
			FixedCost:     row.FixedCost,
			MarginCost:    row.MarginCost,
			Owners:        row.Owners,
			Pledge:        row.Pledge,
			PoolID:        row.PoolID,
			Relays:        transactionPoolRelayResponses(row.Relays),
			RewardAccount: row.RewardAccount,
			VrfKey:        row.VrfKey,
			Metadata:      transactionPoolMetadataResponse(row.Metadata),
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleTransactionPoolRetires handles GET /api/v0/txs/{hash}/pool_retires
// and returns pool retirement certificates in the transaction.
func (b *Blockfrost) handleTransactionPoolRetires(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	rows, err := b.node.TransactionPoolRetires(r.Context(), hash)
	if err != nil {
		b.writeTransactionEndpointError(
			w,
			r,
			err,
			"failed to get transaction pool retires",
			"failed to retrieve transaction pool retires",
		)
		return
	}

	resp := make([]TransactionPoolRetireResponse, 0, len(rows))
	for _, row := range rows {
		resp = append(resp, TransactionPoolRetireResponse(row))
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleTransactionRedeemers handles GET /api/v0/txs/{hash}/redeemers and
// returns Plutus redeemers in the transaction.
func (b *Blockfrost) handleTransactionRedeemers(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	rows, err := b.node.TransactionRedeemers(r.Context(), hash)
	if err != nil {
		b.writeTransactionEndpointError(
			w,
			r,
			err,
			"failed to get transaction redeemers",
			"failed to retrieve transaction redeemers",
		)
		return
	}

	resp := make([]TransactionRedeemerResponse, 0, len(rows))
	for _, row := range rows {
		resp = append(resp, TransactionRedeemerResponse(row))
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleTransactionRequiredSigners handles GET /api/v0/txs/{hash}/required_signers
// and returns the required signing key hashes in the transaction.
func (b *Blockfrost) handleTransactionRequiredSigners(
	w http.ResponseWriter,
	r *http.Request,
) {
	hash, ok := parseTransactionHashOrWriteError(w, r)
	if !ok {
		return
	}

	rows, err := b.node.TransactionRequiredSigners(r.Context(), hash)
	if err != nil {
		b.writeTransactionEndpointError(
			w,
			r,
			err,
			"failed to get transaction required signers",
			"failed to retrieve transaction required signers",
		)
		return
	}

	resp := make([]TransactionRequiredSignerResponse, 0, len(rows))
	for _, row := range rows {
		resp = append(resp, TransactionRequiredSignerResponse(row))
	}
	writeJSON(w, http.StatusOK, resp)
}

func (b *Blockfrost) writeTransactionEndpointError(
	w http.ResponseWriter,
	r *http.Request,
	err error,
	logMessage string,
	clientMessage string,
) {
	if errors.Is(err, ErrTransactionNotFound) {
		writeError(
			w,
			http.StatusNotFound,
			"Not Found",
			"The requested component has not been found.",
		)
		return
	}
	b.logger.Error(
		logMessage,
		"hash", r.PathValue("hash"),
		"error", err,
	)
	writeError(
		w,
		http.StatusInternalServerError,
		"Internal Server Error",
		clientMessage,
	)
}

// parseTransactionHashOrWriteError reads the hash of a /txs/{hash} route.
// A value that is not 64 hex digits names no transaction, so it is not found
// rather than malformed, as the script and datum hash routes answer.
func parseTransactionHashOrWriteError(
	w http.ResponseWriter,
	r *http.Request,
) ([]byte, bool) {
	hash, err := hex.DecodeString(r.PathValue("hash"))
	if err != nil || len(hash) != 32 {
		writeError(
			w,
			http.StatusNotFound,
			"Not Found",
			"The requested component has not been found.",
		)
		return nil, false
	}
	if hasUpperCaseHex(r.PathValue("hash")) {
		writeComponentNotFound(w)
		return nil, false
	}
	return hash, true
}

func parseMempoolHashOrWriteError(
	w http.ResponseWriter,
	r *http.Request,
) ([]byte, bool) {
	hash, err := hex.DecodeString(r.PathValue("hash"))
	if err == nil && len(hash) == 32 {
		return hash, true
	}
	writeError(
		w,
		http.StatusBadRequest,
		"Bad Request",
		"Invalid transaction hash.",
	)
	return nil, false
}

func parsePaginationOrWriteError(
	w http.ResponseWriter,
	r *http.Request,
) (PaginationParams, bool) {
	params, errMsg := ParsePaginationStrict(r)
	if errMsg != "" {
		writeError(w, http.StatusBadRequest, "Bad Request", errMsg)
		return PaginationParams{}, false
	}
	return params, true
}

func parseMetadataLabelOrWriteError(
	w http.ResponseWriter,
	r *http.Request,
) (uint64, bool) {
	value := r.PathValue("label")
	label, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		if labelNamesNothing(value) {
			writeError(
				w,
				http.StatusNotFound,
				"Not Found",
				"The requested component has not been found.",
			)
			return 0, false
		}
		writeError(
			w,
			http.StatusBadRequest,
			"Bad Request",
			"Missing, out of range or malformed label.",
		)
		return 0, false
	}
	return label, true
}

// labelNamesNothing reports a label path value that Blockfrost reads as an
// integer but that no label is stored under: an integer below 2^63 written
// with a sign or a 0x, 0o or 0b prefix rather than in plain decimal digits.
// Any other value that is not plain decimal digits is malformed.
func labelNamesNothing(value string) bool {
	var digits string
	base := 10
	switch {
	case len(value) > 2 && value[0] == '0' &&
		strings.ContainsRune("xX", rune(value[1])):
		digits, base = value[2:], 16
	case len(value) > 2 && value[0] == '0' &&
		strings.ContainsRune("oO", rune(value[1])):
		digits, base = value[2:], 8
	case len(value) > 2 && value[0] == '0' &&
		strings.ContainsRune("bB", rune(value[1])):
		digits, base = value[2:], 2
	case len(value) > 1 && (value[0] == '+' || value[0] == '-'):
		digits = value[1:]
	default:
		return false
	}
	if strings.ContainsAny(digits, "+-_") {
		return false
	}
	n, err := strconv.ParseUint(digits, base, 64)
	if err != nil || n >= 1<<63 {
		return false
	}
	// A negative label other than zero is out of range.
	return value[0] != '-' || n == 0
}

func parseAssetIdentifier(
	asset string,
) (string, []byte, error) {
	const (
		policyIDHexLen        = 56
		maxAssetNameHexLen    = 64
		maxAssetIdentifierLen = policyIDHexLen + maxAssetNameHexLen
	)

	if len(asset) < policyIDHexLen {
		return "", nil, errors.New("asset ID too short")
	}
	if len(asset) > maxAssetIdentifierLen {
		return "", nil, errors.New("asset ID too long")
	}
	policyID := asset[:policyIDHexLen]
	assetNameHex := asset[policyIDHexLen:]
	if len(assetNameHex) > maxAssetNameHexLen {
		return "", nil, errors.New("asset name too long")
	}

	if _, err := hex.DecodeString(policyID); err != nil {
		return "", nil, err
	}
	assetName, err := hex.DecodeString(assetNameHex)
	if errors.Is(err, hex.ErrLength) {
		return "", nil, errAssetIDOddLength
	}
	if err != nil {
		return "", nil, err
	}
	if hasUpperCaseHex(asset) {
		return "", nil, errUpperCaseHex
	}
	return policyID, assetName, nil
}

// errAssetIDOddLength marks an asset ID of hex digits whose asset name has
// an odd number of them. The asset path value is a string with no defined
// syntax, and no hex-encoded asset name has that length, so the ID names no
// asset rather than being malformed.
var errAssetIDOddLength = errors.New("asset ID has an odd number of hex digits")

// writeAssetIdentifierError answers an asset path value parseAssetIdentifier
// refused. Blockfrost answers an odd-length asset ID 404 on /assets/{asset}
// and its history, and 400 on the asset's other routes.
func writeAssetIdentifierError(
	w http.ResponseWriter,
	err error,
	oddLengthNotFound bool,
) {
	if oddLengthNotFound && errors.Is(err, errAssetIDOddLength) {
		writeError(
			w,
			http.StatusNotFound,
			"Not Found",
			"The requested component has not been found.",
		)
		return
	}
	writeError(
		w,
		http.StatusBadRequest,
		"Bad Request",
		"Invalid or malformed asset format.",
	)
}

func parseDRepIdentifier(
	id string,
) (DRepCredential, error) {
	if id == "" {
		return DRepCredential{}, errors.New("empty DRep identifier")
	}
	// The special DReps carry no credential hash.
	switch id {
	case "drep_always_abstain":
		drepType := models.DrepTypeAlwaysAbstain
		return DRepCredential{ID: id, Predefined: &drepType}, nil
	case "drep_always_no_confidence":
		drepType := models.DrepTypeAlwaysNoConfidence
		return DRepCredential{ID: id, Predefined: &drepType}, nil
	}
	// Blockfrost accepts the raw credential hash as hex. Storage uses the
	// raw 28-byte hash for lookup.
	if len(id) == drepCredentialHexLen {
		hash, err := hex.DecodeString(id)
		if err == nil {
			return DRepCredential{
				ID:        id,
				Hash:      hash,
				HasScript: false,
			}, nil
		}
	}

	// Non-hex input must be bech32. The HRP is the readable prefix before
	// the separator "1" (for example, "drep" in "drep1...").
	hrp, data, err := bech32.Decode(id)
	if err != nil {
		return DRepCredential{}, fmt.Errorf("decode DRep bech32: %w", err)
	}
	hrp = strings.ToLower(hrp)
	if hrp != "drep" && hrp != "drep_script" {
		return DRepCredential{}, fmt.Errorf("invalid DRep prefix %q", hrp)
	}
	// Bech32 stores payload data as 5-bit groups. Convert it back to
	// normal 8-bit bytes before checking the credential payload.
	payload, err := bech32.ConvertBits(data, 5, 8, false)
	if err != nil {
		return DRepCredential{}, fmt.Errorf("decode DRep payload: %w", err)
	}

	switch len(payload) {
	case drepCredentialHashLen:
		// A bare hash says what it hashes only through the prefix: CIP-105
		// "drep_script" names a script and "drep" a key. Blockfrost never
		// resolves the "drep" form to a script DRep of the same hash.
		if hrp == "drep_script" {
			// Blockfrost answers a drep_script identifier with the legacy
			// drep form of the same hash.
			legacyID, err := bech32EncodeData("drep", payload)
			if err != nil {
				return DRepCredential{}, fmt.Errorf("encode DRep id: %w", err)
			}
			return DRepCredential{
				ID:                 legacyID,
				Hash:               payload,
				HasScript:          true,
				CredentialTagKnown: true,
			}, nil
		}
		return DRepCredential{
			ID:                 id,
			Hash:               payload,
			HasScript:          false,
			CredentialTagKnown: true,
		}, nil
	case drepCIP129PayloadLen:
		if hrp == "drep_script" {
			return DRepCredential{}, fmt.Errorf(
				"invalid drep_script credential length %d",
				len(payload),
			)
		}
		hasScript, err := parseCIP129DRepScriptFlag(payload[0])
		if err != nil {
			return DRepCredential{}, err
		}
		return DRepCredential{
			ID:                 id,
			Hash:               payload[1:],
			HasScript:          hasScript,
			CredentialTagKnown: true,
			CIP129:             true,
		}, nil
	default:
		return DRepCredential{}, fmt.Errorf(
			"invalid DRep credential length %d",
			len(payload),
		)
	}
}

func parseCIP129DRepScriptFlag(header byte) (bool, error) {
	// CIP-129 header: high nibble is the governance credential kind
	// (0x2 = DRep), low nibble the credential type (0x2 = key hash,
	// 0x3 = script hash) — so 0x22 is a key DRep and 0x23 a script
	// DRep.
	voterType := header >> 4
	credentialNibble := header & 0x0f
	if voterType != 0x2 {
		return false, fmt.Errorf("invalid DRep voter type %d", voterType)
	}
	switch credentialNibble {
	case 0x2:
		return false, nil
	case 0x3:
		return true, nil
	default:
		return false, fmt.Errorf(
			"invalid DRep credential nibble 0x%x",
			credentialNibble,
		)
	}
}

func writeNodeQueryError(
	w http.ResponseWriter,
	err error,
	message string,
) {
	if isUtxoQueryBudgetError(err) {
		writeError(
			w,
			http.StatusBadRequest,
			"Bad Request",
			"The requested UTxO query exceeds the service limit.",
		)
		return
	}
	if errors.Is(err, ErrInvalidAddress) {
		writeError(
			w,
			http.StatusBadRequest,
			"Bad Request",
			"Invalid address for this network or malformed address format.",
		)
		return
	}
	// Blockfrost documents 400 for requests past a service limit; 422 is
	// outside the status set its clients expect from these routes.
	if errors.Is(err, ErrAddressSummaryTooLarge) {
		writeError(
			w,
			http.StatusBadRequest,
			"Bad Request",
			"Address is too large to compute totals for.",
		)
		return
	}
	writeError(
		w,
		http.StatusInternalServerError,
		"Internal Server Error",
		message,
	)
}

func isUtxoQueryBudgetError(err error) bool {
	return errors.Is(err, models.ErrTooManyUtxoResults)
}

func convertAddressAmounts(
	amounts []AddressAmountInfo,
) []AddressAmountResponse {
	ret := make([]AddressAmountResponse, 0, len(amounts))
	for _, amount := range amounts {
		ret = append(ret, AddressAmountResponse(amount))
	}
	return ret
}

func transactionPoolMetadataResponse(
	metadata *TransactionPoolMetadataInfo,
) *TransactionPoolMetadataResponse {
	// Blockfrost left-joins the anchor, so a certificate without one still
	// carries the metadata object, with every field null, never null itself.
	if metadata == nil {
		return &TransactionPoolMetadataResponse{}
	}
	return &TransactionPoolMetadataResponse{
		Hash:        &metadata.Hash,
		URL:         &metadata.URL,
		Ticker:      metadata.Ticker,
		Name:        metadata.Name,
		Description: metadata.Description,
		Homepage:    metadata.Homepage,
	}
}

func transactionPoolRelayResponses(
	relays []TransactionPoolRelayInfo,
) []TransactionPoolRelayResponse {
	ret := make([]TransactionPoolRelayResponse, 0, len(relays))
	for _, relay := range relays {
		ret = append(ret, TransactionPoolRelayResponse{
			DNS:    optionalResponseString(relay.DNS),
			DNSSrv: optionalResponseString(relay.DNSSrv),
			IPv4:   optionalResponseString(relay.IPv4),
			IPv6:   optionalResponseString(relay.IPv6),
			Port:   relay.Port,
		})
	}
	return ret
}

func optionalResponseString(v string) *string {
	if v == "" {
		return nil
	}
	return &v
}

func blockResponse(info BlockInfo) BlockResponse {
	// Blockfrost sums output and fees over the block's transactions, and a
	// sum over none is null rather than zero.
	var output, fees *string
	if info.TxCount > 0 {
		output = &info.Output
		fees = &info.Fees
	}
	var slot, epoch, epochSlot, height *uint64
	switch {
	case info.IsGenesis:
	case info.IsEpochBoundary:
		epoch = &info.Epoch
	default:
		slot, epoch, epochSlot, height = &info.Slot, &info.Epoch,
			&info.EpochSlot, &info.Height
	}
	var previousBlock *string
	if info.PreviousBlock != "" {
		previousBlock = &info.PreviousBlock
	}
	return BlockResponse{
		Hash:          info.Hash,
		Slot:          slot,
		Epoch:         epoch,
		EpochSlot:     epochSlot,
		Height:        height,
		Time:          info.Time,
		Size:          info.Size,
		TxCount:       info.TxCount,
		SlotLeader:    info.SlotLeader,
		PreviousBlock: previousBlock,
		Confirmations: info.Confirmations,
		Output:        output,
		Fees:          fees,
		BlockVRF:      info.BlockVRF,
		OPCert:        info.OPCert,
		OPCertCounter: info.OPCertCounter,
		NextBlock:     info.NextBlock,
	}
}

func protocolParamsResponse(
	info ProtocolParamsInfo,
) ProtocolParamsResponse {
	return ProtocolParamsResponse{
		Epoch:                 info.Epoch,
		MinFeeA:               info.MinFeeA,
		MinFeeB:               info.MinFeeB,
		MaxBlockSize:          info.MaxBlockSize,
		MaxTxSize:             info.MaxTxSize,
		MaxBlockHeaderSize:    info.MaxBlockHeaderSize,
		KeyDeposit:            info.KeyDeposit,
		PoolDeposit:           info.PoolDeposit,
		EMax:                  info.EMax,
		NOpt:                  info.NOpt,
		A0:                    info.A0,
		Rho:                   info.Rho,
		Tau:                   info.Tau,
		ProtocolMajorVer:      info.ProtocolMajorVer,
		ProtocolMinorVer:      info.ProtocolMinorVer,
		MinPoolCost:           info.MinPoolCost,
		CoinsPerUtxoSize:      info.CoinsPerUtxoSize,
		CoinsPerUtxoWord:      info.CoinsPerUtxoSize,
		CostModels:            info.CostModels,
		PriceMem:              info.PriceMem,
		PriceStep:             info.PriceStep,
		MaxTxExMem:            info.MaxTxExMem,
		MaxTxExSteps:          info.MaxTxExSteps,
		MaxBlockExMem:         info.MaxBlockExMem,
		MaxBlockExSteps:       info.MaxBlockExSteps,
		MaxValSize:            info.MaxValSize,
		CollateralPercent:     info.CollateralPercent,
		MaxCollateralInputs:   info.MaxCollateralInputs,
		MinUtxo:               info.MinUtxo,
		Nonce:                 info.Nonce,
		DecentralisationParam: info.DecentralisationParam,
		ExtraEntropy:          info.ExtraEntropy,
		// Conway-era governance and reference-script parameters. nil for
		// pre-Conway eras, where they serialize as JSON null.
		PvtMotionNoConfidence:    info.PvtMotionNoConfidence,
		PvtCommitteeNormal:       info.PvtCommitteeNormal,
		PvtCommitteeNoConfidence: info.PvtCommitteeNoConfidence,
		PvtHardForkInitiation:    info.PvtHardForkInitiation,
		DvtMotionNoConfidence:    info.DvtMotionNoConfidence,
		DvtCommitteeNormal:       info.DvtCommitteeNormal,
		DvtCommitteeNoConfidence: info.DvtCommitteeNoConfidence,
		DvtUpdateToConstitution:  info.DvtUpdateToConstitution,
		DvtHardForkInitiation:    info.DvtHardForkInitiation,
		DvtPPNetworkGroup:        info.DvtPPNetworkGroup,
		DvtPPEconomicGroup:       info.DvtPPEconomicGroup,
		DvtPPTechnicalGroup:      info.DvtPPTechnicalGroup,
		DvtPPGovGroup:            info.DvtPPGovGroup,
		DvtTreasuryWithdrawal:    info.DvtTreasuryWithdrawal,
		CommitteeMinSize:         info.CommitteeMinSize,
		CommitteeMaxTermLength:   info.CommitteeMaxTermLength,
		GovActionLifetime:        info.GovActionLifetime,
		GovActionDeposit:         info.GovActionDeposit,
		DrepDeposit:              info.DRepDeposit,
		DrepActivity:             info.DRepActivity,
		// Blockfrost exposes the pool-voting security-group threshold under
		// both the legacy "pvtpp_security_group" key and the current
		// "pvt_p_p_security_group" key; populate both from the same value.
		PvtppSecurityGroup:         info.PvtPPSecurityGroup,
		PvtPPSecurityGroup:         info.PvtPPSecurityGroup,
		MinFeeRefScriptCostPerByte: info.MinFeeRefScriptCostPerByte,
		CostModelsRaw:              info.CostModelsRaw,
	}
}

func (b *Blockfrost) handleAccount(
	w http.ResponseWriter,
	r *http.Request,
) {
	account, err := b.node.Account(r.Context(), r.PathValue("stake_address"))
	if err != nil {
		b.writeAccountError(w, err, "failed to retrieve account")
		return
	}
	writeJSON(w, http.StatusOK, AccountResponse(account))
}

func handlePaginatedAccountRequest[Item, Response any](
	b *Blockfrost,
	w http.ResponseWriter,
	r *http.Request,
	fetch func(context.Context, string, PaginationParams) ([]Item, int, error),
	convert func(Item) Response,
	errorMessage string,
) {
	params, ok := parsePaginationOrWriteError(w, r)
	if !ok {
		return
	}
	items, total, err := fetch(r.Context(), r.PathValue("stake_address"), params)
	if err != nil {
		b.writeAccountError(w, err, errorMessage)
		return
	}
	SetPaginationHeaders(w, total, params)
	resp := make([]Response, len(items))
	for i, item := range items {
		resp[i] = convert(item)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (b *Blockfrost) handleAccountAssociatedAddresses(
	w http.ResponseWriter,
	r *http.Request,
) {
	params, ok := parsePaginationOrWriteError(w, r)
	if !ok {
		return
	}
	// The page and the total each aggregate the credential's whole
	// address_transaction history, so the route shares the whole-history scan
	// pool. Bad pagination is rejected above so it never holds a slot.
	items, total, err := b.node.AccountAssociatedAddresses(
		r.Context(), r.PathValue("stake_address"), params,
	)
	if err != nil {
		b.writeAccountError(w, err, "failed to retrieve account addresses")
		return
	}
	SetPaginationHeaders(w, total, params)
	resp := make([]AccountAssociatedAddressResponse, len(items))
	for i, item := range items {
		resp[i] = AccountAssociatedAddressResponse(item)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (b *Blockfrost) handleAccountDelegationHistory(
	w http.ResponseWriter,
	r *http.Request,
) {
	handlePaginatedAccountRequest(
		b, w, r, b.node.AccountDelegationHistory,
		func(item AccountDelegationHistoryInfo) AccountDelegationHistoryResponse {
			return AccountDelegationHistoryResponse(item)
		},
		"failed to retrieve account delegation history",
	)
}

func (b *Blockfrost) handleAccountRegistrationHistory(
	w http.ResponseWriter,
	r *http.Request,
) {
	handlePaginatedAccountRequest(
		b, w, r, b.node.AccountRegistrationHistory,
		func(item AccountRegistrationHistoryInfo) AccountRegistrationHistoryResponse {
			return AccountRegistrationHistoryResponse(item)
		},
		"failed to retrieve account registration history",
	)
}

func (b *Blockfrost) handleAccountRewardHistory(
	w http.ResponseWriter,
	r *http.Request,
) {
	handlePaginatedAccountRequest(
		b, w, r, b.node.AccountRewardHistory,
		func(item AccountRewardHistoryInfo) AccountRewardHistoryResponse {
			return AccountRewardHistoryResponse(item)
		},
		"failed to retrieve account reward history",
	)
}

func (b *Blockfrost) writeAccountError(
	w http.ResponseWriter,
	err error,
	internalMessage string,
) {
	if b.writeTipUnavailable(w, err) {
		return
	}
	switch {
	case errors.Is(err, context.Canceled):
		// The client is gone, so there is nobody to answer.
	case errors.Is(err, ErrInvalidStakeAddress):
		writeError(
			w,
			http.StatusBadRequest,
			"Bad Request",
			"Invalid or malformed stake address format.",
		)
	case errors.Is(err, models.ErrAccountNotFound):
		writeError(
			w,
			http.StatusNotFound,
			"Not Found",
			"The requested component has not been found.",
		)
	default:
		b.logger.Error(internalMessage, "error", err)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			internalMessage,
		)
	}
}

// labelledMetadataCbor is the hex CBOR db-sync stores for one metadata
// label, which Blockfrost serves: a single-entry map from the label to its
// value, not the value alone.
func labelledMetadataCbor(label uint64, valueHex string) (string, error) {
	value, err := hex.DecodeString(valueHex)
	if err != nil {
		return "", fmt.Errorf("metadata label %d value: %w", label, err)
	}
	encoded, err := cbor.Encode(
		map[uint64]cbor.RawMessage{label: cbor.RawMessage(value)},
	)
	if err != nil {
		return "", fmt.Errorf("encode metadata label %d: %w", label, err)
	}
	return hex.EncodeToString(encoded), nil
}

// byteaHex renders hex as PostgreSQL's bytea text output, "\\x" and the hex
// digits, which the deprecated cbor_metadata field carries.
func byteaHex(hexDigits string) *string {
	ret := `\x` + hexDigits
	return &ret
}
