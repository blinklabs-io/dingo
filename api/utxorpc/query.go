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

package utxorpc

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	dledger "github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	utxorpcCardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	query "github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
)

// queryServiceServer implements the QueryService API
type queryServiceServer struct {
	queryconnect.UnimplementedQueryServiceHandler
	utxorpc *Utxorpc
	// version is the schema version the service answers in.
	version wireVersion
}

// ErrByronProtocolParams reports that the ledger holds no current protocol
// parameters because the chain is still in its Byron prefix. Byron carries no
// protocol-parameter CBOR, so this is an expected state during a from-genesis
// synchronization rather than a node fault, and no Shelley-shaped parameters
// may be substituted for it.
var ErrByronProtocolParams = errors.New(
	"protocol parameters unavailable in the Byron era",
)

func extractSearchPredicatePatterns(
	predicate *query.UtxoPredicate,
) (*utxorpcCardano.AddressPattern, *utxorpcCardano.AssetPattern) {
	if predicate == nil {
		return nil, nil
	}
	match := predicate.GetMatch()
	if match == nil {
		return nil, nil
	}
	cardanoMatch := match.GetCardano()
	if cardanoMatch == nil {
		return nil, nil
	}
	return cardanoMatch.GetAddress(), cardanoMatch.GetAsset()
}

// searchUtxosMatchAllAddresses is true when the query must not filter by
// payment/stake keys: the predicate sets no address field. An absent or empty
// address pattern does not constrain the address, with or without an asset
// pattern.
func searchUtxosMatchAllAddresses(
	addressPattern *utxorpcCardano.AddressPattern,
) bool {
	return !addressPatternHasConstraint(addressPattern)
}

func effectiveSearchUtxosMaxItems(requested, maxAllowed int32) int32 {
	if requested != 0 {
		return requested
	}
	return maxAllowed
}

func parseSearchUtxosStartToken(
	startToken string,
) (*models.UtxoOrderingCursor, error) {
	if startToken == "" {
		return nil, nil
	}
	parts := strings.Split(startToken, ":")
	if len(parts) != 4 {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			errors.New(
				"invalid start_token: expected slot:block_index:output_idx:tx_id",
			),
		)
	}

	cursorSlot, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			errors.New("invalid start_token slot"),
		)
	}

	cursorBlockIndex, err := strconv.ParseUint(parts[1], 10, 32)
	if err != nil {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			errors.New("invalid start_token block_index"),
		)
	}

	cursorOutputIdx, err := strconv.ParseUint(parts[2], 10, 32)
	if err != nil {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			errors.New("invalid start_token output_idx"),
		)
	}

	cursorTxId, err := hex.DecodeString(parts[3])
	if err != nil || len(cursorTxId) != 32 {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			errors.New("invalid start_token tx_id"),
		)
	}

	return &models.UtxoOrderingCursor{
		Slot:       cursorSlot,
		BlockIndex: uint32(cursorBlockIndex),
		OutputIdx:  uint32(cursorOutputIdx),
		TxId:       cursorTxId,
	}, nil
}

func searchUtxoModelToAnyData(
	version wireVersion,
	utxo *models.UtxoWithOrdering,
) (*query.AnyUtxoData, error) {
	var aud query.AnyUtxoData
	ret, err := utxo.Decode()
	if err != nil {
		return nil, err
	}
	if ret == nil {
		return nil, errors.New("decode returned empty utxo")
	}
	tmpUtxo, err := version.cardanoOutput(ret)
	if err != nil {
		return nil, fmt.Errorf("failed to convert UTxO: %w", err)
	}
	audc := query.AnyUtxoData_Cardano{
		Cardano: tmpUtxo,
	}
	aud.NativeBytes = utxo.Cbor
	aud.TxoRef = &query.TxoRef{
		Hash:  utxo.TxId,
		Index: utxo.OutputIdx,
	}
	if audc.Cardano.GetDatum() != nil {
		isAllZeroes := true
		for _, b := range audc.Cardano.GetDatum().GetHash() {
			if b != 0 {
				isAllZeroes = false
				break
			}
		}
		if isAllZeroes {
			audc.Cardano.Datum = nil
		}
	}
	aud.ParsedState = &audc
	return &aud, nil
}

// searchUtxoAddressPatterns is the query form of an address pattern: none
// for a pattern that sets no field or that no address can satisfy, else the
// pattern itself. A part that is not 28 bytes or an exact address that does
// not decode equals no address component, so, as in cardano-node's address
// matcher, the pattern matches nothing rather than failing the request.
func searchUtxoAddressPatterns(
	addressPattern *utxorpcCardano.AddressPattern,
) []models.UtxoAddressPattern {
	if !addressPatternHasConstraint(addressPattern) ||
		addressPatternUnsatisfiable(addressPattern) {
		return nil
	}
	return []models.UtxoAddressPattern{{
		ExactAddress:   addressPattern.GetExactAddress(),
		PaymentPart:    addressPattern.GetPaymentPart(),
		DelegationPart: addressPattern.GetDelegationPart(),
	}}
}

// ReadParams
func (s *queryServiceServer) ReadParams(
	ctx context.Context,
	req *connect.Request[query.ReadParamsRequest],
) (*connect.Response[query.ReadParamsResponse], error) {
	mask, err := newResponseMask(
		req.Msg.GetFieldMask(),
		&query.ReadParamsResponse{},
		s.version,
	)
	if err != nil {
		return nil, err
	}
	s.utxorpc.config.Logger.Info(
		"Got a ReadParams request",
		"field_mask_paths", len(req.Msg.GetFieldMask().GetPaths()),
	)
	resp := &query.ReadParamsResponse{}

	// The reporting parameters omit any synthetic (not-yet-real) PlutusV2
	// cost model, matching what a real cardano-node reports. The tip comes
	// from the same snapshot, so it names the epoch they are current in.
	protoParams, tip := s.utxorpc.config.LedgerState.CurrentPParamsForReportingAndTip()
	if protoParams == nil {
		// Byron carries no protocol-parameter CBOR, so a genuine Byron
		// prefix reaches this during a from-genesis sync. FailedPrecondition
		// tells the caller the chain is not yet in a state that can answer,
		// which is the truth; Unavailable would invite a retry loop across
		// what can be days of synchronization. Report no tip: there is no
		// useful tip to pair with an absent parameter set.
		return nil, connect.NewError(
			connect.CodeFailedPrecondition,
			ErrByronProtocolParams,
		)
	}

	// Get chain point (slot, hash, and height)
	br, err := s.utxorpc.blockRefFromTip(tip)
	if err != nil {
		return nil, err
	}

	// Set up response parameters
	tmpPparams, err := protoParams.Utxorpc()
	if err != nil {
		return nil, fmt.Errorf("convert pparams: %w", err)
	}
	acpc := &query.AnyChainParams_Cardano{
		Cardano: tmpPparams,
	}
	resp.LedgerTip = &query.ChainPoint{
		Slot:      br.Slot,
		Hash:      br.Hash,
		Height:    br.Height,
		Timestamp: br.Timestamp,
	}
	resp.Values = &query.AnyChainParams{
		Params: acpc,
	}
	mask.apply(resp)
	return connect.NewResponse(resp), nil
}

// ReadEraSummary
func (s *queryServiceServer) ReadEraSummary(
	ctx context.Context,
	req *connect.Request[query.ReadEraSummaryRequest],
) (*connect.Response[query.ReadEraSummaryResponse], error) {
	mask, err := newResponseMask(
		req.Msg.GetFieldMask(),
		&query.ReadEraSummaryResponse{},
		s.version,
	)
	if err != nil {
		return nil, err
	}
	s.utxorpc.config.Logger.Info(
		"Got a ReadEraSummary request",
		"field_mask_paths", len(req.Msg.GetFieldMask().GetPaths()),
	)

	// Fetched chain system start time from shelley genesis
	systemStart, err := s.utxorpc.config.LedgerState.SystemStart()
	if err != nil {
		return nil, fmt.Errorf("get system start: %w", err)
	}
	// converts system start time to milliseconds
	systemStartMs := systemStart.UnixMilli()
	if systemStartMs < 0 {
		return nil, errors.New("system start is before unix epoch")
	}
	// Load all epochs from the database
	epochs, err := s.utxorpc.config.LedgerState.GetEpochs()
	if err != nil {
		return nil, fmt.Errorf("get epochs: %w", err)
	}
	if len(epochs) == 0 {
		return nil, errors.New("no epochs available for era summary")
	}
	// rearrange the order of epochs by start slot
	sort.Slice(epochs, func(i, j int) bool {
		return epochs[i].StartSlot < epochs[j].StartSlot
	})

	summaries := make([]*utxorpcCardano.EraSummary, 0, len(epochs))
	summaryByEra := map[uint]*utxorpcCardano.EraSummary{}
	timespanMs := uint64(0)
	baseMs := uint64(systemStartMs)
	var lastEraId uint
	var hasLastEra bool

	for _, epoch := range epochs {
		if !hasLastEra || epoch.EraId != lastEraId {
			eraDescriptor := eras.GetEraById(epoch.EraId)
			if eraDescriptor == nil {
				return nil, fmt.Errorf("unknown era ID %d", epoch.EraId)
			}
			// Build the start boundary for the era using current accumulated time and epoch metadata
			startBoundary := &utxorpcCardano.EraBoundary{
				Time:  baseMs + timespanMs,
				Slot:  epoch.StartSlot,
				Epoch: epoch.EpochId,
			}
			// Create a new era summary when era changes
			// cardano-node reports era names in lower case.
			summary := &utxorpcCardano.EraSummary{
				Name:  strings.ToLower(eraDescriptor.Name),
				Start: startBoundary,
			}
			// Get the protocol params for the era epoch
			pparams, err := s.utxorpc.config.LedgerState.GetPParamsForEpoch(
				epoch.EpochId,
				*eraDescriptor,
			)
			if err != nil {
				return nil, fmt.Errorf(
					"get protocol params for era %s epoch %d: %w",
					eraDescriptor.Name,
					epoch.EpochId,
					err,
				)
			}
			// Converts params into utxorpc form
			if pparams != nil {
				tmpParams, err := pparams.Utxorpc()
				if err != nil {
					return nil, fmt.Errorf(
						"convert protocol params for era %s: %w",
						eraDescriptor.Name,
						err,
					)
				}
				summary.ProtocolParams = tmpParams
			}
			// Sets the previous era end boundary to current era start boundary
			if hasLastEra {
				prevSummary := summaryByEra[lastEraId]
				if prevSummary != nil && prevSummary.GetEnd() == nil {
					prevSummary.End = &utxorpcCardano.EraBoundary{
						Time:  startBoundary.GetTime(),
						Slot:  startBoundary.GetSlot(),
						Epoch: startBoundary.GetEpoch(),
					}
				}
			}
			summaries = append(summaries, summary)
			summaryByEra[epoch.EraId] = summary
			lastEraId = epoch.EraId
			hasLastEra = true
		}
		epochDurationMs := uint64(
			epoch.SlotLength,
		) * uint64(
			epoch.LengthInSlots,
		)
		timespanMs += epochDurationMs
	}
	// A known transition bounds the current era and lists the next from that
	// bound, before the chain has any epoch of it.
	nextEraID, nextStart, known, err := s.utxorpc.config.LedgerState.
		NextEraStart(ctx)
	if err != nil {
		return nil, fmt.Errorf("get next era start: %w", err)
	}
	if known && nextEraID > lastEraId {
		nextEra := eras.GetEraById(nextEraID)
		if nextEra == nil {
			return nil, fmt.Errorf("unknown era ID %d", nextEraID)
		}
		// #nosec G115 -- a bound is never before the system start
		boundMs := baseMs + uint64(nextStart.RelativeTime/time.Millisecond)
		bound := func() *utxorpcCardano.EraBoundary {
			return &utxorpcCardano.EraBoundary{
				Time:  boundMs,
				Slot:  nextStart.Slot,
				Epoch: nextStart.Epoch,
			}
		}
		summaries[len(summaries)-1].End = bound()
		summaries = append(summaries, &utxorpcCardano.EraSummary{
			Name:  strings.ToLower(nextEra.Name),
			Start: bound(),
		})
	}

	resp := &query.ReadEraSummaryResponse{
		Summary: &query.ReadEraSummaryResponse_Cardano{
			Cardano: &utxorpcCardano.EraSummaries{
				Summaries: summaries,
			},
		},
	}
	mask.apply(resp)
	return connect.NewResponse(resp), nil
}

// utxoRefKey builds a comparable map key for a (tx hash, output index) UTxO
// reference; models.UtxoId embeds a []byte and so cannot be used as a map
// key directly.
func utxoRefKey(hash []byte, idx uint32) string {
	return string(hash) + ":" + strconv.FormatUint(uint64(idx), 10)
}

// uniqueTxoRefs returns keys without repeats, keeping each key's first
// position.
func uniqueTxoRefs(keys []*query.TxoRef) []*query.TxoRef {
	seen := make(map[string]struct{}, len(keys))
	out := make([]*query.TxoRef, 0, len(keys))
	for _, txo := range keys {
		k := utxoRefKey(txo.GetHash(), txo.GetIndex())
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, txo)
	}
	return out
}

// ReadUtxos
func (s *queryServiceServer) ReadUtxos(
	ctx context.Context,
	req *connect.Request[query.ReadUtxosRequest],
) (*connect.Response[query.ReadUtxosResponse], error) {
	mask, err := newResponseMask(
		req.Msg.GetFieldMask(),
		&query.AnyUtxoData{},
		s.version,
	)
	if err != nil {
		return nil, err
	}
	keys := req.Msg.GetKeys() // []*TxoRef

	// Enforce request size limit
	if s.utxorpc.config.MaxUtxoKeys > 0 &&
		len(keys) > s.utxorpc.config.MaxUtxoKeys {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			fmt.Errorf(
				"too many UTxO keys: %d exceeds maximum of %d",
				len(keys),
				s.utxorpc.config.MaxUtxoKeys,
			),
		)
	}

	s.utxorpc.config.Logger.Info(
		"Got a ReadUtxos request",
		"keys", len(keys),
	)
	for _, txo := range keys {
		if len(txo.GetHash()) != 32 {
			return nil, connect.NewError(
				connect.CodeInvalidArgument,
				errors.New("transaction hash must be 32 bytes"),
			)
		}
	}
	if err := s.requireReadyRefs(); err != nil {
		return nil, err
	}
	release, err := s.utxorpc.acquireBulk(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	budget := byteBudget{limit: s.utxorpc.config.MaxResponseBytes}
	resp := &query.ReadUtxosResponse{}

	// The keys name a set of outputs, as in cardano-node's UTxO map query:
	// a repeated key returns its output once, at its first position.
	keys = uniqueTxoRefs(keys)
	// Resolve all requested refs in a single batch, then correlate results
	// back to each requested key below.
	refs := make([]models.UtxoId, len(keys))
	for i, txo := range keys {
		refs[i] = models.UtxoId{Hash: txo.GetHash(), Idx: txo.GetIndex()}
	}
	utxos, tip, err := s.utxorpc.queryDB().UtxosByRefsBounded(
		ctx,
		refs,
		s.version.storedBytesLimit(budget.limit),
	)
	if err != nil {
		if errors.Is(err, database.ErrUtxoBytesExceeded) {
			return nil, budget.exceeded()
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, readStateContextError(ctxErr)
		}
		if _, ok := errors.AsType[*connect.Error](err); ok {
			return nil, err
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	utxoByRef := make(map[string]*models.Utxo, len(utxos))
	for i := range utxos {
		utxoByRef[utxoRefKey(utxos[i].TxId, utxos[i].OutputIdx)] = &utxos[i]
	}

	// A spent or unknown output is left out of the response rather than
	// failing the request, as cardano-node and Dolos do.
	for _, txo := range keys {
		utxo, ok := utxoByRef[utxoRefKey(txo.GetHash(), txo.GetIndex())]
		if !ok {
			continue
		}
		charge := s.version.storedBytesCharge(len(utxo.Cbor))
		if !budget.fits(charge) {
			return nil, budget.exceeded()
		}
		budget.add(charge)
		var aud query.AnyUtxoData
		ret, err := utxo.Decode()
		if err != nil {
			return nil, err
		}
		if ret == nil {
			return nil, errors.New("decode returned empty utxo")
		}
		tmpUtxo, err := s.version.cardanoOutput(ret)
		if err != nil {
			return nil, fmt.Errorf("failed to convert UTxO: %w", err)
		}
		audc := query.AnyUtxoData_Cardano{
			Cardano: tmpUtxo,
		}
		aud.NativeBytes = utxo.Cbor
		aud.TxoRef = txo

		if audc.Cardano.GetDatum() != nil {
			// Check if Datum.Hash is all zeroes
			isAllZeroes := true
			for _, b := range audc.Cardano.GetDatum().GetHash() {
				if b != 0 {
					isAllZeroes = false
					break
				}
			}
			if isAllZeroes {
				// No actual datum; set Datum to nil to omit it
				audc.Cardano.Datum = nil
			}
		}
		aud.ParsedState = &audc
		resp.Items = append(resp.Items, &aud)
	}

	resp.LedgerTip, err = s.ledgerTipPoint(tip)
	if err != nil {
		return nil, err
	}

	applyEach(mask, resp.GetItems())
	return connect.NewResponse(resp), nil
}

// searchUtxosLedgerTip returns the current tip as a ChainPoint for SearchUtxos responses.
func (s *queryServiceServer) searchUtxosLedgerTip() (*query.ChainPoint, error) {
	tip, err := s.queryTip()
	if err != nil {
		return nil, err
	}
	return s.ledgerTipPoint(tip)
}

// ledgerTipPoint is tip as the ledger_tip of a query response.
func (s *queryServiceServer) ledgerTipPoint(
	tip ochainsync.Tip,
) (*query.ChainPoint, error) {
	br, err := s.utxorpc.blockRefFromTip(tip)
	if err != nil {
		return nil, err
	}
	return &query.ChainPoint{
		Slot:      br.Slot,
		Hash:      br.Hash,
		Height:    br.Height,
		Timestamp: br.Timestamp,
	}, nil
}

// SearchUtxos
func (s *queryServiceServer) SearchUtxos(
	ctx context.Context,
	req *connect.Request[query.SearchUtxosRequest],
) (*connect.Response[query.SearchUtxosResponse], error) {
	mask, err := newResponseMask(
		req.Msg.GetFieldMask(),
		&query.AnyUtxoData{},
		s.version,
	)
	if err != nil {
		return nil, err
	}
	predicate := req.Msg.GetPredicate()   // *UtxoPredicate
	startToken := req.Msg.GetStartToken() // string
	maxItems := req.Msg.GetMaxItems()     // int32

	maxAllowed := int32(
		s.utxorpc.config.MaxHistoryItems,
	) // #nosec G115 -- DefaultMaxHistoryItems (10000)
	if maxItems < 0 {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			fmt.Errorf("maxItems %d must not be negative", maxItems),
		)
	}
	if maxItems > maxAllowed {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			fmt.Errorf(
				"maxItems %d exceeds maximum of %d",
				maxItems,
				maxAllowed,
			),
		)
	}
	effectiveMax := effectiveSearchUtxosMaxItems(maxItems, maxAllowed)

	var (
		matchAllAddresses bool
		addressPatterns   []models.UtxoAddressPattern
		filterByAsset     bool
		assetPolicy       []byte
		assetName         []byte
		anyAsset          []models.UtxoAssetPattern
		outputFilter      func(gledger.TransactionOutput) bool
	)
	if node := utxoPredicateFromProto(predicate); node != nil &&
		!node.plainMatch() {
		// not, all_of and any_of have no query form: read a superset of the
		// outputs the predicate can match through the query's address and
		// asset fields, and evaluate the predicate on each one.
		candidates := utxoPredicateCandidates(node, 0)
		matchAllAddresses = candidates.all
		addressPatterns = candidates.patterns
		anyAsset = candidates.assets
		if !candidates.none() {
			outputFilter = func(out gledger.TransactionOutput) bool {
				return s.utxorpc.evalUtxoPredicate(out, node, 0) == predMatch
			}
		}
	} else {
		addressPattern, assetPattern := extractSearchPredicatePatterns(
			predicate,
		)
		// Address resolution for a nil predicate or a lone match:
		// - no address field set → scan all live UTxOs; still limited by
		//   max_items and the optional asset filter.
		// - one or more decoded addresses → OR of those constraints.
		matchAllAddresses = searchUtxosMatchAllAddresses(addressPattern)
		addressPatterns = searchUtxoAddressPatterns(addressPattern)
		if len(addressPattern.GetPaymentPart()) > 0 {
			// The payment index keys a Byron output by its root, which
			// exact-address reads rely on, so the read returns Byron
			// candidates that a payment part must not match. Filtering
			// them per candidate keeps pages full and cursors advancing.
			// No index keys an output by a zero stake key hash, so a
			// delegation part needs no such filter.
			outputFilter = func(out gledger.TransactionOutput) bool {
				return addressHasPaymentPart(out.Address())
			}
		}
		switch {
		case assetPattern == nil:
		case len(assetPattern.GetPolicyId()) == 0:
			// A name alone, or no field, matches under every policy; the
			// holdings of the matching identities still bound the read.
			anyAsset = []models.UtxoAssetPattern{
				utxoAssetPattern(assetPattern),
			}
		default:
			filterByAsset = true
			assetPolicy = assetPattern.GetPolicyId()
			assetName = assetPattern.GetAssetName()
		}
	}

	after, err := parseSearchUtxosStartToken(startToken)
	if err != nil {
		return nil, err
	}

	s.utxorpc.config.Logger.Info(
		"Got a SearchUtxos request",
		"has_predicate", predicate != nil,
		"has_start_token", startToken != "",
		"max_items", maxItems,
		"effective_max_items", effectiveMax,
	)
	resp := &query.SearchUtxosResponse{}

	if err := s.requireReady(ReadinessCurrent); err != nil {
		return nil, err
	}

	if (!matchAllAddresses && len(addressPatterns) == 0) || effectiveMax == 0 {
		resp.LedgerTip, err = s.searchUtxosLedgerTip()
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(resp), nil
	}

	release, err := s.utxorpc.acquireBulk(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	utxoQ := &models.UtxoWithOrderingQuery{
		MatchAllAddresses: matchAllAddresses,
		AddressPatterns:   addressPatterns,
		After:             after,
		Limit:             int(effectiveMax) + 1,
		FilterByAsset:     filterByAsset,
		AssetPolicyID:     assetPolicy,
		AssetName:         assetName,
		AnyAsset:          anyAsset,
		OutputFilter:      outputFilter,
	}

	page, tip, err := s.utxorpc.queryDB().UtxosByAddressBoundedPage(
		ctx,
		utxoQ,
		int(maxAllowed)+1,
		s.version.storedBytesLimit(s.utxorpc.responseByteLimit()),
	)
	if err != nil {
		return nil, err
	}

	pageCap := int(effectiveMax)
	utxos, cursor := trimSearchUtxoPage(page, pageCap)
	items := make([]*query.AnyUtxoData, 0, len(utxos))
	for i := range utxos {
		aud, err := searchUtxoModelToAnyData(s.version, &utxos[i])
		if err != nil {
			return nil, err
		}
		items = append(items, aud)
	}
	resp.Items = items
	if cursor != nil {
		resp.NextToken = fmt.Sprintf(
			"%d:%d:%d:%x",
			cursor.Slot,
			cursor.BlockIndex,
			cursor.OutputIdx,
			cursor.TxId,
		)
	}

	resp.LedgerTip, err = s.ledgerTipPoint(tip)
	if err != nil {
		return nil, err
	}
	applyEach(mask, resp.GetItems())
	return connect.NewResponse(resp), nil
}

func trimSearchUtxoPage(
	page models.UtxoAddressPage,
	pageCap int,
) ([]models.UtxoWithOrdering, *models.UtxoOrderingCursor) {
	if len(page.Utxos) <= pageCap {
		return page.Utxos, page.Next
	}
	utxos := page.Utxos[:pageCap]
	last := utxos[len(utxos)-1]
	return utxos, &models.UtxoOrderingCursor{
		Slot: last.TxSlot, BlockIndex: last.TxBlockIndex,
		OutputIdx: last.OutputIdx, TxId: last.TxId,
	}
}

// ReadData
func (s *queryServiceServer) ReadData(
	ctx context.Context,
	req *connect.Request[query.ReadDataRequest],
) (*connect.Response[query.ReadDataResponse], error) {
	mask, err := newResponseMask(
		req.Msg.GetFieldMask(),
		&query.AnyChainDatum{},
		s.version,
	)
	if err != nil {
		return nil, err
	}
	keys := req.Msg.GetKeys() // [][]byte

	// Enforce request size limit
	if s.utxorpc.config.MaxDataKeys > 0 &&
		len(keys) > s.utxorpc.config.MaxDataKeys {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			fmt.Errorf(
				"too many data keys: %d exceeds maximum of %d",
				len(keys),
				s.utxorpc.config.MaxDataKeys,
			),
		)
	}

	for _, key := range keys {
		if len(key) != lcommon.Blake2b256Size {
			return nil, connect.NewError(
				connect.CodeInvalidArgument,
				fmt.Errorf(
					"datum key %x is %d bytes, want %d",
					key,
					len(key),
					lcommon.Blake2b256Size,
				),
			)
		}
	}

	s.utxorpc.config.Logger.Info(
		"Got a ReadData request",
		"keys", len(keys),
	)
	if err := s.requireReady(ReadinessDatumIndex); err != nil {
		return nil, err
	}
	release, err := s.utxorpc.acquireBulk(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	budget := byteBudget{limit: s.utxorpc.config.MaxResponseBytes}
	resp := &query.ReadDataResponse{}

	// Look each distinct hash up once, in first-seen order, in a single
	// read transaction that observes cancellation.
	seen := make(map[string]struct{}, len(keys))
	unique := make([][]byte, 0, len(keys))
	for _, key := range keys {
		if _, dup := seen[string(key)]; dup {
			continue
		}
		seen[string(key)] = struct{}{}
		unique = append(unique, key)
	}
	var datums []*models.Datum
	var tip ochainsync.Tip
	if len(unique) == 0 {
		tip, err = s.queryTip()
		if err != nil {
			return nil, err
		}
	} else {
		datums, tip, err = s.utxorpc.queryDB().Datums(ctx, unique)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, readStateContextError(ctxErr)
			}
			return nil, fmt.Errorf("get datums: %w", err)
		}
		if len(datums) != len(unique) {
			return nil, fmt.Errorf(
				"get datums: got %d results for %d hashes",
				len(datums),
				len(unique),
			)
		}
	}
	for i, datum := range datums {
		key := unique[i]
		if datum == nil {
			return nil, connect.NewError(
				connect.CodeNotFound,
				fmt.Errorf("datum not found: %x", key),
			)
		}
		if !budget.fits(len(datum.RawDatum)) {
			return nil, budget.exceeded()
		}
		budget.add(len(datum.RawDatum))
		parsed, err := plutusDatumCBORToCardano(datum.RawDatum)
		if err != nil {
			return nil, connect.NewError(
				connect.CodeInternal,
				fmt.Errorf("decode datum plutus data %x: %w", key, err),
			)
		}
		acd := &query.AnyChainDatum{
			Key:         datum.Hash,
			NativeBytes: datum.RawDatum,
		}
		if parsed != nil {
			acd.ParsedState = &query.AnyChainDatum_Cardano{Cardano: parsed}
		}
		resp.Values = append(resp.Values, acd)
	}

	resp.LedgerTip, err = s.ledgerTipPoint(tip)
	if err != nil {
		return nil, err
	}

	applyEach(mask, resp.GetValues())
	return connect.NewResponse(resp), nil
}

// ReadTx
func (s *queryServiceServer) ReadTx(
	ctx context.Context,
	req *connect.Request[query.ReadTxRequest],
) (*connect.Response[query.ReadTxResponse], error) {
	mask, err := newResponseMask(
		req.Msg.GetFieldMask(),
		&query.ReadTxResponse{},
		s.version,
	)
	if err != nil {
		return nil, err
	}
	hash := req.Msg.GetHash()

	if len(hash) != 32 {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			errors.New("transaction hash must be 32 bytes"),
		)
	}
	s.utxorpc.config.Logger.Info(
		"Got a ReadTx request",
		"hash_bytes", len(hash),
	)
	if err := s.requireReady(ReadinessTxHistory); err != nil {
		return nil, err
	}
	release, err := s.utxorpc.acquireBulk(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	txRecord, tip, err := s.utxorpc.queryDB().TransactionByHash(ctx, hash)
	if err != nil {
		return nil, fmt.Errorf("lookup transaction: %w", err)
	}
	if txRecord == nil {
		return nil, connect.NewError(
			connect.CodeNotFound,
			errors.New("transaction not found"),
		)
	}

	// Find the block blob to decode and extract the transaction.
	block, err := s.utxorpc.config.LedgerState.BlockByHash(
		ctx,
		txRecord.BlockHash,
	)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return nil, connect.NewError(
				connect.CodeNotFound,
				fmt.Errorf("block not found: %x", txRecord.BlockHash),
			)
		}
		return nil, s.utxorpc.historyExpiredError(
			fmt.Errorf("lookup block: %w", err),
		)
	}

	transactions, err := s.utxorpc.config.LedgerState.BlockTransactions(
		ctx,
		block,
	)
	if err != nil {
		return nil, s.utxorpc.historyExpiredError(
			fmt.Errorf("get block transactions: %w", err),
		)
	}

	// Find the transaction in ledger application order, which expands
	// Dijkstra child levels before their enclosing transaction.
	expanded := make([]lcommon.Transaction, 0, len(transactions))
	for _, candidate := range transactions {
		expanded = append(
			expanded,
			dledger.TransactionLevelsForApply(candidate)...,
		)
	}
	var tx lcommon.Transaction
	if int(txRecord.BlockIndex) < len(expanded) {
		value := expanded[txRecord.BlockIndex]
		if bytes.Equal(value.Hash().Bytes(), hash) {
			tx = value
		}
	}
	if tx == nil {
		for _, candidate := range expanded {
			if bytes.Equal(candidate.Hash().Bytes(), hash) {
				tx = candidate
				break
			}
		}
	}
	if tx == nil {
		return nil, connect.NewError(
			connect.CodeNotFound,
			fmt.Errorf("transaction not found in block: %x", hash),
		)
	}

	tmpTx, err := s.version.cardanoTx(tx)
	if err != nil {
		return nil, fmt.Errorf("convert transaction: %w", err)
	}

	brForTx, err := s.utxorpc.blockRefFromModel(block)
	if err != nil {
		return nil, err
	}
	anyTx := &query.AnyChainTx{
		NativeBytes: tx.Cbor(),
		Chain: &query.AnyChainTx_Cardano{
			Cardano: tmpTx,
		},
		BlockRef: &query.ChainPoint{
			Slot:      brForTx.Slot,
			Hash:      brForTx.Hash,
			Height:    brForTx.Height,
			Timestamp: brForTx.Timestamp,
		},
	}

	point, err := s.ledgerTipPoint(tip)
	if err != nil {
		return nil, err
	}
	resp := &query.ReadTxResponse{Tx: anyTx, LedgerTip: point}

	mask.apply(resp)
	return connect.NewResponse(resp), nil
}

// ReadGenesis
func (s *queryServiceServer) ReadGenesis(
	ctx context.Context,
	req *connect.Request[query.ReadGenesisRequest],
) (*connect.Response[query.ReadGenesisResponse], error) {
	mask, err := newResponseMask(
		req.Msg.GetFieldMask(),
		&query.ReadGenesisResponse{},
		s.version,
	)
	if err != nil {
		return nil, err
	}
	s.utxorpc.config.Logger.Info(
		"Got a ReadGenesis request",
		"field_mask_paths", len(req.Msg.GetFieldMask().GetPaths()),
	)

	// Pulls the Cardano node config via ledger state
	nodeConfig := s.utxorpc.config.LedgerState.CardanoNodeConfig()
	if nodeConfig == nil {
		return nil, errors.New("cardano node config is nil")
	}

	cardanoGenesis, err := buildCardanoGenesis(nodeConfig)
	if err != nil {
		return nil, err
	}

	chainID := caip2FromNetworkMagic(cardanoGenesis.GetNetworkMagic())
	if nodeConfig.IsPrimeMainnet() {
		chainID = "cardano:" + ouroboros.NetworkPrimeMainnet.Name
	} else if name, ok := nodeConfig.VectorNetwork(); ok {
		chainID = "cardano:" + name
	}
	resp := &query.ReadGenesisResponse{
		Config: &query.ReadGenesisResponse_Cardano{
			Cardano: cardanoGenesis,
		},
		Caip2: chainID,
	}

	// Decode the hex if shelley genesis hash is configured
	if nodeConfig.ShelleyGenesisHash != "" {
		hashBytes, err := hex.DecodeString(nodeConfig.ShelleyGenesisHash)
		if err != nil {
			return nil, fmt.Errorf("decode Shelley genesis hash: %w", err)
		}
		resp.Genesis = hashBytes
	}

	mask.apply(resp)
	return connect.NewResponse(resp), nil
}

// caip2FromNetworkMagic names mainnet, preprod and preview, as cardano-node
// does, and the Apex Fusion Prime testnet, whose magic is its own. It writes
// the network magic for every other network: gouroboros also knows sanchonet
// and devnet by name, but the node does not use those names.
func caip2FromNetworkMagic(networkMagic uint32) string {
	for _, network := range []ouroboros.Network{
		ouroboros.NetworkMainnet,
		ouroboros.NetworkPreprod,
		ouroboros.NetworkPreview,
		ouroboros.NetworkPrimeTestnet,
	} {
		if network.NetworkMagic == networkMagic {
			return "cardano:" + network.String()
		}
	}
	return fmt.Sprintf("cardano:%d", networkMagic)
}

func buildCardanoGenesis(
	nodeConfig *cardano.CardanoNodeConfig,
) (*utxorpcCardano.Genesis, error) {
	if nodeConfig == nil {
		return nil, errors.New("cardano node config is nil")
	}

	// Builds a utxorpc.cardano.Genesis using shelley genesis
	shelleyGenesis := nodeConfig.ShelleyGenesis()
	if shelleyGenesis == nil {
		return nil, errors.New("shelley genesis config is nil")
	}

	// Converts active slots coefficient, pparams into rational number
	activeSlotsCoeffRat := shelleyGenesis.ActiveSlotsCoeff.Rat
	if activeSlotsCoeffRat == nil {
		return nil, errors.New("active slots coeff is nil")
	}
	activeSlotsCoeff, err := rationalToUtxorpc(
		activeSlotsCoeffRat,
		"active slots coeff",
	)
	if err != nil {
		return nil, err
	}

	slotLengthRat := shelleyGenesis.SlotLength.Rat
	if slotLengthRat == nil {
		return nil, errors.New("slot length is nil")
	}
	if slotLengthRat.Sign() < 0 {
		return nil, errors.New("slot length cannot be negative")
	}
	if slotLengthRat.Denom().Sign() == 0 {
		return nil, errors.New("slot length denominator cannot be zero")
	}
	slotMillis := new(big.Int).Mul(
		slotLengthRat.Num(),
		big.NewInt(1000),
	)
	slotMillis.Div(slotMillis, slotLengthRat.Denom())
	if !slotMillis.IsUint64() || slotMillis.Uint64() > math.MaxUint32 {
		return nil, fmt.Errorf("slot length out of range: %s", slotMillis)
	}
	slotLength := uint32(
		slotMillis.Uint64(),
	) // #nosec G115 -- bounds checked above
	pparams, err := shelleyGenesisPParams(
		shelleyGenesis.ProtocolParameters,
	)
	if err != nil {
		return nil, fmt.Errorf("shelley protocol params: %w", err)
	}

	epochLength, err := uint32FromInt(
		shelleyGenesis.EpochLength,
		"epoch length",
	)
	if err != nil {
		return nil, err
	}
	maxKesEvolutions, err := uint32FromInt(
		shelleyGenesis.MaxKESEvolutions,
		"max KES evolutions",
	)
	if err != nil {
		return nil, err
	}
	securityParam, err := uint32FromInt(
		shelleyGenesis.SecurityParam,
		"security param",
	)
	if err != nil {
		return nil, err
	}
	slotsPerKesPeriod, err := uint32FromInt(
		shelleyGenesis.SlotsPerKESPeriod,
		"slots per KES period",
	)
	if err != nil {
		return nil, err
	}
	updateQuorum, err := uint32FromInt(
		shelleyGenesis.UpdateQuorum,
		"update quorum",
	)
	if err != nil {
		return nil, err
	}

	ret := &utxorpcCardano.Genesis{
		ActiveSlotsCoeff: activeSlotsCoeff,
		EpochLength:      epochLength,
		MaxKesEvolutions: maxKesEvolutions,
		MaxLovelaceSupply: lcommon.ToUtxorpcBigInt(
			shelleyGenesis.MaxLovelaceSupply,
		),
		NetworkId:         shelleyGenesis.NetworkId,
		NetworkMagic:      shelleyGenesis.NetworkMagic,
		ProtocolParams:    pparams,
		SecurityParam:     securityParam,
		SlotLength:        slotLength,
		SlotsPerKesPeriod: slotsPerKesPeriod,
		SystemStart: shelleyGenesis.SystemStart.UTC().Format(
			time.RFC3339Nano,
		),
		UpdateQuorum: updateQuorum,
	}

	if len(shelleyGenesis.GenDelegs) > 0 {
		ret.GenDelegs = make(
			map[string]*utxorpcCardano.GenDelegs,
			len(shelleyGenesis.GenDelegs),
		)
		for k, v := range shelleyGenesis.GenDelegs {
			ret.GenDelegs[k] = &utxorpcCardano.GenDelegs{
				Delegate: v["delegate"],
				Vrf:      v["vrf"],
			}
		}
	}
	if len(shelleyGenesis.InitialFunds) > 0 {
		ret.InitialFunds = make(
			map[string]*utxorpcCardano.BigInt,
			len(shelleyGenesis.InitialFunds),
		)
		for k, v := range shelleyGenesis.InitialFunds {
			ret.InitialFunds[k] = lcommon.ToUtxorpcBigInt(v)
		}
	}

	if byronGenesis := nodeConfig.ByronGenesis(); byronGenesis != nil {
		if err := addByronGenesis(ret, byronGenesis); err != nil {
			return nil, fmt.Errorf("byron genesis: %w", err)
		}
	}
	if alonzoGenesis := nodeConfig.AlonzoGenesis(); alonzoGenesis != nil {
		if err := addAlonzoGenesis(ret, alonzoGenesis); err != nil {
			return nil, fmt.Errorf("alonzo genesis: %w", err)
		}
	}
	if conwayGenesis := nodeConfig.ConwayGenesis(); conwayGenesis != nil {
		if err := addConwayGenesis(ret, conwayGenesis); err != nil {
			return nil, fmt.Errorf("conway genesis: %w", err)
		}
	}

	return ret, nil
}

func shelleyGenesisPParams(
	params shelley.ShelleyGenesisProtocolParams,
) (*utxorpcCardano.PParams, error) {
	if params.A0 == nil || params.Rho == nil || params.Tau == nil {
		return nil, errors.New("missing Shelley genesis rational params")
	}
	poolInfluence, err := rationalToUtxorpc(params.A0.Rat, "pool influence")
	if err != nil {
		return nil, err
	}
	monetaryExpansion, err := rationalToUtxorpc(
		params.Rho.Rat,
		"monetary expansion",
	)
	if err != nil {
		return nil, err
	}
	treasuryExpansion, err := rationalToUtxorpc(
		params.Tau.Rat,
		"treasury expansion",
	)
	if err != nil {
		return nil, err
	}
	protocolMajor, err := uint32FromUint(
		params.ProtocolVersion.Major,
		"protocol major",
	)
	if err != nil {
		return nil, err
	}
	protocolMinor, err := uint32FromUint(
		params.ProtocolVersion.Minor,
		"protocol minor",
	)
	if err != nil {
		return nil, err
	}

	return &utxorpcCardano.PParams{
		MaxTxSize: uint64(params.MaxTxSize),
		MinFeeCoefficient: lcommon.ToUtxorpcBigInt(
			uint64(params.MinFeeA),
		),
		MinFeeConstant: lcommon.ToUtxorpcBigInt(
			uint64(params.MinFeeB),
		),
		MaxBlockBodySize:   uint64(params.MaxBlockBodySize),
		MaxBlockHeaderSize: uint64(params.MaxBlockHeaderSize),
		StakeKeyDeposit: lcommon.ToUtxorpcBigInt(
			uint64(params.KeyDeposit),
		),
		PoolDeposit: lcommon.ToUtxorpcBigInt(
			uint64(params.PoolDeposit),
		),
		PoolRetirementEpochBound: uint64(params.MaxEpoch),
		DesiredNumberOfPools:     uint64(params.NOpt),
		PoolInfluence:            poolInfluence,
		MonetaryExpansion:        monetaryExpansion,
		TreasuryExpansion:        treasuryExpansion,
		MinPoolCost: lcommon.ToUtxorpcBigInt(
			uint64(params.MinPoolCost),
		),
		ProtocolVersion: &utxorpcCardano.ProtocolVersion{
			Major: protocolMajor,
			Minor: protocolMinor,
		},
	}, nil
}

func rationalToUtxorpc(
	rat *big.Rat,
	label string,
) (*utxorpcCardano.RationalNumber, error) {
	if rat == nil {
		return nil, fmt.Errorf("%s is nil", label)
	}
	num := rat.Num()
	den := rat.Denom()
	if den.Sign() <= 0 {
		return nil, fmt.Errorf("%s denominator invalid", label)
	}
	if num.Cmp(big.NewInt(math.MinInt32)) < 0 ||
		num.Cmp(big.NewInt(math.MaxInt32)) > 0 {
		return nil, fmt.Errorf("%s numerator out of range: %s", label, num)
	}
	if den.BitLen() > 32 {
		return nil, fmt.Errorf("%s denominator out of range: %s", label, den)
	}
	return &utxorpcCardano.RationalNumber{
		Numerator:   int32(num.Int64()),  // #nosec G115 -- bounds checked above
		Denominator: uint32(den.Int64()), // #nosec G115 -- bounds checked above
	}, nil
}

func uint32FromInt(value int, label string) (uint32, error) {
	if value < 0 || int64(value) > math.MaxUint32 {
		return 0, fmt.Errorf("%s out of range: %d", label, value)
	}
	return uint32(value), nil // #nosec G115 -- bounds checked above
}

func uint32FromUint(value uint, label string) (uint32, error) {
	if value > math.MaxUint32 {
		return 0, fmt.Errorf("%s out of range: %d", label, value)
	}
	return uint32(value), nil // #nosec G115 -- bounds checked above
}
