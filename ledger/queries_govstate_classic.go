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

package ledger

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// classicGovState is the reference's ShelleyGovState, the governance state of
// every era from Shelley to Babbage (Cardano.Ledger.Shelley.Governance): the
// proposals for the current epoch and for the next, the parameters in force,
// those of the epoch before, and the prediction of the next epoch's.
type classicGovState struct {
	cbor.StructAsArray
	CurProposals    cbor.RawMessage
	FutureProposals cbor.RawMessage
	CurPParams      cbor.RawMessage
	PrevPParams     cbor.RawMessage
	FuturePParams   cbor.RawMessage
}

// isClassicGovStateEra reports whether the era's governance state is the
// Shelley one: Shelley through Babbage.
func isClassicGovStateEra(id uint) bool {
	return id >= eras.ShelleyEraDesc.Id && id < eras.ConwayEraDesc.Id
}

// queryClassicGovState answers GetGovState in an era before Conway with the
// Shelley governance state at the query point. Both proposal maps come from
// the update proposals Dingo stores: a proposal targeting the epoch is
// current, one targeting the next epoch, made after the slot of no return, is
// future. The parameters are the ones GetCurrentPParams answers and those of
// the epoch before. The future parameters are the update the current
// proposals reach quorum on, applied to the current parameters, reported as
// the reference does: potential before the slot of no return, definite after.
//
// A proposal made in the epoch before an era change is held translated to the
// new era's update, and every update is encoded from its decoded value, as the
// reference holds it. In the first epoch after Byron the future parameters
// are NoPParamsUpdate until a proposal for the epoch is accepted.
func (ls *LedgerState) queryClassicGovState(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
	eraID uint,
) (any, error) {
	era := eras.GetEraById(eraID)
	if era == nil || era.DecodePParamsFunc == nil ||
		era.DecodePParamsUpdateFunc == nil || era.PParamsUpdateFunc == nil {
		return nil, fmt.Errorf("no update system for era %d", eraID)
	}
	epoch, err := ls.proposalsEpoch(txn, at)
	if err != nil {
		return nil, err
	}
	currentRaw, prevRaw, err := ls.govStatePParams(ctx, at, txn, epoch)
	if err != nil {
		return nil, err
	}
	current, err := era.DecodePParamsFunc(currentRaw)
	if err != nil {
		return nil, fmt.Errorf("decode current protocol parameters: %w", err)
	}
	cfg := ls.config.CardanoNodeConfig
	if cfg == nil || cfg.ShelleyGenesis() == nil {
		return nil, queryNotAnswered("GetGovState", missingStabilityWindow)
	}
	quorum := cfg.ShelleyGenesis().UpdateQuorum
	prevEra, err := ls.classicPreviousEra(txn, epoch)
	if err != nil {
		return nil, err
	}
	rows, err := ls.classicProposalRows(at, txn, epoch.EpochId)
	if err != nil {
		return nil, err
	}
	if err := heldClassicUpdates(
		rows, epoch, prevEra, era.DecodePParamsUpdateFunc,
	); err != nil {
		return nil, err
	}
	currentProposals, err := database.ClassicProposals(
		rows, epoch.EpochId, epoch.StartSlot, current,
		era.DecodePParamsUpdateFunc,
	)
	if err != nil {
		return nil, err
	}
	futureProposals, err := database.ClassicProposals(
		rows, epoch.EpochId+1, 0, current, era.DecodePParamsUpdateFunc,
	)
	if err != nil {
		return nil, err
	}
	// The enactment reads the epoch's start slot only to tell carried-over
	// proposals apart.
	enactment, err := database.ComputeClassicPParamEnactmentFromRows(
		rows, epoch.EpochId+1, quorum, current,
		era.DecodePParamsUpdateFunc, era.PParamsUpdateFunc, nil,
		func(id uint64) (*models.Epoch, error) {
			return ls.ledgerDB().GetEpoch(id, txn)
		},
	)
	if err != nil {
		return nil, fmt.Errorf("predict the next protocol parameters: %w", err)
	}
	var predicted cbor.RawMessage
	if enactment != nil {
		predicted = enactment.Cbor
	}
	var future cbor.RawMessage
	if (epoch.EpochId == 0 || prevEra == eras.ByronEraDesc.Id) &&
		len(currentProposals) == 0 {
		// The state translated from Byron expects no update, and only an
		// accepted proposal for the epoch changes that.
		future, err = cbor.Encode([]any{uint64(0)})
	} else {
		future, err = ls.govStateFuturePParamsReply(txn, at, epoch, predicted)
	}
	if err != nil {
		return nil, err
	}
	curMap, err := encodeClassicProposals(currentProposals)
	if err != nil {
		return nil, err
	}
	futureMap, err := encodeClassicProposals(futureProposals)
	if err != nil {
		return nil, err
	}
	return []any{classicGovState{
		CurProposals:    curMap,
		FutureProposals: futureMap,
		CurPParams:      currentRaw,
		PrevPParams:     prevRaw,
		FuturePParams:   future,
	}}, nil
}

// classicProposalRows returns the stored proposals targeting epoch or the
// epoch after it, as the query point saw them, in the order they were stored
// with IDs that follow it.
func (ls *LedgerState) classicProposalRows(
	at QueryPoint,
	txn ledgerdb.Txn,
	epoch uint64,
) ([]models.PParamUpdate, error) {
	rows, err := ls.ledgerDB().GetPParamUpdates(epoch+1, txn)
	if err != nil {
		return nil, fmt.Errorf("get protocol parameter updates: %w", err)
	}
	if at.pinned() {
		rows = slices.DeleteFunc(rows, func(u models.PParamUpdate) bool {
			return u.AddedSlot > at.Slot
		})
	}
	// The read answers newest first.
	slices.Reverse(rows)
	for i := range rows {
		rows[i].ID = uint(i) + 1
	}
	return rows, nil
}

// classicPreviousEra returns the era of the epoch before epoch, or epoch's own
// era when there is none.
func (ls *LedgerState) classicPreviousEra(
	txn ledgerdb.Txn,
	epoch models.Epoch,
) (uint, error) {
	if epoch.EpochId == 0 {
		return epoch.EraId, nil
	}
	prev, err := ls.ledgerDB().GetEpoch(epoch.EpochId-1, txn)
	if err != nil {
		return 0, fmt.Errorf("get epoch %d: %w", epoch.EpochId-1, err)
	}
	if prev == nil {
		return epoch.EraId, nil
	}
	return prev.EraId, nil
}

// heldClassicUpdates rewrites each row's update as the reference holds it in
// epoch. A proposal made before epoch began, in the epoch before it, in era
// prevEra, is translated to epoch's era, and every update the era decodes is
// re-encoded from its decoded value. An update the era cannot decode is left
// as stored, for the proposal rules to refuse or report.
func heldClassicUpdates(
	rows []models.PParamUpdate,
	epoch models.Epoch,
	prevEra uint,
	decode func([]byte) (any, error),
) error {
	for i := range rows {
		from := epoch.EraId
		if rows[i].AddedSlot < epoch.StartSlot {
			from = prevEra
		}
		translated, err := translateClassicUpdate(
			rows[i].Cbor, from, epoch.EraId,
		)
		if err != nil {
			return err
		}
		rows[i].Cbor = reencodeClassicUpdate(translated, decode)
	}
	return nil
}

// translateClassicUpdate translates the CBOR of a parameter update made in
// era from to era to, through each era between, as the reference's era
// translation of the proposals does: Alonzo removes minUTxOValue (key 15);
// Babbage removes d (key 12) and extraEntropy (key 13) and turns
// coinsPerUTxOWord into coinsPerUTxOByte (key 17) by integer division by 8.
// The eras up to Mary keep the update as it is. An update that is not a map
// is returned as it is.
func translateClassicUpdate(raw []byte, from, to uint) ([]byte, error) {
	if from >= to {
		return raw, nil
	}
	fields, ok := classicUpdateFields(raw)
	if !ok {
		// Left for the era decoder to refuse.
		return raw, nil
	}
	for id := from + 1; id <= to; id++ {
		switch id {
		case eras.AlonzoEraDesc.Id:
			delete(fields, 15)
		case eras.BabbageEraDesc.Id:
			delete(fields, 12)
			delete(fields, 13)
			if word, ok := fields[17]; ok {
				var perWord uint64
				if _, err := cbor.Decode(word, &perWord); err != nil {
					return nil, fmt.Errorf(
						"translate coinsPerUTxOWord: %w", err,
					)
				}
				perByte, err := cbor.Encode(perWord / 8)
				if err != nil {
					return nil, err
				}
				fields[17] = perByte
			}
		}
	}
	return encodeClassicUpdateMap(fields)
}

// reencodeClassicUpdate encodes the parameter update raw from the value
// decode gives it, field by field as the reference's encoder writes them:
// minimal integers, reduced rationals, definite-length arrays and cost model
// lists of more than 23 parameters indefinite-length. A field the decoded
// value does not hold keeps its stored bytes; an update decode refuses is
// returned as it is.
func reencodeClassicUpdate(
	raw []byte,
	decode func([]byte) (any, error),
) []byte {
	fields, ok := classicUpdateFields(raw)
	if !ok {
		return raw
	}
	update, err := decode(raw)
	if err != nil {
		return raw
	}
	value := reflect.ValueOf(update)
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return raw
		}
		value = value.Elem()
	}
	if value.Kind() != reflect.Struct {
		return raw
	}
	for i := range value.NumField() {
		key, ok := classicUpdateFieldKey(value.Type().Field(i))
		if !ok {
			continue
		}
		if _, present := fields[key]; !present {
			continue
		}
		field := value.Field(i)
		if field.IsNil() {
			continue
		}
		var encoded []byte
		if costModels, ok := reflect.TypeAssert[map[uint][]int64](field); ok {
			encoded, err = lcommon.EncodeCostModels(costModels)
		} else {
			encoded, err = cbor.Encode(field.Interface())
		}
		if err != nil {
			return raw
		}
		fields[key] = encoded
	}
	out, err := encodeClassicUpdateMap(fields)
	if err != nil {
		return raw
	}
	return out
}

// classicUpdateFields decodes the CBOR map of a parameter update into its
// fields, reporting whether raw is such a map.
func classicUpdateFields(raw []byte) (map[uint64]cbor.RawMessage, bool) {
	var fields map[uint64]cbor.RawMessage
	if _, err := cbor.Decode(raw, &fields); err != nil {
		return nil, false
	}
	return fields, true
}

// classicUpdateFieldKey returns the update map key of a parameter update
// struct field tagged "<key>,keyasint".
func classicUpdateFieldKey(field reflect.StructField) (uint64, bool) {
	name, opts, found := strings.Cut(field.Tag.Get("cbor"), ",")
	if !found || opts != "keyasint" {
		return 0, false
	}
	key, err := strconv.ParseUint(name, 10, 64)
	if err != nil {
		return 0, false
	}
	kind := field.Type.Kind()
	if kind != reflect.Pointer && kind != reflect.Map && kind != reflect.Slice {
		return 0, false
	}
	return key, true
}

// encodeClassicProposals encodes proposals as the reference's
// ProposedPPUpdates: a map from genesis key hash, in ascending order, to the
// era's parameter update, definite-length up to 23 entries and
// indefinite-length above, as the reference's map encoder writes it. Each
// update's own map is written with definite length and ascending keys.
func encodeClassicProposals(
	proposals []database.ClassicProposal,
) (cbor.RawMessage, error) {
	sorted := slices.Clone(proposals)
	slices.SortFunc(sorted, func(a, b database.ClassicProposal) int {
		return bytes.Compare(a.GenesisHash, b.GenesisHash)
	})
	indefinite := len(sorted) > 23
	out := []byte{0xbf}
	if !indefinite {
		out = cborHead(0xa0, uint64(len(sorted)))
	}
	for _, p := range sorted {
		key, err := cbor.Encode(p.GenesisHash)
		if err != nil {
			return nil, err
		}
		update, err := orderedUpdateMap(p.Cbor)
		if err != nil {
			return nil, fmt.Errorf(
				"encode update of genesis key %x: %w", p.GenesisHash, err,
			)
		}
		out = append(out, key...)
		out = append(out, update...)
	}
	if indefinite {
		out = append(out, 0xff)
	}
	return out, nil
}

// orderedUpdateMap rewrites the CBOR map of a parameter update with definite
// length and ascending keys, leaving each value as it is.
func orderedUpdateMap(raw []byte) ([]byte, error) {
	var fields map[uint64]cbor.RawMessage
	if _, err := cbor.Decode(raw, &fields); err != nil {
		return nil, err
	}
	return encodeClassicUpdateMap(fields)
}

// encodeClassicUpdateMap encodes the fields of a parameter update as a
// definite-length map with ascending keys.
func encodeClassicUpdateMap(fields map[uint64]cbor.RawMessage) ([]byte, error) {
	keys := slices.Sorted(maps.Keys(fields))
	out := cborHead(0xa0, uint64(len(keys)))
	for _, k := range keys {
		key, err := cbor.Encode(k)
		if err != nil {
			return nil, err
		}
		out = append(out, key...)
		out = append(out, fields[k]...)
	}
	return out, nil
}

// cborHead returns the head of a CBOR item of the given major type byte
// (0xa0 for a map) and length.
func cborHead(major byte, n uint64) []byte {
	switch {
	case n < 24:
		return []byte{major | byte(n)}
	case n < 1<<8:
		return []byte{major | 24, byte(n)}
	case n < 1<<16:
		return []byte{major | 25, byte((n >> 8) & 0xff), byte(n & 0xff)}
	default:
		return []byte{
			major | 26,
			byte((n >> 24) & 0xff), byte((n >> 16) & 0xff),
			byte((n >> 8) & 0xff), byte(n & 0xff),
		}
	}
}
