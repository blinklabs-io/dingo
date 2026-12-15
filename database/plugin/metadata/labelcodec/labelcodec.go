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

package labelcodec

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

type Entry struct {
	Label     uint64
	CborValue []byte
	JsonValue string
	JSONError error
}

// ErrJSONUnavailable indicates that a metadata value cannot be represented in
// the Blockfrost JSON shape without losing information. Its raw CBOR remains
// available to callers.
var ErrJSONUnavailable = errors.New("metadata JSON representation unavailable")

// Returns full metadata CBOR and per-label entries
func EncodeAndExtract(
	txMetadata lcommon.TransactionMetadatum,
) ([]byte, []Entry, error) {
	if txMetadata == nil {
		return nil, nil, nil
	}
	metadataCbor, err := metadatumCbor(txMetadata)
	if err != nil {
		return nil, nil, fmt.Errorf("encode metadata: %w", err)
	}
	labels, err := extractFromCbor(metadataCbor)
	if err != nil {
		labels, err = extractFromMetadatum(txMetadata)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"extract metadata labels from metadatum fallback: %w",
				err,
			)
		}
	}
	return metadataCbor, labels, nil
}

// RawValues returns the JSON and CBOR representation for a single metadata
// label from encoded transaction metadata.
func RawValues(
	metadataCbor []byte,
	label uint64,
) (json.RawMessage, []byte, error) {
	if len(metadataCbor) == 0 {
		return nil, nil, errors.New("transaction has no metadata")
	}

	rawByLabel, err := decodeMetadataLabelMap(metadataCbor)
	if err != nil {
		return nil, nil, err
	}
	rawValue, ok := rawByLabel[label]
	if !ok {
		return nil, nil, fmt.Errorf("metadata label %d not found", label)
	}

	jsonValue, err := metadatumRawToJSON(rawValue)
	if err != nil && !errors.Is(err, ErrJSONUnavailable) {
		return nil, nil, fmt.Errorf(
			"decode metadata label %d JSON: %w",
			label,
			err,
		)
	}

	return json.RawMessage(jsonValue), append([]byte(nil), rawValue...), err
}

// RawValue returns one label's CBOR without requiring JSON conversion.
func RawValue(metadataCbor []byte, label uint64) ([]byte, error) {
	if len(metadataCbor) == 0 {
		return nil, errors.New("transaction has no metadata")
	}
	rawByLabel, err := decodeMetadataLabelMap(metadataCbor)
	if err != nil {
		return nil, err
	}
	rawValue, ok := rawByLabel[label]
	if !ok {
		return nil, fmt.Errorf("metadata label %d not found", label)
	}
	return append([]byte(nil), rawValue...), nil
}

// MetadatumJSON returns the JSON form of one decoded metadata value, rendered
// as RawValues renders a label. A value JSON cannot carry without losing
// information reports ErrJSONUnavailable.
func MetadatumJSON(md lcommon.TransactionMetadatum) (string, error) {
	value, err := metadatumToJSONValue(md)
	if err != nil {
		return "", err
	}
	jsonBytes, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("%w: marshal metadatum json: %w", ErrJSONUnavailable, err)
	}
	return string(jsonBytes), nil
}

// EntriesFromCBOR returns all metadata labels from encoded transaction
// metadata, ordered by label.
func EntriesFromCBOR(
	metadataCbor []byte,
) ([]Entry, error) {
	return extractFromCbor(metadataCbor)
}

func extractFromCbor(
	metadataCbor []byte,
) ([]Entry, error) {
	if len(metadataCbor) == 0 {
		return nil, nil
	}
	rawByLabel, err := decodeMetadataLabelMap(metadataCbor)
	if err != nil {
		return nil, fmt.Errorf("decode metadata label map: %w", err)
	}
	labels := make([]uint64, 0, len(rawByLabel))
	for label := range rawByLabel {
		labels = append(labels, label)
	}
	slices.Sort(labels)

	ret := make([]Entry, 0, len(labels))
	for _, label := range labels {
		rawValue := rawByLabel[label]
		jsonValue, err := metadatumRawToJSON(rawValue)
		if err != nil && !errors.Is(err, ErrJSONUnavailable) {
			return nil, fmt.Errorf(
				"decode metadata label %d JSON: %w",
				label,
				err,
			)
		}
		entry := Entry{
			Label:     label,
			CborValue: append([]byte(nil), rawValue...),
			JsonValue: jsonValue,
		}
		if err != nil {
			entry.JSONError = err
		}
		ret = append(ret, entry)
	}
	return ret, nil
}

// Decode CBOR map keys as uint64 or int64 labels.
func decodeMetadataLabelMap(
	metadataCbor []byte,
) (map[uint64]cbor.RawMessage, error) {
	var asUint64 map[uint64]cbor.RawMessage
	if _, err := cbor.Decode(metadataCbor, &asUint64); err == nil {
		return asUint64, nil
	} else if cbor.IsDuplicateMapKeyError(err) {
		return nil, fmt.Errorf("duplicate metadata label: %w", err)
	}
	var asInt64 map[int64]cbor.RawMessage
	if _, err := cbor.Decode(metadataCbor, &asInt64); err == nil {
		ret := make(map[uint64]cbor.RawMessage, len(asInt64))
		for k, v := range asInt64 {
			if k < 0 {
				return nil, fmt.Errorf("negative metadata label: %d", k)
			}
			ret[uint64(k)] = v
		}
		return ret, nil
	} else if cbor.IsDuplicateMapKeyError(err) {
		return nil, fmt.Errorf("duplicate metadata label: %w", err)
	}
	return nil, errors.New("metadata is not an integer-keyed map")
}

func metadatumRawToJSON(raw cbor.RawMessage) (string, error) {
	decoded, err := lcommon.DecodeMetadatumRaw(raw)
	if err != nil {
		if strings.Contains(err.Error(), "duplicate key in metadata map") {
			return "", fmt.Errorf("%w: %w", ErrJSONUnavailable, err)
		}
		return "", fmt.Errorf("decode raw metadatum: %w", err)
	}
	tmpValue, err := metadatumToJSONValue(decoded)
	if err != nil {
		return "", fmt.Errorf("convert metadatum to json value: %w", err)
	}
	jsonBytes, err := json.Marshal(tmpValue)
	if err != nil {
		return "", fmt.Errorf("%w: marshal metadatum json: %w", ErrJSONUnavailable, err)
	}
	return string(jsonBytes), nil
}

func metadatumCbor(
	txMetadata lcommon.TransactionMetadatum,
) ([]byte, error) {
	if cborProvider, ok := txMetadata.(interface{ Cbor() []byte }); ok {
		if raw := cborProvider.Cbor(); len(raw) > 0 {
			return append([]byte(nil), raw...), nil
		}
	}
	return cbor.Encode(txMetadata)
}

func extractFromMetadatum(
	txMetadata lcommon.TransactionMetadatum,
) ([]Entry, error) {
	tmpMap, ok := txMetadata.(lcommon.MetaMap)
	if !ok {
		return nil, errors.New("metadata is not an integer-keyed map")
	}
	ret := make([]Entry, 0, len(tmpMap.Pairs))
	seenLabels := make(map[uint64]struct{}, len(tmpMap.Pairs))
	for _, pair := range tmpMap.Pairs {
		keyInt, ok := pair.Key.(lcommon.MetaInt)
		if !ok {
			return nil, errors.New("metadata is not an integer-keyed map")
		}
		if keyInt.Value == nil {
			return nil, errors.New("invalid metadata label: nil integer value")
		}
		if keyInt.Value.Sign() < 0 || !keyInt.Value.IsUint64() {
			return nil, fmt.Errorf(
				"invalid metadata label: %s",
				keyInt.Value.String(),
			)
		}
		label := keyInt.Value.Uint64()
		if _, exists := seenLabels[label]; exists {
			return nil, fmt.Errorf("duplicate metadata label: %d", label)
		}
		seenLabels[label] = struct{}{}
		cborValue, err := metadatumCbor(pair.Value)
		if err != nil {
			return nil, fmt.Errorf(
				"encode metadata label %s value: %w",
				keyInt.Value.String(),
				err,
			)
		}
		jsonValueAny, err := metadatumToJSONValue(pair.Value)
		if err != nil && !errors.Is(err, ErrJSONUnavailable) {
			return nil, fmt.Errorf(
				"decode metadata label %s JSON: %w",
				keyInt.Value.String(),
				err,
			)
		}
		jsonValue := ""
		if err == nil {
			jsonBytes, marshalErr := json.Marshal(jsonValueAny)
			if marshalErr != nil {
				err = fmt.Errorf(
					"%w: encode metadata label %s JSON: %w",
					ErrJSONUnavailable,
					keyInt.Value.String(),
					marshalErr,
				)
			} else {
				jsonValue = string(jsonBytes)
			}
		}
		entry := Entry{
			Label:     label,
			CborValue: cborValue,
			JsonValue: jsonValue,
		}
		if err != nil {
			entry.JSONError = err
		}
		ret = append(ret, entry)
	}
	sort.Slice(ret, func(i, j int) bool { return ret[i].Label < ret[j].Label })
	return ret, nil
}

// Convert to JSON safe (int/text/bytes/list/map)
func metadatumToJSONValue(md lcommon.TransactionMetadatum) (any, error) {
	return metadatumToJSONValueAtDepth(md, 0)
}

func metadatumToJSONValueAtDepth(md lcommon.TransactionMetadatum, depth int) (any, error) {
	if depth >= lcommon.MetadataJSONMaxNestingDepth {
		switch md.(type) {
		case lcommon.MetaList, lcommon.MetaMap:
			return nil, fmt.Errorf(
				"%w: metadata JSON exceeds maximum nesting depth %d",
				ErrJSONUnavailable,
				lcommon.MetadataJSONMaxNestingDepth,
			)
		}
	}
	switch m := md.(type) {
	case lcommon.MetaInt:
		if m.Value == nil {
			return nil, errors.New("invalid metadatum integer value: nil")
		}
		if m.Value.IsInt64() {
			return m.Value.Int64(), nil
		}
		return m.Value.String(), nil
	case lcommon.MetaText:
		return m.Value, nil
	case lcommon.MetaBytes:
		return hex.EncodeToString(m.Value), nil
	case lcommon.MetaList:
		ret := make([]any, 0, len(m.Items))
		for _, item := range m.Items {
			tmp, err := metadatumToJSONValueAtDepth(item, depth+1)
			if err != nil {
				return nil, err
			}
			ret = append(ret, tmp)
		}
		return ret, nil
	case lcommon.MetaMap:
		ret := make(map[string]any, len(m.Pairs))
		for _, pair := range m.Pairs {
			key, err := metadatumMapKeyToString(pair.Key)
			if err != nil {
				return nil, err
			}
			if _, exists := ret[key]; exists {
				return nil, fmt.Errorf(
					"%w: metadata map keys %q collide",
					ErrJSONUnavailable,
					key,
				)
			}
			tmp, err := metadatumToJSONValueAtDepth(pair.Value, depth+1)
			if err != nil {
				return nil, err
			}
			ret[key] = tmp
		}
		return ret, nil
	default:
		return nil, fmt.Errorf("unsupported metadatum type: %T", md)
	}
}

func metadatumMapKeyToString(md lcommon.TransactionMetadatum) (string, error) {
	switch m := md.(type) {
	case lcommon.MetaInt:
		if m.Value == nil {
			return "", errors.New("invalid metadatum integer key: nil")
		}
		return m.Value.String(), nil
	case lcommon.MetaText:
		return m.Value, nil
	case lcommon.MetaBytes:
		return hex.EncodeToString(m.Value), nil
	case lcommon.MetaList, lcommon.MetaMap:
		return "", fmt.Errorf(
			"%w: metadata %s key cannot be represented as a JSON object key",
			ErrJSONUnavailable,
			md.TypeName(),
		)
	default:
		return "", fmt.Errorf("unsupported metadatum map key type: %T", md)
	}
}
