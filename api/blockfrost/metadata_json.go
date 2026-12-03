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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// errMetadataTooDeep refuses a metadatum nested beyond what a JSON
// rendering supports.
var errMetadataTooDeep = errors.New("metadata nested too deeply")

// dbsyncMetadataJSON renders a metadata value as db-sync's no-schema JSON,
// which Blockfrost serves: byte strings and byte-string map keys become "0x"
// and their hex, integers stay JSON numbers whatever their size, and a list
// or map used as a key becomes its JSON text.
func dbsyncMetadataJSON(raw []byte) (json.RawMessage, error) {
	md, err := lcommon.DecodeMetadatumRaw(raw)
	if err != nil {
		return nil, fmt.Errorf("decode metadata value: %w", err)
	}
	value, err := dbsyncMetadatum(md, 0)
	if err != nil {
		return nil, err
	}
	return json.Marshal(value)
}

func dbsyncMetadatum(md lcommon.TransactionMetadatum, depth int) (any, error) {
	// As labelcodec does, only a container at the limit is refused; a
	// scalar there is valid metadata.
	if depth >= lcommon.MetadataJSONMaxNestingDepth {
		switch md.(type) {
		case lcommon.MetaList, lcommon.MetaMap:
			return nil, errMetadataTooDeep
		}
	}
	switch m := md.(type) {
	case lcommon.MetaInt:
		if m.Value == nil {
			return nil, errors.New("metadata integer has no value")
		}
		return json.Number(m.Value.String()), nil
	case lcommon.MetaText:
		return m.Value, nil
	case lcommon.MetaBytes:
		return "0x" + hex.EncodeToString(m.Value), nil
	case lcommon.MetaList:
		ret := make([]any, 0, len(m.Items))
		for _, item := range m.Items {
			value, err := dbsyncMetadatum(item, depth+1)
			if err != nil {
				return nil, err
			}
			ret = append(ret, value)
		}
		return ret, nil
	case lcommon.MetaMap:
		ret := make(map[string]any, len(m.Pairs))
		for _, pair := range m.Pairs {
			key, err := dbsyncMetadataKey(pair.Key, depth+1)
			if err != nil {
				return nil, err
			}
			// Keys that render alike, such as 1 and "1", would keep
			// whichever came last, so the value has no JSON form.
			if _, exists := ret[key]; exists {
				return nil, fmt.Errorf("metadata map keys %q collide", key)
			}
			value, err := dbsyncMetadatum(pair.Value, depth+1)
			if err != nil {
				return nil, err
			}
			ret[key] = value
		}
		return ret, nil
	default:
		return nil, fmt.Errorf("unsupported metadatum type %T", md)
	}
}

func dbsyncMetadataKey(md lcommon.TransactionMetadatum, depth int) (string, error) {
	switch m := md.(type) {
	case lcommon.MetaText:
		return m.Value, nil
	case lcommon.MetaInt:
		if m.Value == nil {
			return "", errors.New("metadata integer key has no value")
		}
		return m.Value.String(), nil
	case lcommon.MetaBytes:
		return "0x" + hex.EncodeToString(m.Value), nil
	}
	value, err := dbsyncMetadatum(md, depth)
	if err != nil {
		return "", err
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}
