//go:build linux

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

package benchci

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// ReferenceWireTxID retains a full identity and the explicit hard-fork sum
// alternative. Repeated IDs remain repeated; they are not a set of submissions.
type ReferenceWireTxID struct {
	Era  uint16 `json:"era"`
	Hash string `json:"hash"`
}

type referenceIDScanner struct{ rest string }

func (s *referenceIDScanner) take(token string) bool {
	s.rest = strings.TrimLeft(s.rest, " \t\r\n")
	next, ok := strings.CutPrefix(s.rest, token)
	if ok {
		s.rest = next
	}
	return ok
}

func (s *referenceIDScanner) want(token string) error {
	if !s.take(token) {
		return fmt.Errorf("reference transaction rendering lacks %q", token)
	}
	return nil
}

// ParseReferenceWireTxIDs reads the native detailed HardForkGenTxId Show list.
// It recognizes the constructor grammar rather than extracting arbitrary hash
// substrings, and checks every full lowercase hash and closing delimiter.
func ParseReferenceWireTxIDs(raw json.RawMessage) ([]ReferenceWireTxID, error) {
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return nil, err
	}
	scanner := referenceIDScanner{rest: text}
	if err := scanner.want("["); err != nil {
		return nil, err
	}
	result := make([]ReferenceWireTxID, 0)
	if scanner.take("]") {
		if strings.TrimSpace(scanner.rest) != "" {
			return nil, errors.New("trailing reference transaction rendering")
		}
		return result, nil
	}
	for {
		for _, token := range []string{"HardForkGenTxId", "{", "getHardForkGenTxId", "="} {
			if err := scanner.want(token); err != nil {
				return nil, err
			}
		}
		var era uint16
		for scanner.take("S") {
			if era == 255 {
				return nil, errors.New("reference hard-fork transaction alternative overflows")
			}
			era++
			if err := scanner.want("("); err != nil {
				return nil, err
			}
		}
		for _, token := range []string{"Z", "(", "WrapGenTxId", "{", "unwrapGenTxId", "=", "txid:", "TxId", "{", "unTxId", "=", "SafeHash", `"`} {
			if err := scanner.want(token); err != nil {
				return nil, err
			}
		}
		if len(scanner.rest) < 65 {
			return nil, errors.New("truncated reference transaction hash")
		}
		hash := scanner.rest[:64]
		decoded, err := hex.DecodeString(hash)
		if err != nil || len(decoded) != 32 || hex.EncodeToString(decoded) != hash {
			return nil, errors.New("invalid full reference transaction hash")
		}
		scanner.rest = scanner.rest[64:]
		if !strings.HasPrefix(scanner.rest, `"`) {
			return nil, errors.New(
				"reference transaction hash is not exactly 64 hexadecimal characters",
			)
		}
		scanner.rest = scanner.rest[1:]
		for _, token := range []string{"}", "}", ")"} {
			if err := scanner.want(token); err != nil {
				return nil, err
			}
		}
		for range era {
			if err := scanner.want(")"); err != nil {
				return nil, err
			}
		}
		if err := scanner.want("}"); err != nil {
			return nil, err
		}
		result = append(result, ReferenceWireTxID{Era: era, Hash: hash})
		if scanner.take("]") {
			break
		}
		if err := scanner.want(","); err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(scanner.rest) != "" {
		return nil, errors.New("trailing reference transaction rendering")
	}
	return result, nil
}
