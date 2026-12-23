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

package eras

import (
	"fmt"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// LedgerAddress returns the address bytes the ledger holds for an output
// whose transaction stored the address as stored. fromCborBothAddr
// (Address.hs) keeps only the consumed prefix of the address before protocol
// version 7, and before version 9 rebuilds a pointer through
// mkPtrNormalized (Credential.hs), which zeroes every component when one is
// out of range. Later versions reject both, so applying them to any stored
// output is safe. The lenient gouroboros decoder reproduces that crop and
// normalization. A Byron address is kept as stored: the ledger holds its
// original serialization, which re-encoding the decoded attributes need not
// reproduce.
func LedgerAddress(stored []byte) ([]byte, error) {
	if len(stored) == 0 || stored[0]>>4 == lcommon.AddressTypeByron {
		return stored, nil
	}
	addr, err := lcommon.NewAddressFromBytesLenient(stored)
	if err != nil {
		return nil, fmt.Errorf("address: %w", err)
	}
	return addr.Bytes()
}
