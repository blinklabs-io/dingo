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

package safedecode

import (
	"errors"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// InLedgerEra decodes txCbor in the ledger's era when refusal is an era
// mismatch that reports that era as the older one. It serves a client that
// sends bytes without an era, whose transaction's era is only a decoder's
// guess. It returns false, and the refusal stands, when a node of the
// ledger's era would not decode the bytes.
func InLedgerEra(refusal error, txCbor []byte) (ledger.Transaction, bool) {
	mismatch, found := errors.AsType[*ledger.EraMismatch](refusal)
	if !found || mismatch.LedgerEra.Index >= mismatch.OtherEra.Index {
		return nil, false
	}
	era := uint(mismatch.LedgerEra.Index)
	tx, err := Transaction(era, txCbor)
	if err != nil || usesLaterEra(era, tx, txCbor) {
		return nil, false
	}
	return tx, true
}

// InNewerEra re-reads tx in Dijkstra when it carries what a later era than
// txType introduced. The decoder's guess falls back to an older era once the
// newer ones refuse the bytes, and that older era's decoder reads the newer
// content all the same. It returns false when tx is what its era says, or when
// Dijkstra does not read the bytes either.
func InNewerEra(
	txType uint,
	tx ledger.Transaction,
	txCbor []byte,
) (ledger.Transaction, bool) {
	if txType >= gdijkstra.EraIdDijkstra || !usesLaterEra(txType, tx, txCbor) {
		return nil, false
	}
	newer, err := Transaction(gdijkstra.EraIdDijkstra, txCbor)
	if err != nil {
		return nil, false
	}
	return newer, true
}

// usesLaterEra looks for what a later era introduced and gouroboros decodes
// in an earlier one all the same: a certificate set with a tag, a pool
// registration with a Leios key field, and a reference script in a Plutus
// language the era does not have.
func usesLaterEra(era uint, tx ledger.Transaction, txCbor []byte) bool {
	if era < conway.EraIdConway {
		body, _, ok := ArrayFirstItem(txCbor)
		if !ok || lcommon.ValidatePreConwaySetTags(body, 4) != nil {
			return true
		}
	}
	if era < gdijkstra.EraIdDijkstra {
		for _, certificate := range tx.Certificates() {
			pool, ok := certificate.(*lcommon.PoolRegistrationCertificate)
			if !ok {
				continue
			}
			// Ten fields until Dijkstra added the key, which may be null.
			var fields []cbor.RawMessage
			if _, err := cbor.Decode(pool.Cbor(), &fields); err != nil ||
				len(fields) != 10 {
				return true
			}
		}
	}
	outputs := tx.Outputs()
	if collateralReturn := tx.CollateralReturn(); collateralReturn != nil {
		outputs = append(outputs, collateralReturn)
	}
	for _, output := range outputs {
		switch output.ScriptRef().(type) {
		case lcommon.PlutusV3Script:
			if era < conway.EraIdConway {
				return true
			}
		case lcommon.PlutusV4Script:
			if era < gdijkstra.EraIdDijkstra {
				return true
			}
		}
	}
	return false
}
