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

package ouroboros

import (
	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/internal/txsize"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// peerDecodeLimits are the bounds applied to peer bytes before the ledger
// decoder runs. Each is a rule the ledger itself enforces, so a value it
// refuses is one the ledger would refuse after the decode.
type peerDecodeLimits struct {
	// maxTxSize is the ledger's MaxTxSize for the transaction's era. Zero
	// means unknown.
	maxTxSize uint
}

// peerDecodeLimits reads the limits for a transaction of txType from the
// ledger's current parameters. Without a ledger, or without parameters, no
// limit is known and nothing is refused on that account.
func (o *Ouroboros) peerDecodeLimits(txType uint) peerDecodeLimits {
	if o.decodeLimits != nil {
		return o.decodeLimits(txType)
	}
	var limits peerDecodeLimits
	if o.ledgerState == nil {
		return limits
	}
	if maxSize, known := o.ledgerState.MaxTxSize(txType); known {
		limits.maxTxSize = maxSize
	}
	return limits
}

// rationalWidthForTxType returns the widest tag-30 component, in significant
// bytes, that a transaction of txType may carry as written, or zero when its
// era accepts any width.
//
// The Word64 rule belongs to the Dijkstra wire format, which is valid only
// from protocol version 12, so it holds for every Dijkstra-format value
// whatever version the local ledger reports, including while it catches up
// to a chain that is already past the hard fork. Earlier formats bound the
// reduced rational and accept a wider component that reduces to a valid one,
// and a network can run version 12 while its early blocks are still Conway
// format, so the ledger's version cannot decide the rule: the value's own era
// does.
func rationalWidthForTxType(txType uint) int {
	if txType == gledger.TxTypeDijkstra {
		return safedecode.Word64Bytes
	}
	return 0
}

// decodeTxsubmissionTx is the production txsubmissionTxDecoder. It applies
// the ledger's own rules that bound the decode's cost before the decode runs:
// the mempool's MaxTxSize check otherwise runs only after it, and the ledger
// decoder is quadratic in an oversized rational component.
func (o *Ouroboros) decodeTxsubmissionTx(
	txType uint,
	txCbor []byte,
) (common.Transaction, error) {
	limits := o.peerDecodeLimits(txType)
	if limits.maxTxSize > 0 {
		size := uint(txsize.FromCBOR(txType, txCbor)) //nolint:gosec // bounded by len(txCbor)
		if size > limits.maxTxSize {
			return nil, shelley.MaxTxSizeUtxoError{
				TxSize:    size,
				MaxTxSize: limits.maxTxSize,
			}
		}
	}
	if err := safedecode.RejectOversizedRationals(
		txCbor,
		rationalWidthForTxType(txType),
	); err != nil {
		return nil, err
	}
	return gledger.NewTransactionFromCbor(txType, txCbor)
}
