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
	"math"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// witnessSetRedeemersKey is the witness-set map key of the redeemers.
const witnessSetRedeemersKey = 5

// evaluatedTxSizeForFee returns the fee size of tx with the evaluated
// execution units written into its redeemers.
//
// The minimum fee an evaluator reports is the fee of the transaction the
// client will submit, which carries the evaluated units rather than the
// placeholders it was evaluated with. Only the integer encodings of the units
// change: every other byte, including the redeemers' array or map form and
// the body's fixed-length script data hash, keeps its size.
func evaluatedTxSizeForFee(
	tx lcommon.Transaction,
	evaluated map[lcommon.RedeemerKey]lcommon.ExUnits,
) uint64 {
	return applySizeDelta(
		TxSizeForFee(tx),
		witnessSetUnitsSizeDelta(tx.Witnesses(), evaluated),
	)
}

// evaluatedDijkstraTxSizeForFee is evaluatedTxSizeForFee for a Dijkstra
// transaction, whose sub-transactions sit inside its body and carry their own
// redeemers.
func evaluatedDijkstraTxSizeForFee(
	tx *gdijkstra.DijkstraTransaction,
	results []gdijkstra.PlutusRedeemerEvaluation,
) uint64 {
	topLevel := make(map[lcommon.RedeemerKey]lcommon.ExUnits)
	subLevels := make(map[uint32]map[lcommon.RedeemerKey]lcommon.ExUnits)
	for _, result := range results {
		if result.SubTransactionIndex == nil {
			topLevel[result.Key] = result.ExUnits
			continue
		}
		idx := *result.SubTransactionIndex
		if subLevels[idx] == nil {
			subLevels[idx] = make(map[lcommon.RedeemerKey]lcommon.ExUnits)
		}
		subLevels[idx][result.Key] = result.ExUnits
	}
	delta := witnessSetUnitsSizeDelta(tx.Witnesses(), topLevel)
	subTxs := tx.Body.TxSubTransactions.Items()
	for idx, evaluated := range subLevels {
		if uint64(idx) >= uint64(len(subTxs)) {
			continue
		}
		delta += redeemerUnitsSizeDelta(
			subTxs[idx].WitnessSet.Cbor(),
			evaluated,
		)
	}
	return applySizeDelta(TxSizeForFee(tx), delta)
}

func applySizeDelta(size uint64, delta int64) uint64 {
	if delta < 0 {
		shrink := uint64(-delta)
		if shrink > size {
			return 0
		}
		return size - shrink
	}
	return saturatedAddUint64(size, uint64(delta))
}

func witnessSetUnitsSizeDelta(
	wits lcommon.TransactionWitnessSet,
	evaluated map[lcommon.RedeemerKey]lcommon.ExUnits,
) int64 {
	if wits == nil || len(evaluated) == 0 {
		return 0
	}
	stored, ok := wits.(interface{ Cbor() []byte })
	if !ok {
		return 0
	}
	return redeemerUnitsSizeDelta(stored.Cbor(), evaluated)
}

// redeemerUnitsSizeDelta returns how many bytes the witness set encoded as
// witnessSet grows, or shrinks when negative, when the execution units of
// each redeemer in evaluated are re-encoded with the evaluated values. A
// witness set it cannot walk yields zero, leaving the size as submitted.
func redeemerUnitsSizeDelta(
	witnessSet []byte,
	evaluated map[lcommon.RedeemerKey]lcommon.ExUnits,
) int64 {
	if len(witnessSet) == 0 || len(evaluated) == 0 {
		return 0
	}
	w := cborWalker{data: witnessSet}
	major, count, indefinite, ok := w.head()
	if !ok || major != cborMajorMap {
		return 0
	}
	for i := uint64(0); indefinite || i < count; i++ {
		if indefinite && w.atBreak() {
			break
		}
		keyMajor, key, _, ok := w.head()
		if !ok || keyMajor != cborMajorUint {
			return 0
		}
		if key != witnessSetRedeemersKey {
			if !w.skip() {
				return 0
			}
			continue
		}
		delta, ok := w.redeemersDelta(evaluated)
		if !ok {
			return 0
		}
		return delta
	}
	return 0
}

const (
	cborMajorUint  = 0
	cborMajorArray = 4
	cborMajorMap   = 5
)

type cborWalker struct {
	data []byte
	pos  int
}

// head reads one item head and returns its major type and argument; for an
// indefinite-length array or map the argument is zero and indefinite is true.
func (w *cborWalker) head() (byte, uint64, bool, bool) {
	if w.pos >= len(w.data) {
		return 0, 0, false, false
	}
	initial := w.data[w.pos]
	major := initial >> 5
	info := initial & 0x1f
	w.pos++
	switch {
	case info < 24:
		return major, uint64(info), false, true
	case info == 31:
		if major != cborMajorArray && major != cborMajorMap {
			return 0, 0, false, false
		}
		return major, 0, true, true
	case info > 27:
		return 0, 0, false, false
	}
	width := 1 << (info - 24)
	if len(w.data)-w.pos < width {
		return 0, 0, false, false
	}
	var arg uint64
	for _, b := range w.data[w.pos : w.pos+width] {
		arg = arg<<8 | uint64(b)
	}
	w.pos += width
	return major, arg, false, true
}

func (w *cborWalker) atBreak() bool {
	if w.pos < len(w.data) && w.data[w.pos] == 0xff {
		w.pos++
		return true
	}
	return false
}

func (w *cborWalker) skip() bool {
	if w.pos >= len(w.data) {
		return false
	}
	var item cbor.RawMessage
	n, err := cbor.Decode(w.data[w.pos:], &item)
	if err != nil || n <= 0 {
		return false
	}
	w.pos += n
	return true
}

// arrayOf reads an array head and reports whether it can hold want elements.
func (w *cborWalker) arrayOf(want uint64) (bool, bool) {
	major, count, indefinite, ok := w.head()
	if !ok || major != cborMajorArray || (!indefinite && count != want) {
		return false, false
	}
	return indefinite, true
}

// endArray consumes the break of an indefinite-length array.
func (w *cborWalker) endArray(indefinite bool) bool {
	return !indefinite || w.atBreak()
}

func (w *cborWalker) uint() (uint64, int, bool) {
	start := w.pos
	major, value, _, ok := w.head()
	if !ok || major != cborMajorUint {
		return 0, 0, false
	}
	return value, w.pos - start, true
}

// redeemersDelta walks the redeemers in either Conway form: the legacy array
// of [tag, index, data, ex_units] or the map of [tag, index] to
// [data, ex_units].
func (w *cborWalker) redeemersDelta(
	evaluated map[lcommon.RedeemerKey]lcommon.ExUnits,
) (int64, bool) {
	major, count, indefinite, ok := w.head()
	if !ok || (major != cborMajorArray && major != cborMajorMap) {
		return 0, false
	}
	var delta int64
	for i := uint64(0); indefinite || i < count; i++ {
		if indefinite && w.atBreak() {
			break
		}
		var entryDelta int64
		if major == cborMajorArray {
			entryDelta, ok = w.legacyRedeemerDelta(evaluated)
		} else {
			entryDelta, ok = w.mapRedeemerDelta(evaluated)
		}
		if !ok {
			return 0, false
		}
		delta += entryDelta
	}
	return delta, true
}

func (w *cborWalker) legacyRedeemerDelta(
	evaluated map[lcommon.RedeemerKey]lcommon.ExUnits,
) (int64, bool) {
	indefinite, ok := w.arrayOf(4)
	if !ok {
		return 0, false
	}
	key, ok := w.redeemerKey()
	if !ok || !w.skip() {
		return 0, false
	}
	delta, ok := w.exUnitsDelta(evaluated, key)
	if !ok || !w.endArray(indefinite) {
		return 0, false
	}
	return delta, true
}

func (w *cborWalker) mapRedeemerDelta(
	evaluated map[lcommon.RedeemerKey]lcommon.ExUnits,
) (int64, bool) {
	indefinite, ok := w.arrayOf(2)
	if !ok {
		return 0, false
	}
	key, ok := w.redeemerKey()
	if !ok || !w.endArray(indefinite) {
		return 0, false
	}
	indefinite, ok = w.arrayOf(2)
	if !ok || !w.skip() {
		return 0, false
	}
	delta, ok := w.exUnitsDelta(evaluated, key)
	if !ok || !w.endArray(indefinite) {
		return 0, false
	}
	return delta, true
}

func (w *cborWalker) redeemerKey() (lcommon.RedeemerKey, bool) {
	tag, _, ok := w.uint()
	if !ok || tag > math.MaxUint8 {
		return lcommon.RedeemerKey{}, false
	}
	index, _, ok := w.uint()
	if !ok || index > math.MaxUint32 {
		return lcommon.RedeemerKey{}, false
	}
	return lcommon.RedeemerKey{
		Tag:   lcommon.RedeemerTag(tag),
		Index: uint32(index),
	}, true
}

// exUnitsDelta reads [mem, steps] and returns the size change of writing the
// evaluated units for key in their shortest encoding, as cardano-ledger does,
// in place of the integers as encoded.
func (w *cborWalker) exUnitsDelta(
	evaluated map[lcommon.RedeemerKey]lcommon.ExUnits,
	key lcommon.RedeemerKey,
) (int64, bool) {
	indefinite, ok := w.arrayOf(2)
	if !ok {
		return 0, false
	}
	_, memWidth, ok := w.uint()
	if !ok {
		return 0, false
	}
	_, stepsWidth, ok := w.uint()
	if !ok || !w.endArray(indefinite) {
		return 0, false
	}
	units, found := evaluated[key]
	if !found {
		return 0, true
	}
	return int64(cborIntWidth(units.Memory)-memWidth) +
		int64(cborIntWidth(units.Steps)-stepsWidth), true
}

// cborIntWidth is the shortest encoded width of value; a negative value
// encodes its argument as -1-value.
func cborIntWidth(value int64) int {
	if value < 0 {
		value = -1 - value
	}
	switch {
	case value < 24:
		return 1
	case value <= math.MaxUint8:
		return 2
	case value <= math.MaxUint16:
		return 3
	case value <= math.MaxUint32:
		return 5
	default:
		return 9
	}
}
