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

package ogmios

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"sync/atomic"

	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
)

// ChainPoint is a point on the chain. The zero value is not a valid point:
// the origin is Origin set.
type ChainPoint struct {
	Origin bool
	Slot   uint64
	// ID is the block header hash, hex encoded.
	ID string
}

// ChainTip is the tip of the chain. Height is the tip block's number.
type ChainTip struct {
	Origin bool
	Slot   uint64
	// ID is the block header hash, hex encoded.
	ID     string
	Height uint64
}

// ChainEvent is one step of a chain cursor: a block to roll forward to, or a
// point to roll back to. Tip is the chain tip when the step was produced.
type ChainEvent struct {
	// Block is set for a roll-forward.
	Block gledger.Block
	// ByronEpochSlots is the number of slots in a Byron epoch on this
	// network, which a Byron block's slot is counted in. Zero means the
	// mainnet length.
	ByronEpochSlots uint64
	// RollBackTo is the point a roll-backward returns to; it is read only
	// when Block is nil.
	RollBackTo ChainPoint
	Tip        ChainTip
}

func (e ChainEvent) byronEpochSlots() uint64 {
	if e.ByronEpochSlots == 0 {
		return byron.ByronSlotsPerEpoch
	}
	return e.ByronEpochSlots
}

// ChainSource supplies chain cursors.
type ChainSource interface {
	// Intersect finds the first of points on the chain and returns a cursor
	// that follows the chain from it. Without an intersection it returns
	// ErrNoIntersection and the current tip. The cursor must be closed.
	Intersect(
		ctx context.Context,
		points []ChainPoint,
	) (ChainCursor, ChainPoint, ChainTip, error)
	// Tip returns the current chain tip.
	Tip(ctx context.Context) ChainTip
	// FromOrigin returns a cursor that follows the chain from its start, for
	// a connection that asks for blocks before choosing an intersection.
	FromOrigin(ctx context.Context) (ChainCursor, error)
}

// ChainCursor is one connection's position on the chain.
type ChainCursor interface {
	// Next waits for the next chain event after the cursor's position. It
	// returns when ctx ends or the cursor is closed.
	Next(ctx context.Context) (ChainEvent, error)
	// Close releases the cursor and unblocks a pending Next.
	Close()
}

// ErrNoIntersection is returned by ChainSource.Intersect when none of the
// points is on the chain.
var ErrNoIntersection = errors.New("no intersection found")

var errChainSyncUnavailable = errors.New("chain synchronization unavailable")

const (
	chainSyncProtocol = "chainSync"

	// codeIntersectionNotFound answers a findIntersection whose points are
	// all off the chain.
	codeIntersectionNotFound = 1000
	// codeIntersectionInterleaved answers a findIntersection sent while
	// nextBlock requests are unanswered.
	codeIntersectionInterleaved = 1001
)

// chainSync is one connection's chain synchronization state. Its connection
// calls it from one goroutine at a time.
type chainSync struct {
	source ChainSource

	// unanswered counts the nextBlock requests accepted and not yet answered.
	// Its connection's reader and its chain synchronization worker both touch
	// it.
	unanswered atomic.Int32

	cursor ChainCursor
	// rollbackTo is the intersection the next nextBlock reports before the
	// cursor's own events, as the ChainSync protocol answers the first
	// request after an intersection with a roll-backward to it.
	rollbackTo *ChainPoint
}

func (c *chainSync) register(
	methods map[string]rpcMethod,
	protocols map[string]string,
) {
	for name, method := range map[string]rpcMethod{
		"findIntersection": c.findIntersection,
		"nextBlock":        c.nextBlock,
	} {
		methods[name] = method
		protocols[name] = chainSyncProtocol
	}
}

// admit counts a nextBlock request when the connection's reader accepts it. A
// findIntersection that arrives while any is unanswered is refused, as the
// ChainSync protocol cannot change its intersection with requests in flight.
func (c *chainSync) admit(method string) *rpcError {
	switch method {
	case "nextBlock":
		c.unanswered.Add(1)
	case "findIntersection":
		if c.unanswered.Load() > 0 {
			return &rpcError{
				Code: codeIntersectionInterleaved,
				Message: "Cannot interleave 'findIntersection' requests " +
					"with 'nextBlock'. Note that you should never face " +
					"this error. If you do, please open an issue.",
			}
		}
	}
	return nil
}

func (c *chainSync) finished(method string) {
	if method == "nextBlock" {
		c.unanswered.Add(-1)
	}
}

// release closes the cursor when the connection ends.
func (c *chainSync) release() {
	if c.cursor != nil {
		c.cursor.Close()
		c.cursor = nil
	}
	c.rollbackTo = nil
}

func (c *chainSync) findIntersection(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	points, fault := decodeFindIntersectionParams(raw)
	if fault != nil {
		return nil, fault
	}
	if c.source == nil {
		return nil, internalError(errChainSyncUnavailable)
	}
	cursor, intersection, tip, err := c.source.Intersect(ctx, points)
	if errors.Is(err, ErrNoIntersection) {
		return nil, &rpcError{
			Code:    codeIntersectionNotFound,
			Message: "No intersection found.",
			Data:    map[string]any{"tip": encodeChainTip(tip)},
		}
	}
	if err != nil {
		return nil, internalError(err)
	}
	c.release()
	c.cursor = cursor
	c.rollbackTo = &intersection
	return map[string]any{
		"intersection": encodeChainPoint(intersection),
		"tip":          encodeChainTip(tip),
	}, nil
}

func (c *chainSync) nextBlock(
	ctx context.Context,
	_ json.RawMessage,
) (any, *rpcError) {
	if c.source == nil {
		return nil, internalError(errChainSyncUnavailable)
	}
	if c.cursor == nil {
		cursor, err := c.source.FromOrigin(ctx)
		if err != nil {
			return nil, internalError(err)
		}
		c.cursor = cursor
		// Ogmios opens every connection at the origin, so its first reply
		// is a roll-backward to it.
		c.rollbackTo = &ChainPoint{Origin: true}
	}
	if c.rollbackTo != nil {
		point := *c.rollbackTo
		c.rollbackTo = nil
		return map[string]any{
			"direction": "backward",
			"point":     encodeChainPoint(point),
			"tip":       encodeChainTip(c.source.Tip(ctx)),
		}, nil
	}
	event, err := c.cursor.Next(ctx)
	if err != nil {
		return nil, internalError(err)
	}
	if event.Block == nil {
		return map[string]any{
			"direction": "backward",
			"point":     encodeChainPoint(event.RollBackTo),
			"tip":       encodeChainTip(event.Tip),
		}, nil
	}
	block, err := encodeBlock(
		event.Block, event.byronEpochSlots(),
	)
	if err != nil {
		return nil, internalError(err)
	}
	return map[string]any{
		"direction": "forward",
		"block":     block,
		"tip":       encodeChainTip(event.Tip),
	}, nil
}

func decodeFindIntersectionParams(
	raw json.RawMessage,
) ([]ChainPoint, *rpcError) {
	params, fault := paramsObject(raw)
	if fault != nil {
		return nil, fault
	}
	value, ok := params["points"]
	if !ok || string(value) == "null" {
		return nil, paramsRejected(`field "points" not found`)
	}
	var entries []json.RawMessage
	if json.Unmarshal(value, &entries) != nil {
		return nil, paramsRejected(
			"parsing [] failed, expected Array, but encountered " +
				jsonKind(value),
		)
	}
	points := make([]ChainPoint, len(entries))
	for i, entry := range entries {
		point, fault := decodeChainPoint(entry, i)
		if fault != nil {
			return nil, fault
		}
		points[i] = point
	}
	return points, nil
}

// decodeChainPoint reads a point as Ogmios does: the string "origin", or an
// object with a slot and a block hash. The messages are Ogmios v7.0.0's.
func decodeChainPoint(raw json.RawMessage, index int) (ChainPoint, *rpcError) {
	item := fmt.Sprintf("invalid item [%d]", index)
	var text string
	if json.Unmarshal(raw, &text) == nil && text == "origin" {
		return ChainPoint{Origin: true}, nil
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return ChainPoint{}, paramsRejected(
			item + ": parsing Point failed, expected Object, but " +
				"encountered " + jsonKind(raw),
		)
	}
	slotRaw, ok := fields["slot"]
	if !ok {
		return ChainPoint{}, paramsRejected(item + `: key "slot" not found`)
	}
	idRaw, ok := fields["id"]
	if !ok {
		return ChainPoint{}, paramsRejected(item + `: key "id" not found`)
	}
	slot, fault := decodeWord64(slotRaw, item+".slot")
	if fault != nil {
		return ChainPoint{}, fault
	}
	var id string
	if jsonKind(idRaw) != "String" || json.Unmarshal(idRaw, &id) != nil {
		return ChainPoint{}, paramsRejected(
			item + ".id: parsing Text failed, expected String, but " +
				"encountered " + jsonKind(idRaw),
		)
	}
	hash, err := hex.DecodeString(id)
	if err != nil || len(hash) != 32 {
		return ChainPoint{}, paramsRejected(
			item + ": cannot decode given hash digest from base16 text",
		)
	}
	return ChainPoint{Slot: slot, ID: hex.EncodeToString(hash)}, nil
}

// decodeWord64 reads a JSON number as Aeson's Word64 parser does: an
// integral value in range is accepted whatever its notation, such as 5.0.
func decodeWord64(raw json.RawMessage, where string) (uint64, *rpcError) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	token, err := decoder.Token()
	number, isNumber := token.(json.Number)
	if err != nil || !isNumber {
		return 0, paramsRejected(
			where + ": parsing Word64 failed, expected Number, but " +
				"encountered " + jsonKind(raw),
		)
	}
	value, ok := new(big.Rat).SetString(number.String())
	if ok && value.IsInt() && value.Sign() >= 0 &&
		value.Num().IsUint64() {
		return value.Num().Uint64(), nil
	}
	return 0, paramsRejected(
		where + ": parsing Word64 failed, value is either floating or " +
			"will cause over or underflow " + showScientific(number.String()),
	)
}

// showScientific formats a JSON number as Haskell's Show instance for
// Scientific does, which Ogmios includes in its messages.
func showScientific(literal string) string {
	mantissa, exponent, _ := strings.Cut(strings.ToLower(literal), "e")
	negative := strings.HasPrefix(mantissa, "-")
	mantissa = strings.TrimPrefix(strings.TrimPrefix(mantissa, "-"), "+")
	whole, fraction, _ := strings.Cut(mantissa, ".")
	power := 0
	if exponent != "" {
		power, _ = strconv.Atoi(exponent)
	}
	digits := strings.TrimLeft(whole+fraction, "0")
	// The value is 0.digits * 10^place.
	place := len(whole) + power - (len(whole+fraction) - len(digits))
	digits = strings.TrimRight(digits, "0")
	sign := ""
	if negative {
		sign = "-"
	}
	switch {
	case digits == "":
		return sign + "0.0"
	case place < 0 || place > 7:
		rest := digits[1:]
		if rest == "" {
			rest = "0"
		}
		return sign + digits[:1] + "." + rest + "e" + strconv.Itoa(place-1)
	case place <= 0:
		return sign + "0." + strings.Repeat("0", -place) + digits
	case len(digits) <= place:
		return sign + digits + strings.Repeat("0", place-len(digits)) + ".0"
	default:
		return sign + digits[:place] + "." + digits[place:]
	}
}

func encodeChainPoint(point ChainPoint) any {
	if point.Origin {
		return "origin"
	}
	return map[string]any{"slot": point.Slot, "id": point.ID}
}

func encodeChainTip(tip ChainTip) any {
	if tip.Origin {
		return "origin"
	}
	return map[string]any{
		"slot":   tip.Slot,
		"id":     tip.ID,
		"height": tip.Height,
	}
}
