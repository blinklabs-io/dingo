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
	"context"
	"errors"
	"math/big"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// queryRatio is a plain Rational in a query reply. The ledger writes a plain
// Rational with the tag 30 only from protocol version 9 and encodes a query
// result at the lowest version of the ledger's era (Shelley through Babbage
// below 9, Conway 9), so the tag is present only from Conway. A ratio bounded
// to the unit interval is always tagged and is not written with this type.
type queryRatio struct {
	rat    *big.Rat
	tagged bool
}

// String renders the value rather than the pointer, so formatted replies
// compare by content.
func (r queryRatio) String() string {
	if r.rat == nil {
		return "<nil>"
	}
	return r.rat.String()
}

// MarshalCBOR writes the rational with or without the tag 30.
func (r queryRatio) MarshalCBOR() ([]byte, error) {
	if r.rat == nil {
		return nil, errors.New("query rational: nil value")
	}
	if r.tagged {
		return cbor.Encode(&cbor.Rat{Rat: r.rat})
	}
	if !r.rat.Num().IsUint64() || !r.rat.Denom().IsUint64() {
		return nil, errors.New(
			"query rational: numerator and denominator must fit in uint64",
		)
	}
	return cbor.Encode([]uint64{r.rat.Num().Uint64(), r.rat.Denom().Uint64()})
}

// poolStakeEntry is the ledger's IndividualPoolStake without a BLS key: the
// stake fraction, the pool's stake and its VRF key hash.
type poolStakeEntry struct {
	Fraction queryRatio
	Stake    uint64
	VrfHash  ledger.Blake2b256
	// WithBlsKey adds the fourth element GetPoolDistr2 carries from the
	// Dijkstra era, the pool's optional BLS key state: [] when it has none,
	// [BlsKey] when it has one.
	WithBlsKey bool
	BlsKey     *olocalstatequery.BlsKeyState
}

// MarshalCBOR writes the three-element array, or the four-element one when
// WithBlsKey is set.
func (e poolStakeEntry) MarshalCBOR() ([]byte, error) {
	if !e.WithBlsKey {
		return cbor.Encode([]any{e.Fraction, e.Stake, e.VrfHash})
	}
	maybe := []any{}
	if e.BlsKey != nil {
		maybe = []any{e.BlsKey}
	}
	return cbor.Encode([]any{e.Fraction, e.Stake, e.VrfHash, maybe})
}

// poolFractionEntry is a legacy GetPoolDistr or GetStakeDistribution entry:
// the stake fraction and the pool's VRF key hash.
type poolFractionEntry struct {
	Fraction queryRatio
	VrfHash  ledger.Blake2b256
}

// MarshalCBOR writes the two-element array.
func (e poolFractionEntry) MarshalCBOR() ([]byte, error) {
	return cbor.Encode([]any{e.Fraction, e.VrfHash})
}

// queryRatioTagged reports whether a plain Rational in a reply at at carries
// the tag 30. The reply is encoded at the lowest protocol version of the
// ledger's era at at, the era the query was asked and checked in, so the tag
// is present from Conway on and absent before it, whatever the protocol
// parameters in force. A query that passed the era check uses the era the
// check accepted, so an era transition after the check cannot change the
// encoding. A handler called without the check reads the era itself; a ledger
// that has published no state has none and keeps the tagged form.
func (ls *LedgerState) queryRatioTagged(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
) (bool, error) {
	return ls.queryReplyEraAtLeast(ctx, at, txn, eras.ConwayEraDesc.Id)
}

// queryReplyEraAtLeast reports whether the era a reply at at is encoded in,
// read as queryRatioTagged describes, is eraID or later. A ledger that has
// published no state reports true.
func (ls *LedgerState) queryReplyEraAtLeast(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
	eraID uint,
) (bool, error) {
	if era, ok := ctx.Value(queryEraKey{}).(*eras.EraDesc); ok {
		return era.Id >= eraID, nil
	}
	era, err := ls.queryLedgerEra(ctx, at, txn)
	if errors.Is(err, errNoLedgerEra) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return era.Id >= eraID, nil
}

// queryEraKey is the context key for the era a Shelley-based query was
// checked in.
type queryEraKey struct{}

// withQueryEra returns ctx carrying era, the era queryShelley checked the
// query in, for the handler that answers it.
func withQueryEra(ctx context.Context, era *eras.EraDesc) context.Context {
	return context.WithValue(ctx, queryEraKey{}, era)
}
