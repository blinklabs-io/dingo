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

package utxoset

import (
	"context"
	"errors"
	"io"

	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
)

// WriteStakeProjection serializes a read-only view for continuous stake replay.
func (s *Set) WriteStakeProjection(
	ctx context.Context,
	w io.Writer,
	firstMark, start uint64,
) error {
	return s.store.WriteStakeProjection(ctx, w, firstMark, start, projectOutput)
}

// The ledger uses the address for stake and the coin for collateral and
// stake changes. It never needs a payment key hash, assets, datum or script
// bytes when replaying independently authenticated, already-valid blocks.
func projectOutput(raw []byte) ([]byte, error) {
	o, err := gledger.NewTransactionOutputFromCbor(raw)
	if err != nil {
		return nil, err
	}
	if o == nil || o.Amount() == nil || !o.Amount().IsUint64() {
		return nil, errors.New("invalid checkpoint output")
	}
	a, err := o.Address().Bytes()
	if err != nil {
		return nil, err
	}
	if len(a) >= 29 && a[0]>>4 <= 7 {
		a = append([]byte(nil), a...)
		clear(a[1:29])
	}
	return cbor.Encode([]any{a, o.Amount().Uint64()})
}

// OpenStakeProjection restores a verified checkpoint in a fresh scratch
// directory. The caller owns the directory and must discard it on failure.
func OpenStakeProjection(
	ctx context.Context,
	dir string,
	r io.Reader,
) (*Set, error) {
	s, err := openSet(
		Config{Dir: dir, MemTableSize: 32 << 20, BlockCacheSize: 16 << 20},
		nil,
	)
	if err != nil {
		return nil, err
	}
	if err = s.store.RestoreStakeProjection(ctx, r); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	s.stakeProjection = true
	return s, nil
}
