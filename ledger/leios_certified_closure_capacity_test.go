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
	"errors"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/plutusv4script"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

// certifiedClosureCapacityFixture is a ledger holding two funded transactions
// whose closure fits every endorser-block bound exactly: the total size, the
// total declared execution units, and the reference-script bytes both
// transactions resolve.
type certifiedClosureCapacityFixture struct {
	*pathFixture
	raw []cbor.RawMessage
}

func newCertifiedClosureCapacityFixture(
	t *testing.T,
) *certifiedClosureCapacityFixture {
	t.Helper()
	script := plutusv4script.ContextScript(
		t,
		func(plutusv4script.Term) plutusv4script.Term {
			return plutusv4script.BoolConstant(true)
		},
	)
	spec := pathTx{top: pathLevel{script: script}}
	f := newPathFixture(t, nil, nil, spec, spec)
	txs := [][]byte{
		leiosBasisEndorserTx(t, f.txs[0]),
		leiosBasisEndorserTx(t, f.txs[1]),
	}
	f.pparams.MaxEndorserBlockTxsSize = uint32(len(txs[0]) + len(txs[1]))
	f.pparams.MaxEndorserBlockExUnits.Memory = 2 * pathScriptExUnits
	f.pparams.MaxEndorserBlockExUnits.Steps = 2 * pathScriptExUnits
	f.pparams.MaxRefScriptSizePerEndorserBlock = uint32(2 * len(script))
	return &certifiedClosureCapacityFixture{
		pathFixture: f,
		raw: []cbor.RawMessage{
			cbor.RawMessage(txs[0]),
			cbor.RawMessage(txs[1]),
		},
	}
}

func (f *certifiedClosureCapacityFixture) apply() error {
	f.t.Helper()
	_, err := leiosApplyTestApplyEndorserBlock(
		f.t, f.ls, f.db, f.point(), f.block.BlockNumber(), pathBlockSlot,
		leiosApplyTestEbHash(0xe1), f.raw...,
	)
	return err
}

func (f *certifiedClosureCapacityFixture) requireClosureApplied() {
	f.t.Helper()
	for i, tx := range f.txs {
		stored, err := f.ls.ledgerDB().GetTransactionByHash(
			f.t.Context(), tx.Hash().Bytes(), nil,
		)
		require.NoError(f.t, err)
		require.NotNil(f.t, stored, "transaction %d not applied", i)
	}
}

// requireNoClosureState asserts the rejected closure left nothing behind: no
// transaction row, no stored closure backing, and every input still unspent.
func (f *certifiedClosureCapacityFixture) requireNoClosureState() {
	f.t.Helper()
	for i, tx := range f.txs {
		stored, err := f.ls.ledgerDB().GetTransactionByHash(
			f.t.Context(), tx.Hash().Bytes(), nil,
		)
		require.NoError(f.t, err)
		require.Nil(f.t, stored, "transaction %d was stored", i)
		require.True(f.t, f.inputUnspent(i), "transaction %d spent its input", i)
	}
	backing, err := f.db.GetLeiosEBBackingTxs(
		leiosApplyTestEbHash(0xe1), pathBlockSlot,
	)
	require.Empty(f.t, backing, "closure backing was stored")
	require.Error(f.t, err)
}

// A closure whose total meets every bound exactly, and so passes all four
// caps, applies.
func TestApplyEndorserBlockAcceptsClosureAtEveryBound(t *testing.T) {
	t.Parallel()
	f := newCertifiedClosureCapacityFixture(t)
	require.NoError(t, f.apply())
	f.requireClosureApplied()
}

// The certified closure is bounded by the same three protocol parameters as a
// received endorser block: one unit over the bound in any dimension is a
// validation verdict that leaves no state.
func TestApplyEndorserBlockRejectsClosureOverCapacity(t *testing.T) {
	t.Parallel()
	for _, dimension := range []string{
		"transaction bytes", "memory", "steps", "reference scripts",
	} {
		t.Run(dimension, func(t *testing.T) {
			t.Parallel()
			f := newCertifiedClosureCapacityFixture(t)
			switch dimension {
			case "transaction bytes":
				f.pparams.MaxEndorserBlockTxsSize--
			case "memory":
				f.pparams.MaxEndorserBlockExUnits.Memory--
			case "steps":
				f.pparams.MaxEndorserBlockExUnits.Steps--
			case "reference scripts":
				f.pparams.MaxRefScriptSizePerEndorserBlock--
			}
			err := f.apply()
			require.ErrorIs(t, err, ErrInvalidLeiosEndorserBlockTransactions)
			var validationErr *leiosEndorserBlockValidationError
			require.True(t, errors.As(err, &validationErr))
			f.requireNoClosureState()
		})
	}
}

// A zero bound is a hard zero, as it is for a received endorser block: a
// closure with any transaction cannot fit a zero transaction-size bound, and
// the fixture's transactions declare execution units and resolve reference
// scripts, so zero bounds in those dimensions admit neither.
func TestApplyEndorserBlockZeroCapacityAdmitsNothing(t *testing.T) {
	t.Parallel()
	for _, dimension := range []string{
		"transaction bytes", "memory", "steps", "reference scripts",
	} {
		t.Run(dimension, func(t *testing.T) {
			t.Parallel()
			f := newCertifiedClosureCapacityFixture(t)
			switch dimension {
			case "transaction bytes":
				f.pparams.MaxEndorserBlockTxsSize = 0
			case "memory":
				f.pparams.MaxEndorserBlockExUnits.Memory = 0
			case "steps":
				f.pparams.MaxEndorserBlockExUnits.Steps = 0
			case "reference scripts":
				f.pparams.MaxRefScriptSizePerEndorserBlock = 0
			}
			err := f.apply()
			require.ErrorIs(t, err, ErrInvalidLeiosEndorserBlockTransactions)
			var validationErr *leiosEndorserBlockValidationError
			require.True(t, errors.As(err, &validationErr))
			f.requireNoClosureState()
		})
	}
}

// boundOneTransaction sets the dimension's bound to what one of the
// fixture's two near-identical transactions uses and leaves the others at
// two transactions' worth, so only that dimension can reject.
func (f *certifiedClosureCapacityFixture) boundOneTransaction(
	dimension string,
	size int,
) {
	switch dimension {
	case "transaction bytes":
		f.pparams.MaxEndorserBlockTxsSize = uint32(size)
	case "memory":
		f.pparams.MaxEndorserBlockExUnits.Memory = pathScriptExUnits
	case "steps":
		f.pparams.MaxEndorserBlockExUnits.Steps = pathScriptExUnits
	case "reference scripts":
		f.pparams.MaxRefScriptSizePerEndorserBlock /= 2
	}
}

var certifiedClosureCapacityDimensions = []string{
	"transaction bytes", "memory", "steps", "reference scripts",
}

// A transaction repeated within a closure is applied once but takes capacity
// at every occurrence, as every entry of the endorser block does.
func TestApplyEndorserBlockCountsRepeatedClosureTransactions(t *testing.T) {
	t.Parallel()
	for _, dimension := range certifiedClosureCapacityDimensions {
		t.Run(dimension, func(t *testing.T) {
			t.Parallel()
			f := newCertifiedClosureCapacityFixture(t)
			f.boundOneTransaction(dimension, len(f.raw[0]))
			f.raw = []cbor.RawMessage{f.raw[0], f.raw[0]}
			err := f.apply()
			require.ErrorIs(t, err, ErrInvalidLeiosEndorserBlockTransactions)
			f.requireNoClosureState()
		})
	}
}

// A transaction the ledger already holds is not applied again but still
// takes capacity in the closure that lists it.
func TestApplyEndorserBlockCountsAlreadyAppliedClosureTransactions(
	t *testing.T,
) {
	t.Parallel()
	for _, dimension := range certifiedClosureCapacityDimensions {
		t.Run(dimension, func(t *testing.T) {
			t.Parallel()
			f := newCertifiedClosureCapacityFixture(t)
			all := f.raw
			f.raw = all[:1]
			require.NoError(t, f.apply())
			f.boundOneTransaction(dimension, len(all[1]))
			_, err := leiosApplyTestApplyEndorserBlock(
				f.t, f.ls, f.db, f.point(), f.block.BlockNumber(),
				pathBlockSlot, leiosApplyTestEbHash(0xe2), all...,
			)
			require.ErrorIs(t, err, ErrInvalidLeiosEndorserBlockTransactions)
		})
	}
}
