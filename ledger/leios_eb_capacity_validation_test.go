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
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/plutusv4script"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

func TestLeiosPeerEndorserBlockAggregateCapacity(t *testing.T) {
	t.Parallel()
	for _, dimension := range []string{
		"transaction bytes", "manifest bytes", "memory", "steps",
		"reference scripts",
	} {
		t.Run(dimension, func(t *testing.T) {
			t.Parallel()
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
			pp := f.pparams
			// Every dimension fits exactly; decreasing just one bound rejects an
			// otherwise valid ordered closure, though either transaction fits alone.
			pp.MaxEndorserBlockTxsSize = uint32(len(txs[0]) + len(txs[1]))
			pp.MaxEndorserBlockExUnits.Memory = 2 * pathScriptExUnits
			pp.MaxEndorserBlockExUnits.Steps = 2 * pathScriptExUnits
			pp.MaxRefScriptSizePerEndorserBlock = uint32(2 * len(script))
			manifest, err := cbor.Encode(map[cbor.ByteString]uint64{
				cbor.NewByteString(f.txs[0].Hash().Bytes()): uint64(
					len(txs[0]),
				),
				cbor.NewByteString(f.txs[1].Hash().Bytes()): uint64(
					len(txs[1]),
				),
			})
			require.NoError(t, err)
			pp.MaxEndorserBlockReferencesSize = uint32(len(manifest))
			validate := func(raw [][]byte) error {
				return f.ls.ValidateLeiosEndorserBlockTransactions(
					t.Context(),
					f.block.Header(),
					f.originHash,
					raw,
				)
			}
			require.NoError(t, validate(txs))
			switch dimension {
			case "transaction bytes":
				pp.MaxEndorserBlockTxsSize--
			case "manifest bytes":
				pp.MaxEndorserBlockReferencesSize--
			case "memory":
				pp.MaxEndorserBlockExUnits.Memory--
			case "steps":
				pp.MaxEndorserBlockExUnits.Steps--
			case "reference scripts":
				pp.MaxRefScriptSizePerEndorserBlock--
			}
			require.NoError(t, validate(txs[:1]))
			require.NoError(t, validate(txs[1:]))
			require.ErrorIs(
				t,
				validate(txs),
				ErrInvalidLeiosEndorserBlockTransactions,
			)
		})
	}
}

func TestLeiosPeerEndorserBlockZeroCapacity(t *testing.T) {
	t.Parallel()
	for _, dimension := range []string{"transaction bytes", "manifest bytes"} {
		t.Run(dimension, func(t *testing.T) {
			t.Parallel()
			f := newPathFixture(t, nil, nil, pathTx{})
			switch dimension {
			case "transaction bytes":
				f.pparams.MaxEndorserBlockTxsSize = 0
			case "manifest bytes":
				f.pparams.MaxEndorserBlockReferencesSize = 0
			}
			err := f.ls.ValidateLeiosEndorserBlockTransactions(
				t.Context(),
				f.block.Header(),
				f.originHash,
				[][]byte{leiosBasisEndorserTx(t, f.txs[0])},
			)
			require.ErrorContains(t, err, "capacity unavailable")
		})
	}
}

// Nested execution units contribute to EB capacity, but nested reference
// scripts contribute only to the per-transaction ledger limit.
func TestLeiosPeerEndorserBlockNestedCapacity(t *testing.T) {
	t.Parallel()
	for _, dimension := range []string{"memory", "steps"} {
		t.Run(dimension, func(t *testing.T) {
			t.Parallel()
			script := plutusv4script.ContextScript(t,
				func(plutusv4script.Term) plutusv4script.Term {
					return plutusv4script.BoolConstant(true)
				})
			spec := pathTx{children: []pathLevel{{script: script}}}
			f := newPathFixture(t, nil, nil, spec, spec)
			f.pparams.MaxRefScriptSizePerEndorserBlock = 0
			f.pparams.MaxEndorserBlockExUnits.Memory = 2 * pathScriptExUnits
			f.pparams.MaxEndorserBlockExUnits.Steps = 2 * pathScriptExUnits
			txs := [][]byte{
				leiosBasisEndorserTx(t, f.txs[0]),
				leiosBasisEndorserTx(t, f.txs[1]),
			}
			validate := func() error {
				return f.ls.ValidateLeiosEndorserBlockTransactions(t.Context(),
					f.block.Header(), f.originHash, txs)
			}
			require.NoError(t, validate())
			switch dimension {
			case "memory":
				f.pparams.MaxEndorserBlockExUnits.Memory--
			case "steps":
				f.pparams.MaxEndorserBlockExUnits.Steps--
			}
			require.ErrorIs(
				t,
				validate(),
				ErrInvalidLeiosEndorserBlockTransactions,
			)
		})
	}
}
