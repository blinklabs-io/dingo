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
	"reflect"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/utxoref"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// cachedSignatureResults counts the outcomes held by cache without looking
// any of them up, which would verify a missing one.
func cachedSignatureResults(cache *eras.SignatureResultCache) int {
	v := reflect.ValueOf(cache).Elem()
	return v.FieldByName("current").Len() + v.FieldByName("previous").Len()
}

// Candidate preparation runs concurrently, so it is where signatures must be
// verified: the serial validation that follows then only looks them up. A
// bad witness passes preparation and is still refused by validation.
func TestParallelLeiosPreparationVerifiesSignatures(t *testing.T) {
	t.Parallel()
	for _, corrupt := range []bool{false, true} {
		f := newLeiosCertApplyFixture(t)
		if corrupt {
			f.corruptEndorserWitness()
		}
		f.ls.sigResults = eras.NewSignatureResultCache(0)
		_, err := f.ls.WithParallelLeiosSelection(
			t.Context(),
			f.originHash,
			leiosCertApplyAnnouncingSlot,
			func(
				prepare func([]byte) (forging.PreparedLeiosTransaction, error),
				validate func(forging.PreparedLeiosTransaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
				_ forging.TxRefScriptSizeFunc,
				admit func(forging.PreparedLeiosTransaction) error,
				_ func() bool,
			) error {
				token, err := prepare(f.ebTxs[0])
				if err != nil {
					return err
				}
				require.Equal(t, 1, cachedSignatureResults(f.ls.sigResults),
					"preparation must verify the candidate's signatures")
				_, err = validate(
					token,
					map[utxoref.Key]struct{}{},
					map[utxoref.Key]lcommon.Utxo{},
				)
				if err != nil {
					return err
				}
				return admit(token)
			},
		)
		if corrupt {
			require.ErrorContains(t, err, "invalid vkey signature")
		} else {
			require.NoError(t, err)
		}
	}
}
