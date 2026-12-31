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
	"crypto/mldsa"
	"encoding/hex"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/stretchr/testify/require"
)

// mlDsaSpendScript returns a PlutusV3 spend validator that succeeds only if
// verifyMlDsaSignature accepts a fresh ML-DSA-44 signature.
func mlDsaSpendScript(t *testing.T) lcommon.PlutusV3Script {
	t.Helper()
	key, err := mldsa.GenerateKey(mldsa.MLDSA44())
	require.NoError(t, err)
	message := []byte("dingo CIP-0206 prototype")
	signature, err := key.Sign(nil, message, &mldsa.Options{})
	require.NoError(t, err)
	// CIP-0206 object: version 1, ML-DSA-44, kind (1 key, 2 signature).
	literal := func(prefix, body []byte) string {
		return "(con bytestring #" + hex.EncodeToString(prefix) +
			hex.EncodeToString(body) + ")"
	}
	verify := "[[[(builtin verifyMlDsaSignature) " +
		literal([]byte{1, 0, 1, 1}, key.PublicKey().Bytes()) + "] " +
		literal(nil, message) + "] " +
		literal([]byte{1, 0, 1, 2}, signature) + "]"
	return lcommon.PlutusV3Script(plutusProgramBytes(
		t,
		"(program 1.1.0 (lam ctx (force [[[(force (builtin ifThenElse)) "+
			verify+"] (delay (con unit ()))] (delay (error))])))",
	))
}

// TestCIP0206PrototypeBuiltinsFollowNetworkSwitch evaluates one transaction
// against a ledger state under each setting, sharing whatever the earlier
// evaluations cached.
func TestCIP0206PrototypeBuiltinsFollowNetworkSwitch(t *testing.T) {
	t.Parallel()
	pp := &conway.ConwayProtocolParameters{
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
			Major: lcommon.ProtocolVersionVanRossem,
		},
		CostModels: map[uint][]int64{
			2: defaultMachineCostModel(t, lang.LanguageVersionV3),
		},
		MaxTxExUnits: lcommon.ExUnits{
			Memory: 10_000_000,
			Steps:  1_000_000_000,
		},
	}
	tx, ls := newSpendOutcomeTx(
		t, []lcommon.Script{mlDsaSpendScript(t)},
	)
	evaluate := func(pq *pqcrypto.Config) error {
		_, _, _, err := EvaluateTxConway(tx, lcommon.WithPQConfig(ls, pq), pp)
		return err
	}
	optedIn := &pqcrypto.Config{Enabled: true, PlutusBuiltins: true}
	optedOut := &pqcrypto.Config{Enabled: true}
	require.Error(t, evaluate(optedOut))
	require.NoError(t, evaluate(optedIn))
	require.Error(t, evaluate(optedOut))
	require.Error(t, evaluate(nil))
}
