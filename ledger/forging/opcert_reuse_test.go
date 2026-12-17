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

package forging

import (
	"context"
	"encoding/hex"
	"errors"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/stretchr/testify/require"
)

type introQuery struct {
	parent []byte
	pool   lcommon.PoolKeyHash
	hot    []byte
	seq    uint64
	period uint64
}

// fakeIntroductions answers from a set of certificates the chain holds.
type fakeIntroductions struct {
	mu      sync.Mutex
	held    map[uint64]bool // issue number
	err     error
	queries []introQuery
}

func (f *fakeIntroductions) OpCertIntroducedOnChain(
	_ context.Context,
	parent []byte,
	pool lcommon.PoolKeyHash,
	hot []byte,
	seq, period uint64,
) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, introQuery{parent, pool, hot, seq, period})
	return f.held[seq], f.err
}

func reuseBuilder(
	t *testing.T,
	creds *PoolCredentials,
	checker OpCertIntroductionChecker,
) *DefaultBlockBuilder {
	t.Helper()
	b := newPQTestBuilder(t, creds, testutil.PQEpochNonce)
	b.opCertChain = checker
	return b
}

func loadReuseCredentials(
	t *testing.T,
) (*pqcrypto.Config, pqKeyPaths, *PoolCredentials) {
	t.Helper()
	cfg := testutil.NewPQKeys(t).ReuseConfig()
	paths := writePQKeyFiles(t, cfg, 0)
	return cfg, paths, loadValidatedPQCredentials(t, cfg, paths)
}

// forgedHeader decodes the forged block's header body, whose issuer and
// operational certificate are the fields under test.
func forgedHeader(
	t *testing.T,
	block ledger.Block,
) (issuer []byte, opCert []cbor.RawMessage, size int) {
	t.Helper()
	var header []cbor.RawMessage
	_, err := cbor.Decode(block.Header().Cbor(), &header)
	require.NoError(t, err)
	var body []cbor.RawMessage
	_, err = cbor.Decode(header[0], &body)
	require.NoError(t, err)
	_, err = cbor.Decode(body[3], &issuer)
	require.NoError(t, err)
	_, err = cbor.Decode(body[8], &opCert)
	require.NoError(t, err)
	return issuer, opCert, len(block.Header().Cbor())
}

func TestBuildBlockOpCertReuseOmitsAuthOnlyWhenTheChainHoldsTheCertificate(t *testing.T) {
	t.Parallel()
	cfg, paths, creds := loadReuseCredentials(t)
	pool := lcommon.Blake2b224Hash(paths.issuer)

	cases := map[string]struct {
		checker  func() OpCertIntroductionChecker
		wantAuth bool
	}{
		"no checker": {
			func() OpCertIntroductionChecker { return nil }, true,
		},
		"chain holds the certificate": {
			func() OpCertIntroductionChecker {
				return &fakeIntroductions{held: map[uint64]bool{0: true}}
			}, false,
		},
		"chain does not hold it": {
			func() OpCertIntroductionChecker {
				return &fakeIntroductions{held: map[uint64]bool{}}
			}, true,
		},
		"lookup fails": {
			func() OpCertIntroductionChecker {
				return &fakeIntroductions{
					held: map[uint64]bool{0: true},
					err:  errors.New("ancestry unavailable"),
				}
			}, true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			block, _, err := reuseBuilder(t, creds, tc.checker()).
				BuildBlock(context.Background(), 11, 0)
			require.NoError(t, err)

			issuerField, opCert, _ := forgedHeader(t, block)
			require.Equal(t, pool[:], issuerField, "issuer is the pool key hash")
			require.Len(t, opCert, 4)
			var auth []cbor.RawMessage
			_, err = cbor.Decode(opCert[3], &auth)
			require.NoError(t, err)
			require.Equal(t, tc.wantAuth, len(auth) == 1)

			verified := func(lookup func(
				lcommon.Blake2b224, []byte, uint64, uint64,
			) bool) error {
				_, _, _, _, err := ledger.VerifyBlock(
					block,
					hex.EncodeToString(testutil.PQEpochNonce),
					100,
					lcommon.VerifyConfig{
						MaxKesEvolutions:          62,
						SkipBodyHashValidation:    true,
						SkipTransactionValidation: true,
						SkipStakePoolValidation:   true,
						SkipBlockLimitsValidation: true,
						PQ:                        cfg,
						LookupIntroducedOpCert:    lookup,
					},
				)
				return err
			}
			holds := func(
				lcommon.Blake2b224, []byte, uint64, uint64,
			) bool {
				return true
			}
			if tc.wantAuth {
				require.NoError(t, verified(nil), "an introduction stands alone")
			} else {
				require.Error(t, verified(nil), "a reuse needs its ancestor")
				require.NoError(t, verified(holds))
			}
		})
	}
}

// The forger must ask about the certificate it signs with now: after a
// credential rotation the new certificate is not on the chain, so the first
// header carries auth, and the next one may omit it.
func TestBuildBlockOpCertReuseIncludesAuthAfterRotation(t *testing.T) {
	t.Parallel()
	cfg, paths, live := loadReuseCredentials(t)
	checker := &fakeIntroductions{held: map[uint64]bool{0: true}}

	authOf := func(t *testing.T) (bool, []byte) {
		block, _, err := reuseBuilder(t, live, checker).
			BuildBlock(context.Background(), 11, 0)
		require.NoError(t, err)
		_, opCert, _ := forgedHeader(t, block)
		var auth []cbor.RawMessage
		_, err = cbor.Decode(opCert[3], &auth)
		require.NoError(t, err)
		var hot []byte
		_, err = cbor.Decode(opCert[0], &hot)
		require.NoError(t, err)
		return len(auth) == 1, hot
	}

	has, oldHot := authOf(t)
	require.False(t, has, "the chain holds the first certificate")

	newVkey := rotatePQKESKey(t, paths, 0x55, 1, 0)
	require.NoError(t, live.ReplaceWith(loadValidatedPQCredentials(t, cfg, paths)))

	has, hot := authOf(t)
	require.True(t, has, "the rotated certificate is not on the chain yet")
	require.Equal(t, newVkey, hot)
	require.NotEqual(t, oldHot, hot)

	last := checker.queries[len(checker.queries)-1]
	require.Equal(t, uint64(1), last.seq)
	require.Equal(t, newVkey, last.hot)
	require.Equal(t, make([]byte, 32), last.parent)

	checker.mu.Lock()
	checker.held[1] = true
	checker.mu.Unlock()
	has, _ = authOf(t)
	require.False(t, has, "once introduced the certificate is reused")
}

// Without the genesis flag the issuer and certificate keep the classic
// encoding, whatever a checker would say.
func TestBuildBlockWithoutOpCertReuseKeepsTheClassicEncoding(t *testing.T) {
	t.Parallel()
	keys := testutil.NewPQKeys(t)
	paths := writePQKeyFiles(t, keys.Config, 0)
	creds := loadValidatedPQCredentials(t, keys.Config, paths)
	checker := &fakeIntroductions{held: map[uint64]bool{0: true}}
	block, _, err := reuseBuilder(t, creds, checker).
		BuildBlock(context.Background(), 11, 0)
	require.NoError(t, err)

	issuerField, opCert, _ := forgedHeader(t, block)
	require.Equal(t, keys.Issuer, issuerField)
	loaded := creds.GetOpCert()
	wantOpCert, err := cbor.Encode([]any{
		loaded.KESVKey, loaded.IssueNumber, loaded.KESPeriod,
		loaded.Signature,
	})
	require.NoError(t, err)
	gotOpCert, err := cbor.Encode(opCert)
	require.NoError(t, err)
	require.Equal(t, wantOpCert, gotOpCert)
	require.Empty(t, checker.queries, "the checker is not consulted")
}
