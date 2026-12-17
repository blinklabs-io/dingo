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
	"bytes"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/stretchr/testify/require"
)

func TestHashedCompactPQKESSignerEvolvesAndPersists(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewHashedCompactPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	sk, err := loadPQKESKey(paths.kes, cfg.KESScheme())
	require.NoError(t, err)
	vkey := sk.PublicKey()
	signer := newPQKESSigner(sk, 0, paths.kes)
	t.Cleanup(func() { _ = signer.Close() })

	msg := []byte("header body")
	sig, err := signer.Sign(3, msg)
	require.NoError(t, err)
	obj, err := pqcrypto.DecodeAs(sig, pqcrypto.KindSignature)
	require.NoError(t, err)
	require.Equal(t, pqcrypto.AlgHashedCompactSum6KESFNDSA512, obj.Alg)
	require.Len(t, sig, pqcrypto.HeaderSize+1755)
	ok, err := pqcrypto.KESVerifyObject(vkey, 3, msg, sig)
	require.NoError(t, err)
	require.True(t, ok, "signature verifies at the evolved period")

	testutil.WaitForCondition(t, func() bool {
		resumed, err := loadPQKESKey(paths.kes, cfg.KESScheme())
		return err == nil && resumed.Period == 3
	}, 30*time.Second, "evolved KES key is persisted at period 3")

	_, err = signer.Sign(2, msg)
	require.Error(t, err, "a spent period cannot be signed again")
}

func TestPQKESKeyFileMustMatchTheNetworkScheme(t *testing.T) {
	t.Parallel()
	hashed := testutil.NewHashedCompactPQKeys(t).Config
	plain := testutil.NewPQKeys(t).Config

	hashedPaths := writePQKeyFiles(t, hashed, 0)
	_, err := loadPQKESKey(hashedPaths.kes, plain.KESScheme())
	require.Error(t, err, "a hashed compact key file under the plain scheme")
	creds := NewPoolCredentials()
	t.Cleanup(creds.Close)
	require.Error(t, creds.LoadPQFromFiles(
		plain, hashedPaths.vrf, hashedPaths.kes, hashedPaths.opCert,
	))

	plainPaths := writePQKeyFiles(t, plain, 0)
	_, err = loadPQKESKey(plainPaths.kes, hashed.KESScheme())
	require.Error(t, err, "a plain key file under the hashed compact scheme")
	require.Error(t, creds.LoadPQFromFiles(
		hashed, plainPaths.vrf, plainPaths.kes, plainPaths.opCert,
	))
}

func TestHashedCompactReplaceWithRotatesPQKESKey(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewHashedCompactPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	live := loadValidatedPQCredentials(t, cfg, paths)
	oldVkey := live.GetKESVKey()

	newVkey := rotatePQKESKey(t, paths, 0x55, 1, 0)
	next := loadValidatedPQCredentials(t, cfg, paths)
	require.NoError(t, live.ReplaceWith(next))
	require.Equal(t, newVkey, live.GetKESVKey())
	require.NotEqual(t, oldVkey, live.GetKESVKey())

	generation := live.acquireCredentialGeneration()
	defer generation.release()
	msg := []byte("header body")
	sig, err := generation.kesSign(3, msg)
	require.NoError(t, err)
	ok, err := pqcrypto.KESVerifyObject(newVkey, 3, msg, sig)
	require.NoError(t, err)
	require.True(t, ok, "signs with the rotated key evolved to the period")
	ok, err = pqcrypto.KESVerifyObject(oldVkey, 3, msg, sig)
	require.NoError(t, err)
	require.False(t, ok, "does not sign with the retired key")
}

func TestHashedCompactPQKESSignerRefusesToPersistOverAReplacedKeyFile(t *testing.T) {
	t.Parallel()
	cfg := testutil.NewHashedCompactPQKeys(t).Config
	paths := writePQKeyFiles(t, cfg, 0)
	sk, err := loadPQKESKey(paths.kes, cfg.KESScheme())
	require.NoError(t, err)
	signer := newPQKESSigner(sk, 0, paths.kes)
	t.Cleanup(func() { _ = signer.Close() })

	newVkey := rotatePQKESKey(t, paths, 0x55, 1, 0)

	_, err = signer.Sign(2, []byte("header body"))
	require.Error(t, err, "a key whose file was replaced must not persist")
	period, vkey := readPQKESKeyFile(t, paths.scheme, paths.kes)
	require.True(t, bytes.Equal(newVkey, vkey), "the replacement key file is untouched")
	require.Zero(t, period)
}
