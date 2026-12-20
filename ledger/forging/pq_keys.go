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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/blinklabs-io/bursa"
	"github.com/blinklabs-io/dingo/keystore"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/kes"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
)

// pqOpCertFileType is the text envelope type of a post-quantum operational
// certificate. Its payload is [[hot vkey, counter, period, cold signature],
// cold vkey object], the layout of a cardano-cli certificate with
// post-quantum cold material.
const pqOpCertFileType = "NodeOperationalCertificatePQ_EXPERIMENTAL"

// pqKESStateSuffix names the copy of an evolved KES key that earlier builds
// kept beside the key file. It is still read, and removed once the key file
// itself holds a newer key.
const pqKESStateSuffix = ".evolved"

type pqOpCertPayload struct {
	cbor.StructAsArray
	Cert struct {
		cbor.StructAsArray
		KesVkey       []byte
		IssueNumber   uint64
		KesPeriod     uint64
		ColdSignature []byte
	}
	ColdVkey []byte
}

func readKeyEnvelope(path string, secret bool) (bursa.KeyFile, error) {
	var (
		data []byte
		err  error
	)
	if secret {
		data, err = keystore.ReadSecretKeyFile(path)
	} else {
		data, err = keystore.ReadRegularKeyFile(path)
	}
	if err != nil {
		return bursa.KeyFile{}, fmt.Errorf("failed to read key file %q: %w", path, err)
	}
	defer wipeCredentialBytes(data)
	var kf bursa.KeyFile
	if err := json.Unmarshal(data, &kf); err != nil {
		return bursa.KeyFile{}, fmt.Errorf("failed to parse key file %q: %w", path, err)
	}
	return kf, nil
}

// loadPQKESKey reads a KES key file of the network's scheme, or the evolved
// copy beside it when that is further along.
func loadPQKESKey(path string, scheme kes.SumScheme) (*kes.SumSecretKey, error) {
	load := func(p string) (*kes.SumSecretKey, error) {
		kf, err := readKeyEnvelope(p, true)
		if err != nil {
			return nil, err
		}
		period, data, err := bursa.ParsePQKESSigningKeyFile(kf)
		if err != nil {
			return nil, err
		}
		defer wipeCredentialBytes(data)
		return scheme.SecretKeyFromBytes(period, data)
	}
	sk, err := load(path)
	if err != nil {
		return nil, fmt.Errorf("failed to load KES signing key: %w", err)
	}
	evolved, evolvedErr := load(path + pqKESStateSuffix)
	if evolvedErr != nil {
		// A missing or unreadable copy only costs re-evolving the key.
		return sk, nil //nolint:nilerr // the original key file is still good
	}
	if evolved.Period > sk.Period && string(evolved.PublicKey()) == string(sk.PublicKey()) {
		sk.Zeroize()
		return evolved, nil
	}
	evolved.Zeroize()
	return sk, nil
}

// LoadPQFromFiles loads a pool's post-quantum credentials from Bursa-format
// key files: the LaV VRF seed, the KES key of the scheme cfg selects and the
// post-quantum operational certificate. The KES key signs through an
// in-process signer that evolves it ahead of need and writes each evolved key
// over kesSKeyPath before signing with it, so the key file must be writable
// and the earlier keys do not survive on disk; a KES agent is not used.
//
// cfg must be enabled. It is shared by reference and must not be copied.
func (pc *PoolCredentials) LoadPQFromFiles(
	cfg *pqcrypto.Config,
	vrfSKeyPath string,
	kesSKeyPath string,
	opCertPath string,
) error {
	loaded, signer, err := loadPQCredentialsFromFiles(
		cfg, vrfSKeyPath, kesSKeyPath, opCertPath,
	)
	pc.mu.Lock()
	defer pc.mu.Unlock()
	if err == nil {
		pc.pq = cfg
	}
	return pc.installLoadedUnsafe(loaded, err, signer)
}

func loadPQCredentialsFromFiles(
	cfg *pqcrypto.Config,
	vrfSKeyPath string,
	kesSKeyPath string,
	opCertPath string,
) (_ *loadedPoolCredentials, _ RemoteKESSigner, retErr error) {
	if !cfg.Active() {
		return nil, nil, errors.New("post-quantum cryptography is not enabled")
	}
	loaded := &loadedPoolCredentials{}
	var signer *pqKESSigner
	defer func() {
		if retErr != nil {
			loaded.zeroize()
			if signer != nil {
				_ = signer.Close()
			}
		}
	}()

	vrfFile, err := readKeyEnvelope(vrfSKeyPath, true)
	if err != nil {
		return nil, nil, err
	}
	seed, err := bursa.ParsePQVRFSigningKeyFile(vrfFile)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to load VRF signing key: %w", err)
	}
	loaded.vrfSKey = seed
	var seedArray [pqcrypto.VRFSeedSize]byte
	copy(seedArray[:], seed)
	loaded.vrfVKey, err = cfg.VRFParams().PublicKeyObject(seedArray)
	wipeCredentialBytes(seedArray[:])
	if err != nil {
		return nil, nil, fmt.Errorf("failed to derive VRF verification key: %w", err)
	}

	opCertFile, err := readKeyEnvelope(opCertPath, false)
	if err != nil {
		return nil, nil, err
	}
	if opCertFile.Type != pqOpCertFileType {
		return nil, nil, fmt.Errorf(
			"%q is not a post-quantum operational certificate", opCertFile.Type,
		)
	}
	raw, err := hex.DecodeString(opCertFile.CborHex)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to decode operational certificate: %w", err)
	}
	var payload pqOpCertPayload
	if _, err := cbor.Decode(raw, &payload); err != nil {
		return nil, nil, fmt.Errorf("failed to decode operational certificate: %w", err)
	}
	loaded.opCert = &OpCert{
		KESVKey:     payload.Cert.KesVkey,
		IssueNumber: payload.Cert.IssueNumber,
		KESPeriod:   payload.Cert.KesPeriod,
		Signature:   payload.Cert.ColdSignature,
		ColdVKey:    payload.ColdVkey,
	}
	loaded.poolID = lcommon.PoolId(lcommon.Blake2b224Hash(payload.ColdVkey))

	sk, err := loadPQKESKey(kesSKeyPath, cfg.KESScheme())
	if err != nil {
		return nil, nil, err
	}
	loaded.kesVKey = append([]byte(nil), sk.PublicKey()...)
	signer = newPQKESSigner(sk, loaded.opCert.KESPeriod, kesSKeyPath)
	if string(loaded.kesVKey) != string(loaded.opCert.KESVKey) {
		return nil, nil, errors.New(
			"KES verification key mismatch: loaded key does not match OpCert KES vkey",
		)
	}
	return loaded, signer, nil
}

// pqKESSigner is an in-process RemoteKESSigner for a post-quantum KES key of
// either scheme.
// Evolving the key costs up to a few hundred milliseconds, so it computes the
// next period's key in the background and swaps it in when the period turns.
// The per-slot KES update turns it through Evolve, so a pool that leads no
// slot still retires each period and a leader's Sign does no evolution. Each evolved key is made durable beside the key file
// before it signs, so a restart can never resume from an earlier period than
// one already signed.
type pqKESSigner struct {
	mu    sync.Mutex
	cond  *sync.Cond
	start uint64
	key   *kes.SumSecretKey
	// next is the key for key.Period+1, ready to swap in; computing is set
	// while a goroutine is deriving it.
	next      *kes.SumSecretKey
	computing bool
	statePath string
	// persisted is the relative period of the newest key known to be durable
	// on disk. The key never signs while key.Period is ahead of it.
	persisted uint64
	// fileDigest is the SHA-256 of the key file as this signer last read or
	// wrote it, so an unchanged file passes the ownership check without
	// decoding the whole key.
	fileDigest []byte
	closed     bool
	wg         sync.WaitGroup
}

func newPQKESSigner(
	key *kes.SumSecretKey,
	start uint64,
	keyPath string,
) *pqKESSigner {
	s := &pqKESSigner{
		start:     start,
		key:       key,
		persisted: key.Period,
		statePath: keyPath,
	}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// Sign signs message at the absolute KES period. The key never moves back, so
// a period the key has already evolved past cannot be signed.
func (s *pqKESSigner) Sign(period uint64, message []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.key == nil {
		return nil, errors.New("post-quantum KES key is closed")
	}
	if period < s.start {
		return nil, fmt.Errorf(
			"KES period %d is before the certificate start %d", period, s.start,
		)
	}
	relative := period - s.start
	if relative < s.key.Period {
		return nil, fmt.Errorf(
			"KES key already evolved to period %d, cannot sign period %d",
			s.key.Period+s.start, period,
		)
	}
	if err := s.evolveLocked(relative); err != nil {
		return nil, err
	}
	if err := s.persistLocked(); err != nil {
		return nil, err
	}
	sig, err := pqcrypto.KESSignObject(s.key, s.key.Period, message)
	if err != nil {
		return nil, err
	}
	s.precomputeLocked()
	return sig, nil
}

// Evolve moves the key forward to the absolute KES period and makes it
// durable, without signing. It is a no-op once the key is at that period.
func (s *pqKESSigner) Evolve(period uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.key == nil {
		return errors.New("post-quantum KES key is closed")
	}
	if period < s.start {
		return nil
	}
	if err := s.evolveLocked(period - s.start); err != nil {
		return err
	}
	if err := s.persistLocked(); err != nil {
		return err
	}
	s.precomputeLocked()
	return nil
}

func (s *pqKESSigner) evolveLocked(relative uint64) error {
	for s.key.Period < relative {
		for s.computing {
			s.cond.Wait()
		}
		if s.closed || s.key == nil {
			return errors.New("post-quantum KES key is closed")
		}
		if s.key.Period >= relative {
			return nil
		}
		if s.next != nil && s.next.Period == s.key.Period+1 {
			s.key.Zeroize()
			s.key, s.next = s.next, nil
		} else {
			// Update consumes the key it is given.
			s.next = nil
			evolved, err := s.key.Scheme().Update(s.key)
			if err != nil {
				return fmt.Errorf("failed to evolve KES key: %w", err)
			}
			s.key = evolved
		}
	}
	return nil
}

// precomputeLocked derives the next period's key from a copy of the current
// one, in the background. Callers hold s.mu.
func (s *pqKESSigner) precomputeLocked() {
	if s.closed || s.computing || s.next != nil ||
		s.key.Period+1 >= s.key.Scheme().MaxPeriod() {
		return
	}
	clone, scheme := s.key.Clone(), s.key.Scheme()
	s.computing = true
	s.wg.Go(func() {
		// Update consumes clone.
		evolved, err := scheme.Update(clone)
		s.mu.Lock()
		defer s.mu.Unlock()
		s.computing = false
		if err == nil && !s.closed && s.key != nil &&
			evolved.Period == s.key.Period+1 {
			s.next = evolved
		} else if evolved != nil {
			evolved.Zeroize()
		}
		s.cond.Broadcast()
	})
}

// persistLocked makes the current key durable beside the key file, unless it
// already is. A failure leaves persisted behind key.Period, so every later
// Sign retries before it signs. Callers hold s.mu.
func (s *pqKESSigner) persistLocked() error {
	if s.persisted >= s.key.Period {
		return nil
	}
	if err := s.checkKeyFileOwnedLocked(); err != nil {
		return err
	}
	kf, err := bursa.PQKESSigningKeyFile(s.key)
	if err != nil {
		return fmt.Errorf("failed to encode evolved KES key: %w", err)
	}
	data, err := json.Marshal(kf)
	if err != nil {
		return fmt.Errorf("failed to encode evolved KES key: %w", err)
	}
	defer wipeCredentialBytes(data)
	if err := writeFileDurable(s.statePath, data); err != nil {
		return fmt.Errorf(
			"refusing to sign: evolved KES key for period %d is not durable: %w",
			s.key.Period+s.start, err,
		)
	}
	digest := sha256.Sum256(data)
	s.fileDigest = digest[:]
	s.persisted = s.key.Period
	// A sidecar from an earlier build now holds an older key, which would let
	// its reader sign periods this key has left behind.
	if err := os.Remove(s.statePath + pqKESStateSuffix); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("failed to remove superseded KES key copy: %w", err)
	}
	return nil
}

// checkKeyFileOwnedLocked refuses a write when the key file no longer holds
// this signer's key. An operator rotation replaces that file with the new
// key, and a signer that outlives the rotation (an attempt that selected its
// credentials earlier) would otherwise write its evolved key over the new one,
// leaving a restart to resume the retired key. A file that cannot be read is
// refused too. Callers hold s.mu.
func (s *pqKESSigner) checkKeyFileOwnedLocked() error {
	raw, err := keystore.ReadSecretKeyFile(s.statePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("refusing to sign: cannot verify KES key file: %w", err)
	}
	defer wipeCredentialBytes(raw)
	digest := sha256.Sum256(raw)
	if s.fileDigest != nil && bytes.Equal(digest[:], s.fileDigest) {
		return nil
	}
	var kf bursa.KeyFile
	if err := json.Unmarshal(raw, &kf); err != nil {
		return fmt.Errorf("refusing to sign: cannot verify KES key file: %w", err)
	}
	period, data, err := bursa.ParsePQKESSigningKeyFile(kf)
	if err != nil {
		return fmt.Errorf("refusing to sign: cannot verify KES key file: %w", err)
	}
	defer wipeCredentialBytes(data)
	onDisk, err := s.key.Scheme().SecretKeyFromBytes(period, data)
	if err != nil {
		return fmt.Errorf("refusing to sign: cannot verify KES key file: %w", err)
	}
	defer onDisk.Zeroize()
	if !bytes.Equal(onDisk.PublicKey(), s.key.PublicKey()) {
		return errors.New(
			"refusing to sign: the KES key file holds a different key than the one in use; reload the credentials",
		)
	}
	s.fileDigest = digest[:]
	return nil
}

// writeFileDurable replaces path with data so that after a crash the file
// holds either the old or the new content, never a partial write.
func writeFileDurable(path string, data []byte) (retErr error) {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".kes-evolved-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer func() {
		if retErr != nil {
			_ = tmp.Close()
			_ = os.Remove(name)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// CheckReady reports whether the signer can sign. It holds its key in
// process, so it is ready until closed; the readiness probe calls it on
// every check, so it does no file I/O or key work.
func (s *pqKESSigner) CheckReady() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.key == nil {
		return errors.New("post-quantum KES signer is closed")
	}
	return nil
}

// Close erases the key. It waits for background work to finish.
func (s *pqKESSigner) Close() error {
	s.mu.Lock()
	if s.key == nil {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	for s.computing {
		s.cond.Wait()
	}
	s.mu.Unlock()
	s.wg.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.key.Zeroize()
	s.next.Zeroize()
	s.key, s.next = nil, nil
	return nil
}

// pqVRFProve proves alpha with the LaV VRF under cfg's public setup and
// returns the proof object and the 128-byte output.
func pqVRFProve(
	cfg *pqcrypto.Config,
	seed []byte,
	alpha []byte,
) (proof, output []byte, err error) {
	if len(seed) != pqcrypto.VRFSeedSize {
		return nil, nil, fmt.Errorf(
			"post-quantum VRF seed must be %d bytes, got %d",
			pqcrypto.VRFSeedSize,
			len(seed),
		)
	}
	var seedArray [pqcrypto.VRFSeedSize]byte
	copy(seedArray[:], seed)
	defer wipeCredentialBytes(seedArray[:])
	output, proof, err = cfg.VRFParams().Prove(seedArray, alpha)
	if err != nil {
		return nil, nil, fmt.Errorf("VRFProve: %w", err)
	}
	return proof, output, nil
}
