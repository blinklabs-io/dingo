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

// Package forging provides block production functionality for Cardano SPOs.
package forging

import (
	"bytes"
	"crypto/ed25519"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"

	"github.com/blinklabs-io/bursa"
	"github.com/blinklabs-io/dingo/keystore"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/kes"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/blinklabs-io/gouroboros/vrf"
)

var (
	ErrVRFKeyHashMismatch = errors.New("VRF key hash mismatch")
	errOpCertExpired      = errors.New(
		"operational certificate expired",
	)
	errCredentialGenerationChanged = errors.New(
		"credential generation changed during block production",
	)
)

// PoolCredentials holds the cryptographic keys required for block production.
// All keys are loaded using Bursa from standard cardano-cli format files.
// Fields are unexported to enforce thread-safe access via the mutex.
type PoolCredentials struct {
	// Pool identification
	poolID lcommon.PoolId // Blake2b-224 hash of cold verification key

	// VRF key pair for leader election
	vrfSKey []byte // 32-byte VRF secret key (seed)
	vrfVKey []byte // 32-byte VRF verification key

	// KES key pair for block signing
	kesSKey *kes.SecretKey // KES secret key (608 bytes for depth 6)
	kesVKey []byte         // 32-byte KES verification key

	// remoteSigner, when non-nil, sources every KES signing operation from
	// an external agent instead of kesSKey, which stays nil for as long as
	// remoteSigner is set. remoteKESPeriod plays kesSKey.Period's role -- the
	// relative period the credential is currently evolved to -- for the
	// monotonic-progression check in updateKESPeriodUnsafe, since there is no
	// local *kes.SecretKey to read that off of in this mode.
	remoteSigner    RemoteKESSigner
	remoteKESPeriod uint64

	// pq is the network's post-quantum setting once LoadPQFromFiles has run;
	// nil for classical credentials. VRF proofs, the operational certificate
	// check and the header encoding follow it.
	pq *pqcrypto.Config

	// vrfProofs, when set, serves post-quantum VRF proofs computed ahead of
	// their slot; see PrecomputedVRFSource.
	vrfProofs PrecomputedVRFSource

	// Operational certificate linking KES to pool cold key
	opCert *OpCert
	// Protocol lifetime loaded from the Shelley genesis that validated the
	// operational certificate. This is distinct from the KES key's 2^depth
	// cryptographic capacity.
	maxKESEvolutions uint64
	opCertStartKES   uint64
	opCertExpiryKES  uint64
	opCertValidated  bool
	generation       uint64
	materialRevision uint64
	identitySet      bool
	identityPoolID   lcommon.PoolId
	identityVRFVKey  []byte
	// closed is set by Close and never cleared: no load or replacement may
	// put key material back into credentials the owner has torn down.
	closed bool

	mu    sync.RWMutex
	kesMu sync.RWMutex
}

// credentialGeneration is an independently owned snapshot of one complete
// credential and protocol-policy generation. It never aliases mutable secret
// material in PoolCredentials, so callbacks may reload or revalidate the owner
// without blocking an in-flight attempt or mixing key generations.
type credentialGeneration struct {
	owner            *PoolCredentials
	id               uint64
	materialRevision uint64
	loaded           bool
	vrfSKey          []byte
	vrfVerification  []byte
	kesSKey          *kes.SecretKey
	kesVerification  []byte
	operationalCert  *OpCert
	maxKESEvolutions uint64
	opCertStartKES   uint64
	opCertExpiryKES  uint64
	opCertValidated  bool
	releaseOnce      sync.Once

	// remoteSigner and remoteKESPeriod mirror PoolCredentials' own fields of
	// the same name (see there for why); acquireCredentialGeneration snapshots
	// them alongside every other field.
	remoteSigner    RemoteKESSigner
	remoteKESPeriod uint64

	// pq mirrors PoolCredentials.pq.
	pq *pqcrypto.Config

	// vrfProofs mirrors PoolCredentials.vrfProofs.
	vrfProofs PrecomputedVRFSource
}

type loadedPoolCredentials struct {
	poolID  lcommon.PoolId
	vrfSKey []byte
	vrfVKey []byte
	kesSKey *kes.SecretKey
	kesVKey []byte
	opCert  *OpCert
}

// wipeCredentialBytes performs best-effort zeroization of independently owned
// secret credential bytes. runtime.KeepAlive prevents the compiler from
// proving the stores dead before the wipe completes.
//
//go:noinline
func wipeCredentialBytes(data []byte) {
	for i := range data {
		data[i] = 0
	}
	runtime.KeepAlive(data)
}

func cloneOpCert(opCert *OpCert) *OpCert {
	if opCert == nil {
		return nil
	}
	return &OpCert{
		KESVKey:     append([]byte(nil), opCert.KESVKey...),
		IssueNumber: opCert.IssueNumber,
		KESPeriod:   opCert.KESPeriod,
		Signature:   append([]byte(nil), opCert.Signature...),
		ColdVKey:    append([]byte(nil), opCert.ColdVKey...),
	}
}

func cloneKESSecretKey(key *kes.SecretKey) *kes.SecretKey {
	if key == nil {
		return nil
	}
	return &kes.SecretKey{
		Depth:  key.Depth,
		Period: key.Period,
		Data:   append([]byte(nil), key.Data...),
	}
}

func (loaded *loadedPoolCredentials) zeroize() {
	if loaded == nil {
		return
	}
	wipeCredentialBytes(loaded.vrfSKey)
	loaded.vrfSKey = nil
	if loaded.kesSKey != nil {
		loaded.kesSKey.Zeroize()
		loaded.kesSKey = nil
	}
	loaded.vrfVKey = nil
	loaded.kesVKey = nil
	loaded.opCert = nil
	loaded.poolID = lcommon.PoolId{}
}

// OpCert represents an operational certificate that binds a KES key to a pool.
type OpCert struct {
	KESVKey     []byte // KES verification key (32 bytes)
	IssueNumber uint64 // Certificate sequence number
	KESPeriod   uint64 // KES period when certificate was created
	Signature   []byte // Cold key signature (64 bytes)
	ColdVKey    []byte // Cold verification key (32 bytes)
}

// NewPoolCredentials creates an empty PoolCredentials instance.
func NewPoolCredentials() *PoolCredentials {
	return &PoolCredentials{}
}

// loadSecretKeyFromFile opens and checks a secret key before reading from the
// same handle, avoiding a TOCTOU race between the permission check and read.
func loadSecretKeyFromFile(path string) (*bursa.LoadedKey, error) {
	data, err := keystore.ReadSecretKeyFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read key file %q: %w", path, err)
	}
	return parseSecretKeyBytes(path, data)
}

func parseSecretKeyBytes(path string, data []byte) (*bursa.LoadedKey, error) {
	defer wipeCredentialBytes(data)
	key, err := bursa.LoadKeyFromBytes(data)
	if err != nil {
		return nil, fmt.Errorf("failed to parse key file %q: %w", path, err)
	}
	defer wipeCredentialBytes(key.RawCBOR)
	key.File = filepath.Base(path)
	return key, nil
}

// LoadOperationalCertificateFile loads a cardano-cli operational certificate
// from a regular file. Operational certificates contain public data, so their
// file permissions are not restricted.
func LoadOperationalCertificateFile(path string) (*bursa.LoadedKey, error) {
	data, err := keystore.ReadRegularKeyFile(path)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to read operational certificate %q: %w",
			path, err,
		)
	}
	key, err := bursa.LoadKeyFromBytes(data)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to parse operational certificate %q: %w",
			path, err,
		)
	}
	key.File = filepath.Base(path)
	return key, nil
}

// LoadVRFVerificationKeyFile loads a VRF signing key file the way a
// credential load does and returns only the verification key derived from
// its seed, which it wipes. A reload uses it to compare the file with the
// loaded identity before anything else is read.
func LoadVRFVerificationKeyFile(path string) ([]byte, error) {
	skey, vkey, err := loadVRFKeyFromFile(path)
	if err != nil {
		return nil, err
	}
	wipeCredentialBytes(skey)
	return vkey, nil
}

func loadPoolCredentialsFromFiles(
	vrfSKeyPath string,
	kesSKeyPath string,
	opCertPath string,
) (_ *loadedPoolCredentials, retErr error) {
	loaded := &loadedPoolCredentials{}
	defer func() {
		if retErr != nil {
			loaded.zeroize()
		}
	}()

	// Load VRF signing key
	vrfSKey, vrfVKey, err := loadVRFKeyFromFile(vrfSKeyPath)
	if err != nil {
		return nil, err
	}
	loaded.vrfSKey = vrfSKey
	loaded.vrfVKey = vrfVKey

	if err := loadKESCredentialsFromFiles(
		loaded,
		kesSKeyPath,
		opCertPath,
	); err != nil {
		return nil, err
	}
	return loaded, nil
}

// loadKESCredentialsFromFiles fills the KES key, operational certificate and
// pool ID of loaded from their files. The caller zeroizes loaded on error.
func loadKESCredentialsFromFiles(
	loaded *loadedPoolCredentials,
	kesSKeyPath string,
	opCertPath string,
) error {
	// Load KES signing key
	kesKey, err := loadSecretKeyFromFile(kesSKeyPath)
	if err != nil {
		return fmt.Errorf("failed to load KES signing key: %w", err)
	}
	loaded.kesSKey = &kes.SecretKey{
		Depth:  kes.CardanoKesDepth,
		Period: 0, // Will be updated during block production
		Data:   kesKey.SKey,
	}
	if len(kesKey.SKey) != kes.CardanoKesSecretKeySize {
		return fmt.Errorf(
			"invalid KES key size: expected %d, got %d",
			kes.CardanoKesSecretKeySize,
			len(kesKey.SKey),
		)
	}
	loaded.kesVKey = kesKey.VKey

	// Load operational certificate
	opCertKey, err := LoadOperationalCertificateFile(opCertPath)
	if err != nil {
		return fmt.Errorf(
			"failed to load operational certificate: %w",
			err,
		)
	}
	loaded.opCert = &OpCert{
		KESVKey:     opCertKey.VKey,
		IssueNumber: opCertKey.OpCertIssueNumber,
		KESPeriod:   opCertKey.OpCertKesPeriod,
		Signature:   opCertKey.OpCertSignature,
		ColdVKey:    opCertKey.OpCertColdVKey,
	}

	// Derive pool ID from cold verification key (Blake2b-224 hash)
	loaded.poolID = lcommon.PoolId(
		lcommon.Blake2b224Hash(loaded.opCert.ColdVKey),
	)

	// Validate that OpCert KES vkey matches the loaded KES key
	if !bytes.Equal(loaded.kesVKey, loaded.opCert.KESVKey) {
		return errors.New(
			"KES verification key mismatch: loaded key does not match OpCert KES vkey",
		)
	}
	return nil
}

func (pc *PoolCredentials) clearUnsafe() {
	wipeCredentialBytes(pc.vrfSKey)
	if pc.kesSKey != nil {
		pc.kesSKey.Zeroize()
	}
	pc.poolID = lcommon.PoolId{}
	pc.vrfSKey = nil
	pc.vrfVKey = nil
	pc.kesSKey = nil
	pc.kesVKey = nil
	pc.remoteSigner = nil
	pc.remoteKESPeriod = 0
	pc.opCert = nil
	pc.maxKESEvolutions = 0
	pc.opCertStartKES = 0
	pc.opCertExpiryKES = 0
	pc.opCertValidated = false
}

// PrecomputedVRFSource serves post-quantum VRF proofs computed ahead of their
// slot, such as the leader schedule's, so forging need not prove in-slot.
type PrecomputedVRFSource interface {
	// PrecomputedVRF returns the proof and output computed for exactly input
	// at slot, if any.
	PrecomputedVRF(slot uint64, input []byte) (proof, output []byte, ok bool)
}

// SetPrecomputedVRFSource installs the source of precomputed post-quantum VRF
// proofs. It has no effect on classical credentials.
func (pc *PoolCredentials) SetPrecomputedVRFSource(src PrecomputedVRFSource) {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	pc.vrfProofs = src
}

// Close zeroizes the VRF seed and the KES secret key and leaves the
// credentials permanently unloaded: every later load or replacement fails. It
// advances the generation, so an attempt that already selected a snapshot is
// abandoned, and it is safe to call more than once.
func (pc *PoolCredentials) Close() {
	pc.mu.Lock()
	signer, _ := pc.remoteSigner.(*pqKESSigner)
	pc.generation++
	pc.closed = true
	pc.clearUnsafe()
	pc.mu.Unlock()
	// The in-process post-quantum signer holds the evolving KES key; unlike an
	// agent client nothing else closes it. It waits for its background work,
	// so it runs without the credential lock.
	if signer != nil {
		_ = signer.Close()
	}
}

var errCredentialsClosed = errors.New("pool credentials are closed")

// credentialSwapMu serializes two-object moves so reciprocal replacements
// cannot each hold one credential lock while waiting for the other.
var credentialSwapMu sync.Mutex

// ReplaceWith moves next's validated material into pc in one critical
// section and leaves next empty. Nothing is changed unless next is complete,
// carries a validated KES lifetime, belongs to the same pool and VRF key, and
// has an opcert counter no lower than the one loaded.
//
// Unlike every other mutation this does not advance the generation. An
// attempt that already holds a snapshot owns a private copy of the outgoing
// material, which is still validly signed at the slot it was selected for, so
// abandoning it would forfeit a leader slot for no safety gain. An attempt
// begun after the swap acquires the new material.
func (pc *PoolCredentials) ReplaceWith(next *PoolCredentials) error {
	if next == nil || next == pc {
		return errors.New(
			"replacement credentials must be distinct and non-nil",
		)
	}
	credentialSwapMu.Lock()
	defer credentialSwapMu.Unlock()
	pc.mu.Lock()
	defer pc.mu.Unlock()
	next.mu.Lock()
	defer next.mu.Unlock()
	if pc.closed {
		return errCredentialsClosed
	}
	if !next.isLoadedUnsafe() ||
		!next.opCertValidated ||
		next.maxKESEvolutions == 0 ||
		next.opCertExpiryKES == 0 {
		return errors.New("replacement credentials are not validated")
	}
	if pc.identitySet &&
		(pc.identityPoolID != next.poolID ||
			!bytes.Equal(pc.identityVRFVKey, next.vrfVKey)) {
		return errors.New(
			"runtime credential reload cannot change pool or VRF identity",
		)
	}
	if pc.opCert != nil &&
		next.opCert.IssueNumber < pc.opCert.IssueNumber {
		return fmt.Errorf(
			"opcert counter %d is below the loaded counter %d",
			next.opCert.IssueNumber,
			pc.opCert.IssueNumber,
		)
	}
	pc.materialRevision++
	pc.clearUnsafe()
	pc.poolID = next.poolID
	pc.vrfSKey = next.vrfSKey
	pc.vrfVKey = next.vrfVKey
	pc.kesSKey = next.kesSKey
	pc.kesVKey = next.kesVKey
	pc.remoteSigner = next.remoteSigner
	pc.remoteKESPeriod = next.remoteKESPeriod
	pc.pq = next.pq
	pc.opCert = next.opCert
	pc.maxKESEvolutions = next.maxKESEvolutions
	pc.opCertStartKES = next.opCertStartKES
	pc.opCertExpiryKES = next.opCertExpiryKES
	pc.opCertValidated = true
	if !pc.identitySet {
		pc.identitySet = true
		pc.identityPoolID = next.poolID
		pc.identityVRFVKey = append([]byte(nil), next.vrfVKey...)
	}
	// Ownership moved: drop next's references without wiping them.
	next.vrfSKey = nil
	next.kesSKey = nil
	next.remoteSigner = nil
	next.opCert = nil
	next.opCertValidated = false
	return nil
}

// LoadFromFiles loads all pool credentials from the specified file paths.
// Uses Bursa to parse cardano-cli format key files. The full loaded material
// replaces the prior generation atomically. A failed reload invalidates the
// prior generation so an active forger cannot continue with stale policy.
func (pc *PoolCredentials) LoadFromFiles(
	vrfSKeyPath string,
	kesSKeyPath string,
	opCertPath string,
) error {
	loaded, err := loadPoolCredentialsFromFiles(
		vrfSKeyPath,
		kesSKeyPath,
		opCertPath,
	)
	return pc.installLoaded(loaded, err, nil)
}

// LoadKESFromFiles loads the KES signing key and operational certificate
// without a VRF key, for credentials that sign but never forge (the Mithril
// signer). It installs through the same generation path as LoadFromFiles, so
// ValidateKESPeriod, ValidateAgainstLedger and KESSign apply unchanged; the
// VRF accessors report no key.
func (pc *PoolCredentials) LoadKESFromFiles(
	kesSKeyPath string,
	opCertPath string,
) (retErr error) {
	loaded := &loadedPoolCredentials{}
	defer func() {
		if retErr != nil {
			loaded.zeroize()
		}
	}()
	err := loadKESCredentialsFromFiles(loaded, kesSKeyPath, opCertPath)
	return pc.installLoaded(loaded, err, nil)
}

// LoadFromAgentServeKey installs KES signing material (secret key,
// verification key, and operational certificate) delivered by a KES agent
// operating in serve-key mode, alongside a locally loaded VRF key. It installs
// through the same identity/generation path as LoadFromFiles, so
// ValidateOpCert, ValidateKESPeriod, and every credentialGeneration-gated
// signing path apply unchanged: once installed, agent-served material is
// indistinguishable from a local key file to the rest of this package.
func (pc *PoolCredentials) LoadFromAgentServeKey(
	vrfSKeyPath string,
	material AgentKESMaterial,
) error {
	loaded, err := loadPoolCredentialsFromAgent(vrfSKeyPath, material)
	return pc.installLoaded(loaded, err, nil)
}

// LoadFromAgentServeKeyValidated installs an agent key push and re-establishes
// the operational certificate's validated KES lifetime in one critical
// section.
//
// Installing clears that lifetime -- LoadFromAgentServeKey has to, so no
// credential inherits a policy never checked against the material now
// installed -- and validating restores it. Done as two locked calls, the gap
// between them is a window in which the credentials are published but not
// validated, and a leader slot landing there is refused with "operational
// certificate is not validated" and the block is lost. Every KES evolution and
// opcert rotation crosses that window, on a node whose whole purpose is to
// forge.
//
// A failed validation leaves the credentials cleared of their lifetime, the
// same fail-closed state ValidateKESPeriod leaves behind on its own.
func (pc *PoolCredentials) LoadFromAgentServeKeyValidated(
	vrfSKeyPath string,
	material AgentKESMaterial,
	genesis *shelley.ShelleyGenesis,
	currentSlot uint64,
) error {
	// Loaded outside the lock: reading and deriving key material from disk
	// has nothing to do with the published credentials, and holding the
	// write lock across it would block every forge attempt for the duration.
	loaded, loadErr := loadPoolCredentialsFromAgent(vrfSKeyPath, material)
	pc.mu.Lock()
	defer pc.mu.Unlock()
	if err := pc.installLoadedUnsafe(loaded, loadErr, nil); err != nil {
		return err
	}
	return pc.validateKESPeriodUnsafe(genesis, currentSlot)
}

// LoadFromAgentSign installs VRF and operational certificate material from
// local files, as LoadFromFiles does, but delegates every KES signing
// operation to signer instead of loading a local KES secret key. signer is
// carried into every credentialGeneration this PoolCredentials acquires
// afterward; see credentialGeneration.kesSign and updateKESPeriod for how the
// same gate that applies to a local key -- the opcert-lifetime check before
// every sign, and monotonic period progression -- applies to it identically.
func (pc *PoolCredentials) LoadFromAgentSign(
	vrfSKeyPath string,
	opCertPath string,
	signer RemoteKESSigner,
) error {
	if signer == nil {
		return pc.installLoaded(
			nil,
			errors.New("kes agent sign mode requires a non-nil signer"),
			nil,
		)
	}
	loaded, err := loadPoolCredentialsFromAgentSign(vrfSKeyPath, opCertPath)
	return pc.installLoaded(loaded, err, signer)
}

// installLoaded replaces the prior credential generation atomically with
// loaded (the identity/generation-bump contract LoadFromFiles has always
// had), or invalidates the prior generation if err is non-nil. remoteSigner
// is installed alongside it -- nil selects the local-kesSKey signing path,
// non-nil selects the agent-backed one -- and cleared by clearUnsafe like
// every other credential field.
func (pc *PoolCredentials) installLoaded(
	loaded *loadedPoolCredentials,
	err error,
	remoteSigner RemoteKESSigner,
) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	return pc.installLoadedUnsafe(loaded, err, remoteSigner)
}

// installLoadedUnsafe is installLoaded with pc.mu already held, so an install
// and the validation that re-establishes the opcert lifetime can be one
// critical section. Callers hold pc.mu.
func (pc *PoolCredentials) installLoadedUnsafe(
	loaded *loadedPoolCredentials,
	err error,
	remoteSigner RemoteKESSigner,
) error {
	pc.generation++
	if pc.closed {
		loaded.zeroize()
		return errCredentialsClosed
	}
	if err != nil {
		pc.clearUnsafe()
		return err
	}
	if loaded == nil {
		// Every loader returns a non-nil *loadedPoolCredentials whenever it
		// returns a nil error; this only guards a future loader breaking
		// that contract rather than a case reachable today.
		pc.clearUnsafe()
		return errors.New(
			"installLoaded: nil credentials with no error",
		)
	}
	if pc.identitySet &&
		(pc.identityPoolID != loaded.poolID ||
			!bytes.Equal(pc.identityVRFVKey, loaded.vrfVKey)) {
		pc.clearUnsafe()
		loaded.zeroize()
		return errors.New(
			"runtime credential reload cannot change pool or VRF identity",
		)
	}
	if !pc.identitySet {
		pc.identitySet = true
		pc.identityPoolID = loaded.poolID
		pc.identityVRFVKey = append([]byte(nil), loaded.vrfVKey...)
	}
	pc.clearUnsafe()
	pc.poolID = loaded.poolID
	pc.vrfSKey = loaded.vrfSKey
	pc.vrfVKey = loaded.vrfVKey
	pc.kesSKey = loaded.kesSKey
	pc.kesVKey = loaded.kesVKey
	pc.remoteSigner = remoteSigner
	pc.opCert = loaded.opCert
	pc.maxKESEvolutions = 0
	pc.opCertStartKES = loaded.opCert.KESPeriod
	pc.opCertExpiryKES = 0
	pc.opCertValidated = false
	return nil
}

// loadVRFKeyFromFile loads and derives the VRF key pair shared by every
// PoolCredentials source (local files, agent serve-key, and agent sign
// mode): the KES agent protocol never carries a VRF key.
func loadVRFKeyFromFile(
	vrfSKeyPath string,
) (skey, vkey []byte, retErr error) {
	vrfKey, err := loadSecretKeyFromFile(vrfSKeyPath)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to load VRF signing key: %w", err)
	}
	if len(vrfKey.SKey) != vrf.SeedSize {
		return nil, nil, fmt.Errorf(
			"invalid VRF key size: expected %d, got %d",
			vrf.SeedSize,
			len(vrfKey.SKey),
		)
	}
	derivedVRFVKey, derivedSeed, err := vrf.KeyGen(vrfKey.SKey)
	if len(derivedSeed) > 0 {
		wipeCredentialBytes(derivedSeed)
	}
	if err != nil {
		return nil, nil, fmt.Errorf(
			"failed to derive VRF verification key: %w",
			err,
		)
	}
	if len(vrfKey.VKey) > 0 &&
		(len(vrfKey.VKey) != vrf.PublicKeySize ||
			!bytes.Equal(vrfKey.VKey, derivedVRFVKey)) {
		return nil, nil, errors.New(
			"VRF verification key mismatch: supplied key does not match signing seed",
		)
	}
	// Use only the identity derived from the signing seed. Bursa's parsed
	// verification key is an untrusted suffix in 64-byte cardano-cli files.
	return vrfKey.SKey, derivedVRFVKey, nil
}

// loadPoolCredentialsFromAgent builds loadedPoolCredentials from a locally
// loaded VRF key plus KES agent serve-key material. It mirrors
// loadPoolCredentialsFromFiles's validation of the KES material (size checks,
// KES-vkey-matches-opcert), substituting the agent's reported values for what
// a local kes.skey/opcert file would otherwise supply.
func loadPoolCredentialsFromAgent(
	vrfSKeyPath string,
	material AgentKESMaterial,
) (_ *loadedPoolCredentials, retErr error) {
	loaded := &loadedPoolCredentials{}
	defer func() {
		if retErr != nil {
			loaded.zeroize()
		}
	}()

	vrfSKey, vrfVKey, err := loadVRFKeyFromFile(vrfSKeyPath)
	if err != nil {
		return nil, err
	}
	loaded.vrfSKey = vrfSKey
	loaded.vrfVKey = vrfVKey

	if len(material.KESSKeyData) != kes.CardanoKesSecretKeySize {
		return nil, fmt.Errorf(
			"invalid agent KES key size: expected %d, got %d",
			kes.CardanoKesSecretKeySize,
			len(material.KESSKeyData),
		)
	}
	if len(material.KESVKey) != ed25519.PublicKeySize {
		return nil, fmt.Errorf(
			"invalid agent KES verification key size: expected %d, got %d",
			ed25519.PublicKeySize,
			len(material.KESVKey),
		)
	}
	if material.AbsolutePeriod < material.OpCert.KESPeriod {
		return nil, fmt.Errorf(
			"agent KES key period %d precedes opcert start period %d",
			material.AbsolutePeriod,
			material.OpCert.KESPeriod,
		)
	}
	loaded.kesSKey = &kes.SecretKey{
		Depth:  kes.CardanoKesDepth,
		Period: material.AbsolutePeriod - material.OpCert.KESPeriod,
		Data:   append([]byte(nil), material.KESSKeyData...),
	}
	loaded.kesVKey = append([]byte(nil), material.KESVKey...)

	opCert := cloneOpCert(&material.OpCert)
	loaded.opCert = opCert
	loaded.poolID = lcommon.PoolId(
		lcommon.Blake2b224Hash(loaded.opCert.ColdVKey),
	)

	if !bytes.Equal(loaded.kesVKey, loaded.opCert.KESVKey) {
		return nil, errors.New(
			"KES verification key mismatch: agent key does not match OpCert KES vkey",
		)
	}

	return loaded, nil
}

// loadPoolCredentialsFromAgentSign builds loadedPoolCredentials for sign
// mode: a local VRF key and operational certificate, no local KES secret key
// (kesSKey stays nil; PoolCredentials.remoteSigner carries signing instead).
// The KES verification key comes from the opcert itself -- it is exactly the
// value the opcert commits to and cardano-cli's own opcert file format
// carries no other copy of it.
func loadPoolCredentialsFromAgentSign(
	vrfSKeyPath string,
	opCertPath string,
) (_ *loadedPoolCredentials, retErr error) {
	loaded := &loadedPoolCredentials{}
	defer func() {
		if retErr != nil {
			loaded.zeroize()
		}
	}()

	vrfSKey, vrfVKey, err := loadVRFKeyFromFile(vrfSKeyPath)
	if err != nil {
		return nil, err
	}
	loaded.vrfSKey = vrfSKey
	loaded.vrfVKey = vrfVKey

	opCertKey, err := LoadOperationalCertificateFile(opCertPath)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to load operational certificate: %w",
			err,
		)
	}
	loaded.setAgentSignOpCert(&OpCert{
		KESVKey:     opCertKey.VKey,
		IssueNumber: opCertKey.OpCertIssueNumber,
		KESPeriod:   opCertKey.OpCertKesPeriod,
		Signature:   opCertKey.OpCertSignature,
		ColdVKey:    opCertKey.OpCertColdVKey,
	})

	return loaded, nil
}

// setAgentSignOpCert installs a sign-mode operational certificate: the KES
// verification key and the pool ID both derive from it.
func (loaded *loadedPoolCredentials) setAgentSignOpCert(opCert *OpCert) {
	loaded.opCert = opCert
	loaded.kesVKey = append([]byte(nil), opCert.KESVKey...)
	loaded.poolID = lcommon.PoolId(
		lcommon.Blake2b224Hash(opCert.ColdVKey),
	)
}

// LoadFromAgentSignOpCert is LoadFromAgentSign with the operational
// certificate supplied rather than read from a file: the one a KES agent
// presented for its active key, after an opcert rotation the local file has
// not caught up with. The certificate goes through the same validation as a
// file-loaded one; this only changes where it comes from.
func (pc *PoolCredentials) LoadFromAgentSignOpCert(
	vrfSKeyPath string,
	opCert *OpCert,
	signer RemoteKESSigner,
) error {
	if signer == nil || opCert == nil {
		return pc.installLoaded(
			nil,
			errors.New(
				"kes agent sign mode requires a signer and an operational certificate",
			),
			nil,
		)
	}
	vrfSKey, vrfVKey, err := loadVRFKeyFromFile(vrfSKeyPath)
	if err != nil {
		return pc.installLoaded(nil, err, nil)
	}
	loaded := &loadedPoolCredentials{vrfSKey: vrfSKey, vrfVKey: vrfVKey}
	loaded.setAgentSignOpCert(cloneOpCert(opCert))
	return pc.installLoaded(loaded, nil, signer)
}

func (pc *PoolCredentials) relativeKESPeriodUnsafe(
	absolutePeriod uint64,
) (uint64, error) {
	if pc.opCert == nil {
		return absolutePeriod, nil
	}
	if absolutePeriod < pc.opCert.KESPeriod {
		return 0, fmt.Errorf(
			"current KES period %d is before opcert start period %d",
			absolutePeriod,
			pc.opCert.KESPeriod,
		)
	}
	return absolutePeriod - pc.opCert.KESPeriod, nil
}

// UpdateKESPeriod evolves the KES key to the specified ABSOLUTE period.
// The secret key itself tracks the relative period within the opcert window,
// so we translate chain KES periods by subtracting the opcert start period
// when an opcert is loaded.
func (pc *PoolCredentials) UpdateKESPeriod(period uint64) error {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	return pc.updateKESPeriodUnsafe(period)
}

func (pc *PoolCredentials) updateKESPeriodUnsafe(period uint64) error {
	pc.kesMu.Lock()
	defer pc.kesMu.Unlock()

	targetPeriod, err := pc.relativeKESPeriodUnsafe(period)
	if err != nil {
		return fmt.Errorf(
			"failed to compute target KES period for absolute period %d: %w",
			period,
			err,
		)
	}

	if pc.remoteSigner != nil {
		// No local secret key to evolve: the agent evolves its own copy when
		// asked to sign at a given period. Still enforce the same
		// never-backward invariant the local path enforces, so a caller
		// cannot walk this credential's notion of "current period" backward
		// regardless of which path is active.
		if targetPeriod < pc.remoteKESPeriod {
			return fmt.Errorf(
				"cannot evolve KES period backward: current period %d, requested %d (absolute %d)",
				pc.remoteKESPeriod,
				targetPeriod,
				period,
			)
		}
		pc.remoteKESPeriod = targetPeriod
		if evolver, ok := pc.remoteSigner.(RemoteKESEvolver); ok {
			return evolver.Evolve(period)
		}
		return nil
	}

	if pc.kesSKey == nil {
		return errors.New("KES key not loaded")
	}

	if targetPeriod < pc.kesSKey.Period {
		return fmt.Errorf(
			"cannot evolve KES key backward: current period %d, requested %d (absolute %d)",
			pc.kesSKey.Period,
			targetPeriod,
			period,
		)
	}

	// kes.Update consumes its input key on success. Install each successor
	// before the next update so a later failure cannot leave pc.kesSKey
	// pointing at an erased predecessor.
	for pc.kesSKey.Period < targetPeriod {
		newKey, err := kes.Update(pc.kesSKey)
		if err != nil {
			return fmt.Errorf(
				"failed to update KES key to period %d (absolute %d): %w",
				targetPeriod,
				period,
				err,
			)
		}
		pc.kesSKey = newKey
	}

	return nil
}

// updateKESForSlot applies the forward-secure KES state transition for a
// wall-clock slot. It advances valid key material and permanently removes the
// active signing handle at the operational certificate's exclusive expiry.
func (pc *PoolCredentials) updateKESForSlot(
	period uint64,
) (start, maxEvolutions, expiry uint64, retErr error) {
	// Dropping the handle is not enough for a transport that keeps a live
	// connection: close it so the expired certificate's remote signer cannot
	// be reached through a copy another credential generation still holds. The
	// close runs after pc.mu is released because it can wait on an in-flight
	// signing request. A signer that holds nothing open need not implement
	// io.Closer.
	var expiredSigner RemoteKESSigner
	defer func() {
		if closer, ok := expiredSigner.(io.Closer); ok {
			_ = closer.Close()
		}
	}()
	pc.mu.Lock()
	defer pc.mu.Unlock()

	start = pc.opCertStartKES
	maxEvolutions = pc.maxKESEvolutions
	expiry = pc.opCertExpiryKES
	if !pc.opCertValidated {
		return start, maxEvolutions, expiry, errors.New(
			"operational certificate is not validated",
		)
	}
	if maxEvolutions == 0 || expiry == 0 {
		return start, maxEvolutions, expiry, errors.New(
			"KES protocol lifetime is not validated",
		)
	}
	if period < start {
		return start, maxEvolutions, expiry, fmt.Errorf(
			"operational certificate is not valid before KES period %d (current %d)",
			start,
			period,
		)
	}
	if period >= expiry {
		pc.kesMu.Lock()
		expiredSigner = pc.remoteSigner
		hadSigningKey := pc.kesSKey != nil || pc.remoteSigner != nil
		if pc.kesSKey != nil {
			pc.kesSKey.Zeroize()
			pc.kesSKey = nil
		}
		pc.remoteSigner = nil
		pc.remoteKESPeriod = 0
		if hadSigningKey {
			pc.materialRevision++
			pc.generation++
		}
		pc.kesMu.Unlock()
		return start, maxEvolutions, expiry, fmt.Errorf(
			"%w at KES period %d (current %d, max evolutions %d)",
			errOpCertExpired,
			expiry,
			period,
			maxEvolutions,
		)
	}
	if !pc.isLoadedUnsafe() {
		return start, maxEvolutions, expiry, errors.New(
			"credentials not loaded",
		)
	}
	if err := pc.updateKESPeriodUnsafe(period); err != nil {
		return start, maxEvolutions, expiry, err
	}
	return start, maxEvolutions, expiry, nil
}

// VRFProve generates a VRF proof for leader election.
// alpha should be MkInputVrf(slot, epochNonce).
func (pc *PoolCredentials) VRFProve(alpha []byte) ([]byte, []byte, error) {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	return pc.vrfProveUnsafe(alpha)
}

func (pc *PoolCredentials) vrfProveUnsafe(
	alpha []byte,
) ([]byte, []byte, error) {
	if pc.vrfSKey == nil {
		return nil, nil, errors.New("VRF key not loaded")
	}

	if pc.pq.Active() {
		return pqVRFProve(pc.pq, pc.vrfSKey, alpha)
	}
	proof, output, err := vrf.Prove(pc.vrfSKey, alpha)
	if err != nil {
		return nil, nil, fmt.Errorf("VRFProve: %w", err)
	}
	return proof, output, nil
}

// KESSign signs a message with the KES key at the specified ABSOLUTE period.
//
// IMPORTANT: Callers must ensure UpdateKESPeriod(period) was called before KESSign
// to evolve the key to the correct period. The kes.Sign function expects the key
// to already be at the relative period within the opcert window when an opcert
// is loaded.
func (pc *PoolCredentials) KESSign(
	period uint64,
	message []byte,
) ([]byte, error) {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	return pc.kesSignUnsafe(period, message)
}

func (pc *PoolCredentials) kesSignUnsafe(
	period uint64,
	message []byte,
) ([]byte, error) {
	pc.kesMu.RLock()
	defer pc.kesMu.RUnlock()

	if pc.kesSKey == nil {
		return nil, errors.New("KES key not loaded")
	}

	relativePeriod, err := pc.relativeKESPeriodUnsafe(period)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to compute signing KES period for absolute period %d: %w",
			period,
			err,
		)
	}

	sig, err := kes.Sign(pc.kesSKey, relativePeriod, message)
	if err != nil {
		return nil, fmt.Errorf(
			"KESSign relative period %d (absolute %d): %w",
			relativePeriod,
			period,
			err,
		)
	}
	return sig, nil
}

// GetVRFSKey returns a copy of the VRF secret key (seed).
func (pc *PoolCredentials) GetVRFSKey() []byte {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	if pc.vrfSKey == nil {
		return nil
	}
	return append([]byte(nil), pc.vrfSKey...)
}

// GetVRFVKey returns a copy of the VRF verification key.
func (pc *PoolCredentials) GetVRFVKey() []byte {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	if pc.vrfVKey == nil {
		return nil
	}
	return append([]byte(nil), pc.vrfVKey...)
}

// GetKESVKey returns a copy of the KES verification key.
func (pc *PoolCredentials) GetKESVKey() []byte {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	if pc.kesVKey == nil {
		return nil
	}
	return append([]byte(nil), pc.kesVKey...)
}

// GetPoolID returns the pool ID (Blake2b-224 of cold vkey).
func (pc *PoolCredentials) GetPoolID() lcommon.PoolId {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	return pc.poolID
}

// GetOpCert returns a copy of the operational certificate.
// Returns nil if no certificate is loaded.
func (pc *PoolCredentials) GetOpCert() *OpCert {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	return pc.getOpCertUnsafe()
}

func (pc *PoolCredentials) getOpCertUnsafe() *OpCert {
	if pc.opCert == nil {
		return nil
	}

	// Return a defensive copy to prevent modification of internal state
	return &OpCert{
		KESVKey:     append([]byte(nil), pc.opCert.KESVKey...),
		IssueNumber: pc.opCert.IssueNumber,
		KESPeriod:   pc.opCert.KESPeriod,
		Signature:   append([]byte(nil), pc.opCert.Signature...),
		ColdVKey:    append([]byte(nil), pc.opCert.ColdVKey...),
	}
}

// GetKESPeriod returns the current KES period of the loaded key.
// Returns 0 if the KES key is not loaded.
func (pc *PoolCredentials) GetKESPeriod() uint64 {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	pc.kesMu.RLock()
	defer pc.kesMu.RUnlock()
	if pc.kesSKey == nil {
		return 0
	}
	return pc.kesSKey.Period
}

// IsLoaded returns true if all credentials have been loaded.
func (pc *PoolCredentials) IsLoaded() bool {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	pc.kesMu.RLock()
	defer pc.kesMu.RUnlock()
	return pc.isLoadedUnsafe()
}

func (pc *PoolCredentials) isLoadedUnsafe() bool {
	return pc.vrfSKey != nil &&
		(pc.kesSKey != nil || pc.remoteSigner != nil) &&
		pc.opCert != nil
}

func (pc *PoolCredentials) acquireCredentialGeneration() *credentialGeneration {
	pc.mu.RLock()
	pc.kesMu.RLock()
	generation := &credentialGeneration{
		owner:            pc,
		id:               pc.generation,
		materialRevision: pc.materialRevision,
		loaded:           pc.isLoadedUnsafe(),
		vrfSKey:          append([]byte(nil), pc.vrfSKey...),
		vrfVerification:  append([]byte(nil), pc.vrfVKey...),
		kesSKey:          cloneKESSecretKey(pc.kesSKey),
		kesVerification:  append([]byte(nil), pc.kesVKey...),
		operationalCert:  cloneOpCert(pc.opCert),
		maxKESEvolutions: pc.maxKESEvolutions,
		opCertStartKES:   pc.opCertStartKES,
		opCertExpiryKES:  pc.opCertExpiryKES,
		opCertValidated:  pc.opCertValidated,
		remoteSigner:     pc.remoteSigner,
		remoteKESPeriod:  pc.remoteKESPeriod,
		pq:               pc.pq,
		vrfProofs:        pc.vrfProofs,
	}
	pc.kesMu.RUnlock()
	pc.mu.RUnlock()
	return generation
}

func (g *credentialGeneration) release() {
	if g == nil {
		return
	}
	g.releaseOnce.Do(func() {
		wipeCredentialBytes(g.vrfSKey)
		g.vrfSKey = nil
		if g.kesSKey != nil {
			g.kesSKey.Zeroize()
			g.kesSKey = nil
		}
	})
}

func (g *credentialGeneration) ensureCurrent() error {
	g.owner.mu.RLock()
	defer g.owner.mu.RUnlock()
	if g.owner.generation != g.id {
		return fmt.Errorf(
			"%w: selected %d, current %d",
			errCredentialGenerationChanged,
			g.id,
			g.owner.generation,
		)
	}
	return nil
}

func (g *credentialGeneration) validatedKESProtocolLifetime() (
	uint64,
	uint64,
	uint64,
	error,
) {
	if !g.loaded {
		return 0, 0, 0, errors.New("credentials not loaded")
	}
	if !g.opCertValidated {
		return 0, 0, 0, errors.New(
			"operational certificate is not validated",
		)
	}
	if g.maxKESEvolutions == 0 || g.opCertExpiryKES == 0 {
		return 0, 0, 0, errors.New("KES protocol lifetime is not validated")
	}
	return g.opCertStartKES,
		g.maxKESEvolutions,
		g.opCertExpiryKES,
		nil
}

// PrepareRemoteSigner asks a remote KES signer that implements
// RemoteKESPreparer to open its session ahead of a leader slot. It reports
// false when there is nothing to prepare: local KES keys, or a signer that
// connects per request.
func (pc *PoolCredentials) PrepareRemoteSigner() (bool, error) {
	pc.mu.RLock()
	pc.kesMu.RLock()
	signer := pc.remoteSigner
	pc.kesMu.RUnlock()
	pc.mu.RUnlock()
	preparer, ok := signer.(RemoteKESPreparer)
	if !ok {
		return false, nil
	}
	// Called without locks: the dial and handshake must not hold locks
	// needed to sign or evolve keys.
	return true, preparer.Prepare()
}

// usableAtKESPeriod reports why the credentials could not sign at period, from
// the validated lifetime alone. Unlike a snapshot it copies no key material,
// which matters for a check that runs on every probe and scrape.
func (pc *PoolCredentials) usableAtKESPeriod(period uint64) error {
	pc.mu.RLock()
	pc.kesMu.RLock()
	view := credentialGeneration{
		loaded:           pc.isLoadedUnsafe(),
		maxKESEvolutions: pc.maxKESEvolutions,
		opCertStartKES:   pc.opCertStartKES,
		opCertExpiryKES:  pc.opCertExpiryKES,
		opCertValidated:  pc.opCertValidated,
	}
	signer := pc.remoteSigner
	pc.kesMu.RUnlock()
	pc.mu.RUnlock()
	// The agent handshake must not hold locks needed to evolve signing keys.
	if err := view.validateKESPeriod(period); err != nil {
		return err
	}
	if signer != nil {
		checker, ok := signer.(interface{ CheckReady() error })
		if !ok {
			return errors.New("remote KES signer readiness is unavailable")
		}
		return checker.CheckReady()
	}
	return nil
}

func (g *credentialGeneration) validateKESPeriod(period uint64) error {
	start, maxEvolutions, expiry, err := g.validatedKESProtocolLifetime()
	if err != nil {
		return err
	}
	if period < start {
		return fmt.Errorf(
			"operational certificate is not valid before KES period %d (current %d)",
			start,
			period,
		)
	}
	if period >= expiry {
		return fmt.Errorf(
			"%w: operational certificate expired at KES period %d (current %d, max evolutions %d)",
			errOpCertExpired,
			expiry,
			period,
			maxEvolutions,
		)
	}
	return nil
}

func (g *credentialGeneration) periodsRemaining(currentPeriod uint64) uint64 {
	if currentPeriod < g.opCertStartKES ||
		currentPeriod >= g.opCertExpiryKES ||
		g.maxKESEvolutions == 0 {
		return 0
	}
	return g.opCertExpiryKES - currentPeriod
}

func (g *credentialGeneration) updateKESPeriod(period uint64) error {
	if err := g.owner.updateKESPeriodForGeneration(g.id, g.materialRevision, period); err != nil {
		return err
	}
	if period < g.opCertStartKES {
		return fmt.Errorf(
			"current KES period %d is before opcert start period %d",
			period,
			g.opCertStartKES,
		)
	}
	targetPeriod := period - g.opCertStartKES

	if g.remoteSigner != nil {
		// See PoolCredentials.updateKESPeriodUnsafe's remote branch: there is
		// no local snapshot key to evolve, only the same never-backward
		// invariant to enforce on this generation's own view of progress.
		if targetPeriod < g.remoteKESPeriod {
			return fmt.Errorf(
				"cannot evolve KES period backward: current period %d, requested %d (absolute %d)",
				g.remoteKESPeriod,
				targetPeriod,
				period,
			)
		}
		g.remoteKESPeriod = targetPeriod
		return nil
	}

	if g.kesSKey == nil {
		return errors.New("KES key not loaded")
	}
	if targetPeriod < g.kesSKey.Period {
		return fmt.Errorf(
			"cannot evolve KES snapshot backward: current period %d, requested %d (absolute %d)",
			g.kesSKey.Period,
			targetPeriod,
			period,
		)
	}
	for g.kesSKey.Period < targetPeriod {
		newKey, err := kes.Update(g.kesSKey)
		if err != nil {
			return fmt.Errorf(
				"failed to update KES snapshot to period %d (absolute %d): %w",
				targetPeriod,
				period,
				err,
			)
		}
		g.kesSKey = newKey
	}
	return nil
}

func (pc *PoolCredentials) updateKESPeriodForGeneration(
	generation uint64,
	materialRevision uint64,
	period uint64,
) error {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	if pc.generation != generation {
		return fmt.Errorf(
			"%w: selected %d, current %d",
			errCredentialGenerationChanged,
			generation,
			pc.generation,
		)
	}
	// A replacement preserves the validity of outgoing snapshots, but they
	// must never evolve the newly installed key using the outgoing lifetime.
	if pc.materialRevision != materialRevision {
		return nil
	}
	return pc.updateKESPeriodUnsafe(period)
}

func (g *credentialGeneration) vrfVKey() []byte {
	if g.vrfVerification == nil {
		return nil
	}
	return append([]byte(nil), g.vrfVerification...)
}

func (g *credentialGeneration) vrfProve(
	alpha []byte,
) ([]byte, []byte, error) {
	if g.vrfSKey == nil {
		return nil, nil, errors.New("VRF key not loaded")
	}
	if g.pq.Active() {
		return pqVRFProve(g.pq, g.vrfSKey, alpha)
	}
	proof, output, err := vrf.Prove(g.vrfSKey, alpha)
	if err != nil {
		return nil, nil, fmt.Errorf("VRFProve: %w", err)
	}
	return proof, output, nil
}

// vrfProveForSlot returns the VRF proof and output for alpha at slot. A
// post-quantum proof is slow enough to outlast the slot, so one precomputed
// for exactly this input is used when it verifies under the loaded key; a
// missing or invalid one is proved in-slot instead, which is logged.
func (g *credentialGeneration) vrfProveForSlot(
	slot uint64,
	alpha []byte,
	logger *slog.Logger,
) ([]byte, []byte, error) {
	if g.pq.Active() && g.vrfProofs != nil {
		if proof, output, ok := g.vrfProofs.PrecomputedVRF(slot, alpha); ok {
			valid, err := g.pq.VRFParams().Verify(
				g.vrfVerification, alpha, output, proof,
			)
			if err == nil && valid {
				return proof, output, nil
			}
			if logger != nil {
				logger.Warn(
					"precomputed post-quantum VRF proof rejected; proving in-slot",
					"component", "forging",
					"slot", slot,
					"error", err,
				)
			}
		} else if logger != nil {
			logger.Warn(
				"no precomputed post-quantum VRF proof; proving in-slot",
				"component", "forging",
				"slot", slot,
			)
		}
	}
	return g.vrfProve(alpha)
}

func (g *credentialGeneration) opCert() *OpCert {
	return cloneOpCert(g.operationalCert)
}

func (g *credentialGeneration) kesSign(
	period uint64,
	message []byte,
) ([]byte, error) {
	// Non-negotiable: every KES signing path -- local key or agent-backed --
	// must reject a period outside the operational certificate's validated
	// lifetime, regardless of what a caller already checked. This is the
	// gate the agent client once skipped: it signed through a direct call to
	// the agent instead of through this method, bypassing the opcert-lifetime
	// check on both the agent and local paths. Checking it again here, rather
	// than trusting SignBlockHeader/buildBlock's own call to validateKESPeriod,
	// means no future call site can reintroduce that bypass by forgetting it.
	if err := g.validateKESPeriod(period); err != nil {
		return nil, fmt.Errorf("kesSign: %w", err)
	}

	if period < g.opCertStartKES {
		return nil, fmt.Errorf(
			"failed to compute signing KES period for absolute period %d: current KES period %d is before opcert start period %d",
			period,
			period,
			g.opCertStartKES,
		)
	}

	if g.remoteSigner != nil {
		sig, err := g.remoteSigner.Sign(period, message)
		if err != nil {
			return nil, fmt.Errorf(
				"agent KESSign absolute period %d: %w",
				period,
				err,
			)
		}
		return sig, nil
	}

	if g.kesSKey == nil {
		return nil, errors.New("KES key not loaded")
	}
	relativePeriod := period - g.opCertStartKES
	sig, err := kes.Sign(g.kesSKey, relativePeriod, message)
	if err != nil {
		return nil, fmt.Errorf(
			"KESSign relative period %d (absolute %d): %w",
			relativePeriod,
			period,
			err,
		)
	}
	return sig, nil
}

// ValidateOpCert validates that the operational certificate matches the KES key
// and that the cold key signature over the certificate body is valid.
func (pc *PoolCredentials) ValidateOpCert() error {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	pc.generation++
	previousStart := pc.opCertStartKES
	previousMaxEvolutions := pc.maxKESEvolutions
	previousExpiry := pc.opCertExpiryKES
	hadValidatedLifetime := pc.opCertValidated &&
		previousMaxEvolutions > 0 && previousExpiry > previousStart
	pc.opCertValidated = false
	pc.maxKESEvolutions = 0
	pc.opCertExpiryKES = 0

	if err := pc.validateOpCertUnsafe(); err != nil {
		return err
	}
	pc.opCertValidated = true
	if hadValidatedLifetime && pc.opCert.KESPeriod == previousStart {
		pc.maxKESEvolutions = previousMaxEvolutions
		pc.opCertExpiryKES = previousExpiry
	}
	return nil
}

func (pc *PoolCredentials) validateOpCertUnsafe() error {
	if pc.opCert == nil {
		return errors.New("operational certificate not loaded")
	}
	if pc.kesVKey == nil {
		return errors.New("KES verification key not loaded")
	}

	// Verify KES public key matches OpCert's KES vkey
	if !bytes.Equal(pc.kesVKey, pc.opCert.KESVKey) {
		return errors.New(
			"KES verification key mismatch: loaded key does not match OpCert.KESVKey",
		)
	}

	// Verify the cold key signature over the raw cardano-ledger OCertSignable
	// representation (KES vkey || issue number BE64 || KES period BE64).
	// Delegated to gouroboros rather than re-derived here: that is the same
	// function the inbound block-header path uses, and it verifies through the
	// strict Ed25519 criteria of cardano-node's Ed25519DSIGN. crypto/ed25519
	// applies no small-order check and accepts the edwards25519 identity
	// public key with an all-zero S for any message, so verifying with it
	// would let this node forge under a certificate every peer rejects.
	// Field sizes are checked by VerifyOpCertSignature.
	if err := ledger.VerifyOpCertSignatureWithConfig(&ledger.OpCert{
		KesVkey:       pc.opCert.KESVKey,
		IssueNumber:   pc.opCert.IssueNumber,
		KesPeriod:     pc.opCert.KESPeriod,
		ColdSignature: pc.opCert.Signature,
	}, pc.opCert.ColdVKey, pc.pq); err != nil {
		return fmt.Errorf("OpCert signature verification failed: %w", err)
	}

	return nil
}

func validateMaxKESEvolutions(maxEvolutions uint64) error {
	if maxEvolutions == 0 {
		return errors.New("max KES evolutions must be positive")
	}
	capacity := kes.MaxPeriod(kes.CardanoKesDepth)
	if maxEvolutions > capacity {
		return fmt.Errorf(
			"max KES evolutions %d exceeds KES key capacity %d",
			maxEvolutions,
			capacity,
		)
	}
	return nil
}

func opCertExpiryPeriod(
	startPeriod uint64,
	maxEvolutions uint64,
) (uint64, error) {
	if err := validateMaxKESEvolutions(maxEvolutions); err != nil {
		return 0, err
	}
	if startPeriod > math.MaxUint64-maxEvolutions {
		return 0, fmt.Errorf(
			"opcert expiry overflows uint64: start period %d, max evolutions %d",
			startPeriod,
			maxEvolutions,
		)
	}
	return startPeriod + maxEvolutions, nil
}

func (pc *PoolCredentials) opCertExpiryPeriodUnsafe() (uint64, error) {
	if pc.opCert == nil {
		return 0, errors.New("operational certificate not loaded")
	}
	if !pc.opCertValidated ||
		pc.maxKESEvolutions == 0 ||
		pc.opCertExpiryKES == 0 {
		return 0, errors.New("KES protocol lifetime is not validated")
	}
	return pc.opCertExpiryKES, nil
}

// OpCertExpiryPeriod returns the protocol KES period at which the OpCert
// expires. ValidateKESPeriod must first load MaxKESEvolutions from Shelley
// genesis. It returns zero when no validated protocol lifetime is available.
func (pc *PoolCredentials) OpCertExpiryPeriod() uint64 {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	expiryPeriod, err := pc.opCertExpiryPeriodUnsafe()
	if err != nil {
		return 0
	}
	return expiryPeriod
}

// PeriodsRemaining returns how many protocol KES periods remain before
// expiry. It returns zero before the OpCert start, at or after expiry, or when
// no validated protocol lifetime is available.
func (pc *PoolCredentials) PeriodsRemaining(currentPeriod uint64) uint64 {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	expiryPeriod, err := pc.opCertExpiryPeriodUnsafe()
	if err != nil || currentPeriod < pc.opCertStartKES {
		return 0
	}
	if currentPeriod >= expiryPeriod {
		return 0
	}
	return expiryPeriod - currentPeriod
}

// ValidateKESPeriod checks that the loaded operational certificate's KES
// period is plausible at currentSlot, given the chain's Shelley genesis. A
// non-nil result means the node should refuse to start: either the opcert
// claims a period that hasn't started yet (rotated key staged too early, or
// wrong network) or the opcert has expired and needs to be rotated.
//
// The protocol-level expiry uses MaxKESEvolutions from genesis rather
// than the raw 2^depth ceiling, so this matches the chain's view of when
// an opcert stops being valid. A successful result retains that protocol
// lifetime for runtime forging checks and operational metrics.
func (pc *PoolCredentials) ValidateKESPeriod(
	genesis *shelley.ShelleyGenesis,
	currentSlot uint64,
) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	return pc.validateKESPeriodUnsafe(genesis, currentSlot)
}

// validateKESPeriodUnsafe is ValidateKESPeriod with pc.mu already held.
// Callers hold pc.mu.
func (pc *PoolCredentials) validateKESPeriodUnsafe(
	genesis *shelley.ShelleyGenesis,
	currentSlot uint64,
) error {
	pc.generation++
	previousOpCertValidation := pc.opCertValidated
	// Any failed validation leaves the credentials unusable for production
	// forging rather than retaining a policy from an earlier genesis.
	pc.maxKESEvolutions = 0
	pc.opCertExpiryKES = 0
	pc.opCertValidated = false

	if pc.opCert == nil {
		pc.opCertStartKES = 0
		return errors.New("operational certificate not loaded")
	}
	pc.opCertStartKES = pc.opCert.KESPeriod
	if pc.isLoadedUnsafe() {
		if err := pc.validateOpCertUnsafe(); err != nil {
			return fmt.Errorf("validate operational certificate: %w", err)
		}
		pc.opCertValidated = true
	} else {
		// Preserve an explicit ValidateOpCert result for focused callers that
		// validate certificate metadata without loading signing material.
		pc.opCertValidated = previousOpCertValidation
	}
	if genesis == nil {
		return errors.New("shelley genesis is required")
	}
	current, err := CurrentKESPeriodFromGenesis(genesis, currentSlot)
	if err != nil {
		return err
	}
	if genesis.MaxKESEvolutions <= 0 {
		return fmt.Errorf(
			"genesis maxKESEvolutions must be positive, got %d",
			genesis.MaxKESEvolutions,
		)
	}
	// #nosec G115 -- guarded positive above; int fits within uint64.
	maxEvolutions := uint64(genesis.MaxKESEvolutions)
	expiryPeriod, err := opCertExpiryPeriod(
		pc.opCert.KESPeriod,
		maxEvolutions,
	)
	if err != nil {
		return err
	}
	if pc.opCert.KESPeriod > current {
		return fmt.Errorf(
			"opcert KES period %d is in the future (current %d)",
			pc.opCert.KESPeriod, current,
		)
	}
	if current >= expiryPeriod {
		return fmt.Errorf(
			"%w: opcert KES period %d expired at period %d (current %d, max evolutions %d); rotate the operational certificate",
			errOpCertExpired,
			pc.opCert.KESPeriod,
			expiryPeriod,
			current,
			maxEvolutions,
		)
	}
	pc.maxKESEvolutions = maxEvolutions
	pc.opCertExpiryKES = expiryPeriod
	return nil
}

// ArmKesProtocolLifetime seeds the protocol-level KES lifetime from the
// Shelley genesis without judging the operational certificate against the
// current wall-clock slot. It exists for block producer startup when the
// ledger's confirmed era history does not yet span the wall clock (genesis
// re-import, long downtime): in that state the extrapolated current slot uses
// the newest known era's slot length and cannot reliably place an opcert in
// time (a fresh mainnet ledger extrapolates Byron's 20s slots over the whole
// chain, so the current KES period reads far below the real one). The per-slot
// forge gate still enforces the armed window against the reliable slot, so no
// block leaves the node outside the operational certificate's lifetime.
func (pc *PoolCredentials) ArmKesProtocolLifetime(
	genesis *shelley.ShelleyGenesis,
) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	pc.generation++
	// Any failed arming leaves the credentials unusable for production
	// forging rather than retaining stale policy data.
	pc.maxKESEvolutions = 0
	pc.opCertExpiryKES = 0
	pc.opCertValidated = false

	if pc.opCert == nil {
		pc.opCertStartKES = 0
		return errors.New("operational certificate not loaded")
	}
	pc.opCertStartKES = pc.opCert.KESPeriod
	// Without signing material the certificate cannot be validated, so
	// opCertValidated would stay false and OpCertExpiryPeriod would report 0
	// however far the rest of this function got. Fail rather than return
	// nil: a method named Arm that reports success and arms nothing leaves
	// the caller believing the per-slot forge gate has data to enforce when
	// it does not. Unreachable from the block producer startup path, where
	// LoadFromFiles precedes this, but this is exported API on an exported
	// type.
	if !pc.isLoadedUnsafe() {
		return errors.New("signing material not loaded")
	}
	if err := pc.validateOpCertUnsafe(); err != nil {
		return fmt.Errorf("validate operational certificate: %w", err)
	}
	pc.opCertValidated = true
	if genesis == nil {
		return errors.New("shelley genesis is required")
	}
	if genesis.MaxKESEvolutions <= 0 {
		return fmt.Errorf(
			"genesis maxKESEvolutions must be positive, got %d",
			genesis.MaxKESEvolutions,
		)
	}
	// #nosec G115 -- guarded positive above; int fits within uint64.
	maxEvolutions := uint64(genesis.MaxKESEvolutions)
	expiryPeriod, err := opCertExpiryPeriod(
		pc.opCert.KESPeriod,
		maxEvolutions,
	)
	if err != nil {
		return err
	}
	pc.maxKESEvolutions = maxEvolutions
	pc.opCertExpiryKES = expiryPeriod
	return nil
}

// LedgerView is the subset of ledger state the post-startup credential
// cross-check needs. The forging package depends on it as a small
// interface so the package itself stays free of a ledger dependency, and
// tests can drive the logic with a fake.
type LedgerView interface {
	// PoolRegistrationVRFKeyHash returns the elected VRF key hash for
	// poolID at the applied ledger tip, or the epoch-effective key when
	// no electing snapshot exists.
	// found is false when the pool has no on-chain registration yet.
	PoolRegistrationVRFKeyHash(
		poolID [28]byte,
	) (vrfKeyHash [32]byte, found bool, err error)
	// LatestOpCertSequence returns the highest opcert IssueNumber
	// observed on chain for poolID. found is false when on-chain
	// counter tracking is not implemented or this pool has never
	// minted a block; the counter rule then uses a baseline of zero.
	LatestOpCertSequence(
		poolID [28]byte,
	) (sequence uint64, found bool, err error)
}

// ValidateAgainstLedger cross-checks the loaded credentials against
// ledger state once it is available. It is best-effort: a missing pool
// registration is not fatal because operators commonly stage their keys
// before submitting the registration certificate.
//
// ValidateAgainstLedger applies the staleness-only rule for callers that do
// not have protocol parameters. Node startup uses ValidateAgainstLedgerAtSlot
// so it can apply the era-specific rule before enabling production.
//
// Three return values describe the outcome:
//   - registered: true if the pool registration was found on chain.
//   - vrfMatched: true if registered AND the on-chain VRF key hash
//     matched our loaded VRF verification key. False otherwise (also
//     false when registered is false or the VRF verification key is
//     unavailable, e.g. for a seed-only VRF skey).
//   - err: a non-nil error means the ledger view disagrees with the
//     loaded credentials. Normal networks refuse startup for these;
//     devnet callers may choose to warn on ErrVRFKeyHashMismatch.
func (pc *PoolCredentials) ValidateAgainstLedger(
	view LedgerView,
) (registered, vrfMatched bool, err error) {
	return pc.validateAgainstLedger(view, false)
}

// ErrOpCertEraUnevaluable reports that the era in effect at a startup slot
// could not be resolved, so the era-scoped no-gap operational-certificate
// counter rule was not evaluable there.
//
// It is never returned as the error result of ValidateAgainstLedgerAtSlot. An
// unresolved era means the rule was not evaluated, not that it was violated,
// and refusing startup on it strands a producer that is merely behind: the
// node cannot then sync to the state that would resolve the era. The forge
// loop re-applies the full rule for every won leader slot
// (BlockForger.checkOpCertSequence) with both operands read from near-tip
// state and fails closed per slot, so a gapped counter still cannot produce a
// block.
var ErrOpCertEraUnevaluable = errors.New(
	"operational certificate era rule not evaluable",
)

// LedgerValidationResult describes the outcome of a startup ledger
// cross-check.
type LedgerValidationResult struct {
	// Registered is true if the pool registration was found on chain.
	Registered bool
	// VRFMatched is true if Registered and the on-chain VRF key hash matched
	// the loaded VRF verification key. False otherwise, including when the VRF
	// verification key is unavailable (a seed-only VRF skey).
	VRFMatched bool
	// EraUnevaluable is non-nil when the era in effect at the requested slot
	// could not be resolved, so the era-scoped no-gap counter rule was left
	// unenforced and only the staleness rule was applied. It wraps
	// ErrOpCertEraUnevaluable. The cross-check still succeeds; callers should
	// log it where an operator will see it.
	EraUnevaluable error
}

// ValidateAgainstLedgerAtSlot applies the era-specific operational-certificate
// counter rule for slot, on top of the cross-checks ValidateAgainstLedger
// performs.
//
// slot must come from the same pipeline stage as the counter baseline the
// rule is judged against: LedgerView.LatestOpCertSequence reflects only the
// applied chain, so slot must be an applied-chain slot and not a wall-clock
// one.
//
// A non-nil error means the ledger view disagrees with the loaded credentials.
// An era that cannot be resolved is reported in
// LedgerValidationResult.EraUnevaluable instead, and leaves the staleness rule
// (candidate below the last observed counter) in force.
func (pc *PoolCredentials) ValidateAgainstLedgerAtSlot(
	view LedgerView,
	params ProtocolParamsProvider,
	slot uint64,
) (LedgerValidationResult, error) {
	enforceNoGap, unevaluable := opCertNoGapRuleForSlot(params, slot)
	registered, vrfMatched, err := pc.validateAgainstLedger(view, enforceNoGap)
	return LedgerValidationResult{
		Registered:     registered,
		VRFMatched:     vrfMatched,
		EraUnevaluable: unevaluable,
	}, err
}

// opCertNoGapRuleForSlot reports whether the era in effect at slot enforces
// the no-gap opcert counter rule. When the era cannot be resolved it returns
// false with a non-nil reason wrapping ErrOpCertEraUnevaluable rather than an
// error: the rule is left unenforced for this check, not treated as violated.
func opCertNoGapRuleForSlot(
	params ProtocolParamsProvider,
	slot uint64,
) (enforceNoGap bool, unevaluable error) {
	if params == nil || isNilProtocolParamsProvider(params) {
		return false, fmt.Errorf(
			"%w: no protocol parameters provider",
			ErrOpCertEraUnevaluable,
		)
	}
	pparams := params.ProtocolParamsForSlot(slot)
	if pparams == nil {
		return false, fmt.Errorf(
			"%w: protocol parameters unavailable for slot %d",
			ErrOpCertEraUnevaluable,
			slot,
		)
	}
	limits, err := extractPParamsLimits(pparams)
	if err != nil {
		return false, fmt.Errorf(
			"%w: resolve era for slot %d: %w",
			ErrOpCertEraUnevaluable,
			slot,
			err,
		)
	}
	return !limits.era.isTPraos(), nil
}

// isNilProtocolParamsProvider reports whether provider wraps a typed nil.
// An interface holding a nil-able typed value is not equal to nil, so a
// caller passing a nil *LedgerState would otherwise reach
// ProtocolParamsForSlot on a nil receiver. Mirrors plugin.isNilInstance.
func isNilProtocolParamsProvider(provider ProtocolParamsProvider) bool {
	value := reflect.ValueOf(provider)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map,
		reflect.Pointer, reflect.Slice, reflect.UnsafePointer:
		return value.IsNil()
	case reflect.Invalid, reflect.Bool, reflect.Int, reflect.Int8,
		reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint,
		reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Uintptr, reflect.Float32, reflect.Float64, reflect.Complex64,
		reflect.Complex128, reflect.Array, reflect.String, reflect.Struct:
		return false
	}
	return false
}

func (pc *PoolCredentials) validateAgainstLedger(
	view LedgerView,
	enforceNoGap bool,
) (registered, vrfMatched bool, err error) {
	pc.mu.RLock()
	defer pc.mu.RUnlock()

	if view == nil {
		return false, false, errors.New("ledger view is nil")
	}
	if pc.opCert == nil {
		return false, false, errors.New("operational certificate not loaded")
	}
	var poolID [28]byte
	copy(poolID[:], pc.poolID[:])

	regVRF, found, err := view.PoolRegistrationVRFKeyHash(poolID)
	if err != nil {
		return false, false, fmt.Errorf("pool registration lookup: %w", err)
	}
	if !found {
		return false, false, nil
	}
	if regVRF == ([32]byte{}) {
		// Fresh devnets and partially bootstrapped ledgers can expose a
		// placeholder pool row before a trustworthy VRF hash is available.
		// Treat that like "not registered yet" so startup can continue.
		return false, false, nil
	}
	if pc.vrfVKey != nil {
		ourVRF := lcommon.Blake2b256Hash(pc.vrfVKey)
		if ourVRF != regVRF {
			return true, false, fmt.Errorf(
				"%w: pool registration has %x but loaded VRF key hashes to %x",
				ErrVRFKeyHashMismatch,
				regVRF, ourVRF.Bytes(),
			)
		}
		vrfMatched = true
	}
	latestSeq, seqFound, err := view.LatestOpCertSequence(poolID)
	if err != nil {
		return true, vrfMatched, fmt.Errorf("opcert sequence lookup: %w", err)
	}
	if seqErr := validateOpCertSequence(
		latestSeq,
		seqFound,
		pc.opCert.IssueNumber,
		enforceNoGap,
	); seqErr != nil {
		return true, vrfMatched, fmt.Errorf(
			"opcert sequence %d invalid: %w",
			pc.opCert.IssueNumber,
			seqErr,
		)
	}
	return true, vrfMatched, nil
}

// validateOpCertSequence enforces the same operational-certificate counter
// rule block application applies (ledger/verify_opcert.go
// validateOpCertCounter), so the forge loop can decline a leader slot for a
// key state ledgerProcessBlock would reject. It runs right after leader
// selection (a Praos leader-VRF check that, together with the KES-lifetime
// gate, already precedes it), but still before Leios work and the
// forge-slot fence. The two must stay in agreement: a candidate this
// accepts and block application rejects wastes a leader slot; the reverse
// blocks a slot the chain would have adopted. The rule itself lives in
// ledger/eras.ValidateOpCertCounter, the single source both call sites
// share, so it cannot drift between them.
func validateOpCertSequence(
	stored uint64,
	found bool,
	candidate uint64,
	enforceNoGap bool,
) error {
	return eras.ValidateOpCertCounter(stored, found, candidate, enforceNoGap)
}
