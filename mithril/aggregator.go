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

package mithril

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"
)

// maxAggregatorStateBytes bounds the persisted aggregator state, on both the
// write that seals a signer set and the read that restores it. A persisted
// signer is about 600 bytes (a party id of up to 64 characters, a 192-hex
// verification key, a 192-hex proof of possession and the stake), so 16 MiB
// holds roughly 28,000 signers, several times a mainnet roster. Writing and
// reading must share one bound: a state sealed past it could not be decoded on
// the next start. A variable so tests can lower it.
var maxAggregatorStateBytes int64 = 16 << 20

// maxSealedSigners bounds the signers a close may seal. Clients reject
// certificate metadata listing more than stmMaxSigners signers, so a larger
// set would seal and then yield only certificates no client can decode. A
// variable so tests can lower it.
var maxSealedSigners = stmMaxSigners

const (
	aggregatorStateKey      = "aggregator.json"
	certificateVersion      = "0.1.0"
	stmVerificationKeyBytes = 96

	// stmSingleSignatureFixedBytes is the part of an encoded single signature
	// that does not grow with its lottery indices: the index count, the
	// 48-byte BLS signature and the signer index.
	stmSingleSignatureFixedBytes = 8 + 48 + 8

	// jsonFramingBytes bounds a request body's JSON framing around its hex
	// fields: the remaining fields, which are themselves bounded, plus
	// generous room for whitespace.
	jsonFramingBytes = 64 << 10

	// registerSignerBodyLimit is the largest body a protocol-valid signer
	// registration can need. A body beyond it cannot hold a valid key, so it
	// is refused before it is buffered. Signature registration has the
	// equivalent bound in Aggregator.signatureBodyLimit.
	registerSignerBodyLimit = 2*2*stmVerificationKeyBytes + jsonFramingBytes
)

var (
	partyIDPattern     = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
	networkNamePattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
)

// AggregatorConfig configures an Aggregator.
type AggregatorConfig struct {
	// Network is the Cardano network name written into certificates; only
	// snapshots of this network are certified.
	Network string
	// Epoch is the epoch signers register for. The genesis certificate is
	// issued at Epoch-1, so Epoch must be at least 1.
	Epoch uint64
	// Parameters are the STM protocol parameters for the signer set.
	Parameters ProtocolParameters
	// GenesisSigningKey signs the genesis certificate that roots the chain.
	GenesisSigningKey ed25519.PrivateKey
	// Store holds the snapshots to certify and receives the certificates.
	Store ArtifactStore
	// SignerOf returns a party's entry in the epoch's trusted stake
	// distribution, and false for a party outside it. A signer's stake comes
	// from here, never from its registration request, so a caller cannot
	// choose the stake that certificates are checked against; and a party
	// can register only the verification key its entry pins.
	SignerOf func(partyID string) (TrustedSigner, bool)
	// TotalStake is the sum of every stake in the trusted distribution, in
	// lovelace. It must be positive; closing the signer set requires the
	// registered stake to reach CloseStakeFraction of it.
	TotalStake uint64
	// CloseStakeFraction is the share of TotalStake that registered signers
	// must hold before the signer set can be closed. Zero selects
	// the default, exactly 2/3; any other value must be in
	// (0, 1]. A non-zero value is taken as the exact binary value of the
	// float64, so 0.9 is a hair over nine tenths; only the default is an
	// exact rational.
	CloseStakeFraction float64
	// OperatorToken is unused. Aggregator HTTP endpoints accept anonymous requests.
	OperatorToken string
}

// Aggregator collects signer registrations and individual STM signatures over
// stored snapshots, and publishes a certificate for a snapshot once the
// signatures cover the quorum. An operator explicitly closes the epoch's
// signer set before signing starts; closure derives the aggregate verification
// key and issues the genesis certificate.
type Aggregator struct {
	cfg AggregatorConfig
	// closeFraction is the exact fraction of cfg.TotalStake that registered
	// stake must reach (inclusive) before closing.
	closeFraction *big.Rat

	mu      sync.Mutex
	regs    map[string]stmRegistration
	sealed  *sealedRegistration
	state   aggregatorState
	open    *openMessage
	now     func() time.Time
	catalog *snapshotCatalog

	// publicCatalogs are the listing caches of the handlers serving this
	// aggregator's store; certification invalidates them with its own.
	publicCatalogsMu sync.Mutex
	publicCatalogs   []*snapshotCatalog
}

type persistedSigner struct {
	PartyID           string `json:"party_id"`
	VerificationKey   string `json:"verification_key"`
	ProofOfPossession string `json:"proof_of_possession"`
	Stake             uint64 `json:"stake"`
}

// aggregatorState is what survives a restart: the closed signer set and the
// head of the certificate chain.
type aggregatorState struct {
	Epoch               uint64             `json:"epoch"`
	Parameters          ProtocolParameters `json:"parameters"`
	Signers             []persistedSigner  `json:"signers"`
	GenesisHash         string             `json:"genesis_hash"`
	GenesisCreatedAt    string             `json:"genesis_created_at"`
	LastCertificateHash string             `json:"last_certificate_hash"`
}

type sealedRegistration struct {
	ordered    []stmRegistration
	entries    []stmClosedRegistrationEntry
	tree       *stmMerkleTree
	avk        *stmAggregateVerificationKey
	avkEncoded string
	partyIndex map[string]int
}

type openMessage struct {
	snapshot      CardanoDatabaseSnapshot
	protocol      ProtocolMessage
	signedMessage string
	initiatedAt   time.Time
	sigs          map[string]STMSingleSignature
}

// NewAggregator validates cfg and restores the signer set and chain head a
// previous run closed, if any.
func NewAggregator(
	ctx context.Context,
	cfg AggregatorConfig,
) (*Aggregator, error) {
	switch {
	case cfg.Store == nil:
		return nil, errors.New("aggregator requires an artifact store")
	case cfg.SignerOf == nil:
		return nil, errors.New("aggregator requires a stake distribution")
	case cfg.TotalStake == 0:
		return nil, errors.New("aggregator total stake must be positive")
	case !networkNamePattern.MatchString(cfg.Network):
		return nil, fmt.Errorf("invalid network name %q", cfg.Network)
	case cfg.Epoch == 0:
		return nil, errors.New("aggregator epoch must be at least 1")
	case len(cfg.GenesisSigningKey) != ed25519.PrivateKeySize:
		return nil, errors.New("aggregator requires a genesis signing key")
	case cfg.Parameters.K == 0 || cfg.Parameters.M == 0 ||
		cfg.Parameters.K > cfg.Parameters.M:
		return nil, errors.New(
			"aggregator parameters k and m must be positive and k must not exceed m",
		)
	case cfg.Parameters.M > MaxSTMLotteryCount:
		return nil, fmt.Errorf(
			"aggregator parameter m=%d exceeds the maximum %d",
			cfg.Parameters.M,
			MaxSTMLotteryCount,
		)
	case !(cfg.Parameters.PhiF > 0 && cfg.Parameters.PhiF <= 1):
		return nil, fmt.Errorf(
			"aggregator parameter phi_f=%v must be in (0, 1]",
			cfg.Parameters.PhiF,
		)
	}
	closeFraction, err := closeStakeFraction(cfg.CloseStakeFraction)
	if err != nil {
		return nil, err
	}
	a := &Aggregator{
		cfg:           cfg,
		closeFraction: closeFraction,
		regs:          make(map[string]stmRegistration),
		now:           time.Now,
		catalog:       newSnapshotCatalog(cfg.Store),
	}
	found, err := getJSON(ctx, cfg.Store, aggregatorStateKey, &a.state)
	if err != nil {
		return nil, err
	}
	if !found {
		return a, nil
	}
	if a.state.Epoch != cfg.Epoch || a.state.Parameters != cfg.Parameters {
		return nil, fmt.Errorf(
			"aggregator epoch %d parameters %+v differ from the closed "+
				"registration (epoch %d, parameters %+v)",
			cfg.Epoch, cfg.Parameters, a.state.Epoch, a.state.Parameters,
		)
	}
	regs := make([]stmRegistration, 0, len(a.state.Signers))
	for _, p := range a.state.Signers {
		vk, err := hex.DecodeString(p.VerificationKey)
		if err != nil {
			return nil, fmt.Errorf("decoding stored verification key: %w", err)
		}
		pop, err := hex.DecodeString(p.ProofOfPossession)
		if err != nil {
			return nil, fmt.Errorf(
				"decoding stored proof of possession: %w", err,
			)
		}
		// A signer set closed under a different distribution, or before
		// stake and keys came from one, would keep certifying with stake or
		// keys the distribution does not grant.
		signer, ok := cfg.SignerOf(p.PartyID)
		if !ok || signer.Stake != p.Stake {
			return nil, fmt.Errorf(
				"closed registration gives party %q stake %d, which the "+
					"stake distribution does not",
				p.PartyID, p.Stake,
			)
		}
		if !bytes.Equal(signer.VerificationKey, vk) {
			return nil, fmt.Errorf(
				"closed registration binds party %q to a verification key "+
					"the stake distribution does not",
				p.PartyID,
			)
		}
		regs = append(regs, stmRegistration{
			PartyID: p.PartyID, VerificationKey: vk,
			ProofOfPossession: pop, Stake: p.Stake,
		})
	}
	a.sealed = closeRegistrations(regs)
	return a, nil
}

// closeStakeFraction returns the exact fraction for a configured value, with
// zero meaning the default 2/3.
func closeStakeFraction(v float64) (*big.Rat, error) {
	if v == 0 {
		return big.NewRat(2, 3), nil
	}
	if !(v > 0 && v <= 1) {
		return nil, fmt.Errorf(
			"aggregator close stake fraction %v must be in (0, 1]", v,
		)
	}
	return new(big.Rat).SetFloat64(v), nil
}

func closeRegistrations(regs []stmRegistration) *sealedRegistration {
	ordered, entries, total := closeSTMRegistration(regs)
	tree := newSTMMerkleTree(entries)
	index := make(map[string]int, len(ordered))
	for i, r := range ordered {
		index[r.PartyID] = i
	}
	return &sealedRegistration{
		ordered: ordered,
		entries: entries,
		tree:    tree,
		avk: &stmAggregateVerificationKey{
			MTCommitment: stmMerkleTreeBatchCommitment{
				Root: tree.root(), NrLeaves: len(entries),
			},
			TotalStake: total,
		},
		avkEncoded: encodeSTMAggregateVerificationKey(
			tree.root(), len(entries), total,
		),
		partyIndex: index,
	}
}

func (a *Aggregator) registerRoutes(
	mux *http.ServeMux,
	publicRequest func(http.HandlerFunc) http.HandlerFunc,
	signatureRequest func(signatureRequestHandler) http.HandlerFunc,
) {
	mux.HandleFunc("POST /register-signer", publicRequest(a.handleRegisterSigner))
	mux.HandleFunc("POST /close-registrations", publicRequest(a.handleCloseRegistrations))
	mux.HandleFunc(
		"GET /certificate-pending", publicRequest(a.handlePending),
	)
	mux.HandleFunc(
		"POST /register-signatures",
		signatureRequest(a.handleRegisterSignatures),
	)
	mux.HandleFunc(
		"GET /artifact/mithril-stake-distributions",
		publicRequest(a.handleDistributions),
	)
	mux.HandleFunc(
		"GET /artifact/mithril-stake-distribution/{hash}",
		publicRequest(a.handleDistribution),
	)
}

// apiError carries the HTTP status a failed request maps to.
type apiError struct {
	status int
	msg    string
}

func (e *apiError) Error() string { return e.msg }

func tooLarge(limit int64) *apiError {
	return &apiError{
		http.StatusRequestEntityTooLarge,
		fmt.Sprintf("request body exceeds %d bytes", limit),
	}
}

func badRequest(format string, args ...any) *apiError {
	return &apiError{http.StatusBadRequest, fmt.Sprintf(format, args...)}
}

func conflict(msg string) *apiError {
	return &apiError{http.StatusConflict, msg}
}

func writeAPIError(w http.ResponseWriter, err error) {
	if ae, ok := errors.AsType[*apiError](err); ok {
		http.Error(w, ae.msg, ae.status)
		return
	}
	http.Error(w, "internal server error", http.StatusInternalServerError)
}

// decodeJSONBody decodes the request body into v, refusing a body longer
// than limit before the decoder buffers it.
func decodeJSONBody(
	w http.ResponseWriter,
	r *http.Request,
	v any,
	limit int64,
) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	dec.DisallowUnknownFields()
	bodyErr := func(err error) error {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			return tooLarge(limit)
		}
		return badRequest("invalid request body: %v", err)
	}
	if err := dec.Decode(v); err != nil {
		return bodyErr(err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		if err == nil {
			return badRequest("invalid request body: multiple JSON values")
		}
		return bodyErr(err)
	}
	return nil
}

// getJSON decodes the object at key into v, reporting false when it does not
// exist.
func getJSON(
	ctx context.Context,
	store ArtifactStore,
	key string,
	v any,
) (bool, error) {
	r, err := store.Open(ctx, key)
	if errors.Is(err, ErrArtifactNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer r.Close()
	if err := json.NewDecoder(
		io.LimitReader(r, maxAggregatorStateBytes),
	).Decode(v); err != nil {
		return false, fmt.Errorf("decoding %s: %w", key, err)
	}
	return true, nil
}

func putJSON(
	ctx context.Context,
	store ArtifactStore,
	key string,
	v any,
) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encoding %s: %w", key, err)
	}
	return store.Put(ctx, key, bytes.NewReader(data))
}

type registerSignerRequest struct {
	Epoch   uint64 `json:"epoch"`
	PartyID string `json:"party_id"`
	// VerificationKey is either the hex of the 96-byte BLS verification key
	// followed by its 96-byte proof of possession, or Mithril's JSON-hex
	// form: the hex of {"vk": [...], "pop": [...]} with both as byte arrays.
	VerificationKey string `json:"verification_key"`
	// Stake is accepted for compatibility with existing signers and ignored:
	// the stake comes from AggregatorConfig.SignerOf.
	Stake uint64 `json:"stake"`
	// The remaining fields are what a Mithril signer also sends. The
	// aggregator takes the stake and key binding from its own configuration,
	// so they are accepted and ignored; RawMessage takes any JSON value.
	VerificationKeySignature      json.RawMessage `json:"verification_key_signature,omitempty"`
	OperationalCertificate        json.RawMessage `json:"operational_certificate,omitempty"`
	KESPeriod                     json.RawMessage `json:"kes_period,omitempty"`
	VerificationKeySnark          json.RawMessage `json:"verification_key_for_snark,omitempty"`
	VerificationKeySignatureSnark json.RawMessage `json:"verification_key_signature_for_snark,omitempty"`
	ProofOfBoundPossessionSnark   json.RawMessage `json:"proof_of_bound_possession_for_snark,omitempty"`
}

func (a *Aggregator) handleRegisterSigner(
	w http.ResponseWriter,
	r *http.Request,
) {
	var req registerSignerRequest
	if err := decodeJSONBody(w, r, &req, registerSignerBodyLimit); err != nil {
		writeAPIError(w, err)
		return
	}
	if err := a.registerSigner(req); err != nil {
		writeAPIError(w, err)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (a *Aggregator) handleCloseRegistrations(
	w http.ResponseWriter,
	r *http.Request,
) {
	a.mu.Lock()
	if a.sealed != nil {
		a.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if len(a.regs) == 0 {
		a.mu.Unlock()
		writeAPIError(w, conflict("no signers are registered"))
		return
	}
	a.mu.Unlock()
	snapshots, err := a.catalog.list(r.Context())
	if err != nil {
		writeAPIError(w, err)
		return
	}
	a.mu.Lock()
	err = a.closeRegistrations(r.Context(), snapshots)
	a.mu.Unlock()
	if err != nil {
		writeAPIError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *Aggregator) registerSigner(req registerSignerRequest) error {
	if req.Epoch != a.cfg.Epoch {
		return badRequest(
			"registration is for epoch %d, not %d", req.Epoch, a.cfg.Epoch,
		)
	}
	if !partyIDPattern.MatchString(req.PartyID) {
		return badRequest("invalid party_id")
	}
	signer, ok := a.cfg.SignerOf(req.PartyID)
	stake := signer.Stake
	if !ok || stake == 0 {
		return badRequest(
			"party %q has no stake in the epoch's stake distribution",
			req.PartyID,
		)
	}
	vk, pop, err := decodeRegistrationKey(req.VerificationKey)
	if err != nil {
		return badRequest("verification_key %v", err)
	}
	if !bytes.Equal(vk, signer.VerificationKey) {
		return badRequest(
			"verification key is not the one the stake distribution binds "+
				"to party %q",
			req.PartyID,
		)
	}
	if err := verifySTMProofOfPossession(vk, pop); err != nil {
		return badRequest("invalid verification key: %v", err)
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if a.sealed != nil {
		return conflict("registration is closed")
	}
	if current, ok := a.regs[req.PartyID]; ok &&
		(!bytes.Equal(current.VerificationKey, vk) ||
			!bytes.Equal(current.ProofOfPossession, pop)) {
		return conflict("party_id is already bound to another verification key")
	}
	var others uint64
	for id, r := range a.regs {
		if id != req.PartyID {
			others += r.Stake
		}
	}
	if others > math.MaxUint64-stake {
		return badRequest("total stake overflows")
	}
	a.regs[req.PartyID] = stmRegistration{
		PartyID:           req.PartyID,
		VerificationKey:   vk,
		ProofOfPossession: pop,
		Stake:             stake,
	}
	return nil
}

type pendingSigner struct {
	PartyID         string `json:"party_id"`
	VerificationKey string `json:"verification_key"`
	Stake           uint64 `json:"stake"`
}

// pendingCertificate is what a signer needs to sign the open message: the
// message, the commitment to the closed signer set, and the set itself in
// signer-index order.
type pendingCertificate struct {
	Epoch                    uint64             `json:"epoch"`
	SignedEntityType         json.RawMessage    `json:"signed_entity_type"`
	ProtocolParameters       ProtocolParameters `json:"protocol_parameters"`
	SignedMessage            string             `json:"signed_message"`
	AggregateVerificationKey string             `json:"aggregate_verification_key"`
	Signers                  []pendingSigner    `json:"signers"`
}

func (a *Aggregator) handlePending(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	sealed := a.sealed != nil
	a.mu.Unlock()
	if !sealed {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	for {
		snapshots, generation, err := a.catalog.listVersioned(r.Context())
		if err != nil {
			writeAPIError(w, err)
			return
		}
		a.mu.Lock()
		if !a.catalog.isCurrent(generation) {
			a.mu.Unlock()
			continue
		}
		open := a.ensureOpenLocked(snapshots)
		if open == nil {
			a.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}
		entity, err := newSignedEntityType(
			signedEntityTypeCardanoDatabase, open.snapshot.Beacon,
		)
		if err != nil {
			a.mu.Unlock()
			writeAPIError(w, err)
			return
		}
		signers := make([]pendingSigner, len(a.sealed.ordered))
		for i, s := range a.sealed.ordered {
			signers[i] = pendingSigner{
				PartyID:         s.PartyID,
				VerificationKey: hex.EncodeToString(s.VerificationKey),
				Stake:           s.Stake,
			}
		}
		pending := pendingCertificate{
			Epoch:                    a.cfg.Epoch,
			SignedEntityType:         entity.Raw(),
			ProtocolParameters:       a.cfg.Parameters,
			SignedMessage:            open.signedMessage,
			AggregateVerificationKey: a.sealed.avkEncoded,
			Signers:                  signers,
		}
		a.mu.Unlock()
		writeJSON(w, pending)
		return
	}
}

// ensureOpenLocked returns the message to sign after registration has been
// closed. The caller fetched snapshots without a.mu and holds a.mu here.
func (a *Aggregator) ensureOpenLocked(
	snapshots []CardanoDatabaseSnapshot,
) *openMessage {
	if a.open != nil {
		for i := range snapshots {
			if snapshots[i].Hash == a.open.snapshot.Hash &&
				snapshots[i].CertificateHash == "" {
				return a.open
			}
		}
		a.open = nil
	}
	snapshot := a.oldestUncertified(snapshots)
	if snapshot == nil {
		return nil
	}
	if a.sealed == nil {
		return nil
	}
	a.open = a.newOpenMessage(*snapshot)
	return a.open
}

func (a *Aggregator) closeRegistrations(
	ctx context.Context,
	snapshots []CardanoDatabaseSnapshot,
) error {
	if a.sealed != nil {
		return nil
	}
	if len(a.regs) == 0 {
		return conflict("no signers are registered")
	}
	if err := a.checkStakeThreshold(); err != nil {
		return err
	}
	snapshot := a.oldestUncertified(snapshots)
	if snapshot == nil {
		return conflict("no snapshot is awaiting a certificate")
	}
	if err := a.seal(ctx); err != nil {
		return err
	}
	a.open = a.newOpenMessage(*snapshot)
	return nil
}

// checkStakeThreshold refuses to close while the registered stake is below
// the configured share of the trusted total. The comparison is exact and
// inclusive, so registered stake exactly at the threshold may close.
func (a *Aggregator) checkStakeThreshold() error {
	registered := new(big.Int)
	for _, r := range a.regs {
		registered.Add(registered, new(big.Int).SetUint64(r.Stake))
	}
	required := new(big.Rat).Mul(
		a.closeFraction,
		new(big.Rat).SetInt(new(big.Int).SetUint64(a.cfg.TotalStake)),
	)
	if new(big.Rat).SetInt(registered).Cmp(required) >= 0 {
		return nil
	}
	return conflict(fmt.Sprintf(
		"registered stake %s is below the close threshold: total stake %d, "+
			"required fraction %s",
		registered, a.cfg.TotalStake, a.closeFraction.FloatString(6),
	))
}

func (a *Aggregator) newOpenMessage(
	snapshot CardanoDatabaseSnapshot,
) *openMessage {
	protocol := a.protocolMessage(a.cfg.Epoch, snapshot.MerkleRoot)
	return &openMessage{
		snapshot:      snapshot,
		protocol:      protocol,
		signedMessage: protocol.ComputeHash(),
		initiatedAt:   a.now().UTC(),
		sigs:          make(map[string]STMSingleSignature),
	}
}

func (a *Aggregator) oldestUncertified(
	snapshots []CardanoDatabaseSnapshot,
) *CardanoDatabaseSnapshot {
	for _, item := range slices.Backward(snapshots) {
		if item.CertificateHash == "" && item.Network == a.cfg.Network {
			return &item
		}
	}
	return nil
}

// protocolMessage builds the message a certificate at epoch signs. The
// next-epoch key and parameters are the closed set's own: the same signers
// carry on, so the chain verifies across the genesis boundary and within the
// epoch. An empty merkleRoot builds the genesis message.
func (a *Aggregator) protocolMessage(
	epoch uint64,
	merkleRoot string,
) ProtocolMessage {
	parts := map[string]string{
		"current_epoch":                   strconv.FormatUint(epoch, 10),
		"next_aggregate_verification_key": a.sealed.avkEncoded,
		"next_protocol_parameters":        a.cfg.Parameters.ComputeHash(),
	}
	if merkleRoot != "" {
		parts["cardano_database_merkle_root"] = merkleRoot
	}
	return ProtocolMessage{MessageParts: parts}
}

// seal closes registration, persists the signer set and issues the genesis
// certificate at the previous epoch, whose next-epoch key is the closed set's.
func (a *Aggregator) seal(ctx context.Context) error {
	// 409, as for an oversize state: the operator must shrink the signer
	// set, and registration stays open meanwhile.
	if len(a.regs) > maxSealedSigners {
		return conflict(fmt.Sprintf(
			"%d signers registered, over the %d signer limit clients accept",
			len(a.regs), maxSealedSigners,
		))
	}
	regs := make([]stmRegistration, 0, len(a.regs))
	for _, r := range a.regs {
		regs = append(regs, r)
	}
	a.sealed = closeRegistrations(regs)
	genesis, err := a.newGenesisCertificate()
	if err != nil {
		a.sealed = nil
		return err
	}
	signers := make([]persistedSigner, len(a.sealed.ordered))
	for i, s := range a.sealed.ordered {
		signers[i] = persistedSigner{
			PartyID:           s.PartyID,
			VerificationKey:   hex.EncodeToString(s.VerificationKey),
			ProofOfPossession: hex.EncodeToString(s.ProofOfPossession),
			Stake:             s.Stake,
		}
	}
	state := aggregatorState{
		Epoch:               a.cfg.Epoch,
		Parameters:          a.cfg.Parameters,
		Signers:             signers,
		GenesisHash:         genesis.Hash,
		GenesisCreatedAt:    genesis.Metadata.SealedAt,
		LastCertificateHash: genesis.Hash,
	}
	// The size is checked before anything is written: a state past the
	// restore bound would commit and then keep the aggregator from starting.
	// Certifying rewrites the state with only LastCertificateHash changed, a
	// fixed-length hash, so every later write is the same size.
	stateData, err := json.Marshal(state)
	if err != nil {
		a.sealed = nil
		return fmt.Errorf("encoding %s: %w", aggregatorStateKey, err)
	}
	if int64(len(stateData)) > maxAggregatorStateBytes {
		a.sealed = nil
		// 409: the operator must shrink the stake distribution, and
		// registration stays open meanwhile.
		return conflict(fmt.Sprintf(
			"signer set encodes to %d bytes, over the %d byte limit",
			len(stateData), maxAggregatorStateBytes,
		))
	}
	if err := putJSON(ctx, a.cfg.Store, certificateKey(genesis.Hash), genesis); err != nil {
		a.sealed = nil
		return err
	}
	if err := a.cfg.Store.Put(
		ctx, aggregatorStateKey, bytes.NewReader(stateData),
	); err != nil {
		a.sealed = nil
		return err
	}
	a.state = state
	a.regs = nil
	return nil
}

func certificateKey(hash string) string {
	return path.Join(certificatesPrefix, hash+".json")
}

func (a *Aggregator) metadata(initiated, sealed time.Time) CertificateMetadata {
	signers := make([]StakeDistributionParty, len(a.sealed.ordered))
	for i, s := range a.sealed.ordered {
		signers[i] = StakeDistributionParty{PartyID: s.PartyID, Stake: s.Stake}
	}
	return CertificateMetadata{
		Network:     a.cfg.Network,
		Version:     certificateVersion,
		Parameters:  a.cfg.Parameters,
		InitiatedAt: initiated.UTC().Format(time.RFC3339Nano),
		SealedAt:    sealed.UTC().Format(time.RFC3339Nano),
		Signers:     signers,
	}
}

func newSignedEntityType(kind string, payload any) (SignedEntityType, error) {
	raw, err := json.Marshal(map[string]any{kind: payload})
	if err != nil {
		return SignedEntityType{}, fmt.Errorf(
			"encoding signed entity type: %w", err,
		)
	}
	var out SignedEntityType
	if err := out.UnmarshalJSON(raw); err != nil {
		return SignedEntityType{}, err
	}
	return out, nil
}

func (a *Aggregator) newGenesisCertificate() (*Certificate, error) {
	epoch := a.cfg.Epoch - 1
	entity, err := newSignedEntityType(
		signedEntityTypeMithrilStakeDistribution, epoch,
	)
	if err != nil {
		return nil, err
	}
	protocol := a.protocolMessage(epoch, "")
	now := a.now()
	cert := &Certificate{
		Epoch:                    epoch,
		SignedEntityType:         entity,
		Metadata:                 a.metadata(now, now),
		ProtocolMessage:          protocol,
		SignedMessage:            protocol.ComputeHash(),
		AggregateVerificationKey: a.sealed.avkEncoded,
	}
	cert.GenesisSignature = hex.EncodeToString(
		ed25519.Sign(a.cfg.GenesisSigningKey, []byte(cert.SignedMessage)),
	)
	if cert.Hash, err = cert.ComputeHash(); err != nil {
		return nil, fmt.Errorf("hashing genesis certificate: %w", err)
	}
	return cert, nil
}

type registerSignatureRequest struct {
	PartyID       string `json:"party_id"`
	SignedMessage string `json:"signed_message"`
	// Signature is the hex of the signer's single signature, either in its
	// binary layout (the won lottery indices, the 48-byte BLS signature and
	// the signer index) or in Mithril's JSON-hex form: the hex of
	// {"sigma": [...], "indexes": [...], "signer_index": n}.
	Signature string `json:"signature"`
	// EntityType and Indexes are sent by Mithril signers alongside the
	// signature. The aggregator takes both from the signature itself and
	// ignores these.
	EntityType json.RawMessage `json:"entity_type,omitempty"`
	Indexes    json.RawMessage `json:"indexes,omitempty"`
}

// maxSignatureIndexes is the most lottery indices one signature can carry
// under this aggregator's parameters.
func (a *Aggregator) maxSignatureIndexes() uint64 {
	return min(a.cfg.Parameters.M, uint64(stmMaxLotteryIndices))
}

// signatureBodyLimit is the largest body a protocol-valid signature
// registration can need under this aggregator's parameters: a signature
// carrying every lottery index, hex-encoded, plus JSON framing.
func (a *Aggregator) signatureBodyLimit() int64 {
	maxBytes := stmSingleSignatureFixedBytes + 8*a.maxSignatureIndexes()
	// #nosec G115 -- maxSignatureIndexes is at most stmMaxLotteryIndices.
	return int64(2*maxBytes) + jsonFramingBytes
}

func (a *Aggregator) handleRegisterSignatures(
	w http.ResponseWriter,
	r *http.Request,
	req registerSignatureRequest,
) {
	if err := a.registerSignature(r.Context(), req); err != nil {
		writeAPIError(w, err)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (a *Aggregator) registerSignature(
	ctx context.Context,
	req registerSignatureRequest,
) error {
	if !partyIDPattern.MatchString(req.PartyID) {
		return badRequest("invalid party_id")
	}
	if !hashPattern.MatchString(req.SignedMessage) {
		return badRequest(
			"signed_message must be a 64-character lowercase hex digest",
		)
	}
	a.mu.Lock()
	if a.sealed == nil {
		a.mu.Unlock()
		return conflict("no message is open for signing")
	}
	_, ok := a.sealed.partyIndex[req.PartyID]
	if !ok {
		a.mu.Unlock()
		return badRequest("party %q is not a registered signer", req.PartyID)
	}
	if a.open != nil && req.SignedMessage != a.open.signedMessage {
		a.mu.Unlock()
		return conflict("signed_message is not the open message")
	}
	a.mu.Unlock()

	sig, err := decodeRegistrationSignature(
		req.Signature, a.maxSignatureIndexes(), a.signatureBodyLimit(),
	)
	if err != nil {
		return err
	}

	for {
		snapshots, generation, err := a.catalog.listVersioned(ctx)
		if err != nil {
			return err
		}
		a.mu.Lock()
		if !a.catalog.isCurrent(generation) {
			a.mu.Unlock()
			continue
		}
		defer a.mu.Unlock()
		open := a.ensureOpenLocked(snapshots)
		if open == nil {
			return conflict("no message is open for signing")
		}
		if req.SignedMessage != open.signedMessage {
			return conflict("signed_message is not the open message")
		}
		index, ok := a.sealed.partyIndex[req.PartyID]
		if !ok {
			return badRequest(
				"party %q is not a registered signer",
				req.PartyID,
			)
		}
		position := uint64(index) //nolint:gosec // index is a slice position
		if sig.SignerIndex != position {
			return badRequest(
				"signature is for signer index %d, not %d",
				sig.SignerIndex,
				index,
			)
		}
		if err := verifySTMSingleSignature(
			[]byte(open.signedMessage), a.sealed.avk, a.cfg.Parameters,
			a.sealed.entries[index], sig,
		); err != nil {
			return badRequest("invalid signature: %v", err)
		}
		open.sigs[req.PartyID] = *sig
		return a.tryCertify(ctx, open)
	}
}

// tryCertify publishes a certificate if the collected signatures cover the
// quorum, and does nothing otherwise. The caller holds a.mu.
func (a *Aggregator) tryCertify(
	ctx context.Context,
	open *openMessage,
) error {
	sigs := make([]STMSingleSignature, 0, len(open.sigs))
	for _, s := range open.sigs {
		sigs = append(sigs, s)
	}
	selected, err := selectSTMSignatures(sigs, a.cfg.Parameters.K)
	if err != nil {
		// Too few indices so far; more signatures may still arrive.
		return nil //nolint:nilerr
	}
	withParty := make([]stmSingleSignatureWithRegisteredParty, len(selected))
	indices := make([]int, len(selected))
	for i, s := range selected {
		withParty[i] = stmSingleSignatureWithRegisteredParty{
			Sig: s, RegParty: a.sealed.entries[s.SignerIndex],
		}
		position := int(s.SignerIndex) //nolint:gosec // checked on receipt
		indices[i] = position
	}
	proof, err := a.sealed.tree.batchPath(indices)
	if err != nil {
		return err
	}
	multiSignature := hex.EncodeToString(
		encodeSTMAggregateSignature(withParty, proof),
	)
	// The certificate is only published once it verifies as a client will
	// verify it, so a defect here fails closed instead of poisoning the chain.
	if err := verifySTMSignature(
		[]byte(open.signedMessage), a.sealed.avkEncoded, multiSignature,
		a.cfg.Parameters,
		newCertificateChainBudget(),
	); err != nil {
		return fmt.Errorf("aggregated signature does not verify: %w", err)
	}
	// The cached listing may still show a snapshot that retention has
	// pruned, so confirm the store holds it before a certificate is spent.
	if _, err := readSnapshot(
		ctx, a.cfg.Store, open.snapshot.Hash,
	); err != nil {
		if !errors.Is(err, ErrArtifactNotFound) {
			return err
		}
		a.open = nil
		a.invalidateCatalogs()
		return conflict("the open snapshot was removed before certification")
	}
	entity, err := newSignedEntityType(
		signedEntityTypeCardanoDatabase, open.snapshot.Beacon,
	)
	if err != nil {
		return err
	}
	cert := &Certificate{
		PreviousHash:             a.state.LastCertificateHash,
		Epoch:                    a.cfg.Epoch,
		SignedEntityType:         entity,
		Metadata:                 a.metadata(open.initiatedAt, a.now()),
		ProtocolMessage:          open.protocol,
		SignedMessage:            open.signedMessage,
		AggregateVerificationKey: a.sealed.avkEncoded,
		MultiSignature:           multiSignature,
	}
	if cert.Hash, err = cert.ComputeHash(); err != nil {
		return fmt.Errorf("hashing certificate: %w", err)
	}
	if err := putJSON(ctx, a.cfg.Store, certificateKey(cert.Hash), cert); err != nil {
		return err
	}
	// The chain head moves before the snapshot is marked certified: a crash
	// between the two leaves the snapshot uncertified, so it is certified
	// again on a valid chain, rather than leaving the head behind a snapshot
	// that claims a certificate the next one would not chain to.
	state := a.state
	state.LastCertificateHash = cert.Hash
	if err := putJSON(ctx, a.cfg.Store, aggregatorStateKey, state); err != nil {
		return err
	}
	a.state = state
	snapshot := open.snapshot
	snapshot.CertificateHash = cert.Hash
	err = publishSnapshot(ctx, a.cfg.Store, &snapshot)
	a.invalidateCatalogs()
	if errors.Is(err, ErrSnapshotArchivesMissing) {
		// Retention removed the snapshot after ensureOpen read it. The
		// certificate stays in the chain and signing moves on.
		a.open = nil
		return conflict("the open snapshot was removed before certification")
	}
	if err != nil {
		return err
	}
	a.open = nil
	return nil
}

// distribution returns the Mithril stake distribution the genesis certificate
// certifies, or nil before registration closes. The hash is the genesis
// certificate's: the distribution has no other identity here.
func (a *Aggregator) distribution() (*MithrilStakeDistribution, string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.sealed == nil {
		return nil, ""
	}
	signers := make([]MithrilStakeDistributionParty, len(a.sealed.ordered))
	for i, s := range a.sealed.ordered {
		signers[i] = MithrilStakeDistributionParty{
			PartyID:         s.PartyID,
			Stake:           s.Stake,
			VerificationKey: hex.EncodeToString(s.VerificationKey),
		}
	}
	return &MithrilStakeDistribution{
		Hash:            a.state.GenesisHash,
		CertificateHash: a.state.GenesisHash,
		Epoch:           a.cfg.Epoch - 1,
		Signers:         signers,
	}, a.state.GenesisCreatedAt
}

func (a *Aggregator) handleDistributions(
	w http.ResponseWriter,
	_ *http.Request,
) {
	items := []MithrilStakeDistributionListItem{}
	if dist, createdAt := a.distribution(); dist != nil {
		items = append(items, MithrilStakeDistributionListItem{
			Hash:            dist.Hash,
			CertificateHash: dist.CertificateHash,
			CreatedAt:       createdAt,
			Epoch:           dist.Epoch,
		})
	}
	writeJSON(w, items)
}

func (a *Aggregator) handleDistribution(
	w http.ResponseWriter,
	r *http.Request,
) {
	dist, _ := a.distribution()
	if dist == nil || dist.Hash != r.PathValue("hash") {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, dist)
}

// watchCatalog registers a listing cache to be invalidated whenever the
// aggregator publishes a certified snapshot.
func (a *Aggregator) watchCatalog(c *snapshotCatalog) {
	a.publicCatalogsMu.Lock()
	a.publicCatalogs = append(a.publicCatalogs, c)
	a.publicCatalogsMu.Unlock()
}

func (a *Aggregator) invalidateCatalogs() {
	a.catalog.invalidate()
	a.publicCatalogsMu.Lock()
	defer a.publicCatalogsMu.Unlock()
	for _, c := range a.publicCatalogs {
		c.invalidate()
	}
}

// decodeRegistrationKey splits a registered verification key into the key and
// its proof of possession. It accepts the hex of the two concatenated byte
// strings and Mithril's JSON-hex form; the binary form is recognised by its
// fixed length.
func decodeRegistrationKey(encoded string) ([]byte, []byte, error) {
	errInvalid := fmt.Errorf(
		"must be %d hex-encoded bytes or Mithril JSON-hex",
		2*stmVerificationKeyBytes,
	)
	if len(encoded) > registerSignerBodyLimit {
		return nil, nil, errInvalid
	}
	raw, err := hex.DecodeString(encoded)
	if err != nil {
		return nil, nil, errInvalid
	}
	if len(raw) == 2*stmVerificationKeyBytes {
		return raw[:stmVerificationKeyBytes], raw[stmVerificationKeyBytes:], nil
	}
	var key stmSignerVerificationKey
	if err := decodeStrictJSON(raw, &key); err != nil ||
		len(key.VK) != stmVerificationKeyBytes ||
		len(key.Pop) != stmVerificationKeyBytes {
		return nil, nil, errInvalid
	}
	return key.VK, key.Pop, nil
}

// decodeRegistrationSignature parses a signature in its binary layout or in
// Mithril's JSON-hex form. A JSON payload starts with an opening brace, which
// the binary layout cannot: its first byte is the high byte of the index
// count, which maxIndexes bounds far below that.
func decodeRegistrationSignature(
	encoded string,
	maxIndexes uint64,
	maxEncodedBytes int64,
) (*STMSingleSignature, error) {
	if int64(len(encoded)) > maxEncodedBytes {
		return nil, badRequest("malformed signature")
	}
	raw, err := hex.DecodeString(encoded)
	if err != nil {
		return nil, badRequest("signature is not hex")
	}
	if len(raw) > 0 && raw[0] == '{' {
		var sig STMSingleSignature
		if err := decodeStrictJSON(raw, &sig); err != nil ||
			len(sig.Sigma) != 48 ||
			uint64(len(sig.Indexes)) > maxIndexes {
			return nil, badRequest("malformed signature")
		}
		return &sig, nil
	}
	if uint64(len(encoded)) > 2*(stmSingleSignatureFixedBytes+8*maxIndexes) {
		return nil, badRequest("malformed signature")
	}
	sig, err := parseSTMSingleSignatureBytes(raw, maxIndexes)
	if err != nil || len(encodeSTMSingleSignature(*sig)) != len(raw) {
		return nil, badRequest("malformed signature")
	}
	return sig, nil
}

// decodeStrictJSON decodes exactly one JSON value into v, refusing unknown
// fields and trailing data.
func decodeStrictJSON(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("trailing data")
	}
	return nil
}
