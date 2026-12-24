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

// Package devnetfaucet serves the HTTP faucet of `dingo devnet`. It pays from
// the bundled local-test faucet key through the node's node-to-client socket,
// so it never shares process state with the node.
package devnetfaucet

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"golang.org/x/crypto/blake2b"
)

const (
	// NetworkMagic is the network magic of the single-node devnet.
	NetworkMagic = 42

	defaultConfirmTimeout = 60 * time.Second
	defaultPollInterval   = 100 * time.Millisecond
	maxRequestBytes       = 4096
	maxFeeIterations      = 10
)

// ErrNotReady is returned by a Backend that cannot reach a ready node.
var ErrNotReady = errors.New("node is not ready")

// ErrSubmitOutcomeUnknown is returned by Backend.Submit when the transaction
// was sent but the node's answer was not received, so it may be pending.
var ErrSubmitOutcomeUnknown = errors.New("submission outcome unknown")

// UTxO is an ada-only unspent output.
type UTxO struct {
	TxHash   [32]byte
	Index    uint32
	Lovelace uint64
}

// Backend is the faucet's view of the node.
type Backend interface {
	// ProtocolParameters returns the current Conway protocol parameters.
	// Failures to reach the node must wrap ErrNotReady.
	ProtocolParameters(
		ctx context.Context,
	) (*conway.ConwayProtocolParameters, error)
	// UTxOs returns the ada-only UTxOs at addr in the node's current ledger
	// state. Failures to reach the node must wrap ErrNotReady.
	UTxOs(ctx context.Context, addr common.Address) ([]UTxO, error)
	// Submit sends a signed transaction to the node. A failure before the
	// transaction was sent must wrap ErrNotReady, and one after it was sent
	// whose answer was not received must wrap ErrSubmitOutcomeUnknown. Any
	// other error is the node's rejection.
	Submit(ctx context.Context, tx []byte) error
	// OutputExists reports whether the node's ledger state holds the output.
	// Failures to reach the node must wrap ErrNotReady.
	OutputExists(
		ctx context.Context,
		txHash [32]byte,
		index uint32,
	) (bool, error)
}

// Config configures a Faucet.
type Config struct {
	Backend Backend
	// KeysDir holds faucet.skey and faucet.vkey.
	KeysDir string
	// ConfirmTimeout bounds the wait for a payment to reach the ledger.
	// Zero selects a default.
	ConfirmTimeout time.Duration
	// PollInterval is the ledger polling period. Zero selects a default.
	PollInterval time.Duration
}

// Faucet pays lovelace from the devnet faucet key.
type Faucet struct {
	backend        Backend
	key            ed25519.PrivateKey
	address        common.Address
	confirmTimeout time.Duration
	pollInterval   time.Duration

	// gate serializes spends: a payment holds it until the ledger shows the
	// payment, so the next payment always sees the previous change. It is a
	// channel so that a queued request can give up.
	gate chan struct{}
	// pending holds payments submitted but not yet seen in the ledger after
	// a wait expired. Their inputs stay excluded from selection.
	pending []pendingTx
}

type pendingTx struct {
	hash      [32]byte
	inputs    [][36]byte
	submitted time.Time
}

// New loads the faucet key and returns a Faucet.
func New(cfg Config) (*Faucet, error) {
	if cfg.Backend == nil {
		return nil, errors.New("faucet backend is required")
	}
	seed, err := readKeyFile(
		filepath.Join(cfg.KeysDir, "faucet.skey"),
	)
	if err != nil {
		return nil, err
	}
	pub, err := readKeyFile(filepath.Join(cfg.KeysDir, "faucet.vkey"))
	if err != nil {
		return nil, err
	}
	key := ed25519.NewKeyFromSeed(seed)
	if !bytes.Equal(key.Public().(ed25519.PublicKey), pub) {
		return nil, errors.New("faucet.vkey does not match faucet.skey")
	}
	hash := common.Blake2b224Hash(pub)
	addr, err := common.NewAddressFromParts(
		common.AddressTypeKeyNone, 0, hash.Bytes(), nil,
	)
	if err != nil {
		return nil, fmt.Errorf("deriving faucet address: %w", err)
	}
	f := &Faucet{
		backend:        cfg.Backend,
		key:            key,
		address:        addr,
		confirmTimeout: cfg.ConfirmTimeout,
		pollInterval:   cfg.PollInterval,
		gate:           make(chan struct{}, 1),
	}
	if f.confirmTimeout <= 0 {
		f.confirmTimeout = defaultConfirmTimeout
	}
	if f.pollInterval <= 0 {
		f.pollInterval = defaultPollInterval
	}
	return f, nil
}

func readKeyFile(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading faucet key: %w", err)
	}
	var envelope struct {
		CborHex string `json:"cborHex"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return nil, fmt.Errorf("decoding %s: %w", path, err)
	}
	raw, err := hex.DecodeString(envelope.CborHex)
	if err != nil || len(raw) != 34 || raw[0] != 0x58 || raw[1] != 0x20 {
		return nil, fmt.Errorf("%s is not an ed25519 key envelope", path)
	}
	return raw[2:], nil
}

// requestError is an error with the HTTP status it maps to.
type requestError struct {
	status int
	msg    string
}

func (e *requestError) Error() string { return e.msg }

func badRequest(format string, args ...any) error {
	return &requestError{http.StatusBadRequest, fmt.Sprintf(format, args...)}
}

// Fund pays lovelace to addr and returns the transaction hash once the output
// is in the ledger.
func (f *Faucet) Fund(
	ctx context.Context,
	addr common.Address,
	lovelace uint64,
) (string, error) {
	select {
	case f.gate <- struct{}{}:
	case <-ctx.Done():
		return "", cancelled(ctx.Err())
	}
	defer func() { <-f.gate }()
	// A request that gave up while queued must not spend: nobody would learn
	// its transaction hash. The gate may have opened as it gave up.
	if err := ctx.Err(); err != nil {
		return "", cancelled(err)
	}

	pparams, err := f.backend.ProtocolParameters(ctx)
	if err != nil {
		return "", notReady(err)
	}
	payment := newOutput(addr, lovelace)
	minPayment, err := conway.MinCoinTxOut(payment, pparams)
	if err != nil {
		return "", fmt.Errorf("computing minimum UTxO: %w", err)
	}
	if lovelace < minPayment {
		return "", badRequest(
			"lovelace %d is below the minimum UTxO value %d",
			lovelace, minPayment,
		)
	}
	// Pending payments are reconciled before the UTxOs are read: one applied
	// in between is then still reserved, rather than released against a
	// snapshot that lists the inputs it spent.
	excluded, err := f.reconcilePending(ctx)
	if err != nil {
		return "", err
	}
	utxos, err := f.backend.UTxOs(ctx, f.address)
	if err != nil {
		return "", notReady(err)
	}
	utxos = slices.DeleteFunc(utxos, func(u UTxO) bool {
		_, skip := excluded[outpoint(u.TxHash, u.Index)]
		return skip
	})
	// Largest first keeps the input count, and so the fee, small.
	slices.SortFunc(utxos, func(a, b UTxO) int {
		switch {
		case a.Lovelace > b.Lovelace:
			return -1
		case a.Lovelace < b.Lovelace:
			return 1
		}
		return 0
	})
	tx, inputs, err := f.buildPayment(pparams, utxos, payment, lovelace)
	if err != nil {
		return "", err
	}
	hash := blake2b.Sum256(tx.body)
	// Once submitted, the payment is followed to the ledger even if the
	// client leaves, so the next request can spend its change. The
	// confirmation timeout bounds the submission and the wait together.
	ctx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		f.confirmTimeout,
	)
	defer cancel()
	reserve := func() {
		f.pending = append(f.pending, pendingTx{
			hash:      hash,
			inputs:    inputs,
			submitted: time.Now(),
		})
	}
	if err := f.backend.Submit(ctx, tx.bytes); err != nil {
		switch {
		case errors.Is(err, ErrNotReady):
			return "", notReady(err)
		case errors.Is(err, ErrSubmitOutcomeUnknown):
			// The node may hold the payment, so its inputs stay reserved.
			reserve()
			return "", &requestError{
				http.StatusGatewayTimeout,
				fmt.Sprintf(
					"payment %x was sent but its outcome is unknown: %v",
					hash,
					err,
				),
			}
		}
		return "", &requestError{
			http.StatusBadGateway,
			fmt.Sprintf("node rejected the payment: %v", err),
		}
	}
	if err := f.waitForPayment(ctx, hash); err != nil {
		reserve()
		return "", &requestError{
			http.StatusGatewayTimeout,
			fmt.Sprintf(
				"payment %x was submitted but is not yet in the ledger: %v",
				hash,
				err,
			),
		}
	}
	return hex.EncodeToString(hash[:]), nil
}

func cancelled(err error) error {
	return &requestError{
		http.StatusServiceUnavailable,
		fmt.Sprintf("request cancelled: %v", err),
	}
}

// changeIndex is the index of a payment's change output. Only the faucet key
// spends it, and the faucet spends only what a ledger query has shown, so it
// witnesses that the payment is in the ledger even after the recipient spends
// the payment output.
const changeIndex = 1

func notReady(err error) error {
	if errors.Is(err, ErrNotReady) {
		return &requestError{http.StatusServiceUnavailable, err.Error()}
	}
	return &requestError{http.StatusBadGateway, err.Error()}
}

func outpoint(hash [32]byte, index uint32) [36]byte {
	var key [36]byte
	copy(key[:32], hash[:])
	binary.BigEndian.PutUint32(key[32:], index)
	return key
}

// reconcilePending drops pending payments now in the ledger and returns the
// inputs the rest still spend. A payment still missing from the ledger after
// two wait periods is assumed dropped by the node, which frees its inputs.
func (f *Faucet) reconcilePending(
	ctx context.Context,
) (map[[36]byte]struct{}, error) {
	var kept []pendingTx
	excluded := map[[36]byte]struct{}{}
	for _, p := range f.pending {
		exists, err := f.backend.OutputExists(ctx, p.hash, changeIndex)
		if err != nil {
			return nil, notReady(err)
		}
		if exists {
			continue
		}
		if time.Since(p.submitted) > 2*f.confirmTimeout {
			continue
		}
		kept = append(kept, p)
		for _, in := range p.inputs {
			excluded[in] = struct{}{}
		}
	}
	f.pending = kept
	return excluded, nil
}

func (f *Faucet) waitForPayment(ctx context.Context, hash [32]byte) error {
	ticker := time.NewTicker(f.pollInterval)
	defer ticker.Stop()
	for {
		exists, err := f.backend.OutputExists(ctx, hash, changeIndex)
		if err == nil && exists {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

type builtTx struct {
	body  []byte
	bytes []byte
}

func newOutput(
	addr common.Address,
	lovelace uint64,
) babbage.BabbageTransactionOutput {
	out := babbage.BabbageTransactionOutput{OutputAddress: addr}
	out.OutputAmount.Amount = lovelace
	return out
}

// buildPayment selects the fewest largest inputs that cover the payment, the
// fee and a change output above the minimum UTxO value.
func (f *Faucet) buildPayment(
	pparams *conway.ConwayProtocolParameters,
	utxos []UTxO,
	payment babbage.BabbageTransactionOutput,
	lovelace uint64,
) (builtTx, [][36]byte, error) {
	minChange, err := conway.MinCoinTxOut(
		newOutput(f.address, 0), pparams,
	)
	if err != nil {
		return builtTx{}, nil, fmt.Errorf("computing minimum change: %w", err)
	}
	need, ok := addLovelace(lovelace, minChange)
	if !ok {
		return builtTx{}, nil, errInsufficientFunds
	}
	var total uint64
	for k := range utxos {
		if total, ok = addLovelace(total, utxos[k].Lovelace); !ok {
			break
		}
		selected := utxos[:k+1]
		if total < need {
			continue
		}
		tx, ok, err := f.buildWithFee(pparams, selected, payment, total)
		if err != nil {
			return builtTx{}, nil, err
		}
		if !ok {
			continue
		}
		inputs := make([][36]byte, 0, len(selected))
		for _, u := range selected {
			inputs = append(inputs, outpoint(u.TxHash, u.Index))
		}
		return tx, inputs, nil
	}
	return builtTx{}, nil, errInsufficientFunds
}

var errInsufficientFunds = &requestError{
	http.StatusUnprocessableEntity,
	"faucet has insufficient funds for this payment",
}

// addLovelace adds two coin amounts, reporting false on uint64 overflow.
func addLovelace(a, b uint64) (uint64, bool) {
	sum := a + b
	return sum, sum >= a
}

// buildWithFee finds the fee a signed transaction needs by fixed point, since
// the fee's own encoding is part of the size it pays for. ok is false when
// the inputs cannot cover payment, fee and the minimum change.
func (f *Faucet) buildWithFee(
	pparams *conway.ConwayProtocolParameters,
	selected []UTxO,
	payment babbage.BabbageTransactionOutput,
	total uint64,
) (builtTx, bool, error) {
	lovelace := payment.OutputAmount.Amount
	fee := uint64(pparams.MinFeeB)
	for range maxFeeIterations {
		spent, ok := addLovelace(lovelace, fee)
		if !ok || total < spent {
			return builtTx{}, false, nil
		}
		change := newOutput(f.address, total-spent)
		minChange, err := conway.MinCoinTxOut(change, pparams)
		if err != nil {
			return builtTx{}, false, err
		}
		tx, err := f.sign(
			selected,
			[]babbage.BabbageTransactionOutput{payment, change},
			fee,
		)
		if err != nil {
			return builtTx{}, false, err
		}
		var decoded conway.ConwayTransaction
		if err := decoded.UnmarshalCBOR(tx.bytes); err != nil {
			return builtTx{}, false, fmt.Errorf(
				"decoding built transaction: %w",
				err,
			)
		}
		required, err := conway.MinFeeTx(&decoded, pparams)
		if err != nil {
			return builtTx{}, false, fmt.Errorf("computing fee: %w", err)
		}
		// A fee above the requirement is accepted: near a CBOR width
		// boundary of the change, the requirement alternates between two
		// values and never equals the fee that produced it.
		if required <= fee {
			return tx, change.OutputAmount.Amount >= minChange, nil
		}
		fee = required
	}
	return builtTx{}, false, errors.New("transaction fee did not converge")
}

func (f *Faucet) sign(
	selected []UTxO,
	outputs []babbage.BabbageTransactionOutput,
	fee uint64,
) (builtTx, error) {
	inputs := make([]shelley.ShelleyTransactionInput, 0, len(selected))
	for _, u := range selected {
		inputs = append(inputs, shelley.ShelleyTransactionInput{
			TxId:        u.TxHash,
			OutputIndex: u.Index,
		})
	}
	body := conway.ConwayTransactionBody{
		TxInputs:  conway.NewConwayTransactionInputSet(inputs),
		TxOutputs: outputs,
		TxFee:     fee,
	}
	bodyCbor, err := cbor.Encode(&body)
	if err != nil {
		return builtTx{}, fmt.Errorf("encoding transaction body: %w", err)
	}
	bodyHash := blake2b.Sum256(bodyCbor)
	witness := common.VkeyWitness{
		Vkey:      f.key.Public().(ed25519.PublicKey),
		Signature: ed25519.Sign(f.key, bodyHash[:]),
	}
	signed, err := cbor.Encode([]any{
		cbor.RawMessage(bodyCbor),
		map[int]any{0: []common.VkeyWitness{witness}},
		true,
		nil,
	})
	if err != nil {
		return builtTx{}, fmt.Errorf("encoding transaction: %w", err)
	}
	return builtTx{body: bodyCbor, bytes: signed}, nil
}

type fundRequest struct {
	Address  string          `json:"address"`
	Lovelace json.RawMessage `json:"lovelace"`
}

// parseLovelace accepts a JSON integer or a decimal string.
func parseLovelace(raw json.RawMessage) (uint64, error) {
	text := strings.TrimSpace(string(raw))
	if text == "" || text == "null" {
		return 0, errors.New("lovelace is required")
	}
	if strings.HasPrefix(text, `"`) {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return 0, errors.New("lovelace is not a valid string")
		}
		text = s
	}
	if text == "" || strings.TrimLeft(text, "0123456789") != "" {
		return 0, errors.New("lovelace must be a non-negative integer")
	}
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, errors.New("lovelace is out of range")
	}
	return value, nil
}

// parseAddress accepts only payment addresses valid on the devnet network.
func parseAddress(text string) (common.Address, error) {
	addr, err := common.NewAddress(text)
	if err != nil {
		return common.Address{}, fmt.Errorf("invalid address: %w", err)
	}
	switch addr.Type() {
	case common.AddressTypeByron,
		common.AddressTypeNoneKey,
		common.AddressTypeNoneScript:
		return common.Address{}, errors.New("address is not a payment address")
	}
	if err := common.CheckAddressPointerInRange(addr); err != nil {
		return common.Address{}, fmt.Errorf("invalid address: %w", err)
	}
	if addr.NetworkId() != 0 {
		return common.Address{}, fmt.Errorf(
			"address is not valid for network magic %d", NetworkMagic,
		)
	}
	return addr, nil
}

// Handler returns the faucet's HTTP handler.
func (f *Faucet) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/fund", f.handleFund)
	return mux
}

func writeJSON(w http.ResponseWriter, status int, body map[string]string) {
	data, err := json.Marshal(body)
	if err != nil {
		status, data = http.StatusInternalServerError, []byte(
			`{"error":"encoding response"}`,
		)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(data, '\n'))
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func (f *Faucet) handleFund(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "use POST")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var req fundRequest
	if err := decoder.Decode(&req); err != nil {
		writeError(
			w,
			http.StatusBadRequest,
			"malformed request body: "+err.Error(),
		)
		return
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(
			w,
			http.StatusBadRequest,
			"malformed request body: trailing data",
		)
		return
	}
	addr, err := parseAddress(req.Address)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	lovelace, err := parseLovelace(req.Lovelace)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	hash, err := f.Fund(r.Context(), addr, lovelace)
	if err != nil {
		if reqErr, ok := errors.AsType[*requestError](err); ok {
			writeError(w, reqErr.status, reqErr.msg)
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"tx_hash": hash})
}

// Serve serves the faucet on listener until ctx is cancelled.
func (f *Faucet) Serve(ctx context.Context, listener net.Listener) error {
	server := &http.Server{
		Handler:           f.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			5*time.Second,
		)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
		}
	}()
	err := server.Serve(listener)
	cancel()
	<-done
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
