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

package devnetfaucet

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/btcsuite/btcd/btcutil/bech32"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/blake2b"
)

// fakeNode is a ledger that applies an accepted transaction after a delay,
// like a node that only shows a payment once a block contains it. It rejects
// any transaction that spends an input a pending transaction already spends,
// as the node's mempool does.
type fakeNode struct {
	t       *testing.T
	pparams *conway.ConwayProtocolParameters
	delay   time.Duration

	mu       sync.Mutex
	ledger   map[[36]byte]fakeOutput
	pending  map[[36]byte]struct{}
	notReady bool
	hold     int    // number of upcoming submissions never applied
	onSubmit func() // runs after a transaction is accepted
	submits  int
	spends   [][][36]byte

	// submitErr is returned after a transaction is accepted, as when the
	// node's reply is lost.
	submitErr error
	// submitNotReady fails a submission before it reaches the node.
	submitNotReady bool
	// dropPayment applies a transaction without its payment output, as when
	// the recipient spends it before the faucet looks.
	dropPayment bool
	// onUTxOs runs after UTxOs has taken its snapshot.
	onUTxOs func()
	// held applies the submissions that hold kept out of the ledger.
	held []func()
}

type fakeOutput struct {
	addr     common.Address
	lovelace uint64
}

func newFakeNode(t *testing.T) *fakeNode {
	t.Helper()
	return &fakeNode{
		t: t,
		pparams: &conway.ConwayProtocolParameters{
			MinFeeA:        44,
			MinFeeB:        155381,
			AdaPerUtxoByte: 4310,
		},
		delay:   5 * time.Millisecond,
		ledger:  map[[36]byte]fakeOutput{},
		pending: map[[36]byte]struct{}{},
	}
}

func (n *fakeNode) fund(addr common.Address, lovelace uint64, seed byte) [36]byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	var hash [32]byte
	hash[0] = seed
	key := outpoint(hash, 0)
	n.ledger[key] = fakeOutput{addr: addr, lovelace: lovelace}
	return key
}

func (n *fakeNode) ProtocolParameters(context.Context) (*conway.ConwayProtocolParameters, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.notReady {
		return nil, fmt.Errorf("%w: starting", ErrNotReady)
	}
	return n.pparams, nil
}

func (n *fakeNode) UTxOs(_ context.Context, addr common.Address) ([]UTxO, error) {
	n.mu.Lock()
	hook := n.onUTxOs
	defer func() {
		if hook != nil {
			hook()
		}
	}()
	defer n.mu.Unlock()
	var out []UTxO
	for key, o := range n.ledger {
		if o.addr.String() != addr.String() {
			continue
		}
		var u UTxO
		copy(u.TxHash[:], key[:32])
		u.Index = uint32(key[32])<<24 | uint32(key[33])<<16 | uint32(key[34])<<8 | uint32(key[35])
		u.Lovelace = o.lovelace
		out = append(out, u)
	}
	return out, nil
}

func (n *fakeNode) OutputExists(_ context.Context, hash [32]byte, index uint32) (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	_, ok := n.ledger[outpoint(hash, index)]
	return ok, nil
}

func (n *fakeNode) Submit(_ context.Context, raw []byte) error {
	n.mu.Lock()
	notReady := n.submitNotReady
	n.mu.Unlock()
	if notReady {
		return fmt.Errorf("%w: dial failed", ErrNotReady)
	}
	var tx conway.ConwayTransaction
	if err := tx.UnmarshalCBOR(raw); err != nil {
		return err
	}
	// The signature must verify against the body hash and the key whose
	// address owns every input.
	witnesses := tx.WitnessSet.Vkey()
	if len(witnesses) != 1 {
		return errors.New("expected one vkey witness")
	}
	if !ed25519.Verify(witnesses[0].Vkey, hashBytes(tx.Hash()), witnesses[0].Signature) {
		return errors.New("bad signature")
	}
	required, err := conway.MinFeeTx(&tx, n.pparams)
	if err != nil {
		return err
	}
	if tx.Fee().Uint64() < required {
		return fmt.Errorf("fee %d below minimum %d", tx.Fee(), required)
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	n.submits++
	var in, outSum uint64
	var spent [][36]byte
	for _, input := range tx.Inputs() {
		key := outpoint(input.Id(), input.Index())
		o, ok := n.ledger[key]
		if !ok {
			return errors.New("input not in ledger")
		}
		if _, dup := n.pending[key]; dup {
			return errors.New("input already spent by a pending transaction")
		}
		wantKey := common.Blake2b224Hash(witnesses[0].Vkey)
		if o.addr.PaymentKeyHash() != wantKey {
			return errors.New("input not owned by the witness key")
		}
		in += o.lovelace
		spent = append(spent, key)
	}
	var created []fakeOutput
	for _, o := range tx.Outputs() {
		outSum += o.Amount().Uint64()
		created = append(created, fakeOutput{addr: o.Address(), lovelace: o.Amount().Uint64()})
		minimum, err := conway.MinCoinTxOut(o, n.pparams)
		if err != nil || o.Amount().Uint64() < minimum {
			return errors.New("output below minimum UTxO value")
		}
	}
	if in != outSum+tx.Fee().Uint64() {
		return fmt.Errorf("value not preserved: in %d out %d fee %d", in, outSum, tx.Fee())
	}
	n.spends = append(n.spends, spent)
	if n.onSubmit != nil {
		defer n.onSubmit()
	}
	for _, key := range spent {
		n.pending[key] = struct{}{}
	}
	txHash := tx.Hash()
	dropPayment := n.dropPayment
	apply := func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		for _, key := range spent {
			delete(n.ledger, key)
			delete(n.pending, key)
		}
		for i, o := range created {
			if i == 0 && dropPayment {
				continue
			}
			n.ledger[outpoint(txHash, uint32(i))] = o //nolint:gosec
		}
	}
	if n.hold > 0 {
		n.hold--
		n.held = append(n.held, apply)
		return n.submitErr
	}
	time.AfterFunc(n.delay, apply)
	return n.submitErr
}

// applyHeld applies the submissions that hold kept out of the ledger.
func (n *fakeNode) applyHeld() {
	n.mu.Lock()
	held := n.held
	n.held = nil
	n.mu.Unlock()
	for _, apply := range held {
		apply()
	}
}

func hashBytes(h common.Blake2b256) []byte { return h.Bytes() }

func newTestFaucet(t *testing.T, node *fakeNode) *Faucet {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"faucet.skey", "faucet.vkey"} {
		data, err := os.ReadFile(filepath.Join("..", "devnetkeys", "keys", name))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), data, 0o600))
	}
	f, err := New(Config{
		Backend:        node,
		KeysDir:        dir,
		ConfirmTimeout: 5 * time.Second,
		PollInterval:   time.Millisecond,
	})
	require.NoError(t, err)
	return f
}

func testAddress(t *testing.T, kind uint8, network uint8, seed byte) common.Address {
	t.Helper()
	hash := blake2b.Sum256([]byte{seed})
	payment, stake := hash[:28], []byte(nil)
	if kind == common.AddressTypeNoneKey {
		payment, stake = nil, hash[:28]
	}
	addr, err := common.NewAddressFromParts(kind, network, payment, stake)
	require.NoError(t, err)
	return addr
}

func postFund(t *testing.T, h http.Handler, body string) (int, map[string]string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/fund", strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var decoded map[string]string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &decoded), rec.Body.String())
	return rec.Code, decoded
}

func fundBody(addr common.Address, lovelace string) string {
	return fmt.Sprintf(`{"address":%q,"lovelace":%s}`, addr.String(), lovelace)
}

func TestFundSequentialRequestsChainThroughChange(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	genesis := node.fund(f.address, 900_000_000_000, 1)
	h := f.Handler()
	alice := testAddress(t, common.AddressTypeKeyNone, 0, 10)
	bob := testAddress(t, common.AddressTypeKeyNone, 0, 11)

	status, first := postFund(t, h, fundBody(alice, `5000000`))
	require.Equal(t, http.StatusOK, status, first)
	require.Len(t, first["tx_hash"], 64)
	// The ledger already holds the payment when the response is written.
	outputs, err := node.UTxOs(t.Context(), alice)
	require.NoError(t, err)
	require.Len(t, outputs, 1)
	require.Equal(t, uint64(5_000_000), outputs[0].Lovelace)
	require.Equal(t, first["tx_hash"], hex.EncodeToString(outputs[0].TxHash[:]))

	// Decimal strings are accepted as well as integers.
	status, second := postFund(t, h, fundBody(bob, `"7000000"`))
	require.Equal(t, http.StatusOK, status, second)
	require.NotEqual(t, first["tx_hash"], second["tx_hash"])

	node.mu.Lock()
	defer node.mu.Unlock()
	require.Len(t, node.spends, 2)
	require.Equal(t, [][36]byte{genesis}, node.spends[0])
	firstHash, err := hex.DecodeString(first["tx_hash"])
	require.NoError(t, err)
	var h32 [32]byte
	copy(h32[:], firstHash)
	require.Equal(t, [][36]byte{outpoint(h32, 1)}, node.spends[1], "second payment spends the first one's change")
}

func TestFundConcurrentRequestsAllSucceed(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	node.fund(f.address, 900_000_000_000, 1)
	h := f.Handler()

	const requests = 4
	hashes := make(chan string, requests)
	errs := make(chan error, requests)
	var wg sync.WaitGroup
	for i := range requests {
		wg.Go(func() {
			to := testAddress(t, common.AddressTypeKeyNone, 0, byte(20+i))
			req := httptest.NewRequest(http.MethodPost, "/fund",
				strings.NewReader(fundBody(to, `3000000`)))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			var body map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				errs <- err
				return
			}
			if rec.Code != http.StatusOK {
				errs <- fmt.Errorf("status %d: %v", rec.Code, body)
				return
			}
			hashes <- body["tx_hash"]
		})
	}
	wg.Wait()
	close(hashes)
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	seen := map[string]struct{}{}
	for hash := range hashes {
		seen[hash] = struct{}{}
	}
	require.Len(t, seen, requests)
}

func TestFundSkipsInputsOfUnconfirmedPayment(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	f.confirmTimeout = 50 * time.Millisecond
	first := node.fund(f.address, 500_000_000, 1)
	second := node.fund(f.address, 400_000_000, 2)
	node.hold = 1
	h := f.Handler()
	to := testAddress(t, common.AddressTypeKeyNone, 0, 30)

	status, body := postFund(t, h, fundBody(to, `3000000`))
	require.Equal(t, http.StatusGatewayTimeout, status, body)
	// The largest UTxO is still held by the unconfirmed payment.
	status, body = postFund(t, h, fundBody(to, `3000000`))
	require.Equal(t, http.StatusOK, status, body)

	node.mu.Lock()
	defer node.mu.Unlock()
	require.Equal(t, [][][36]byte{{first}, {second}}, node.spends)
}

func TestFundRejectsInvalidRequests(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	node.fund(f.address, 900_000_000_000, 1)
	h := f.Handler()
	good := testAddress(t, common.AddressTypeKeyNone, 0, 40)
	mainnet := testAddress(t, common.AddressTypeKeyNone, 1, 41)
	stake := testAddress(t, common.AddressTypeNoneKey, 0, 42)

	tests := []struct {
		name string
		body string
		want string
	}{
		{"not json", `nope`, "malformed"},
		{"unknown field", `{"address":"x","lovelace":1,"extra":true}`, "malformed"},
		{"trailing data", fundBody(good, `5000000`) + `{}`, "malformed"},
		{"bad address", `{"address":"addr_test1nonsense","lovelace":5000000}`, "invalid address"},
		{"mainnet address", fundBody(mainnet, `5000000`), "network magic 42"},
		{"stake address", fundBody(stake, `5000000`), "not a payment address"},
		{"missing lovelace", fmt.Sprintf(`{"address":%q}`, good.String()), "lovelace"},
		{"negative lovelace", fundBody(good, `-5`), "lovelace"},
		{"fractional lovelace", fundBody(good, `5000000.5`), "lovelace"},
		{"exponent lovelace", fundBody(good, `5e6`), "lovelace"},
		{"text lovelace", fundBody(good, `"abc"`), "lovelace"},
		{"overflowing lovelace", fundBody(good, `18446744073709551616`), "out of range"},
		{"below minimum UTxO", fundBody(good, `500000`), "minimum UTxO"},
		{"trailing brace", fundBody(good, `5000000`) + "}", "trailing data"},
		{"trailing bracket", fundBody(good, `5000000`) + "]", "trailing data"},
		{
			"pointer out of range",
			fmt.Sprintf(`{"address":%q,"lovelace":5000000}`, outOfRangePointer(t)),
			"pointer",
		},
	}
	// The group returns only after its parallel subtests finish, so the
	// submission count below covers every request.
	t.Run("requests", func(t *testing.T) {
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()
				status, body := postFund(t, h, tt.body)
				require.Equal(t, http.StatusBadRequest, status, body)
				require.Contains(t, body["error"], tt.want)
			})
		}
	})
	node.mu.Lock()
	defer node.mu.Unlock()
	require.Zero(t, node.submits)
}

func TestFundMethodsAndRouting(t *testing.T) {
	t.Parallel()
	f := newTestFaucet(t, newFakeNode(t))
	h := f.Handler()
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete, http.MethodHead} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, "/fund", nil))
		require.Equal(t, http.StatusMethodNotAllowed, rec.Code, method)
		require.Equal(t, http.MethodPost, rec.Header().Get("Allow"))
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/other", bytes.NewReader(nil)))
	require.Equal(t, http.StatusNotFound, rec.Code)
}

func TestFundReportsNodeNotReady(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	node.fund(f.address, 900_000_000_000, 1)
	node.notReady = true
	to := testAddress(t, common.AddressTypeKeyNone, 0, 50)

	status, body := postFund(t, f.Handler(), fundBody(to, `5000000`))
	require.Equal(t, http.StatusServiceUnavailable, status, body)
	require.Contains(t, body["error"], "not ready")
	// Malformed requests are still answered without the node.
	status, _ = postFund(t, f.Handler(), `nope`)
	require.Equal(t, http.StatusBadRequest, status)
}

func TestFundReportsInsufficientFunds(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	node.fund(f.address, 10_000_000, 1)
	to := testAddress(t, common.AddressTypeKeyNone, 0, 60)

	status, body := postFund(t, f.Handler(), fundBody(to, `9900000`))
	require.Equal(t, http.StatusUnprocessableEntity, status, body)
}

func TestFundRejectsAmountsThatOverflow(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	node.fund(f.address, 900_000_000_000, 1)
	to := testAddress(t, common.AddressTypeKeyNone, 0, 70)

	for _, lovelace := range []uint64{math.MaxUint64, math.MaxUint64 - 1_000_000} {
		status, body := postFund(t, f.Handler(), fundBody(to, strconv.FormatUint(lovelace, 10)))
		require.Equal(t, http.StatusUnprocessableEntity, status, body)
	}
	node.mu.Lock()
	defer node.mu.Unlock()
	require.Zero(t, node.submits)
}

func TestFundKeepsChangeAboveMinimumAfterFee(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	// Enough for the payment and a minimum change output, but not once the
	// fee is also taken out of the change.
	node.fund(f.address, 5_000_000+1_000_000, 1)
	to := testAddress(t, common.AddressTypeKeyNone, 0, 71)

	status, body := postFund(t, f.Handler(), fundBody(to, `5000000`))
	require.Equal(t, http.StatusUnprocessableEntity, status, body)
	node.mu.Lock()
	defer node.mu.Unlock()
	require.Zero(t, node.submits)
}

func TestFundDoesNotSpendForACancelledRequest(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	node.fund(f.address, 900_000_000_000, 1)
	to := testAddress(t, common.AddressTypeKeyNone, 0, 72)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/fund",
		strings.NewReader(fundBody(to, `5000000`)))
	rec := httptest.NewRecorder()
	f.Handler().ServeHTTP(rec, req)
	require.NotEqual(t, http.StatusOK, rec.Code)
	node.mu.Lock()
	defer node.mu.Unlock()
	require.Zero(t, node.submits)
}

func TestFundConfirmsPaymentWhoseClientLeft(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	node.fund(f.address, 900_000_000_000, 1)
	node.delay = 100 * time.Millisecond
	to := testAddress(t, common.AddressTypeKeyNone, 0, 73)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	node.onSubmit = cancel
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/fund",
		strings.NewReader(fundBody(to, `5000000`)))
	rec := httptest.NewRecorder()
	f.Handler().ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	// The departed client's payment is in the ledger, so its change funds
	// the next request.
	node.mu.Lock()
	node.onSubmit = nil
	node.mu.Unlock()
	status, body := postFund(t, f.Handler(), fundBody(to, `5000000`))
	require.Equal(t, http.StatusOK, status, body)
}

// outOfRangePointer returns a test-network pointer address whose transaction
// index, 65536, is wider than a ledger pointer allows.
func outOfRangePointer(t *testing.T) string {
	t.Helper()
	raw := []byte{common.AddressTypeKeyPointer << 4}
	raw = append(raw, bytes.Repeat([]byte{0x11}, 28)...)
	// Slot 0, transaction index 65536 as a base-128 varint, certificate 0.
	raw = append(raw, 0x00, 0x84, 0x80, 0x00, 0x00)
	data, err := bech32.ConvertBits(raw, 8, 5, true)
	require.NoError(t, err)
	encoded, err := bech32.Encode("addr_test", data)
	require.NoError(t, err)
	_, err = common.NewAddress(encoded)
	require.NoError(
		t,
		err,
		"the decoder accepts the address; the faucet must not",
	)
	return encoded
}

func TestFundAcceptsAFeeAboveTheRequiredFee(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	to := testAddress(t, common.AddressTypeKeyNone, 0, 80)
	const lovelace = 5_000_000
	payment := newOutput(to, lovelace)
	const wide = uint64(1) << 32 // change at or above this encodes 4 bytes wider
	// The fee of a transaction whose change encodes narrow.
	tx, _, err := f.buildPayment(
		node.pparams,
		[]UTxO{{Lovelace: lovelace + wide - 1_000_000}},
		payment,
		lovelace,
	)
	require.NoError(t, err)
	var decoded conway.ConwayTransaction
	require.NoError(t, decoded.UnmarshalCBOR(tx.bytes))
	narrowFee := decoded.Fee().Uint64()
	// Within one wide-encoding fee step of the boundary, the narrow fee
	// leaves wide change and the wide fee leaves narrow change.
	for d := range uint64(200) {
		total := lovelace + narrowFee + wide + d
		_, _, err := f.buildPayment(
			node.pparams,
			[]UTxO{{Lovelace: total}},
			payment,
			lovelace,
		)
		require.NoError(t, err, "total %d", total)
	}
}

func TestFundConfirmsAPaymentWhoseOutputWasSpent(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	f.confirmTimeout = time.Second
	node.fund(f.address, 900_000_000_000, 1)
	node.dropPayment = true
	to := testAddress(t, common.AddressTypeKeyNone, 0, 81)

	status, body := postFund(t, f.Handler(), fundBody(to, `5000000`))
	require.Equal(t, http.StatusOK, status, body)
}

func TestFundReconcilesPendingBeforeReadingUTxOs(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	f.confirmTimeout = 50 * time.Millisecond
	node.fund(f.address, 900_000_000_000, 1)
	node.fund(f.address, 100_000_000_000, 2)
	to := testAddress(t, common.AddressTypeKeyNone, 0, 82)

	// The first payment spends the larger output and is not applied in time.
	node.hold = 1
	status, body := postFund(t, f.Handler(), fundBody(to, `5000000`))
	require.Equal(t, http.StatusGatewayTimeout, status, body)

	// It is applied right after the next request reads the faucet's UTxOs,
	// so that snapshot still lists the output it spent.
	var once sync.Once
	node.mu.Lock()
	node.onUTxOs = func() { once.Do(node.applyHeld) }
	node.mu.Unlock()
	status, body = postFund(t, f.Handler(), fundBody(to, `5000000`))
	require.Equal(t, http.StatusOK, status, body)
}

func TestFundReservesInputsWhenTheSubmissionOutcomeIsUnknown(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	f.confirmTimeout = 50 * time.Millisecond
	node.fund(f.address, 900_000_000_000, 1)
	node.fund(f.address, 100_000_000_000, 2)
	to := testAddress(t, common.AddressTypeKeyNone, 0, 83)

	// The node admits the payment but its reply is lost.
	node.hold = 1
	node.submitErr = fmt.Errorf(
		"%w: connection closed",
		ErrSubmitOutcomeUnknown,
	)
	status, body := postFund(t, f.Handler(), fundBody(to, `5000000`))
	require.Equal(t, http.StatusGatewayTimeout, status, body)
	require.Contains(t, body["error"], "outcome")

	node.mu.Lock()
	node.submitErr = nil
	node.mu.Unlock()
	status, body = postFund(t, f.Handler(), fundBody(to, `5000000`))
	require.Equal(t, http.StatusOK, status, body)
}

func TestFundReportsASubmissionThatNeverReachedTheNode(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	node.fund(f.address, 900_000_000_000, 1)
	node.submitNotReady = true
	to := testAddress(t, common.AddressTypeKeyNone, 0, 84)

	status, body := postFund(t, f.Handler(), fundBody(to, `5000000`))
	require.Equal(t, http.StatusServiceUnavailable, status, body)
}

func TestFundLetsACancelledRequestLeaveTheQueue(t *testing.T) {
	t.Parallel()
	node := newFakeNode(t)
	f := newTestFaucet(t, node)
	node.fund(f.address, 900_000_000_000, 1)
	to := testAddress(t, common.AddressTypeKeyNone, 0, 85)

	release := make(chan struct{})
	submitted := make(chan struct{})
	node.onSubmit = func() {
		close(submitted)
		<-release
	}
	first := make(chan error, 1)
	go func() {
		_, err := f.Fund(t.Context(), to, 5_000_000)
		first <- err
	}()
	<-submitted
	defer func() {
		close(release)
		require.NoError(t, <-first)
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := f.Fund(ctx, to, 5_000_000)
		done <- err
	}()
	select {
	case err := <-done:
		reqErr, ok := errors.AsType[*requestError](err)
		require.True(t, ok, "%v", err)
		require.Equal(t, http.StatusServiceUnavailable, reqErr.status)
	case <-time.After(2 * time.Second):
		t.Fatal("a cancelled request stayed queued behind the active payment")
	}
}
