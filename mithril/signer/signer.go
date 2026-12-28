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

// Package signer runs a Mithril signer for a Cardano stake pool. It reuses the
// pool's KES key and operational certificate, registers an STM verification
// key with the aggregator each epoch and submits individual signatures of the
// signed entities the aggregator opens: the Mithril stake distribution, the
// Cardano stake distribution, the Cardano database and the Cardano
// transactions.
package signer

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/bursa"
	"github.com/blinklabs-io/dingo/keystore"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/mithril"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	defaultPollInterval = time.Minute
	defaultMinBackoff   = 5 * time.Second
	defaultMaxBackoff   = 5 * time.Minute
)

// ErrSlotUnavailable is wrapped by Config.Slot when the node cannot yet place
// the wall clock on the chain, for example while the ledger is still catching
// up. Loading defers the KES period check in that case instead of failing.
var ErrSlotUnavailable = errors.New("current slot unavailable")

// Config configures a Signer.
type Config struct {
	// KESKeyPath, OperationalCertPath and ColdVKeyPath are the pool's key
	// material, in cardano-cli format.
	KESKeyPath          string
	OperationalCertPath string
	ColdVKeyPath        string
	// STMKeyPath holds the signer's BLS key. It is created on first use.
	STMKeyPath string
	// Genesis supplies the KES period length and lifetime.
	Genesis *shelley.ShelleyGenesis
	// Client talks to the aggregator.
	Client *mithril.Client
	// Slot returns the wall-clock slot.
	Slot func() (uint64, error)
	// Ledger supplies the highest operational certificate counter seen on
	// chain for the pool.
	Ledger forging.LedgerView
	// PoolStakes returns pools' leader-election stake in an epoch from the
	// node's own ledger. The aggregator's published stakes are checked
	// against it, never taken on trust.
	PoolStakes func(epoch uint64, pools []lcommon.PoolKeyHash) ([]uint64, error)
	// ImmutableDir returns the node's local ImmutableDB directory, and false
	// when it keeps none. The Cardano database is signed only with one.
	ImmutableDir func() (string, bool)
	// StakeDistribution returns every pool's leader-election stake in epoch.
	StakeDistribution func(epoch uint64) (map[lcommon.PoolKeyHash]uint64, error)
	// ChainTip returns the epoch and block number of the node's ledger tip.
	ChainTip func() (epoch, block uint64, err error)
	// TransactionsRoot returns the root that certifies the transactions of
	// the blocks up to latestBlock.
	TransactionsRoot func(ctx context.Context, latestBlock uint64) (string, error)
	Logger           *slog.Logger
	PromRegistry     prometheus.Registerer
	// PollInterval is the wait after a successful round; MinBackoff and
	// MaxBackoff bound the exponential wait after a failed one. Zero selects
	// a default.
	PollInterval time.Duration
	MinBackoff   time.Duration
	MaxBackoff   time.Duration
}

// Signer registers with a Mithril aggregator and signs its rounds.
type Signer struct {
	cfg     Config
	creds   *forging.PoolCredentials
	opCert  *forging.OpCert
	stmKey  *mithril.STMSigningKey
	stmVK   *mithril.STMVerificationKey
	partyID string

	// snarkKey is the Jubjub key, created on the first registration because
	// every registration carries the SNARK key.
	snarkMu  sync.Mutex
	snarkKey *mithril.SnarkSigningKey
	metrics  *metrics

	// lagrangeEra is the era the current round found the aggregator in. It
	// is zero, the Pythagoras behaviour, until a round has read the era.
	lagrangeEra atomic.Bool

	progress *roundProgress
	// immutables caches the digests behind the Cardano database roots.
	immutables mithril.ImmutableDigester
}

// New loads the pool's key material and the signer's STM key and checks them:
// the operational certificate must be valid and name the loaded cold and KES
// keys, its KES period must be current, and its counter must not be behind
// the chain's.
func New(cfg Config) (*Signer, error) {
	return newSigner(cfg, nil)
}

func newSigner(cfg Config, progress *roundProgress) (*Signer, error) {
	switch {
	case cfg.Client == nil:
		return nil, errors.New("aggregator client is required")
	case cfg.Genesis == nil:
		return nil, errors.New("shelley genesis is required")
	case cfg.Slot == nil:
		return nil, errors.New("slot source is required")
	case cfg.Ledger == nil:
		return nil, errors.New("ledger view is required")
	case cfg.PoolStakes == nil:
		return nil, errors.New("ledger stake source is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = defaultMinBackoff
	}
	if cfg.MaxBackoff < cfg.MinBackoff {
		cfg.MaxBackoff = max(defaultMaxBackoff, cfg.MinBackoff)
	}
	if progress == nil {
		progress = &roundProgress{}
	}

	creds, opCert, err := loadPoolCredentials(cfg)
	if err != nil {
		return nil, err
	}
	stmKey, err := loadOrCreateSTMKey(cfg.STMKeyPath)
	if err != nil {
		return nil, err
	}
	stmVK, err := stmKey.VerificationKey()
	if err != nil {
		return nil, fmt.Errorf("derive STM verification key: %w", err)
	}
	m, err := newMetrics(cfg.PromRegistry)
	if err != nil {
		return nil, err
	}
	s := &Signer{
		cfg:      cfg,
		creds:    creds,
		opCert:   opCert,
		stmKey:   stmKey,
		stmVK:    stmVK,
		partyID:  creds.GetPoolID().String(),
		metrics:  m,
		progress: progress,
	}
	if err := s.validateCredentials(); err != nil {
		return nil, err
	}
	return s, nil
}

// loadPoolCredentials reads the pool's KES key, operational certificate and
// cold key from their files and checks that they belong together.
func loadPoolCredentials(
	cfg Config,
) (*forging.PoolCredentials, *forging.OpCert, error) {
	creds := forging.NewPoolCredentials()
	if err := creds.LoadKESFromFiles(
		cfg.KESKeyPath,
		cfg.OperationalCertPath,
	); err != nil {
		return nil, nil, err
	}
	if err := creds.ValidateOpCert(); err != nil {
		return nil, nil, fmt.Errorf(
			"validate operational certificate: %w", err,
		)
	}
	opCert := creds.GetOpCert()
	if opCert == nil {
		return nil, nil, errors.New("operational certificate not loaded")
	}
	coldKey, err := bursa.LoadKeyFromFile(cfg.ColdVKeyPath)
	if err != nil {
		return nil, nil, fmt.Errorf("load cold verification key: %w", err)
	}
	if !bytes.Equal(coldKey.VKey, opCert.ColdVKey) {
		return nil, nil, errors.New(
			"cold verification key does not match the operational certificate",
		)
	}
	return creds, opCert, nil
}

// reloadCredentials re-reads the pool's key files, so an operator's KES key
// and operational certificate rotation takes effect without a restart. The
// reloaded credentials must belong to the same pool and pass the ledger's
// counter check; otherwise the reload fails and nothing is replaced.
func (s *Signer) reloadCredentials() error {
	creds, opCert, err := loadPoolCredentials(s.cfg)
	if err != nil {
		return fmt.Errorf("reload pool credentials: %w", err)
	}
	if id := creds.GetPoolID().String(); id != s.partyID {
		return fmt.Errorf(
			"reload pool credentials: pool %s, signer registered as %s",
			id, s.partyID,
		)
	}
	if _, _, err := creds.ValidateAgainstLedger(s.cfg.Ledger); err != nil {
		return fmt.Errorf(
			"reload pool credentials: validate against ledger: %w", err,
		)
	}
	s.creds, s.opCert = creds, opCert
	return nil
}

// snarkSigningKey returns the signer's Jubjub key, creating and persisting it
// beside the STM key on first use.
func (s *Signer) snarkSigningKey() (*mithril.SnarkSigningKey, error) {
	s.snarkMu.Lock()
	defer s.snarkMu.Unlock()
	if s.snarkKey != nil {
		return s.snarkKey, nil
	}
	key, err := loadOrCreateSnarkKey(snarkKeyPath(s.cfg.STMKeyPath))
	if err != nil {
		return nil, err
	}
	s.snarkKey = key
	return key, nil
}

// PartyID returns the signer's identity on the aggregator, its pool ID.
func (s *Signer) PartyID() string {
	return s.partyID
}

// validateCredentials checks the operational certificate against the current
// KES period and the chain's counter. When the node cannot yet place the wall
// clock the period check is deferred to the first registration.
func (s *Signer) validateCredentials() error {
	slot, err := s.cfg.Slot()
	switch {
	case errors.Is(err, ErrSlotUnavailable):
		if _, _, err := s.creds.ValidateAgainstLedger(s.cfg.Ledger); err != nil {
			return fmt.Errorf("validate against ledger: %w", err)
		}
		s.cfg.Logger.Warn(
			"mithril signer: KES period check deferred until the current slot is known",
			"component",
			"mithril-signer",
			"error",
			err,
		)
		return nil
	case err != nil:
		return fmt.Errorf("compute current slot: %w", err)
	}
	if err := s.creds.ValidateKESPeriod(s.cfg.Genesis, slot); err != nil {
		return fmt.Errorf("validate KES period: %w", err)
	}
	if _, _, err := s.creds.ValidateAgainstLedger(s.cfg.Ledger); err != nil {
		return fmt.Errorf("validate against ledger: %w", err)
	}
	return nil
}

// Run registers and signs each epoch until ctx is cancelled. A failed round
// is retried with exponential backoff; Run returns nil on cancellation.
func (s *Signer) Run(ctx context.Context) error {
	var wait time.Duration
	backoff := s.cfg.MinBackoff
	for {
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		s.metrics.rounds.Inc()
		err := s.round(ctx)
		// A round that fails because ctx was cancelled is a stop, not an
		// error.
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		if err == nil {
			backoff = s.cfg.MinBackoff
			wait = s.cfg.PollInterval
			continue
		}
		s.metrics.errors.Inc()
		s.cfg.Logger.Error(
			"mithril signer round failed",
			"component", "mithril-signer",
			"error", err,
			"retry_in", backoff,
		)
		wait = backoff
		backoff = min(backoff*2, s.cfg.MaxBackoff)
	}
}

// epochMark records the last epoch an action completed for.
type epochMark struct {
	epoch uint64
	set   bool
}

type roundProgress struct {
	mu         sync.Mutex
	registered epochMark
	// idle is the epoch the signer turned out not to be registered to sign
	// in.
	idle epochMark
	// signed maps each entity type to the last beacon it needs no further
	// attempt for.
	signed map[string]string
}

func (p *roundProgress) isRegistered(epoch uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.registered.is(epoch)
}

func (p *roundProgress) markRegistered(epoch uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.registered.mark(epoch)
}

func (p *roundProgress) isIdle(epoch uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.idle.is(epoch)
}

func (p *roundProgress) markIdle(epoch uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.idle.mark(epoch)
}

func (p *roundProgress) isSigned(kind, beacon string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.signed[kind] == beacon
}

func (p *roundProgress) markSigned(kind, beacon string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.signed == nil {
		p.signed = map[string]string{}
	}
	p.signed[kind] = beacon
}

func (m *epochMark) is(epoch uint64) bool { return m.set && m.epoch == epoch }

func (m *epochMark) mark(epoch uint64) { m.epoch, m.set = epoch, true }

// snarkKeyPath is where the signer's Jubjub key lives, beside the STM key.
func snarkKeyPath(stmKeyPath string) string { return stmKeyPath + ".snark" }

// loadOrCreateSTMKey reads the hex-encoded STM signing key at path, creating
// it with owner-only permissions when absent.
func loadOrCreateSTMKey(path string) (*mithril.STMSigningKey, error) {
	return loadOrCreateKey(
		path, "STM key",
		mithril.STMSigningKeyFromBytes,
		mithril.NewSTMSigningKey,
		(*mithril.STMSigningKey).Bytes,
	)
}

// loadOrCreateSnarkKey reads the hex-encoded Jubjub signing key at path,
// creating it with owner-only permissions when absent.
func loadOrCreateSnarkKey(path string) (*mithril.SnarkSigningKey, error) {
	return loadOrCreateKey(
		path, "SNARK key",
		mithril.SnarkSigningKeyFromBytes,
		mithril.NewSnarkSigningKey,
		(*mithril.SnarkSigningKey).Bytes,
	)
}

func loadOrCreateKey[K any](
	path, label string,
	decode func([]byte) (*K, error),
	generate func() (*K, error),
	encode func(*K) []byte,
) (*K, error) {
	f, err := keystore.OpenRegularFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return createKey(path, label, generate, encode)
	case err != nil:
		return nil, fmt.Errorf("open %s: %w", label, err)
	}
	defer f.Close() //nolint:errcheck // read-only handle
	if err := keystore.CheckOpenFilePermissions(f); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(f, 1024))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", label, err)
	}
	raw, err := hex.DecodeString(strings.TrimSpace(string(data)))
	if err != nil {
		return nil, fmt.Errorf("decode %s %q: %w", label, path, err)
	}
	return decode(raw)
}

func createKey[K any](
	path, label string,
	generate func() (*K, error),
	encode func(*K) []byte,
) (*K, error) {
	key, err := generate()
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile( // #nosec G304 -- operator-configured key path
		path,
		os.O_WRONLY|os.O_CREATE|os.O_EXCL,
		0o600,
	)
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", label, err)
	}
	_, err = f.WriteString(hex.EncodeToString(encode(key)) + "\n")
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(path)
		return nil, fmt.Errorf("write %s: %w", label, err)
	}
	return key, nil
}
