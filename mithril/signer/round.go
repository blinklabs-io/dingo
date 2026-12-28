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

package signer

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strconv"

	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/mithril"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

var (
	errRegistrationWindowClosed = errors.New(
		"signer registration window closed",
	)
	errStakeMismatch = errors.New(
		"aggregator stake disagrees with the ledger",
	)
)

// round brings the signer up to date with the aggregator's current epoch: it
// registers once per epoch and signs each open round once.
func (s *Signer) round(ctx context.Context) error {
	settings, err := s.cfg.Client.GetEpochSettings(ctx)
	if err != nil {
		return err
	}
	epoch := settings.Epoch
	// A failed registration is for the next epoch's signing; it must not
	// keep the signer from signing this one.
	var registerErr error
	if !s.progress.isRegistered(epoch) {
		switch err := s.register(ctx, epoch); {
		case err == nil:
			s.progress.markRegistered(epoch)
		case errors.Is(err, errRegistrationWindowClosed):
			s.cfg.Logger.Warn(
				"mithril signer registration window closed",
				"component", "mithril-signer",
				"epoch", epoch,
			)
			s.progress.markRegistered(epoch)
		default:
			registerErr = err
		}
	}
	if s.progress.isIdle(epoch) {
		return registerErr
	}
	entities, entityErr := s.pendingEntities(ctx, epoch)
	errs := []error{registerErr, entityErr}
	if len(entities) == 0 {
		return errors.Join(errs...)
	}
	// Only signing depends on the era; registration is the same in every
	// one, so a status the aggregator cannot serve leaves it unaffected.
	lagrange, err := s.lagrange(ctx)
	if err != nil {
		return errors.Join(append(errs, err)...)
	}
	s.lagrangeEra.Store(lagrange)
	session, idle, err := s.signingSession(ctx, settings)
	if idle {
		s.progress.markIdle(epoch)
	}
	if session == nil {
		return errors.Join(append(errs, err)...)
	}
	for _, entity := range entities {
		done, err := s.sign(ctx, session, entity)
		switch {
		case errors.Is(err, mithril.ErrBackfillInProgress),
			errors.Is(err, mithril.ErrSignedDataUnavailable):
			// Neither is a failed round: the next one tries again.
			s.cfg.Logger.Info(
				"mithril signer cannot sign yet",
				"component", "mithril-signer",
				"entity_type", entity.kind,
				"epoch", epoch,
				"reason", err,
			)
		case err != nil:
			errs = append(errs, fmt.Errorf("sign %s: %w", entity.kind, err))
		case done:
			s.progress.markSigned(entity.kind, entity.beacon)
		}
	}
	return errors.Join(errs...)
}

// lagrange reports whether the aggregator runs the Lagrange era, in which
// signers also register and sign with a SNARK key. The era is the aggregator's
// own report, Pythagoras when it serves none; an era this signer does not
// know is an error rather than a guess.
func (s *Signer) lagrange(ctx context.Context) (bool, error) {
	status, err := s.cfg.Client.GetStatus(ctx)
	var statusErr *mithril.HTTPStatusError
	if errors.As(err, &statusErr) &&
		statusErr.StatusCode == http.StatusNotFound {
		// An aggregator that serves no status predates the eras.
		return false, nil
	}
	if err != nil {
		return false, err
	}
	switch status.MithrilEra {
	case "", mithril.MithrilEraPythagoras:
		return false, nil
	case mithril.MithrilEraLagrange:
		return true, nil
	}
	return false, fmt.Errorf("unsupported mithril era %q", status.MithrilEra)
}

// registration is the signer's registration for epoch: the STM registration
// and the SNARK key with its KES signature and proof of bound possession. The
// reference registers the SNARK key in every era so that it is in place when
// the aggregator enters Lagrange. The registration fails when the pool's stake
// for the recording epoch cannot be read, as in the reference.
func (s *Signer) registration(epoch uint64) (mithril.AggregatorSigner, error) {
	var none mithril.AggregatorSigner
	registration, period, err := s.stmRegistration()
	if err != nil {
		return none, err
	}
	// A registration made in an epoch is recorded in the next one.
	if err := s.addSnarkRegistration(
		&registration, period, epoch+1,
	); err != nil {
		return none, err
	}
	return registration, nil
}

// stmRegistration is the registration at the current KES period: the STM
// verification key and proof of possession, signed by the pool's KES key, and
// the operational certificate that binds that key to the pool. It also returns
// the KES period it was signed at.
func (s *Signer) stmRegistration() (mithril.AggregatorSigner, uint64, error) {
	var none mithril.AggregatorSigner
	if err := s.reloadCredentials(); err != nil {
		return none, 0, err
	}
	slot, err := s.cfg.Slot()
	if err != nil {
		return none, 0, fmt.Errorf("compute current slot: %w", err)
	}
	if err := s.creds.ValidateKESPeriod(s.cfg.Genesis, slot); err != nil {
		return none, 0, fmt.Errorf("validate KES period: %w", err)
	}
	period, err := forging.CurrentKESPeriodFromGenesis(s.cfg.Genesis, slot)
	if err != nil {
		return none, 0, err
	}
	opCert := s.opCert
	if err := s.creds.UpdateKESPeriod(period); err != nil {
		return none, 0, fmt.Errorf("evolve KES key: %w", err)
	}
	kesSignature, err := s.creds.KESSign(period, s.stmVK.Bytes())
	if err != nil {
		return none, 0, fmt.Errorf("sign verification key: %w", err)
	}
	encodedKESSignature, err := mithril.EncodeKESSignature(kesSignature)
	if err != nil {
		return none, 0, err
	}
	encodedOpCert, err := mithril.EncodeOperationalCertificate(
		opCert.KESVKey,
		opCert.IssueNumber,
		opCert.KESPeriod,
		opCert.Signature,
		opCert.ColdVKey,
	)
	if err != nil {
		return none, 0, err
	}
	encodedVK, err := s.stmVK.Encode()
	if err != nil {
		return none, 0, err
	}
	registration := mithril.AggregatorSigner{
		PartyID:                  s.partyID,
		VerificationKey:          encodedVK,
		VerificationKeySignature: encodedKESSignature,
		OperationalCertificate:   encodedOpCert,
		KESPeriod:                period - opCert.KESPeriod,
	}
	return registration, period, nil
}

// addSnarkRegistration adds the Jubjub verification key, its KES signature at
// period and its proof of bound possession to registration. The proof binds
// the key to the pool's stake and the epoch the registration is recorded at,
// so it cannot be replayed under another registration.
func (s *Signer) addSnarkRegistration(
	registration *mithril.AggregatorSigner,
	period uint64,
	epoch uint64,
) error {
	pool := lcommon.PoolKeyHash(s.creds.GetPoolID())
	stakes, err := s.cfg.PoolStakes(epoch, []lcommon.PoolKeyHash{pool})
	if err != nil {
		return fmt.Errorf("read the pool's stake for epoch %d: %w", epoch, err)
	}
	if len(stakes) != 1 {
		return fmt.Errorf("ledger returned %d stakes for one pool", len(stakes))
	}
	if stakes[0] == 0 {
		return fmt.Errorf("pool has no stake for epoch %d", epoch)
	}
	key, err := s.snarkSigningKey()
	if err != nil {
		return err
	}
	vk := key.VerificationKey()
	signature, err := s.creds.KESSign(period, vk.Bytes())
	if err != nil {
		return fmt.Errorf("sign SNARK verification key: %w", err)
	}
	encodedSignature, err := mithril.EncodeKESSignature(signature)
	if err != nil {
		return err
	}
	encodedVK, err := vk.Encode()
	if err != nil {
		return err
	}
	registration.VerificationKeySnark = encodedVK
	registration.VerificationKeySignatureSnark = encodedSignature
	prefix := mithril.ProofOfBoundPossessionPrefix(stakes[0], epoch, pool)
	proof, err := key.ProofOfBoundPossession(prefix)
	if err != nil {
		return err
	}
	registration.ProofOfBoundPossessionSnark = hex.EncodeToString(proof)
	return nil
}

// register submits the signer's STM verification key, bound to the pool by a
// KES signature at the current KES period. A key registered in epoch N signs
// from epoch N+2.
//
// The aggregator records a registration made in epoch N at epoch N+1, opens
// its registration round for that epoch, and rejects one naming any other.
func (s *Signer) register(ctx context.Context, epoch uint64) error {
	registration, err := s.registration(epoch)
	if err != nil {
		return err
	}
	err = s.cfg.Client.RegisterSigner(ctx, epoch+1, registration)
	if err != nil {
		if statusErr, ok := errors.AsType[*mithril.HTTPStatusError](err); ok {
			switch statusErr.StatusCode {
			case http.StatusNotFound:
				return err
			case http.StatusGone:
				return errRegistrationWindowClosed
			}
		}
		return err
	}
	s.cfg.Logger.Info(
		"mithril signer registered",
		"component", "mithril-signer",
		"party_id", s.partyID,
		"epoch", epoch,
	)
	return nil
}

// signingSession is what every signature of one epoch is made with.
type signingSession struct {
	epoch    uint64
	lagrange bool
	params   mithril.ProtocolParameters
	current  *mithril.STMClosedRegistration
	// currentSnark is nil outside the Lagrange era, and when no current
	// signer registered a SNARK key.
	currentSnark *mithril.SnarkClosedRegistration
	// parts are the message parts every message of the epoch carries.
	parts      map[string]string
	hashScheme string
}

// signingSession closes the epoch's signer registrations. It returns no
// session while the aggregator's signer sets are unusable, and reports idle
// when the signer is not registered to sign in this epoch.
func (s *Signer) signingSession(
	ctx context.Context,
	settings *mithril.EpochSettings,
) (*signingSession, bool, error) {
	epoch := settings.Epoch
	if epoch < 2 || len(settings.CurrentSigners) == 0 ||
		len(settings.NextSigners) == 0 {
		s.cfg.Logger.Debug(
			"mithril signer waiting for a non-empty signer set",
			"component", "mithril-signer",
			"epoch", epoch,
		)
		return nil, false, nil
	}
	lagrange := s.lagrangeEra.Load()
	params, err := s.cfg.Client.GetProtocolConfiguration(ctx, epoch)
	if err != nil {
		return nil, false, err
	}
	nextParams, err := s.cfg.Client.GetProtocolConfiguration(ctx, epoch+1)
	if err != nil {
		return nil, false, err
	}
	if err := nextParams.ProtocolParameters.Validate(); err != nil {
		return nil, false, fmt.Errorf("next protocol parameters: %w", err)
	}
	// The SNARK registrations are closed with the parameters of the epoch
	// they sign in, which set their lottery targets.
	var currentParams, nextSnarkParams *mithril.ProtocolParameters
	if lagrange {
		currentParams = &params.ProtocolParameters
		nextSnarkParams = &nextParams.ProtocolParameters
	}
	// Signers sign two epochs after registering, and the next epoch's
	// signers registered one epoch ago.
	current, currentSnark, err := s.closeRegistration(
		ctx,
		epoch-2,
		epoch,
		settings.CurrentSigners,
		currentParams,
	)
	if err != nil {
		return nil, false, err
	}
	if _, _, ok := current.SignerIndex(s.stmVK.VK); !ok {
		s.cfg.Logger.Info(
			"mithril signer not registered for this epoch, nothing to sign",
			"component", "mithril-signer",
			"party_id", s.partyID,
			"epoch", epoch,
		)
		return nil, true, nil
	}
	next, nextSnark, err := s.closeRegistration(
		ctx,
		epoch-1,
		epoch+1,
		settings.NextSigners,
		nextSnarkParams,
	)
	if err != nil {
		return nil, false, err
	}
	nextAVK, err := next.AggregateVerificationKey()
	if err != nil {
		return nil, false, err
	}
	session := &signingSession{
		epoch:        epoch,
		lagrange:     lagrange,
		params:       params.ProtocolParameters,
		current:      current,
		currentSnark: currentSnark,
		parts: map[string]string{
			"next_aggregate_verification_key": nextAVK,
			"next_protocol_parameters":        nextParams.ProtocolParameters.ComputeHash(),
			"current_epoch":                   strconv.FormatUint(epoch, 10),
		},
	}
	if lagrange {
		// The Lagrange era commits to the SNARK registration as well and
		// hashes the message with the fixed-layout scheme; without a SNARK
		// commitment there is no valid message to sign.
		if nextSnark == nil {
			return nil, false, errors.New(
				"lagrange era requires a SNARK aggregate verification key, " +
					"but no next signer registered a SNARK key",
			)
		}
		session.parts[mithril.MessagePartNextSnarkAVK] = nextSnark.AggregateVerificationKey()
		session.hashScheme = mithril.HashSchemeRigid
	}
	return session, false, nil
}

// sign signs one entity and submits the signature. It reports whether the
// entity needs no further attempt: the signature was accepted, the signer won
// no lottery for it, or the aggregator will no longer take it.
func (s *Signer) sign(
	ctx context.Context,
	session *signingSession,
	entity signingEntity,
) (bool, error) {
	message := mithril.ProtocolMessage{
		MessageParts: maps.Clone(session.parts),
		HashScheme:   session.hashScheme,
	}
	if entity.parts != nil {
		parts, err := entity.parts(ctx)
		if err != nil {
			return false, err
		}
		maps.Copy(message.MessageParts, parts)
	}
	signedMessage := message.ComputeHash()

	// The aggregator verifies the signature over the hash's text form.
	signature, err := s.stmKey.Sign(
		[]byte(signedMessage),
		session.current,
		session.params,
	)
	if err != nil {
		return false, err
	}
	if session.lagrange && session.currentSnark != nil &&
		len(signature.Indexes) > 0 {
		key, err := s.snarkSigningKey()
		if err != nil {
			return false, err
		}
		signature.Snark, err = key.SignSnark(
			[]byte(signedMessage), session.currentSnark, session.params,
		)
		if err != nil {
			return false, err
		}
	}
	if len(signature.Indexes) == 0 {
		s.cfg.Logger.Info(
			"mithril signer won no lottery indexes, nothing to submit",
			"component", "mithril-signer",
			"entity_type", entity.kind,
			"epoch", session.epoch,
		)
		return true, nil
	}
	encodedSignature := signature.Encode()
	err = s.cfg.Client.RegisterSingleSignature(
		ctx,
		mithril.SingleSignatureRegistration{
			EntityType:    entity.entity,
			PartyID:       s.partyID,
			Signature:     encodedSignature,
			Indexes:       signature.Indexes,
			SignedMessage: signedMessage,
		},
	)
	var statusErr *mithril.HTTPStatusError
	switch {
	case err == nil:
		s.metrics.signatures.Inc()
		s.cfg.Logger.Info(
			"mithril signer submitted signature",
			"component", "mithril-signer",
			"entity_type", entity.kind,
			"epoch", session.epoch,
			"indexes", len(signature.Indexes),
		)
		return true, nil
	case errors.As(err, &statusErr) &&
		statusErr.StatusCode == http.StatusNotFound:
		// The aggregator has not opened the round yet.
		return false, nil
	case errors.As(err, &statusErr) &&
		statusErr.StatusCode == http.StatusGone:
		s.cfg.Logger.Warn(
			"mithril signer signature came too late",
			"component", "mithril-signer",
			"entity_type", entity.kind,
			"epoch", session.epoch,
		)
		return true, nil
	default:
		return false, err
	}
}

// closeRegistration closes the registration made in registeredAt for signing
// in signingAt over the given signers. Each signer's key must be one its pool
// registered, and each stake the one the node's ledger gives the pool: the
// next epoch's closed registration becomes the aggregate verification key
// the signature certifies, so an aggregator that could choose either could
// hand the certificate chain to keys of its choosing.
//
// With snarkParams, the signers' SNARK keys are verified the same way and
// closed too; the second result is nil when none of them registered one.
func (s *Signer) closeRegistration(
	ctx context.Context,
	registeredAt uint64,
	signingAt uint64,
	signers []mithril.AggregatorSigner,
	snarkParams *mithril.ProtocolParameters,
) (*mithril.STMClosedRegistration, *mithril.SnarkClosedRegistration, error) {
	registered, err := s.cfg.Client.GetRegisteredSigners(ctx, registeredAt)
	if err != nil {
		return nil, nil, err
	}
	if registered.RegisteredAt != registeredAt {
		return nil, nil, fmt.Errorf(
			"signers requested for registration epoch %d registered at epoch %d",
			registeredAt,
			registered.RegisteredAt,
		)
	}
	if registered.SigningAt != signingAt {
		return nil, nil, fmt.Errorf(
			"signers registered at epoch %d sign at epoch %d, want %d",
			registeredAt,
			registered.SigningAt,
			signingAt,
		)
	}
	published := make(map[string]uint64, len(registered.Registrations))
	for _, registration := range registered.Registrations {
		published[registration.PartyID] = registration.Stake
	}
	pools := make([]lcommon.PoolKeyHash, len(signers))
	seen := make(map[lcommon.PoolKeyHash]struct{}, len(signers))
	for i, signer := range signers {
		pool, err := mithril.VerifySignerRegistration(signer)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"signer %s registered at epoch %d: %w",
				signer.PartyID, registeredAt, err,
			)
		}
		if _, dup := seen[pool]; dup {
			return nil, nil, fmt.Errorf(
				"signer %s appears twice at epoch %d",
				signer.PartyID, registeredAt,
			)
		}
		seen[pool] = struct{}{}
		pools[i] = pool
	}
	// A registration made in epoch N carries the stake that elects epoch
	// N+1's leaders, the snapshot the pool's stake query reads in epoch N.
	stakes, err := s.cfg.PoolStakes(registeredAt+1, pools)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"read stake of signers registered at epoch %d: %w",
			registeredAt, err,
		)
	}
	if len(stakes) != len(pools) {
		return nil, nil, fmt.Errorf(
			"ledger returned %d stakes for %d signers registered at epoch %d",
			len(stakes), len(pools), registeredAt,
		)
	}
	parties := make([]mithril.MithrilStakeDistributionParty, 0, len(signers))
	for i, signer := range signers {
		stake, ok := published[signer.PartyID]
		if !ok {
			return nil, nil, fmt.Errorf(
				"no stake published for signer %s at epoch %d",
				signer.PartyID,
				registeredAt,
			)
		}
		if stake != stakes[i] {
			return nil, nil, fmt.Errorf(
				"%w: signer %s registered at epoch %d has stake %d, "+
					"the aggregator publishes %d",
				errStakeMismatch, signer.PartyID, registeredAt,
				stakes[i], stake,
			)
		}
		parties = append(parties, mithril.MithrilStakeDistributionParty{
			PartyID:         signer.PartyID,
			Stake:           stakes[i],
			VerificationKey: signer.VerificationKey,
		})
	}
	closed, err := mithril.NewSTMClosedRegistration(parties)
	if err != nil {
		return nil, nil, err
	}
	if snarkParams == nil {
		return closed, nil, nil
	}
	snarkParties := make([]mithril.SnarkRegistrationParty, len(parties))
	for i, signer := range signers {
		// The proof of bound possession names the epoch the registration
		// was recorded at, the one after it was made.
		vk, err := mithril.VerifySignerSnarkRegistration(
			signer, stakes[i], registeredAt+1,
		)
		if err != nil {
			return nil, nil, fmt.Errorf(
				"signer %s registered at epoch %d: %w",
				signer.PartyID, registeredAt, err,
			)
		}
		snarkParties[i], err = mithril.NewSnarkRegistrationParty(parties[i], vk)
		if err != nil {
			return nil, nil, err
		}
	}
	snark, err := mithril.NewSnarkClosedRegistration(snarkParties, *snarkParams)
	if err != nil {
		// No signer registered a SNARK key. The caller decides whether
		// that is fatal.
		s.cfg.Logger.Warn(
			"mithril signer found no SNARK registration",
			"component", "mithril-signer",
			"registered_at", registeredAt,
			"error", err,
		)
		return closed, nil, nil
	}
	return closed, snark, nil
}
