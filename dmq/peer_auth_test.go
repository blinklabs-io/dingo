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

package dmq

import (
	"bytes"
	"crypto/ed25519"
	"encoding/binary"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/kes"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// dmqSigner holds a pool's cold key, KES key and operational certificate, and
// signs DMQ messages that pass CIP-0137 authentication at KES period 0.
type dmqSigner struct {
	coldVKey []byte
	kesSeed  []byte
	opCert   ocommon.OperationalCertificate
}

func newDMQSigner(t *testing.T, seed byte) *dmqSigner {
	t.Helper()
	return newDMQSignerWithIssue(t, seed, 1)
}

// newDMQSignerWithIssue returns a signer whose operational certificate has
// the given issue number. Signers from one seed share a pool.
func newDMQSignerWithIssue(
	t *testing.T,
	seed byte,
	issueNumber uint64,
) *dmqSigner {
	t.Helper()
	cold := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize))
	kesSeed := bytes.Repeat([]byte{seed + 1}, 32)
	_, kesVKey, err := kes.KeyGen(kes.CardanoKesDepth, kesSeed)
	require.NoError(t, err)
	const certPeriod = 0
	// The cold key signs cardano-node's raw OCertSignable bytes.
	signable := binary.BigEndian.AppendUint64(
		append([]byte{}, kesVKey...), issueNumber,
	)
	signable = binary.BigEndian.AppendUint64(signable, certPeriod)
	return &dmqSigner{
		coldVKey: cold.Public().(ed25519.PublicKey),
		kesSeed:  kesSeed,
		opCert: ocommon.OperationalCertificate{
			KESVerificationKey: kesVKey,
			IssueNumber:        issueNumber,
			KESPeriod:          certPeriod,
			ColdSignature:      ed25519.Sign(cold, signable),
		},
	}
}

func (s *dmqSigner) pool() ocommon.PoolKeyHash {
	return ocommon.PoolKeyHash(lcommon.Blake2b224Hash(s.coldVKey))
}

func (s *dmqSigner) message(t *testing.T, body string) ocommon.DmqMessage {
	t.Helper()
	return s.messageAtKESPeriod(t, body, 0)
}

// messageAtKESPeriod signs a message that claims the given KES period. The
// operational certificate starts at period 0.
func (s *dmqSigner) messageAtKESPeriod(
	t *testing.T,
	body string,
	claimed uint64,
) ocommon.DmqMessage {
	t.Helper()
	return s.sign(t, body, claimed, soonExpiry())
}

func (s *dmqSigner) sign(
	t *testing.T,
	body string,
	claimed uint64,
	expiresAt uint32,
) ocommon.DmqMessage {
	t.Helper()
	payload := ocommon.DmqMessagePayload{
		MessageBody: testBody(body),
		KESPeriod:   claimed,
		ExpiresAt:   expiresAt,
	}
	payloadCbor, err := cbor.Encode(payload)
	require.NoError(t, err)
	// The key is derived afresh and evolved to the period, so every message
	// is signed from its own state.
	sk, _, err := kes.KeyGen(kes.CardanoKesDepth, s.kesSeed)
	require.NoError(t, err)
	for range claimed {
		sk, err = kes.Update(sk)
		require.NoError(t, err)
	}
	sig, err := kes.Sign(sk, claimed, payloadCbor)
	require.NoError(t, err)
	msg := ocommon.DmqMessage{
		Payload:                payload,
		KESSignature:           sig,
		OperationalCertificate: s.opCert,
		ColdVerificationKey:    s.coldVKey,
	}
	require.NoError(t, msg.SetComputedMessageID())
	return msg
}

func (s *dmqSigner) messages(
	t *testing.T,
	prefix string,
	n int,
) []ocommon.DmqMessage {
	t.Helper()
	msgs := make([]ocommon.DmqMessage, 0, n)
	for i := range n {
		msgs = append(msgs, s.message(t, fmt.Sprintf("%s-%d", prefix, i)))
	}
	return msgs
}

// chainLookups is a stake authority and current-slot source that counts how
// often authentication consults chain state.
type chainLookups struct {
	stake       map[ocommon.PoolKeyHash]uint64
	err         error
	stakeCalls  atomic.Int64
	slotLookups atomic.Int64
}

func (c *chainLookups) PoolActiveStake(
	pool ocommon.PoolKeyHash,
) (uint64, error) {
	c.stakeCalls.Add(1)
	if c.err != nil {
		return 0, c.err
	}
	return c.stake[pool], nil
}

func (c *chainLookups) authenticator(
	t *testing.T,
) *ocommon.MessageAuthenticator {
	t.Helper()
	auth, err := ocommon.NewMessageAuthenticator(
		ocommon.MessageAuthenticatorConfig{
			// Tests send one pool's messages back to back.
			MinSigDelay:    -1,
			StakeAuthority: c,
			CurrentSlot: func() (uint64, error) {
				c.slotLookups.Add(1)
				return 0, nil
			},
			PoolOpCertIssueNumber: func(ocommon.PoolKeyHash) (uint64, bool, error) {
				return 0, false, nil
			},
		},
	)
	require.NoError(t, err)
	return auth
}

func stakedLookups(signer *dmqSigner) *chainLookups {
	return &chainLookups{
		stake: map[ocommon.PoolKeyHash]uint64{signer.pool(): 1_000},
	}
}

func TestPeerAuthenticatesEachReplyAtOneSlot(t *testing.T) {
	t.Parallel()
	signer := newDMQSigner(t, 1)
	lookups := stakedLookups(signer)
	a, _ := newTestStack(t, StackConfig{
		Authenticator: lookups.authenticator(t),
	})
	b, _ := newTestStack(t, StackConfig{})
	for _, msg := range signer.messages(t, "signed", 3) {
		added, err := b.pool.Add(msg)
		require.NoError(t, err)
		require.True(t, added)
	}

	pa, _ := attachPair(t, a, b)
	waitFor(t, "a admits every signed message", func() bool {
		return a.pool.Len() == 3
	})
	require.NoError(t, pa.Err())
	// The authenticator checks each KES signature at the period the message
	// claims, as dmq-node does, so it never asks for the node's slot.
	require.Zero(t, lookups.slotLookups.Load())
}

func TestStackAcceptFromPeerAdmitsNoneOfAReplyWithAForgery(t *testing.T) {
	t.Parallel()
	signer := newDMQSigner(t, 2)
	s, reg := newTestStack(t, StackConfig{
		Authenticator: stakedLookups(signer).authenticator(t),
	})
	reply := signer.messages(t, "reply", 3)
	reply[2].KESSignature = bytes.Clone(reply[2].KESSignature)
	reply[2].KESSignature[0] ^= 0xff

	err := s.acceptFromPeer(reply)
	require.ErrorContains(t, err, "invalid message")
	require.Zero(t, s.pool.Len())
	require.Equal(
		t,
		1.0,
		metricValue(
			t,
			reg,
			"dingo_dmq_validation_failures_total",
			reasonInvalid,
		),
	)
}

// dmq-node judges each message of a reply on its own, and drops one too
// close to its pool's others, or one whose operational certificate counter
// went backwards, without ending the connection: the order in which messages
// reached the peer can explain either.
func TestStackAcceptFromPeerDropsWhatArrivalOrderExplains(t *testing.T) {
	t.Parallel()
	expiry := soonExpiry()
	for _, tc := range []struct {
		name  string
		reply func(pool, older *dmqSigner) []ocommon.DmqMessage
	}{
		{
			name: "too close to its pool's other message",
			reply: func(pool, _ *dmqSigner) []ocommon.DmqMessage {
				return []ocommon.DmqMessage{
					pool.sign(t, "first", 0, expiry),
					pool.sign(t, "too soon", 0, expiry-1),
				}
			},
		},
		{
			name: "operational certificate counter went backwards",
			reply: func(pool, older *dmqSigner) []ocommon.DmqMessage {
				return []ocommon.DmqMessage{
					pool.sign(t, "first", 0, expiry),
					older.sign(t, "older counter", 0, expiry-120),
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pool := newDMQSignerWithIssue(t, 8, 2)
			older := newDMQSignerWithIssue(t, 8, 1)
			other := newDMQSigner(t, 10)
			lookups := &chainLookups{stake: map[ocommon.PoolKeyHash]uint64{
				pool.pool():  1_000,
				other.pool(): 1_000,
			}}
			auth, err := ocommon.NewMessageAuthenticator(
				ocommon.MessageAuthenticatorConfig{
					StakeAuthority: lookups,
					CurrentSlot:    func() (uint64, error) { return 0, nil },
					PoolOpCertIssueNumber: func(
						ocommon.PoolKeyHash,
					) (uint64, bool, error) {
						return 0, false, nil
					},
				},
			)
			require.NoError(t, err)
			s, reg := newTestStack(t, StackConfig{Authenticator: auth})
			reply := append(
				tc.reply(pool, older),
				other.sign(t, "other pool", 0, expiry),
			)

			require.NoError(t, s.acceptFromPeer(reply))
			require.True(t, s.pool.Has(reply[0].ID()))
			require.False(t, s.pool.Has(reply[1].ID()))
			require.True(t, s.pool.Has(reply[2].ID()))
			require.Equal(
				t,
				1.0,
				metricValue(
					t, reg, "dingo_dmq_validation_failures_total", reasonInvalid,
				),
			)
		})
	}
}

func TestStackAcceptFromPeerSkipsHeldMessagesBeforeAuthenticating(
	t *testing.T,
) {
	t.Parallel()
	signer := newDMQSigner(t, 3)
	lookups := stakedLookups(signer)
	s, reg := newTestStack(t, StackConfig{
		Authenticator: lookups.authenticator(t),
	})
	held := signer.message(t, "held")
	_, err := s.pool.Add(held)
	require.NoError(t, err)

	require.NoError(t, s.acceptFromPeer([]ocommon.DmqMessage{held}))
	require.Zero(t, lookups.stakeCalls.Load())
	require.Equal(
		t,
		1.0,
		metricValue(
			t,
			reg,
			"dingo_dmq_validation_failures_total",
			reasonAlreadyReceived,
		),
	)
}

// A message whose pool's stake cannot be read yet is not the peer's doing,
// so each is dropped as other without ending the connection.
func TestStackAcceptFromPeerDropsAtUnavailableChainState(t *testing.T) {
	t.Parallel()
	signer := newDMQSigner(t, 4)
	lookups := &chainLookups{
		err: fmt.Errorf("%w: snapshot not captured", ErrChainStateUnavailable),
	}
	s, reg := newTestStack(t, StackConfig{
		Authenticator: lookups.authenticator(t),
	})

	require.NoError(t, s.acceptFromPeer(signer.messages(t, "unavailable", 3)))
	require.Zero(t, s.pool.Len())
	require.Equal(
		t,
		3.0,
		metricValue(t, reg, "dingo_dmq_validation_failures_total", reasonOther),
	)
}

// node_dmq.go always configures CurrentKESPeriod, which reads the same chain
// state as authentication, so a reply resolves it once as well.
func TestStackAcceptFromPeerResolvesTheKESPeriodOncePerReply(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		err      error
		admitted int
		other    float64
	}{
		{name: "available", admitted: 3},
		{
			name: "unavailable",
			err: fmt.Errorf(
				"%w: wall clock beyond forecast", ErrChainStateUnavailable,
			),
			other: 3,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			signer := newDMQSigner(t, 5)
			lookups := stakedLookups(signer)
			var kesLookups atomic.Int64
			s, reg := newTestStack(t, StackConfig{
				Authenticator: lookups.authenticator(t),
				CurrentKESPeriod: func() (uint64, error) {
					kesLookups.Add(1)
					return 0, tc.err
				},
			})

			require.NoError(
				t, s.acceptFromPeer(signer.messages(t, tc.name, 3)),
			)
			require.Equal(t, int64(1), kesLookups.Load())
			require.Equal(t, tc.admitted, s.pool.Len())
			require.Equal(
				t,
				tc.other,
				metricValue(
					t, reg, "dingo_dmq_validation_failures_total", reasonOther,
				),
			)
			if tc.err != nil {
				require.Zero(t, lookups.stakeCalls.Load())
			}
		})
	}
}

// A message's claimed KES period is checked against its own operational
// certificate's window, not against the node's current period, as dmq-node
// does. A certificate whose window has ended by the current period is refused
// as expired, which drops the message without ending the peer connection. The
// certificate starts at period 0.
func TestStackChecksKESPeriodAgainstItsCertificate(t *testing.T) {
	t.Parallel()
	const maxEvolutions = ocommon.DefaultMaxKESEvolutions
	for _, tc := range []struct {
		name    string
		current uint64
		claimed uint64
		want    ocommon.RejectReason
	}{
		{name: "claimed ahead of the current period", claimed: 5},
		{
			name:    "last period of the window",
			current: maxEvolutions - 1,
			claimed: maxEvolutions - 1,
		},
		{
			name:    "claimed past the window",
			claimed: maxEvolutions,
			want:    ocommon.InvalidReason{},
		},
		{
			name:    "certificate window ended",
			current: maxEvolutions,
			claimed: 5,
			want:    ocommon.ExpiredReason{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			signer := newDMQSigner(t, 6)
			cfg := func() StackConfig {
				return StackConfig{
					Authenticator: stakedLookups(signer).authenticator(t),
					CurrentKESPeriod: func() (uint64, error) {
						return tc.current, nil
					},
				}
			}

			s, _ := newTestStack(t, cfg())
			reason := submitter(t, s)(
				signer.messageAtKESPeriod(t, "local", tc.claimed),
			)
			peer, _ := newTestStack(t, cfg())
			err := peer.acceptFromPeer([]ocommon.DmqMessage{
				signer.messageAtKESPeriod(t, "peer", tc.claimed),
			})
			switch tc.want.(type) {
			case nil:
				require.Nil(t, reason)
				require.Equal(t, 1, s.Mempool().Len())
				require.NoError(t, err)
				require.Equal(t, 1, peer.pool.Len())
				return
			case ocommon.InvalidReason:
				require.Error(t, err)
			default:
				require.NoError(t, err)
			}
			require.IsType(t, tc.want, reason)
			require.Zero(t, s.Mempool().Len())
			require.Zero(t, peer.pool.Len())
		})
	}
}
