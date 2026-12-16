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

package leios

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pqSignatureObjectSize is the CIP-0206 FN-DSA-512 signature object: the
// four-byte header and a 666-byte body.
const pqSignatureObjectSize = 670

func pqTestKey(t *testing.T, n byte) *VoteSigningKey {
	t.Helper()
	key, err := NewPQVoteSigningKey(bytes.Repeat([]byte{n}, 32))
	require.NoError(t, err)
	return key
}

// pqListEntry is a vote list entry for building certificates by hand: the
// layout asserted here is voter id and signature object length as big-endian
// uint16, then the signature object.
type pqListEntry struct {
	voterId uint16
	sig     []byte
}

func pqListObject(t *testing.T, entries ...pqListEntry) []byte {
	t.Helper()
	var body []byte
	for _, e := range entries {
		body = binary.BigEndian.AppendUint16(body, e.voterId)
		body = binary.BigEndian.AppendUint16(body, uint16(len(e.sig)))
		body = append(body, e.sig...)
	}
	obj, err := pqcrypto.Encode(
		pqcrypto.AlgFNDSA512VoteList,
		pqcrypto.KindSignature,
		body,
	)
	require.NoError(t, err)
	return obj
}

func withPQVotes(
	t *testing.T,
) func(*managerFixture, *VoteManagerConfig) {
	t.Helper()
	return func(f *managerFixture, cfg *VoteManagerConfig) {
		registered := make(map[string]*lcommon.LeiosKey, len(f.members))
		for _, member := range f.members {
			key := pqTestKey(t, byte(member.VoterId+1))
			f.keys[member.VoterId] = key
			reg, err := key.PQRegistration()
			require.NoError(t, err)
			registered[hex.EncodeToString(member.PoolKeyHash)] = reg
		}
		f.registeredKeys = registered
		cfg.KeyProvider = &fakeLeiosKeyProvider{keys: registered}
		cfg.PQVoteAlg = pqcrypto.AlgFNDSA512
	}
}

func (f *managerFixture) makePQVote(
	t *testing.T,
	voterId uint64,
	rbHash lcommon.Blake2b256,
) lcommon.LeiosPrototypeVote {
	t.Helper()
	return f.makePrototypeVote(t, voterId, rbHash)
}

func pqCommittee(t *testing.T) (*Committee, []*VoteSigningKey) {
	t.Helper()
	stakes := map[string]uint64{}
	for i := byte(1); i <= 4; i++ {
		stakes[testPoolHash(i)] = uint64(i) * 100
	}
	committee, err := ComputeCommittee(5, 3, stakes, 1000, 4)
	require.NoError(t, err)
	keys := make([]*VoteSigningKey, committee.Size())
	for i := range keys {
		keys[i] = pqTestKey(t, byte(i+1))
	}
	return committee, keys
}

func TestPQVoteSignVerifyRoundTrip(t *testing.T) {
	t.Parallel()
	key := pqTestKey(t, 1)
	require.True(t, key.IsPQ())
	rbHash := lcommon.NewBlake2b256([]byte("rb"))
	msg := PrototypeVoteMessageBytes(rbHash)

	sig, err := SignVote(key, msg)
	require.NoError(t, err)
	assert.Len(t, sig, pqSignatureObjectSize)
	assert.True(t, pqcrypto.IsSignatureObject(sig))
	require.NoError(t, VerifyPQVoteSignature(key.PublicKeyBytes(), msg, sig))

	other := PrototypeVoteMessageBytes(lcommon.NewBlake2b256([]byte("other")))
	require.Error(t, VerifyPQVoteSignature(key.PublicKeyBytes(), other, sig))
	require.Error(
		t,
		VerifyPQVoteSignature(pqTestKey(t, 2).PublicKeyBytes(), msg, sig),
	)
	require.Error(
		t,
		VerifyPQVoteSignature(key.PublicKeyBytes(), msg, sig[:len(sig)-1]),
	)
	bls := bytes.Repeat([]byte{0x80}, lcommon.LeiosBlsSignatureSize)
	require.Error(t, VerifyPQVoteSignature(key.PublicKeyBytes(), msg, bls))
}

func TestPQRegistrationProofOfPossession(t *testing.T) {
	t.Parallel()
	key := pqTestKey(t, 1)
	reg, err := key.PQRegistration()
	require.NoError(t, err)
	pub, err := verifiedPQLeiosKey(reg)
	require.NoError(t, err)
	assert.Equal(t, key.PublicKeyBytes(), pub)

	// A proof made by another key does not establish possession.
	otherReg, err := pqTestKey(t, 2).PQRegistration()
	require.NoError(t, err)
	_, err = verifiedPQLeiosKey(&lcommon.LeiosKey{
		PublicKey:       reg.PublicKey,
		PossessionProof: otherReg.PossessionProof,
	})
	require.Error(t, err)
}

func TestBuildPQEbCertificateLayout(t *testing.T) {
	t.Parallel()
	committee, keys := pqCommittee(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	msg := PrototypeVoteMessageBytes(lcommon.NewBlake2b256([]byte("rb")))
	var votes []VerifiedVote
	// Deliberately out of voter order: the list is ordered by voter id.
	for _, id := range []uint64{2, 0, 3} {
		sig, err := SignVote(keys[id], msg)
		require.NoError(t, err)
		votes = append(votes, VerifiedVote{VoterId: id, Signature: sig})
	}
	cert, err := BuildPQEbCertificate(577, ebHash, committee, votes)
	require.NoError(t, err)

	assert.Equal(t, uint64(577), cert.SlotNo)
	assert.Equal(t, ebHash, cert.EndorserBlockHash)
	assert.Equal(t, []byte{0xB0}, cert.Signers, "voters 0, 2, 3, MSB first")
	obj, err := pqcrypto.DecodeAs(cert.AggregatedSignature, pqcrypto.KindSignature)
	require.NoError(t, err)
	assert.Equal(t, pqcrypto.AlgFNDSA512VoteList, obj.Alg)
	require.Len(t, obj.Body, 3*(4+pqSignatureObjectSize))
	var want []byte
	for _, v := range []VerifiedVote{votes[1], votes[0], votes[2]} {
		want = binary.BigEndian.AppendUint16(want, uint16(v.VoterId))
		want = binary.BigEndian.AppendUint16(want, pqSignatureObjectSize)
		want = append(want, v.Signature...)
	}
	assert.Equal(t, want, obj.Body)

	raw, err := cert.MarshalCBOR()
	require.NoError(t, err)
	var decoded lcommon.LeiosEbCertificate
	require.NoError(t, decoded.UnmarshalCBOR(raw))
	assert.Equal(t, cert.AggregatedSignature, decoded.AggregatedSignature)
}

func TestBuildPQEbCertificateRejectsInvalidVotes(t *testing.T) {
	t.Parallel()
	committee, keys := pqCommittee(t)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	msg := []byte("msg")
	sig, err := SignVote(keys[0], msg)
	require.NoError(t, err)

	_, err = BuildPQEbCertificate(1, ebHash, committee, nil)
	require.Error(t, err, "no votes")
	_, err = BuildPQEbCertificate(1, ebHash, nil, []VerifiedVote{{Signature: sig}})
	require.Error(t, err, "nil committee")
	_, err = BuildPQEbCertificate(1, ebHash, committee, []VerifiedVote{
		{VoterId: 0, Signature: sig}, {VoterId: 0, Signature: sig},
	})
	require.ErrorContains(t, err, "duplicate vote")
	_, err = BuildPQEbCertificate(1, ebHash, committee, []VerifiedVote{
		{VoterId: 4, Signature: sig},
	})
	require.ErrorContains(t, err, "out of range")
}

func TestPQManagerQuorumBuildsVerifiableCertificate(t *testing.T) {
	t.Parallel()
	fixture := newManagerFixture(t, withPQVotes(t))
	subId, quorumCh := fixture.eventBus.Subscribe(EbQuorumEventType)
	defer fixture.eventBus.Unsubscribe(EbQuorumEventType, subId)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)

	// Voters 0..4 hold 400 of 550 stake against the 7/10 threshold.
	for voterId := range uint64(5) {
		require.NoError(t, fixture.mgr.HandlePrototypeVote(
			"peer", fixture.makePQVote(t, voterId, rbHash),
		))
	}
	evt := testutil.RequireReceive(
		t, quorumCh, testutil.AsyncWait, "PQ quorum certificate",
	)
	quorum, ok := evt.Data.(EbQuorumEvent)
	require.True(t, ok)
	require.NotNil(t, quorum.Certificate)
	assert.Equal(t, uint64(400), quorum.VerifiedStake)
	cert := quorum.Certificate
	obj, err := pqcrypto.DecodeAs(cert.AggregatedSignature, pqcrypto.KindSignature)
	require.NoError(t, err)
	assert.Equal(t, pqcrypto.AlgFNDSA512VoteList, obj.Alg)
	require.NoError(t, fixture.mgr.ValidateDijkstraCertificate(
		quorum.Epoch, cert.Signers, cert.AggregatedSignature,
		PrototypeCertificateMessages(rbHash)...,
	))
	wrong := PrototypeVoteMessageBytes(lcommon.NewBlake2b256([]byte("other")))
	err = fixture.mgr.ValidateDijkstraCertificate(
		quorum.Epoch, cert.Signers, cert.AggregatedSignature, wrong,
	)
	require.ErrorIs(t, err, ErrInvalidCertificate)
	require.ErrorIs(t, err, ErrInvalidSignature)
}

func TestPQManagerRejectsBLSVote(t *testing.T) {
	t.Parallel()
	fixture := newManagerFixture(t, withPQVotes(t))
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)
	blsKey, err := ParseVoteSigningKey(hex.EncodeToString(
		append(make([]byte, 31), 1),
	))
	require.NoError(t, err)
	sig, err := SignVote(blsKey, PrototypeVoteMessageBytes(rbHash))
	require.NoError(t, err)
	_ = fixture.mgr.HandlePrototypeVote("peer", lcommon.LeiosPrototypeVote{
		AnnouncingRbHash: rbHash, VoterId: 0, VoteSignature: sig,
	})
	assert.Empty(t, fixture.retainedVotes(
		[]lcommon.LeiosVoteId{{SlotNo: 577, VoterId: 0}},
	), "a BLS vote must not be stored on a post-quantum network")
}

func TestPQManagerRejectsInvalidCertificates(t *testing.T) {
	t.Parallel()
	fixture := newManagerFixture(t, withPQVotes(t))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	msg := PrototypeVoteMessageBytes(rbHash)
	signed := func(voterId uint64) []byte {
		sig, err := SignVote(fixture.keys[voterId], msg)
		require.NoError(t, err)
		return sig
	}
	entries := func(ids ...uint16) []pqListEntry {
		out := make([]pqListEntry, 0, len(ids))
		for _, id := range ids {
			out = append(out, pqListEntry{id, signed(uint64(id))})
		}
		return out
	}
	// Signers bitfield for a ten-seat committee, MSB first.
	bits := func(ids ...uint16) []byte {
		b := make([]byte, 2)
		for _, id := range ids {
			b[id/8] |= 1 << (7 - id%8)
		}
		return b
	}
	flipped := signed(4)
	flipped[len(flipped)-1] ^= 0x01
	foreign, err := SignVote(pqTestKey(t, 99), msg)
	require.NoError(t, err)

	cases := []struct {
		name    string
		signers []byte
		list    []byte
		wantErr error
	}{
		{"quorum met", bits(0, 1, 2, 3, 4), pqListObject(t, entries(0, 1, 2, 3, 4)...), nil},
		{"below quorum", bits(0, 1, 2, 3), pqListObject(t, entries(0, 1, 2, 3)...), ErrQuorumNotMet},
		{
			"duplicate voter", bits(0, 1, 2, 3, 4),
			pqListObject(t, append(entries(0, 1, 2, 3, 4), entries(4)...)...),
			ErrInvalidCertificate,
		},
		{
			"duplicate voter padding the quorum", bits(0, 1),
			pqListObject(t, entries(0, 1, 1, 1, 1, 1, 1)...),
			ErrInvalidCertificate,
		},
		{
			"unordered voters", bits(0, 1, 2, 3, 4),
			pqListObject(t, entries(1, 0, 2, 3, 4)...),
			ErrInvalidCertificate,
		},
		{
			"wrong key", bits(0, 1, 2, 3, 4),
			pqListObject(t, append(entries(0, 1, 2, 3), pqListEntry{4, foreign})...),
			ErrInvalidSignature,
		},
		{
			"bad signature", bits(0, 1, 2, 3, 4),
			pqListObject(t, append(entries(0, 1, 2, 3), pqListEntry{4, flipped})...),
			ErrInvalidSignature,
		},
		{
			"signers disagree with the list", bits(0, 1, 2, 3, 5),
			pqListObject(t, entries(0, 1, 2, 3, 4)...),
			ErrInvalidCertificate,
		},
		{
			"voter outside the committee", bits(0, 1, 2, 3, 4),
			pqListObject(t, append(entries(0, 1, 2, 3, 4), pqListEntry{10, signed(0)})...),
			ErrInvalidCertificate,
		},
		{
			"BLS aggregate", bits(0, 1, 2, 3, 4),
			bytes.Repeat([]byte{0x80}, lcommon.LeiosBlsSignatureSize),
			ErrInvalidCertificate,
		},
		{
			"truncated entry", bits(0, 1, 2, 3, 4),
			func() []byte {
				obj := pqListObject(t, entries(0, 1, 2, 3, 4)...)
				body := obj[pqcrypto.HeaderSize:]
				out, encErr := pqcrypto.Encode(
					pqcrypto.AlgFNDSA512VoteList,
					pqcrypto.KindSignature,
					body[:len(body)-3],
				)
				require.NoError(t, encErr)
				return out
			}(),
			ErrInvalidCertificate,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := fixture.mgr.ValidateDijkstraCertificate(
				5, tc.signers, tc.list, msg,
			)
			if tc.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tc.wantErr)
			require.ErrorIs(t, err, ErrInvalidCertificate)
		})
	}
}

func TestBLSManagerRejectsPQCertificate(t *testing.T) {
	t.Parallel()
	fixture := newManagerFixture(t)
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	sig, err := SignVote(pqTestKey(t, 1), PrototypeVoteMessageBytes(rbHash))
	require.NoError(t, err)
	err = fixture.mgr.ValidateDijkstraCertificate(
		5, []byte{0xF8, 0x00}, pqListObject(t, pqListEntry{0, sig}),
		PrototypeVoteMessageBytes(rbHash),
	)
	require.ErrorIs(t, err, ErrInvalidCertificate)
}

func TestPQManagerEmitsPQVote(t *testing.T) {
	t.Parallel()
	slots := &fakeSlotProvider{slot: headerArmingRbSlot}
	reg := prometheus.NewRegistry()
	fixture := newHeaderArmingFixture(
		t, slots, withPQVotes(t),
		func(f *managerFixture, cfg *VoteManagerConfig) {
			cfg.PromRegistry = reg
		},
	)
	subId, emittedCh := fixture.eventBus.Subscribe(VoteEmittedEventType)
	defer fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)
	ebHash := lcommon.NewBlake2b256([]byte("announced-eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	publishHeaderAnnouncement(fixture, headerArmingRbSlot, rbHash, ebHash, 1)
	slots.setSlot(headerArmingEbAcquiredAt)
	fixture.mgr.HandleValidatedEndorserBlock(headerArmingRbSlot, rbHash, ebHash)

	emittedEvent := testutil.RequireReceive(
		t, emittedCh, testutil.AsyncWait, "post-quantum vote emitted",
	)
	emitted, ok := emittedEvent.Data.(VoteEmittedEvent)
	require.True(t, ok)
	assert.Equal(t, uint64(headerArmingSeatedVoterId), emitted.Vote.VoterId)
	assert.Len(t, emitted.Vote.VoteSignature, pqSignatureObjectSize)
	require.NoError(t, VerifyPQVoteSignature(
		fixture.keys[headerArmingSeatedVoterId].PublicKeyBytes(),
		PrototypeVoteMessageBytes(rbHash),
		emitted.Vote.VoteSignature,
	))
	wire, err := cbor.Encode(emitted.Vote)
	require.NoError(t, err)
	n, sum := gatheredMetric(t, reg, "dingo_metrics_leios_vote_sign_seconds")
	assert.Equal(t, uint64(1), n)
	assert.Positive(t, sum)
	_, emittedBytes := gatheredMetric(
		t, reg, "dingo_metrics_leios_vote_emitted_bytes_total",
	)
	assert.Equal(t, float64(len(wire)), emittedBytes)
}

func TestPQManagerRejectsMismatchedVotingKey(t *testing.T) {
	t.Parallel()
	fixture := newManagerFixture(t, withPQVotes(t))
	member := fixture.members[0]
	var poolKeyHash lcommon.PoolKeyHash
	copy(poolKeyHash[:], member.PoolKeyHash)
	require.NoError(t, fixture.mgr.ValidateVotingKey(poolKeyHash, fixture.keys[0]))
	require.Error(t, fixture.mgr.ValidateVotingKey(poolKeyHash, pqTestKey(t, 99)))
	blsKey, err := ParseVoteSigningKey(hex.EncodeToString(
		append(make([]byte, 31), 1),
	))
	require.NoError(t, err)
	require.Error(t, fixture.mgr.ValidateVotingKey(poolKeyHash, blsKey))
}

func TestParseVoteSigningKeysFilePQEnvelope(t *testing.T) {
	t.Parallel()
	seed := bytes.Repeat([]byte{7}, 32)
	cborSeed, err := cbor.Encode(seed)
	require.NoError(t, err)
	file := []byte(`[{"type":"FN-DSA-512 Leios Signing Key",` +
		`"description":"","cborHex":"` + hex.EncodeToString(cborSeed) + `"}]`)
	keys, err := parseVoteSigningKeysFile(file)
	require.NoError(t, err)
	require.Len(t, keys, 1)
	require.True(t, keys[0].IsPQ())
	assert.Equal(t, pqTestKey(t, 7).PublicKeyBytes(), keys[0].PublicKeyBytes())

	short, err := cbor.Encode(seed[:16])
	require.NoError(t, err)
	_, err = parseVoteSigningKeysFile([]byte(
		`{"type":"FN-DSA-512 Leios Signing Key","cborHex":"` +
			hex.EncodeToString(short) + `"}`,
	))
	require.ErrorIs(t, err, ErrInvalidSigningKey)
}

func TestFileLocalVoteSafetyReservesPQKey(t *testing.T) {
	t.Parallel()
	safety, err := NewFileLocalVoteSafety(
		filepath.Join(t.TempDir(), "state"), []byte("network"),
	)
	require.NoError(t, err)
	pub := pqTestKey(t, 1).PublicKeyBytes()
	rbA := lcommon.NewBlake2b256([]byte("rb-a"))
	rbB := lcommon.NewBlake2b256([]byte("rb-b"))
	require.NoError(t, safety.Reserve(pub, 10, rbA))
	require.NoError(t, safety.Reserve(pub, 10, rbA), "an identical retry")
	require.ErrorIs(
		t, safety.Reserve(pub, 10, rbB), ErrLocalVoteConflict,
		"a competing vote in the same election",
	)
	require.NoError(t, safety.Reserve(pub, 11, rbB))
	// A signing floor is per key.
	require.NoError(
		t, safety.Reserve(pqTestKey(t, 2).PublicKeyBytes(), 10, rbB),
	)
	require.Error(t, safety.Reserve(pub[:95], 12, rbA))
}

// gatheredMetric returns the sample count and sum of a histogram, or the
// value of a counter as sum with count 1, from reg.
func gatheredMetric(
	t *testing.T,
	reg *prometheus.Registry,
	name string,
) (count uint64, sum float64) {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if h := metric.GetHistogram(); h != nil {
				count += h.GetSampleCount()
				sum += h.GetSampleSum()
			} else if c := metric.GetCounter(); c != nil {
				count = 1
				sum += c.GetValue()
			}
		}
		return count, sum
	}
	t.Fatalf("metric %s is not registered", name)
	return 0, 0
}

func TestPQManagerRecordsVoteAndCertificateMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	fixture := newManagerFixture(
		t,
		withPQVotes(t),
		func(f *managerFixture, cfg *VoteManagerConfig) {
			cfg.PromRegistry = reg
		},
	)
	subId, quorumCh := fixture.eventBus.Subscribe(EbQuorumEventType)
	defer fixture.eventBus.Unsubscribe(EbQuorumEventType, subId)
	ebHash := lcommon.NewBlake2b256([]byte("eb"))
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	fixture.mgr.ObserveAnnouncement(577, rbHash, ebHash)

	var wantBytes int
	for voterId := range uint64(5) {
		vote := fixture.makePQVote(t, voterId, rbHash)
		raw, err := cbor.Encode(vote)
		require.NoError(t, err)
		wantBytes += len(raw)
		require.NoError(t, fixture.mgr.HandlePrototypeVote("peer", vote))
	}
	evt := testutil.RequireReceive(
		t, quorumCh, testutil.AsyncWait, "PQ quorum certificate",
	)
	quorum, ok := evt.Data.(EbQuorumEvent)
	require.True(t, ok)
	cert := quorum.Certificate
	require.NoError(t, fixture.mgr.ValidateDijkstraCertificate(
		quorum.Epoch, cert.Signers, cert.AggregatedSignature,
		PrototypeVoteMessageBytes(rbHash),
	))

	n, sum := gatheredMetric(t, reg, "dingo_metrics_leios_vote_bytes")
	assert.Equal(t, uint64(5), n)
	assert.Equal(t, float64(wantBytes), sum)
	_, received := gatheredMetric(
		t, reg, "dingo_metrics_leios_vote_received_bytes_total",
	)
	assert.Equal(t, float64(wantBytes), received)
	n, _ = gatheredMetric(t, reg, "dingo_metrics_leios_vote_verify_seconds")
	assert.Equal(t, uint64(5), n, "each received vote is verified once")
	n, _ = gatheredMetric(
		t, reg, "dingo_metrics_leios_certificate_verify_seconds",
	)
	assert.Equal(t, uint64(1), n)
}

func TestDecodePQVoteListRequiresTheBitfieldToMatchTheList(t *testing.T) {
	t.Parallel()
	sig := bytes.Repeat([]byte{0xAA}, 8)
	list := func(ids ...uint16) []byte {
		body := make([]byte, 0, len(ids)*12)
		for _, id := range ids {
			body = binary.BigEndian.AppendUint16(body, id)
			body = binary.BigEndian.AppendUint16(body, uint16(len(sig)))
			body = append(body, sig...)
		}
		return append([]byte{0x01, 0xF3, 0x01, 0x02}, body...)
	}
	// Seats 0 and 1 set, only seat 0 listed: the counts differ although
	// every listed voter is set.
	_, err := decodePQVoteList([]byte{0b1100_0000}, list(0), 8)
	require.ErrorContains(t, err, "signers bitfield sets 2 seats but 1 votes are listed")
	_, err = decodePQVoteList([]byte{0b0100_0000}, list(0), 8)
	require.ErrorContains(t, err, "voter 0 is listed but not set")
	votes, err := decodePQVoteList([]byte{0b1100_0000}, list(0, 1), 8)
	require.NoError(t, err)
	require.Len(t, votes, 2)
}
