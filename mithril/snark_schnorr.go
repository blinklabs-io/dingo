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
//
// The signature schemes are ported from mithril-stm's
// signature_scheme/schnorr_signature, proof_system/halo2_snark/{message,
// eligibility,signer}.rs and protocol/participant/initializer.rs at Mithril
// release 2650.0.
// Mithril: Copyright 2022 Input Output (Hong Kong) Ltd., Apache-2.0.
// Modifications: translated from Rust to Go.

package mithril

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"

	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
)

// Domain separation tags: the ASCII tag as a big-endian integer, which is the
// reference's little-endian u64 limb literal.
func dstElement(tag string) fr.Element {
	var e fr.Element
	e.SetBigInt(new(big.Int).SetBytes([]byte(tag)))
	return e
}

var (
	dstUniqueSignature   = dstElement("SIGN_DST")
	dstStandardSignature = dstElement("STDS_DST")
	dstLottery           = dstElement("LOTT_DST")
	dstSnarkMerkleLeaf   = dstElement("SMLF_DST")
	dstSnarkMessage      = dstElement("SMSG_DST")
)

const proofOfBoundPossessionDST = "SCHNORR_POBP_DST"

// SnarkSigningKey is a signer's Jubjub Schnorr secret key for the SNARK
// proof system.
type SnarkSigningKey struct {
	sk *big.Int
}

// NewSnarkSigningKey generates a random signing key.
func NewSnarkSigningKey() (*SnarkSigningKey, error) {
	jubjubInit()
	for range 100 {
		raw := make([]byte, 64)
		if _, err := rand.Read(raw); err != nil {
			return nil, fmt.Errorf("reading randomness: %w", err)
		}
		k := new(big.Int).Mod(new(big.Int).SetBytes(raw), jubjubOrder)
		if k.Sign() != 0 {
			return &SnarkSigningKey{sk: k}, nil
		}
	}
	return nil, errors.New("could not generate a nonzero signing key")
}

// SnarkSigningKeyFromBytes decodes the 32-byte little-endian form returned by
// Bytes.
func SnarkSigningKeyFromBytes(raw []byte) (*SnarkSigningKey, error) {
	jubjubInit()
	k, err := scalarFromCanonicalLE(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid SNARK signing key: %w", err)
	}
	if k.Sign() == 0 {
		return nil, errors.New("invalid SNARK signing key: zero")
	}
	return &SnarkSigningKey{sk: k}, nil
}

// Bytes returns the 32-byte little-endian encoding of the secret key.
func (k *SnarkSigningKey) Bytes() []byte { return scalarToLE(k.sk) }

func scalarToLE(k *big.Int) []byte {
	be := k.FillBytes(make([]byte, 32))
	for i, j := 0, 31; i < j; i, j = i+1, j-1 {
		be[i], be[j] = be[j], be[i]
	}
	return be
}

func scalarFromCanonicalLE(raw []byte) (*big.Int, error) {
	if len(raw) != 32 {
		return nil, errors.New("scalar must be 32 bytes")
	}
	be := make([]byte, 32)
	for i := range raw {
		be[31-i] = raw[i]
	}
	k := new(big.Int).SetBytes(be)
	if k.Cmp(jubjubOrder) >= 0 {
		return nil, errors.New("scalar is not canonical")
	}
	return k, nil
}

// scalarFromBase reduces a base field element into the scalar field.
func scalarFromBase(e *fr.Element) *big.Int {
	return new(big.Int).Mod(new(big.Int).SetBytes(e.Marshal()), jubjubOrder)
}

// SnarkVerificationKey is a signer's Jubjub Schnorr verification key.
type SnarkVerificationKey struct {
	point jubjubPoint
}

// VerificationKey derives the verification key.
func (k *SnarkSigningKey) VerificationKey() *SnarkVerificationKey {
	jubjubInit()
	return &SnarkVerificationKey{point: jubjubMul(jubjubGenerator, k.sk)}
}

// Bytes returns the 64-byte canonical form, the u and v coordinates in
// little-endian: the bytes a signer's KES key signs and the Merkle leaf hashes.
func (v *SnarkVerificationKey) Bytes() []byte {
	return append(frToLE(&v.point.X), frToLE(&v.point.Y)...)
}

// Encode returns the aggregator wire form: hex of a JSON array holding the
// 32-byte compressed point.
func (v *SnarkVerificationKey) Encode() (string, error) {
	return encodeSTMJSON(jsonByteArray(jubjubEncode(v.point)))
}

// ParseSnarkVerificationKey decodes the wire form Encode writes.
func ParseSnarkVerificationKey(encoded string) (*SnarkVerificationKey, error) {
	raw, ok := decodePrimaryEncodedBytes(encoded)
	if !ok {
		return nil, errors.New("could not decode SNARK verification key")
	}
	var bytes []byte
	if err := jsonUnmarshalByteArray(raw, &bytes); err != nil {
		return nil, fmt.Errorf("SNARK verification key: %w", err)
	}
	p, err := jubjubDecode(bytes)
	if err != nil {
		return nil, fmt.Errorf("SNARK verification key: %w", err)
	}
	if !jubjubIsPrimeOrder(p) {
		return nil, errors.New("SNARK verification key is not a prime-order point")
	}
	return &SnarkVerificationKey{point: p}, nil
}

func randomNonzeroScalar() (*big.Int, error) {
	jubjubInit()
	for range 100 {
		raw := make([]byte, 64)
		if _, err := rand.Read(raw); err != nil {
			return nil, fmt.Errorf("reading randomness: %w", err)
		}
		k := new(big.Int).Mod(new(big.Int).SetBytes(raw), jubjubOrder)
		if k.Sign() != 0 {
			return k, nil
		}
	}
	return nil, errors.New("could not generate a nonzero scalar")
}

func pointCoordinates(points ...jubjubPoint) []fr.Element {
	out := make([]fr.Element, 0, 2*len(points))
	for _, p := range points {
		out = append(out, p.X, p.Y)
	}
	return out
}

// snarkUniqueSignature is a unique Schnorr signature: the commitment point
// is a deterministic function of the key and the message, which is what makes
// the signature usable as a lottery ticket.
type snarkUniqueSignature struct {
	commitment jubjubPoint
	response   *big.Int
	challenge  fr.Element
}

// Bytes returns commitment (compressed) || response || challenge.
func (s *snarkUniqueSignature) Bytes() []byte {
	out := jubjubEncode(s.commitment)
	out = append(out, scalarToLE(s.response)...)
	return append(out, frToLE(&s.challenge)...)
}

func (k *SnarkSigningKey) signUnique(
	msg []fr.Element,
	nonce *big.Int,
) *snarkUniqueSignature {
	jubjubInit()
	vk := k.VerificationKey()
	h := hashToJubjub(msg)
	commitment := jubjubMul(h, k.sk)
	r1 := jubjubMul(h, nonce)
	r2 := jubjubMul(jubjubGenerator, nonce)
	in := append(
		[]fr.Element{dstUniqueSignature},
		pointCoordinates(h, vk.point, commitment, r1, r2)...,
	)
	challenge := poseidonHash(in...)
	return &snarkUniqueSignature{
		commitment: commitment,
		response:   schnorrResponse(nonce, &challenge, k.sk),
		challenge:  challenge,
	}
}

// schnorrResponse is nonce - challenge*sk modulo the group order.
func schnorrResponse(nonce *big.Int, challenge *fr.Element, sk *big.Int) *big.Int {
	r := new(big.Int).Mul(scalarFromBase(challenge), sk)
	r.Sub(nonce, r)
	return r.Mod(r, jubjubOrder)
}

// snarkStandardSignature is a plain Schnorr signature.
type snarkStandardSignature struct {
	response  *big.Int
	challenge fr.Element
}

// Bytes returns response || challenge.
func (s *snarkStandardSignature) Bytes() []byte {
	return append(scalarToLE(s.response), frToLE(&s.challenge)...)
}

func (k *SnarkSigningKey) signStandard(
	msg []fr.Element,
	nonce *big.Int,
) *snarkStandardSignature {
	jubjubInit()
	vk := k.VerificationKey()
	r := jubjubMul(jubjubGenerator, nonce)
	in := append(
		[]fr.Element{dstStandardSignature},
		pointCoordinates(vk.point, r)...,
	)
	in = append(in, msg...)
	challenge := poseidonHash(in...)
	return &snarkStandardSignature{
		response:  schnorrResponse(nonce, &challenge, k.sk),
		challenge: challenge,
	}
}

func (v *SnarkVerificationKey) verifyStandard(
	msg []fr.Element,
	sig *snarkStandardSignature,
) bool {
	jubjubInit()
	if !jubjubIsPrimeOrder(v.point) {
		return false
	}
	c := scalarFromBase(&sig.challenge)
	r := jubjubAdd(jubjubMul(jubjubGenerator, sig.response), jubjubMul(v.point, c))
	in := append(
		[]fr.Element{dstStandardSignature},
		pointCoordinates(v.point, r)...,
	)
	in = append(in, msg...)
	again := poseidonHash(in...)
	return again.Equal(&sig.challenge)
}

// ProofOfBoundPossessionPrefix is the SHA-256 of the stake, the registration
// epoch and the pool ID that binds a proof of possession to one registration.
func ProofOfBoundPossessionPrefix(stake, epoch uint64, pool [28]byte) [32]byte {
	h := sha256.New()
	for _, v := range []uint64{stake, epoch} {
		h.Write(binary.BigEndian.AppendUint64(nil, v))
	}
	h.Write(pool[:])
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func proofOfBoundPossessionMessage(
	prefix [32]byte,
	vk *SnarkVerificationKey,
) []fr.Element {
	h := sha256.New()
	h.Write([]byte(proofOfBoundPossessionDST))
	h.Write(prefix[:])
	h.Write(vk.Bytes())
	return []fr.Element{frFromLE(h.Sum(nil))}
}

// ProofOfBoundPossession signs the verification key under prefix, proving
// the registrant holds the secret key and binding it to that registration.
func (k *SnarkSigningKey) ProofOfBoundPossession(prefix [32]byte) ([]byte, error) {
	nonce, err := randomNonzeroScalar()
	if err != nil {
		return nil, err
	}
	return k.proofOfBoundPossession(prefix, nonce).Bytes(), nil
}

func (k *SnarkSigningKey) proofOfBoundPossession(
	prefix [32]byte,
	nonce *big.Int,
) *snarkStandardSignature {
	return k.signStandard(
		proofOfBoundPossessionMessage(prefix, k.VerificationKey()),
		nonce,
	)
}

// VerifyProofOfBoundPossession checks a proof ProofOfBoundPossession made.
func (v *SnarkVerificationKey) VerifyProofOfBoundPossession(
	prefix [32]byte,
	proof []byte,
) error {
	jubjubInit()
	if len(proof) != 64 {
		return fmt.Errorf("proof of bound possession is %d bytes, want 64", len(proof))
	}
	response, err := scalarFromCanonicalLE(proof[:32])
	if err != nil {
		return fmt.Errorf("proof of bound possession response: %w", err)
	}
	challenge, ok := frCanonicalFromLE(proof[32:])
	if !ok {
		return errors.New("proof of bound possession challenge is not canonical")
	}
	sig := &snarkStandardSignature{response: response, challenge: challenge}
	if !v.verifyStandard(proofOfBoundPossessionMessage(prefix, v), sig) {
		return errors.New("proof of bound possession does not verify")
	}
	return nil
}

// buildSnarkMessage is build_snark_message: the registration's Merkle root as
// a field element and the signed message hashed to one. A 32-byte message is
// taken as is, any other must be 64 hex digits.
func buildSnarkMessage(root, message []byte) ([]fr.Element, error) {
	rootElem, ok := frCanonicalFromLE(root)
	if !ok {
		return nil, errors.New("merkle tree commitment is not a field element")
	}
	var msg [32]byte
	// The length is checked before decoding: hex.Decode writes into msg
	// without regard to its size.
	switch {
	case len(message) == 32:
		copy(msg[:], message)
	case len(message) == 64:
		if _, err := hex.Decode(msg[:], message); err != nil {
			return nil, fmt.Errorf("snark message is not hex: %w", err)
		}
	default:
		return nil, errors.New("snark message must be 32 bytes or 64 hex digits")
	}
	var low, high fr.Element
	low.SetBigInt(littleEndianInt(msg[:16]))
	high.SetBigInt(littleEndianInt(msg[16:]))
	return []fr.Element{
		rootElem,
		poseidonHash(dstSnarkMessage, low, high),
	}, nil
}

func littleEndianInt(le []byte) *big.Int {
	be := make([]byte, len(le))
	for i := range le {
		be[len(le)-1-i] = le[i]
	}
	return new(big.Int).SetBytes(be)
}

func lotteryPrefix(msg []fr.Element) fr.Element {
	return poseidonHash(append([]fr.Element{dstLottery}, msg...)...)
}

// snarkWinsLottery reports whether the signature wins any lottery index below
// m for the target.
func snarkWinsLottery(
	m uint64,
	msg []fr.Element,
	sig *snarkUniqueSignature,
	target *fr.Element,
) bool {
	prefix := lotteryPrefix(msg)
	for index := range m {
		var idx fr.Element
		idx.SetUint64(index)
		ev := poseidonHash(prefix, sig.commitment.X, sig.commitment.Y, idx)
		if ev.Cmp(target) <= 0 {
			return true
		}
	}
	return false
}

// jsonUnmarshalByteArray reads a JSON array of numbers into bytes, the form
// jsonByteArray writes.
func jsonUnmarshalByteArray(raw []byte, out *[]byte) error {
	var values []int
	if err := json.Unmarshal(raw, &values); err != nil {
		return err
	}
	bytes := make([]byte, len(values))
	for i, v := range values {
		if v < 0 || v > 255 {
			return errors.New("byte array element out of range")
		}
		bytes[i] = byte(v)
	}
	*out = bytes
	return nil
}
