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
// The registration and lottery target are ported from mithril-stm's
// protocol/key_registration/{register,closed_registration_entry}.rs,
// proof_system/halo2_snark/{eligibility,aggregate_key}.rs and
// membership_commitment/merkle_tree at Mithril release 2650.0, and
// Ratio::approximate_float from num-rational 0.4.2.
// Mithril: Copyright 2022 Input Output (Hong Kong) Ltd., Apache-2.0.
// Modifications: translated from Rust to Go.

package mithril

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"

	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
)

const (
	// snarkTaylorIterations is TAYLOR_EXPANSION_ITERATIONS.
	snarkTaylorIterations = 30
)

// SnarkRegistrationParty is a registered signer as the SNARK closed
// registration sees it: the pool's stake, its STM (BLS) verification key
// that orders ties, and its Jubjub verification key, if it registered one.
type SnarkRegistrationParty struct {
	Stake uint64
	// BLSVerificationKey is the 96-byte compressed STM verification key.
	BLSVerificationKey []byte
	// SnarkVerificationKey is nil for a signer without a SNARK key.
	SnarkVerificationKey *SnarkVerificationKey
}

type snarkEntry struct {
	stake  uint64
	bls    []byte
	vk     *SnarkVerificationKey
	target fr.Element
}

// SnarkClosedRegistration is the closed registration of the signers that
// registered a SNARK key: their Merkle tree of verification keys and lottery
// targets, ordered as the reference orders them.
type SnarkClosedRegistration struct {
	entries    []snarkEntry
	root       []byte
	totalStake uint64
	nodes      [][]byte
}

// NewSnarkClosedRegistration closes the registration of parties for the
// protocol parameters. Only parties with a SNARK key take part; a key held by
// several parties belongs to the one that orders last. It fails when no party
// has a SNARK key or their stake is zero, which is how a registration with no
// SNARK commitment shows.
func NewSnarkClosedRegistration(
	parties []SnarkRegistrationParty,
	params ProtocolParameters,
) (*SnarkClosedRegistration, error) {
	if err := params.Validate(); err != nil {
		return nil, err
	}
	all := slices.Clone(parties)
	slices.SortStableFunc(all, compareSnarkParties)
	all = slices.CompactFunc(all, func(a, b SnarkRegistrationParty) bool {
		return compareSnarkParties(a, b) == 0
	})
	seen := make(map[string]struct{}, len(all))
	var kept []SnarkRegistrationParty
	for i := len(all) - 1; i >= 0; i-- {
		p := all[i]
		if p.SnarkVerificationKey == nil {
			continue
		}
		key := string(p.SnarkVerificationKey.Bytes())
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		kept = append(kept, p)
	}
	if len(kept) == 0 {
		return nil, errors.New("no signer registered a SNARK key")
	}
	slices.Reverse(kept)
	reg := &SnarkClosedRegistration{entries: make([]snarkEntry, len(kept))}
	for _, p := range kept {
		if reg.totalStake+p.Stake < reg.totalStake {
			return nil, errors.New("total stake overflows uint64")
		}
		reg.totalStake += p.Stake
	}
	if reg.totalStake == 0 {
		return nil, errors.New("total stake of the SNARK registration is zero")
	}
	for i, p := range kept {
		target, err := snarkLotteryTarget(params.PhiF, p.Stake, reg.totalStake)
		if err != nil {
			return nil, err
		}
		reg.entries[i] = snarkEntry{
			stake: p.Stake, bls: p.BLSVerificationKey,
			vk: p.SnarkVerificationKey, target: target,
		}
	}
	reg.buildTree()
	return reg, nil
}

func compareSnarkParties(a, b SnarkRegistrationParty) int {
	if c := cmp.Compare(a.Stake, b.Stake); c != 0 {
		return c
	}
	if c := bytes.Compare(a.BLSVerificationKey, b.BLSVerificationKey); c != 0 {
		return c
	}
	switch {
	case a.SnarkVerificationKey == nil && b.SnarkVerificationKey == nil:
		return 0
	case a.SnarkVerificationKey == nil:
		return -1
	case b.SnarkVerificationKey == nil:
		return 1
	}
	return bytes.Compare(a.SnarkVerificationKey.Bytes(), b.SnarkVerificationKey.Bytes())
}

func (r *SnarkClosedRegistration) leafHash(e *snarkEntry) []byte {
	return (&poseidonDigest{}).
		update(frToLE(&dstSnarkMerkleLeaf)).
		update(e.vk.Bytes()).
		update(frToLE(&e.target)).
		sum()
}

// buildTree lays the tree out as a heap over the leaves, padded to a power of
// two with the hash of a single zero byte for missing children.
func (r *SnarkClosedRegistration) buildTree() {
	n := len(r.entries)
	nextPow2 := 1
	for nextPow2 < n {
		nextPow2 <<= 1
	}
	numNodes := n + nextPow2 - 1
	nodes := make([][]byte, numNodes)
	leafOffset := numNodes - n
	for i := range r.entries {
		nodes[leafOffset+i] = r.leafHash(&r.entries[i])
	}
	zero := (&poseidonDigest{}).update([]byte{0}).sum()
	child := func(idx int) []byte {
		if idx < numNodes {
			return nodes[idx]
		}
		return zero
	}
	for i := leafOffset - 1; i >= 0; i-- {
		nodes[i] = (&poseidonDigest{}).
			update(child(2*i + 1)).
			update(child(2*i + 2)).
			sum()
	}
	r.nodes = nodes
	r.root = nodes[0]
}

// SignerIndex returns the position of the SNARK key among the registration's
// leaves, its lottery target, and whether the key is registered.
func (r *SnarkClosedRegistration) SignerIndex(
	vk *SnarkVerificationKey,
) (index uint64, target fr.Element, ok bool) {
	want := vk.Bytes()
	for i := range r.entries {
		if bytes.Equal(r.entries[i].vk.Bytes(), want) {
			return uint64(i), r.entries[i].target, true
		}
	}
	return 0, target, false
}

// AggregateVerificationKey returns the aggregator wire form of the
// registration's commitment: hex of the versioned CBOR encoding of the
// Merkle root and total stake.
func (r *SnarkClosedRegistration) AggregateVerificationKey() string {
	return hexString(encodeSnarkAVKCBOR(r.root, r.totalStake))
}

func hexString(b []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, 0, 2*len(b))
	for _, c := range b {
		out = append(out, digits[c>>4], digits[c&0xf])
	}
	return string(out)
}

// encodeSnarkAVKCBOR is AggregateVerificationKeyForSnark::to_bytes: the CBOR
// v1 prefix and a map holding the commitment (the root as an array of
// integers and an empty hasher marker) and the total stake.
func encodeSnarkAVKCBOR(root []byte, totalStake uint64) []byte {
	out := []byte{codecVersionCBORV1, 0xa2}
	out = cborText(out, "merkle_tree_commitment")
	out = append(out, 0xa2)
	out = cborText(out, "root")
	out = cborUint(out, 4, uint64(len(root)))
	for _, b := range root {
		out = cborUint(out, 0, uint64(b))
	}
	out = cborText(out, "hasher")
	out = append(out, 0xf6)
	out = cborText(out, "total_stake")
	return cborUint(out, 0, totalStake)
}

func cborText(out []byte, s string) []byte {
	out = cborUint(out, 3, uint64(len(s)))
	return append(out, s...)
}

func cborUint(out []byte, major byte, v uint64) []byte {
	m := major << 5
	var be [8]byte
	binary.BigEndian.PutUint64(be[:], v)
	switch {
	case v < 24:
		return append(out, m|be[7])
	case v <= math.MaxUint8:
		return append(out, m|24, be[7])
	case v <= math.MaxUint16:
		return append(append(out, m|25), be[6:]...)
	case v <= math.MaxUint32:
		return append(append(out, m|26), be[4:]...)
	}
	return append(append(out, m|27), be[:]...)
}

// snarkLotteryTarget is compute_target_value_for_snark_lottery: the
// Jubjub-base-field threshold below which an evaluation wins, scaled to the
// stake share as p * (1 - (1-phi)^(stake/total)) with the reference's
// truncated Taylor series.
func snarkLotteryTarget(
	phiF float64,
	stake, totalStake uint64,
) (fr.Element, error) {
	var target fr.Element
	if totalStake == 0 {
		return target, errors.New("total stake is zero")
	}
	modulus := fr.Modulus()
	if math.Abs(phiF-1.0) < float64Epsilon {
		target.SetBigInt(new(big.Int).Sub(modulus, big.NewInt(1)))
		return target, nil
	}
	if !(phiF > 0.0 && phiF <= 1.0) {
		return target, fmt.Errorf("phi_f %v is out of range", phiF)
	}
	num, den, ok := approximateFloat(phiF)
	if !ok {
		return target, errors.New("phi_f cannot be approximated as a ratio")
	}
	ln := lnOnePlusTaylor(snarkTaylorIterations, num, den)
	w := new(big.Rat).SetFrac(
		new(big.Int).SetUint64(stake), new(big.Int).SetUint64(totalStake),
	)
	cw := new(big.Rat).Mul(ln, w)
	en, ed, _ := exponentialApproximation(
		0, snarkTaylorIterations, cw.Num(), cw.Denom(),
	)
	exp := new(big.Rat).SetFrac(en, ed)
	mod := new(big.Rat).SetInt(modulus)
	t := new(big.Rat).Sub(mod, new(big.Rat).Mul(mod, exp))
	target.SetBigInt(new(big.Int).Quo(t.Num(), t.Denom()))
	return target, nil
}

// lnOnePlusTaylor returns -sum_{i=1..iterations} (a/b)^i / i, the series of
// ln(1 - a/b).
func lnOnePlusTaylor(iterations int, a, b *big.Int) *big.Rat {
	numerator := new(big.Int).Set(a)
	denominator := new(big.Int).Set(b)
	acc := new(big.Rat).SetFrac(a, b)
	for i := 2; i <= iterations; i++ {
		numerator.Mul(numerator, a)
		denominator.Mul(denominator, b)
		d := new(big.Int).Mul(denominator, big.NewInt(int64(i)))
		acc.Add(acc, new(big.Rat).SetFrac(numerator, d))
	}
	return acc.Neg(acc)
}

// exponentialApproximation is exponential_approximation: a binary-splitting
// evaluation of the first lastTerm terms of exp(a/b).
func exponentialApproximation(
	firstTerm, lastTerm int,
	a, b *big.Int,
) (num, den, aux *big.Int) {
	if lastTerm-firstTerm == 1 {
		if firstTerm == 0 {
			return big.NewInt(1), big.NewInt(1), big.NewInt(1)
		}
		return new(big.Int).Set(a),
			new(big.Int).Mul(b, big.NewInt(int64(firstTerm))),
			new(big.Int).Set(a)
	}
	middle := (firstTerm + lastTerm) / 2
	nl, dl, al := exponentialApproximation(firstTerm, middle, a, b)
	nr, dr, ar := exponentialApproximation(middle, lastTerm, a, b)
	num = new(big.Int).Mul(nl, dr)
	num.Add(num, new(big.Int).Mul(al, nr))
	return num, new(big.Int).Mul(dl, dr), new(big.Int).Mul(al, ar)
}

// approximateFloat is Ratio::<i64>::approximate_float for a positive value:
// the continued fraction expansion stopped at 30 terms, an error under 1e-19
// or the i64 range.
func approximateFloat(val float64) (num, den *big.Int, ok bool) {
	if val < 0 || math.IsNaN(val) {
		return nil, nil, false
	}
	const maxError = 10e-20
	maxInt := big.NewInt(math.MaxInt64)
	maxF := float64(math.MaxInt64)
	epsilon := 1 / maxF
	if val > maxF {
		return nil, nil, false
	}
	q := val
	n0, d0 := big.NewInt(0), big.NewInt(1)
	n1, d1 := big.NewInt(1), big.NewInt(0)
	for range 30 {
		if math.IsNaN(q) || q >= maxF || q <= -maxF {
			break
		}
		a := big.NewInt(int64(q))
		f := q - float64(a.Int64())
		if a.Sign() != 0 {
			limit := new(big.Int).Quo(maxInt, a)
			an1 := new(big.Int).Mul(a, n1)
			ad1 := new(big.Int).Mul(a, d1)
			if n1.Cmp(limit) > 0 || d1.Cmp(limit) > 0 ||
				an1.Cmp(new(big.Int).Sub(maxInt, n0)) > 0 ||
				ad1.Cmp(new(big.Int).Sub(maxInt, d0)) > 0 {
				break
			}
		}
		n := new(big.Int).Add(new(big.Int).Mul(a, n1), n0)
		d := new(big.Int).Add(new(big.Int).Mul(a, d1), d0)
		n0, d0 = n1, d1
		n1, d1 = new(big.Int).Set(n), new(big.Int).Set(d)
		if g := new(big.Int).GCD(nil, nil, n1, d1); g.Sign() != 0 {
			n1.Quo(n1, g)
			d1.Quo(d1, g)
		}
		nf, _ := new(big.Float).SetInt(n).Float64()
		df, _ := new(big.Float).SetInt(d).Float64()
		if math.Abs(nf/df-val) < maxError {
			break
		}
		if f < epsilon {
			break
		}
		q = 1 / f
	}
	if d1.Sign() == 0 {
		return nil, nil, false
	}
	return n1, d1, true
}

// float64Epsilon is Rust's f64::EPSILON.
const float64Epsilon = 2.220446049250313e-16

// NewSnarkRegistrationParty joins a registered signer's STM verification key
// and stake with the SNARK key it registered, which is nil for a signer that
// registered none.
func NewSnarkRegistrationParty(
	party MithrilStakeDistributionParty,
	vk *SnarkVerificationKey,
) (SnarkRegistrationParty, error) {
	bls, err := parseSTMSignerVerificationKey(party.VerificationKey)
	if err != nil {
		return SnarkRegistrationParty{}, fmt.Errorf(
			"signer %q verification key: %w", party.PartyID, err,
		)
	}
	return SnarkRegistrationParty{
		Stake: party.Stake, BLSVerificationKey: bls, SnarkVerificationKey: vk,
	}, nil
}
