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
// The curve encoding, subgroup generator and hash-to-curve map are ported
// from midnight-curves 0.3.1 (src/jubjub/curve.rs) and midnight-circuits
// 7.2.2 (src/ecc/hash_to_curve), as used by mithril-stm at Mithril release
// 2650.0.
// midnight-*: Copyright (C) Midnight Foundation, Apache-2.0.
// Modifications: translated from Rust to Go.

package mithril

import (
	"errors"
	"math/big"
	"sync"

	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
	"github.com/consensys/gnark-crypto/ecc/bls12-381/twistededwards"
)

// jubjubPoint is a point of the Jubjub twisted Edwards curve
// (-u^2 + v^2 = 1 + d u^2 v^2 over the BLS12-381 scalar field).
type jubjubPoint = twistededwards.PointAffine

var (
	jubjubOnce      sync.Once
	jubjubOrder     *big.Int
	jubjubGenerator jubjubPoint
	jubjubD         fr.Element

	svdwZ, svdwA, svdwB, montJ, montK fr.Element
	svdwC1, svdwC2, svdwC3, svdwC4    fr.Element
)

func limbsToFr(limbs [4]uint64) fr.Element {
	n := new(big.Int)
	for i := 3; i >= 0; i-- {
		n.Lsh(n, 64)
		n.Or(n, new(big.Int).SetUint64(limbs[i]))
	}
	var e fr.Element
	e.SetBigInt(n)
	return e
}

func frIsOdd(e *fr.Element) bool { return e.Bytes()[31]&1 == 1 }

func jubjubInit() {
	jubjubOnce.Do(func() {
		params := twistededwards.GetEdwardsCurve()
		jubjubOrder = new(big.Int).Set(&params.Order)
		jubjubD = params.D

		// The subgroup generator is the cofactor multiple of the point with
		// the lowest positive v-coordinate.
		var g0 jubjubPoint
		g0.X = limbsToFr([4]uint64{
			0xe4b3d35df1a7adfe, 0xcaf55d1b29bf81af,
			0x8b0f03ddd60a8187, 0x62edcbb8bf3787c8,
		})
		g0.Y.SetUint64(11)
		jubjubGenerator = mulByCofactor(g0)

		svdwZ = limbsToFr([4]uint64{
			0xfffffffeffffffff, 0x53bda402fffe5bfe,
			0x3339d80809a1d805, 0x73eda753299d7d48,
		})
		svdwA = limbsToFr([4]uint64{
			0xc50d34dcd4c20942, 0x20535e745e639334,
			0x976220a0378a2328, 0x739e8acf6e7266e8,
		})
		svdwB = limbsToFr([4]uint64{
			0x7120c33b4c6628e1, 0xbbf51483ff8366ac,
			0xf4c60001b55614b0, 0x6ae5ca3c3f667667,
		})
		montJ = limbsToFr([4]uint64{0xa002, 0, 0, 0})
		montK = limbsToFr([4]uint64{
			0xfffffffeffff5ffd, 0x53bda402fffe5bfe,
			0x3339d80809a1d805, 0x73eda753299d7d48,
		})

		var one, two, three, four, t fr.Element
		one.SetOne()
		two.SetUint64(2)
		three.SetUint64(3)
		four.SetUint64(4)
		svdwC1 = svdwG(&svdwZ)
		var twoInv fr.Element
		twoInv.Inverse(&two)
		svdwC2.Neg(&svdwZ)
		svdwC2.Mul(&svdwC2, &twoInv)
		var den, a fr.Element
		den.Square(&svdwZ)
		den.Mul(&den, &three)
		t.Mul(&four, &svdwA)
		den.Add(&den, &t)
		a.Neg(&svdwC1)
		a.Mul(&a, &den)
		root := new(fr.Element).Sqrt(&a)
		if root == nil {
			panic("hash-to-curve parameter c3 has no square root")
		}
		if frIsOdd(root) {
			root.Neg(root)
		}
		svdwC3 = *root
		var inv fr.Element
		inv.Inverse(&den)
		svdwC4.Neg(&four)
		svdwC4.Mul(&svdwC4, &svdwC1)
		svdwC4.Mul(&svdwC4, &inv)
	})
}

func svdwG(x *fr.Element) fr.Element {
	var r fr.Element
	r.Square(x)
	r.Add(&r, &svdwA)
	r.Mul(&r, x)
	r.Add(&r, &svdwB)
	return r
}

func jubjubAdd(a, b jubjubPoint) jubjubPoint {
	var r jubjubPoint
	r.Add(&a, &b)
	return r
}

func jubjubMul(p jubjubPoint, k *big.Int) jubjubPoint {
	var r jubjubPoint
	r.ScalarMultiplication(&p, k)
	return r
}

func mulByCofactor(p jubjubPoint) jubjubPoint {
	for range 3 {
		p.Double(&p)
	}
	return p
}

// jubjubIsPrimeOrder reports whether p lies in the prime-order subgroup and
// is not the identity.
func jubjubIsPrimeOrder(p jubjubPoint) bool {
	jubjubInit()
	if p.IsZero() || !p.IsOnCurve() {
		return false
	}
	r := jubjubMul(p, jubjubOrder)
	return r.IsZero()
}

// jubjubEncode is the 32-byte compressed form: the v coordinate in
// little-endian with the parity of u in the top bit.
func jubjubEncode(p jubjubPoint) []byte {
	out := frToLE(&p.Y)
	out[31] |= byte(p.X.Bytes()[31]&1) << 7
	return out
}

// jubjubDecode reads the compressed form, rejecting non-canonical
// encodings, points off the curve and points outside the prime-order
// subgroup.
func jubjubDecode(b []byte) (jubjubPoint, error) {
	jubjubInit()
	var none jubjubPoint
	if len(b) != 32 {
		return none, errors.New("jubjub point must be 32 bytes")
	}
	raw := append([]byte(nil), b...)
	sign := raw[31] >> 7
	raw[31] &= 0x7f
	v, ok := frCanonicalFromLE(raw)
	if !ok {
		return none, errors.New("jubjub point coordinate is not canonical")
	}
	var v2, num, den, one fr.Element
	one.SetOne()
	v2.Square(&v)
	num.Sub(&v2, &one)
	den.Mul(&v2, &jubjubD)
	den.Add(&den, &one)
	den.Inverse(&den)
	num.Mul(&num, &den)
	u := new(fr.Element).Sqrt(&num)
	if u == nil {
		return none, errors.New("jubjub point is not on the curve")
	}
	flip := (u.Bytes()[31] & 1) != sign
	if flip {
		if u.IsZero() {
			return none, errors.New("jubjub point encoding is not canonical")
		}
		u.Neg(u)
	}
	p := jubjubPoint{X: *u, Y: v}
	if !isTorsionFree(p) {
		return none, errors.New("jubjub point is not in the prime-order subgroup")
	}
	return p, nil
}

// isTorsionFree reports whether r times p is the identity; the identity
// itself is torsion free.
func isTorsionFree(p jubjubPoint) bool {
	jubjubInit()
	r := jubjubMul(p, jubjubOrder)
	return r.IsZero()
}

// hashToJubjub is HashToCurveGadget::hash_to_curve over Poseidon: the sponge
// absorbs the inputs and its first two outputs are each mapped to the curve
// and summed.
func hashToJubjub(in []fr.Element) jubjubPoint {
	jubjubInit()
	s := newPoseidonSponge(-1)
	s.absorb(in...)
	x1 := s.squeeze()
	x2 := s.squeeze()
	return jubjubAdd(mapToJubjub(&x1), mapToJubjub(&x2))
}

// mapToJubjub is MapToCurveCPU for Jubjub: the Shallue-van de Woestijne map
// to a Weierstrass model, then through Montgomery form to Edwards, then
// cofactor clearing.
func mapToJubjub(u *fr.Element) jubjubPoint {
	var one, tv1, tv2, tv3, tv4 fr.Element
	one.SetOne()
	tv1.Square(u)
	tv1.Mul(&tv1, &svdwC1)
	tv2.Add(&one, &tv1)
	tv1.Sub(&one, &tv1)
	tv3.Mul(&tv1, &tv2)
	tv3.Inverse(&tv3) // zero maps to zero
	tv4.Mul(u, &tv1)
	tv4.Mul(&tv4, &tv3)
	tv4.Mul(&tv4, &svdwC3)
	var x1, x2, x3 fr.Element
	x1.Sub(&svdwC2, &tv4)
	gx1 := svdwG(&x1)
	e1 := gx1.Legendre() != -1
	x2.Add(&svdwC2, &tv4)
	gx2 := svdwG(&x2)
	e2 := gx2.Legendre() != -1 && !e1
	x3.Square(&tv2)
	x3.Mul(&x3, &tv3)
	x3.Square(&x3)
	x3.Mul(&x3, &svdwC4)
	x3.Add(&x3, &svdwZ)
	x := x3
	if e1 {
		x = x1
	}
	if e2 {
		x = x2
	}
	gx := svdwG(&x)
	y := new(fr.Element).Sqrt(&gx)
	if y == nil {
		panic("hash-to-curve: no square root on the Weierstrass curve")
	}
	if frIsOdd(u) != frIsOdd(y) {
		y.Neg(y)
	}

	// Weierstrass to Montgomery.
	var three, threeInv, xm, ym fr.Element
	three.SetUint64(3)
	threeInv.Inverse(&three)
	xm.Mul(&x, &montK)
	var jOver3 fr.Element
	jOver3.Mul(&montJ, &threeInv)
	xm.Sub(&xm, &jOver3)
	ym.Mul(y, &montK)

	// Montgomery to Edwards.
	var t1, t2, xe, ye fr.Element
	t1.Add(&xm, &one)
	t2.Mul(&t1, &ym)
	t2.Inverse(&t2)
	xe.Mul(&t2, &t1)
	xe.Mul(&xe, &xm)
	ye.Mul(&t2, &ym)
	t1.Sub(&xm, &one)
	ye.Mul(&ye, &t1)
	if t2.IsZero() {
		ye.SetOne()
	}
	return mulByCofactor(jubjubPoint{X: xe, Y: ye})
}
