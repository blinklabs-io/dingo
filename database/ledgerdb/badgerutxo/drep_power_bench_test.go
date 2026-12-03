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

package badgerutxo_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/stretchr/testify/require"
)

// benchAgg sums an output's lovelace (cbor bytes 4 to 8) under its 4-byte
// credential id.
func benchAgg(cbor []byte) ([]byte, uint64, bool) {
	if len(cbor) != 8 {
		return nil, 0, false
	}
	return cbor[:4], uint64(binary.BigEndian.Uint32(cbor[4:])), true
}

var benchCodec = badgerutxo.StakeKeyCodec{
	Parse: func(k []byte) (uint8, []byte, bool) {
		if len(k) != 4 {
			return 0, nil, false
		}
		return 0, append(bytes.Clone(k), make([]byte, 24)...), true
	},
	Key: func(_ uint8, cred []byte) []byte { return bytes.Clone(cred[:4]) },
}

func benchCred(i int) []byte {
	return binary.BigEndian.AppendUint32(make([]byte, 0, 28), uint32(i)) //nolint:gosec // a bench index
}

func benchOutput(cred, n int, amount uint32) badgerutxo.Output {
	cbor := binary.BigEndian.AppendUint32(nil, uint32(cred)) //nolint:gosec // a bench index
	cbor = binary.BigEndian.AppendUint32(cbor, amount)
	return badgerutxo.Output{Ref: ref(byte(n), uint32(n>>8)), Cbor: cbor} //nolint:gosec // a bench index
}

// benchStore holds delegators accounts, each with one output, spread over 64
// DReps, the i-th with CIP-0163 expiration epoch i/64%16. With power it keeps the
// maintained rows.
func benchStore(b *testing.B, delegators int, power bool) *badgerutxo.Store {
	b.Helper()
	opts := []badgerutxo.Option{badgerutxo.WithAggregator(benchAgg)}
	if power {
		opts = append(opts, badgerutxo.WithStakeKeyCodec(benchCodec))
	}
	s, err := badgerutxo.Open(b.TempDir(), opts...)
	require.NoError(b, err)
	b.Cleanup(func() { _ = s.Close() })
	require.NoError(b, s.Bootstrap(point(1, 1), func(put func(badgerutxo.Output) error) error {
		for i := range delegators {
			o := benchOutput(i, 0, 1000)
			o.Ref = badgerutxo.NewRef(binary.BigEndian.AppendUint32(make([]byte, 28), uint32(i)), 0) //nolint:gosec // a bench index
			if err := put(o); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(b, s.LoadAccounts(func(put func(badgerutxo.AccountRow) error) error {
		for i := range delegators {
			err := put(badgerutxo.AccountRow{
				Key: benchCred(i), Active: true, Reward: 5,
				Drep: []byte{byte(i % 64), 1}, ExpirationEpoch: uint64(i / 64 % 16),
			})
			if err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(b, s.LoadRewardOutputs(func(func(k, v []byte) error) error { return nil }))
	require.NoError(b, s.EnsureDRepPower())
	return s
}

func benchRef(i int) badgerutxo.Ref { return benchRefGen(i, 0) }

func benchRefGen(i int, gen uint32) badgerutxo.Ref {
	return badgerutxo.NewRef(binary.BigEndian.AppendUint32(make([]byte, 28), uint32(i)), gen) //nolint:gosec // a bench index
}

// BenchmarkDRepPowerBoundaryRead compares the maintained read of every DRep's
// power with summing each delegator's stake and reward, ungated and with the
// CIP-0163 gate at epoch 8, which leaves out the accounts expiring at 1 to 7.
func BenchmarkDRepPowerBoundaryRead(b *testing.B) {
	const gate = 8
	for _, n := range []int{10_000, 100_000} {
		s := benchStore(b, n, true)
		for d := range 64 {
			drep := []byte{byte(d), 1}
			var want uint64
			require.NoError(b, s.AccountsByDrep(0, drep, func(r badgerutxo.AccountRow) error {
				if r.ExpirationEpoch != 0 && r.ExpirationEpoch < gate {
					return nil
				}
				sum, err := s.Sum(benchCodec.Key(0, r.Key))
				want += sum + r.Reward
				return err
			}))
			_, err := s.ViewDRepPower(func(v *badgerutxo.DRepPowerView) error {
				got, _, err := v.Power(0, drep, nil, gate)
				if err != nil {
					return err
				}
				require.Equal(b, want, got, "DRep %d", d)
				return nil
			})
			require.NoError(b, err)
		}
		b.Run(fmt.Sprintf("maintained-gated/%d", n), func(b *testing.B) {
			for b.Loop() {
				ok, err := s.ViewDRepPower(func(v *badgerutxo.DRepPowerView) error {
					for d := range 64 {
						if _, _, err := v.Power(0, []byte{byte(d), 1}, nil, gate); err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil || !ok {
					b.Fatal(err, ok)
				}
			}
		})
		b.Run(fmt.Sprintf("sum-gated/%d", n), func(b *testing.B) {
			for b.Loop() {
				for d := range 64 {
					var total uint64
					err := s.AccountsByDrep(0, []byte{byte(d), 1}, func(r badgerutxo.AccountRow) error {
						if r.ExpirationEpoch != 0 && r.ExpirationEpoch < gate {
							return nil
						}
						sum, err := s.Sum(benchCodec.Key(0, r.Key))
						total += sum + r.Reward
						return err
					})
					if err != nil || total == 0 {
						b.Fatal(err, total)
					}
				}
			}
		})
		b.Run(fmt.Sprintf("maintained/%d", n), func(b *testing.B) {
			for b.Loop() {
				for d := range 64 {
					_, _, ok, err := s.DRepPower(0, []byte{byte(d), 1})
					if err != nil || !ok {
						b.Fatal(err, ok)
					}
				}
			}
		})
		b.Run(fmt.Sprintf("sum/%d", n), func(b *testing.B) {
			for b.Loop() {
				for d := range 64 {
					var total uint64
					err := s.AccountsByDrep(0, []byte{byte(d), 1}, func(r badgerutxo.AccountRow) error {
						sum, err := s.Sum(benchCodec.Key(0, r.Key))
						total += sum + r.Reward
						return err
					})
					if err != nil || total == 0 {
						b.Fatal(err, total)
					}
				}
			}
		})
	}
}

// BenchmarkDRepPowerBlockBatch applies a block of 200 output moves over
// delegated credentials, with and without the maintained rows.
func BenchmarkDRepPowerBlockBatch(b *testing.B) {
	const delegators, moves = 100_000, 200
	for _, power := range []bool{false, true} {
		s := benchStore(b, delegators, power)
		b.Run(fmt.Sprintf("power=%v", power), func(b *testing.B) {
			slot := uint64(10)
			next := 0
			// gen is the output index of each credential's live output; every
			// move spends it for one worth more, so the credential's stake
			// changes and the maintained DRep rows must follow.
			gen := make([]uint32, delegators)
			for b.Loop() {
				var ch badgerutxo.Change
				ch.Point = point(slot, byte(slot))
				for range moves {
					i := next % delegators
					next++
					ch.Removed = append(ch.Removed, benchRefGen(i, gen[i]))
					gen[i]++
					o := benchOutput(i, 0, 1000+gen[i])
					o.Ref = benchRefGen(i, gen[i])
					ch.Added = append(ch.Added, o)
				}
				tip := ch.Point
				if _, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
					Changes: []badgerutxo.Change{ch},
				}); err != nil {
					b.Fatal(err)
				}
				slot++
			}
		})
	}
}

// BenchmarkDRepPowerBuild times the one-time build of the power rows over a
// set of accounts, each delegated to one of 1000 DReps and holding one output.
// Run it with -benchtime 1x.
func BenchmarkDRepPowerBuild(b *testing.B) {
	for _, n := range []int{100_000, 1_000_000} {
		b.Run(fmt.Sprintf("%d", n), func(b *testing.B) {
			for range b.N {
				b.StopTimer()
				s, err := badgerutxo.Open(b.TempDir(),
					badgerutxo.WithAggregator(benchAgg),
					badgerutxo.WithStakeKeyCodec(benchCodec),
					badgerutxo.WithMemTableSize(64<<20),
				)
				require.NoError(b, err)
				require.NoError(b, s.Bootstrap(point(1, 1), func(put func(badgerutxo.Output) error) error {
					for i := range n {
						o := benchOutput(i, 0, 1000)
						o.Ref = benchRef(i)
						if err := put(o); err != nil {
							return err
						}
					}
					return nil
				}))
				require.NoError(b, s.LoadAccounts(func(put func(badgerutxo.AccountRow) error) error {
					for i := range n {
						err := put(badgerutxo.AccountRow{
							Key: benchCred(i), Active: true, Reward: 5,
							Drep: binary.BigEndian.AppendUint32(nil, uint32(i%1000)), //nolint:gosec // a bench index
						})
						if err != nil {
							return err
						}
					}
					return nil
				}))
				b.StartTimer()
				require.NoError(b, s.EnsureDRepPower())
				b.StopTimer()
				require.NoError(b, s.Close())
			}
		})
	}
}
