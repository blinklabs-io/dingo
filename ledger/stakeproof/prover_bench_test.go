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

package stakeproof

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/blake2b"
)

func fixtureKey(tag byte, i int) Hash {
	return blake2b.Sum256(binary.BigEndian.AppendUint64([]byte{tag}, uint64(i)))
}

func fixtureID(tag byte, i int) PoolID {
	x := fixtureKey(tag, i)
	return PoolID(x[:28])
}

func projectionFixture(n int) *Bootstrap {
	b := &Bootstrap{
		Point:    Point{Target: 556, Slot: 154396838, Header: Hash{1}},
		Pools:    make([]PoolID, 3000),
		Accounts: make([]Account, n/4),
		Outputs:  make([]Output, n),
	}
	for i := range b.Pools {
		b.Pools[i] = fixtureID(0, i)
	}
	for i := range b.Accounts {
		b.Accounts[i] = Account{
			Owner:   Credential{Tag: uint8(i % 2), Hash: fixtureID(1, i)},
			Pool:    &b.Pools[i%3000],
			Rewards: uint64(i) * 3,
			Pending: uint64(i),
		}
	}
	for i := range b.Outputs {
		b.Outputs[i] = Output{
			Tx:    fixtureKey(2, i),
			Owner: b.Accounts[i%len(b.Accounts)].Owner,
			Coin:  uint64(i + 1000000),
		}
	}
	return b
}

// Run one subbenchmark per process at -benchtime=1x for comparable peak RSS.
// The streaming case includes generating the rows as they are ingested.
func BenchmarkProverProjection(b *testing.B) {
	n, err := strconv.Atoi(os.Getenv("DINGO_STAKE_OUTPUTS"))
	if err != nil || n < 4 {
		b.Skip("set DINGO_STAKE_OUTPUTS to at least 4")
	}
	b.Run("stream", func(b *testing.B) {
		for b.Loop() {
			builder := NewBuilder(0, 0)
			pools := make([]PoolID, 3000)
			for i := range pools {
				pools[i] = fixtureID(0, i)
			}
			for i := range n / 4 {
				a := Account{
					Owner: Credential{
						Tag:  uint8(i % 2),
						Hash: fixtureID(1, i),
					},
					Pool:    &pools[i%3000],
					Rewards: uint64(i) * 3,
					Pending: uint64(i),
				}
				if err := builder.AddAccount(a); err != nil {
					b.Fatal(err)
				}
			}
			builder.ReserveOutputs(n)
			for i := range n {
				j := i % (n / 4)
				o := Output{
					Tx:    fixtureKey(2, i),
					Owner: Credential{Tag: uint8(j % 2), Hash: fixtureID(1, j)},
					Coin:  uint64(i + 1000000),
				}
				if err := builder.AddOutput(o); err != nil {
					b.Fatal(err)
				}
			}
			p, err := builder.Prepare(
				Point{Target: 556, Slot: 154396838, Header: Hash{1}},
				pools,
				nil,
			)
			require.NoError(b, err)
			require.NotZero(b, p.Checkpoint())
		}
	})
	b.Run("build", func(b *testing.B) {
		input := projectionFixture(n)
		for b.Loop() {
			p, err := input.Prepare()
			require.NoError(b, err)
			require.NotZero(b, p.Checkpoint())
		}
	})
	b.Run("refresh", func(b *testing.B) {
		input := projectionFixture(n)
		p, err := input.Prepare()
		require.NoError(b, err)
		input.Slot++
		input.Header = Hash{2}
		for i := 0; i < n; i += 1000 {
			input.Outputs[i].Coin++
		}
		for b.Loop() {
			next, err := p.Refresh(input)
			require.NoError(b, err)
			require.NotZero(b, next.Checkpoint())
		}
	})
}

func BenchmarkMainnetProver(b *testing.B) {
	f := corpus(b, shelley)
	boot, src := splitShelley(b, f)
	p, err := boot.Prepare()
	require.NoError(b, err)
	start := digest(
		b,
		"a5e6300c5ab0acebcaa94604f397d9017e9071e7d1416d54f6f0c2776a9f1aef",
	)
	require.Equal(b, start, p.Checkpoint())
	end := digest(b, shelley.end)
	for _, format := range []string{"raw", "zstd", "detached"} {
		b.Run(format, func(b *testing.B) {
			var wire, headers bytes.Buffer
			enc := Encoding{Zstd: format != "raw"}
			var h io.Reader
			if format == "detached" {
				enc.Headers = &headers
			}
			_, err := src.Seek(0, io.SeekStart)
			require.NoError(b, err)
			d, err := p.WriteProof(src, end, &wire, enc)
			require.NoError(b, err)
			if format == "detached" {
				h = bytes.NewReader(headers.Bytes())
				enc.Headers = io.Discard
			}
			got, err := VerifyWithHeaders(
				bytes.NewReader(wire.Bytes()),
				h,
				start,
				end,
			)
			require.NoError(b, err)
			require.Equal(b, d, got)
			for b.Loop() {
				_, err = src.Seek(0, io.SeekStart)
				require.NoError(b, err)
				_, err = p.WriteProof(src, end, io.Discard, enc)
				require.NoError(b, err)
			}
			b.ReportMetric(float64(wire.Len()), "proof-B")
			b.ReportMetric(float64(headers.Len()), "headers-B")
		})
	}
}
