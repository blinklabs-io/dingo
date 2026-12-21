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
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

var shelleyLinks = []interval{
	shelley,
	{"209.bin", 4924800, 5356800, shelley.end,
		"08ee1bf259bfcef72a3a65ff5bf147ae8937503b1c9ff93018ba027947412395",
		"5a75eb621f23214f8a31a576bf0cdf70a3d8a782967fa27918e103f0aa6752f4"},
	{
		"210.bin",
		5356800,
		5788800,
		"08ee1bf259bfcef72a3a65ff5bf147ae8937503b1c9ff93018ba027947412395",
		"33a28456a44277cbfb3457082467e56f16554932eb2a9eb7ceca97740bd4f4db",
		"9a0d9f2b950cdbb5455ee82538045e482289a0b0656fc902ae76d18378fb5b09",
	},
}

var nextConway = interval{
	"556.bin", conwayRange.endSlot, 155260806, conwayRange.end,
	"589c21d8cf21dfc7119a46d51b1d279ad59fabdd12162011301e49ae09e4dfb7",
	"db5ee0ef2a96d7fedbc6a6eba572ccc83b21d3cf28af2d8aa8b9fb3e8d3e29ea",
}

func TestFetchMainnetLinks(t *testing.T) {
	t.Parallel()
	fetchIntervals(t, shelleyLinks...)
	fetchIntervals(t, conwayRange, nextConway)
}

// BlockFetch includes both endpoints. A crossing block belongs to the
// link that ends there and must not be supplied a second time.
func linkSource(t testing.TB, i interval) (*io.SectionReader, Point) {
	t.Helper()
	f := corpus(t, i)
	info, err := f.Stat()
	require.NoError(t, err)
	if i == shelley {
		return io.NewSectionReader(f, 0, info.Size()), byron(t).Point
	}
	first, err := readFrame(f)
	require.NoError(t, err)
	off := int64(4 + len(first))
	p := Point{
		Target: 209 + (i.startSlot-firstSlot)/epochLength,
		Slot:   i.startSlot,
		Header: digest(t, i.start),
	}
	return io.NewSectionReader(f, off, info.Size()-off), p
}

func TestMainnetShelleyLinks(t *testing.T) {
	t.Parallel()
	if _, err := os.Stat(fixturePath(t, shelleyLinks[1])); os.IsNotExist(err) {
		t.Skip("fetch the optional mainnet links corpus first")
	}
	// Compare with the active stake of epochs 210, 211 and 212.
	totals := []uint64{6057875150904311, 10177811974822904, 12106602864871837}
	roots := []string{
		"50600486dc6df75791abfa091d64ad9360ffa2412ea242cc231c1636c51b3270",
		"667d37a419dd82dd25ccf26471444e97efc5d964e417d22b29feefdc2b7a10c5",
		"88c544fbc304cfc9bcf762b990f692f120bb5b7113276e7ef00b05f55e45ea21",
	}
	var links []io.Reader
	for _, i := range shelleyLinks {
		src, start := linkSource(t, i)
		var wire bytes.Buffer
		require.NoError(
			t,
			WriteLink(t.Context(), &wire, src, start, digest(t, i.end), true),
		)
		links = append(links, &wire)
	}
	chain := NewShelleyChain(byron(t).Header)
	final, marks, err := chain.Follow(
		t.Context(),
		digest(t, shelleyLinks[2].end),
		links...)
	require.NoError(t, err)
	require.Len(t, marks, 3)
	for i, d := range marks {
		require.Equal(t, totals[i], d.Total)
		require.NoError(t, d.Verify(digest(t, roots[i])))
	}
	require.Equal(t, uint64(212), final.Point().Target)
}

func TestMainnetConwayLinks(t *testing.T) {
	t.Parallel()
	if _, err := os.Stat(fixturePath(t, nextConway)); os.IsNotExist(err) {
		t.Skip("fetch the optional Conway links corpus first")
	}
	var links []io.Reader
	var start Point
	var ranges []*io.SectionReader
	for _, i := range []interval{conwayRange, nextConway} {
		blocks, p := linkSource(t, i)
		if len(links) == 0 {
			start = p
		}
		f, err := os.CreateTemp(t.TempDir(), "link")
		require.NoError(t, err)
		t.Cleanup(func() { _ = f.Close() })
		require.NoError(
			t,
			WriteLink(t.Context(), f, blocks, p, digest(t, i.end), true),
		)
		rewind(t, f)
		links = append(links, f)
		_, err = blocks.Seek(0, io.SeekStart)
		require.NoError(t, err)
		ranges = append(ranges, blocks)
	}
	end := digest(t, nextConway.end)
	staged, err := AuthenticateConway(t.Context(), start, end, links...)
	require.NoError(t, err)
	defer staged.Close()
	require.Equal(t, []Point{
		{
			Target: 557,
			Slot:   conwayRange.endSlot,
			Header: digest(t, conwayRange.end),
		},
		{Target: 558, Slot: nextConway.endSlot, Header: end},
	}, staged.Boundaries())
	// Only the terminal header is provided to the verifier. Neither a
	// duplicate crossing block nor a dropped body can survive the round trip.
	for _, src := range ranges {
		for {
			raw, err := readFrame(src)
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			got, err := staged.Next()
			require.NoError(t, err)
			require.True(t, bytes.Equal(raw, got))
		}
	}
	_, err = staged.Next()
	require.ErrorIs(t, err, io.EOF)
}

func BenchmarkStakeLinks(b *testing.B) {
	for _, i := range append([]interval{conwayRange, nextConway}, shelleyLinks...) {
		b.Run(i.file, func(b *testing.B) {
			src, start := linkSource(b, i)
			end := digest(b, i.end)
			var buf bytes.Buffer
			write := func(b *testing.B) {
				b.Helper()
				buf.Reset()
				_, err := src.Seek(0, io.SeekStart)
				require.NoError(b, err)
				require.NoError(
					b,
					WriteLink(b.Context(), &buf, src, start, end, true),
				)
			}
			write(b)
			b.Run("package", func(b *testing.B) {
				for b.Loop() {
					write(b)
				}
				b.ReportMetric(float64(buf.Len()), "link-B")
			})
			if i == conwayRange || i == nextConway {
				b.Run("authenticate", func(b *testing.B) {
					for b.Loop() {
						staged, err := AuthenticateConway(
							b.Context(),
							start,
							end,
							bytes.NewReader(buf.Bytes()),
						)
						require.NoError(b, err)
						require.NoError(b, staged.Close())
					}
				})
			}
		})
	}
}
