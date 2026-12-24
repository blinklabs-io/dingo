package ledger

import (
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
)

func BenchmarkLocalTipPraosView(b *testing.B) {
	immDb := openImmutableTestDB(b)
	points := fixturePointsFrom(b, immDb, 1000000, 2)
	if len(points) != 2 {
		b.Fatal("need two fixture blocks")
	}
	var blockBytes [2]int
	for i, point := range points {
		block, err := immDb.GetBlock(point)
		if err != nil || block == nil {
			b.Fatalf("read fixture block: %v", err)
		}
		blockBytes[i] = len(block.Cbor)
	}
	db, err := dbtest.NewDatabase(b, &database.Config{DataDir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = dbtest.CloseDatabase(db) })
	seedBlocksAtPoints(b, db, immDb, points)
	ls := &LedgerState{db: db, config: LedgerStateConfig{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}}
	tips := [2]ochainsync.Tip{{Point: points[0]}, {Point: points[1]}}
	for _, tc := range []struct {
		name  string
		index func(int) int
	}{
		{name: "same_tip", index: func(int) int { return 0 }},
		{name: "alternating_tips", index: func(i int) int { return i & 1 }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, ok := ls.LocalTipPraosView(tips[tc.index(i)]); !ok {
					b.Fatal("tip view unavailable")
				}
			}
			b.ReportMetric(
				float64(blockBytes[0]+blockBytes[tc.index(1)])/2,
				"blockB",
			)
		})
	}
}
