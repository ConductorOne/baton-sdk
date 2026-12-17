package pebble

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func BenchmarkNewGrantDigestFold(b *testing.B) {
	e, _ := newTestEngine(b)
	b.ReportAllocs()
	for range b.N {
		f, err := newGrantDigestFold(e, int64(digestTargetBucketSize)<<digestMaxWidthBits)
		if err != nil {
			b.Fatal(err)
		}
		f.abort()
	}
}

func BenchmarkGrantDigestBuildFromSpill(b *testing.B) {
	many := make([]goldenSpillPartition, 20000)
	for i := range many {
		many[i] = goldenSpillPartition{entID: fmt.Sprintf("ent-b-%05d", i), rows: 50, seed: uint64(i)}
	}
	shapes := []struct {
		name  string
		parts []goldenSpillPartition
	}{
		{name: "partitions=20000/rows=50", parts: many},
		{name: "partitions=1/rows=2000000", parts: []goldenSpillPartition{{entID: "ent-b-large", rows: 2_000_000, seed: 1}}},
	}
	for _, shape := range shapes {
		b.Run(shape.name, func(b *testing.B) {
			benchmarkGrantDigestBuildFromSpill(b, shape.parts)
		})
	}
}

func benchmarkGrantDigestBuildFromSpill(b *testing.B, parts []goldenSpillPartition) {
	ctx := context.Background()
	e, _ := newTestEngine(b)
	require.NoError(b, e.bindCurrentSync(goldenSyncID), "bindCurrentSync")
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		sorter, dir, cleanup, err := goldenNewSpillSorter(e)
		require.NoError(b, err)
		for _, p := range parts {
			require.NoError(b, goldenAddSpillRows(sorter, p))
		}
		b.StartTimer()
		err = e.withWriteAllowSealed(func() error {
			return e.Digests().buildGrantDigestsFromSpill(ctx, dir, sorter)
		})
		b.StopTimer()
		cleanup()
		require.NoError(b, err)
		b.StartTimer()
	}
}
