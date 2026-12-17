package pebble

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	v3 "github.com/conductorone/baton-sdk/pb/c1/storage/v3"
)

func TestDigestHashPrefixMatchesUint64Arithmetic(t *testing.T) {
	for bits := 1; bits <= digestMaxWidthBits; bits++ {
		maxIdx := uint32(uint64(1)<<bits - 1)
		for _, idx := range []uint32{0, 1, maxIdx / 2, 0x55555555 & maxIdx, maxIdx} {
			aligned := uint64(idx) << (64 - bits)
			var alignedBytes [8]byte
			binary.BigEndian.PutUint64(alignedBytes[:], aligned)
			var hashBytes [8]byte
			binary.BigEndian.PutUint64(hashBytes[:], aligned|^uint64(0)>>bits)

			p := leafPrefixOfBucket(idx, bits)
			var put [digestLeafPrefixLen]byte
			p.put(&put)
			require.Equal(t, alignedBytes[:digestLeafPrefixLen], put[:], "bits=%d idx=%d put", bits, idx)
			require.Equal(t, alignedBytes[:digestLeafPrefixLen], DigestBucket{Index: idx, Bits: bits}.leafKeyPrefix(), "bits=%d idx=%d leafKeyPrefix", bits, idx)
			require.Equal(t, p, readDigestHashPrefix(put[:]), "bits=%d idx=%d round trip", bits, idx)
			require.Equal(t, idx, p.bucket(bits), "bits=%d idx=%d aligned bucket", bits, idx)
			require.Equal(t, p, p.leafPrefix(bits), "bits=%d idx=%d aligned leafPrefix", bits, idx)

			h := readDigestHashPrefix(hashBytes[:])
			require.Equal(t, idx, h.bucket(bits), "bits=%d idx=%d bucket", bits, idx)
			require.Equal(t, p, h.leafPrefix(bits), "bits=%d idx=%d leafPrefix", bits, idx)
			require.Equal(t, idx, bucketOfHash(hashBytes[:], bits).Index, "bits=%d idx=%d bucketOfHash", bits, idx)
		}
	}
}

func TestGrantDigestFoldRejectsOutOfOrderBuckets(t *testing.T) {
	e, _ := newTestEngine(t)
	var ch [hashLen]byte
	ch[0] = 1
	lo, hi := digestHashPrefix(3), digestHashPrefix(5)

	maxResolutionRows := int64(digestTargetBucketSize) << digestMaxWidthBits
	f, err := newGrantDigestFold(e, maxResolutionRows)
	require.NoError(t, err)
	defer f.abort()
	require.NoError(t, f.add([]byte("p1"), hi, ch[:]))
	require.Error(t, f.add([]byte("p1"), lo, ch[:]))

	g, err := newGrantDigestFold(e, maxResolutionRows)
	require.NoError(t, err)
	defer g.abort()
	for _, partition := range []string{"p1", "p2"} {
		for _, b := range []digestHashPrefix{lo, lo, hi} {
			require.NoError(t, g.add([]byte(partition), b, ch[:]), "partition %s bucket %d", partition, b)
		}
	}
}

func TestGrantDigestFoldRejectsPartitionAboveResolution(t *testing.T) {
	e, _ := newTestEngine(t)
	var ch [hashLen]byte
	ch[0] = 1

	f, err := newGrantDigestFold(e, 1)
	require.NoError(t, err)
	defer f.abort()
	require.Zero(t, f.resolutionBits)
	for i := range digestTargetBucketSize + 1 {
		require.NoError(t, f.add([]byte("p1"), digestHashPrefix(i), ch[:]))
	}
	require.ErrorContains(t, f.finish(), "above the fold's resolution")
}

func TestDigestForcedMaxWidthAgreesWithRecount(t *testing.T) {
	ctx := context.Background()
	const n = 3000
	grants := make([]*v3.GrantRecord, 0, n)
	for i := range n {
		grants = append(grants, makeGrant("", fmt.Sprintf("g-%04d", i), "ent-A", fmt.Sprintf("user-%04d", i)))
	}
	ea, _ := newTestEngine(t)
	seedEntitlementAtWidth(t, ea, "ent-A", grants, digestMaxWidthBits)
	partition := testEntPartition("ent-A")
	entA := testEntIdentity("ent-A")

	root, ok, err := ea.Digests().GetEntitlementDigestRoot(ctx, entA)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, digestMaxWidthBits, root.Bits)
	require.EqualValues(t, n, root.Count)

	for level := 1; level <= digestMaxWidthBits; level++ {
		folded, err := ea.Digests().foldedLeafBuckets(ctx, grantDigestSpec, partition, level)
		require.NoError(t, err)
		recount, err := ea.Digests().computeBucketsAtWidth(ctx, grantDigestSpec, partition, level)
		require.NoError(t, err)
		require.Equal(t, recount, folded, "level %d", level)
		var total int64
		for _, b := range folded {
			total += b.count
		}
		require.EqualValues(t, n, total, "level %d", level)
		if level != digestMaxWidthBits {
			continue
		}
		for _, b := range folded {
			digest, count, err := ea.Digests().computeBucketDigest(ctx, grantDigestSpec, partition, DigestBucket{Index: b.idx, Bits: level})
			require.NoError(t, err)
			require.Equal(t, b.count, count, "bucket %d", b.idx)
			require.Equal(t, b.digest[:], digest, "bucket %d", b.idx)
		}
	}

	extra := "user-extra"
	eb, _ := newTestEngine(t)
	seedEntitlementAtWidth(t, eb, "ent-A", append(grants, makeGrant("", "g-extra", "ent-A", extra)), digestMaxWidthBits)
	want, err := PrincipalDigestBucket("user", extra, digestMaxWidthBits)
	require.NoError(t, err)
	dirty, err := ea.Digests().DirtyEntitlementBuckets(ctx, eb, entA)
	require.NoError(t, err)
	require.Equal(t, []DigestBucket{{Index: want.Index, Bits: digestMaxWidthBits}}, dirty)
}
