package pebble

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
	"os"
	"runtime"
	"strconv"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	v3 "github.com/conductorone/baton-sdk/pb/c1/storage/v3"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/connectorstore"
	"github.com/conductorone/baton-sdk/pkg/dotc1z/engine/pebble/internal/rawdb"
)

const goldenSyncID = "2YBXZHqCHEdmhp5sdLmoTEW73NQ"

const goldenMaxWidthEnv = "BATON_DIGEST_GOLDEN_MAX_WIDTH"

type goldenWriteEnt struct {
	entID     string
	record    bool
	grants    int
	decorated bool
}

type goldenSpillPartition struct {
	entID string
	rows  uint64
	seed  uint64
}

type goldenCorpus struct {
	name   string
	entIDs []string
	widths []int
	build  func(t testing.TB) *Engine
}

type goldenHashes struct {
	state string
	read  string
}

func goldenCorpora() []goldenCorpus {
	widthEnts := make([]goldenWriteEnt, 0, 8)
	for _, n := range []int{512, 513, 1024, 1025, 2048, 2049, 4096, 4097} {
		widthEnts = append(widthEnts, goldenWriteEnt{entID: fmt.Sprintf("ent-w-%05d", n), record: true, grants: n, decorated: n == 1025})
	}
	recordOnly := []goldenWriteEnt{
		{entID: "ent-zero-a", record: true},
		{entID: "ent-zero-b", record: true},
		{entID: "ent-zero-c", record: true},
	}
	tiny := []goldenWriteEnt{{entID: "ent-tiny", record: true, grants: 1}}
	spillMid := []goldenSpillPartition{
		{entID: "ent-s-w7", rows: digestTargetBucketSize << 7, seed: 1},
		{entID: "ent-s-w8", rows: digestTargetBucketSize<<7 + 1, seed: 2},
	}
	return []goldenCorpus{
		{name: "empty", build: func(t testing.TB) *Engine { return goldenEngineFromWrites(t, nil) }},
		{name: "empty-with-entitlements", entIDs: goldenWriteEntIDs(recordOnly), widths: []int{0, 0, 0}, build: func(t testing.TB) *Engine { return goldenEngineFromWrites(t, recordOnly) }},
		{name: "tiny", entIDs: goldenWriteEntIDs(tiny), widths: []int{0}, build: func(t testing.TB) *Engine { return goldenEngineFromWrites(t, tiny) }},
		{name: "width-boundaries", entIDs: goldenWriteEntIDs(widthEnts), widths: []int{0, 1, 1, 2, 2, 3, 3, 4}, build: func(t testing.TB) *Engine { return goldenEngineFromWrites(t, widthEnts) }},
		{name: "spill-width-8-boundary", entIDs: goldenSpillEntIDs(spillMid), widths: []int{7, 8}, build: func(t testing.TB) *Engine { return goldenEngineFromSpill(t, spillMid) }},
	}
}

var goldenExpected = map[string]goldenHashes{
	"empty": {
		state: "02620c6e5cbbd994b9ff547ae84ac3af9e14eda4d9422020c5ec4819798ed347",
		read:  "f674478bb3f3845dc39e3fd482d5f53ac2e0b0edf91804f10df0cedae451797c",
	},
	"empty-with-entitlements": {
		state: "a3fa6368820070d40e9928817a89b60843c639d52578b71f3a98f6cf6503187a",
		read:  "8976a30f792e7261148596fb42397b5ab2a836d75715b397a48c9e4929b2da33",
	},
	"tiny": {
		state: "ef28eb5ef06fdce2988a356b05348bffe5e5c1c540b9cc4ff3b136e81177970a",
		read:  "ca7a5e5bf4422fc5e483f4597706cd6cd348ce0a5780945eab5c0f2c1f6a4644",
	},
	"width-boundaries": {
		state: "338949193e692a0609cef9f2c5488c609cbd8f5822cbb6b375a0252903b98c83",
		read:  "16aa428e27d7cc00f43fde762daefdba8096586fb46f427a37c47d20954cea7c",
	},
	"spill-width-8-boundary": {
		state: "372a51f083d91813d14cae55c9f05f111c8727332a176c326dff0d43b4d61973",
		read:  "c520fe8b9905d36af427bbbae26ba6a5e770e02e7d1c7f20170d4576326f26cf",
	},
	"max-width": {
		state: "66f926268dcbcf17e08f6048fb55b723c8435995c65273c60794842f9595c6b8",
		read:  "aab03316a765fbf07790d5f6538c8d19e9f0cfd59dbd62e766a8a0e406fb0ec8",
	},
}

// TestGrantDigestGolden pins the stored grant-digest and hash-index bytes
// and the digest read API output; the expected hashes change only with a
// GrantDigestABIVersion bump.
func TestGrantDigestGolden(t *testing.T) {
	for _, c := range goldenCorpora() {
		t.Run(c.name, func(t *testing.T) {
			e := c.build(t)
			requireGoldenWidths(t, e, c.entIDs, c.widths)
			requireGoldenHashes(t, c.name, e, c.entIDs)
		})
	}
}

func TestGrantDigestGoldenMaxWidth(t *testing.T) {
	if testing.Short() {
		t.Skip("max-width golden corpus is slow")
	}
	if os.Getenv(goldenMaxWidthEnv) != "1" {
		t.Skipf("set %s=1 to run the max-width golden corpus", goldenMaxWidthEnv)
	}
	parts := []goldenSpillPartition{
		{entID: "ent-max-a", rows: digestTargetBucketSize<<(digestMaxWidthBits-1) + 1, seed: 3},
		{entID: "ent-max-b", rows: 3 * digestTargetBucketSize, seed: 4},
	}
	e := goldenEngineFromSpill(t, parts)
	root, ok, err := e.Digests().GetEntitlementDigestRoot(context.Background(), testEntIdentity("ent-max-a"))
	require.NoError(t, err)
	require.True(t, ok)
	require.EqualValues(t, parts[0].rows, root.Count)
	requireGoldenWidths(t, e, goldenSpillEntIDs(parts), []int{digestMaxWidthBits, 2})
	requireGoldenHashes(t, "max-width", e, goldenSpillEntIDs(parts))
}

func requireGoldenHashes(t *testing.T, name string, e *Engine, entIDs []string) {
	t.Helper()
	want, ok := goldenExpected[name]
	require.True(t, ok, "no expected hashes for corpus %q", name)
	state := goldenStoredStateHash(t, e)
	read := goldenReadAPIHash(t, e, entIDs)
	if state != want.state || read != want.read {
		t.Fatalf("grant digest golden mismatch for corpus %q:\n state got %s want %s\n read  got %s want %s",
			name, state, want.state, read, want.read)
	}
}

func requireGoldenWidths(t *testing.T, e *Engine, entIDs []string, widths []int) {
	t.Helper()
	require.Len(t, widths, len(entIDs))
	for i, entID := range entIDs {
		root, ok, err := e.Digests().GetEntitlementDigestRoot(context.Background(), testEntIdentity(entID))
		require.NoError(t, err, "GetEntitlementDigestRoot(%s)", entID)
		require.True(t, ok, "no digest root for %s", entID)
		require.Equal(t, widths[i], root.Bits, "stored width for %s", entID)
	}
}

func goldenWriteEntIDs(ents []goldenWriteEnt) []string {
	out := make([]string, len(ents))
	for i, ent := range ents {
		out[i] = ent.entID
	}
	return out
}

func goldenSpillEntIDs(parts []goldenSpillPartition) []string {
	out := make([]string, len(parts))
	for i, p := range parts {
		out[i] = p.entID
	}
	return out
}

func goldenWriteGrants(ent goldenWriteEnt) []*v3.GrantRecord {
	grants := make([]*v3.GrantRecord, 0, ent.grants)
	for i := range ent.grants {
		grants = append(grants, makeGrant("", fmt.Sprintf("g-%s-%05d", ent.entID, i), ent.entID, fmt.Sprintf("user-%05d", i)))
	}
	if ent.decorated && len(grants) >= 3 {
		immAnnos := annotations.Annotations(grants[0].GetAnnotations())
		immAnnos.Update(&v2.GrantImmutable{})
		grants[0].SetAnnotations(immAnnos)
		grants[1].SetSources(map[string]*v3.GrantSourceRecord{
			"src-direct":   v3.GrantSourceRecord_builder{IsDirect: true}.Build(),
			"src-indirect": v3.GrantSourceRecord_builder{}.Build(),
		})
		grants[2].SetAnnotations(immAnnos)
		grants[2].SetSources(map[string]*v3.GrantSourceRecord{
			"src-indirect": v3.GrantSourceRecord_builder{}.Build(),
		})
	}
	return grants
}

func goldenEngineFromWrites(t testing.TB, ents []goldenWriteEnt) *Engine {
	t.Helper()
	ctx := context.Background()
	e, _ := newTestEngine(t)
	a := NewAdapter(e)
	_, err := a.StartNewSync(ctx, connectorstore.SyncTypeFull, "")
	require.NoError(t, err, "StartNewSync")
	for _, ent := range ents {
		if ent.record {
			putEnt(t, e, ctx, ent.entID)
		}
		if ent.grants > 0 {
			require.NoError(t, e.records.PutGrantRecords(ctx, goldenWriteGrants(ent)...), "PutGrantRecords(%s)", ent.entID)
		}
	}
	require.NoError(t, a.EndSync(ctx), "EndSync")
	return e
}

func goldenSplitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func goldenAddSpillRows(sorter *spillSorter, p goldenSpillPartition) error {
	id := grantIdentity{entitlement: testEntIdentity(p.entID), principalTypeID: "user"}
	var primary, idxKey []byte
	var pid [24]byte
	var val [hashLen]byte
	for i := range p.rows {
		id.principalID = string(strconv.AppendUint(append(pid[:0], 'u'), i, 10))
		primary = appendGrantIdentityKey(primary[:0], id)
		sep4, ok := rawdb.SplitGrantPrimaryKey(primary)
		if !ok {
			return fmt.Errorf("synthetic primary key %x did not split", primary)
		}
		idxKey = appendGrantHashIndexKeyFromPrimary(idxKey[:0], primary, sep4, grantPrincipalBucketHash64(primary[sep4+1:]))
		binary.BigEndian.PutUint64(val[:], goldenSplitMix64(p.seed<<40^i))
		if err := sorter.add(idxKey, val[:]); err != nil {
			return err
		}
	}
	return nil
}

func goldenNewSpillSorter(e *Engine) (*spillSorter, string, func(), error) {
	dir, err := e.prepareStagingDir("", "pebble-grant-digest-")
	if err != nil {
		return nil, "", nil, err
	}
	sorters := min(4, max(2, runtime.GOMAXPROCS(0)/2))
	sem := make(chan struct{}, sorters)
	sorter := newSpillSorter(dir, fmt.Sprintf("index-%02x", idxGrantByEntitlementPrincipalHash), sem, deferredIndexSpillChunkBytes)
	return sorter, dir, func() {
		sorter.abort()
		e.removeStagingDir(dir)
	}, nil
}

func goldenBuildFromSpill(ctx context.Context, e *Engine, parts []goldenSpillPartition) error {
	return e.withWriteAllowSealed(func() error {
		sorter, dir, cleanup, err := goldenNewSpillSorter(e)
		if err != nil {
			return err
		}
		defer cleanup()
		for _, p := range parts {
			if err := goldenAddSpillRows(sorter, p); err != nil {
				return err
			}
		}
		return e.Digests().buildGrantDigestsFromSpill(ctx, dir, sorter)
	})
}

func goldenEngineFromSpill(t testing.TB, parts []goldenSpillPartition) *Engine {
	t.Helper()
	e, _ := newTestEngine(t)
	require.NoError(t, e.bindCurrentSync(goldenSyncID), "bindCurrentSync")
	require.NoError(t, goldenBuildFromSpill(context.Background(), e, parts), "buildGrantDigestsFromSpill")
	return e
}

func goldenWriteFramed(w io.Writer, b []byte) {
	_, _ = fmt.Fprintf(w, "%d:", len(b))
	_, _ = w.Write(b)
}

func goldenWalkRange(t testing.TB, e *Engine, lo, hi []byte, fn func(key, val []byte)) {
	t.Helper()
	iter, err := e.db.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	require.NoError(t, err, "NewIter")
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		fn(iter.Key(), iter.Value())
	}
	require.NoError(t, iter.Error(), "iter")
}

func goldenWalkStoredState(t testing.TB, e *Engine, fn func(rangeName string, key, val []byte)) {
	t.Helper()
	goldenWalkRange(t, e, DigestLowerBound(), DigestUpperBound(), func(k, v []byte) { fn("digest", k, v) })
	goldenWalkRange(t, e, GrantByEntPrincHashLowerBound(), GrantByEntPrincHashUpperBound(), func(k, v []byte) { fn("hash-index", k, v) })
}

func goldenStoredStateHash(t testing.TB, e *Engine) string {
	t.Helper()
	h := sha256.New()
	goldenWalkStoredState(t, e, func(rangeName string, key, val []byte) {
		goldenWriteFramed(h, []byte(rangeName))
		goldenWriteFramed(h, key)
		goldenWriteFramed(h, val)
	})
	return hex.EncodeToString(h.Sum(nil))
}

func goldenReadLevels(native int) []int {
	levels := []int{0, 1, native}
	if native+1 <= digestMaxWidthBits {
		levels = append(levels, native+1)
	}
	return append(levels, 8, 16)
}

func goldenReadAPIHash(t testing.TB, e *Engine, entIDs []string) string {
	t.Helper()
	ctx := context.Background()
	h := sha256.New()
	global, ok, err := e.Digests().GetGrantDigestGlobalRoot(ctx)
	require.NoError(t, err, "GetGrantDigestGlobalRoot")
	_, _ = fmt.Fprintf(h, "global|%t|%d|", ok, global.Count)
	goldenWriteFramed(h, global.Hash)
	for _, entID := range entIDs {
		root, ok, err := e.Digests().GetEntitlementDigestRoot(ctx, testEntIdentity(entID))
		require.NoError(t, err, "GetEntitlementDigestRoot(%s)", entID)
		_, _ = fmt.Fprintf(h, "ent|%s|%t|%d|%d|", entID, ok, root.Bits, root.Count)
		goldenWriteFramed(h, root.Hash)
		for _, level := range goldenReadLevels(root.Bits) {
			nodes, found, err := e.GetEntitlementGrantDigestNodes(ctx, testV2Ent(entID), level)
			require.NoError(t, err, "GetEntitlementGrantDigestNodes(%s, %d)", entID, level)
			goldenHashNodes(h, level, found, nodes)
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func goldenHashNodes(h hash.Hash, level int, found bool, nodes []connectorstore.GrantDigestNode) {
	_, _ = fmt.Fprintf(h, "level|%d|%t|%d|", level, found, len(nodes))
	for _, n := range nodes {
		_, _ = h.Write(binary.BigEndian.AppendUint32(nil, n.Index))
		_, _ = fmt.Fprintf(h, "%d|", n.Count)
		goldenWriteFramed(h, n.Hash)
	}
}
