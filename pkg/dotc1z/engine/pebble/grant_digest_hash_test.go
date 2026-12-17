package pebble

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"github.com/cespare/xxhash/v2"
	"github.com/segmentio/ksuid"
	"github.com/stretchr/testify/require"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	v3 "github.com/conductorone/baton-sdk/pb/c1/storage/v3"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/dotc1z/engine/pebble/codec"
	"github.com/conductorone/baton-sdk/pkg/dotc1z/engine/pebble/internal/rawdb"
)

// testSrcFact is one (source-entitlement id, is_direct) pair used to
// build sources maps in the tests below — the test-side mirror of
// grantSourceFact.
type testSrcFact struct {
	id     string
	direct bool
}

// The seal-time digest build never decodes anything: the hash-index key
// is spliced out of the grant primary key, the bucket hash is computed
// over a raw sub-slice of it, the content hash over the primary tail
// plus raw-scanned source keys. All of that is on-disk ABI, so each
// splice/byte form is pinned here against the from-decoded-record
// reference path (encode identity → hash), the way
// TestAppendGrantByPrincipalKeyFromPrimary pins the by_principal
// splice. A divergence would make two SDK builds hash identical grants
// differently, which the digest comparison reads as "everything
// differs".
func TestGrantDigestSpliceMatchesEncode(t *testing.T) {
	cases := []struct {
		name                 string
		entRT, entRID, entID string
		prt, pid, ext        string
		immutable            bool
		srcs                 []testSrcFact
	}{
		{name: "plain opaque ent id", entRT: "app", entRID: "github", entID: "ent-1", prt: "user", pid: "user-42", ext: "grant-1"},
		{name: "stripped ent id", entRT: "app", entRID: "github", entID: "app:github:member", prt: "user", pid: "user-42", ext: "app:github:member:user:user-42"},
		{name: "sources", entRT: "app", entRID: "github", entID: "ent-1", prt: "user", pid: "user-42", ext: "g", srcs: []testSrcFact{{"c-src", true}, {"a-src", false}, {"b-src", true}}},
		{name: "immutable, no sources", entRT: "app", entRID: "github", entID: "ent-1", prt: "user", pid: "user-42", ext: "g", immutable: true},
		{
			name: "immutable with sources", entRT: "app", entRID: "github", entID: "ent-1", prt: "user", pid: "user-42", ext: "g",
			immutable: true, srcs: []testSrcFact{{"c-src", false}, {"a-src", true}},
		},
		{name: "embedded NUL", entRT: "a\x00pp", entRID: "git\x00hub", entID: "ent\x00x", prt: "us\x00er", pid: "id\x00", ext: "g", srcs: []testSrcFact{{"s\x00rc", true}, {"\x00", false}}},
		{name: "escape byte", entRT: "a\x01pp", entRID: "hub", entID: "ent\x01x", prt: "us\x01er", pid: "\x01id", ext: "g", srcs: []testSrcFact{{"\x01", false}, {"\x00", true}}},
		{name: "unicode", entRT: "приложение", entRID: "гитхаб", entID: "entitlé", prt: "usér", pid: "ид-42", ext: "грант"},
		// Duplicate source keys from a DECODED record are impossible (a Go
		// map already dedupes); the raw-scan duplicate-key path is covered
		// separately by TestGrantContentHashRawMatchesDecodedOnDuplicateWireFields.
		{name: "single source key, sorted singleton", entRT: "app", entRID: "gh", entID: "e", prt: "u", pid: "p", ext: "", srcs: []testSrcFact{{"only", true}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := v3.GrantRecord_builder{
				ExternalId: tc.ext,
				Entitlement: v3.EntitlementRef_builder{
					ResourceTypeId: tc.entRT,
					ResourceId:     tc.entRID,
					EntitlementId:  tc.entID,
				}.Build(),
				Principal: v3.PrincipalRef_builder{
					ResourceTypeId: tc.prt,
					ResourceId:     tc.pid,
				}.Build(),
			}.Build()
			if len(tc.srcs) > 0 {
				m := make(map[string]*v3.GrantSourceRecord, len(tc.srcs))
				for _, s := range tc.srcs {
					m[s.id] = v3.GrantSourceRecord_builder{IsDirect: s.direct}.Build()
				}
				rec.SetSources(m)
			}
			if tc.immutable {
				annos := annotations.Annotations(rec.GetAnnotations())
				annos.Update(&v2.GrantImmutable{})
				rec.SetAnnotations(annos)
			}

			id, err := grantIdentityFromRecord(rec)
			require.NoError(t, err)
			priKey := encodeGrantIdentityKey(id)
			val, err := marshalRecord(rec)
			require.NoError(t, err)

			sep4, ok := rawdb.SplitGrantPrimaryKey(priKey)
			require.True(t, ok, "rawdb.SplitGrantPrimaryKey")

			// The partition region of the primary key is exactly the
			// encoded entitlement identity tail.
			partition := appendEntitlementIdentityTail(nil, id.entitlement)
			require.Equal(t, partition, priKey[grantPrimaryKeyPrefixLen:sep4], "partition region")
			require.Equal(t, string(partition), digestPartitionForEntitlement(id.entitlement))

			// Bucket hash over the spliced principal region == bucket hash
			// over freshly encoded principal segments.
			wantBH64 := xxhash.Sum64(codec.AppendTupleStrings(nil, tc.prt, tc.pid))
			require.Equal(t, wantBH64, grantPrincipalBucketHash64(priKey[sep4+1:]), "bucket hash from key splice")
			require.Equal(t, wantBH64, PrincipalBucketHash(tc.prt, tc.pid), "exported PrincipalBucketHash")
			var full [8]byte
			binary.BigEndian.PutUint64(full[:], wantBH64)
			require.Equal(t, full[:digestBucketHashLen], principalBucketHash(tc.prt, tc.pid), "principalBucketHash top bytes")

			// Content hash from raw key+value bytes == content hash from
			// the decoded record.
			isImmutable, srcs, err := scanGrantContentFactsRawBytes(val, nil)
			require.NoError(t, err)
			require.Equal(t, tc.immutable, isImmutable, "raw-scanned isImmutable")
			srcs = sortGrantSourceFacts(srcs)
			ch64, _ := grantContentHash64(nil, priKey[grantPrimaryKeyPrefixLen:], isImmutable, srcs)
			fromRecord, err := grantContentHashForRecord(rec)
			require.NoError(t, err)
			require.Equal(t, fromRecord, binary.BigEndian.AppendUint64(nil, ch64), "content hash: raw scan vs decoded record")

			// Index key splice == reference built entirely from encoders.
			idxKey := appendGrantHashIndexKeyFromPrimary(nil, priKey, sep4, wantBH64)
			ref := rawdb.GrantHashIndexEntitlementPrefix(string(partition))
			ref = append(ref, principalBucketHash(tc.prt, tc.pid)...)
			ref = codec.AppendTupleStrings(ref, tc.prt, tc.pid)
			require.Equal(t, ref, idxKey, "index key: splice vs encode")

			// Round trip: removing the hash region reconstructs the
			// primary key byte-exactly.
			back, ok := grantPrimaryKeyFromHashIndexKey(nil, idxKey)
			require.True(t, ok, "grantPrimaryKeyFromHashIndexKey")
			require.Equal(t, priKey, back, "primary key round trip")

			// The merge-side splitter agrees on the partition and bucket.
			gotPartition, bucket, ok := splitGrantHashIndexKey(idxKey)
			require.True(t, ok, "splitGrantHashIndexKey")
			require.Equal(t, partition, gotPartition)
			require.Equal(t, uint32(binary.BigEndian.Uint64(full[:])>>(64-digestMaxWidthBits)), uint32(bucket))
		})
	}
}

// grantV2WithSources builds the v2 proto form of a grant for the public
// hash API, with an optional source-entitlement set (all indirect,
// non-immutable) — the common case most tests need.
func grantV2WithSources(entRT, entRID, entID, prt, pid string, sources ...string) *v2.Grant {
	facts := make([]testSrcFact, len(sources))
	for i, s := range sources {
		facts[i] = testSrcFact{id: s}
	}
	return grantV2WithSourceFacts(entRT, entRID, entID, prt, pid, false, facts...)
}

// grantV2WithSourceFacts is grantV2WithSources's full form: an optional
// GrantImmutable annotation plus per-source is_direct.
func grantV2WithSourceFacts(entRT, entRID, entID, prt, pid string, immutable bool, sources ...testSrcFact) *v2.Grant {
	b := v2.Grant_builder{
		Id: entID + ":" + prt + ":" + pid,
		Entitlement: v2.Entitlement_builder{
			Id: entID,
			Resource: v2.Resource_builder{
				Id: v2.ResourceId_builder{
					ResourceType: entRT,
					Resource:     entRID,
				}.Build(),
			}.Build(),
		}.Build(),
		Principal: v2.Resource_builder{
			Id: v2.ResourceId_builder{
				ResourceType: prt,
				Resource:     pid,
			}.Build(),
		}.Build(),
	}
	if len(sources) > 0 {
		m := make(map[string]*v2.GrantSources_GrantSource, len(sources))
		for _, s := range sources {
			m[s.id] = v2.GrantSources_GrantSource_builder{IsDirect: s.direct}.Build()
		}
		b.Sources = v2.GrantSources_builder{Sources: m}.Build()
	}
	g := b.Build()
	if immutable {
		annos := annotations.Annotations(g.GetAnnotations())
		annos.Update(&v2.GrantImmutable{})
		g.SetAnnotations(annos)
	}
	return g
}

// TestGrantContentHashMatchesRecord pins the public from-v2 form of the
// content hash (GrantContentHash) against the from-record reference
// path (grantContentHashForRecord over the record V2GrantToV3 stores),
// across the same escape/stripping edge cases the splice test covers.
// A divergence would make an external consumer's digest mismatch a
// pebble file holding identical grants.
func TestGrantContentHashMatchesRecord(t *testing.T) {
	cases := []struct {
		name                 string
		entRT, entRID, entID string
		prt, pid             string
		immutable            bool
		srcs                 []testSrcFact
	}{
		{name: "plain opaque ent id", entRT: "app", entRID: "github", entID: "ent-1", prt: "user", pid: "user-42"},
		{name: "stripped ent id", entRT: "app", entRID: "github", entID: "app:github:member", prt: "user", pid: "user-42"},
		{name: "sources", entRT: "app", entRID: "github", entID: "ent-1", prt: "user", pid: "user-42", srcs: []testSrcFact{{"c-src", true}, {"a-src", false}, {"b-src", true}}},
		{name: "immutable, no sources", entRT: "app", entRID: "github", entID: "ent-1", prt: "user", pid: "user-42", immutable: true},
		{name: "immutable with sources", entRT: "app", entRID: "github", entID: "ent-1", prt: "user", pid: "user-42", immutable: true, srcs: []testSrcFact{{"c-src", false}, {"a-src", true}}},
		{name: "embedded NUL", entRT: "a\x00pp", entRID: "git\x00hub", entID: "ent\x00x", prt: "us\x00er", pid: "id\x00", srcs: []testSrcFact{{"s\x00rc", true}, {"\x00", false}}},
		{name: "escape byte", entRT: "a\x01pp", entRID: "hub", entID: "ent\x01x", prt: "us\x01er", pid: "\x01id", srcs: []testSrcFact{{"\x01", false}, {"\x00", true}}},
		{name: "unicode", entRT: "приложение", entRID: "гитхаб", entID: "entitlé", prt: "usér", pid: "ид-42"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := grantV2WithSourceFacts(tc.entRT, tc.entRID, tc.entID, tc.prt, tc.pid, tc.immutable, tc.srcs...)
			want, err := grantContentHashForRecord(V2GrantToV3("", g))
			require.NoError(t, err)
			got, err := GrantContentHash(g)
			require.NoError(t, err)
			require.Equal(t, binary.BigEndian.Uint64(want), got, "public hash vs record reference")
		})
	}
}

// TestGrantContentHashDistinguishesImmutabilityAndDirectness pins the
// ABI v2 addition (GrantDigestABIVersion): two grants with an identical
// identity tuple and source-id set, differing only in isImmutable or
// one source's is_direct, must hash differently. Every other case in
// this file uses a single fixed value for both, so a framing bug that
// silently turned either back into a no-op (regressing to v1's blind
// spot — see grantContentHash64's ABI doc) would otherwise go
// unnoticed.
func TestGrantContentHashDistinguishesImmutabilityAndDirectness(t *testing.T) {
	base := grantV2WithSourceFacts("app", "github", "ent-1", "user", "user-42", false,
		testSrcFact{"src-a", false}, testSrcFact{"src-b", true})
	immutable := grantV2WithSourceFacts("app", "github", "ent-1", "user", "user-42", true,
		testSrcFact{"src-a", false}, testSrcFact{"src-b", true})
	flippedDirect := grantV2WithSourceFacts("app", "github", "ent-1", "user", "user-42", false,
		testSrcFact{"src-a", true}, testSrcFact{"src-b", true})

	baseHash, err := GrantContentHash(base)
	require.NoError(t, err)
	immutableHash, err := GrantContentHash(immutable)
	require.NoError(t, err)
	directHash, err := GrantContentHash(flippedDirect)
	require.NoError(t, err)

	require.NotEqual(t, baseHash, immutableHash, "isImmutable must change the content hash")
	require.NotEqual(t, baseHash, directHash, "a source's is_direct must change the content hash")
	require.NotEqual(t, immutableHash, directHash)
}

// TestGrantContentHashMissingIdentity pins the error half of the
// divergence contract: a grant missing any structural identity part
// cannot exist in a pebble file, so it must error rather than hash.
func TestGrantContentHashMissingIdentity(t *testing.T) {
	full := func() *v2.Grant { return grantV2WithSources("app", "github", "ent-1", "user", "user-42") }
	cases := []struct {
		name   string
		mutate func(*v2.Grant)
	}{
		{name: "nil grant", mutate: nil},
		{name: "missing ent resource type", mutate: func(g *v2.Grant) { g.GetEntitlement().GetResource().GetId().SetResourceType("") }},
		{name: "missing ent resource id", mutate: func(g *v2.Grant) { g.GetEntitlement().GetResource().GetId().SetResource("") }},
		{name: "missing ent id", mutate: func(g *v2.Grant) { g.GetEntitlement().SetId("") }},
		{name: "missing principal type", mutate: func(g *v2.Grant) { g.GetPrincipal().GetId().SetResourceType("") }},
		{name: "missing principal id", mutate: func(g *v2.Grant) { g.GetPrincipal().GetId().SetResource("") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var g *v2.Grant
			if tc.mutate != nil {
				g = full()
				tc.mutate(g)
			}
			_, err := GrantContentHash(g)
			require.Error(t, err)
		})
	}
}

// TestGrantDigestAccumulatorMatchesSealedRoots is the end-to-end pin for
// the public digest surface: the same v2 grants are stored (via
// V2GrantToV3) and sealed on one side, and folded through
// GrantDigestAccumulator on the other. Per-entitlement folds must
// reproduce each stored digest root, and the flat fold over every grant
// must reproduce the whole-file global root — the property that lets an
// external consumer compare a non-pebble grant set against an
// engine-served digest with no engine in hand.
func TestGrantDigestAccumulatorMatchesSealedRoots(t *testing.T) {
	ctx := context.Background()
	e, _ := newTestEngine(t)
	require.NoError(t, e.bindCurrentSync(ksuid.New().String()))

	entGrants := map[string][]*v2.Grant{
		"ent-a": {
			grantV2WithSources("app", "github", canonicalTestEntID("ent-a"), "user", "alice"),
			grantV2WithSources("app", "github", canonicalTestEntID("ent-a"), "user", "bob", "src-2", "src-1"),
			grantV2WithSources("app", "github", canonicalTestEntID("ent-a"), "group", "eng"),
		},
		"ent-b": {
			grantV2WithSources("app", "github", canonicalTestEntID("ent-b"), "user", "alice", "src-1"),
		},
		"ent-zero": {},
	}
	for entID, grants := range entGrants {
		putEnt(t, e, ctx, entID)
		for _, g := range grants {
			require.NoError(t, e.records.PutGrantRecords(ctx, V2GrantToV3("", g)), "PutGrantRecords(%s)", entID)
		}
	}
	sealGrantDigests(t, e)

	var global GrantDigestAccumulator
	for entID, grants := range entGrants {
		var acc GrantDigestAccumulator
		for _, g := range grants {
			require.NoError(t, acc.Add(g))
			require.NoError(t, global.Add(g))
		}
		want, ok, err := e.Digests().GetEntitlementDigestRoot(ctx, testEntIdentity(entID))
		require.NoError(t, err)
		require.True(t, ok, "digest root present for %s", entID)
		got := acc.Root()
		require.Equal(t, want.Hash, got.Hash, "entitlement %s digest", entID)
		require.Equal(t, want.Count, got.Count, "entitlement %s count", entID)
	}

	want, ok, err := e.Digests().GetGrantDigestGlobalRoot(ctx)
	require.NoError(t, err)
	require.True(t, ok, "global root present after seal")
	got := global.Root()
	require.Equal(t, want.Hash, got.Hash, "global digest")
	require.Equal(t, want.Count, got.Count, "global count")
}

// TestPrincipalBucketHashGoldenVectors pins PrincipalBucketHash against
// literal expected values, not against the primitives it is built from
// (grantPrincipalBucketHash64 / codec.AppendTupleStrings, as
// TestGrantDigestSpliceMatchesEncode does). Every other test in this
// file re-derives its expectation from the same code path being tested,
// so none of them can catch a change to that path itself — e.g. an
// xxhash version bump, or a tweak to the tuple-encoding escape scheme —
// producing a different hash for the same input. That is exactly the
// downstream failure mode this export exists to prevent: a c1-platform
// build and an SDK build silently disagreeing on bucket placement.
//
// These values are ABI, pinned to GrantDigestABIVersion: they may only
// change alongside a bump to that constant (and the matching
// index-migration bump — see index_migrations.go).
func TestPrincipalBucketHashGoldenVectors(t *testing.T) {
	cases := []struct {
		name     string
		rt, id   string
		wantHash uint64
	}{
		{name: "plain ASCII", rt: "user", id: "user-42", wantHash: 0x0908241becfa1cd1},
		{name: "embedded NUL", rt: "us\x00er", id: "id\x00", wantHash: 0x32ce87a20b0c2dc4},
		{name: "escape byte", rt: "us\x01er", id: "\x01id", wantHash: 0xab938545e9e1b427},
		{name: "unicode", rt: "usér", id: "ид-42", wantHash: 0x55b3320cad3a9e7b},
		{name: "empty strings", rt: "", id: "", wantHash: 0xe934a84adb052768},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.wantHash, PrincipalBucketHash(tc.rt, tc.id))
		})
	}
}

// TestGrantDigestPartitionPrefixFree pins the property bucketBounds and
// the partition-contiguity of the index rest on: no partition's index
// prefix is a byte-prefix of another's, even for entitlements whose
// tails extend each other or contain separator-adjacent escapes.
func TestGrantDigestPartitionPrefixFree(t *testing.T) {
	ids := []entitlementIdentity{
		entitlementIdentityFromParts("app", "github", "ent"),
		entitlementIdentityFromParts("app", "github", "ent-1"),
		entitlementIdentityFromParts("app", "github", "app:github:ent"),
		entitlementIdentityFromParts("app", "github", "ent\x00"),
		entitlementIdentityFromParts("app", "github", "ent\x01"),
		entitlementIdentityFromParts("app", "gith", "ub:ent"),
		entitlementIdentityFromParts("ap", "pgithub", "ent"),
	}
	prefixes := make([][]byte, len(ids))
	for i, id := range ids {
		prefixes[i] = rawdb.GrantHashIndexEntitlementPrefix(digestPartitionForEntitlement(id))
	}
	for i := range prefixes {
		for j := range prefixes {
			if i == j {
				continue
			}
			require.False(t, bytes.HasPrefix(prefixes[i], prefixes[j]),
				"partition prefix %d (%x) extends %d (%x)", i, prefixes[i], j, prefixes[j])
		}
	}
}
