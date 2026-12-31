package pebble

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/cespare/xxhash/v2"
	"github.com/cockroachdb/pebble/v2"
	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	v3 "github.com/conductorone/baton-sdk/pb/c1/storage/v3"
	"github.com/conductorone/baton-sdk/pkg/connectorstore"
	"github.com/conductorone/baton-sdk/pkg/dotc1z/engine/pebble/codec"
	"github.com/conductorone/baton-sdk/pkg/dotc1z/engine/pebble/internal/rawdb"
)

// Grant instantiation of the digest core (digest.go): the per-
// entitlement grant digest, folded over the
// by_entitlement_principal_hash index.
//
//	partition    = the entitlement's encoded primary-key tail
//	               (see the partition convention in keys.go)
//	bucket hash  = grantPrincipalBucketHash (identity of the principal)
//	content hash = grantContentHash64 (the membership edge)
//
// This answers "does this entitlement have exactly the same grants as
// some other sync/file?" with a single root read, and localizes any
// difference to principal-hash buckets so a diff driver loads only
// those grants.
//
// Everything on this path works on the ENCODED key bytes: the index
// key is spliced out of the grant primary key, and both hashes are
// computed over encoded segment bytes — no decode, no re-encode, no
// proto unmarshal. The encoded tuple form is injective and its escape
// is order-preserving, so hashing encoded bytes is exactly as
// collision-free as hashing the decoded fields with a canonical
// framing, while letting the seal-time build run allocation-free.

// grantDigestSpec wires the grant hash index into the digest core. The
// index's key layout (see rawdb.GrantHashIndexEntitlementPrefix) satisfies
// the digestIndexSpec shape contract: partition prefix, then the raw
// digestBucketHashLen-byte bucket hash, then the principal tail; the
// value is the grant content hash.
var grantDigestSpec = digestIndexSpec{
	indexID:         idxGrantByEntitlementPrincipalHash,
	partitionPrefix: rawdb.GrantHashIndexEntitlementPrefix,
}

// GrantDigestABIVersion is the version of the content-hash / bucket-hash
// definitions below (grantContentHash64, grantPrincipalBucketHash64).
// Stamped into the manifest's GrantDigestRoot.abi_version so a future
// ABI bump (a change to either hash's input framing) makes stored
// manifest roots computed under different versions incomparable by
// construction, rather than silently comparing unrelated hash schemes.
//
// Enforcement on the stored state itself is the durable ABI stamp
// (rawdb.GrantDigestABIStampKey), written alongside every global-root
// write and checked once per Open (verifyGrantDigestABI): digest state
// whose stamp does not name this constant is dropped (writable open)
// or reported "never built" (read-only open), so a bump here is
// sufficient by itself to force every previously-sealed file's digest
// state to be rebuilt in full at the new ABI on its next writable use.
// A file with digest nodes but NO stamp was sealed by an SDK that
// predates the stamp; those builds all hashed at version 1, so absence
// reads as grantDigestABIVersionUnstamped. That made introducing the
// stamp itself free of any rebuild (the constant was still 1 then),
// but is a fixed historical fact, not a standing guarantee: at ABI >=
// 2 an unstamped file is stale like any other mismatched stamp, and a
// writable Open drops and rebuilds it — see
// TestGrantDigestABIMissingStampReadsAsVersion1.
// No index-migration entry is needed — see the note on digest-ABI
// handling in index_migrations.go.
//
// v2 folds two more facts into grantContentHash64: the GrantImmutable
// annotation (isImmutable) and, per source, GrantSourceRecord.is_direct
// — both are stable per-grant facts (not sync-transient bookkeeping;
// see the ABI doc on grantContentHash64) that v1 silently dropped along
// with the rest of `annotations`.
//
// Exported so consumers of GrantContentHash / GrantDigestAccumulator
// can check a stored root's abi_version before comparing.
const GrantDigestABIVersion uint32 = 2

// grantDigestABIVersionUnstamped is the ABI version a file with digest
// nodes but no stamp key is read as: every SDK build that predates the
// stamp hashed at version 1. Fixed forever — it describes shipped
// history, not the current ABI, and must not move when
// GrantDigestABIVersion does.
const grantDigestABIVersionUnstamped uint32 = 1

// grantDigestABIStampValue is the ABI stamp's stored value: the
// current GrantDigestABIVersion, uint32 BE (the index-migration
// applied-version encoding).
func grantDigestABIStampValue() []byte {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], GrantDigestABIVersion)
	return buf[:]
}

// verifyGrantDigestABI is the Open-time half of the ABI stamp contract
// (rawdb.GrantDigestABIStampKey; the write half is every global-root
// write site). If the file holds digest nodes (per the just-probed
// presence flag) whose stamped ABI version (readGrantDigestABIStamp)
// is not the current GrantDigestABIVersion, that state was computed by
// different hash code: a writable open restores the always-safe
// "digests absent" state — the next EndSync's existing digests-absent
// path (RepairMissingGrantDigests delegating to BuildGrantDigests)
// then rebuilds everything, hash rows and nodes and manifest root
// alike, at the current ABI. A read-only open cannot drop; it sets
// grantDigestAbiStale, which makes the digest root getters report
// "never built" (present-means-exact consumers recalculate — never a
// wrong answer, mirroring grantDigestBuildPending).
//
// A stale or orphaned stamp over an EMPTY node keyspace is left alone:
// with no nodes there is nothing to trust, and every build rewrites the
// stamp on its completion side (the fold's opening DeleteRange erases
// it first).
func (d *Digests) verifyGrantDigestABI(ctx context.Context, readOnly bool) error {
	d.grantDigestAbiStale.Store(false)
	if !d.e.db.GrantDigestsPresent() {
		return nil
	}
	stamped, err := d.readGrantDigestABIStamp()
	if err != nil {
		return err
	}
	if stamped == GrantDigestABIVersion {
		return nil
	}
	if readOnly {
		d.grantDigestAbiStale.Store(true)
		return nil
	}
	ctxzap.Extract(ctx).Warn("pebble: grant digest state was built under a different hash ABI; dropping it — the next EndSync rebuilds it from scratch",
		zap.Uint32("stamped_abi", stamped),
		zap.Uint32("current_abi", GrantDigestABIVersion))
	return d.dropAllGrantDigestStateLocked()
}

// readGrantDigestABIStamp returns the ABI version the file's digest
// state is stamped with. A missing stamp key reads as
// grantDigestABIVersionUnstamped (the pre-stamp SDKs all hashed at
// version 1); a malformed value reads as 0, which no real ABI version
// is, so it can never pass as current. Only meaningful when digest
// nodes are present — with none, there is no state for the stamp to
// describe.
func (d *Digests) readGrantDigestABIStamp() (uint32, error) {
	val, closer, err := d.e.db.Get(rawdb.GrantDigestABIStampKey())
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return grantDigestABIVersionUnstamped, nil
		}
		return 0, err
	}
	defer closer.Close()
	if len(val) != 4 {
		return 0, nil
	}
	return binary.BigEndian.Uint32(val), nil
}

// The whole-file grant digest root's node-key level lives in
// internal/keys (rawdb.DigestLevelGlobalRoot, consumed by
// rawdb.GlobalGrantDigestNodeKey): the XOR fold of every
// per-entitlement root's digest, plus the total grant count, across
// the whole sync. It is NOT part of the generic digest.go core (which
// only knows about per-partition roots/leaves at digestLevelRoot /
// digestLevelLeaf) — the "whole index" summary is a grant-digest-
// specific manifest need, so a level value the core never produces
// keeps the global node's key disjoint from every per-partition node
// regardless of what any entitlement's partition bytes happen to be.

// digestPartitionForEntitlement returns the digest partition for an
// entitlement identity: its encoded primary-key tail as a string (see
// the partition convention in keys.go).
func digestPartitionForEntitlement(id entitlementIdentity) string {
	return string(appendEntitlementIdentityTail(make([]byte, 0, 96), id))
}

// --- Hashes (on-disk ABI) ---
//
// ABI: the two hash definitions below are part of the stored format.
// Two SDK builds must hash identical grants identically or the digest
// comparison reads "everything differs"; changing either input framing
// requires a GrantDigestABIVersion bump (which the durable ABI stamp
// then enforces at Open — no index migration is involved).

// grantPrincipalBucketHash64 is the bucket address for a principal:
// xxHash64 over the ENCODED principal segments
//
//	esc(principal_rt) | 0x00 | esc(principal_id)
//
// — byte-identical to the principal region of the grant's primary key,
// which is what the seal-time build actually hashes (a raw sub-slice,
// no re-encode). Identity only — never the principal's full object —
// so the address is stable across syncs even when the principal's
// attributes change. Only the top digestBucketHashLen bytes of the
// big-endian hash are stored in index keys (the bucket-selecting
// bits). ABI.
func grantPrincipalBucketHash64(encodedPrincipalSegments []byte) uint64 {
	return xxhash.Sum64(encodedPrincipalSegments)
}

// DigestBucketHashBits is how many of PrincipalBucketHash's leading bits
// actually select a digest bucket: the stored bucket hash is truncated to
// this width, so bucket levels beyond it cannot subdivide further and are
// rejected (see PrincipalDigestBucket, GetEntitlementGrantDigestNodes,
// ScanEntitlementGrantBucket).
//
// ABI: the stored truncation width, pinned to GrantDigestABIVersion. It may
// only grow, and only under a GrantDigestABIVersion bump — which is why it is a
// named constant rather than a literal in PrincipalBucketHash's signature:
// widening the addressable bucket space must not change that signature.
const DigestBucketHashBits = digestBucketHashLen * 8

// PrincipalBucketHash is the public form of the grant digest's bucket
// address for a principal: the full 64-bit xxHash64 of the principal's
// ENCODED identity segments (see grantPrincipalBucketHash64). Identity
// only — never the principal's attributes — so a principal keeps its
// bucket across syncs.
//
// Use PrincipalDigestBucket to turn this into a bucket at a given level;
// it owns the index math below so callers never hand-derive it:
//
//	bucket, _ := PrincipalDigestBucket(rt, id, level)
//	nodes, _, _ := r.GetEntitlementGrantDigestNodes(ctx, ent, level)
//	_ = r.ScanEntitlementGrantBucket(ctx, ent, bucket, yield)
//
// Cost: levels at or below the digest's native level
// (GetEntitlementGrantDigest().Level) fold the stored leaves — one cheap
// contiguous scan. A finer level is exact but costs a full scan of the
// entitlement's grant index on every call, so prefer the native level
// unless narrowing a bucket is worth that.
//
// Contract: the bucket at level L holds exactly the principals whose top
// L bits of this hash equal the bucket index — the same index
// GetEntitlementGrantDigestNodes(L) reports and ScanEntitlementGrantBucket
// takes. Only the leading DigestBucketHashBits bits are stored, so a
// level past that has no addressable bucket: PrincipalDigestBucket and
// the read APIs all ERROR on such a level rather than silently folding it
// to DigestBucketHashBits, so a caller's precomputed placement and what
// the engine actually scans never quietly diverge. L == 0 is the whole
// entitlement (index 0).
//
// ABI: pinned to GrantDigestABIVersion alongside GrantContentHash. Two
// SDK builds must place the same principal in the same bucket, so the
// input framing changes only under a GrantDigestABIVersion bump.
func PrincipalBucketHash(principalRT, principalID string) uint64 {
	enc := codec.AppendTupleStrings(make([]byte, 0, 64), principalRT, principalID)
	return grantPrincipalBucketHash64(enc)
}

// PrincipalDigestBucket places a principal into its grant-digest bucket
// at level: the connectorstore.GrantDigestBucket a caller outside this
// package would otherwise have to hand-derive from PrincipalBucketHash's
// raw shift formula. Index is the top level bits of PrincipalBucketHash,
// matching exactly what GetEntitlementGrantDigestNodes(level) reports and
// ScanEntitlementGrantBucket(level, Index) scans.
//
// level must be in [0, DigestBucketHashBits] — 0 is the whole entitlement
// (Index always 0); past DigestBucketHashBits there is no finer
// addressable bucket, and this errors rather than silently returning an
// Index computed at a resolution the stored hash doesn't have. The read
// APIs enforce the same bound, so a bucket built here is always valid to
// pass to them.
func PrincipalDigestBucket(principalRT, principalID string, level int) (connectorstore.GrantDigestBucket, error) {
	if level < 0 || level > DigestBucketHashBits {
		return connectorstore.GrantDigestBucket{}, fmt.Errorf("pebble: grant-digest level %d out of range [0, %d]", level, DigestBucketHashBits)
	}
	if level == 0 {
		return connectorstore.GrantDigestBucket{Level: 0, Index: 0}, nil
	}
	idx := uint32(PrincipalBucketHash(principalRT, principalID) >> (64 - level)) //nolint:gosec // level <= DigestBucketHashBits <= 32, so the shift leaves at most 32 bits
	return connectorstore.GrantDigestBucket{Level: level, Index: idx}, nil
}

// principalBucketHash is the from-identity form of the bucket hash:
// the stored digestBucketHashLen key bytes for a principal given its
// decoded identity — the truncation of PrincipalBucketHash that index
// keys carry. Encodes the segments exactly as the primary grant key
// does, then hashes — so it MUST agree with hashing the spliced key
// region (pinned by TestGrantDigestSpliceMatchesEncode). Returns a
// fresh slice.
func principalBucketHash(principalRT, principalID string) []byte {
	var full [8]byte
	binary.BigEndian.PutUint64(full[:], PrincipalBucketHash(principalRT, principalID))
	out := make([]byte, digestBucketHashLen)
	copy(out, full[:])
	return out
}

// grantSourceFact is one entry of a grant's sources map as the content
// hash sees it: the source-entitlement id (the map key) plus whether
// that contribution is direct (GrantSourceRecord.is_direct, the map
// value's only content-hash-relevant field — resource_type_id/
// resource_id/entitlement_id are redundant with the key's own
// entitlement identity and not folded in). key is a borrowed slice on
// the raw-scan path; sortGrantSourceFacts sorts a slice of these by key.
type grantSourceFact struct {
	key      []byte
	isDirect bool
}

// sortGrantSourceFacts sorts by key ascending (bytes.Compare order) and
// collapses duplicate keys down to one entry each, keeping the LAST
// duplicate in original encounter order — matching proto map semantics,
// where a marshaled map field with a repeated key (never produced by
// proto.Marshal, but legal wire bytes proto.Unmarshal must still accept)
// keeps only the last entry seen for that key. A raw-scanned source list
// can carry such duplicates (scanGrantContentFactsRawBytes does not
// dedupe); the from-record paths (grantContentHashForRecord,
// GrantContentHash) never can, since a Go map has already deduplicated
// by construction before they build the fact list — but they still route
// through here for one sort implementation.
//
// The fact list's length and order come from the stored value, so the
// sort must stay O(n log n) on any input order. It is stable, so
// collapsing each run of equal keys to its last element is exactly "last
// write wins". Returns the (possibly shortened) slice, reusing s's backing
// array — callers must use the returned slice, not their original
// variable.
func sortGrantSourceFacts(s []grantSourceFact) []grantSourceFact {
	slices.SortStableFunc(s, func(a, b grantSourceFact) int { return bytes.Compare(a.key, b.key) })
	// Collapse runs of equal keys, keeping the last of each run.
	out := s[:0]
	for i := 0; i < len(s); i++ {
		if i+1 < len(s) && bytes.Equal(s[i].key, s[i+1].key) {
			continue
		}
		out = append(out, s[i])
	}
	return out
}

// grantContentHash64 is the canonical content hash of a grant — the
// value stored in the hash index and the unit the grant digest folds.
//
// ABI (v2): "the same grant" is defined as
//
//	xxHash64( primaryKeyTail ‖ 0x00 ‖ bool(isImmutable) ‖
//	          ( 0x00 ‖ esc(source_id) ‖ 0x00 ‖ bool(is_direct) )* )
//
// where primaryKeyTail is the grant's encoded primary-key tail (the
// 6-segment identity tuple ent_rt|ent_rid|ent_flag|ent_tail|p_rt|p_id,
// escaped and separator-delimited exactly as stored), isImmutable is
// whether the grant carries a GrantImmutable annotation, and the
// sources — the grant's expansion provenance — are appended as
// (source_id, is_direct) pairs in ascending source_id byte order
// (sortedSources must already be sorted AND deduplicated by key — see
// sortGrantSourceFacts; the escape is order-preserving so raw order ==
// encoded order). bool(...) is codec.AppendTupleBool's
// single-byte encoding (0x26/0x27 — disjoint from the tuple separator
// and escape bytes, so it needs no escaping of its own).
//
// The field set covers the membership EDGE (the identity tuple), the
// grant's source-entitlement set and each source's direct/indirect
// provenance, and whether the grant is immutable — and deliberately
// EXCLUDES everything else sync-relative, transient, or connector-
// opaque: external_id (not identity under the injective-key scheme;
// the same edge keeps its hash when a connector changes its id
// grammar), discovered_at, needs_expansion, expansion state, and every
// other annotation (e.g. GrantMetadata). isImmutable and is_direct are
// the two exceptions to "annotations/source values are excluded": both
// are stable per-grant facts about what the edge IS — not bookkeeping
// that would legitimately churn every sync — and both are already used
// elsewhere in the SDK to distinguish grants whose identity tuple and
// source-id set are otherwise identical (see rollback_expansion.go's
// suspect-grant check and topological_merge.go's direct-wins-over-
// indirect upgrade). v1 folded neither; see GrantDigestABIVersion.
//
// This is a hand-rolled framing, NOT proto marshal: deterministic-proto
// output is not canonical across protobuf library versions, which
// would make two files written by different SDK builds hash identical
// grants differently. The tuple framing is injective: every segment is
// escaped and separator-delimited, the identity is a fixed six
// segments, and the isImmutable flag always occupies the fixed slot
// right after it (whether or not any source follows), so no source
// list can alias a different identity split or a different isImmutable
// value (a naive 0x00-joined concatenation would collide e.g. sources
// ["a","b"] vs ["a\x00b"]).
//
// tuple is a caller-reused scratch buffer, returned grown for reuse.
func grantContentHash64(tuple, primaryKeyTail []byte, isImmutable bool, sortedSources []grantSourceFact) (uint64, []byte) {
	if !isImmutable && len(sortedSources) == 0 {
		// Common case: not immutable, no sources — hash the tail bytes
		// in place.
		return xxhash.Sum64(primaryKeyTail), tuple
	}
	tuple = append(tuple[:0], primaryKeyTail...)
	tuple = codec.AppendTupleSeparator(tuple)
	tuple = codec.AppendTupleBool(tuple, isImmutable)
	for _, s := range sortedSources {
		tuple = codec.AppendTupleSeparator(tuple)
		tuple = codec.AppendTupleBytes(tuple, s.key)
		tuple = codec.AppendTupleSeparator(tuple)
		tuple = codec.AppendTupleBool(tuple, s.isDirect)
	}
	return xxhash.Sum64(tuple), tuple
}

// grantContentHashForRecord is GrantRecordContentHash with the result
// encoded as the stored 8-byte big-endian hash. The seal-time build
// never uses this (it splices key bytes and raw-scans the value); it is
// pinned against the splice form by TestGrantDigestSpliceMatchesEncode.
func grantContentHashForRecord(r *v3.GrantRecord) ([]byte, error) {
	h, err := GrantRecordContentHash(r)
	if err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(make([]byte, 0, hashLen), h), nil
}

// grantContentHashFromFacts is the shared tail of GrantContentHash and
// GrantRecordContentHash: encode the identity key, then hash it with
// the immutability flag and the sorted sources via grantContentHash64.
func grantContentHashFromFacts(id grantIdentity, isImmutable bool, srcs []grantSourceFact) uint64 {
	key := encodeGrantIdentityKey(id)
	// nil scratch: the tuple buffer only pays off when reused across records.
	h, _ := grantContentHash64(nil, key[grantPrimaryKeyPrefixLen:], isImmutable, sortGrantSourceFacts(srcs))
	return h
}

// GrantRecordContentHash is GrantContentHash for a v3 GrantRecord. A
// record and the v2 grant it was converted from hash identically. A
// record missing its structural identity errors.
//
// ABI: pinned to GrantDigestABIVersion alongside the internal forms.
func GrantRecordContentHash(r *v3.GrantRecord) (uint64, error) {
	id, err := grantIdentityFromRecord(r)
	if err != nil {
		return 0, fmt.Errorf("grant content hash: %w", err)
	}
	srcMap := r.GetSources()
	srcs := make([]grantSourceFact, 0, len(srcMap))
	for k, v := range srcMap {
		srcs = append(srcs, grantSourceFact{key: []byte(k), isDirect: v.GetIsDirect()})
	}
	isImmutable := annsContainType(r.GetAnnotations(), grantImmutableAnnotationTypeName)
	return grantContentHashFromFacts(id, isImmutable, srcs), nil
}

// GrantContentHash is the public form of the grant content hash
// (grantContentHash64) computed from a v2 proto — the uint64 the stored
// 8-byte big-endian hash encodes. Use it (or GrantDigestAccumulator,
// its fold) to digest grants not held in a pebble file — e.g. a legacy
// SQLite c1z — for comparison against engine-served digests.
// GrantRecordContentHash is the same for a v3 GrantRecord.
//
// Hash grants as stored, not as emitted: expansion populates the
// sources map after ingest, so raw connector output hashes differently
// from what a sealed file digested. A grant missing its structural
// identity errors — such a grant cannot exist in a pebble file.
// Duplicates of one identity tuple drift from the disk fold (pebble
// stores the tuple once), but the counts differ too, so the comparison
// just reports a mismatch — never a false match.
//
// ABI: pinned to GrantDigestABIVersion alongside the internal forms.
func GrantContentHash(g *v2.Grant) (uint64, error) {
	ent := g.GetEntitlement()
	entRes := ent.GetResource().GetId()
	if entRes.GetResourceType() == "" || entRes.GetResource() == "" || ent.GetId() == "" {
		return 0, fmt.Errorf("grant content hash: missing entitlement identity")
	}
	princ := g.GetPrincipal().GetId()
	if princ.GetResourceType() == "" || princ.GetResource() == "" {
		return 0, fmt.Errorf("grant content hash: missing principal identity")
	}
	id := grantIdentity{
		entitlement:     entitlementIdentityFromParts(entRes.GetResourceType(), entRes.GetResource(), ent.GetId()),
		principalTypeID: princ.GetResourceType(),
		principalID:     princ.GetResource(),
	}
	sources := g.GetSources().GetSources()
	srcs := make([]grantSourceFact, 0, len(sources))
	for k, v := range sources {
		srcs = append(srcs, grantSourceFact{key: []byte(k), isDirect: v.GetIsDirect()})
	}
	isImmutable := annsContainType(g.GetAnnotations(), grantImmutableAnnotationTypeName)
	return grantContentHashFromFacts(id, isImmutable, srcs), nil
}

// GrantDigestAccumulator XOR/count-folds GrantContentHash (or
// GrantRecordContentHash, via AddRecord) over a set of grants. Fold one
// entitlement's grants to reproduce its stored digest root
// (GetEntitlementDigestRoot), or every grant in a sync to reproduce the
// whole-file root (GetGrantDigestGlobalRoot / the
// manifest's GrantDigestRoot.xor_digest — per-entitlement roots
// XOR-combine, so the flat fold equals the fold of roots). Compare only
// digests computed under the same GrantDigestABIVersion; see
// GrantContentHash for the input contract.
//
// The zero value is ready to use. Not safe for concurrent use.
type GrantDigestAccumulator struct {
	xor   uint64
	count int64
}

// Add folds one grant into the accumulator; a grant GrantContentHash
// rejects leaves it unchanged.
func (a *GrantDigestAccumulator) Add(g *v2.Grant) error {
	h, err := GrantContentHash(g)
	if err != nil {
		return err
	}
	a.xor ^= h
	a.count++
	return nil
}

// AddRecord is Add for a v3 GrantRecord; a record
// GrantRecordContentHash rejects leaves the accumulator unchanged.
func (a *GrantDigestAccumulator) AddRecord(r *v3.GrantRecord) error {
	h, err := GrantRecordContentHash(r)
	if err != nil {
		return err
	}
	a.xor ^= h
	a.count++
	return nil
}

// Root returns the fold so far as a DigestRoot: Hash is the 8-byte
// big-endian XOR fold, Count the number of grants added. Bits is 0
// (root-only); compare Hash and Count.
func (a *GrantDigestAccumulator) Root() DigestRoot {
	return DigestRoot{
		Hash:  binary.BigEndian.AppendUint64(nil, a.xor),
		Count: a.count,
	}
}

// --- Key splices ---

// grantPrimaryKeyPrefixLen is the byte length of the grant primary-key
// header: versionV3 | typeGrant | separator.
const grantPrimaryKeyPrefixLen = rawdb.GrantPrimaryKeyPrefixLen

// grantHashIndexKeyPrefixLen is the byte length of the hash-index key
// header: versionV3 | typeIndex | idxGrantByEntitlementPrincipalHash |
// separator.
const grantHashIndexKeyPrefixLen = 4

// appendGrantHashIndexKeyFromPrimary builds the
// by_entitlement_principal_hash index key by SPLICING a grant primary
// key around the raw bucket hash, into dst:
//
//	primary = v3|typeGrant|0x00| ent_rt|0|ent_rid|0|ent_flag|0|ent_tail |0| p_rt|0|p_id
//	index   = v3|typeIndex|idx |0x00| ent_rt|0|ent_rid|0|ent_flag|0|ent_tail |0| bh[:digestBucketHashLen] | p_rt|0|p_id
//
// The segments are already escaped and the tuple encoding is
// canonical, so the raw byte splice is byte-identical to
// decode + re-encode (same trick as rawdb.AppendGrantByPrincipalKeyFromPrimary,
// pinned by TestGrantDigestSpliceMatchesEncode). sep4 must come from
// rawdb.SplitGrantPrimaryKey on the same key.
func appendGrantHashIndexKeyFromPrimary(dst, primaryKey []byte, sep4 int, bucketHash64 uint64) []byte {
	var bh [8]byte
	binary.BigEndian.PutUint64(bh[:], bucketHash64)
	dst = append(dst, versionV3, typeIndex, idxGrantByEntitlementPrincipalHash, 0)
	dst = append(dst, primaryKey[grantPrimaryKeyPrefixLen:sep4+1]...) // partition + its trailing separator
	dst = append(dst, bh[:digestBucketHashLen]...)
	return append(dst, primaryKey[sep4+1:]...) // principal segments
}

// grantPrimaryKeyFromHashIndexKey reconstructs the grant primary key
// from a hash-index key by removing the raw hash region — a byte
// splice, no decode. Returns ok=false for keys that don't parse as
// hash-index entries. The hash bytes may contain 0x00, so the 4th
// separator is found by counting separators from the LEFT (the walk
// never crosses the hash region — see the positional-decoding note on
// rawdb.GrantHashIndexEntitlementPrefix).
func grantPrimaryKeyFromHashIndexKey(dst, idxKey []byte) ([]byte, bool) {
	if len(idxKey) < grantHashIndexKeyPrefixLen ||
		idxKey[0] != versionV3 || idxKey[1] != typeIndex ||
		idxKey[2] != idxGrantByEntitlementPrincipalHash || idxKey[3] != 0 {
		return dst, false
	}
	off := grantHashIndexKeyPrefixLen
	for range 4 {
		sep := bytes.IndexByte(idxKey[off:], 0)
		if sep < 0 {
			return dst, false
		}
		off += sep + 1
	}
	// off now points at the raw bucket hash.
	if len(idxKey) < off+digestBucketHashLen {
		return dst, false
	}
	dst = append(dst, versionV3, typeGrant, 0)
	dst = append(dst, idxKey[grantHashIndexKeyPrefixLen:off]...) // partition + trailing separator
	return append(dst, idxKey[off+digestBucketHashLen:]...), true
}

// --- Engine API ---

// GetEntitlementDigestRoot returns the stored grant-digest root for an
// entitlement. ok is false when no digest has been built for it (or it
// was invalidated) — which means the caller must re-read the
// entitlement's grants (or treat the whole entitlement as dirty), NOT
// fall back to ComputeEntitlementBucketDigest: the hash index that
// fold reads is only ever written and dropped alongside the digest
// nodes, so with no root it is absent too and the fold would report
// "zero grants" for an entitlement that may have millions — the
// false-clean trap dirtyPartitionBuckets' doc comment describes.
func (d *Digests) GetEntitlementDigestRoot(ctx context.Context, id entitlementIdentity) (DigestRoot, bool, error) {
	return d.getPartitionDigestRoot(grantDigestSpec, digestPartitionForEntitlement(id))
}

// GetGrantDigestGlobalRoot returns the whole-file grant digest root —
// the XOR fold of every entitlement's grant-digest root's content-hash
// plus the total grant count, across the sync's single sync. ok is
// false when no digest has been built for this file (present-means-
// exact: absence means "recalculate", never "zero grants"). Written
// only alongside a full grant-digest build (the seal-time build, or a
// compaction that runs BuildGrantDigests) and dropped by the same
// invalidation paths that drop any per-entitlement root — see
// stageGrantDigestInvalidation and the Drop* functions below.
func (d *Digests) GetGrantDigestGlobalRoot(ctx context.Context) (DigestRoot, bool, error) {
	if d.e.grantDigestStateUntrusted() {
		// Same guard as getPartitionDigestRoot: a global root committed
		// by an interrupted build must read as absent, not certify a
		// hash index that was never ingested — and one computed under a
		// different hash ABI (read-only open of an old file) must read
		// as absent rather than compare hashes from another scheme.
		return DigestRoot{}, false, nil
	}
	val, closer, err := d.e.db.Get(rawdb.GlobalGrantDigestNodeKey())
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return DigestRoot{}, false, nil
		}
		return DigestRoot{}, false, err
	}
	defer closer.Close()
	count, digest, ok := unpackDigestLeaf(val)
	if !ok {
		return DigestRoot{}, false, fmt.Errorf("GetGrantDigestGlobalRoot: malformed global root")
	}
	out := make([]byte, len(digest))
	copy(out, digest)
	return DigestRoot{Hash: out, Count: count}, true, nil
}

// ComputeEntitlementBucketDigest folds the grant hash index over a
// single bucket of an entitlement (the zero bucket = the whole
// entitlement) — the authoritative on-demand counterpart of the stored
// digest nodes, for verifying or subdividing a digest that EXISTS.
// Only meaningful while the entitlement's digest is built (its root is
// stored): the hash index lives and dies with the digest nodes, so
// against a never-built or invalidated entitlement this folds an
// absent index range and returns {0, 0} — "zero grants", not "unknown".
// Never use it as a fallback for a missing root; see
// GetEntitlementDigestRoot and computeBucketDigest's precondition.
//
// Gated on grantDigestStateUntrusted: while either flag is set, the
// hash index this folds may be half-built (grantDigestBuildPending) or
// hold content hashes from a different ABI (grantDigestAbiStale), so
// folding it directly — unlike getPartitionDigestRoot, this method has
// no stored-root check of its own to lean on — would return digests
// derived from untrustworthy content. Report the same {0, 0} "not
// built / absent" shape a never-built partition already produces.
func (d *Digests) ComputeEntitlementBucketDigest(ctx context.Context, id entitlementIdentity, bucket DigestBucket) ([]byte, int64, error) {
	if d.e.grantDigestStateUntrusted() {
		return make([]byte, hashLen), 0, nil
	}
	return d.computeBucketDigest(ctx, grantDigestSpec, digestPartitionForEntitlement(id), bucket)
}

// DirtyEntitlementBuckets compares this engine's entitlement against
// other's and returns the buckets whose grants differ — see
// dirtyPartitionBuckets for the comparison contract (zero bucket =
// whole entitlement; nil = identical).
func (d *Digests) DirtyEntitlementBuckets(ctx context.Context, other *Engine, id entitlementIdentity) ([]DigestBucket, error) {
	return d.dirtyPartitionBuckets(ctx, grantDigestSpec, other, digestPartitionForEntitlement(id))
}

// IterateGrantsByEntitlementBucket yields the grants in one
// principal-hash bucket of an entitlement (the zero bucket = the whole
// entitlement). This is the dirty-bucket loader: after a digest
// comparison flags a bucket, the caller materializes only those grants.
// The primary key is reconstructed from each index key by byte splice
// (no decode); the point Get per entry is the cost of MATERIALIZING a
// changed grant, not of finding it. Orphan index entries are skipped.
//
// Deliberately NOT gated by grantDigestStateUntrusted, unlike
// getPartitionDigestRoot / GetGrantDigestGlobalRoot /
// ComputeEntitlementBucketDigest: a bucket's MEMBERSHIP is the
// principal bucket hash over the encoded principal identity, frozen by
// the v3 key encoding and untouched by any GrantDigestABIVersion bump
// (only the stored CONTENT hashes and digest nodes are ABI-dependent —
// see grantContentHash64 vs grantPrincipalBucketHash64). So a stale
// file's bucket placement is still exact, and this keeps yielding the
// grants a caller already knows to be dirty even on a read-only open
// over a stale ABI stamp.
func (d *Digests) IterateGrantsByEntitlementBucket(ctx context.Context, id entitlementIdentity, bucket DigestBucket, yield func(*v3.GrantRecord) bool) error {
	lower, upper := grantDigestSpec.bucketBounds(digestPartitionForEntitlement(id), bucket)
	iter, err := d.e.db.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return err
	}
	defer iter.Close()
	var keyScratch []byte
	for iter.First(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		priKey, ok := grantPrimaryKeyFromHashIndexKey(keyScratch[:0], iter.Key())
		keyScratch = priKey
		if !ok {
			continue
		}
		val, closer, getErr := d.e.db.Get(priKey)
		if getErr != nil {
			if errors.Is(getErr, pebble.ErrNotFound) {
				continue
			}
			return getErr
		}
		r := &v3.GrantRecord{}
		uErr := unmarshalRecord(val, r)
		closer.Close()
		if uErr != nil {
			return fmt.Errorf("IterateGrantsByEntitlementBucket: unmarshal: %w", uErr)
		}
		if !yield(r) {
			return nil
		}
	}
	return iter.Error()
}

// DropAllGrantDigests removes every stored digest node. Called when a
// seal-time build fails partway: a partially built digest that LOOKS
// present would violate the present-means-exact contract, whereas
// absent digests just make readers re-read the grants until the next
// successful seal recalculates them.
func (d *Digests) DropAllGrantDigests(ctx context.Context) error {
	return d.e.withWrite(func() error {
		d.e.db.SetGrantDigestsPresent(false)
		return d.e.db.DropKeyRange(DigestLowerBound(), DigestUpperBound(), writeOpts(d.e.opts.durability))
	})
}

// DropAllGrantDigestState removes every stored digest node AND the
// whole by_entitlement_principal_hash index, and clears the engine's
// digests-present flag. For callers that are about to mutate grants
// through paths that bypass the engine's index maintenance entirely
// (the synccompactor's fold merge): after this, digests read as
// "missing — recalculate", never as stale-but-present, and subsequent
// engine-path writes skip per-entitlement invalidation tombstones.
// Two range tombstones: the digest keyspace and the hash-index
// keyspace are NOT adjacent (typeCounter/typeSession sit between
// them), so this must never be collapsed into one span.
func (d *Digests) DropAllGrantDigestState(ctx context.Context) error {
	return d.e.withWrite(func() error {
		d.e.db.SetGrantDigestsPresent(false)
		opts := writeOpts(d.e.opts.durability)
		if err := d.e.db.DropKeyRange(DigestLowerBound(), DigestUpperBound(), opts); err != nil {
			return err
		}
		return d.e.db.DropKeyRange(GrantByEntPrincHashLowerBound(), GrantByEntPrincHashUpperBound(), opts)
	})
}

// The per-record digest-invalidation obligation (partition nodes +
// whole-file root + hash-index range, present-means-exact) lives in
// rawdb itself (RecordBatch.stageGrantDigestInvalidation), KEY-DERIVED
// from the grant primary key and gated on the digests-present flag.
// The engine-side batch form for callers that invalidate MANY named
// partitions at once is InvalidateGrantDigestPartitions (repair /
// compaction), which hoists the global-root delete out of the loop.
