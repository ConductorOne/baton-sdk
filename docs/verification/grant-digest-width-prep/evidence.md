# Grant digest bucket-width preparation: verification evidence

Plan: `docs/verification/grant-digest-width-prep/plan.md`, committed before
any production file changed. One change order, CO1. Baseline is `main` at
`1216b809`. Measurements are from one linux/arm64 machine with 6 cores.

## Criterion status

| ID | Status | Evidence |
| --- | --- | --- |
| C1 | verified to stated coverage | `TestGrantDigestGolden` and `TestGrantDigestGoldenMaxWidth` pass on `main` code (expected hashes generated there, identical across three processes) and on every commit of the branch. The max-width case is 16,777,217 rows in one partition (stored width 16) followed by a 1,536-row partition. |
| C2 | verified to stated coverage | Same tests, read hash over `GetEntitlementGrantDigestNodes` at levels 0, 1, native, native+1, 8, 16. |
| C3 | verified | On `main`: flipping one byte of `packDigestLeaf` output fails `tiny`, `width-boundaries` and `spill-width-8-boundary`; XORing one bit into the leaf prefix at width 16 in `closePartition` fails the max-width case. Both reverted. |
| C4 | verified to stated coverage | Hex dump of the digest keyspace and the hash index for the five default corpora: 146,895 lines from a `main` worktree and from the branch, `cmp` reports no difference, SHA-256 `c8eefc92…f113129` for both. Not done: a comparison on a larger generated `.c1z`; `cmd/baton-fixture-gen` does not compile on `main`. |
| C5 | verified | `go test -tags=baton_lambda_support ./pkg/dotc1z/... ./pkg/connectorstore/... -count=1` passes; `-race` on `-run 'Digest|Golden'` passes. Two existing tests were edited for types only, no expected value changed: `TestGrantDigestSpliceMatchesEncode` (compares against the top `digestMaxWidthBits` bits computed with uint64 arithmetic) and `TestHashIndexIsHashOrdered` (`var prev` type). |
| C6 | verified | `rg '\b16\b|uint16|Uint16'` over `digest.go`, `grant_digest.go`, `grant_digest_build.go`, `grant_digest_repair.go`, `adapter_reader.go`, `keys.go`: one hit, the constant `digestMaxWidthBits = 16`. |
| C7 | verified to stated coverage | See "Run at 3/3/24". |
| C8 | verified | See "Benchmarks". |
| C9 | verified | `TestGrantDigestFoldRejectsOutOfOrderBuckets`. |
| C10 | verified | `golangci-lint run ./pkg/dotc1z/...`: 0 issues. `make lint` reports one finding, in `pkg/connectorbuilder/connectorbuilder.go:426`, a file this change does not touch. |
| C11 | verified | `TestGrantDigestFoldRejectsPartitionAboveResolution`. |

## Structural coverage

Profile from `-run 'Digest|Golden|Repair'`. The helpers
(`readDigestHashPrefix`, `leafPrefixOfBucket`, `digestHashPrefix.bucket`,
`.leafPrefix`, `.put`), `leafKeyPrefix` and `bucketOfHash` are at 100%. The
uncovered blocks in `foldPartitionNodes`, `foldedLeafBuckets`,
`computeBucketsAtWidth`, `newGrantDigestFold`, `add`, `closePartition` and
`splitGrantHashIndexKey` are iterator and batch error returns, the
malformed-key `continue`s and the wrong-length content-hash rejections. All
predate this change and none of their conditions changed. The profile was
taken before CO1; CO1 adds one branch, covered by C11's test.

## Benchmarks

`go test ./pkg/dotc1z/engine/pebble/ -run '^$' -bench 'GrantDigestFold|GrantDigestBuildFromSpill' -benchmem -count=6`,
`main` against the branch head, medians from `benchstat`.

| Benchmark | sec/op | B/op | allocs/op |
| --- | --- | --- | --- |
| `NewGrantDigestFold` | 138.9µs → 168ns | 1,049,387 → 160 | 5 → 2 |
| `GrantDigestBuildFromSpill`, 20,000 partitions × 50 rows | 424.8ms → 433.1ms (+2.0%) | 10.65 → 9.67 MiB (−9.2%) | 41.2k, no change |
| `GrantDigestBuildFromSpill`, 1 partition × 2,000,000 rows | 1.753s, no change | 6.58 → 5.55 MiB (−15.8%) | 10.1k, no change |

The +2.0% was measured with other load on the machine. Per-row work in `add`
is one comparison against the last scratch entry.

## Run at 3/3/24

Local only, constants changed in a throwaway worktree.

- Builds and vets with only the three constants changed. 3/2/24, 3/3/16 and
  5/5/40 fail to compile on the asserts.
- No non-test code fails. Forced widths 17, 20 and 24 on a 5,000-grant
  partition: every leaf prefix is 3 bytes with the low bits zero; per-bucket
  count and XOR match a recount from the primary records
  (`PrincipalBucketHash >> (64-width)`, `GrantRecordContentHash`); bucket
  scans at levels 17, 20 and 24 return exactly the recounted grants; level 24
  is accepted and level 25 errors; a one-grant difference reports exactly
  that grant's bucket at 20 vs 20, 20 vs 12, 24 vs 24 and 24 vs 17.
- Natural width 17 through the spill fold, 33,554,433 rows in one partition:
  131,072 leaves, counts sum to the row count,
  `foldedLeafBuckets(17) == computeBucketsAtWidth(17)`.
- Fold scratch for that partition: 14,506,894 entries (404 MB) before CO1,
  131,072 entries (3.1 MB) after.
- Tests that fail at 3/3/24 because they assert 16-bit facts:
  `TestPrincipalBucketHashMatchesServedBuckets` (`DigestBucketHashBits != 16`,
  the level-17 subtest), the `TestGrantDigestGolden` state hashes, and the
  SQLite `TestFixtureGoldenDigests` `.golden` files.
- A file sealed at 2/2/16 and opened by a 3/3/24 build without a
  `GrantDigestABIVersion` bump is trusted and its hash-index lookups miss.
  With the bump, a read-only open reports "never built" and a writable open
  drops the state.

## Not verified

- An independent evidence audit and a second decorrelated read of the final
  diff.
- Stored width above 17 from a natural build at 3/3/24. Width 24 needs about
  4.3 billion rows in one partition; it was reached only by forcing it.
- Windows, and `-race` beyond the digest tests.
