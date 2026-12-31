# Grant digest bucket-width preparation: verification plan

Written 2026-12-16, after reading the current digest code on `main`
(`1216b809`) and before any production file was changed. The criteria below
are behavioral; none depends on how the refactor is written.

## Goal

The grant digest code in `pkg/dotc1z/engine/pebble` stops spelling the bucket
width as a literal. Every width-dependent computation is derived from
`digestBucketHashLen`, `digestLeafPrefixLen` and `digestMaxWidthBits`, and a
bucket index is a `uint32`. A later change can then move those constants from
2/2/16 to 3/3/24, with a `GrantDigestABIVersion` bump, by editing little more
than the constants.

This change does not make that move.

## Constraints

- **No stored byte changes at 2/2/16.** Hash-index keys and values, digest
  node keys and values, stored root widths, the whole-file root and the ABI
  stamp are byte-identical to `main` for every input.
- **`GrantDigestABIVersion` stays 2.** If the refactor cannot be done without
  an ABI change, stop and report.
- **No read-API change.** `GetEntitlementGrantDigestNodes`,
  `ScanEntitlementGrantBucket`, `PrincipalDigestBucket` and
  `DirtyEntitlementBuckets` return the same results and the same errors for
  every level and index.
- **Cost.** The seal-time fold (`grantDigestFold`) is on the EndSync path. Its
  per-row cost stays O(1) and its per-partition close stays O(touched
  buckets). Its scratch memory goes from O(2^`digestMaxWidthBits`) allocated
  up front to O(touched buckets in the largest partition).
- Risk: HIGH (silent and durable; a wrong digest prunes a real diff).

## Criteria

| ID | Criterion | Instrument |
| --- | --- | --- |
| C1 | Stored digest and hash-index bytes are identical to `main` for: no grants; zero-grant entitlements; a width-0 partition; partitions at both sides of the `chooseDigestWidth` boundaries for widths 1 to 4; a mid-width partition; a partition at `digestMaxWidthBits`; several partitions in one file; the whole-file root. | `TestGrantDigestGolden*`: SHA-256 over the digest keyspace and the hash index, expected values committed from a run on `main`. |
| C2 | Read-API output is identical to `main` at levels 0, 1, native, native+1, 8 and 16. | Same test, second hash over the node lists. |
| C3 | The golden test detects a one-bit change in a stored leaf or a changed leaf-prefix shift. | Planted violation on `main`, reverted. |
| C4 | Old and new code produce the same stored bytes, compared directly. | Hex dump of both keyspaces from a `main` worktree and from the branch, `cmp`. |
| C5 | Existing digest tests pass: `digest_test.go`, `grant_digest_*_test.go` (ABI, crash, repair, global root, hash). | `go test ./pkg/dotc1z/... ./pkg/connectorstore/...` |
| C6 | No literal 16, `uint16` or `Uint16` remains in non-test digest code. | `rg` over `digest.go`, `grant_digest*.go`, `adapter_reader.go`, `keys.go`. |
| C7 | With the constants set to 3/3/24 locally, the package compiles, a digest builds at a width above 16, and build, compare and bucket scan agree with a recount from the primary records. | Local run, not committed. |
| C8 | Fold cost at 16 bits does not regress. | `BenchmarkNewGrantDigestFold`, `BenchmarkGrantDigestBuildFromSpill`, before and after. |
| C9 | Rows reaching `grantDigestFold.add` out of bucket order fail the build instead of writing a wrong leaf. | Unit test on the fold. |
| C10 | Repository gates: `make lint`. | |

## Out of scope, recorded for the 24-bit change

- Raising the constants and bumping `GrantDigestABIVersion`.
- Read-side and repair-side memory that scales with stored leaves.
- Tests that assert the 16-bit values (`DigestBucketHashBits == 16`, level 17
  errors).

## Change orders

- **CO1 (extension, 2026-12-17).** The C7 run showed the fold's scratch at
  3/3/24 holding one entry per 24-bit bucket: 14.5M entries (404 MB) for a
  33.5M-row partition whose chosen width is 17. `grantDigestFold` now
  accumulates at `chooseDigestWidth` of the build's total row count
  (`spillSorter.count`) and `closePartition` errors if a partition's width
  exceeds it. Stays HIGH and inside the constraints: stored bytes are
  unchanged (C1, C2, C4 re-run), and the Cost constraint's bound tightens to
  at most min(partition rows, 2^`chooseDigestWidth`(build rows)) entries. New
  criterion C11: a partition wider than the fold's resolution fails the build
  (`TestGrantDigestFoldRejectsPartitionAboveResolution`).
