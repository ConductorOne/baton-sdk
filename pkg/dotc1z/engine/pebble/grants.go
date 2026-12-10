package pebble

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"
	"google.golang.org/protobuf/types/known/timestamppb"

	v3 "github.com/conductorone/baton-sdk/pb/c1/storage/v3"
	"github.com/conductorone/baton-sdk/pkg/dotc1z/engine/pebble/codec"
	"github.com/conductorone/baton-sdk/pkg/dotc1z/engine/pebble/internal/rawdb"
	batonGrant "github.com/conductorone/baton-sdk/pkg/types/grant"
)

// PutGrantRecord writes a grant record + its remaining secondary index entries,
// atomically in a single pebble.Batch.
//
// This is the engine's canonical write path; other record types
// follow the same shape (read the previous primary if any → delete
// its index entries → write the new primary → write the new index
// entries → commit).
func (r *Records) PutGrantRecord(ctx context.Context, rec *v3.GrantRecord) error {
	if rec == nil {
		return errors.New("PutGrantRecord: nil record")
	}
	return r.PutGrantRecords(ctx, rec)
}

// PutGrantRecords writes N grants through a single RecordBatch —
// StageGrantPutInline derives the index obligations inside rawdb, so
// primary and index keys land in one atomic commit. This is the bulk
// path the adapter's PutGrants uses.
//
// Mutation safety. Connectors can legitimately emit the same
// external_id twice within a single sync (paginated sources,
// deduplication bugs in upstream APIs, etc.). To prevent orphan
// index entries from earlier duplicates, we pre-scan records to find
// the latest occurrence of each external_id and process only those —
// earlier duplicates are dropped before any batch byte is written.
// db.Get doesn't see in-batch writes either way, so this dedup pass is
// required: neither the old read-before-write path nor a pure skip-Get
// path drops earlier duplicates in the same batch.
//
// Read-before-write overwrite probe. On a NON-fresh sync the engine
// must Get the prior primary key so StageGrantPutInline can stage the
// overwrite obligations — grant index keys are KEY-derived (identity
// key), so the probe is an existence check, not a value read: the
// stale-index cleanup and digest invalidation the deriver stages are
// keyed off the same identity. On a FRESH sync the keyspace is empty
// by construction (StartNewSync excises it) so the Get is guaranteed
// to return ErrNotFound and we skip it — saves an LSM lookup per
// record on the bulk path.
//
// One RecordBatch. Primary and index keys are staged into a single
// batch via StageGrantPutInline, which derives the index obligations
// inside rawdb — one commit, primary+index atomic. (This path
// historically split primary and index keys into two batches to
// preserve each key family's natural sort order for Pebble's
// flushable-batch promotion; the choke-point migration collapsed
// them, trading that micro-optimization for atomicity and
// can't-forget index derivation.)
func (r *Records) PutGrantRecords(ctx context.Context, records ...*v3.GrantRecord) error {
	if len(records) == 0 {
		return nil
	}
	return r.e.withWrite(func() error {
		if err := r.e.requireCurrentSync(); err != nil {
			return err
		}
		batch := r.e.db.NewRecordBatch()
		defer batch.Close()

		if _, err := r.stageGrantRecords(batch, records); err != nil {
			return err
		}
		opts := recordWriteOpts
		// One atomic commit: primary rows and their index/invalidation
		// obligations ride the same batch, so a primary commit landing
		// without its index entries is unexpressible.
		return batch.Commit(opts)
	})
}

// Caller holds the write barrier and commits the batch.
func (r *Records) stageGrantRecords(batch *rawdb.RecordBatch, records []*v3.GrantRecord) (uint64, error) {
	if len(records) == 0 {
		return 0, nil
	}
	// skipGet fires exactly once per fresh sync — only the first
	// grant-staging call sees the keyspace empty by construction.
	// Subsequent calls in the same fresh sync still need
	// read-before-write to clean up index entries that the prior
	// in-sync calls already committed (e.g. paginated sources
	// emitting an external_id on two pages).
	skipGet := r.e.takeFreshGrantsEmpty()

	// Dedup pre-pass: keep only the LAST occurrence of each
	// structured grant identity. The map value is the records[]
	// index — when we re-iterate, we process record i only if
	// dedup[ext] == i.
	type dedupKey struct {
		id grantIdentity
	}
	var dedup map[dedupKey]int
	if len(records) > 1 {
		dedup = make(map[dedupKey]int, len(records))
		for i, rec := range records {
			if rec == nil {
				continue
			}
			id, err := grantIdentityFromRecord(rec)
			if err != nil {
				return 0, err
			}
			dedup[dedupKey{id}] = i
		}
	}

	var staged uint64
	for i, rec := range records {
		if rec == nil {
			continue
		}
		id, err := grantIdentityFromRecord(rec)
		if err != nil {
			return 0, err
		}
		if dedup != nil {
			if dedup[dedupKey{id}] != i {
				continue
			}
		}
		staged++
		key := encodeGrantIdentityKey(id)
		val, err := marshalRecord(rec)
		if err != nil {
			return 0, err
		}
		// One typed op stages the row and everything it owes:
		// prior-row index cleanup, by_principal, needs_expansion,
		// digest invalidation. Index keys derive from the primary
		// key (identity-encoded); the prior value is retained only
		// long enough to clean a changed source-scope index entry.
		if skipGet {
			if err := batch.StageGrantPutInline(key, val, nil, rec.GetNeedsExpansion()); err != nil {
				return 0, err
			}
			continue
		}
		oldVal, closer, getErr := r.e.db.Get(key)
		switch {
		case getErr == nil:
			err = batch.StageGrantPutInline(key, val, oldVal, rec.GetNeedsExpansion())
			closer.Close()
		case errors.Is(getErr, pebble.ErrNotFound):
			err = batch.StageGrantPutInline(key, val, nil, rec.GetNeedsExpansion())
		default:
			return 0, fmt.Errorf("PutGrantRecords: get old: %w", getErr)
		}
		if err != nil {
			return 0, err
		}
	}
	return staged, nil
}

// PutExpandedGrantRecords is the grant-expander write path — the
// engine side of GrantStore.StoreExpandedGrants, and its only caller.
//
// What distinguishes it from PutGrantRecords is a single
// read-before-write. The expander must preserve each grant's existing
// Expansion / NeedsExpansion / DiscoveredAt side-state, which requires
// reading the prior primary value. That same read also yields the bytes
// needed to delete the prior value's stale index entries. The old path
// did BOTH a GetGrantRecord in the adapter (to preserve side-state) AND
// a db.Get here (to clean indexes) — two point lookups per grant. This
// path issues one and uses it for both.
//
// records arrive as freshly translated v3 GrantRecords with NO
// preservation or discovered_at stamping applied; this method performs
// the merge so the read it already issues does double duty.
func (r *Records) PutExpandedGrantRecords(ctx context.Context, records []*v3.GrantRecord) error {
	if len(records) == 0 {
		return nil
	}
	r.e.expandedWriteCalls.Add(1)
	r.e.expandedWriteRows.Add(int64(len(records)))
	return r.e.withWrite(func() error {
		if err := r.e.requireCurrentSync(); err != nil {
			return err
		}
		batch := r.e.db.NewRecordBatch()
		defer batch.Close()

		now := timestamppb.Now()

		// Dedup pre-pass: keep only the LAST occurrence of each
		// structured grant identity. The expander appends the same deterministic
		// grant id more than once when it merges sources for a
		// principal across a source page, so without this the earlier
		// occurrences would leak orphan index entries (db.Get can't see
		// in-batch writes). Same safety net as PutGrantRecords.
		var dedup map[grantIdentity]int
		if len(records) > 1 {
			dedup = make(map[grantIdentity]int, len(records))
			for i, rec := range records {
				if rec == nil {
					continue
				}
				id, err := grantIdentityFromRecord(rec)
				if err != nil {
					return err
				}
				dedup[id] = i
			}
		}

		// Scratch buffers reused across every record. pebble.Batch.Set
		// and Delete copy their key/value arguments, so one buffer can
		// back the primary key and the marshaled value in turn — the
		// per-record key/marshal allocations were the engine's hottest
		// allocator on the expansion write path. (Index-key scratch
		// lives inside the RecordBatch; the typed ops splice index keys
		// from the primary key.)
		var keyScratch, valScratch []byte
		var prior v3.GrantRecord
		for i, rec := range records {
			if rec == nil {
				continue
			}
			id, err := grantIdentityFromRecord(rec)
			if err != nil {
				return err
			}
			if dedup != nil && dedup[id] != i {
				continue
			}
			if err := func() error {
				ext := rec.GetExternalId()
				keyScratch = appendGrantIdentityKey(keyScratch[:0], id)

				oldVal, closer, getErr := r.e.db.Get(keyScratch)
				switch {
				case getErr == nil:
					defer closer.Close()
					// Preserve the prior record's expansion side-state +
					// discovered_at (StoreExpandedGrants contract). The prior
					// value's index cleanup is the typed op's obligation.
					prior.Reset()
					if err := unmarshalRecord(oldVal, &prior); err != nil {
						return fmt.Errorf("PutExpandedGrantRecords: unmarshal prior %q: %w", ext, err)
					}
					rec.SetExpansion(prior.GetExpansion())
					rec.SetNeedsExpansion(prior.GetNeedsExpansion())
					rec.SetDiscoveredAt(prior.GetDiscoveredAt())
					rec.SetSourceScopeKey(prior.GetSourceScopeKey())
				case errors.Is(getErr, pebble.ErrNotFound):
					// No prior record: discovered_at is stamped below unless the
					// translation already carried one.
				default:
					return fmt.Errorf("PutExpandedGrantRecords: get old %q: %w", ext, getErr)
				}
				if rec.GetDiscoveredAt() == nil {
					rec.SetDiscoveredAt(now)
				}

				val, err := marshalRecordAppend(valScratch[:0], rec)
				if err != nil {
					return err
				}
				valScratch = val
				// Deferred regime: arms the rebuild marker, cleans the prior
				// needs_expansion entry (by_principal is excised+rebuilt at
				// seal), stages row + conditional needs_expansion + digest
				// invalidation.
				var priorVal []byte
				if getErr == nil {
					priorVal = oldVal
				}
				return batch.StageGrantPutDeferred(keyScratch, val, priorVal, rec.GetNeedsExpansion())
			}(); err != nil {
				return err
			}
		}

		if r.e.test.recordCommitHook != nil {
			if err := r.e.test.recordCommitHook(); err != nil {
				return err
			}
		}
		// One atomic commit: rows and their obligations ride the same
		// batch, so a primary commit landing without its index entries
		// is unexpressible.
		return batch.Commit(recordWriteOpts)
	})
}

// PutSynthesizedGrantRecords writes expander-synthesized grants that the caller
// guarantees are brand-new by structured grant identity. It skips the
// read-before-write Get in PutExpandedGrantRecords because there is no prior
// value whose Expansion/NeedsExpansion/DiscoveredAt or index entries must be
// preserved/cleaned.
func (r *Records) PutSynthesizedGrantRecords(ctx context.Context, records []*v3.GrantRecord) error {
	if len(records) == 0 {
		return nil
	}
	r.e.synthesizedWriteCalls.Add(1)
	r.e.synthesizedWriteRows.Add(int64(len(records)))
	return r.e.withWrite(func() error {
		if err := r.e.requireCurrentSync(); err != nil {
			return err
		}
		batch := r.e.db.NewRecordBatch()
		defer batch.Close()

		now := timestamppb.Now()
		var keyScratch, valScratch []byte
		for _, rec := range records {
			if rec == nil {
				continue
			}
			id, err := grantIdentityFromRecord(rec)
			if err != nil {
				return err
			}
			keyScratch = appendGrantIdentityKey(keyScratch[:0], id)
			if rec.GetDiscoveredAt() == nil {
				rec.SetDiscoveredAt(now)
			}
			val, err := marshalRecordAppend(valScratch[:0], rec)
			if err != nil {
				return err
			}
			valScratch = val
			// Deferred regime; the caller guarantees brand-new identities,
			// so there is no prior row to clean (hadOldVal=false).
			if err := batch.StageGrantPutDeferred(keyScratch, val, nil, rec.GetNeedsExpansion()); err != nil {
				return err
			}
		}
		if r.e.test.recordCommitHook != nil {
			if err := r.e.test.recordCommitHook(); err != nil {
				return err
			}
		}
		// One atomic commit: rows and their obligations ride the same
		// batch, so a primary commit landing without its index entries
		// is unexpressible.
		return batch.Commit(recordWriteOpts)
	})
}

type synthesizedGrantRecord struct {
	id          grantIdentity
	entitlement *v3.EntitlementRef
	principal   *v3.PrincipalRef
	sources     batonGrant.Sources
}

// PutSynthesizedGrantContributions batch-writes one destination's synthesized
// contributions. It is the fallback for stores/engines that cannot run a
// layer-scoped layer session (see BeginSynthesizedGrantLayer); the layer path
// is preferred because it publishes sorted SSTs instead of out-of-order batch
// commits.
func (r *Records) PutSynthesizedGrantContributions(ctx context.Context, records []synthesizedGrantRecord) error {
	if len(records) == 0 {
		return nil
	}
	r.e.synthesizedWriteCalls.Add(1)
	r.e.synthesizedWriteRows.Add(int64(len(records)))
	return r.putSynthesizedGrantContributionsBatch(ctx, records)
}

// synthLayerSegmentRows is the default row count at which an open layer
// session cuts its current segment and hands it to the background worker for
// merge into an SST. Cutting mid-layer is safe: nothing reads a layer's rows
// until the next layer begins, and keys are globally unique, so segments may
// cover overlapping key ranges without conflict. Segments keep the merge
// fan-in small, bound temp-disk usage, and overlap merge work with the
// producer's compute instead of serializing it at the layer boundary.
const synthLayerSegmentRows = 8_000_000

func synthLayerSegmentLimit() int64 {
	if raw := os.Getenv("BATON_PEBBLE_SYNTH_LAYER_SEGMENT_ROWS"); raw != "" {
		if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil && parsed > 0 {
			return parsed
		}
	}
	return synthLayerSegmentRows
}

// synthLayerSegment is one finalized batch of sorted spill chunks awaiting
// merge on the session's background worker.
type synthLayerSegment struct {
	name   string
	chunks []string
}

// synthGrantLayerSession accumulates one topological layer's synthesized grant
// rows as encoded (key, value) pairs in a background-sorted spill sorter.
// Every segLimit rows the current sorter is finalized into a segment and
// queued for the background worker, which k-way merges the segment's chunks
// into one SST while the producer keeps encoding. The producer ingests
// finished SSTs on its next Add or at Finish, under writeMu; the worker
// never touches the DB. Finish flushes the tail segment, waits the worker
// out, and ingests what remains. Encoding happens at Add time, so the
// session never retains references into the caller's reused buffers. One
// session at a time; the expansion driver is the single producer.
type synthGrantLayerSession struct {
	dir      string
	sorter   *spillSorter
	sortSem  chan struct{}
	segIdx   int
	segRows  int64
	segLimit int64

	// segCh carries finalized segments to the worker; its capacity bounds
	// how many segments can stack up before Add blocks (backpressure).
	// segMu guards segErr (the worker's first failure, surfaced on the next
	// Add/Finish) and ready (merged SST paths awaiting ingest).
	segCh  chan synthLayerSegment
	segWG  sync.WaitGroup
	segMu  sync.Mutex
	segErr error
	ready  []string

	// arenaFree recycles the 128MiB chunk arenas across all of the
	// session's segment sorters (see spillArenaFreeList).
	arenaFree *spillArenaFreeList

	now        *timestamppb.Timestamp
	keyScratch []byte
	valScratch []byte
	srcScratch batonGrant.Sources
	rec        *v3.GrantRecord // reused across rows; see fillSynthGrantRecord
	rows       int64
}

func (s *synthGrantLayerSession) setErr(err error) {
	s.segMu.Lock()
	if s.segErr == nil {
		s.segErr = err
	}
	s.segMu.Unlock()
}

func (s *synthGrantLayerSession) takeErr() error {
	s.segMu.Lock()
	defer s.segMu.Unlock()
	return s.segErr
}

func (s *synthGrantLayerSession) pushReady(sstPath string) {
	s.segMu.Lock()
	s.ready = append(s.ready, sstPath)
	s.segMu.Unlock()
}

func (s *synthGrantLayerSession) takeReady() []string {
	s.segMu.Lock()
	defer s.segMu.Unlock()
	out := s.ready
	s.ready = nil
	return out
}

func (s *synthGrantLayerSession) segName() string {
	return fmt.Sprintf("synth-grant-layer-seg%03d", s.segIdx)
}

// cutSegment finalizes the current sorter into a segment for the worker and
// starts a fresh sorter for the next segment. Blocks when the worker is more
// than one segment behind.
func (s *synthGrantLayerSession) cutSegment() error {
	chunks, err := s.sorter.finalize()
	if err != nil {
		return err
	}
	name := s.segName()
	s.segIdx++
	s.segRows = 0
	s.sorter = newSpillSorter(s.dir, s.segName(), s.sortSem, deferredIndexSpillChunkBytes)
	s.sorter.free = s.arenaFree
	if len(chunks) == 0 {
		return nil
	}
	s.segCh <- synthLayerSegment{name: name, chunks: chunks}
	return nil
}

// BeginSynthesizedGrantLayer opens a layer-scoped layer session. The ingested
// SSTs carry primary rows only; the by_principal index is always rebuilt at
// EndSync, so no inline index maintenance is skipped by taking this path.
// The boolean is part of the store-level contract (non-Pebble stores report
// false and callers fall back to StoreNewExpandedGrantContributions).
func (r *Records) BeginSynthesizedGrantLayer(ctx context.Context) (bool, error) {
	err := r.e.withWrite(func() error {
		if err := r.e.requireCurrentSync(); err != nil {
			return err
		}
		if r.e.synthLayer != nil {
			return errors.New("pebble: synthesized grant layer session already open")
		}
		r.e.synthLayer = &synthGrantLayerSession{
			now:      timestamppb.Now(),
			rec:      &v3.GrantRecord{},
			segLimit: synthLayerSegmentLimit(),
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return true, nil
}

// initSynthLayerSession lazily allocates the session's temp dir, first
// sorter, and background merge worker on the first Add.
func (r *Records) initSynthLayerSession(ctx context.Context, s *synthGrantLayerSession) error {
	dir, err := r.e.prepareStagingDir("", "pebble-synth-grant-layer-")
	if err != nil {
		return fmt.Errorf("synth grant layer: mkdir temp: %w", err)
	}
	s.dir = dir
	sorters := min(4, max(2, runtime.GOMAXPROCS(0)/2))
	s.sortSem = make(chan struct{}, sorters)
	s.arenaFree = newSpillArenaFreeList(deferredIndexSpillChunkBytes, sorters+2)
	// deferredIndexSpillChunkBytes, not bulkSpillKeyChunkBytes: like the
	// deferred index build, the layer session is one producer with one live
	// sorter carrying full grant records. 8MiB chunks turned one whale layer
	// into a 3,400-way merge with ~3.4GB of read buffers; 128MiB chunks keep
	// each segment's merge fan-in small.
	s.sorter = newSpillSorter(dir, s.segName(), s.sortSem, deferredIndexSpillChunkBytes)
	s.sorter.free = s.arenaFree
	s.segCh = make(chan synthLayerSegment, 1)
	s.segWG.Add(1)
	go func() {
		defer s.segWG.Done()
		for seg := range s.segCh {
			// After a failure (or abort), drain remaining segments without
			// merging; Finish surfaces the stored error.
			if s.takeErr() != nil {
				continue
			}
			// The merge unlinks each chunk as it drains it; a merge that
			// fails partway leaves its remaining chunks, and the SST, to the
			// session's final dir cleanup.
			sstPath := filepath.Join(s.dir, seg.name+".sst")
			if err := mergeSortedSpillChunksToSST(ctx, r.e.fs(), sstPath, seg.name, seg.chunks); err != nil {
				s.setErr(err)
				continue
			}
			s.pushReady(sstPath)
		}
	}()
	return nil
}

// ingestReadyLocked ingests the SSTs the worker has finished, one call per
// SST because segments cover overlapping key ranges. Requires writeMu, so
// an ingest can never land inside CheckpointTo's Flush→Checkpoint→truncate
// window: pebble's flushable-ingest path writes a WAL record naming the
// SSTs, and truncateCheckpointWALs would discard it from the snapshot.
func (r *Records) ingestReadyLocked(ctx context.Context, s *synthGrantLayerSession) error {
	for _, sstPath := range s.takeReady() {
		if err := r.e.db.IngestSSTs(ctx, []string{sstPath}); err != nil {
			err = fmt.Errorf("synth grant layer: ingest %s: %w", filepath.Base(sstPath), err)
			s.setErr(err)
			return err
		}
	}
	return nil
}

// AddSynthesizedGrantLayerContributions encodes records into the open layer
// session. Rows become readable as the producer ingests finished segments
// on later Adds; callers must not rely on visibility before
// FinishSynthesizedGrantLayer returns.
func (r *Records) AddSynthesizedGrantLayerContributions(ctx context.Context, records []synthesizedGrantRecord) error {
	if len(records) == 0 {
		return nil
	}
	return r.e.withWrite(func() error {
		s := r.e.synthLayer
		if s == nil {
			return errors.New("pebble: no open synthesized grant layer session")
		}
		if err := s.takeErr(); err != nil {
			return err
		}
		if err := r.ingestReadyLocked(ctx, s); err != nil {
			return err
		}
		if s.sorter == nil {
			// Segment SSTs carry primary rows only; make sure EndSync builds
			// the deferred by_principal index even if no batch write set the
			// flag. Arm the marker BEFORE initializing the session: if the
			// marker lands but init fails, the worst case is a spurious
			// (cheap) rebuild at EndSync. The reverse order could leave an
			// initialized session whose later Adds skip this block, ingesting
			// rows with the rebuild unarmed.
			if err := r.e.db.ArmDeferredGrantIndex(); err != nil {
				return err
			}
			if err := r.initSynthLayerSession(ctx, s); err != nil {
				return err
			}
		}
		r.e.synthesizedWriteCalls.Add(1)
		r.e.synthesizedWriteRows.Add(int64(len(records)))
		for i := range records {
			rec := &records[i]
			if rec.entitlement == nil || rec.principal == nil || len(rec.sources) == 0 {
				continue
			}
			s.keyScratch = appendGrantIdentityKey(s.keyScratch[:0], rec.id)
			// external_id (field 2) is hand-encoded FIRST — it is the
			// lowest-numbered field these records carry, so emitting it
			// before the base marshal preserves canonical field order
			// without materializing a per-row concat string.
			s.valScratch = appendSynthGrantExternalIDWire(s.valScratch[:0], rec)
			fillSynthGrantRecord(s.rec, rec, s.now)
			val, err := marshalRecordAppend(s.valScratch, s.rec)
			if err != nil {
				return err
			}
			// sources (field 9) is the record's highest field, so appending
			// it after the base marshal matches the deterministic byte order.
			val, s.srcScratch = appendGrantSourcesWire(val, s.srcScratch, rec.sources)
			s.valScratch = val
			if err := s.sorter.add(s.keyScratch, val); err != nil {
				return err
			}
			s.rows++
			s.segRows++
		}
		if s.segLimit > 0 && s.segRows >= s.segLimit {
			if err := s.cutSegment(); err != nil {
				return err
			}
		}
		return nil
	})
}

// FinishSynthesizedGrantLayer flushes the session's tail segment, waits for
// the background worker to merge every queued segment, ingests the merged
// SSTs, and closes the session. No-op if no session is open or the session
// saw no rows.
func (r *Records) FinishSynthesizedGrantLayer(ctx context.Context) error {
	return r.e.withWrite(func() error {
		s := r.e.synthLayer
		r.e.synthLayer = nil
		if s == nil {
			return nil
		}
		if s.dir != "" {
			defer r.e.removeStagingDir(s.dir)
		}
		if s.sorter == nil {
			return nil
		}
		var finishErr error
		chunks, err := s.sorter.finalize()
		if err != nil {
			finishErr = err
		} else if len(chunks) > 0 {
			s.segCh <- synthLayerSegment{name: s.segName(), chunks: chunks}
		}
		close(s.segCh)
		s.segWG.Wait()
		if err := s.takeErr(); err != nil && finishErr == nil {
			finishErr = err
		}
		if finishErr != nil {
			return finishErr
		}
		return r.ingestReadyLocked(ctx, s)
	})
}

// AbortSynthesizedGrantLayer discards an in-flight layer session: already
// ingested segments remain in the DB (their rows are idempotent overwrites on
// retry), staged chunks and merged-but-uningested SSTs are dropped. Safe to
// call with no open session, and after Close (it does not touch the DB).
func (r *Records) AbortSynthesizedGrantLayer(ctx context.Context) error {
	r.e.writeMu.Lock()
	defer r.e.writeMu.Unlock()
	return r.abortSynthesizedGrantLayerLocked(ctx)
}

func (r *Records) abortSynthesizedGrantLayerLocked(_ context.Context) error {
	s := r.e.synthLayer
	r.e.synthLayer = nil
	if s == nil {
		return nil
	}
	if s.sorter != nil {
		s.sorter.abort()
	}
	if s.segCh != nil {
		// Make the worker drain queued segments without merging them.
		s.setErr(errors.New("pebble: synthesized grant layer session aborted"))
		close(s.segCh)
		s.segWG.Wait()
	}
	if s.dir != "" {
		r.e.removeStagingDir(s.dir)
	}
	return nil
}

func (r *Records) putSynthesizedGrantContributionsBatch(ctx context.Context, records []synthesizedGrantRecord) error {
	return r.e.withWrite(func() error {
		if err := r.e.requireCurrentSync(); err != nil {
			return err
		}
		batch := r.e.db.NewRecordBatch()
		defer batch.Close()

		now := timestamppb.Now()
		var keyScratch, valScratch []byte
		var srcScratch batonGrant.Sources
		rec2 := &v3.GrantRecord{} // reused across rows; see fillSynthGrantRecord
		for i := range records {
			rec := &records[i]
			if rec.entitlement == nil || rec.principal == nil || len(rec.sources) == 0 {
				continue
			}
			keyScratch = appendGrantIdentityKey(keyScratch[:0], rec.id)
			// external_id first; see AddSynthesizedGrantLayerContributions.
			valScratch = appendSynthGrantExternalIDWire(valScratch[:0], rec)
			fillSynthGrantRecord(rec2, rec, now)
			val, err := marshalRecordAppend(valScratch, rec2)
			if err != nil {
				return err
			}
			// sources (field 9) is the record's highest field, so appending
			// it after the base marshal matches the deterministic byte order.
			val, srcScratch = appendGrantSourcesWire(val, srcScratch, rec.sources)
			valScratch = val
			// Deferred regime: synthesized grants are brand-new (no prior
			// row) and never expandable (needsExpansion=false).
			if err := batch.StageGrantPutDeferred(keyScratch, val, nil, false); err != nil {
				return err
			}
		}
		if r.e.test.recordCommitHook != nil {
			if err := r.e.test.recordCommitHook(); err != nil {
				return err
			}
		}
		// One atomic commit: rows and their obligations ride the same
		// batch, so a primary commit landing without its index entries
		// is unexpressible.
		return batch.Commit(recordWriteOpts)
	})
}

// UnsafePutUniqueGrantRecords is the trusted-import write path: it writes
// records unconditionally, with NO read-before-write and NO dedup pass. Do not
// use it for live connector output. The engine must currently be in fresh-sync
// mode, and the caller must guarantee each external_id appears at most once
// across the whole sync (not just within this batch). Primary + index key/value
// encoding — including the proto marshal — runs in parallel across GOMAXPROCS
// workers; a single goroutine then stages the pre-encoded bytes into a single
// RecordBatch and commits it.
//
// Unlike PutGrantRecords this skips the per-record db.Get that PutGrantRecords
// performs on every batch after the first of a fresh sync. That read-before-
// write only exists to clean up stale index entries when an external_id is
// rewritten within a sync — impossible when the caller guarantees global
// uniqueness for the imported sync.
func (r *Records) UnsafePutUniqueGrantRecords(ctx context.Context, records ...*v3.GrantRecord) error {
	if len(records) == 0 {
		return nil
	}
	return r.e.withWrite(func() error {
		if !r.e.IsFreshSync() {
			return errors.New("UnsafePutUniqueGrantRecords: sync is not fresh")
		}
		// Fail-loud defense (review suggestion): on the fresh syncs this
		// path requires, digest state is provably absent (StartNewSync's
		// ResetForNewSync excised it), so the typed ops' digest
		// invalidation is a no-op. If digests ever read as present here,
		// the freshness contract itself is broken — refuse rather than
		// silently tombstone the digest keyspace of a trusted import.
		if r.e.db.GrantDigestsPresent() {
			return errors.New("UnsafePutUniqueGrantRecords: digest state present on a fresh sync; freshness contract violated")
		}
		// Consume the fresh-grants-empty bit: the keyspace is no longer
		// provably empty, so a subsequent PutGrantRecords in this sync must
		// take its read-before-write path to clean up index entries on
		// overwrites of identities written here.
		_ = r.e.takeFreshGrantsEmpty()

		type encoded struct {
			priKey         []byte
			priVal         []byte
			needsExpansion bool
		}
		enc := make([]encoded, len(records))

		workers := runtime.GOMAXPROCS(0)
		if workers < 1 {
			workers = 1
		}
		chunk := (len(records) + workers - 1) / workers
		var (
			wg     sync.WaitGroup
			encErr error
			errMu  sync.Mutex
			failed atomic.Bool
		)
		for w := 0; w < workers; w++ {
			lo := w * chunk
			hi := lo + chunk
			if hi > len(records) {
				hi = len(records)
			}
			if lo >= hi {
				break
			}
			wg.Add(1)
			go func(lo, hi int) {
				defer wg.Done()
				for i := lo; i < hi; i++ {
					if failed.Load() {
						return
					}
					rec := records[i]
					if rec == nil {
						continue
					}
					val, err := marshalRecord(rec)
					if err != nil {
						errMu.Lock()
						if encErr == nil {
							encErr = err
						}
						errMu.Unlock()
						failed.Store(true)
						return
					}
					id, err := grantIdentityFromRecord(rec)
					if err != nil {
						errMu.Lock()
						if encErr == nil {
							encErr = err
						}
						errMu.Unlock()
						failed.Store(true)
						return
					}
					enc[i] = encoded{
						priKey:         encodeGrantIdentityKey(id),
						priVal:         val,
						needsExpansion: rec.GetNeedsExpansion(),
					}
				}
			}(lo, hi)
		}
		wg.Wait()
		if encErr != nil {
			return encErr
		}

		batch := r.e.db.NewRecordBatch()
		defer batch.Close()
		for i := range enc {
			if enc[i].priKey == nil {
				continue
			}
			// Inline regime, brand-new rows (caller-guaranteed unique):
			// the typed op splices index keys from the primary key on the
			// staging goroutine — cheaper than the encode-from-identity
			// the parallel workers used to do, and unforgettable.
			if err := batch.StageGrantPutInline(enc[i].priKey, enc[i].priVal, nil, enc[i].needsExpansion); err != nil {
				return err
			}
		}

		opts := recordWriteOpts
		// One atomic commit: rows and their obligations ride the same
		// batch, so a primary commit landing without its index entries
		// is unexpressible.
		return batch.Commit(opts)
	})
}

// GetGrantRecord fetches a grant record by its raw public id via the
// bare-id lookup (candidate-split probing, exactly-one rule — lookup.go).
func (r *Records) GetGrantRecord(ctx context.Context, externalID string) (*v3.GrantRecord, error) {
	id, err := r.resolveGrantIdentityByExternalID(ctx, externalID)
	if err != nil {
		return nil, err
	}
	key := encodeGrantIdentityKey(id)
	val, closer, err := r.e.db.Get(key)
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	rec := &v3.GrantRecord{}
	if err := unmarshalRecord(val, rec); err != nil {
		return nil, fmt.Errorf("GetGrantRecord: unmarshal: %w", err)
	}
	return rec, nil
}

// DeleteGrantRecord removes a grant and its index entries by raw public id.
// A missing/unresolvable id is a no-op; an ambiguous id is an error (a
// lossy string must never guess a delete).
func (r *Records) DeleteGrantRecord(ctx context.Context, externalID string) error {
	return r.e.withWrite(func() error {
		id, err := r.resolveGrantIdentityByExternalID(ctx, externalID)
		if err != nil {
			if errors.Is(err, pebble.ErrNotFound) {
				return nil
			}
			return err
		}
		return r.deleteGrantByIdentityLocked(id)
	})
}

// DeleteGrantByIdentityRefs removes a grant addressed by its structural
// refs — the exact delete path for callers that hold the full grant. No
// lossy id string is involved. Deleting a non-existent grant is a no-op.
func (r *Records) DeleteGrantByIdentityRefs(ctx context.Context, rec *v3.GrantRecord) error {
	id, err := grantIdentityFromRecord(rec)
	if err != nil {
		return fmt.Errorf("DeleteGrantByIdentityRefs: %w", err)
	}
	return r.e.withWrite(func() error {
		return r.deleteGrantByIdentityLocked(id)
	})
}

// grantDeleteBatchChunk bounds how many grant deletes ride one RecordBatch.
//
// Sized for peak batch memory, not for fsync count. A staged delete is 6
// batch ops (primary + by_principal + by_needs_expansion + the two digest
// DeleteRanges + the global root), and its bytes are dominated by the
// entitlement id repeated across them: measured on this engine, one grant
// stages ~225 B at a 16-char entitlement id, ~640 B at 75 chars, and ~1.6 KB
// at 215 chars. So 1000 grants is ~0.2–1.6 MiB of in-memory batch, while
// 10000 would be ~2.2–16 MiB and keeps scaling with id length.
//
// The fsync count barely cares: against the ~90000 fsyncs the batching
// removes, 90 commits versus 9 is noise, so the 10x lower peak memory is the
// better side of that trade.
const grantDeleteBatchChunk = 1000

// DeleteGrantsByIdentityRefs is the plural sibling of
// DeleteGrantByIdentityRefs: it removes N grants addressed by their
// structural refs, staging the deletes into chunked RecordBatches instead of
// one commit per grant.
//
// Why this exists: the singular path commits once per grant with
// pebble.Sync (the engine's default durability), so a bulk caller pays one
// fsync per grant. On network-attached storage that is ~10ms each — the
// syncer's external-principal cleanup measured ~956s to delete ~90k grants.
// Chunking amortizes the fsync across the chunk. Durability is deliberately
// unchanged: each chunk still commits with writeOpts(e.opts.durability), so
// crash semantics are identical, only the fsync count drops.
//
// Per-grant semantics match deleteGrantByIdentityLocked exactly, including
// the existence probe: an absent key stages nothing, so a delete of a
// non-existent grant stays a true no-op and does not invalidate the
// entitlement's digest partition.
//
// The chunk is also the unit of cancellation — see deleteGrantsByIdentities.
func (r *Records) DeleteGrantsByIdentityRefs(ctx context.Context, records ...*v3.GrantRecord) error {
	if len(records) == 0 {
		return nil
	}
	ids := make([]grantIdentity, 0, len(records))
	for _, rec := range records {
		id, err := grantIdentityFromRecord(rec)
		if err != nil {
			return fmt.Errorf("DeleteGrantsByIdentityRefs: %w", err)
		}
		ids = append(ids, id)
	}
	return r.deleteGrantsByIdentities(ctx, grantDeleteBatchChunk, ids)
}

// ForEachGrantKeyForEntitlementResource calls visit with each primary grant key
// whose entitlement belongs to (resourceTypeID, resourceID). key aliases the
// iterator buffer and is valid only for the duration of visit.
func (r *Records) ForEachGrantKeyForEntitlementResource(ctx context.Context, resourceTypeID, resourceID string, visit func(key []byte) error) error {
	if r.e.db == nil {
		return ErrEngineClosing
	}
	prefix := encodeGrantPrimaryEntitlementResourcePrefix(resourceTypeID, resourceID)
	iter, err := r.e.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upperBoundOf(prefix),
	})
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(iter.Key()); err != nil {
			return err
		}
	}
	return iter.Error()
}

// DeleteGrantsForEntitlementResourceMissingFrom deletes every grant whose
// entitlement belongs to (resourceTypeID, resourceID) and whose primary key is
// absent from both src and keepKeys, returning how many it deleted. Grant
// primary keys carry no sync id, so a key in r is the same bytes as the same
// grant's key in src.
//
// Rows present in src or in keepKeys are left untouched, including their stored
// value. Deletes commit in grantDeleteBatchChunk-sized batches while the scan
// runs; the iterator's snapshot isolates the scan from those commits.
func (r *Records) DeleteGrantsForEntitlementResourceMissingFrom(
	ctx context.Context,
	src *Engine,
	resourceTypeID, resourceID string,
	keepKeys map[string]struct{},
) (int64, error) {
	if src == nil || src.db == nil || r.e.db == nil {
		return 0, ErrEngineClosing
	}
	prefix := encodeGrantPrimaryEntitlementResourcePrefix(resourceTypeID, resourceID)
	iter, err := r.e.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upperBoundOf(prefix),
	})
	if err != nil {
		return 0, err
	}
	defer iter.Close()

	var deleted int64
	pending := make([]grantIdentity, 0, grantDeleteBatchChunk)
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		if err := r.deleteGrantsByIdentities(ctx, grantDeleteBatchChunk, pending); err != nil {
			return err
		}
		deleted += int64(len(pending))
		pending = pending[:0]
		return nil
	}
	for iter.First(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return deleted, err
		}
		key := iter.Key()
		if len(keepKeys) > 0 {
			if _, keep := keepKeys[string(key)]; keep {
				continue
			}
		}
		_, closer, err := src.db.Get(key)
		if err == nil {
			closer.Close()
			continue
		}
		if !errors.Is(err, pebble.ErrNotFound) {
			return deleted, err
		}
		id, ok := decodeGrantIdentityKey(key)
		if !ok {
			return deleted, fmt.Errorf("delete grants missing from source: malformed grant key %x", key)
		}
		pending = append(pending, id)
		if len(pending) == grantDeleteBatchChunk {
			if err := flush(); err != nil {
				return deleted, err
			}
		}
	}
	if err := iter.Error(); err != nil {
		return deleted, err
	}
	return deleted, flush()
}

// deleteGrantsByIdentities commits ids in chunk-sized RecordBatches under a
// single write-lock acquisition. chunk is a parameter so tests can drive the
// boundary without a grantDeleteBatchChunk-sized fixture.
//
// ctx is re-checked at every chunk boundary: a 90k-grant delete is otherwise
// uninterruptible. Aborting mid-way is safe: committed chunks are durable
// and the caller's dirty flag is already set, and a resumed sync re-derives
// its delete set and re-issues these deletes, which are idempotent. The
// sealed state cannot change mid-call: seal takes writeMu, which this holds.
func (r *Records) deleteGrantsByIdentities(ctx context.Context, chunk int, ids []grantIdentity) error {
	if len(ids) == 0 {
		return nil
	}
	// A non-positive chunk would make the loop below never advance, spinning
	// forever while holding the write lock — an unkillable hang. No
	// production caller can reach that (both pass the constant), so clamp
	// rather than error: the call still does exactly what it was asked to
	// do, just at the default chunking.
	if chunk <= 0 {
		chunk = grantDeleteBatchChunk
	}
	// One lock acquisition for the whole call, not one per grant.
	return r.e.withWrite(func() error {
		for start := 0; start < len(ids); start += chunk {
			if err := ctx.Err(); err != nil {
				return err
			}
			end := min(start+chunk, len(ids))
			if err := r.deleteGrantsByIdentityChunkLocked(ids[start:end]); err != nil {
				return err
			}
		}
		return nil
	})
}

// deleteGrantsByIdentityChunkLocked stages one chunk of grant deletes into a
// single RecordBatch and commits it once. Caller holds the engine write lock.
func (r *Records) deleteGrantsByIdentityChunkLocked(ids []grantIdentity) error {
	batch := r.e.db.NewRecordBatch()
	defer batch.Close()

	staged := 0
	for _, id := range ids {
		ok, err := r.stageGrantDeleteIfPresentLocked(batch, id)
		if err != nil {
			return err
		}
		if ok {
			staged++
		}
	}
	if staged == 0 {
		return nil
	}
	return batch.Commit(writeOpts(r.e.opts.durability))
}

// stageGrantDeleteIfPresentLocked stages one grant row's removal (and the
// index/digest obligations the typed op derives) into batch, reporting
// whether anything was staged. A missing row stages nothing — staging
// unconditionally would emit digest invalidations for identities that never
// existed. Caller holds the engine write lock.
//
// Shared by the singular and batched delete paths so they cannot drift.
func (r *Records) stageGrantDeleteIfPresentLocked(batch *rawdb.RecordBatch, id grantIdentity) (bool, error) {
	key := encodeGrantIdentityKey(id)

	oldVal, closer, err := r.e.db.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	// StageGrantDelete derives the source-scope index cleanup from oldVal, so
	// the closer stays open across the call. It copies what it keeps, so the
	// staged batch holds nothing that outlives the release below.
	if err := batch.StageGrantDelete(key, oldVal); err != nil {
		closer.Close()
		return false, err
	}
	closer.Close()
	return true, nil
}

// deleteGrantByIdentityLocked deletes one grant row and its index entries.
// Caller holds the engine write lock (withWrite).
func (r *Records) deleteGrantByIdentityLocked(id grantIdentity) error {
	batch := r.e.db.NewRecordBatch()
	defer batch.Close()

	staged, err := r.stageGrantDeleteIfPresentLocked(batch, id)
	if err != nil {
		return err
	}
	if !staged {
		return nil
	}
	return batch.Commit(writeOpts(r.e.opts.durability))
}

// grantIndexKeys returns the secondary-index keys for r. Folded families
// (by_entitlement, by_entitlement_resource, and by_principal_resource_type) are
// served by primary or by_principal prefix scans and are deliberately not
// written.
func grantIndexKeys(r *v3.GrantRecord) [][]byte {
	id, err := grantIdentityFromRecord(r)
	if err != nil {
		return nil
	}
	keys := make([][]byte, 0, 3)
	keys = append(keys, encodeGrantByPrincipalIdentityIndexKey(id))
	if r.GetNeedsExpansion() {
		keys = append(keys, encodeGrantByNeedsExpansionIdentityIndexKey(id))
	}
	if scope := r.GetSourceScopeKey(); scope != "" {
		keys = append(keys, encodeGrantBySourceScopeIndexKey(scope, id))
	}
	return keys
}

// NOTE (2b): the per-path index/invalidation helper quartet
// (writeGrantIndexes, writeGrantIndexesScratch,
// writeGrantIndexesForIdentityScratch, deleteGrantIndexesScratch,
// deleteGrantIndexesRaw) is GONE. Their obligations moved into rawdb's
// typed record ops (StageGrantPutInline / StageGrantPutDeferred /
// StageGrantDelete), which derive index keys from the primary key by
// pinned byte splices and stage digest invalidation + the deferred
// marker through the Open-wired RecordDerivers — a caller can no
// longer stage a grant row and forget what it owes.

// clearDeferredIdxPending clears the durable deferred-index obligations after
// a successful rebuild while the engine remains sealed.
func (e *Engine) clearDeferredIdxPending() error {
	// AllowSealed: runs inside EndSync's sealed finalize window, right
	// after the deferred build (see Adapter.EndSync).
	return e.withWriteAllowSealed(func() error {
		return e.db.ClearDeferredGrantIndexMarkers()
	})
}

// IterateGrants iterates all grants in primary-key order. yield returns
// false to stop iteration.
func (r *Records) IterateGrants(ctx context.Context, yield func(*v3.GrantRecord) bool) error {
	prefix := encodeGrantPrefix()
	iter, err := r.e.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upperBoundOf(prefix),
	})
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		rec := &v3.GrantRecord{}
		if err := unmarshalRecord(iter.Value(), rec); err != nil {
			return fmt.Errorf("iterate grants: %w", err)
		}
		if !yield(rec) {
			return nil
		}
	}
	return iter.Error()
}

// IterateGrantsByEntitlement iterates the primary grant keyspace for the given
// raw entitlement id, yielding each grant in encoded principal-key order.
// The id resolves through the bare-id lookup; an id matching no entitlement
// iterates nothing. yield returns false to stop.
func (r *Records) IterateGrantsByEntitlement(ctx context.Context, entitlementID string, yield func(*v3.GrantRecord) bool) error {
	entID, err := r.resolveGrantScanEntitlementIdentity(ctx, entitlementID)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil
		}
		return err
	}
	indexPrefix := encodeGrantPrimaryEntitlementPrefix(entID)
	iter, err := r.e.db.NewIter(&pebble.IterOptions{
		LowerBound: indexPrefix,
		UpperBound: upperBoundOf(indexPrefix),
	})
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		rec := &v3.GrantRecord{}
		if err := unmarshalRecord(iter.Value(), rec); err != nil {
			return fmt.Errorf("iterate by entitlement: %w", err)
		}
		if !yield(rec) {
			return nil
		}
	}
	return iter.Error()
}

// IterateGrantsByPrincipal iterates the by_principal index.
func (r *Records) IterateGrantsByPrincipal(ctx context.Context, principalRT, principalID string, yield func(*v3.GrantRecord) bool) error {
	indexPrefix := encodeGrantByPrincipalPrefix(principalRT, principalID)
	iter, err := r.e.db.NewIter(&pebble.IterOptions{
		LowerBound: indexPrefix,
		UpperBound: upperBoundOf(indexPrefix),
	})
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		components, ok := decodeTupleComponents(iter.Key(), indexPrefix, 4)
		if !ok {
			continue
		}
		rec, err := getGrantByIdentity(ctx, r.e.db, grantIdentity{
			entitlement: entitlementIdentity{
				resourceTypeID: components[0],
				resourceID:     components[1],
				stripped:       components[2] == idFlagStripped,
				tail:           components[3],
			},
			principalTypeID: principalRT,
			principalID:     principalID,
		})
		if err != nil {
			if errors.Is(err, pebble.ErrNotFound) {
				continue
			}
			return err
		}
		if !yield(rec) {
			return nil
		}
	}
	return iter.Error()
}

// IterateGrantsByPrincipalResourceType iterates the by_principal index narrowed
// to a principal resource type. Yields each grant whose principal carries the
// given resource_type. Stops when yield returns false.
func (r *Records) IterateGrantsByPrincipalResourceType(ctx context.Context, principalRT string, yield func(*v3.GrantRecord) bool) error {
	indexPrefix := encodeGrantByPrincipalResourceTypeIdentityPrefix(principalRT)
	iter, err := r.e.db.NewIter(&pebble.IterOptions{
		LowerBound: indexPrefix,
		UpperBound: upperBoundOf(indexPrefix),
	})
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		components, ok := decodeTupleComponents(iter.Key(), indexPrefix, 5)
		if !ok {
			continue
		}
		rec, err := getGrantByIdentity(ctx, r.e.db, grantIdentity{
			entitlement: entitlementIdentity{
				resourceTypeID: components[1],
				resourceID:     components[2],
				stripped:       components[3] == idFlagStripped,
				tail:           components[4],
			},
			principalTypeID: principalRT,
			principalID:     components[0],
		})
		if err != nil {
			if errors.Is(err, pebble.ErrNotFound) {
				continue
			}
			return fmt.Errorf("iterate by principal_rt: %w", err)
		}
		if !yield(rec) {
			return nil
		}
	}
	return iter.Error()
}

// IterateGrantsByNeedsExpansion iterates the needs_expansion index,
// yielding each grant whose NeedsExpansion flag is currently set.
// yield returns false to stop.
//
// Pebble-equivalent of the SQLite partial index
// `WHERE needs_expansion = 1`. Backs PendingExpansionPage on the
// grant store.
func (r *Records) IterateGrantsByNeedsExpansion(ctx context.Context, yield func(*v3.GrantRecord) bool) error {
	indexPrefix := encodeGrantByNeedsExpansionPrefix()
	iter, err := r.e.db.NewIter(&pebble.IterOptions{
		LowerBound: indexPrefix,
		UpperBound: upperBoundOf(indexPrefix),
	})
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		components, ok := decodeTupleComponents(iter.Key(), indexPrefix, 6)
		if !ok {
			continue
		}
		rec, err := getGrantByIdentity(ctx, r.e.db, grantIdentity{
			entitlement: entitlementIdentity{
				resourceTypeID: components[0],
				resourceID:     components[1],
				stripped:       components[2] == idFlagStripped,
				tail:           components[3],
			},
			principalTypeID: components[4],
			principalID:     components[5],
		})
		if err != nil {
			if errors.Is(err, pebble.ErrNotFound) {
				continue
			}
			return fmt.Errorf("iterate needs_expansion: %w", err)
		}
		if !yield(rec) {
			return nil
		}
	}
	return iter.Error()
}

// Tuple-component decoders for index-key tails. Thin wrappers over
// codec.DecodeTupleStringAlias so the engine and the canonical codec
// share one implementation of the escape rules, and the no-escape
// common path avoids the intermediate []byte allocation before the
// string conversion. The previous hand-rolled versions silently
// swallowed malformed escape sequences (returning truncated strings);
// these report decode failure by returning the zero value, which iter
// callers treat as "skip this entry" — same observable behavior on
// well-formed keys, fail-safe on corruption.

// decodeTwoTupleComponents decodes the first two tuple-encoded string
// components from an index key relative to its prefix. Components are
// separated by a single 0x00 byte; intra-component NUL/0x01 bytes are
// escape-encoded per codec.AppendTupleString. Returns (a, b, true) on
// success or ("", "", false) if the tail is empty, malformed, or has
// fewer than two components.
func decodeTwoTupleComponents(key, prefix []byte) (string, string, bool) {
	components, ok := decodeTupleComponents(key, prefix, 2)
	if !ok {
		return "", "", false
	}
	return components[0], components[1], true
}

func decodeGrantIdentityKey(key []byte) (grantIdentity, bool) {
	prefix := []byte{versionV3, typeGrant, 0x00}
	return decodeGrantIdentityTail(key, prefix)
}

func decodeTupleComponents(key, prefix []byte, want int) ([]string, bool) {
	if want <= 0 || len(key) <= len(prefix) {
		return nil, false
	}
	tail := key[len(prefix):]
	out := make([]string, 0, want)
	off := 0
	for off <= len(tail) && len(out) < want {
		decoded, next, ok := codec.DecodeTupleStringAlias(tail, off)
		if !ok {
			return nil, false
		}
		out = append(out, string(decoded))
		if next >= len(tail) {
			break
		}
		off = next + 1
	}
	if len(out) != want {
		return nil, false
	}
	return out, true
}

func decodeGrantIdentityTail(key, prefix []byte) (grantIdentity, bool) {
	if len(key) <= len(prefix) {
		return grantIdentity{}, false
	}
	tail := key[len(prefix):]
	off := 0
	nextString := func() (string, bool) {
		decoded, next, ok := codec.DecodeTupleStringAlias(tail, off)
		if !ok {
			return "", false
		}
		off = next + 1
		return string(decoded), true
	}
	entRT, ok := nextString()
	if !ok {
		return grantIdentity{}, false
	}
	entRID, ok := nextString()
	if !ok {
		return grantIdentity{}, false
	}
	entFlag, ok := nextString()
	if !ok {
		return grantIdentity{}, false
	}
	entTail, ok := nextString()
	if !ok {
		return grantIdentity{}, false
	}
	principalRT, ok := nextString()
	if !ok {
		return grantIdentity{}, false
	}
	principalID, ok := nextString()
	if !ok {
		return grantIdentity{}, false
	}
	return grantIdentity{
		entitlement: entitlementIdentity{
			resourceTypeID: entRT,
			resourceID:     entRID,
			stripped:       entFlag == idFlagStripped,
			tail:           entTail,
		},
		principalTypeID: principalRT,
		principalID:     principalID,
	}, true
}
