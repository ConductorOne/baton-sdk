package sync //nolint:revive,nolintlint // Backwards-compatible package name.

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/connectorstore"
	"github.com/conductorone/baton-sdk/pkg/dotc1z"
	"github.com/conductorone/baton-sdk/pkg/dotc1z/c1zstore"
)

// ledgeredStore restores the sync backend hidden by a double that embeds
// only c1zstore.Store, forwards SetWriteHook, and reports Metadata from
// the source store. setStore requires that backend.
type ledgeredStore struct {
	c1zstore.Store
	c1zstore.PageLedgerStore
	writeHookSetter
	EntitlementGraphStore
	c1zstore.GrantGenerationDigestReader
	dotc1z.IngestInvariantStore
	c1zstore.IngestInvariantVerificationWriter
	expandedGrantLayerStorer
	newExpandedGrantStorer
	newExpandedGrantContributionStorer
	resourceRecordDeleter
	entitlementRecordDeleter
	grantByRefsDeleter
	grantsByRefsBatchDeleter
	meta connectorstore.StoreMetadata
}

func (s *ledgeredStore) Metadata() connectorstore.StoreMetadata { return s.meta }

// withLedgerCaps wraps double with the ledger and write-hook capabilities of
// ledgerSource, which must be an open Pebble store. Every other call reaches double.
func withLedgerCaps(t testing.TB, double, ledgerSource c1zstore.Store) c1zstore.Store {
	t.Helper()
	backend, ok := ledgerSource.(syncBackend)
	require.True(t, ok, "real store does not implement syncBackend")
	hook, ok := ledgerSource.(writeHookSetter)
	require.True(t, ok, "real store does not implement SetWriteHook")
	return promoteLedgeredDeletes(&ledgeredStore{
		Store:                              double,
		PageLedgerStore:                    backend,
		writeHookSetter:                    hook,
		EntitlementGraphStore:              backend,
		GrantGenerationDigestReader:        backend,
		IngestInvariantStore:               backend,
		IngestInvariantVerificationWriter:  backend,
		expandedGrantLayerStorer:           backend,
		newExpandedGrantStorer:             backend,
		newExpandedGrantContributionStorer: backend,
		meta:                               ledgerSource.Metadata(),
	}, double)
}

// withTripwireLedgerCaps wraps double so it type-asserts as a Pebble store
// with a page ledger, while every ledger or write-hook call panics with the
// method name. For doubles whose assertion is that the path under test
// touches nothing else in the store.
func withTripwireLedgerCaps(double c1zstore.Store) c1zstore.Store {
	return promoteLedgeredDeletes(&ledgeredStore{
		Store:           double,
		PageLedgerStore: tripwireLedger{},
		writeHookSetter: tripwireLedger{},
		meta:            connectorstore.StoreMetadata{Engine: string(c1zstore.EnginePebble)},
	}, double)
}

// tripwireLedger panics with the method name on every call. A nil embedded
// interface would panic too, but through a hardware fault, which Go 1.27.5
// turns into a fatal error on Windows AMX hosts (golang/go#82978).
type tripwireLedger struct{}

func (tripwireLedger) SetWriteHook(c1zstore.WriteHook) {
	panic("ledger tripwire: SetWriteHook")
}

func (tripwireLedger) State(context.Context) (c1zstore.LedgerState, error) {
	panic("ledger tripwire: State")
}

func (tripwireLedger) BeginCollecting(context.Context, []c1zstore.LedgerWork, map[string]string) error {
	panic("ledger tripwire: BeginCollecting")
}

func (tripwireLedger) BeginFromToken(
	context.Context, string, string, map[string]string, c1zstore.LedgerCounters, []c1zstore.LedgerWork, c1zstore.LedgerQueuePhase,
) (string, error) {
	panic("ledger tripwire: BeginFromToken")
}

func (tripwireLedger) BeginExpanding(context.Context) error {
	panic("ledger tripwire: BeginExpanding")
}

func (tripwireLedger) Seal(context.Context, c1zstore.SyncStats) error {
	panic("ledger tripwire: Seal")
}

func (tripwireLedger) BeginPass(context.Context, []c1zstore.LedgerWork, []string) error {
	panic("ledger tripwire: BeginPass")
}

func (tripwireLedger) PendingWork(context.Context, uint64, int) ([]c1zstore.LedgerWork, c1zstore.LedgerQueuePhase, error) {
	panic("ledger tripwire: PendingWork")
}

func (tripwireLedger) PendingWorkAfter(context.Context, uint64, int) ([]c1zstore.LedgerWork, c1zstore.LedgerQueuePhase, error) {
	panic("ledger tripwire: PendingWorkAfter")
}

func (tripwireLedger) HasScheduledWork(context.Context, string) (bool, error) {
	panic("ledger tripwire: HasScheduledWork")
}

func (tripwireLedger) BeginPage() c1zstore.PageWriter {
	panic("ledger tripwire: BeginPage")
}

func (tripwireLedger) CompletePendingWork(context.Context, c1zstore.LedgerWork, string, c1zstore.LedgerCounters) error {
	panic("ledger tripwire: CompletePendingWork")
}

func (tripwireLedger) GetLedgerRow(context.Context, c1zstore.LedgerActionIdentity) (*c1zstore.LedgerRow, bool, error) {
	panic("ledger tripwire: GetLedgerRow")
}

func (tripwireLedger) LedgerFacts(context.Context) (map[string]string, error) {
	panic("ledger tripwire: LedgerFacts")
}

func (tripwireLedger) LedgerCounters(context.Context) (c1zstore.LedgerCounters, error) {
	panic("ledger tripwire: LedgerCounters")
}

func (tripwireLedger) FoldLedgerCounters(context.Context, string) error {
	panic("ledger tripwire: FoldLedgerCounters")
}

func (tripwireLedger) PutCounterBucket(context.Context, string, uint32, c1zstore.LedgerCounters) error {
	panic("ledger tripwire: PutCounterBucket")
}

func (tripwireLedger) PutLedgerFacts(context.Context, map[string]string) error {
	panic("ledger tripwire: PutLedgerFacts")
}

func (tripwireLedger) ArchiveLedgerReport(context.Context) ([]byte, error) {
	panic("ledger tripwire: ArchiveLedgerReport")
}

func (tripwireLedger) GetArchivedLedgerReport(context.Context) ([]byte, error) {
	panic("ledger tripwire: GetArchivedLedgerReport")
}

func (tripwireLedger) SetRetainLedgerTokens(bool) {
	panic("ledger tripwire: SetRetainLedgerTokens")
}

func (tripwireLedger) DropLedger(context.Context) error {
	panic("ledger tripwire: DropLedger")
}

func (tripwireLedger) LedgerFrontier(context.Context) (*c1zstore.LedgerFrontier, bool, error) {
	panic("ledger tripwire: LedgerFrontier")
}

func (tripwireLedger) BoundSyncUnstarted(context.Context) (bool, error) {
	panic("ledger tripwire: BoundSyncUnstarted")
}

func promoteLedgeredDeletes(base *ledgeredStore, double c1zstore.Store) c1zstore.Store {
	_, grantRefs := double.(grantByRefsDeleter)
	_, grantBatch := double.(grantsByRefsBatchDeleter)
	_, resources := double.(resourceRecordDeleter)
	_, entitlements := double.(entitlementRecordDeleter)
	switch {
	case resources && entitlements && grantRefs && grantBatch:
		return &ledgeredDeleteAll{ledgeredStore: base}
	case grantRefs && grantBatch && !resources && !entitlements:
		return &ledgeredGrantDeletes{ledgeredStore: base}
	case grantRefs && !grantBatch && !resources && !entitlements:
		return &ledgeredGrantRefs{ledgeredStore: base}
	case !resources && !entitlements && !grantRefs && !grantBatch:
		return base
	default:
		panic(fmt.Sprintf("ledger wrapper has no delete combination: refs=%t batch=%t resources=%t entitlements=%t",
			grantRefs, grantBatch, resources, entitlements))
	}
}

type ledgeredGrantRefs struct{ *ledgeredStore }

func (s *ledgeredGrantRefs) DeleteGrantByRefs(ctx context.Context, grant *v2.Grant) error {
	return s.Store.(grantByRefsDeleter).DeleteGrantByRefs(ctx, grant)
}

type ledgeredGrantDeletes struct{ *ledgeredStore }

func (s *ledgeredGrantDeletes) DeleteGrantByRefs(ctx context.Context, grant *v2.Grant) error {
	return s.Store.(grantByRefsDeleter).DeleteGrantByRefs(ctx, grant)
}

func (s *ledgeredGrantDeletes) DeleteGrantsByRefs(ctx context.Context, grants ...*v2.Grant) error {
	return s.Store.(grantsByRefsBatchDeleter).DeleteGrantsByRefs(ctx, grants...)
}

type ledgeredDeleteAll struct{ *ledgeredStore }

func (s *ledgeredDeleteAll) DeleteResourceRecord(ctx context.Context, resourceTypeID, resourceID string) error {
	return s.Store.(resourceRecordDeleter).DeleteResourceRecord(ctx, resourceTypeID, resourceID)
}

func (s *ledgeredDeleteAll) DeleteEntitlementByRefs(ctx context.Context, entitlement *v2.Entitlement) error {
	return s.Store.(entitlementRecordDeleter).DeleteEntitlementByRefs(ctx, entitlement)
}

func (s *ledgeredDeleteAll) DeleteGrantByRefs(ctx context.Context, grant *v2.Grant) error {
	return s.Store.(grantByRefsDeleter).DeleteGrantByRefs(ctx, grant)
}

func (s *ledgeredDeleteAll) DeleteGrantsByRefs(ctx context.Context, grants ...*v2.Grant) error {
	return s.Store.(grantsByRefsBatchDeleter).DeleteGrantsByRefs(ctx, grants...)
}
