package synccompactor

import (
	"context"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"
	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	v3 "github.com/conductorone/baton-sdk/pb/c1/storage/v3"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/dotc1z"
	enginepkg "github.com/conductorone/baton-sdk/pkg/dotc1z/engine/pebble"
)

type grantResourceKey struct {
	resourceTypeID string
	resourceID     string
}

// clearExpandedGrantsForReplace runs the expansion rollback on the output before
// full expansion. Replacement removes direct grants, and expansion only adds
// contributions, so expanded grants derived from a removed grant would persist.
// The rollback deletes grants whose Sources lack a self-source and clears the
// Sources of grants that have one, so full expansion rebuilds them from the
// direct grants that remain.
func (c *Compactor) clearExpandedGrantsForReplace(ctx context.Context, syncID string) error {
	eng, ok := enginepkg.AsEngine(c.compactedC1z)
	if !ok {
		return errors.New("replace grants: compacted store is not a pebble engine")
	}
	_, err := eng.Expansion().RollbackExpansion(ctx, syncID, false, false)
	if err != nil && !errors.Is(err, enginepkg.ErrNothingToRollBack) {
		return fmt.Errorf("replace grants: clear expanded grants: %w", err)
	}
	return nil
}

// applyReplaceGrants implements WithReplaceGrants on a merged destination. It
// walks the inputs after entries[0] from newest to oldest. The first input that
// synced grants for a resource and holds at least one grant on that resource
// owns it: every grant in dest on that resource that is absent from both the
// owner and any newer input's untargeted grants is deleted.
func (c *Compactor) applyReplaceGrants(ctx context.Context, destEng *enginepkg.Engine) (int64, error) {
	l := ctxzap.Extract(ctx)
	owned := make(map[grantResourceKey]struct{})
	newerUntargetedGrantKeys := make(map[string]struct{})
	var total int64
	for i := len(c.entries) - 1; i >= 1; i-- {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		recordUntargeted := i > 1
		replaced, err := c.replaceGrantsFromInput(ctx, destEng, c.entries[i].FilePath, owned, newerUntargetedGrantKeys, recordUntargeted)
		total += replaced
		if err != nil {
			return total, err
		}
	}
	l.Info("compactor: replaced grants from later inputs",
		zap.Int64("replaced_grants", total),
		zap.Int("replaced_resources", len(owned)),
	)
	return total, nil
}

func (c *Compactor) replaceGrantsFromInput(
	ctx context.Context,
	destEng *enginepkg.Engine,
	sourcePath string,
	owned map[grantResourceKey]struct{},
	newerUntargetedGrantKeys map[string]struct{},
	recordUntargeted bool,
) (_ int64, retErr error) {
	if _, err := readCompactionInputFormat(sourcePath); err != nil {
		return 0, err
	}
	w, err := dotc1z.NewStore(ctx, sourcePath, dotc1z.WithReadOnly(true), dotc1z.WithTmpDir(c.tmpDir), dotc1z.WithDecoderPool(c.decoderPool))
	if err != nil {
		return 0, fmt.Errorf("open input %s: %w", sourcePath, err)
	}
	defer func() {
		retErr = joinSourceStoreCloseError(retErr, w.Close(ctx), sourcePath)
	}()
	srcEng, ok := enginepkg.AsEngine(w)
	if !ok {
		return 0, fmt.Errorf("input %s is not a pebble c1z", sourcePath)
	}

	filter, err := buildGrantReplacementFilter(ctx, srcEng, sourcePath)
	if err != nil {
		return 0, err
	}

	var claimed []grantResourceKey
	var untargeted []grantResourceKey
	err = srcEng.ForEachDistinctGrantEntitlementResource(ctx, func(resourceTypeID, resourceID string) error {
		key := grantResourceKey{resourceTypeID: resourceTypeID, resourceID: resourceID}
		if _, ok := owned[key]; ok {
			return nil
		}
		allowed, err := filter.allows(ctx, srcEng, key)
		if err != nil {
			return err
		}
		if allowed {
			claimed = append(claimed, key)
		} else if recordUntargeted {
			untargeted = append(untargeted, key)
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("scan grant resources in %s: %w", sourcePath, err)
	}

	var total int64
	for _, key := range claimed {
		owned[key] = struct{}{}
		replaced, err := destEng.Records().DeleteGrantsForEntitlementResourceMissingFrom(
			ctx, srcEng, key.resourceTypeID, key.resourceID, newerUntargetedGrantKeys,
		)
		total += replaced
		if err != nil {
			return total, fmt.Errorf("replace grants for %s/%s: %w", key.resourceTypeID, key.resourceID, err)
		}
	}

	for _, key := range untargeted {
		err := srcEng.Records().ForEachGrantKeyForEntitlementResource(ctx, key.resourceTypeID, key.resourceID, func(grantKey []byte) error {
			newerUntargetedGrantKeys[string(grantKey)] = struct{}{}
			return nil
		})
		if err != nil {
			return total, fmt.Errorf("record untargeted grants for %s/%s in %s: %w", key.resourceTypeID, key.resourceID, sourcePath, err)
		}
	}
	return total, nil
}

type grantReplacementFilter struct {
	allowAll     bool
	targets      map[grantResourceKey]struct{}
	allowedTypes map[string]struct{}
}

func (f grantReplacementFilter) allows(ctx context.Context, srcEng *enginepkg.Engine, key grantResourceKey) (bool, error) {
	if f.allowAll {
		if len(f.allowedTypes) > 0 {
			if _, ok := f.allowedTypes[key.resourceTypeID]; !ok {
				return false, nil
			}
			return resourceSyncedGrants(ctx, srcEng, key, false)
		}
		return true, nil
	}
	if _, ok := f.targets[key]; !ok {
		return false, nil
	}
	return true, nil
}

// buildGrantReplacementFilter determines which resources in srcEng had grants
// synced by that input. A partial sync may only replace resources listed in its
// collection options' Requested.Targets, so cross-resource grants emitted while
// syncing another resource (for example, a role or group grant emitted by
// user.Grants) never replace grants on the untargeted resource.
func buildGrantReplacementFilter(ctx context.Context, srcEng *enginepkg.Engine, sourcePath string) (grantReplacementFilter, error) {
	rec, err := srcEng.SyncRuns().LatestFinishedSyncRecord(ctx, compactableV3SyncType)
	if err != nil {
		return grantReplacementFilter{}, fmt.Errorf("select compactable sync in %s: %w", sourcePath, err)
	}
	if rec == nil {
		return grantReplacementFilter{}, fmt.Errorf("input %s has no finished compactable sync", sourcePath)
	}
	if rec.GetType() == v3.SyncType_SYNC_TYPE_RESOURCES_ONLY {
		return grantReplacementFilter{}, nil
	}

	opts, err := srcEng.GetCollectionLedgerOptions(ctx, rec.GetSyncId())
	if err != nil {
		return grantReplacementFilter{}, fmt.Errorf("read collection options in %s: %w", sourcePath, err)
	}
	if opts != nil && (opts.EffectiveSkipGrants || opts.EffectiveSkipEntitlementsAndGrants) {
		return grantReplacementFilter{}, nil
	}

	var allowedTypes map[string]struct{}
	if opts != nil && len(opts.Requested.ResourceTypes) > 0 {
		allowedTypes = make(map[string]struct{}, len(opts.Requested.ResourceTypes))
		for _, rt := range opts.Requested.ResourceTypes {
			allowedTypes[rt] = struct{}{}
		}
	}

	switch rec.GetType() {
	case v3.SyncType_SYNC_TYPE_PARTIAL:
		if opts == nil || len(opts.Requested.Targets) == 0 {
			ctxzap.Extract(ctx).Warn("compactor: partial sync has no recorded target resources; skipping grant replacement for input",
				zap.String("file", sourcePath),
				zap.String("sync_id", rec.GetSyncId()),
			)
			return grantReplacementFilter{}, nil
		}
		targets := make(map[grantResourceKey]struct{}, len(opts.Requested.Targets))
		for _, t := range opts.Requested.Targets {
			if t.ResourceTypeID == "" || t.ResourceID == "" {
				continue
			}
			if len(allowedTypes) > 0 {
				if _, ok := allowedTypes[t.ResourceTypeID]; !ok {
					continue
				}
			}
			key := grantResourceKey{resourceTypeID: t.ResourceTypeID, resourceID: t.ResourceID}
			if _, seen := targets[key]; seen {
				continue
			}
			synced, err := resourceSyncedGrants(ctx, srcEng, key, true)
			if err != nil {
				return grantReplacementFilter{}, fmt.Errorf("check target %s/%s in %s: %w", key.resourceTypeID, key.resourceID, sourcePath, err)
			}
			if synced {
				targets[key] = struct{}{}
			}
		}
		return grantReplacementFilter{targets: targets}, nil

	case v3.SyncType_SYNC_TYPE_FULL:
		return grantReplacementFilter{allowAll: true, allowedTypes: allowedTypes}, nil

	default:
		return grantReplacementFilter{}, nil
	}
}

// resourceSyncedGrants reports whether SyncGrantsOp could have run for key in
// srcEng. When targeted is true, TypeScopedGrants also disqualifies key because
// syncLedgerTargetedResource skips per-resource SyncGrantsOp on type-scoped
// resource types.
func resourceSyncedGrants(ctx context.Context, srcEng *enginepkg.Engine, key grantResourceKey, targeted bool) (bool, error) {
	resRec, err := srcEng.Records().GetResourceRecord(ctx, key.resourceTypeID, key.resourceID)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	resAnnos := annotations.Annotations(resRec.GetAnnotations())
	if resAnnos.Contains(&v2.SkipGrants{}) || resAnnos.Contains(&v2.SkipEntitlementsAndGrants{}) {
		return false, nil
	}

	rtRec, err := srcEng.Records().GetResourceTypeRecord(ctx, key.resourceTypeID)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return true, nil
		}
		return false, err
	}
	rtAnnos := annotations.Annotations(rtRec.GetAnnotations())
	if rtAnnos.Contains(&v2.SkipGrants{}) || rtAnnos.Contains(&v2.SkipEntitlementsAndGrants{}) {
		return false, nil
	}
	if targeted && rtAnnos.Contains(&v2.TypeScopedGrants{}) {
		return false, nil
	}
	return true, nil
}
