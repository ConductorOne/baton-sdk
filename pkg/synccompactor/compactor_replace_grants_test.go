package synccompactor

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/connectorstore"
	"github.com/conductorone/baton-sdk/pkg/dotc1z"
	"github.com/conductorone/baton-sdk/pkg/dotc1z/c1zstore"
	enginepkg "github.com/conductorone/baton-sdk/pkg/dotc1z/engine/pebble"
	"github.com/conductorone/baton-sdk/pkg/sdk"
	sdksync "github.com/conductorone/baton-sdk/pkg/sync"
	"github.com/conductorone/baton-sdk/pkg/sync/expand"
	"github.com/conductorone/baton-sdk/pkg/types"
	batonGrant "github.com/conductorone/baton-sdk/pkg/types/grant"
)

// replaceGrantsSpec names a grant as "group/entitlement/user", e.g. "g1/member/alice".
type replaceGrantsSpec struct {
	group, entitlement, user string
}

func (s replaceGrantsSpec) String() string { return s.group + "/" + s.entitlement + "/" + s.user }

func recordPartialTargets(t testing.TB, ctx context.Context, store c1zstore.Store, targets ...c1zstore.LedgerReportTarget) {
	t.Helper()
	opts := c1zstore.LedgerReportOptions{
		Attempt: "attempt-1",
		Requested: c1zstore.LedgerRequestedOptions{
			SyncType: string(connectorstore.SyncTypePartial),
			Targets:  targets,
		},
	}
	data, err := json.Marshal(opts)
	require.NoError(t, err)
	eng, ok := enginepkg.AsEngine(store)
	require.True(t, ok)
	require.NoError(t, eng.Ledger().PutFacts(ctx, map[string]string{
		c1zstore.LedgerFactFirstReportOptions: string(data),
		c1zstore.LedgerFactReportOptions:      string(data),
	}))
}

func buildReplaceGrantsInput(t testing.TB, ctx context.Context, path string, st connectorstore.SyncType, specs ...replaceGrantsSpec) string {
	t.Helper()
	var targets []c1zstore.LedgerReportTarget
	seen := map[string]struct{}{}
	if st == connectorstore.SyncTypePartial {
		for _, s := range specs {
			if _, ok := seen[s.group]; ok {
				continue
			}
			seen[s.group] = struct{}{}
			targets = append(targets, c1zstore.LedgerReportTarget{
				ResourceTypeID: "group",
				ResourceID:     s.group,
			})
		}
	}
	return buildReplaceGrantsInputWithTargets(t, ctx, path, st, targets, specs...)
}

func buildReplaceGrantsInputWithTargets(
	t testing.TB,
	ctx context.Context,
	path string,
	st connectorstore.SyncType,
	targets []c1zstore.LedgerReportTarget,
	specs ...replaceGrantsSpec,
) string {
	t.Helper()
	store, err := dotc1z.NewStore(ctx, path, dotc1z.WithEngine(c1zstore.EnginePebble), dotc1z.WithTmpDir(t.TempDir()))
	require.NoError(t, err)
	syncID, err := store.StartNewSync(ctx, st, "")
	require.NoError(t, err)

	require.NoError(t, store.PutResourceTypes(ctx,
		v2.ResourceType_builder{Id: "group", DisplayName: "Group"}.Build(),
		v2.ResourceType_builder{Id: "user", DisplayName: "User"}.Build(),
	))
	groups := map[string]*v2.Resource{}
	users := map[string]*v2.Resource{}
	ents := map[string]*v2.Entitlement{}
	for _, target := range targets {
		switch target.ResourceTypeID {
		case "group":
			groups[target.ResourceID] = v2.Resource_builder{
				Id:          v2.ResourceId_builder{ResourceType: "group", Resource: target.ResourceID}.Build(),
				DisplayName: target.ResourceID,
			}.Build()
		case "user":
			users[target.ResourceID] = v2.Resource_builder{
				Id:          v2.ResourceId_builder{ResourceType: "user", Resource: target.ResourceID}.Build(),
				DisplayName: target.ResourceID,
			}.Build()
		}
	}
	for _, s := range specs {
		if _, ok := groups[s.group]; !ok {
			groups[s.group] = v2.Resource_builder{Id: v2.ResourceId_builder{ResourceType: "group", Resource: s.group}.Build(), DisplayName: s.group}.Build()
		}
		if _, ok := users[s.user]; !ok {
			users[s.user] = v2.Resource_builder{Id: v2.ResourceId_builder{ResourceType: "user", Resource: s.user}.Build(), DisplayName: s.user}.Build()
		}
		entKey := s.group + "/" + s.entitlement
		if _, ok := ents[entKey]; !ok {
			ents[entKey] = v2.Entitlement_builder{Id: s.entitlement, Resource: groups[s.group], Purpose: v2.Entitlement_PURPOSE_VALUE_ASSIGNMENT}.Build()
		}
	}
	for _, g := range groups {
		require.NoError(t, store.PutResources(ctx, g))
	}
	for _, u := range users {
		require.NoError(t, store.PutResources(ctx, u))
	}
	for _, e := range ents {
		require.NoError(t, store.PutEntitlements(ctx, e))
	}
	for _, s := range specs {
		ent := ents[s.group+"/"+s.entitlement]
		user := users[s.user]
		require.NoError(t, store.PutGrants(ctx, v2.Grant_builder{Id: batonGrant.NewGrantID(user, ent), Principal: user, Entitlement: ent}.Build()))
	}
	if len(targets) > 0 {
		recordPartialTargets(t, ctx, store, targets...)
	}
	require.NoError(t, store.EndSync(ctx))
	require.NoError(t, store.Close(ctx))
	return syncID
}

func compactedReplaceGrantsSpecs(t testing.TB, ctx context.Context, out *CompactableSync) []string {
	t.Helper()
	store := openCompactedPebble(t, ctx, out)
	defer store.Close(ctx)
	var got []string
	pageToken := ""
	for {
		resp, err := store.ListGrants(ctx, v2.GrantsServiceListGrantsRequest_builder{PageSize: 100, PageToken: pageToken}.Build())
		require.NoError(t, err)
		for _, g := range resp.GetList() {
			got = append(got, replaceGrantsSpec{
				group:       g.GetEntitlement().GetResource().GetId().GetResource(),
				entitlement: g.GetEntitlement().GetId(),
				user:        g.GetPrincipal().GetId().GetResource(),
			}.String())
		}
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			break
		}
	}
	sort.Strings(got)
	return got
}

func compactReplaceGrants(t testing.TB, ctx context.Context, mode PebbleCompactorMode, replaceGrants bool, inputs ...[]replaceGrantsSpec) *CompactableSync {
	t.Helper()
	dir := t.TempDir()
	entries := make([]*CompactableSync, 0, len(inputs))
	for i, specs := range inputs {
		st := connectorstore.SyncTypePartial
		if i == 0 {
			st = connectorstore.SyncTypeFull
		}
		path := filepath.Join(dir, "in"+string(rune('a'+i))+".c1z")
		entries = append(entries, &CompactableSync{FilePath: path, SyncID: buildReplaceGrantsInput(t, ctx, path, st, specs...)})
	}
	opts := []Option{WithTmpDir(t.TempDir()), WithEngine(c1zstore.EnginePebble), WithSkipGrantExpansion(), WithPebbleCompactorMode(mode)}
	if replaceGrants {
		opts = append(opts, WithReplaceGrants(true))
	}
	c, cleanup, err := NewCompactor(ctx, t.TempDir(), entries, opts...)
	require.NoError(t, err)
	defer func() { require.NoError(t, cleanup()) }()
	out, err := c.Compact(ctx)
	require.NoError(t, err)
	return out
}

func TestCompactReplaceGrants(t *testing.T) {
	base := []replaceGrantsSpec{
		{"g1", "member", "alice"},
		{"g1", "member", "bob"},
		{"g1", "admin", "alice"},
		{"g2", "member", "alice"},
		{"g2", "member", "bob"},
	}
	for _, mode := range []PebbleCompactorMode{PebbleCompactorModeOverlay, PebbleCompactorModeKWay} {
		t.Run(string(mode), func(t *testing.T) {
			ctx := context.Background()

			t.Run("default keeps stale grants", func(t *testing.T) {
				out := compactReplaceGrants(t, ctx, mode, false, base, []replaceGrantsSpec{{"g1", "member", "carol"}})
				require.Equal(t, []string{
					"g1/admin/alice", "g1/member/alice", "g1/member/bob", "g1/member/carol",
					"g2/member/alice", "g2/member/bob",
				}, compactedReplaceGrantsSpecs(t, ctx, out))
			})

			t.Run("partial grants replace every grant of the targeted resource", func(t *testing.T) {
				out := compactReplaceGrants(t, ctx, mode, true, base, []replaceGrantsSpec{{"g1", "member", "carol"}, {"g1", "member", "bob"}})
				require.Equal(t, []string{
					"g1/member/bob", "g1/member/carol",
					"g2/member/alice", "g2/member/bob",
				}, compactedReplaceGrantsSpecs(t, ctx, out))
			})

			t.Run("partial without grants for a resource leaves it alone", func(t *testing.T) {
				out := compactReplaceGrants(t, ctx, mode, true, base, []replaceGrantsSpec{{"g3", "member", "carol"}})
				require.Equal(t, []string{
					"g1/admin/alice", "g1/member/alice", "g1/member/bob",
					"g2/member/alice", "g2/member/bob",
					"g3/member/carol",
				}, compactedReplaceGrantsSpecs(t, ctx, out))
			})

			t.Run("newest partial owns the targeted resource", func(t *testing.T) {
				out := compactReplaceGrants(t, ctx, mode, true, base,
					[]replaceGrantsSpec{{"g1", "member", "alice"}, {"g1", "member", "carol"}, {"g2", "member", "carol"}},
					[]replaceGrantsSpec{{"g1", "member", "dave"}},
				)
				require.Equal(t, []string{
					"g1/member/dave",
					"g2/member/carol",
				}, compactedReplaceGrantsSpecs(t, ctx, out))
			})

			t.Run("cross-resource grants on untargeted resources do not wipe existing grants", func(t *testing.T) {
				dir := t.TempDir()
				basePath := filepath.Join(dir, "base.c1z")
				partialPath := filepath.Join(dir, "partial.c1z")
				baseSync := buildReplaceGrantsInput(t, ctx, basePath, connectorstore.SyncTypeFull, base...)
				partialSync := buildReplaceGrantsInputWithTargets(
					t, ctx, partialPath, connectorstore.SyncTypePartial,
					[]c1zstore.LedgerReportTarget{{ResourceTypeID: "user", ResourceID: "carol"}},
					replaceGrantsSpec{"g1", "member", "carol"},
				)
				entries := []*CompactableSync{{FilePath: basePath, SyncID: baseSync}, {FilePath: partialPath, SyncID: partialSync}}
				c, cleanup, err := NewCompactor(ctx, t.TempDir(), entries,
					WithTmpDir(t.TempDir()), WithEngine(c1zstore.EnginePebble),
					WithSkipGrantExpansion(), WithPebbleCompactorMode(mode), WithReplaceGrants(true),
				)
				require.NoError(t, err)
				defer func() { require.NoError(t, cleanup()) }()
				out, err := c.Compact(ctx)
				require.NoError(t, err)
				require.Equal(t, []string{
					"g1/admin/alice", "g1/member/alice", "g1/member/bob", "g1/member/carol",
					"g2/member/alice", "g2/member/bob",
				}, compactedReplaceGrantsSpecs(t, ctx, out))
			})

			t.Run("older targeted partial preserves newer partial cross-resource grants", func(t *testing.T) {
				dir := t.TempDir()
				basePath := filepath.Join(dir, "base.c1z")
				p1Path := filepath.Join(dir, "p1.c1z")
				p2Path := filepath.Join(dir, "p2.c1z")
				baseSync := buildReplaceGrantsInput(t, ctx, basePath, connectorstore.SyncTypeFull, base...)
				p1Sync := buildReplaceGrantsInputWithTargets(
					t, ctx, p1Path, connectorstore.SyncTypePartial,
					[]c1zstore.LedgerReportTarget{{ResourceTypeID: "group", ResourceID: "g1"}},
					replaceGrantsSpec{"g1", "member", "bob"},
				)
				p2Sync := buildReplaceGrantsInputWithTargets(
					t, ctx, p2Path, connectorstore.SyncTypePartial,
					[]c1zstore.LedgerReportTarget{{ResourceTypeID: "user", ResourceID: "eve"}},
					replaceGrantsSpec{"g1", "member", "eve"},
				)
				entries := []*CompactableSync{
					{FilePath: basePath, SyncID: baseSync},
					{FilePath: p1Path, SyncID: p1Sync},
					{FilePath: p2Path, SyncID: p2Sync},
				}
				c, cleanup, err := NewCompactor(ctx, t.TempDir(), entries,
					WithTmpDir(t.TempDir()), WithEngine(c1zstore.EnginePebble),
					WithSkipGrantExpansion(), WithPebbleCompactorMode(mode), WithReplaceGrants(true),
				)
				require.NoError(t, err)
				defer func() { require.NoError(t, cleanup()) }()
				out, err := c.Compact(ctx)
				require.NoError(t, err)
				require.Equal(t, []string{
					"g1/member/bob", "g1/member/eve",
					"g2/member/alice", "g2/member/bob",
				}, compactedReplaceGrantsSpecs(t, ctx, out))
			})

			t.Run("partial without recorded targets skips replacement", func(t *testing.T) {
				dir := t.TempDir()
				basePath := filepath.Join(dir, "base.c1z")
				partialPath := filepath.Join(dir, "partial.c1z")
				baseSync := buildReplaceGrantsInput(t, ctx, basePath, connectorstore.SyncTypeFull, base...)
				partialSync := buildReplaceGrantsInputWithTargets(
					t, ctx, partialPath, connectorstore.SyncTypePartial,
					nil,
					replaceGrantsSpec{"g1", "member", "carol"},
				)
				entries := []*CompactableSync{{FilePath: basePath, SyncID: baseSync}, {FilePath: partialPath, SyncID: partialSync}}
				c, cleanup, err := NewCompactor(ctx, t.TempDir(), entries,
					WithTmpDir(t.TempDir()), WithEngine(c1zstore.EnginePebble),
					WithSkipGrantExpansion(), WithPebbleCompactorMode(mode), WithReplaceGrants(true),
				)
				require.NoError(t, err)
				defer func() { require.NoError(t, cleanup()) }()
				out, err := c.Compact(ctx)
				require.NoError(t, err)
				require.Equal(t, []string{
					"g1/admin/alice", "g1/member/alice", "g1/member/bob", "g1/member/carol",
					"g2/member/alice", "g2/member/bob",
				}, compactedReplaceGrantsSpecs(t, ctx, out))
			})

			t.Run("targeted resource with SkipGrants or TypeScopedGrants does not replace", func(t *testing.T) {
				for _, tc := range []struct {
					name  string
					rtAnn *v2.TypeScopedGrants
					rAnn  *v2.SkipGrants
				}{
					{name: "resource SkipGrants", rAnn: &v2.SkipGrants{}},
					{name: "resourceType TypeScopedGrants", rtAnn: &v2.TypeScopedGrants{}},
				} {
					t.Run(tc.name, func(t *testing.T) {
						dir := t.TempDir()
						basePath := filepath.Join(dir, "base.c1z")
						partialPath := filepath.Join(dir, "partial.c1z")
						baseSync := buildReplaceGrantsInput(t, ctx, basePath, connectorstore.SyncTypeFull, base...)

						store, err := dotc1z.NewStore(ctx, partialPath, dotc1z.WithEngine(c1zstore.EnginePebble), dotc1z.WithTmpDir(t.TempDir()))
						require.NoError(t, err)
						pSync, err := store.StartNewSync(ctx, connectorstore.SyncTypePartial, "")
						require.NoError(t, err)

						groupRT := v2.ResourceType_builder{Id: "group", DisplayName: "Group"}.Build()
						if tc.rtAnn != nil {
							groupRT.SetAnnotations(annotations.New(tc.rtAnn))
						}
						require.NoError(t, store.PutResourceTypes(ctx,
							groupRT,
							v2.ResourceType_builder{Id: "user", DisplayName: "User"}.Build(),
						))
						g1 := grp("g1")
						if tc.rAnn != nil {
							g1.SetAnnotations(annotations.New(tc.rAnn))
						}
						carol := usr("carol")
						g1Member := ent("member", g1)
						require.NoError(t, store.PutResources(ctx, g1, carol))
						require.NoError(t, store.PutEntitlements(ctx, g1Member))
						require.NoError(t, store.PutGrants(ctx, memberGrant(g1Member, carol)))
						recordPartialTargets(t, ctx, store, c1zstore.LedgerReportTarget{ResourceTypeID: "group", ResourceID: "g1"})
						require.NoError(t, store.EndSync(ctx))
						require.NoError(t, store.Close(ctx))

						entries := []*CompactableSync{{FilePath: basePath, SyncID: baseSync}, {FilePath: partialPath, SyncID: pSync}}
						c, cleanup, err := NewCompactor(ctx, t.TempDir(), entries,
							WithTmpDir(t.TempDir()), WithEngine(c1zstore.EnginePebble),
							WithSkipGrantExpansion(), WithPebbleCompactorMode(mode), WithReplaceGrants(true),
						)
						require.NoError(t, err)
						defer func() { require.NoError(t, cleanup()) }()
						out, err := c.Compact(ctx)
						require.NoError(t, err)
						require.Equal(t, []string{
							"g1/admin/alice", "g1/member/alice", "g1/member/bob", "g1/member/carol",
							"g2/member/alice", "g2/member/bob",
						}, compactedReplaceGrantsSpecs(t, ctx, out))
					})
				}
			})
		})
	}
}

func TestCompactReplaceGrantsRejectsFold(t *testing.T) {
	ctx := context.Background()
	entries := []*CompactableSync{{FilePath: "a.c1z"}, {FilePath: "b.c1z"}}
	_, _, err := NewCompactor(ctx, t.TempDir(), entries, WithReplaceGrants(true), WithPebbleCompactorMode(PebbleCompactorModeFold))
	require.ErrorIs(t, err, ErrReplaceGrantsRequiresRebuild)
}

func TestResolvePebbleModeNeverFoldsWithReplaceGrants(t *testing.T) {
	ctx := context.Background()
	t.Setenv("BATON_EXPERIMENTAL_PEBBLE_COMPACTOR", string(PebbleCompactorModeFold))
	c := &Compactor{replaceGrants: true}
	require.Equal(t, PebbleCompactorModeOverlay, c.resolvePebbleMode(ctx))
}

// crossResourceConnector models a connector where role.Grants emits grants with
// user principals on role resources, while user.Grants emits both grants on the
// user resource itself and cross-resource grants on group resources.
type crossResourceConnector struct {
	types.ConnectorClient
	resources    map[string][]*v2.Resource
	entitlements map[string][]*v2.Entitlement
	grants       map[string][]*v2.Grant
}

func newCrossResourceConnector(t testing.TB) *crossResourceConnector {
	t.Helper()
	empty, err := sdk.NewEmptyConnector()
	require.NoError(t, err)
	return &crossResourceConnector{
		ConnectorClient: empty,
		resources:       map[string][]*v2.Resource{},
		entitlements:    map[string][]*v2.Entitlement{},
		grants:          map[string][]*v2.Grant{},
	}
}

func (m *crossResourceConnector) ListResourceTypes(
	_ context.Context, _ *v2.ResourceTypesServiceListResourceTypesRequest, _ ...grpc.CallOption,
) (*v2.ResourceTypesServiceListResourceTypesResponse, error) {
	return v2.ResourceTypesServiceListResourceTypesResponse_builder{
		List: []*v2.ResourceType{
			v2.ResourceType_builder{Id: "role", DisplayName: "Role"}.Build(),
			v2.ResourceType_builder{Id: "group", DisplayName: "Group"}.Build(),
			v2.ResourceType_builder{Id: "user", DisplayName: "User"}.Build(),
		},
	}.Build(), nil
}

func (m *crossResourceConnector) ListResources(_ context.Context, req *v2.ResourcesServiceListResourcesRequest, _ ...grpc.CallOption) (*v2.ResourcesServiceListResourcesResponse, error) {
	return v2.ResourcesServiceListResourcesResponse_builder{
		List: m.resources[req.GetResourceTypeId()],
	}.Build(), nil
}

func (m *crossResourceConnector) GetResource(_ context.Context, req *v2.ResourceGetterServiceGetResourceRequest, _ ...grpc.CallOption) (*v2.ResourceGetterServiceGetResourceResponse, error) {
	rid := req.GetResourceId()
	for _, r := range m.resources[rid.GetResourceType()] {
		if r.GetId().GetResource() == rid.GetResource() {
			return v2.ResourceGetterServiceGetResourceResponse_builder{Resource: r}.Build(), nil
		}
	}
	return nil, status.Error(codes.NotFound, "not found")
}

func (m *crossResourceConnector) ListEntitlements(
	_ context.Context, req *v2.EntitlementsServiceListEntitlementsRequest, _ ...grpc.CallOption,
) (*v2.EntitlementsServiceListEntitlementsResponse, error) {
	r := req.GetResource().GetId()
	return v2.EntitlementsServiceListEntitlementsResponse_builder{
		List: m.entitlements[r.GetResourceType()+"/"+r.GetResource()],
	}.Build(), nil
}

func (m *crossResourceConnector) ListGrants(_ context.Context, req *v2.GrantsServiceListGrantsRequest, _ ...grpc.CallOption) (*v2.GrantsServiceListGrantsResponse, error) {
	r := req.GetResource().GetId()
	return v2.GrantsServiceListGrantsResponse_builder{
		List: m.grants[r.GetResourceType()+"/"+r.GetResource()],
	}.Build(), nil
}

func runConnectorSyncToFile(t testing.TB, ctx context.Context, path string, conn types.ConnectorClient, syncOpts ...sdksync.SyncOpt) *CompactableSync {
	t.Helper()
	opts := append([]sdksync.SyncOpt{
		sdksync.WithC1ZPath(path),
		sdksync.WithTmpDir(t.TempDir()),
		sdksync.WithDontExpandGrants(),
	}, syncOpts...)
	s, err := sdksync.NewSyncer(ctx, conn, opts...)
	require.NoError(t, err)
	require.NoError(t, s.Sync(ctx))
	require.NoError(t, s.Close(ctx))

	sel, ok := selectSourceSyncFromManifest(path)
	require.True(t, ok)
	return &CompactableSync{FilePath: path, SyncID: sel.syncID}
}

func compactedTypedGrantsSpecs(t testing.TB, ctx context.Context, out *CompactableSync) []string {
	t.Helper()
	store := openCompactedPebble(t, ctx, out)
	defer store.Close(ctx)
	var got []string
	pageToken := ""
	for {
		resp, err := store.ListGrants(ctx, v2.GrantsServiceListGrantsRequest_builder{PageSize: 100, PageToken: pageToken}.Build())
		require.NoError(t, err)
		for _, g := range resp.GetList() {
			entRes := g.GetEntitlement().GetResource().GetId()
			princ := g.GetPrincipal().GetId()
			got = append(got, entRes.GetResourceType()+":"+entRes.GetResource()+"/"+g.GetEntitlement().GetId()+"->"+princ.GetResourceType()+":"+princ.GetResource())
		}
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			break
		}
	}
	sort.Strings(got)
	return got
}

func TestCompactReplaceGrantsTargetedUserPreservesRoleAndGroupGrants(t *testing.T) {
	ctx := context.Background()
	roleAdmin := v2.Resource_builder{Id: v2.ResourceId_builder{ResourceType: "role", Resource: "admin"}.Build(), DisplayName: "Admin"}.Build()
	groupEng := v2.Resource_builder{Id: v2.ResourceId_builder{ResourceType: "group", Resource: "eng"}.Build(), DisplayName: "Eng"}.Build()
	alice := usr("alice")
	bob := usr("bob")
	carol := usr("carol")
	dave := usr("dave")

	roleAssigned := ent("assigned", roleAdmin)
	groupMember := ent("member", groupEng)
	aliceDelegate := ent("delegate", alice)

	conn := newCrossResourceConnector(t)
	conn.resources["role"] = []*v2.Resource{roleAdmin}
	conn.resources["group"] = []*v2.Resource{groupEng}
	conn.resources["user"] = []*v2.Resource{alice, bob, carol, dave}
	conn.entitlements["role/admin"] = []*v2.Entitlement{roleAssigned}
	conn.entitlements["group/eng"] = []*v2.Entitlement{groupMember}
	conn.entitlements["user/alice"] = []*v2.Entitlement{aliceDelegate}

	conn.grants["role/admin"] = []*v2.Grant{
		memberGrant(roleAssigned, alice),
		memberGrant(roleAssigned, bob),
	}
	conn.grants["group/eng"] = []*v2.Grant{
		memberGrant(groupMember, bob),
	}
	conn.grants["user/alice"] = []*v2.Grant{
		memberGrant(aliceDelegate, carol),
	}

	dir := t.TempDir()
	baseEntry := runConnectorSyncToFile(t, ctx, filepath.Join(dir, "base.c1z"), conn)

	// Sync only user:alice. user.Grants(alice) replaces carol with dave on
	// alice's own delegate entitlement and also emits a cross-resource grant on
	// group:eng. Grants from role.Grants(role:admin) (including alice's) and
	// bob's grant on group:eng must remain intact.
	conn.grants["user/alice"] = []*v2.Grant{
		memberGrant(aliceDelegate, dave),
		memberGrant(groupMember, alice),
	}
	partialEntry := runConnectorSyncToFile(
		t, ctx, filepath.Join(dir, "partial-alice.c1z"), conn,
		sdksync.WithTargetedSyncResources([]*v2.Resource{alice}),
	)

	c, cleanup, err := NewCompactor(
		ctx, t.TempDir(), []*CompactableSync{baseEntry, partialEntry},
		WithTmpDir(t.TempDir()), WithEngine(c1zstore.EnginePebble), WithReplaceGrants(true),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, cleanup()) }()
	out, err := c.Compact(ctx)
	require.NoError(t, err)

	require.Equal(t, []string{
		"group:eng/member->user:alice",
		"group:eng/member->user:bob",
		"role:admin/assigned->user:alice",
		"role:admin/assigned->user:bob",
		"user:alice/delegate->user:dave",
	}, compactedTypedGrantsSpecs(t, ctx, out))
}

func TestCompactReplaceGrantsPartialExpandedBeforeCompactionKeepsCollectionTargets(t *testing.T) {
	ctx := context.Background()
	roleAdmin := v2.Resource_builder{Id: v2.ResourceId_builder{ResourceType: "role", Resource: "admin"}.Build(), DisplayName: "Admin"}.Build()
	alice := usr("alice")
	bob := usr("bob")
	roleAssigned := ent("assigned", roleAdmin)

	conn := newCrossResourceConnector(t)
	conn.resources["role"] = []*v2.Resource{roleAdmin}
	conn.resources["user"] = []*v2.Resource{alice, bob}
	conn.entitlements["role/admin"] = []*v2.Entitlement{roleAssigned}
	conn.grants["role/admin"] = []*v2.Grant{
		memberGrant(roleAssigned, alice),
		memberGrant(roleAssigned, bob),
	}

	dir := t.TempDir()
	baseEntry := runConnectorSyncToFile(t, ctx, filepath.Join(dir, "base.c1z"), conn)

	conn.grants["role/admin"] = []*v2.Grant{
		memberGrant(roleAssigned, bob),
	}
	partialPath := filepath.Join(dir, "partial-role.c1z")
	partialEntry := runConnectorSyncToFile(
		t, ctx, partialPath, conn,
		sdksync.WithTargetedSyncResources([]*v2.Resource{roleAdmin}),
	)

	// Run a follow-on only-expand-grants pass on the partial file, which
	// overwrites LedgerFactReportOptions with empty Targets while keeping
	// LedgerFactFirstReportOptions from collection.
	empty, err := sdk.NewEmptyConnector()
	require.NoError(t, err)
	expandSyncer, err := sdksync.NewSyncer(
		ctx, empty,
		sdksync.WithC1ZPath(partialPath),
		sdksync.WithTmpDir(t.TempDir()),
		sdksync.WithSyncID(partialEntry.SyncID),
		sdksync.WithOnlyExpandGrants(),
	)
	require.NoError(t, err)
	require.NoError(t, expandSyncer.Sync(ctx))
	require.NoError(t, expandSyncer.Close(ctx))

	c, cleanup, err := NewCompactor(
		ctx, t.TempDir(), []*CompactableSync{baseEntry, partialEntry},
		WithTmpDir(t.TempDir()), WithEngine(c1zstore.EnginePebble), WithReplaceGrants(true),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, cleanup()) }()
	out, err := c.Compact(ctx)
	require.NoError(t, err)

	require.Equal(t, []string{
		"role:admin/assigned->user:bob",
	}, compactedTypedGrantsSpecs(t, ctx, out))
}

// replaceExpansionBaseGrants is a full sync that was already expanded: alice
// is a direct member of ent-a, and her grants on ent-b and ent-c came from
// that membership. The rule grants on ent-b and ent-c name their sources.
func replaceExpansionBaseGrants() []*v2.Grant {
	return []*v2.Grant{
		memberGrant(ent("ent-a", grp("ga")), usr("alice")),
		replaceExpandedGrant(ent("ent-b", grp("gb")), usr("alice"), "ent-a"),
		replaceExpandedGrant(ent("ent-c", grp("gc")), usr("alice"), "ent-b"),
		ruleGrant(ent("ent-b", grp("gb")), grp("ga"), "ent-a"),
		ruleGrant(ent("ent-c", grp("gc")), grp("gb"), "ent-b"),
	}
}

// replaceExpandedGrant builds a grant as the expander writes it: sources name
// the source entitlement, with no self-source, and the GrantImmutable annotation.
func replaceExpandedGrant(e *v2.Entitlement, principal *v2.Resource, sourceEntID string) *v2.Grant {
	g := memberGrant(e, principal)
	g.SetSources(v2.GrantSources_builder{
		Sources: map[string]*v2.GrantSources_GrantSource{sourceEntID: {IsDirect: true}},
	}.Build())
	g.SetAnnotations(annotations.New(&v2.GrantImmutable{}))
	return g
}

// buildReplaceExpansionInput writes one input with the shared entitlements and
// the given grants. A non-nil graph is persisted as the input's entitlement
// graph sidecar.
func buildReplaceExpansionInput(
	t testing.TB,
	ctx context.Context,
	path string,
	st connectorstore.SyncType,
	targets []c1zstore.LedgerReportTarget,
	grants []*v2.Grant,
	graph *expand.EntitlementGraph,
) string {
	t.Helper()
	store, err := dotc1z.NewStore(ctx, path, dotc1z.WithEngine(c1zstore.EnginePebble), dotc1z.WithTmpDir(t.TempDir()))
	require.NoError(t, err)
	syncID, err := store.StartNewSync(ctx, st, "")
	require.NoError(t, err)
	require.NoError(t, store.PutResourceTypes(ctx,
		v2.ResourceType_builder{Id: "user", DisplayName: "User"}.Build(),
		v2.ResourceType_builder{Id: "group", DisplayName: "Group"}.Build(),
	))
	require.NoError(t, store.PutResources(ctx, grp("ga"), grp("gb"), grp("gc"), usr("alice"), usr("bob")))
	require.NoError(t, store.PutEntitlements(ctx, ent("ent-a", grp("ga")), ent("ent-b", grp("gb")), ent("ent-c", grp("gc"))))
	require.NoError(t, store.PutGrants(ctx, grants...))
	if len(targets) > 0 {
		recordPartialTargets(t, ctx, store, targets...)
	}
	require.NoError(t, store.EndSync(ctx))
	if graph != nil {
		persistFixtureGraph(t, ctx, store, syncID, graph)
	}
	require.NoError(t, store.Close(ctx))
	return syncID
}

// replaceExpansionGraph is the entitlement graph for replaceExpansionBaseGrants:
// ent-a -> ent-b -> ent-c.
func replaceExpansionGraph(t testing.TB, ctx context.Context) *expand.EntitlementGraph {
	t.Helper()
	g := expand.NewEntitlementGraph(ctx)
	for _, id := range []string{"ent-a", "ent-b", "ent-c"} {
		g.AddEntitlementID(id)
	}
	for _, edge := range [][2]string{{"ent-a", "ent-b"}, {"ent-b", "ent-c"}} {
		require.NoError(t, g.AddEdge(ctx, edge[0], edge[1], false, nil))
		g.MarkEdgeExpanded(edge[0], edge[1])
	}
	g.Loaded = true
	g.HasNoCycles = true
	return g
}

func replaceExpansionInputs(
	t testing.TB,
	ctx context.Context,
	targets []c1zstore.LedgerReportTarget,
	partial []*v2.Grant,
	graph *expand.EntitlementGraph,
) []*CompactableSync {
	t.Helper()
	dir := t.TempDir()
	basePath := filepath.Join(dir, "base.c1z")
	partialPath := filepath.Join(dir, "partial.c1z")
	baseSync := buildReplaceExpansionInput(t, ctx, basePath, connectorstore.SyncTypeFull, nil, replaceExpansionBaseGrants(), graph)
	partialSync := buildReplaceExpansionInput(t, ctx, partialPath, connectorstore.SyncTypePartial, targets, partial, nil)
	return []*CompactableSync{{FilePath: basePath, SyncID: baseSync}, {FilePath: partialPath, SyncID: partialSync}}
}

func runReplaceWithExpansion(t testing.TB, ctx context.Context, inputs []*CompactableSync, extra ...Option) (*Compactor, *CompactableSync) {
	t.Helper()
	opts := append([]Option{
		WithTmpDir(t.TempDir()), WithEngine(c1zstore.EnginePebble),
		WithPebbleCompactorMode(PebbleCompactorModeOverlay), WithReplaceGrants(true),
	}, extra...)
	c, cleanup, err := NewCompactor(ctx, t.TempDir(), inputs, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cleanup()) })
	out, err := c.Compact(ctx)
	require.NoError(t, err)
	return c, out
}

func replaceExpansionRevokePartial() []*v2.Grant {
	return []*v2.Grant{memberGrant(ent("ent-a", grp("ga")), usr("bob"))}
}

func replaceExpansionRefreshPartial() []*v2.Grant {
	return []*v2.Grant{
		memberGrant(ent("ent-b", grp("gb")), usr("bob")),
		ruleGrant(ent("ent-b", grp("gb")), grp("ga"), "ent-a"),
	}
}

func TestCompactReplaceGrantsWithFullExpansion(t *testing.T) {
	ctx := context.Background()

	t.Run("revoked direct grant takes its derived grants with it", func(t *testing.T) {
		targets := []c1zstore.LedgerReportTarget{{ResourceTypeID: "group", ResourceID: "ga"}}
		inputs := replaceExpansionInputs(t, ctx, targets, replaceExpansionRevokePartial(), nil)
		_, out := runReplaceWithExpansion(t, ctx, inputs)
		require.Equal(t, []string{
			"ga/ent-a/bob",
			"gb/ent-b/bob", "gb/ent-b/ga",
			"gc/ent-c/bob", "gc/ent-c/ga", "gc/ent-c/gb",
		}, compactedReplaceGrantsSpecs(t, ctx, out))
	})

	t.Run("replaced grants are re-derived from unchanged upstream grants", func(t *testing.T) {
		targets := []c1zstore.LedgerReportTarget{{ResourceTypeID: "group", ResourceID: "gb"}}
		inputs := replaceExpansionInputs(t, ctx, targets, replaceExpansionRefreshPartial(), nil)
		_, out := runReplaceWithExpansion(t, ctx, inputs)
		require.Equal(t, []string{
			"ga/ent-a/alice",
			"gb/ent-b/alice", "gb/ent-b/bob", "gb/ent-b/ga",
			"gc/ent-c/alice", "gc/ent-c/bob", "gc/ent-c/ga", "gc/ent-c/gb",
		}, compactedReplaceGrantsSpecs(t, ctx, out))
	})
}

func TestCompactReplaceGrantsWithIncrementalExpansionRunsFull(t *testing.T) {
	ctx := context.Background()
	targets := []c1zstore.LedgerReportTarget{{ResourceTypeID: "group", ResourceID: "gb"}}
	inputs := replaceExpansionInputs(t, ctx, targets, replaceExpansionRefreshPartial(), replaceExpansionGraph(t, ctx))

	c, out := runReplaceWithExpansion(t, ctx, inputs, WithIncrementalExpansion())
	require.True(t, c.replacedGrants)
	require.False(t, c.incrementalExpansionRan, "replacement is a revocation; the incremental expander must not run")
	require.Equal(t, []string{
		"ga/ent-a/alice",
		"gb/ent-b/alice", "gb/ent-b/bob", "gb/ent-b/ga",
		"gc/ent-c/alice", "gc/ent-c/bob", "gc/ent-c/ga", "gc/ent-c/gb",
	}, compactedReplaceGrantsSpecs(t, ctx, out))
}
