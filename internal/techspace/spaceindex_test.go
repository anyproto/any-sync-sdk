package techspace_test

import (
	"context"
	"path/filepath"
	"slices"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

const (
	testObjectId = "spaceIndex-1"
	testDataVer  = "spaceIndexHandler-v1" // matches techspace.HandlerVersion
)

func newSpaceIndexController(t *testing.T) *crdt.Controller {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test.db")
	db, err := anystore.Open(context.Background(), dbPath, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	ctrl, err := crdt.NewController(context.Background(), testObjectId, db,
		crdt.HandlerReg{Name: techspace.SpaceIndexDataset, Handler: techspace.SpaceIndexHandler{}, Schema: techspace.SpaceIndexSchema()},
	)
	require.NoError(t, err)
	return ctrl
}

func makeChange(versionId crdt.VersionId, recId string, upsert bool, ops ...crdt.Op) crdt.Change {
	return crdt.Change{
		ObjectId:    testObjectId,
		Dataset:     techspace.SpaceIndexDataset,
		ChangeId:    "ch-" + string(versionId),
		VersionId:   versionId,
		DataVersion: testDataVer,
		Records: []crdt.RecordChange{
			{Id: recId, Upsert: upsert, Ops: ops},
		},
	}
}

func setMulti(arena *anyenc.Arena, fields map[string]string) crdt.Op {
	obj := arena.NewObject()
	for k, v := range fields {
		obj.Set(k, arena.NewString(v))
	}
	return crdt.Op{Type: crdt.OpSet, Payload: obj}
}

// ----------------------------------------------------------------------------
// BeforeCreate — `type` is required
// ----------------------------------------------------------------------------

func TestSpaceIndexHandler_CreateLands(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-A"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{
			techspace.FieldType: "private",
			techspace.FieldName: "My Space",
		}),
	)))

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, "private", rec.GetString(techspace.FieldType))
	assert.Equal(t, "My Space", rec.GetString(techspace.FieldName))
}

// Regression: localStatus was reclassified ScopeLocal after spaces had
// already been created. Old creates packed localStatus into ONE multi-field
// $set with type/name/remoteStatus. On replay the synced route can't write a
// Local-class field; before the per-key salvage fix the whole op dropped and
// the space vanished from the index. Now only localStatus is shed and the
// record still materializes from its synced fields.
func TestSpaceIndexHandler_LegacyCreateWithLocalStatusStillLands(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-legacy"
	res, err := ctrl.ApplyChangeWithResult(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{
			techspace.FieldType:         "private",
			techspace.FieldName:         "Legacy Space",
			techspace.FieldRemoteStatus: techspace.StatusActive,
			techspace.FieldLocalStatus:  techspace.StatusActive,
		}),
	))
	require.NoError(t, err, "a legacy local key must not abort the create on replay")
	require.Len(t, res.Rejections, 1, "only the localStatus key is rejected")
	assert.ErrorIs(t, res.Rejections[0].Err, crdt.ErrValidation)

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec, "the space materialized from its synced fields")
	assert.Equal(t, "private", rec.GetString(techspace.FieldType))
	assert.Equal(t, "Legacy Space", rec.GetString(techspace.FieldName))
	assert.Equal(t, techspace.StatusActive, rec.GetString(techspace.FieldRemoteStatus))
	assert.Empty(t, rec.GetString(techspace.FieldLocalStatus), "the Local-class field never landed via the synced route")
}

// Type-less creates land: join/track register rows before the space's
// header is readable, so `type` is unknown until the first load
// backfills it.
func TestSpaceIndexHandler_CreateWithoutTypeLands(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-bare"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{techspace.FieldName: "no type"}),
	)))

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec, "create without type lands as an unknown-type row")
	assert.Empty(t, rec.GetString(techspace.FieldType))
	assert.Equal(t, "no type", rec.GetString(techspace.FieldName))
}

// `type` is set-once: an unknown-type row accepts exactly one fill (the
// header backfill) and pins from then on.
func TestSpaceIndexHandler_TypeSetOnce(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-backfill"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{techspace.FieldName: "joined"}),
	)))
	// Backfill fills the empty type.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v2", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldType}, Payload: arena.NewString("any.space")},
	)))
	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, "any.space", rec.GetString(techspace.FieldType))

	// A second write is an overwrite of a non-empty value — dropped.
	res, err := ctrl.ApplyChangeWithResult(context.Background(), makeChange(
		"v3", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldType}, Payload: arena.NewString("anytype.space")},
	))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	assert.ErrorIs(t, res.Rejections[0].Err, crdt.ErrValidation)
	rec = ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, "any.space", rec.GetString(techspace.FieldType), "type pinned after the fill")
}

// ----------------------------------------------------------------------------
// BeforeCreate — `createdAt` is stamped from the change timestamp
// ----------------------------------------------------------------------------

func TestSpaceIndexHandler_CreateStampsCreatedAt(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-stamped"
	ch := makeChange("v1", spaceId, true,
		setMulti(arena, map[string]string{techspace.FieldType: "private"}),
	)
	ch.Timestamp = 1717000000
	require.NoError(t, ctrl.ApplyChange(context.Background(), ch))

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, int64(1717000000), techspace.DecodeSpaceIndexRecord(rec).CreatedAt)
}

func TestSpaceIndexHandler_CreatedAtInputOpRejected(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-forged"
	ch := makeChange("v1", spaceId, true,
		setMulti(arena, map[string]string{techspace.FieldType: "private"}),
	)
	ch.Timestamp = 1717000000
	require.NoError(t, ctrl.ApplyChange(context.Background(), ch))

	// createdAt is ScopeDerived — a synced input op targeting it is
	// dropped by the controller's scope enforcement. On the apply/remote
	// path the offending op is ignored (recorded as a rejection, never
	// fatal), so a forged change can't take effect or wedge a peer.
	res, err := ctrl.ApplyChangeWithResult(context.Background(), makeChange(
		"v2", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldCreatedAt}, Payload: arena.NewNumberInt(1)},
	))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	assert.ErrorIs(t, res.Rejections[0].Err, crdt.ErrValidation)

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, int64(1717000000), techspace.DecodeSpaceIndexRecord(rec).CreatedAt,
		"derived createdAt must survive a forged input op")
}

func TestSpaceIndexHandler_CreateWithoutTimestampSkipsCreatedAt(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	// Change without a timestamp — no stamp, field absent, decode reads
	// zero (same shape as rows created before the field existed).
	const spaceId = "space-legacy"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{techspace.FieldType: "private"}),
	)))

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Nil(t, rec.Get(techspace.FieldCreatedAt))
	assert.Zero(t, techspace.DecodeSpaceIndexRecord(rec).CreatedAt)
}

// ----------------------------------------------------------------------------
// BeforeModify — type is pinned, deleted yields only to a re-join
// ----------------------------------------------------------------------------

func TestSpaceIndexHandler_NameEditPasses(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-rename"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{
			techspace.FieldType: "private",
			techspace.FieldName: "Old",
		}),
	)))
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v2", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldName}, Payload: arena.NewString("New")},
	)))

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, "New", rec.GetString(techspace.FieldName))
	assert.Equal(t, "private", rec.GetString(techspace.FieldType))
}

func TestSpaceIndexHandler_TypeEditDropped(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-pinned"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{
			techspace.FieldType: "private",
			techspace.FieldName: "P",
		}),
	)))
	// Bundle a name edit alongside the type-flip attempt — name should
	// land, type should not (per-op rejection).
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v2", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldType}, Payload: arena.NewString("shared")},
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldName}, Payload: arena.NewString("Renamed")},
	)))

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, "private", rec.GetString(techspace.FieldType), "type pinned")
	assert.Equal(t, "Renamed", rec.GetString(techspace.FieldName), "non-pinned op landed")
}

// A multi-field op that bundles a pinned field (`type`) with an
// unconstrained one (`name`) through the MODIFY path sheds only the pinned
// key — the bundled name still lands. Before per-key salvage the handler
// dropped the whole op, which is how legacy creates that re-asserted
// type+name in one op vanished on replay through the modify branch.
func TestSpaceIndexHandler_MultiFieldTypeBundleSalvagesSiblings(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-bundle"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{
			techspace.FieldType: "private",
			techspace.FieldName: "Old",
		}),
	)))
	// Record now exists → this multi-field op runs through BeforeModify.
	res, err := ctrl.ApplyChangeWithResult(context.Background(), makeChange(
		"v2", spaceId, false,
		setMulti(arena, map[string]string{
			techspace.FieldType: "shared", // pinned — rejected
			techspace.FieldName: "Renamed",
		}),
	))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1, "only the pinned key is rejected")
	assert.ErrorIs(t, res.Rejections[0].Err, crdt.ErrValidation)

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, "private", rec.GetString(techspace.FieldType), "type stayed pinned")
	assert.Equal(t, "Renamed", rec.GetString(techspace.FieldName), "bundled sibling landed")
}

func TestSpaceIndexHandler_StatusActiveToDeletedPasses(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-bye"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{
			techspace.FieldType:         "private",
			techspace.FieldRemoteStatus: techspace.StatusActive,
		}),
	)))
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v2", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldRemoteStatus}, Payload: arena.NewString(techspace.StatusDeleted)},
	)))

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, techspace.StatusDeleted, rec.GetString(techspace.FieldRemoteStatus))
}

func TestSpaceIndexHandler_StatusOutOfDeletedDropped(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-zombie"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{
			techspace.FieldType:         "private",
			techspace.FieldRemoteStatus: techspace.StatusDeleted,
		}),
	)))
	// Try to revive — terminal, op dropped.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v2", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldRemoteStatus}, Payload: arena.NewString(techspace.StatusActive)},
	)))

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, techspace.StatusDeleted, rec.GetString(techspace.FieldRemoteStatus),
		"terminal status survives revival attempt")
}

func TestSpaceIndexHandler_StatusOutOfDeletedDroppedMultiField(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-multi-zombie"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{
			techspace.FieldType:         "private",
			techspace.FieldRemoteStatus: techspace.StatusDeleted,
		}),
	)))
	// Multi-field $set bundling a terminal-status revival with a name edit:
	// per-key salvage sheds only the revival, the name still lands.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v2", spaceId, false,
		setMulti(arena, map[string]string{
			techspace.FieldRemoteStatus: techspace.StatusActive,
			techspace.FieldName:         "Zombie",
		}),
	)))

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, techspace.StatusDeleted, rec.GetString(techspace.FieldRemoteStatus),
		"terminal status held against the revival key")
	assert.Equal(t, "Zombie", rec.GetString(techspace.FieldName),
		"bundled non-status key still landed")
}

// ----------------------------------------------------------------------------
// BeforeDelete — delete ops are rejected; deletion is via status.
// ----------------------------------------------------------------------------

func TestSpaceIndexHandler_DeleteOpRejected(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-survives"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{
			techspace.FieldType: "private",
			techspace.FieldName: "Survivor",
		}),
	)))
	// Issue a delete op — handler rejects, record unchanged.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v2", spaceId, false,
		crdt.Op{Type: crdt.OpDelete},
	)))

	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec, "record must survive a rejected delete op")
	assert.Equal(t, "Survivor", rec.GetString(techspace.FieldName))
}

// ----------------------------------------------------------------------------
// Direct-add invite statuses (SYN-46) — non-terminal, decodable.
// ----------------------------------------------------------------------------

// The invitePending → active and inviteDeclined → active transitions must
// pass the handler: only StatusDeleted is guarded, and Accept flips
// either invite state back to active.
func TestSpaceIndexHandler_InviteStatusesNonTerminal(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-invited"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{
			techspace.FieldType:         "private",
			techspace.FieldRemoteStatus: techspace.InvitePendingRemoteStatus,
		}),
	)))
	// Decline...
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v2", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldRemoteStatus}, Payload: arena.NewString(techspace.InviteDeclinedRemoteStatus)},
	)))
	rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, techspace.InviteDeclinedRemoteStatus, rec.GetString(techspace.FieldRemoteStatus))

	// ...then accept-from-declined (non-terminal) lands.
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v3", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldRemoteStatus}, Payload: arena.NewString(techspace.StatusActive)},
	)))
	rec = ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
	require.NotNil(t, rec)
	assert.Equal(t, techspace.StatusActive, rec.GetString(techspace.FieldRemoteStatus))
}

// The synced join lifecycle is non-terminal in every direction the SDK
// writes it — joining → joinEnded (decline / cancel) → joining (re-request)
// → active (accepted and loaded) — and joinEnded → invitePending (a
// direct add over an ended join). StatusDeleted yields only to joining.
// The handler deliberately adds no before-state
// rules for these values: it sees the local pre-op state at arrival, so
// an order-dependent rule would diverge across devices.
func TestSpaceIndexHandler_JoinStatusesNonTerminal(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}
	const spaceId = "space-joined"
	status := func() string {
		rec := ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId)
		require.NotNil(t, rec)
		return rec.GetString(techspace.FieldRemoteStatus)
	}
	set := func(ver crdt.VersionId, value string) {
		require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
			ver, spaceId, false,
			crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldRemoteStatus}, Payload: arena.NewString(value)},
		)))
	}

	// Join registers the row joining (no type yet — the header is
	// unreadable until the space loads).
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{techspace.FieldRemoteStatus: techspace.JoiningRemoteStatus}),
	)))
	assert.Equal(t, techspace.JoiningRemoteStatus, status())

	set("v2", techspace.JoinEndedRemoteStatus)
	assert.Equal(t, techspace.JoinEndedRemoteStatus, status(), "decline / cancel lands")
	set("v3", techspace.JoiningRemoteStatus)
	assert.Equal(t, techspace.JoiningRemoteStatus, status(), "re-request revives")
	set("v4", techspace.StatusActive)
	assert.Equal(t, techspace.StatusActive, status(), "accepted and loaded")

	// A second lifecycle ends in a direct add over the ended join.
	set("v5", techspace.JoiningRemoteStatus)
	set("v6", techspace.JoinEndedRemoteStatus)
	set("v7", techspace.InvitePendingRemoteStatus)
	assert.Equal(t, techspace.InvitePendingRemoteStatus, status(), "direct add registers over an ended join")

	// Out of deleted only a re-join leads.
	set("v8", techspace.StatusDeleted)
	for i, refused := range []string{techspace.StatusActive, techspace.JoinEndedRemoteStatus, techspace.InvitePendingRemoteStatus} {
		set(crdt.VersionId("v8"+string(rune('a'+i))), refused)
		assert.Equal(t, techspace.StatusDeleted, status(), "%s does not revive a deleted row", refused)
	}
	set("v9", techspace.JoiningRemoteStatus)
	assert.Equal(t, techspace.JoiningRemoteStatus, status(), "a re-join revives a deleted row")
	set("v9a", techspace.StatusActive)
	assert.Equal(t, techspace.StatusActive, status(), "loaded after the re-join")
}

// Two devices of one account act on the row at the same time; each sees
// its own changes first and the other's after. Both must read the same
// status, whichever branch the tree orders first. A delete written on top
// of the other device's joining is not covered: see the known limit in
// docs/space.md.
func TestSpaceIndexHandler_ConcurrentRejoinConverges(t *testing.T) {
	const spaceId = "space-shared"
	arena := &anyenc.Arena{}
	type branch []string
	rejoin := branch{techspace.JoiningRemoteStatus, techspace.StatusActive}
	again := branch{techspace.StatusDeleted, techspace.JoiningRemoteStatus, techspace.StatusActive}
	cases := map[string]struct {
		base string
		a, b branch
	}{
		"re-join against a repeated delete":          {techspace.StatusDeleted, rejoin, branch{techspace.StatusDeleted}},
		"re-join on both devices":                    {techspace.StatusDeleted, rejoin, rejoin},
		"delete and re-join against a delete":        {techspace.StatusActive, again, branch{techspace.StatusDeleted}},
		"delete and re-join on both devices":         {techspace.StatusActive, again, again},
		"declined re-join against a repeated delete": {techspace.StatusDeleted, branch{techspace.JoiningRemoteStatus, techspace.JoinEndedRemoteStatus}, branch{techspace.StatusDeleted}},
	}
	// run applies the branches in arrival order; first names the branch
	// the tree orders first.
	run := func(t *testing.T, base string, first, second branch, secondArrivesFirst bool) string {
		ctrl := newSpaceIndexController(t)
		apply := func(ver string, upsert bool, value string) {
			require.NoError(t, ctrl.ApplyChange(t.Context(), makeChange(crdt.VersionId(ver), spaceId, upsert,
				crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldRemoteStatus}, Payload: arena.NewString(value)})))
		}
		applyAll := func(prefix string, br branch) {
			for i, value := range br {
				apply(prefix+string(rune('0'+i)), false, value)
			}
		}
		apply("a", true, base)
		if secondArrivesFirst {
			applyAll("c", second)
			applyAll("b", first)
		} else {
			applyAll("b", first)
			applyAll("c", second)
		}
		rec := ctrl.Get(t.Context(), techspace.SpaceIndexDataset, spaceId)
		require.NotNil(t, rec)
		return rec.GetString(techspace.FieldRemoteStatus)
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			for _, order := range [][2]branch{{tc.a, tc.b}, {tc.b, tc.a}} {
				inOrder := run(t, tc.base, order[0], order[1], false)
				reversed := run(t, tc.base, order[0], order[1], true)
				assert.Equal(t, inOrder, reversed, "tree order %v then %v", order[0], order[1])
			}
		})
	}
}

func TestSpaceIndexRecord_Rejoinable(t *testing.T) {
	deleted := techspace.StatusDeleted
	for name, tc := range map[string]struct {
		rec  techspace.SpaceIndexRecord
		want bool
	}{
		"deleted":                {techspace.SpaceIndexRecord{RemoteStatus: deleted}, true},
		"deleted, typed":         {techspace.SpaceIndexRecord{Type: space.SpaceTypeAny, RemoteStatus: deleted}, true},
		"ended join":             {techspace.SpaceIndexRecord{RemoteStatus: techspace.JoinEndedRemoteStatus}, true},
		"active":                 {techspace.SpaceIndexRecord{RemoteStatus: techspace.StatusActive}, false},
		"derived":                {techspace.SpaceIndexRecord{RemoteStatus: deleted, Derived: true}, false},
		"deleted 1-1":            {techspace.SpaceIndexRecord{Type: space.SpaceTypeOneToOne, RemoteStatus: techspace.OneToOneDeletedStatus}, false},
		"1-1 with a tombstone":   {techspace.SpaceIndexRecord{Type: space.SpaceTypeOneToOne, RemoteStatus: deleted}, false},
		"deleted guest":          {techspace.SpaceIndexRecord{GuestKey: "k", RemoteStatus: techspace.GuestDeletedRemoteStatus}, false},
		"guest with a tombstone": {techspace.SpaceIndexRecord{GuestKey: "k", RemoteStatus: deleted}, false},
	} {
		assert.Equal(t, tc.want, tc.rec.Rejoinable(), name)
	}
}

// DecodeSpaceIndexRecord reads the device-local direct-add notify outbox
// (InviteNotifyPending array) off a stored value.
func TestSpaceIndexRecord_DecodeInviteNotifyPending(t *testing.T) {
	arena := &anyenc.Arena{}
	v := arena.NewObject()
	v.Set("id", arena.NewString("s1"))
	v.Set(techspace.FieldType, arena.NewString("private"))
	pending := arena.NewArray()
	pending.SetArrayItem(0, arena.NewString("bob"))
	pending.SetArrayItem(1, arena.NewString("carol"))
	v.Set(techspace.FieldInviteNotifyPending, pending)

	rec := techspace.DecodeSpaceIndexRecord(v)
	assert.Equal(t, "s1", rec.Id)
	assert.ElementsMatch(t, []string{"bob", "carol"}, rec.InviteNotifyPending)
}

func TestSpaceIndexRecord_DecodeOwnRole(t *testing.T) {
	arena := &anyenc.Arena{}
	v := arena.NewObject()
	v.Set("id", arena.NewString("s1"))
	v.Set(techspace.FieldType, arena.NewString("private"))
	v.Set(techspace.FieldOwnRole, arena.NewString("owner"))

	rec := techspace.DecodeSpaceIndexRecord(v)
	assert.Equal(t, space.PermissionOwner, rec.OwnRole)

	// Absent field — the never-mirrored row — decodes to None.
	bare := arena.NewObject()
	bare.Set("id", arena.NewString("s2"))
	assert.Equal(t, space.PermissionNone, techspace.DecodeSpaceIndexRecord(bare).OwnRole)

	// An unknown label (future vocabulary) degrades to None rather
	// than failing the decode.
	v.Set(techspace.FieldOwnRole, arena.NewString("superadmin"))
	assert.Equal(t, space.PermissionNone, techspace.DecodeSpaceIndexRecord(v).OwnRole)
}

// DecodeSpaceIndexRecord reads the issued-key custody object into the
// per-kind map; non-string subvalues are skipped, absence decodes nil.
func TestSpaceIndexRecord_DecodeIssuedInviteKeys(t *testing.T) {
	arena := &anyenc.Arena{}
	v := arena.NewObject()
	v.Set("id", arena.NewString("s1"))
	v.Set(techspace.FieldType, arena.NewString("private"))
	keys := arena.NewObject()
	keys.Set(techspace.IssuedKeyMember, arena.NewString("enc-member"))
	keys.Set(techspace.IssuedKeyGuest, arena.NewString("enc-guest"))
	v.Set(techspace.FieldIssuedInviteKeys, keys)

	rec := techspace.DecodeSpaceIndexRecord(v)
	assert.Equal(t, "enc-member", rec.IssuedInviteKey(techspace.IssuedKeyMember))
	assert.Equal(t, "enc-guest", rec.IssuedInviteKey(techspace.IssuedKeyGuest))

	// Absent field — nil map, lookups return "".
	bare := arena.NewObject()
	bare.Set("id", arena.NewString("s2"))
	assert.Empty(t, techspace.DecodeSpaceIndexRecord(bare).IssuedInviteKey(techspace.IssuedKeyMember))
}

// Per-kind custody subkeys write and clear independently through the
// controller: setting member never disturbs guest, unset removes just
// its kind.
func TestSpaceIndexHandler_IssuedInviteKeysPerKind(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-A"
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		setMulti(arena, map[string]string{techspace.FieldType: "private"}),
	)))
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v2", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldIssuedInviteKeys, techspace.IssuedKeyMember}, Payload: arena.NewString("enc-member")},
	)))
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v3", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldIssuedInviteKeys, techspace.IssuedKeyGuest}, Payload: arena.NewString("enc-guest")},
	)))

	rec := techspace.DecodeSpaceIndexRecord(ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId))
	assert.Equal(t, "enc-member", rec.IssuedInviteKey(techspace.IssuedKeyMember))
	assert.Equal(t, "enc-guest", rec.IssuedInviteKey(techspace.IssuedKeyGuest))

	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v4", spaceId, false,
		crdt.Op{Type: crdt.OpUnset, Path: []string{techspace.FieldIssuedInviteKeys, techspace.IssuedKeyMember}},
	)))
	rec = techspace.DecodeSpaceIndexRecord(ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId))
	assert.Empty(t, rec.IssuedInviteKey(techspace.IssuedKeyMember))
	assert.Equal(t, "enc-guest", rec.IssuedInviteKey(techspace.IssuedKeyGuest))
}

// ----------------------------------------------------------------------------
// `derived` — stamped at create, pinned once true
// ----------------------------------------------------------------------------

func TestSpaceIndexHandler_DerivedSetOnce(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-derived"
	create := arena.NewObject()
	create.Set(techspace.FieldType, arena.NewString("any.space"))
	create.Set(techspace.FieldDerived, arena.NewTrue())
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		crdt.Op{Type: crdt.OpSet, Payload: create},
	)))
	rec := techspace.DecodeSpaceIndexRecord(ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId))
	require.True(t, rec.Derived, "create must land the flag")

	// Clearing the flag is dropped — pinned once true.
	res, err := ctrl.ApplyChangeWithResult(context.Background(), makeChange(
		"v2", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldDerived}, Payload: arena.NewFalse()},
	))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	assert.ErrorIs(t, res.Rejections[0].Err, crdt.ErrValidation)
	rec = techspace.DecodeSpaceIndexRecord(ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId))
	assert.True(t, rec.Derived, "flag pinned after create")

	// Unset is dropped too.
	res, err = ctrl.ApplyChangeWithResult(context.Background(), makeChange(
		"v3", spaceId, false,
		crdt.Op{Type: crdt.OpUnset, Path: []string{techspace.FieldDerived}},
	))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	rec = techspace.DecodeSpaceIndexRecord(ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId))
	assert.True(t, rec.Derived, "flag survives unset attempt")
}

func TestSpaceIndexRecord_DerivedEncodeDecode(t *testing.T) {
	arena := &anyenc.Arena{}
	// EncodeCreate includes the flag only when set.
	withFlag := techspace.SpaceIndexRecord{Id: "s1", Type: "any.space", Derived: true}.EncodeCreate(arena)
	assert.True(t, withFlag.GetBool(techspace.FieldDerived))
	withoutFlag := techspace.SpaceIndexRecord{Id: "s2", Type: "any.space"}.EncodeCreate(arena)
	assert.Nil(t, withoutFlag.Get(techspace.FieldDerived), "unset flag must be omitted, not false")

	// A non-derived row decodes false.
	ctrl := newSpaceIndexController(t)
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", "space-plain", true,
		setMulti(arena, map[string]string{techspace.FieldType: "any.space"}),
	)))
	rec := techspace.DecodeSpaceIndexRecord(ctrl.Get(context.Background(), techspace.SpaceIndexDataset, "space-plain"))
	assert.False(t, rec.Derived)
}

// A replayed derive-create bundle (concurrent Derive on two devices:
// the second device's create replays as an upsert-modify) sheds only
// the pinned `derived` key; siblings still apply.
func TestSpaceIndexHandler_DerivedBundleSalvagesSiblings(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-derived-replay"
	create := arena.NewObject()
	create.Set(techspace.FieldType, arena.NewString("any.space"))
	create.Set(techspace.FieldDerived, arena.NewTrue())
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		crdt.Op{Type: crdt.OpSet, Payload: create},
	)))

	replay := arena.NewObject()
	replay.Set(techspace.FieldDerived, arena.NewTrue())
	replay.Set(techspace.FieldName, arena.NewString("from-peer"))
	res, err := ctrl.ApplyChangeWithResult(context.Background(), makeChange(
		"v2", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Payload: replay},
	))
	require.NoError(t, err)
	rec := techspace.DecodeSpaceIndexRecord(ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId))
	assert.True(t, rec.Derived)
	assert.Equal(t, "from-peer", rec.Name, "siblings of the pinned key must survive: %v", res.Rejections)
}

// Derived rows refuse remoteStatus=deleted from any writer — the
// apply-side gate the synced flag exists for. Single-path and
// multi-field forms; non-derived rows keep the normal delete edit
// (TestSpaceIndexHandler_StatusActiveToDeletedPasses).
func TestSpaceIndexHandler_DerivedRefusesDeletedStatus(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}

	const spaceId = "space-derived-tomb"
	create := arena.NewObject()
	create.Set(techspace.FieldType, arena.NewString("any.space"))
	create.Set(techspace.FieldDerived, arena.NewTrue())
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v1", spaceId, true,
		crdt.Op{Type: crdt.OpSet, Payload: create},
	)))

	// Single-path tombstone write dropped.
	res, err := ctrl.ApplyChangeWithResult(context.Background(), makeChange(
		"v2", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldRemoteStatus}, Payload: arena.NewString(techspace.StatusDeleted)},
	))
	require.NoError(t, err)
	require.Len(t, res.Rejections, 1)
	assert.ErrorIs(t, res.Rejections[0].Err, crdt.ErrValidation)

	// Multi-field bundle: tombstone shed, sibling applies.
	bundle := arena.NewObject()
	bundle.Set(techspace.FieldRemoteStatus, arena.NewString(techspace.StatusDeleted))
	bundle.Set(techspace.FieldName, arena.NewString("still-here"))
	_, err = ctrl.ApplyChangeWithResult(context.Background(), makeChange(
		"v3", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Payload: bundle},
	))
	require.NoError(t, err)

	rec := techspace.DecodeSpaceIndexRecord(ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId))
	assert.NotEqual(t, techspace.StatusDeleted, rec.RemoteStatus, "derived row must not be tombstoned")
	assert.Equal(t, "still-here", rec.Name)

	// Other status values still writable (e.g. archived).
	require.NoError(t, ctrl.ApplyChange(context.Background(), makeChange(
		"v4", spaceId, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldRemoteStatus}, Payload: arena.NewString(techspace.StatusArchived)},
	)))
	rec = techspace.DecodeSpaceIndexRecord(ctrl.Get(context.Background(), techspace.SpaceIndexDataset, spaceId))
	assert.Equal(t, techspace.StatusArchived, rec.RemoteStatus)
}

// The parent id is written with the row by the creating device, filled
// once on a joined row, and pinned from then on.
func TestSpaceIndexHandler_ParentSpaceIdSetOnce(t *testing.T) {
	ctrl := newSpaceIndexController(t)
	arena := &anyenc.Arena{}
	ctx := context.Background()

	created := techspace.SpaceIndexRecord{Id: "child-created", Type: "any.space", ParentSpaceId: "parent-a"}
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v1", created.Id, true,
		crdt.Op{Type: crdt.OpSet, Payload: created.EncodeCreate(arena)})))
	rec := techspace.DecodeSpaceIndexRecord(ctrl.Get(ctx, techspace.SpaceIndexDataset, created.Id))
	assert.Equal(t, "parent-a", rec.ParentSpaceId)

	const joined = "child-joined"
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v2", joined, true,
		setMulti(arena, map[string]string{techspace.FieldRemoteStatus: techspace.StatusActive}))))
	assert.Empty(t, techspace.DecodeSpaceIndexRecord(ctrl.Get(ctx, techspace.SpaceIndexDataset, joined)).ParentSpaceId)
	require.NoError(t, ctrl.ApplyChange(ctx, makeChange("v3", joined, false,
		crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldParentSpaceId}, Payload: arena.NewString("parent-a")})))

	for i, id := range []string{created.Id, joined} {
		res, err := ctrl.ApplyChangeWithResult(ctx, makeChange(crdt.VersionId("v4"+string(rune('a'+i))), id, false,
			crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldParentSpaceId}, Payload: arena.NewString("parent-b")}))
		require.NoError(t, err)
		require.Len(t, res.Rejections, 1)
		assert.ErrorIs(t, res.Rejections[0].Err, techspace.ErrParentImmutable)
		rec := techspace.DecodeSpaceIndexRecord(ctrl.Get(ctx, techspace.SpaceIndexDataset, id))
		assert.Equal(t, "parent-a", rec.ParentSpaceId)
	}

	// A top-level row carries no parent field at all.
	top := techspace.SpaceIndexRecord{Id: "top", Type: "any.space"}.EncodeCreate(arena)
	assert.Nil(t, top.Get(techspace.FieldParentSpaceId))
}

// The refusal is a synced field: every device of the account reads it.
func TestSpaceIndexSchema_RefusalIsSynced(t *testing.T) {
	fields := techspace.SpaceIndexSchema().Fields
	i := slices.IndexFunc(fields, func(f schema.Field) bool { return f.Id == techspace.FieldRefusal })
	require.NotEqual(t, -1, i, "no refusal field in the schema")
	assert.Equal(t, schema.ScopeSynced, fields[i].Scope)
}

func TestSpaceIndexRecord_DecodeRefusal(t *testing.T) {
	arena := &anyenc.Arena{}
	v := arena.NewObject()
	v.Set("id", arena.NewString("s1"))
	v.Set(techspace.FieldRefusal, arena.NewString("child_limit_reached"))
	assert.Equal(t, space.RefusalChildLimitReached, techspace.DecodeSpaceIndexRecord(v).Refusal)
	v.Set(techspace.FieldRefusal, arena.NewString("parent_deleted"))
	assert.Equal(t, space.RefusalParentDeleted, techspace.DecodeSpaceIndexRecord(v).Refusal)

	// A cleared refusal and a row never refused read the same.
	v.Set(techspace.FieldRefusal, arena.NewString("none"))
	assert.Equal(t, space.RefusalNone, techspace.DecodeSpaceIndexRecord(v).Refusal)
	bare := arena.NewObject()
	bare.Set("id", arena.NewString("s2"))
	assert.Equal(t, space.RefusalNone, techspace.DecodeSpaceIndexRecord(bare).Refusal)
}
