package techspace_test

import (
	"context"
	"crypto/rand"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	anystore1 "github.com/anyproto/any-store"
	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/updatelistener"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/techspace"
	"github.com/anyproto/any-sync-sdk/space"
)

func newCRDTVersionController(t *testing.T, onVersion func(int)) *crdt.Controller {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test.db")
	db, err := anystore.Open(context.Background(), dbPath, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	ctrl, err := crdt.NewController(context.Background(), "index-1", db,
		crdt.HandlerReg{Name: techspace.CRDTVersionDataset, Handler: techspace.CRDTVersionHandler{OnVersion: onVersion}, Schema: techspace.CRDTVersionSchema()},
	)
	require.NoError(t, err)
	return ctrl
}

func crdtVersionChange(versionId crdt.VersionId, recId string, upsert bool, ops ...crdt.Op) crdt.Change {
	return crdt.Change{
		ObjectId:    "index-1",
		Dataset:     techspace.CRDTVersionDataset,
		ChangeId:    "ch-" + string(versionId),
		VersionId:   versionId,
		DataVersion: techspace.CRDTVersionHandlerVersion,
		Records:     []crdt.RecordChange{{Id: recId, Upsert: upsert, Ops: ops}},
	}
}

func setVersion(a *anyenc.Arena, v float64) crdt.Op {
	return crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldCRDTVersion}, Payload: a.NewNumberFloat64(v)}
}

func storedVersion(t *testing.T, ctrl *crdt.Controller) int {
	t.Helper()
	v := ctrl.Get(context.Background(), techspace.CRDTVersionDataset, techspace.CRDTVersionRecordId)
	require.NotNil(t, v)
	return int(v.GetFloat64(techspace.FieldCRDTVersion))
}

// The mark only goes up: a raise applies, a lower write is dropped on
// every replica, and the handler tells the service every version it
// admitted — including the one that exceeds what this SDK supports.
func TestCRDTVersion_Monotonic(t *testing.T) {
	var seen []int
	ctrl := newCRDTVersionController(t, func(v int) { seen = append(seen, v) })
	ctx := context.Background()
	a := &anyenc.Arena{}
	id := techspace.CRDTVersionRecordId

	require.NoError(t, ctrl.ApplyChange(ctx, crdtVersionChange("v1", id, true, setVersion(a, 1))))
	assert.Equal(t, 1, storedVersion(t, ctrl))

	require.NoError(t, ctrl.ApplyChange(ctx, crdtVersionChange("v2", id, true, setVersion(a, 3))))
	assert.Equal(t, 3, storedVersion(t, ctrl))

	// A concurrent older device's lower stamp: rejected, the stored
	// value stays at the maximum.
	err := ctrl.ApplyChange(ctx, crdtVersionChange("v3", id, true, setVersion(a, 2)))
	if err != nil {
		require.ErrorIs(t, err, crdt.ErrValidation)
	}
	assert.Equal(t, 3, storedVersion(t, ctrl))
	// Equal re-stamps are admitted (idempotent raise).
	require.NoError(t, ctrl.ApplyChange(ctx, crdtVersionChange("v4", id, true, setVersion(a, 3))))
	assert.Equal(t, 3, storedVersion(t, ctrl))

	assert.Equal(t, []int{1, 3, 3}, seen)
}

// Shape rules: one record id, a positive integer version, nothing
// else in the record, never deleted.
func TestCRDTVersion_Shape(t *testing.T) {
	ctrl := newCRDTVersionController(t, nil)
	ctx := context.Background()
	a := &anyenc.Arena{}
	id := techspace.CRDTVersionRecordId

	bad := []struct {
		name string
		ch   crdt.Change
	}{
		{"other id", crdtVersionChange("b1", "other", true, setVersion(a, 1))},
		{"zero", crdtVersionChange("b2", id, true, setVersion(a, 0))},
		{"fraction", crdtVersionChange("b3", id, true, setVersion(a, 1.5))},
		{"string", crdtVersionChange("b4", id, true, crdt.Op{Type: crdt.OpSet, Path: []string{techspace.FieldCRDTVersion}, Payload: a.NewString("1")})},
		{"extra field", crdtVersionChange("b5", id, true, crdt.Op{Type: crdt.OpSet, Path: []string{"writer"}, Payload: a.NewString("x")})},
		{"no version", crdtVersionChange("b6", id, true)},
	}
	for _, tc := range bad {
		err := ctrl.ApplyChange(ctx, tc.ch)
		if err != nil {
			require.ErrorIs(t, err, crdt.ErrValidation, tc.name)
		}
		assert.Nil(t, ctrl.Get(ctx, techspace.CRDTVersionDataset, tc.ch.Records[0].Id), tc.name)
	}

	// The multi-field create form (one object payload) is the other
	// accepted spelling.
	multi := a.NewObject()
	multi.Set(techspace.FieldCRDTVersion, a.NewNumberInt(2))
	require.NoError(t, ctrl.ApplyChange(ctx, crdtVersionChange("m1", id, true, crdt.Op{Type: crdt.OpSet, Payload: multi})))
	assert.Equal(t, 2, storedVersion(t, ctrl))

	err := ctrl.ApplyChange(ctx, crdt.Change{
		ObjectId: "index-1", Dataset: techspace.CRDTVersionDataset, ChangeId: "d1", VersionId: "d1",
		DataVersion: techspace.CRDTVersionHandlerVersion,
		Records:     []crdt.RecordChange{{Id: id, Ops: []crdt.Op{{Type: crdt.OpDelete}}}},
	})
	if err != nil {
		require.ErrorIs(t, err, crdt.ErrValidation)
	}
	assert.Equal(t, 2, storedVersion(t, ctrl), "the mark survives a delete")
}

// The service side without a network: the verdict on a stored mark and
// the write gate that follows a newer one.
func TestCRDTVersion_VerdictAndGate(t *testing.T) {
	var s techspace.Service
	assert.Nil(t, s.WriteGate())
	st := s.CRDTVersion()
	assert.Equal(t, space.CRDTVersion, st.Supported)
	assert.Equal(t, 0, st.Stored)
	assert.False(t, st.Newer)

	// An admitted version at or below the supported one: writable.
	techspace.CRDTVersionHandler{OnVersion: s.OnCRDTVersionForTest()}.
		BeforeCreateForTest(space.CRDTVersion)
	assert.Nil(t, s.WriteGate())

	// A newer one flips the account read-only, with the versions.
	techspace.CRDTVersionHandler{OnVersion: s.OnCRDTVersionForTest()}.
		BeforeCreateForTest(space.CRDTVersion + 2)
	err := s.WriteGate()
	require.Error(t, err)
	require.ErrorIs(t, err, space.ErrCRDTVersionNewer)
	var newer *space.CRDTVersionNewerError
	require.True(t, errors.As(err, &newer))
	assert.Equal(t, space.CRDTVersion+2, newer.Stored)
	assert.Equal(t, space.CRDTVersion, newer.Supported)
	assert.True(t, s.CRDTVersion().Newer)

	// The verdict an Open takes on a stored mark.
	write, err := techspace.CRDTVersionVerdictForTest(0, 1)
	require.NoError(t, err)
	assert.True(t, write, "absent mark is raised")
	write, err = techspace.CRDTVersionVerdictForTest(1, 1)
	require.NoError(t, err)
	assert.False(t, write, "equal mark is left alone")
	_, err = techspace.CRDTVersionVerdictForTest(2, 1)
	require.ErrorIs(t, err, space.ErrCRDTVersionNewer)
}

// Exact wire bytes emitted by Object.LocalWrite for EnsureCRDTVersion must retain the
// static "v" label so a CRDTVersion=2 receiver does not reject the marker with
// ErrMissingDataVersion before CRDTVersionHandler activates its remote write barrier.
func TestCRDTVersion_LocalWriteBytesActivateV2Barrier(t *testing.T) {
	ctx := context.Background()

	// 1. Build a v3 tech-space index object using the real SystemDatasets() registration.
	v3DB, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "v3.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = v3DB.Close() })

	sysDatasets := techspace.SystemDatasets()
	regs := make([]crdt.HandlerReg, 0, len(sysDatasets))
	for _, sd := range sysDatasets {
		regs = append(regs, sd.Reg)
	}

	keys, err := accountdata.NewRandom()
	require.NoError(t, err)
	acl, err := list.NewInMemoryDerivedAcl("tech-space", keys)
	require.NoError(t, err)
	seed := make([]byte, 32)
	_, err = rand.Read(seed)
	require.NoError(t, err)
	root, err := objecttree.CreateObjectTreeRoot(objecttree.ObjectTreeCreatePayload{
		PrivKey:    keys.SignKey,
		ChangeType: "spaceIndex",
		SpaceId:    "tech-space",
		Seed:       seed,
		Timestamp:  1_700_000_000,
	}, acl)
	require.NoError(t, err)

	treeDB, err := anystore1.Open(ctx, filepath.Join(t.TempDir(), "tree.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = treeDB.Close() })
	heads, err := headstorage.New(ctx, treeDB)
	require.NoError(t, err)
	st, err := objecttree.CreateStorage(ctx, root, heads, treeDB)
	require.NoError(t, err)
	st.(interface{ SetAddSeq(*atomic.Uint64) }).SetAddSeq(&atomic.Uint64{})
	tree, err := objecttree.BuildObjectTree(st, acl)
	require.NoError(t, err)

	v3Ctrl, err := crdt.NewController(ctx, root.Id, v3DB, regs...)
	require.NoError(t, err)
	v3Obj, err := object.New(object.Config{
		SpaceId:    "tech-space",
		SignKey:    keys.SignKey,
		Controller: v3Ctrl,
	}, func(_ updatelistener.UpdateListener) (objecttree.ObjectTree, error) {
		return tree, nil
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = v3Obj.Close() })

	res, err := v3Obj.LocalWrite(ctx, techspace.CRDTVersionWriteChangeForTest(space.CRDTVersion))
	require.NoError(t, err)
	require.Empty(t, res.Rejections)

	// 2. Capture exact cleartext wire bytes produced by Object.LocalWrite from the signed tree.
	var capturedWire []byte
	var capturedOrderId string
	var capturedChangeId string
	err = tree.IterateAfterAddSeq(ctx, 0, func(ch *objecttree.Change, decrypted []byte) (any, error) {
		capturedWire = append([]byte(nil), decrypted...)
		capturedOrderId = ch.OrderId
		capturedChangeId = ch.Id
		return nil, nil
	}, func(*objecttree.Change) bool { return true })
	require.NoError(t, err)
	require.NotEmpty(t, capturedWire)

	rawVal, err := anyenc.Parse(capturedWire)
	require.NoError(t, err)
	assert.Equal(t, techspace.CRDTVersionHandlerVersion, rawVal.GetString("v"), "wire marker must carry static v label for v2 readers")
	assert.Nil(t, rawVal.Get("p"), "wire marker must stay proto v1")
	assert.Nil(t, rawVal.Get("fv"), "wire marker must not stamp fv >= 2")

	// 3. Simulate a v2 (CRDTVersion = 2) peer decoding and applying those exact bytes:
	// v2's controller rejects empty DataVersion with ErrInvalidChange before CRDTVersionHandler runs.
	decoded, err := object.NewCodec().Decode(capturedWire)
	require.NoError(t, err)
	require.NotEmpty(t, decoded.DataVersion, "v2 controller requires non-empty DataVersion")
	decoded.SpaceId = "tech-space"
	decoded.ObjectId = root.Id
	decoded.ChangeId = capturedChangeId
	decoded.VersionId = crdt.VersionId(capturedOrderId)

	var v2Observed int
	v2DB, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "v2.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = v2DB.Close() })
	v2Ctrl, err := crdt.NewController(ctx, root.Id, v2DB, crdt.HandlerReg{
		Name:    techspace.CRDTVersionDataset,
		Handler: techspace.CRDTVersionHandler{OnVersion: func(ver int) { v2Observed = ver }},
		Schema:  techspace.CRDTVersionSchema(),
	})
	require.NoError(t, err)
	require.NoError(t, v2Ctrl.ApplyChange(ctx, decoded))
	assert.Equal(t, space.CRDTVersion, storedVersion(t, v2Ctrl))
	assert.Equal(t, space.CRDTVersion, v2Observed)

	const v2Supported = 2
	_, gateErr := techspace.CRDTVersionVerdictForTest(v2Observed, v2Supported)
	require.ErrorIs(t, gateErr, space.ErrCRDTVersionNewer)
	var newer *space.CRDTVersionNewerError
	require.ErrorAs(t, gateErr, &newer)
	assert.Equal(t, space.CRDTVersion, newer.Stored)
	assert.Equal(t, v2Supported, newer.Supported)
}
