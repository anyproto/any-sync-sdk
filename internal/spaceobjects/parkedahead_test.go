package spaceobjects

import (
	"context"
	"sync"
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
)

// behindParkedSteps is a type with one property, an object of it whose create
// names that property's definition, and two later edits that name none.
func behindParkedSteps() (defs []ucStep, create ucStep, edits map[string]ucStep) {
	a := &anyenc.Arena{}
	obj := ucObjs[0]
	ts := int64(1_700_000_000)
	mk := func(tree, id string, ch crdt.Change) ucStep {
		ts++
		ch.ChangeId, ch.Timestamp = tree+"/"+id, ts
		return ucStep{tree: tree, label: id, ch: ch}
	}
	typ := mk(ucTypeId, "type", ucTypeRow(ucTypeId))
	def := mk(ucTypeId, "def", ucPropDef(ucPropS, "ps", ""))
	create = mk(obj, "create", ucRow(obj, ucPair(ucTypeId, def.ch.ChangeId), true, crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a,
		anytype.TypeId+"."+anytype.FieldType, a.NewString(ucTypeId), ucTypeId+"."+ucPropS, a.NewString("t"))}))
	edit := crdt.Op{Type: crdt.OpSet, Path: []string{"any", "description"}, Payload: a.NewString("edited")}
	return []ucStep{typ, def}, create, map[string]ucStep{
		"strict": mk(obj, "edit", ucRow(obj, "", false, edit)),
		"upsert": mk(obj, "edit", ucRow(obj, "", true, edit)),
	}
}

// An edit that arrives while the create of its row is parked lands after it.
func TestGate_EditBehindAParkedCreate(t *testing.T) {
	defs, create, edits := behindParkedSteps()
	orders := map[string]func(d *ucDev, edit ucStep){
		"definitions first": func(d *ucDev, e ucStep) { d.deliver(defs[0]); d.deliver(defs[1]); d.deliver(create); d.deliver(e) },
		"object first":      func(d *ucDev, e ucStep) { d.deliver(create); d.deliver(e); d.deliver(defs[0]); d.deliver(defs[1]) },
		"object first, one batch": func(d *ucDev, e ucStep) {
			d.put(create)
			d.put(e)
			d.get(create.tree)
			d.deliver(defs[0])
			d.deliver(defs[1])
		},
		"definition landed, not drained yet": func(d *ucDev, e ucStep) {
			d.deliver(create)
			d.deliver(defs[0])
			d.deliver(defs[1])
			d.deliver(e)
		},
	}
	for kind, edit := range edits {
		for name, order := range orders {
			t.Run(kind+"/"+name, func(t *testing.T) {
				d := newUCDev(t, "d", nil)
				order(d, edit)
				d.drain()
				require.Empty(t, countDetached(t, d.ctx, d.st))
				row := d.rawRow(create.tree)
				require.NotNil(t, row)
				assert.Equal(t, "edited", row.GetString("any", "description"))
			})
		}
	}
}

// A held change waits for the definition of the create before it, so the
// deletion of that definition releases both.
func TestGateDeletedDefinition_HeldChangeDrainsWhenDefinitionPurged(t *testing.T) {
	f := newDefFixture(t)
	f.materializeCollection()
	// A later definition change of the collection this device never got.
	f.space.tree(memberObj).add(t, memberChange(crdt.DeriveRecordId("c-coll-prop-later"), nil))
	a := &anyenc.Arena{}
	f.space.tree(memberObj).add(t, crdt.Change{ChangeId: "c-member-edit", Dataset: properties.Dataset,
		Records: []crdt.RecordChange{{Id: memberObj, Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{anytype.TypeId, "name"}, Payload: a.NewString("Buy bread")}}}}})
	f.loadMember()
	require.Len(t, f.parked(), 2)

	f.deleteCollection()

	f.eventuallyApplied()
	assert.Equal(t, "Buy bread", f.memberRow().GetString(anytype.TypeId, "name"))
}

// A held change drains when its own definitions are here, also when one that was
// here as it parked is being rebuilt.
func TestGate_HeldChangeKeepsItsOwnDefinitions(t *testing.T) {
	const other = "typeUCOther"
	a := &anyenc.Arena{}
	defs, create, _ := behindParkedSteps()
	step := func(tree, id string, ch crdt.Change) ucStep {
		ch.ChangeId, ch.Timestamp = tree+"/"+id, 1_700_000_100
		return ucStep{tree: tree, label: id, ch: ch}
	}
	edit := func(id, typeId, propId, defId string) ucStep {
		return step(create.tree, id, ucRow(create.tree, ucPair(typeId, defId), false,
			crdt.Op{Type: crdt.OpSet, Path: []string{typeId, propId}, Payload: a.NewString("edited")}))
	}
	otherType := step(other, "type", ucTypeRow(other))
	otherDef := step(other, "def", ucPropDef(ucPropS2, "ps2", ""))

	d := newUCDev(t, "d", nil)
	for _, s := range []ucStep{defs[0], defs[1], create,
		edit("parked", other, ucPropS2, otherDef.ch.ChangeId), edit("held", ucTypeId, ucPropS, defs[1].ch.ChangeId)} {
		d.deliver(s)
	}
	require.Len(t, countDetached(t, d.ctx, d.st), 2)

	// The rebuild of the type has dropped its definitions, not replayed them.
	for _, ds := range []string{"properties", "shortIds"} {
		d.st.dropCollectionByName(d.ctx, ucTypeId+"_"+ds)
	}
	d.deliver(otherType)
	d.deliver(otherDef)
	d.drain()
	d.reindex(ucTypeId)
	d.drain()
	assert.Empty(t, countDetached(t, d.ctx, d.st))
	assert.Equal(t, "edited", d.rawRow(create.tree).GetString(ucTypeId, ucPropS))
}

func pairOf(typeId string) types.DataVersionPair {
	return types.DataVersionPair{TypeId: typeId, ShortId: "s"}
}

func parkedRow(changeId, objectId, orderId string, pending ...types.DataVersionPair) DetachedRow {
	return DetachedRow{ChangeId: changeId, SpaceId: "spaceA", ObjectId: objectId, Dataset: "notes", OrderId: orderId, Pending: pending, Payload: []byte("x")}
}

func changeAt(dataset, orderId string) *crdt.Change {
	return &crdt.Change{Dataset: dataset, VersionId: crdt.VersionId(orderId)}
}

func TestParkedBefore(t *testing.T) {
	ctx := context.Background()
	f := newDefFixture(t)
	x, y := pairOf("x"), pairOf("y")
	check := func(objectId, dataset, orderId string, wantHeld bool, wantWaits ...types.DataVersionPair) {
		t.Helper()
		held, waits, err := f.store.parkedBefore(ctx, objectId, changeAt(dataset, orderId), false)
		require.NoError(t, err)
		assert.Equal(t, wantHeld, held)
		assert.ElementsMatch(t, wantWaits, waits)
	}
	check("o1", "notes", "z", false)

	require.NoError(t, f.store.Park(ctx, parkedRow("c2", "o1", "b", x)))
	require.NoError(t, f.store.Park(ctx, parkedRow("c4", "o1", "d", y)))
	check("o1", "notes", "a", false)
	check("o1", "notes", "b", false) // a change does not hold itself
	check("o1", "notes", "c", true, x)
	check("o1", "notes", "e", true, x, y)
	check("o1", "tasks", "e", false)
	check("o2", "notes", "e", false)

	// An older change that arrives later counts for what comes after it.
	require.NoError(t, f.store.Park(ctx, parkedRow("c1", "o1", "a", y)))
	check("o1", "notes", "c", true, x, y)
	// So does one that waits for no definition.
	require.NoError(t, f.store.Park(ctx, parkedRow("c9", "o3", "a")))
	check("o3", "notes", "b", true)

	require.NoError(t, f.store.Unpark(ctx, "o1", "c1"))
	check("o1", "notes", "c", true, x)
	require.NoError(t, f.store.UnparkObject(ctx, "o1"))
	check("o1", "notes", "z", false)
	assert.NotContains(t, f.store.parkedAhead.objects, "o1")

	// The next session starts from the stored rows.
	f.open()
	check("o1", "notes", "z", false)
	check("o3", "notes", "b", true)
}

// With nothing parked, `_detached` is read once, not per change.
func TestParkedBefore_ReadsStorageOnce(t *testing.T) {
	ctx := context.Background()
	f := newDefFixture(t)
	held, _, err := f.store.parkedBefore(ctx, "o1", changeAt("notes", "b"), false)
	require.NoError(t, err)
	require.False(t, held)

	coll, err := f.store.Detached(ctx)
	require.NoError(t, err)
	require.NoError(t, parkInColl(ctx, coll, parkedRow("c1", "o1", "a"))) // behind the Store's back
	held, _, err = f.store.parkedBefore(ctx, "o1", changeAt("notes", "b"), false)
	require.NoError(t, err)
	assert.False(t, held)
}

// The first load reads the rows of all objects, so none is read on its own.
func TestParkedBefore_FirstLoadKeepsAllRows(t *testing.T) {
	ctx := context.Background()
	f := newDefFixture(t)
	require.NoError(t, f.store.Park(ctx, parkedRow("c1", "o1", "a")))
	require.NoError(t, f.store.Park(ctx, parkedRow("c2", "o2", "a")))
	f.open()
	for _, id := range []string{"o1", "o2"} {
		held, _, err := f.store.parkedBefore(ctx, id, changeAt("notes", "b"), false)
		require.NoError(t, err)
		assert.True(t, held)
		coll, err := f.store.Detached(ctx)
		require.NoError(t, err)
		_ = unparkInColl(ctx, coll, "c2") // behind the Store's back
	}
}

// A removal that is rolled back leaves the row parked, also for later changes.
func TestParkedBefore_RemovalRolledBack(t *testing.T) {
	ctx := context.Background()
	f := newDefFixture(t)
	require.NoError(t, f.store.Park(ctx, parkedRow("c1", "o1", "a")))

	tx, err := f.db.WriteTx(ctx)
	require.NoError(t, err)
	require.NoError(t, f.store.unparkIfExistsInTx(tx.Context(), "o1", "c1", false))
	held, _, err := f.store.parkedBefore(tx.Context(), "o1", changeAt("notes", "b"), true)
	require.NoError(t, err)
	assert.False(t, held, "gone inside the batch")
	require.NoError(t, tx.Rollback())

	held, _, err = f.store.parkedBefore(ctx, "o1", changeAt("notes", "b"), false)
	require.NoError(t, err)
	assert.True(t, held, "back after the rollback")
}

// A row removed while the object's rows are read does not hold later changes.
func TestParkedBefore_RemovalDuringTheRead(t *testing.T) {
	ctx := context.Background()
	f := newDefFixture(t)
	for _, reopen := range []bool{true, false} {
		for range 100 {
			require.NoError(t, f.store.Park(ctx, parkedRow("c1", "o1", "a")))
			if reopen {
				f.open()
			} else {
				f.store.parkedAhead.removed("o1")
			}
			var wg sync.WaitGroup
			for _, id := range []string{"o1", "o2"} {
				wg.Go(func() { _, _, _ = f.store.parkedBefore(ctx, id, changeAt("notes", "b"), false) })
			}
			wg.Go(func() { assert.NoError(t, f.store.Unpark(ctx, "o1", "c1")) })
			wg.Wait()
			held, _, err := f.store.parkedBefore(ctx, "o1", changeAt("notes", "b"), false)
			require.NoError(t, err)
			require.False(t, held, "reopen=%v", reopen)
		}
	}
}

// The rows are read before a batch, not for each of its changes.
func TestWarmGate_ReadsParkedRows(t *testing.T) {
	ctx := context.Background()
	f := newDefFixture(t)
	require.NoError(t, f.store.Park(ctx, parkedRow("c1", "o1", "a")))
	require.NoError(t, f.store.Park(ctx, parkedRow("c2", "o1", "b")))
	require.NoError(t, f.store.Unpark(ctx, "o1", "c1"))
	ch := changeAt("notes", "c")
	ch.ObjectId = "o1"
	f.store.warmGateFor(nil)(ctx, ch)

	coll, err := f.store.Detached(ctx)
	require.NoError(t, err)
	require.NoError(t, unparkInColl(ctx, coll, "c2")) // behind the Store's back
	held, _, err := f.store.parkedBefore(ctx, "o1", ch, true)
	require.NoError(t, err)
	assert.True(t, held)
}

// A rebuild with a read-state baseline unparks the object's rows: what
// comes after them is held no more.
func TestParkedBefore_BaselineUnparkEndsTheHold(t *testing.T) {
	ctx := context.Background()
	f := newDefFixture(t)
	require.NoError(t, f.store.Park(ctx, parkedRow("c1", "o1", "a", pairOf("x"))))
	held, _, err := f.store.parkedBefore(ctx, "o1", changeAt("notes", "b"), false)
	require.NoError(t, err)
	require.True(t, held)

	coll, err := f.store.Detached(ctx)
	require.NoError(t, err)
	tx, err := f.db.WriteTx(ctx)
	require.NoError(t, err)
	_, err = f.store.unparkForBaseline(tx.Context(), coll, "o1")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	held, _, err = f.store.parkedBefore(ctx, "o1", changeAt("notes", "b"), false)
	require.NoError(t, err)
	assert.False(t, held)
}

// A park that did not commit leaves an entry with no stored row: a rebuild's
// rewind drops it.
func TestParkedBefore_RewindDropsAnEntryWithNoStoredRow(t *testing.T) {
	ctx := context.Background()
	f := newDefFixture(t)
	held, _, err := f.store.parkedBefore(ctx, "o1", changeAt("notes", "b"), false)
	require.NoError(t, err)
	require.False(t, held)
	f.store.parkedAhead.add(parkedRow("c1", "o1", "a", pairOf("x")))
	held, _, err = f.store.parkedBefore(ctx, "o1", changeAt("notes", "b"), false)
	require.NoError(t, err)
	require.True(t, held)

	_, err = f.store.rewindInTx(ctx, "o1", definitionRebuild{})
	require.NoError(t, err)

	held, _, err = f.store.parkedBefore(ctx, "o1", changeAt("notes", "b"), false)
	require.NoError(t, err)
	assert.False(t, held)
}
