package spaceobjects

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/anyencx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/subscribe"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
)

// Two concurrent changes on an object's collections, applied in both orders.
func TestReview10_EmptyAnyDependsOnOrder(t *testing.T) {
	a := &anyenc.Arena{}
	obj := ucObjs[0]
	direct := []string{anytype.TypeId, anytype.FieldDirectCollections}
	arr := func(ids ...string) *anyenc.Value {
		v := a.NewArray()
		for i, id := range ids {
			v.SetArrayItem(i, a.NewString(id))
		}
		return v
	}
	val := func() *anyenc.Value { return a.NewString("x") }
	creates := map[string]crdt.Op{
		"value only":      {Type: crdt.OpSet, Payload: ucMulti(a, ucTypeId+"."+ucPropS, val())},
		"filed, no name":  {Type: crdt.OpSet, Payload: ucMulti(a, "any.directCollections", arr(ucTypeId), ucTypeId+"."+ucPropS, val())},
		"filed and named": {Type: crdt.OpSet, Payload: ucMulti(a, "any.name", val(), "any.directCollections", arr(ucTypeId), ucTypeId+"."+ucPropS, val())},
	}
	seconds := map[string]crdt.Op{
		"$addToSet":       {Type: crdt.OpAddToSet, Path: direct, Payload: a.NewString("cB")},
		"$pull":           {Type: crdt.OpPull, Path: direct, Payload: a.NewString(ucTypeId)},
		"$set":            {Type: crdt.OpSet, Path: direct, Payload: arr("cB")},
		"$unset any.name": {Type: crdt.OpUnset, Path: []string{"any", "name"}},
	}
	thirds := map[string]crdt.Op{
		"$unset": {Type: crdt.OpUnset, Path: direct},
		"$pull":  {Type: crdt.OpPull, Path: direct, Payload: a.NewString(ucTypeId)},
	}
	bad := 0
	for cn, c := range creates {
		for sn, s := range seconds {
			for tn, th := range thirds {
				mk := func(id string, up bool, op crdt.Op) crdt.Change {
					ch := ucRow(obj, "", up, op)
					ch.ChangeId, ch.Timestamp, ch.FormatVersion = id, 1_700_000_100, properties.FormatVersion
					return ch
				}
				v := []crdt.Change{mk("v1", true, c), mk("v2", false, s), mk("v3", false, th)}
				ords := make([]string, 3)
				prev := ""
				for i := range ords {
					prev = scriptOrderIds.Next(prev)
					ords[i] = prev
				}
				var rows []string
				for _, order := range [][]int{{0, 1, 2}, {0, 2, 1}} {
					d := newUCDev(t, "d", nil)
					typ, def := ucTypeRow(ucTypeId), ucPropDef(ucPropS, "ps", "")
					typ.ChangeId, def.ChangeId = "t1", "t2"
					d.deliver(ucStep{tree: ucTypeId, ch: typ})
					d.deliver(ucStep{tree: ucTypeId, ch: def})
					for seq, i := range order {
						cpDeliver(t, d.sp, d.st, obj, uint64(seq+1), ords[i], v[i])
					}
					row := anyencx.Clone(d.rawRow(obj))
					row.Del(crdt.ApplySeqField)
					row.Del(crdt.AddSeqField)
					canon, err := json.Marshal(row.GoType())
					require.NoError(t, err)
					rows = append(rows, string(canon))
				}
				if rows[0] != rows[1] {
					bad++
					t.Logf("create %q, then %s and %s:\n  order 1,2,3: %s\n  order 1,3,2: %s", cn, sn, tn, rows[0], rows[1])
				}
			}
		}
	}
	assert.Zero(t, bad, "histories whose row depends on the delivery order")
}

// No hooks: M receives a batch of 64 changes while C moves between two parents.
func TestReview08_LiveWindowStress(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, t.TempDir()+"/gb.db", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	st := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
	require.NoError(t, st.EnsureApplySeq(ctx))
	sp := newScriptSpace()
	sp.serve(t, st)
	ord := ""
	next := func() string { ord = scriptOrderIds.Next(ord); return ord }
	cpDeliver(t, sp, st, "P", 1, next(), cpCollectionCreateChange("P", ""))
	cpDeliver(t, sp, st, "Q", 1, next(), cpCollectionCreateChange("Q", ""))
	cpDeliver(t, sp, st, "C", 1, next(), cpCollectionCreateChange("C", "Q"))
	cpDeliver(t, sp, st, "M", 1, next(), cpMemberCreateChange("M", "C"))
	coll, err := st.SharedObjects(ctx)
	require.NoError(t, err)
	flt := query.Key{Path: []string{anytype.TypeId, anytype.FieldCollections}, Filter: query.NewComp(query.CompOpEq, "P")}
	rng := rand.New(rand.NewSource(1))
	var batch time.Duration
	stale, mSeq, cSeq := 0, uint64(1), uint64(1)
	const rounds = 600
	for r := range rounds {
		sub, err := st.engine.Subscribe(subscribe.SubConfig{Scope: subscribe.Scope{Shared: true}, Filter: flt, MailboxCap: 4096},
			func(yield func(string, *anyenc.Value)) error {
				it, err := coll.Find(flt).Iter(ctx)
				if err != nil {
					return err
				}
				for it.Next() {
					d, derr := it.Doc()
					if derr != nil {
						return errors.Join(derr, it.Close())
					}
					yield(d.Value().GetString("id"), anyencx.Clone(d.Value()))
				}
				return errors.Join(it.Err(), it.Close())
			})
		require.NoError(t, err)
		n0, err := coll.Find(flt).Count(ctx)
		require.NoError(t, err)
		held := n0
		mt := sp.tree("M")
		for i := range 64 {
			a := &anyenc.Arena{}
			mSeq++
			putOrderedChange(t, mt, orderedChange{addSeq: mSeq, orderId: next(), ch: crdt.Change{ChangeId: fmt.Sprintf("M-%d-%d", r, i), Dataset: properties.Dataset,
				FormatVersion: properties.FormatVersion, Timestamp: 1_700_000_050,
				Records: []crdt.RecordChange{{Id: "M", Ops: []crdt.Op{{Type: crdt.OpSet, Path: []string{"any", "description"}, Payload: a.NewString(fmt.Sprint(r, i))}}}}}})
		}
		to := "P"
		if r%2 == 1 {
			to = "Q"
		}
		cSeq++
		reparent := cpStageAndApply(t, sp, st, "C", cSeq, next(), cpSetParentChange("C", fmt.Sprintf("C-%d", r), to))
		delayM, delayC := time.Duration(0), time.Duration(rng.Intn(5000))*time.Microsecond
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			time.Sleep(delayM)
			mt.Lock()
			defer mt.Unlock()
			from := time.Now()
			assert.NoError(t, st.PeekLoaded("M").Update(mt))
			batch += time.Since(from)
		}()
		go func() { defer wg.Done(); time.Sleep(delayC); assert.NoError(t, reparent()) }()
		wg.Wait()
		for _, ev := range sub.Events().GetAll() {
			held += len(ev.Added) - len(ev.Removed)
		}
		fresh, err := coll.Find(flt).Count(ctx)
		require.NoError(t, err)
		if fresh != held {
			stale++
		}
		require.NoError(t, sub.Err())
		sub.Close()
	}
	t.Logf("mean batch %s", batch/rounds)
	t.Logf("%d of %d rounds end with a live window that differs from a fresh query", stale, rounds)
	assert.Zero(t, stale)
}
