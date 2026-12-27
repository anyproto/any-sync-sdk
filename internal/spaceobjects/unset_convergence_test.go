package spaceobjects

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/updatelistener"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/accountvalues"
	"github.com/anyproto/any-sync-sdk/internal/anyencx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/properties"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

const (
	ucSpaceId = "spaceUC"
	ucTypeId  = "typeUCT"
	ucPropS   = "propS"
	ucPropS2  = "propS2"
	ucPropL   = "propL"
	ucPropA   = "propA"
	ucRegType = "regUCT"
)

var (
	ucObjs        = []string{"objUCA", "objUCB"}
	ucLocalLeaves = map[[2]string]bool{{ucTypeId, ucPropL}: true}
	ucAcctLeaves  = map[[2]string]bool{{ucTypeId, ucPropA}: true}
)

type ucStep struct {
	tree  string
	label string
	ch    crdt.Change
}

type ucDev struct {
	t    *testing.T
	ctx  context.Context
	name string
	path string
	db   anystore.DB
	st   *Store
	sp   *scriptSpace
	ext  []handler.Type

	mu   sync.Mutex
	rej  map[string]int
	rejK map[string][]string
}

func newUCDev(t *testing.T, name string, ext []handler.Type) *ucDev {
	d := &ucDev{
		t: t, ctx: context.Background(), name: name,
		path: filepath.Join(t.TempDir(), name+".db"),
		sp:   newScriptSpace(), ext: ext,
		rej: map[string]int{}, rejK: map[string][]string{},
	}
	d.open()
	t.Cleanup(d.close)
	return d
}

func (d *ucDev) open() {
	db, err := anystore.Open(d.ctx, d.path, nil)
	require.NoError(d.t, err)
	d.db = db
	d.openStore(db)
}

// openStore opens the store over db, which wraps d.db.
func (d *ucDev) openStore(db anystore.DB) {
	st := NewStore(StoreConfig{DB: db, SpaceId: ucSpaceId, ExtTypes: d.ext})
	require.NoError(d.t, st.EnsureApplySeq(d.ctx))
	_ = st.cache.Close(context.Background())
	st.cache = stubCache(func(ctx context.Context, id string) (*object.Object, error) {
		return d.load(ctx, st, id)
	})
	d.st = st
}

func (d *ucDev) close() {
	if d.st != nil {
		_ = d.st.Close()
	}
	if d.db != nil {
		_ = d.db.Close()
	}
}

func (d *ucDev) restart() {
	d.close()
	d.open()
}

func (d *ucDev) load(ctx context.Context, s *Store, id string) (ret *object.Object, err error) {
	sp := d.sp
	sp.mu.Lock()
	tree, ok := sp.trees[id]
	deleted := sp.deleted[id]
	sp.mu.Unlock()
	if deleted {
		return nil, treeOpenError("BuildTree", id, spacestorage.ErrTreeStorageAlreadyDeleted)
	}
	if !ok {
		return nil, treeOpenError("BuildTree", id, treestorage.ErrUnknownTreeId)
	}
	ctrl, err := s.newController(ctx, id)
	if err != nil {
		return nil, err
	}
	stale := ctrl.StaleDatasets()
	pending := ctrl.ReindexPending()
	needWipe := len(stale) > 0 || (pending && !ctrl.ReindexWiped())
	resume := !needWipe && pending
	rebuilding := needWipe || resume
	ls := s.beginLoad(id)
	defer s.endLoad(id, ls)
	ls.publish(nil)
	if rebuilding {
		ls.addFlags(loadFlagRebuilding)
	}
	wasGapped := s.gaps != nil && s.gaps.Has(id)
	if rebuilding && s.gaps != nil {
		s.gaps.Set(id, true)
	}
	var onGap func(bool)
	if s.gaps != nil {
		onGap = func(gap bool) { s.gaps.Set(id, gap) }
	}
	after := s.afterApplyFor()
	obj, err := object.New(object.Config{
		SpaceId:       s.spaceId,
		Controller:    ctrl,
		Gate:          s.gateFor(id, ctrl),
		WarmGate:      s.warmGateFor(ctrl),
		CatalogChange: s.catalogChangeFor(id),
		AfterApply: func(ctx context.Context, o *object.Object, ch *crdt.Change, res *crdt.ApplyResult) {
			if ch != nil && ch.ChangeId != "" && res != nil && len(res.Rejections) > 0 {
				d.mu.Lock()
				d.rej[id] += len(res.Rejections)
				for _, r := range res.Rejections {
					d.rejK[id] = append(d.rejK[id], fmt.Sprintf("%s/op%d", ch.ChangeId, r.OpIndex))
				}
				d.mu.Unlock()
			}
			after(ctx, o, ch, res)
		},
		AfterReplay: s.afterReplayFor(),
		ApplyGap:    wasGapped,
		OnGap:       onGap,
	}, func(updatelistener.UpdateListener) (objecttree.ObjectTree, error) { return tree, nil })
	if err != nil {
		if s.gaps != nil && !wasGapped && !ctrl.ReindexPending() {
			s.gaps.Set(id, false)
		}
		return nil, err
	}
	var leaves []localLeaf
	if needWipe {
		if leaves, err = s.reindexPrepare(ctx, id, ctrl, stale); err != nil {
			hasGap := obj.HasApplyGap()
			_ = obj.Close()
			if !wasGapped && !ctrl.ReindexPending() && !hasGap && s.gaps != nil {
				s.gaps.Set(id, false)
			}
			return nil, err
		}
	} else if resume {
		leaves = ctrl.ReindexLocalLeaves()
	}
	if err = obj.ColdRestore(ctx); err != nil {
		_ = obj.Close()
		if ctrl.ReindexPending() && ctx.Err() != nil {
			s.enqueueObjectForSweep(id)
		}
		return nil, err
	}
	if rebuilding {
		if err = s.reindexFinish(ctx, obj, ctrl, leaves); err != nil {
			_ = obj.Close()
			return nil, err
		}
		if s.gaps != nil && !obj.HasApplyGap() {
			s.gaps.Set(id, false)
		}
	}
	return obj, nil
}

func (d *ucDev) put(c ucStep) {
	d.sp.tree(c.tree).add(d.t, c.ch)
}

func (d *ucDev) deliver(c ucStep) {
	tr := d.sp.tree(c.tree)
	tr.add(d.t, c.ch)
	var err error
	if o := d.st.PeekLoaded(c.tree); o != nil {
		tr.Lock()
		err = o.Update(tr)
		tr.Unlock()
	} else {
		_, err = d.st.Get(d.ctx, c.tree)
	}
	require.NoError(d.t, err, "%s deliver %s", d.name, c.ch.ChangeId)
}

func (d *ucDev) get(id string) {
	_, err := d.st.Get(d.ctx, id)
	require.NoError(d.t, err, "%s get %s", d.name, id)
}

func (d *ucDev) drain() {
	require.NoError(d.t, d.st.Drain(d.ctx))
}

func (d *ucDev) reindex(id string) {
	require.NoError(d.t, d.st.Reindex(d.ctx, id), "%s reindex %s", d.name, id)
}

func (d *ucDev) resetRej() {
	d.mu.Lock()
	d.rej = map[string]int{}
	d.rejK = map[string][]string{}
	d.mu.Unlock()
}

func (d *ucDev) rejOf(id string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.rej[id]
}

func (d *ucDev) rejKeys(id string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := slices.Clone(d.rejK[id])
	slices.Sort(k)
	return strings.Join(k, ",")
}

func (d *ucDev) rawRow(id string) *anyenc.Value {
	coll, err := d.st.SharedObjects(d.ctx)
	require.NoError(d.t, err)
	doc, err := coll.FindId(d.ctx, id)
	if err != nil {
		return nil
	}
	return doc.Value()
}

func (d *ucDev) localSet(obj, typeId, propId, val string) {
	o, err := d.st.Get(d.ctx, obj)
	require.NoError(d.t, err)
	a := &anyenc.Arena{}
	_, err = o.LocalSet(d.ctx, crdt.Change{
		Dataset: properties.Dataset, DataVersion: properties.HandlerVersion,
		Records: []crdt.RecordChange{{Id: obj, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: ucMulti(a, typeId+"."+propId, a.NewString(val))}}}},
	})
	require.NoError(d.t, err)
}

func (d *ucDev) mirror(obj, propId, val string, carrierVer crdt.VersionId) {
	row := d.rawRow(obj)
	if row == nil || row.Get(crdt.DeletedAtField) != nil {
		return
	}
	a := &anyenc.Arena{}
	carrier := ucMulti(a,
		ucTypeId, ucMulti(a, propId, a.NewString(val)),
		crdt.VersionsKey, ucMulti(a, ucTypeId, ucMulti(a, propId, a.NewString(string(carrierVer)))))
	reg := d.st.Registry()
	resolve := func(t, p string) (schema.Scope, bool) {
		props, ok := reg.PropsOf(t)
		if !ok {
			return 0, false
		}
		for _, pi := range props {
			if pi.Id == p {
				return pi.EffectiveScope(), true
			}
		}
		return 0, false
	}
	batches := accountvalues.Diff(a, carrier, row, resolve)
	o, err := d.st.Get(d.ctx, obj)
	require.NoError(d.t, err)
	for _, b := range batches {
		_, err = o.InjectedSet(d.ctx, crdt.Change{
			Dataset: properties.Dataset, VersionId: b.VersionId,
			Records: []crdt.RecordChange{{Id: obj, Ops: b.Ops}},
		})
		require.NoError(d.t, err)
	}
}

func (d *ucDev) marks(id string) string {
	o := d.st.PeekLoaded(id)
	if o == nil {
		var err error
		o, err = d.st.Get(d.ctx, id)
		require.NoError(d.t, err)
	}
	m := o.Controller().UpgradeVersions()
	keys := make([]string, 0, len(m))
	for k, v := range m {
		keys = append(keys, fmt.Sprintf("%s=%d", k, v))
	}
	slices.Sort(keys)
	return "{" + strings.Join(keys, ",") + "}"
}

func (d *ucDev) scopes(typeId string) string {
	props, ok := d.st.Registry().PropsOf(typeId)
	if !ok {
		return "unknown"
	}
	out := make([]string, 0, len(props))
	for _, p := range props {
		out = append(out, fmt.Sprintf("%s=%s", p.Id, p.EffectiveScope()))
	}
	slices.Sort(out)
	return strings.Join(out, ",")
}

func ucMulti(a *anyenc.Arena, kv ...any) *anyenc.Value {
	obj := a.NewObject()
	for i := 0; i < len(kv); i += 2 {
		obj.Set(kv[i].(string), kv[i+1].(*anyenc.Value))
	}
	return obj
}

func ucRow(id, dv string, upsert bool, ops ...crdt.Op) crdt.Change {
	return crdt.Change{
		Dataset: properties.Dataset, DataVersion: dv,
		Records: []crdt.RecordChange{{Id: id, Upsert: upsert, Ops: ops}},
	}
}

func ucPropDef(propId, key, scope string) crdt.Change {
	a := &anyenc.Arena{}
	rec := a.NewObject()
	rec.Set(typetype.FieldKey, a.NewString(key))
	rec.Set(typetype.FieldKind, a.NewString("string"))
	rec.Set(typetype.FieldName, a.NewString(strings.ToUpper(key)))
	if scope != "" {
		rec.Set(typetype.FieldScope, a.NewString(scope))
	}
	return crdt.Change{
		Dataset: typetype.DatasetPropertyDefs, DataVersion: typetype.HandlerVersion,
		Records: []crdt.RecordChange{{Id: propId, Upsert: true, Ops: []crdt.Op{{Type: crdt.OpSet, Payload: rec}}}},
	}
}

func ucDropDef(propId string) crdt.Change {
	return crdt.Change{
		Dataset: typetype.DatasetPropertyDefs, DataVersion: typetype.HandlerVersion,
		Records: []crdt.RecordChange{{Id: propId, Ops: []crdt.Op{{Type: crdt.OpDelete}}}},
	}
}

func ucTypeRow(typeId string) crdt.Change {
	a := &anyenc.Arena{}
	return ucRow(typeId, properties.HandlerVersion, true, crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a,
		anytype.TypeId+"."+anytype.FieldType, a.NewString(typetype.MetaTypeMarker),
		anytype.TypeId+".name", a.NewString(typeId))})
}

func ucPair(typeId, defChangeId string) string {
	return types.EncodeDataVersion([]types.DataVersionPair{{TypeId: typeId, ShortId: crdt.DeriveRecordId(defChangeId)}})
}

type ucSplit struct {
	Synced, Acct, Local, LocalVal string
}

func ucSplitRow(row *anyenc.Value, local, acct map[[2]string]bool) (res ucSplit) {
	if row == nil {
		return ucSplit{Synced: "norow", Acct: "norow", Local: "norow"}
	}
	g, ok := row.GoType().(map[string]any)
	if !ok {
		return ucSplit{Synced: "notobject"}
	}
	delete(g, crdt.ApplySeqField)
	take := func(set map[[2]string]bool) map[string]any {
		out := map[string]any{}
		for k := range set {
			if ns, ok := g[k[0]].(map[string]any); ok {
				if v, ok := ns[k[1]]; ok {
					out[k[0]+"."+k[1]] = v
					delete(ns, k[1])
				}
			}
			if vers, ok := g[crdt.VersionsKey].(map[string]any); ok {
				if ns, ok := vers[k[0]].(map[string]any); ok {
					if v, ok := ns[k[1]]; ok {
						out["_ver."+k[0]+"."+k[1]] = v
						delete(ns, k[1])
					}
				}
			}
		}
		return out
	}
	l := take(local)
	ac := take(acct)
	for k := range local {
		ucDropEmpty(g, k[0])
	}
	for k := range acct {
		ucDropEmpty(g, k[0])
	}
	j := func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			return "ERR:" + err.Error()
		}
		return string(b)
	}
	lv := map[string]any{}
	for k, v := range l {
		if !strings.HasPrefix(k, "_ver.") {
			lv[k] = v
		}
	}
	return ucSplit{Synced: j(g), Acct: j(ac), Local: j(l), LocalVal: j(lv)}
}

func ucDropEmpty(g map[string]any, ns string) {
	if m, ok := g[ns].(map[string]any); ok && len(m) == 0 {
		delete(g, ns)
	}
	vers, ok := g[crdt.VersionsKey].(map[string]any)
	if !ok {
		return
	}
	if m, ok := vers[ns].(map[string]any); ok && len(m) == 0 {
		delete(vers, ns)
	}
	if m, ok := vers[ns].(map[string]any); ok && len(m) == 1 && m["*"] != nil {
		vers[ns] = m["*"]
	}
	if len(vers) == 0 {
		delete(g, crdt.VersionsKey)
	}
}

type ucHist struct {
	seed  int64
	trees map[string][]ucStep
	ids   []string
	cv    crdt.VersionId
}

func ucKnown(defs []ucStep, k int) map[string]string {
	out := map[string]string{}
	for _, c := range defs[:k] {
		rec := c.ch.Records[0]
		if crdt.HasDelete(rec.Ops) {
			delete(out, rec.Id)
			continue
		}
		sc := rec.Ops[0].Payload.GetString("scope")
		if sc == "" {
			sc = "synced"
		}
		out[rec.Id] = sc
	}
	return out
}

func ucGen(seed int64, steps int, rawP float64) (h *ucHist) {
	rng := rand.New(rand.NewSource(seed))
	h = &ucHist{seed: seed, trees: map[string][]ucStep{}}
	ts := int64(1_700_000_000)
	add := func(tree, label string, ch crdt.Change) string {
		pos := len(h.trees[tree]) + 1
		ts++
		ch.ChangeId = fmt.Sprintf("%s-%d-%s", tree, pos, label)
		ch.Timestamp = ts
		h.trees[tree] = append(h.trees[tree], ucStep{tree: tree, label: label, ch: ch})
		return ch.ChangeId
	}
	add(ucTypeId, "type", ucTypeRow(ucTypeId))
	defList := []struct{ id, key, scope string }{
		{ucPropS, "ps", ""},
		{ucPropL, "pl", "local"},
		{ucPropA, "pa", "account"},
		{ucPropS2, "ps2", ""},
	}
	for _, i := range rng.Perm(len(defList)) {
		d := defList[i]
		if d.id == ucPropS2 && rng.Intn(2) == 0 {
			continue
		}
		add(ucTypeId, "def-"+d.key, ucPropDef(d.id, d.key, d.scope))
	}
	if os.Getenv("UC_DROP") != "" {
		switch rng.Intn(6) {
		case 0:
			add(ucTypeId, "drop-pl", ucDropDef(ucPropL))
		case 1:
			add(ucTypeId, "drop-pa", ucDropDef(ucPropA))
		}
	}
	defs := h.trees[ucTypeId][1:]
	h.cv = "!!!#"
	if rng.Intn(2) == 0 {
		h.cv = "~!!!#"
	}
	for _, obj := range ucObjs {
		a := &anyenc.Arena{}
		ops := []crdt.Op{{Type: crdt.OpSet, Payload: ucMulti(a, anytype.TypeId+"."+anytype.FieldType, a.NewString(ucTypeId))}}
		label := "create"
		switch rng.Intn(5) {
		case 0:
			ops = append(ops, crdt.Op{Type: crdt.OpUnset, Path: []string{ucTypeId}})
			label += "+unset[T]"
		case 1:
			ops = append(ops, crdt.Op{Type: crdt.OpUnset, Path: []string{ucTypeId, ucPropL}})
			label += "+unset[T,pl]"
		case 2:
			ops = append(ops, crdt.Op{Type: crdt.OpUnset, Payload: ucMulti(a, ucTypeId, a.NewTrue(), ucTypeId+"."+ucPropL, a.NewTrue())})
			label += "+unset{T,T.pl}"
		}
		add(obj, label, ucRow(obj, "", true, ops...))
		for range steps {
			k := rng.Intn(len(defs) + 1)
			known := ucKnown(defs, k)
			pair := ""
			if k > 0 {
				pair = ucPair(ucTypeId, defs[k-1].ch.ChangeId)
			}
			raw := rng.Float64() < rawP
			val := "v" + strconv.Itoa(rng.Intn(100))
			nsOK := known[ucPropL] == "" && known[ucPropA] == ""
			ungated := func() string {
				if rng.Intn(3) == 0 {
					return pair
				}
				return ""
			}
			var (
				lbl string
				ch  crdt.Change
				ok  bool
			)
			nKinds := 16
			if os.Getenv("UC_EXTRA") != "" {
				nKinds = 20
			}
			switch rng.Intn(nKinds) {
			case 0, 1:
				lbl, ok = "setPS", known[ucPropS] == "synced"
				ch = ucRow(obj, pair, false, crdt.Op{Type: crdt.OpSet, Path: []string{ucTypeId, ucPropS}, Payload: a.NewString(val)})
			case 2:
				lbl, ok = "setPS2", known[ucPropS2] == "synced"
				ch = ucRow(obj, pair, false, crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a, ucTypeId+"."+ucPropS2, a.NewString(val))})
			case 3:
				lbl, ok = "unset[T]", nsOK
				ch = ucRow(obj, ungated(), false, crdt.Op{Type: crdt.OpUnset, Path: []string{ucTypeId}})
			case 4:
				lbl, ok = "unset{T}", nsOK
				ch = ucRow(obj, ungated(), false, crdt.Op{Type: crdt.OpUnset, Payload: ucMulti(a, ucTypeId, a.NewTrue())})
			case 5:
				lbl, ok = "unset{T,T.pl}", nsOK
				ch = ucRow(obj, ungated(), false, crdt.Op{Type: crdt.OpUnset, Payload: ucMulti(a, ucTypeId, a.NewTrue(), ucTypeId+"."+ucPropL, a.NewTrue())})
			case 6:
				lbl, ok = "unset{T,T.ps}", nsOK
				ch = ucRow(obj, ungated(), false, crdt.Op{Type: crdt.OpUnset, Payload: ucMulti(a, ucTypeId, a.NewTrue(), ucTypeId+"."+ucPropS, a.NewTrue())})
			case 7:
				lbl, ok = "unset{T,any.description}", nsOK
				ch = ucRow(obj, ungated(), false, crdt.Op{Type: crdt.OpUnset, Payload: ucMulti(a, ucTypeId, a.NewTrue(), anytype.TypeId+".description", a.NewTrue())})
			case 8:
				lbl, ok = "unset[T,pl]", known[ucPropL] != "local"
				ch = ucRow(obj, ungated(), false, crdt.Op{Type: crdt.OpUnset, Path: []string{ucTypeId, ucPropL}})
			case 9:
				lbl, ok = "unset[T,pa]", known[ucPropA] != "account"
				ch = ucRow(obj, ungated(), false, crdt.Op{Type: crdt.OpUnset, Path: []string{ucTypeId, ucPropA}})
			case 10:
				lbl, ok = "unset[T,ps]", true
				ch = ucRow(obj, ungated(), false, crdt.Op{Type: crdt.OpUnset, Path: []string{ucTypeId, ucPropS}})
			case 11:
				lbl, ok = "unset{T.pl}", known[ucPropL] != "local"
				ch = ucRow(obj, ungated(), false, crdt.Op{Type: crdt.OpUnset, Payload: ucMulti(a, ucTypeId+"."+ucPropL, a.NewTrue())})
			case 12:
				lbl, ok = "unset{T.pa,T.ps}", known[ucPropA] != "account"
				ch = ucRow(obj, ungated(), false, crdt.Op{Type: crdt.OpUnset, Payload: ucMulti(a, ucTypeId+"."+ucPropA, a.NewTrue(), ucTypeId+"."+ucPropS, a.NewTrue())})
			case 13, 14:
				lbl, ok = "setDesc", true
				ch = ucRow(obj, "", false, crdt.Op{Type: crdt.OpSet, Path: []string{anytype.TypeId, "description"}, Payload: a.NewString(val)})
			case 15:
				lbl, ok = "[desc,unset[T,pl]]", known[ucPropL] != "local"
				ch = ucRow(obj, ungated(), false,
					crdt.Op{Type: crdt.OpSet, Path: []string{anytype.TypeId, "description"}, Payload: a.NewString(val)},
					crdt.Op{Type: crdt.OpUnset, Path: []string{ucTypeId, ucPropL}})
			case 16:
				lbl, ok = "upsert:unset[T]", nsOK
				ch = ucRow(obj, ungated(), true, crdt.Op{Type: crdt.OpUnset, Path: []string{ucTypeId}})
			case 17:
				lbl, ok = "upsert:[desc,unset{T,T.pl}]", nsOK && known[ucPropL] != "local"
				ch = ucRow(obj, ungated(), true,
					crdt.Op{Type: crdt.OpSet, Path: []string{anytype.TypeId, "description"}, Payload: a.NewString(val)},
					crdt.Op{Type: crdt.OpUnset, Payload: ucMulti(a, ucTypeId, a.NewTrue(), ucTypeId+"."+ucPropL, a.NewTrue())})
			case 18:
				key := []string{"", ".", ".x", ucTypeId + ".", ucTypeId + "..x", "x.", "." + ucTypeId}[rng.Intn(7)]
				lbl, ok = "malformed:unset{"+key+"}", false
				ch = ucRow(obj, "", false, crdt.Op{Type: crdt.OpUnset, Payload: ucMulti(a, key, a.NewTrue(), anytype.TypeId+".description", a.NewTrue())})
			case 19:
				lbl, ok = "delete", rng.Intn(3) == 0
				ch = ucRow(obj, "", false, crdt.Op{Type: crdt.OpDelete})
			}
			if raw && !strings.Contains(lbl, "unset") {
				raw = false
			}
			if !ok && !raw {
				continue
			}
			if !ok {
				lbl = "raw:" + lbl
			}
			add(obj, lbl, ch)
		}
	}
	h.ids = append([]string{ucTypeId}, ucObjs...)
	return h
}

func (h *ucHist) interleave(rng *rand.Rand) (out []ucStep) {
	idx := map[string]int{}
	total := 0
	for _, id := range h.ids {
		total += len(h.trees[id])
	}
	for len(out) < total {
		var live []string
		for _, id := range h.ids {
			if idx[id] < len(h.trees[id]) {
				live = append(live, id)
			}
		}
		pick := live[rng.Intn(len(live))]
		out = append(out, h.trees[pick][idx[pick]])
		idx[pick]++
	}
	return out
}

type ucViewSet struct {
	name   string
	rows   map[string]ucSplit
	rej    map[string]int
	rejK   map[string]string
	marks  map[string]string
	scopes string
}

func (d *ucDev) snap(h *ucHist, name string) ucViewSet {
	v := ucViewSet{
		name: name, rows: map[string]ucSplit{},
		rej: map[string]int{}, rejK: map[string]string{}, marks: map[string]string{},
		scopes: d.scopes(ucTypeId),
	}
	for _, id := range h.ids {
		v.rows[id] = ucSplitRow(d.rawRow(id), ucLocalLeaves, ucAcctLeaves)
		v.rej[id] = d.rejOf(id)
		v.rejK[id] = d.rejKeys(id)
		v.marks[id] = d.marks(id)
	}
	return v
}

func (d *ucDev) finalMirror(h *ucHist) {
	for _, obj := range ucObjs {
		d.mirror(obj, ucPropA, "acct", h.cv)
	}
}

func (d *ucDev) rebuildAll(h *ucHist) {
	d.resetRej()
	for _, id := range h.ids {
		d.reindex(id)
	}
	d.drain()
}

func (h *ucHist) playLive(t *testing.T, name string, sched []ucStep, rng *rand.Rand) *ucDev {
	d := newUCDev(t, name, nil)
	seen := map[string]bool{}
	for _, c := range sched {
		d.deliver(c)
		seen[c.tree] = true
		if rng.Intn(4) != 0 {
			continue
		}
		obj := ucObjs[rng.Intn(len(ucObjs))]
		if !seen[obj] {
			continue
		}
		if rng.Intn(2) == 0 {
			d.localSet(obj, ucTypeId, ucPropL, "mine-"+strconv.Itoa(rng.Intn(100)))
		} else {
			d.mirror(obj, ucPropA, "acct", h.cv)
		}
	}
	d.drain()
	return d
}

func (h *ucHist) playCold(t *testing.T, name string, objectsFirst bool) *ucDev {
	d := newUCDev(t, name, nil)
	for _, id := range h.ids {
		for _, c := range h.trees[id] {
			d.put(c)
		}
	}
	order := h.ids
	if objectsFirst {
		order = append(append([]string{}, h.ids[1:]...), h.ids[0])
	}
	for _, id := range order {
		d.get(id)
	}
	d.drain()
	return d
}

func (h *ucHist) runViews(t *testing.T) (diffs []string) {
	rng := rand.New(rand.NewSource(h.seed*7919 + 1))
	var views []ucViewSet

	d1 := h.playLive(t, "d1", h.interleave(rng), rng)
	d1.finalMirror(h)
	views = append(views, d1.snap(h, "d1-live"))
	d1.rebuildAll(h)
	d1.finalMirror(h)
	views = append(views, d1.snap(h, "d1-rebuilt"))
	d1.restart()
	d1.resetRej()
	for _, id := range h.ids {
		d1.get(id)
	}
	d1.finalMirror(h)
	rst := d1.snap(h, "d1-restart")

	d2 := h.playLive(t, "d2", h.interleave(rng), rng)
	d2.finalMirror(h)
	views = append(views, d2.snap(h, "d2-live"))
	d2.rebuildAll(h)
	d2.finalMirror(h)
	views = append(views, d2.snap(h, "d2-rebuilt"))

	d3 := h.playCold(t, "d3", false)
	d3.finalMirror(h)
	views = append(views, d3.snap(h, "d3-cold-defs-first"))

	d4 := h.playCold(t, "d4", true)
	d4.finalMirror(h)
	views = append(views, d4.snap(h, "d4-cold-objects-first"))
	d4.rebuildAll(h)
	d4.finalMirror(h)
	views = append(views, d4.snap(h, "d4-rebuilt"))

	base := views[0]
	for _, v := range views[1:] {
		for _, id := range h.ids {
			if v.rows[id].Synced != base.rows[id].Synced {
				diffs = append(diffs, fmt.Sprintf("synced %s %s vs %s", id, base.name, v.name))
			}
			if v.rows[id].Acct != base.rows[id].Acct {
				diffs = append(diffs, fmt.Sprintf("acct %s %s vs %s", id, base.name, v.name))
			}
			if v.rejK[id] != base.rejK[id] {
				diffs = append(diffs, fmt.Sprintf("rej %s %s=[%s] vs %s=[%s]", id, base.name, base.rejK[id], v.name, v.rejK[id]))
			}
			if v.marks[id] != base.marks[id] {
				diffs = append(diffs, fmt.Sprintf("marks %s %s=%s vs %s=%s", id, base.name, base.marks[id], v.name, v.marks[id]))
			}
		}
		if v.scopes != base.scopes {
			diffs = append(diffs, fmt.Sprintf("scopes %s=%s vs %s=%s", base.name, base.scopes, v.name, v.scopes))
		}
	}
	for _, grp := range [][]ucViewSet{{views[0], views[1], rst}, {views[2], views[3]}} {
		for _, v := range grp[1:] {
			for _, id := range h.ids {
				if v.rows[id].LocalVal != grp[0].rows[id].LocalVal {
					diffs = append(diffs, fmt.Sprintf("localval %s %s vs %s", id, grp[0].name, v.name))
				}
			}
		}
	}
	for _, id := range h.ids {
		if rst.rows[id].Synced != base.rows[id].Synced {
			diffs = append(diffs, fmt.Sprintf("synced %s %s vs %s", id, base.name, rst.name))
		}
		if rst.rows[id].Acct != base.rows[id].Acct {
			diffs = append(diffs, fmt.Sprintf("acct %s %s vs %s", id, base.name, rst.name))
		}
	}
	return diffs
}

func TestUnsetConvergence_MultiViewRandomHistories(t *testing.T) {
	from, _ := strconv.ParseInt(os.Getenv("UC_FROM"), 10, 64)
	n, _ := strconv.ParseInt(os.Getenv("UC_N"), 10, 64)
	if n == 0 {
		n = 30
	}
	for _, rawP := range []float64{0.0, 0.35} {
		t.Run(fmt.Sprintf("raw=%.2f", rawP), func(t *testing.T) {
			for seed := from; seed < from+n; seed++ {
				h := ucGen(seed, 8, rawP)
				diffs := h.runViews(t)
				require.Empty(t, diffs, "seed=%d raw=%.2f diffs=%v", seed, rawP, diffs)
			}
		})
	}
}

func TestUnsetConvergence_TwoSegmentArrivalOrderAndRegisteredSkew(t *testing.T) {
	a := &anyenc.Arena{}
	ts := int64(1_700_000_000)
	mk := func(tree, label string, ch crdt.Change) ucStep {
		ts++
		ch.ChangeId = tree + "-" + label
		ch.Timestamp = ts
		return ucStep{tree: tree, label: label, ch: ch}
	}
	typeTree := []ucStep{
		mk(ucTypeId, "type", ucTypeRow(ucTypeId)),
		mk(ucTypeId, "def-ps", ucPropDef(ucPropS, "ps", "")),
		mk(ucTypeId, "def-pl", ucPropDef(ucPropL, "pl", "local")),
		mk(ucTypeId, "def-pa", ucPropDef(ucPropA, "pa", "account")),
	}
	obj := ucObjs[0]
	objTree := []ucStep{
		mk(obj, "create", ucRow(obj, "", true, crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a,
			anytype.TypeId+"."+anytype.FieldType, a.NewString(ucTypeId))})),
		mk(obj, "unset-pa", ucRow(obj, "", false, crdt.Op{Type: crdt.OpUnset, Path: []string{ucTypeId, ucPropA}})),
		mk(obj, "unset-pl", ucRow(obj, "", false, crdt.Op{Type: crdt.OpUnset, Path: []string{ucTypeId, ucPropL}})),
	}
	const carrier = crdt.VersionId("!!!#")

	devA := newUCDev(t, "defs-first", nil)
	for _, c := range append(append([]ucStep{}, typeTree...), objTree...) {
		devA.deliver(c)
	}
	devA.drain()
	devA.localSet(obj, ucTypeId, ucPropL, "mine")
	devA.mirror(obj, ucPropA, "acct", carrier)
	aLive := ucSplitRow(devA.rawRow(obj), ucLocalLeaves, ucAcctLeaves)

	devB := newUCDev(t, "object-first", nil)
	for _, c := range append(append([]ucStep{}, objTree...), typeTree...) {
		devB.deliver(c)
	}
	devB.drain()
	devB.localSet(obj, ucTypeId, ucPropL, "mine")
	devB.mirror(obj, ucPropA, "acct", carrier)
	bLive := ucSplitRow(devB.rawRow(obj), ucLocalLeaves, ucAcctLeaves)

	devB.resetRej()
	devB.reindex(obj)
	devB.drain()
	devB.mirror(obj, ucPropA, "acct", carrier)
	bReb := ucSplitRow(devB.rawRow(obj), ucLocalLeaves, ucAcctLeaves)

	assert.Zero(t, devA.rejOf(obj))
	assert.Zero(t, devB.rejOf(obj))
	assert.Equal(t, aLive.Synced, bLive.Synced, "defs-first and object-first synced rows must match")
	assert.Equal(t, aLive.Acct, bLive.Acct, "defs-first and object-first account values must match")
	assert.Equal(t, bLive.Synced, bReb.Synced, "rebuilt synced row must match live")
	assert.Equal(t, bLive.Acct, bReb.Acct, "rebuilt account value must match live")

	// Registered type declaring pl as local on one build and synced on another converges on inbound 2-segment $unset.
	regHist := []ucStep{
		{tree: obj, label: "create", ch: ucRow(obj, "", true, crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a,
			anytype.TypeId+"."+anytype.FieldType, a.NewString(ucRegType), ucRegType+".ps", a.NewString("s0"))})},
		{tree: obj, label: "unset-pl", ch: ucRow(obj, "", false, crdt.Op{Type: crdt.OpUnset, Path: []string{ucRegType, "pl"}})},
	}
	for i := range regHist {
		regHist[i].ch.ChangeId = fmt.Sprintf("%s-%d-%s", obj, i, regHist[i].label)
		regHist[i].ch.Timestamp = int64(1_700_000_100 + i)
	}
	regDecl := func(plScope handler.Scope) []handler.Type {
		return []handler.Type{{Id: ucRegType, Name: "RegUCT", Properties: []handler.PropertyDecl{
			{Id: "ps", Name: "PS", Kind: handler.PropertyKindString},
			{Id: "pl", Name: "PL", Kind: handler.PropertyKindString, Scope: plScope},
		}}}
	}
	dLocal := newUCDev(t, "pl-local", regDecl(handler.ScopeLocal))
	dSynced := newUCDev(t, "pl-synced", regDecl(handler.ScopeSynced))
	for _, d := range []*ucDev{dLocal, dSynced} {
		for _, c := range regHist {
			d.deliver(c)
		}
		d.drain()
		assert.Zero(t, d.rejOf(obj))
	}
	sLocal := ucSplitRow(dLocal.rawRow(obj), nil, nil)
	sSynced := ucSplitRow(dSynced.rawRow(obj), nil, nil)
	assert.Equal(t, sLocal.Synced, sSynced.Synced)
}

func TestUnsetConvergence_BuiltinDerivedUnsetInCreateAndModify(t *testing.T) {
	for _, prop := range []string{"createdAt", "modifiedBy", "author"} {
		for _, mode := range []string{"path", "multi", "mixed"} {
			a := &anyenc.Arena{}
			obj := ucObjs[0]
			mkOp := func() crdt.Op {
				switch mode {
				case "multi":
					return crdt.Op{Type: crdt.OpUnset, Payload: ucMulti(a, anytype.TypeId+"."+prop, a.NewTrue())}
				case "mixed":
					return crdt.Op{Type: crdt.OpUnset, Payload: ucMulti(a, anytype.TypeId+"."+prop, a.NewTrue(), anytype.TypeId+".icon", a.NewTrue())}
				default:
					return crdt.Op{Type: crdt.OpUnset, Path: []string{anytype.TypeId, prop}}
				}
			}
			ch := ucRow(obj, "", true,
				crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a, anytype.TypeId+"."+anytype.FieldType, a.NewString(ucTypeId), anytype.TypeId+".name", a.NewString("n"))},
				mkOp(),
				crdt.Op{Type: crdt.OpSet, Path: []string{anytype.TypeId, "description"}, Payload: a.NewString("d")},
			)
			ch.ChangeId, ch.Timestamp = obj+"-0-create", 1_700_000_000
			d := newUCDev(t, "derived-"+prop+"-"+mode, nil)
			d.deliver(ucStep{tree: obj, label: "create", ch: ch})
			d.drain()
			row := d.rawRow(obj)
			require.NotNil(t, row)
			assert.Equal(t, obj+"-0-create/op1", d.rejKeys(obj))
			assert.Nil(t, row.Get(crdt.VersionsKey, anytype.TypeId, prop))
			var createIconVer string
			if mode == "mixed" {
				iconVerVal := row.Get(crdt.VersionsKey, anytype.TypeId, "icon")
				require.NotNil(t, iconVerVal)
				createIconVer = iconVerVal.String()
			}
			assert.Equal(t, "n", row.GetString(anytype.TypeId, "name"))
			assert.Equal(t, "d", row.GetString(anytype.TypeId, "description"))

			// Follow-up BeforeModify change also sheds the derived target and preserves valid siblings.
			d.resetRej()
			modCh := ucRow(obj, "", false,
				mkOp(),
				crdt.Op{Type: crdt.OpSet, Path: []string{anytype.TypeId, "description"}, Payload: a.NewString("d2")},
			)
			modCh.ChangeId, modCh.Timestamp = obj+"-1-mod", 1_700_000_001
			d.deliver(ucStep{tree: obj, label: "mod", ch: modCh})
			d.drain()
			modRow := d.rawRow(obj)
			require.NotNil(t, modRow)
			assert.Equal(t, obj+"-1-mod/op0", d.rejKeys(obj))
			assert.Nil(t, modRow.Get(crdt.VersionsKey, anytype.TypeId, prop))
			assert.Equal(t, "d2", modRow.GetString(anytype.TypeId, "description"))
			if mode == "mixed" {
				modIconVerVal := modRow.Get(crdt.VersionsKey, anytype.TypeId, "icon")
				require.NotNil(t, modIconVerVal)
				assert.NotEqual(t, createIconVer, modIconVerVal.String())
			}
		}
	}
}

// Two concurrent changes on an object's collections end in one row whatever order they arrive in.
func TestUnsetConvergence_ClearedCollectionsRowIsOrderIndependent(t *testing.T) {
	a := &anyenc.Arena{}
	obj := ucObjs[0]
	direct := []string{anytype.TypeId, anytype.FieldDirectCollections}
	directKey := anytype.TypeId + "." + anytype.FieldDirectCollections
	arr := func(ids ...string) *anyenc.Value {
		v := a.NewArray()
		for i, id := range ids {
			v.SetArrayItem(i, a.NewString(id))
		}
		return v
	}
	val := func() *anyenc.Value { return a.NewString("x") }
	type namedOp struct {
		name string
		op   crdt.Op
	}
	creates := []namedOp{
		{"value only", crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a, ucTypeId+"."+ucPropS, val())}},
		{"filed, no name", crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a, directKey, arr(ucTypeId), ucTypeId+"."+ucPropS, val())}},
		{"filed and named", crdt.Op{Type: crdt.OpSet, Payload: ucMulti(a, anytype.TypeId+".name", val(), directKey, arr(ucTypeId), ucTypeId+"."+ucPropS, val())}},
	}
	seconds := []namedOp{
		{"$addToSet", crdt.Op{Type: crdt.OpAddToSet, Path: direct, Payload: a.NewString("cB")}},
		{"$pull", crdt.Op{Type: crdt.OpPull, Path: direct, Payload: a.NewString(ucTypeId)}},
		{"$set", crdt.Op{Type: crdt.OpSet, Path: direct, Payload: arr("cB")}},
		{"$unset any.name", crdt.Op{Type: crdt.OpUnset, Path: []string{anytype.TypeId, "name"}}},
	}
	thirds := []namedOp{
		{"$unset", crdt.Op{Type: crdt.OpUnset, Path: direct}},
		{"$pull", crdt.Op{Type: crdt.OpPull, Path: direct, Payload: a.NewString(ucTypeId)}},
	}
	mk := func(id string, upsert bool, op crdt.Op) crdt.Change {
		ch := ucRow(obj, "", upsert, op)
		ch.ChangeId, ch.Timestamp, ch.FormatVersion = id, 1_700_000_100, properties.FormatVersion
		return ch
	}
	ords := make([]string, 3)
	prev := ""
	for i := range ords {
		prev = scriptOrderIds.Next(prev)
		ords[i] = prev
	}
	for _, c := range creates {
		for _, s := range seconds {
			for _, th := range thirds {
				t.Run(fmt.Sprintf("create %s, then %s and %s", c.name, s.name, th.name), func(t *testing.T) {
					changes := []crdt.Change{mk("v1", true, c.op), mk("v2", false, s.op), mk("v3", false, th.op)}
					var rows []string
					for _, order := range [][]int{{0, 1, 2}, {0, 2, 1}} {
						d := newUCDev(t, "d", nil)
						typ, def := ucTypeRow(ucTypeId), ucPropDef(ucPropS, "ps", "")
						typ.ChangeId, def.ChangeId = "t1", "t2"
						d.deliver(ucStep{tree: ucTypeId, ch: typ})
						d.deliver(ucStep{tree: ucTypeId, ch: def})
						for seq, i := range order {
							cpDeliver(t, d.sp, d.st, obj, uint64(seq+1), ords[i], changes[i])
						}
						row := anyencx.Clone(d.rawRow(obj))
						require.NotNil(t, row)
						row.Del(crdt.ApplySeqField)
						row.Del(crdt.AddSeqField)
						canon, err := json.Marshal(row.GoType())
						require.NoError(t, err)
						rows = append(rows, string(canon))
					}
					assert.Equal(t, rows[0], rows[1])
				})
			}
		}
	}
}
