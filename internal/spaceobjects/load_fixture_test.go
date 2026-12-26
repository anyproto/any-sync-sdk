package spaceobjects

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/history"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/schema"
)

// Load-scenario fixture: a real any-sync app with one local-only derived
// space, and stores over sdk databases of their own. No node is reachable.

const (
	ltDataset     = "lt_notes"
	ltDataVersion = "lt-notes-v1"
	ltText        = "text"
	ltPin         = "pin"
	ltSpaceType   = "loadtest.space"
	ltChangeType  = "loadtest.object"
)

// ltRecords are the records history writes cycle over.
var ltRecords = []string{"r0", "r1", "r2"}

// ltProbe counts synced applies per change id, samples each, and cancels
// the load at the stopAfter-th.
type ltProbe struct {
	mu        sync.Mutex
	applies   map[string]int
	total     int
	unsigned  int // applies without the change's author or parents
	stopAfter int
	cancel    context.CancelFunc
	sample    func()
}

func (p *ltProbe) note(ch *crdt.Change) {
	if ch == nil || !ch.IsSynced() || ch.ChangeId == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.applies[ch.ChangeId]++
	p.total++
	if ch.Creator == "" || len(ch.PrevIds) == 0 {
		p.unsigned++
	}
	if p.sample != nil {
		p.sample()
	}
	if p.stopAfter > 0 && p.total == p.stopAfter && p.cancel != nil {
		p.cancel()
	}
}

// reset clears the counts; stopAfter > 0 arms cancel.
func (p *ltProbe) reset(stopAfter int, cancel context.CancelFunc) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.applies = map[string]int{}
	p.total, p.unsigned = 0, 0
	p.stopAfter = stopAfter
	p.cancel = cancel
}

func (p *ltProbe) snapshot() (applies map[string]int, total int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	applies = make(map[string]int, len(p.applies))
	for k, v := range p.applies {
		applies[k] = v
	}
	return applies, p.total
}

// sampleRebuilding records st.Rebuilding(objectId) at every apply; the
// returned func reads the samples.
func (p *ltProbe) sampleRebuilding(st *Store, objectId string) func() []bool {
	var seen []bool
	p.mu.Lock()
	p.sample = func() { seen = append(seen, st.Rebuilding(objectId)) }
	p.mu.Unlock()
	return func() []bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return append([]bool(nil), seen...)
	}
}

// ltHandler reports every synced record apply to the probe.
type ltHandler struct {
	crdt.DefaultHandler
	probe *ltProbe
}

func (h ltHandler) BeforeCreate(ctx *crdt.ChangeCtx, _ *crdt.RecordChange, _ *crdt.Sink) error {
	h.probe.note(ctx.Change)
	return nil
}

func (h ltHandler) BeforeModify(ctx *crdt.ChangeCtx, _ *crdt.RecordChange, _ *crdt.Op, _ *crdt.Sink) error {
	h.probe.note(ctx.Change)
	return nil
}

// ltTypes is one read-tracked dataset (seeded at first sight, own changes
// tracked) with a synced and a local field, at the given handler version.
func ltTypes(version int, probe *ltProbe) []handler.Type {
	return []handler.Type{{
		Id:   "loadtest-type",
		Name: "LoadTest",
		Datasets: []handler.Dataset{{
			Name:           ltDataset,
			DataVersion:    ltDataVersion,
			HandlerVersion: version,
			Handler:        ltHandler{probe: probe},
			Schema: schema.Dataset{Fields: []schema.Field{
				{Id: ltText, Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeSynced},
				{Id: ltPin, Schema: schema.Leaf(schema.KindNumber), Scope: schema.ScopeLocal},
			}},
			ReadTracking: &handler.ReadTracking{
				Seed: handler.ReadSeedAtFirstSight,
				Classify: func(_ *crdt.ChangeCtx, _ *crdt.RecordChange) crdt.ReadClassification {
					return crdt.ReadClassification{Track: true, TrackSelfAuthored: true, Tags: []string{"note"}}
				},
			},
		}},
	}}
}

type ltKeys struct{ account, device []byte }

func (k ltKeys) AccountKey(context.Context) ([]byte, error) { return k.account, nil }
func (k ltKeys) DeviceKey(context.Context) ([]byte, error)  { return k.device, nil }

func ltKey(label string) []byte {
	seed := sha256.Sum256([]byte("spaceobjects-load-test/" + label))
	return ed25519.NewKeyFromSeed(seed[:])
}

// loadEnv is one device of the test account: an app and its derived space.
type loadEnv struct {
	ctx      context.Context
	dir      string
	device   string
	app      *anysyncx.App
	closeApp func()
	spaceId  string
	signKey  crypto.PrivKey
	probe    *ltProbe
	// modules are registered with every store the device opens.
	modules []handler.Module
	// wrapDB, when set, wraps the database a store is opened over.
	wrapDB func(anystore.DB) anystore.DB
}

func newLoadEnv(t *testing.T, device string) *loadEnv {
	t.Helper()
	return openLoadEnv(t, t.TempDir(), device)
}

// openLoadEnv starts the device's app over dir.
func openLoadEnv(t *testing.T, dir, device string) *loadEnv {
	t.Helper()
	ctx := context.Background()
	yaml, err := os.ReadFile(filepath.Join("testdata", "offline-nodeconf.yml"))
	require.NoError(t, err)
	off := false
	cfg := config.Config{
		Storage: config.Storage{DataDir: dir, Topology: config.StorageShared},
		Network: config.Network{NodeConfYAML: yaml},
		P2P:     config.P2P{Enabled: &off},
	}
	app, err := anysyncx.New(ctx, cfg, ltKeys{account: ltKey("account"), device: ltKey("device/" + device)})
	require.NoError(t, err)
	var once sync.Once
	closeApp := func() { once.Do(func() { _ = app.Close(context.Background()) }) }
	t.Cleanup(closeApp)

	signKey := app.AccountKeys().SignKey
	payload := spacepayloads.SpaceDerivePayload{
		SigningKey:       signKey,
		MasterKey:        signKey,
		SpaceType:        ltSpaceType,
		FileProtoVersion: spacesyncproto.SpaceFileProtoVersion_SpaceFileProtoVersionV2,
	}
	spaceId, err := app.SpaceService().DeriveId(ctx, payload)
	require.NoError(t, err)
	app.MarkSpaceLocalOnly(spaceId)
	if !app.SpaceExists(spaceId) {
		_, err = app.SpaceService().DeriveSpace(ctx, payload)
		require.NoError(t, err)
	}
	probe := &ltProbe{applies: map[string]int{}}
	return &loadEnv{ctx: ctx, dir: dir, device: device, app: app, closeApp: closeApp, spaceId: spaceId, signKey: signKey, probe: probe}
}

// loadSession is one process lifetime of a store over one sdk database.
type loadSession struct {
	t     *testing.T
	env   *loadEnv
	db    anystore.DB
	st    *Store
	close func()
}

// open starts a store over the named database at the given handler version.
func (e *loadEnv) open(t *testing.T, name string, version int) *loadSession {
	t.Helper()
	return e.openTypes(t, name, ltTypes(version, e.probe))
}

// openTypes starts a store over the named database with the given types.
func (e *loadEnv) openTypes(t *testing.T, name string, types []handler.Type) *loadSession {
	t.Helper()
	db, err := anystore.Open(e.ctx, filepath.Join(e.dir, name+".db"), nil)
	require.NoError(t, err)
	storeDB := db
	if e.wrapDB != nil {
		storeDB = e.wrapDB(db)
	}
	st := NewStore(StoreConfig{
		Space: e.space(t), DB: storeDB, SignKey: e.signKey, SpaceId: e.spaceId,
		Alloc: object.NewVersionAllocator(""), ExtTypes: types, Modules: e.modules,
	})
	require.NoError(t, st.EnsureApplySeq(e.ctx))
	var once sync.Once
	s := &loadSession{t: t, env: e, db: db, st: st}
	s.close = func() {
		once.Do(func() {
			_ = st.Close()
			_ = db.Close()
		})
	}
	t.Cleanup(s.close)
	return s
}

// get loads the object with the probe counts cleared.
func (s *loadSession) get(objectId string) *object.Object {
	s.t.Helper()
	s.env.probe.reset(0, nil)
	obj, err := s.st.Get(s.env.ctx, objectId)
	require.NoError(s.t, err)
	return obj
}

// write stores one synced change setting record's text.
func (s *loadSession) write(obj *object.Object, record, text string) string {
	s.t.Helper()
	a := &anyenc.Arena{}
	res, err := obj.LocalWrite(s.env.ctx, crdt.Change{
		Dataset:     ltDataset,
		DataVersion: ltDataVersion,
		Records: []crdt.RecordChange{{Id: record, Upsert: true, Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{ltText}, Payload: a.NewString(text)},
		}}},
	})
	require.NoError(s.t, err)
	require.Empty(s.t, res.Rejections)
	return res.ChangeId
}

// pin sets record's local field.
func (s *loadSession) pin(obj *object.Object, record string, v int) {
	s.t.Helper()
	a := &anyenc.Arena{}
	res, err := obj.LocalSet(s.env.ctx, crdt.Change{
		Dataset:     ltDataset,
		DataVersion: ltDataVersion,
		Records: []crdt.RecordChange{{Id: record, Ops: []crdt.Op{
			{Type: crdt.OpSet, Path: []string{ltPin}, Payload: a.NewNumberInt(v)},
		}}},
	})
	require.NoError(s.t, err)
	require.Empty(s.t, res.Rejections)
}

// createWithHistory creates an object carrying n synced changes.
func (s *loadSession) createWithHistory(n int) (objectId string, changeIds []string) {
	s.t.Helper()
	obj, err := s.st.Create(s.env.ctx, CreateOpts{ChangeType: ltChangeType})
	require.NoError(s.t, err)
	return obj.Id(), s.appendHistory(obj, 0, n)
}

// appendHistory stores n synced changes, values numbered from first.
func (s *loadSession) appendHistory(obj *object.Object, first, n int) []string {
	s.t.Helper()
	ids := make([]string, 0, n)
	for i := first; i < first+n; i++ {
		ids = append(ids, s.write(obj, ltRecords[i%len(ltRecords)], fmt.Sprintf("v%d", i)))
	}
	return ids
}

// ltState is what loads left on disk for one object.
type ltState struct {
	rows          map[string]string // record id → raw row
	addSeq        uint64            // _meta watermark
	versions      map[string]int    // _meta handler versions
	pendingLeaves bool              // _meta holds an unfinished rebuild's leaves
	historyRows   int               // rows of the per-object history collection
	historyColl   bool              // the per-object history collection exists
	stale         bool              // the history index marks the object stale
}

func (s *loadSession) state(objectId string) ltState {
	s.t.Helper()
	ctx := s.env.ctx
	out := ltState{rows: map[string]string{}}
	if coll, err := s.db.OpenCollection(ctx, objectId+"_"+ltDataset); err == nil {
		for _, v := range s.docs(coll) {
			out.rows[v.GetString("id")] = string(v.MarshalTo(nil))
		}
	} else {
		require.ErrorIs(s.t, err, anystore.ErrCollectionNotFound)
	}
	if meta, err := s.db.OpenCollection(ctx, crdt.MetaCollectionName); err == nil {
		row, _, err := crdt.ReadMetaRow(ctx, meta, objectId)
		require.NoError(s.t, err)
		out.addSeq, out.versions = row.MaxAddSeq, row.HandlerVersions
		out.pendingLeaves = row.ReindexPending
	}
	if coll, err := s.db.OpenCollection(ctx, objectId+history.HistoryCollectionSuffix); err == nil {
		out.historyColl = true
		out.historyRows, err = coll.Count(ctx)
		require.NoError(s.t, err)
	} else {
		require.ErrorIs(s.t, err, anystore.ErrCollectionNotFound)
	}
	if meta, err := s.db.OpenCollection(ctx, history.HistoryMetaCollection); err == nil {
		if doc, err := meta.FindId(ctx, objectId); err == nil {
			out.stale = doc.Value().GetBool("stale")
		}
	}
	return out
}

// docs reads every document of coll.
func (s *loadSession) docs(coll anystore.Collection) []*anyenc.Value {
	s.t.Helper()
	iter, err := coll.Find(query.All{}).Iter(s.env.ctx)
	require.NoError(s.t, err)
	var out []*anyenc.Value
	for iter.Next() {
		doc, err := iter.Doc()
		require.NoError(s.t, err)
		v, err := anyenc.Parse(doc.Value().MarshalTo(nil))
		require.NoError(s.t, err)
		out = append(out, v)
	}
	require.NoError(s.t, errors.Join(iter.Err(), iter.Close()))
	return out
}

// historyChangeIds lists the change ids of the per-object history rows, sorted.
func (s *loadSession) historyChangeIds(objectId string) []string {
	s.t.Helper()
	coll, err := s.db.OpenCollection(s.env.ctx, objectId+history.HistoryCollectionSuffix)
	if errors.Is(err, anystore.ErrCollectionNotFound) {
		return nil
	}
	require.NoError(s.t, err)
	var out []string
	for _, v := range s.docs(coll) {
		out = append(out, v.GetString("c"))
	}
	slices.Sort(out)
	return out
}

// readState is the object's seeded bit and its unread change ids, sorted.
func (s *loadSession) readState(objectId string) (seeded bool, unread []string) {
	s.t.Helper()
	rs := s.st.ReadState()
	require.NotNil(s.t, rs)
	seeded, err := rs.Seeded(s.env.ctx, objectId)
	require.NoError(s.t, err)
	entries, _, err := rs.UnreadEntries(s.env.ctx, objectId)
	require.NoError(s.t, err)
	for _, e := range entries {
		unread = append(unread, e.ChangeId)
	}
	slices.Sort(unread)
	return seeded, unread
}

// ltNormalize drops the apply stamp and the given fields (with their
// versions) so rows of different databases compare.
func ltNormalize(t *testing.T, rows map[string]string, drop ...string) map[string]string {
	t.Helper()
	out := make(map[string]string, len(rows))
	for id, raw := range rows {
		v, err := anyenc.Parse([]byte(raw))
		require.NoError(t, err)
		v.Del(crdt.ApplySeqField)
		for _, k := range drop {
			v.Del(k)
			if ver := v.Get(crdt.VersionsKey); ver != nil && ver.Type() == anyenc.TypeObject {
				ver.Del(k)
			}
		}
		out[id] = string(v.MarshalTo(nil))
	}
	return out
}

// ltTexts maps record id to its synced text.
func ltTexts(t *testing.T, rows map[string]string) map[string]string {
	t.Helper()
	out := make(map[string]string, len(rows))
	for id, raw := range rows {
		v, err := anyenc.Parse([]byte(raw))
		require.NoError(t, err)
		out[id] = v.GetString(ltText)
	}
	return out
}

// ltPinOf is record's local field, -1 when absent.
func ltPinOf(t *testing.T, rows map[string]string, record string) int {
	t.Helper()
	raw, ok := rows[record]
	require.True(t, ok, "record %s present", record)
	v, err := anyenc.Parse([]byte(raw))
	require.NoError(t, err)
	if v.Get(ltPin) == nil {
		return -1
	}
	return v.GetInt(ltPin)
}

// space is the device's loaded space.
func (e *loadEnv) space(t *testing.T) commonspace.Space {
	t.Helper()
	handle, err := e.app.GetSpace(e.ctx, e.spaceId)
	require.NoError(t, err)
	return handle.Inner()
}

func (e *loadEnv) treeStorage(t *testing.T, objectId string) objecttree.Storage {
	t.Helper()
	ts, err := e.space(t).Storage().TreeStorage(e.ctx, objectId)
	require.NoError(t, err)
	return ts
}

// addSeqs is the stored AddSeq of every change of the object's tree, root included.
func (e *loadEnv) addSeqs(t *testing.T, objectId string) map[string]uint64 {
	t.Helper()
	out := map[string]uint64{}
	err := e.treeStorage(t, objectId).GetAfterOrder(e.ctx, "", func(_ context.Context, sc objecttree.StorageChange) (bool, error) {
		out[sc.Id] = sc.AddSeq
		return true, nil
	})
	require.NoError(t, err)
	return out
}

// treePayload is the object's whole stored tree as a creation payload.
func (e *loadEnv) treePayload(t *testing.T, objectId string) treestorage.TreeStorageCreatePayload {
	t.Helper()
	ts := e.treeStorage(t, objectId)
	root, err := ts.Root(e.ctx)
	require.NoError(t, err)
	heads, err := ts.Heads(e.ctx)
	require.NoError(t, err)
	payload := treestorage.TreeStorageCreatePayload{
		RootRawChange: &treechangeproto.RawTreeChangeWithId{RawChange: root.RawChange, Id: root.Id},
		Heads:         heads,
	}
	err = ts.GetAfterOrder(e.ctx, "", func(_ context.Context, sc objecttree.StorageChange) (bool, error) {
		if sc.Id != root.Id {
			// The iterator reuses its buffers.
			raw := append([]byte(nil), sc.RawChange...)
			payload.Changes = append(payload.Changes, &treechangeproto.RawTreeChangeWithId{RawChange: raw, Id: sc.Id})
		}
		return true, nil
	})
	require.NoError(t, err)
	return payload
}

// deliver adds raw changes to the object's tree as sync does; the tree
// listener replays them.
func (e *loadEnv) deliver(t *testing.T, obj *object.Object, payload treestorage.TreeStorageCreatePayload) {
	t.Helper()
	tree := obj.Tree()
	tree.Lock()
	defer tree.Unlock()
	_, err := tree.AddRawChanges(e.ctx, objecttree.RawChangesPayload{NewHeads: payload.Heads, RawChanges: payload.Changes})
	require.NoError(t, err)
}

// ltSetup is the state a rebuild test starts from.
type ltSetup struct {
	objectId  string
	changeIds []string // write order
	head      uint64   // watermark once every change applied
	unread    []string // tracked unread, sorted
}

// ltRebuildSetup leaves each named database at handler version 1 with 12
// changes first-restored, 3 more applied incrementally (tracked unread),
// and r0, r2 pinned.
func ltRebuildSetup(t *testing.T, env *loadEnv, dbs ...string) ltSetup {
	t.Helper()
	w := env.open(t, "writer", 1)
	objectId, ids := w.createWithHistory(12)
	w.close()
	for _, name := range dbs {
		s := env.open(t, name, 1)
		s.get(objectId)
		s.close()
	}
	w = env.open(t, "writer", 1)
	obj := w.get(objectId)
	more := w.appendHistory(obj, 12, 3)
	out := ltSetup{objectId: objectId, changeIds: append(ids, more...), head: obj.Controller().MaxAddSeq()}
	w.close()
	out.unread = slices.Clone(more)
	slices.Sort(out.unread)
	for _, name := range dbs {
		s := env.open(t, name, 1)
		obj := s.get(objectId)
		s.pin(obj, "r0", 7)
		s.pin(obj, "r2", 9)
		_, unread := s.readState(objectId)
		require.Equal(t, out.unread, unread)
		s.close()
	}
	return out
}

// dump is every document of the database by collection, decoded from JSON.
func (s *loadSession) dump() map[string][]map[string]any {
	s.t.Helper()
	names, err := s.db.GetCollectionNames(s.env.ctx)
	require.NoError(s.t, err)
	out := make(map[string][]map[string]any, len(names))
	for _, name := range names {
		coll, err := s.db.OpenCollection(s.env.ctx, name)
		require.NoError(s.t, err)
		out[name] = []map[string]any{}
		for _, v := range s.docs(coll) {
			var doc map[string]any
			require.NoError(s.t, json.Unmarshal([]byte(v.String()), &doc), "%s: %s", name, v.String())
			out[name] = append(out[name], doc)
		}
	}
	return out
}

// dumpDB is dump of the named database, read with no store over it.
func (e *loadEnv) dumpDB(t *testing.T, name string) map[string][]map[string]any {
	t.Helper()
	db, err := anystore.Open(e.ctx, filepath.Join(e.dir, name+".db"), nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	return (&loadSession{t: t, env: e, db: db}).dump()
}

// ltGroup is an object on device b whose history arrived in one batch.
type ltGroup struct {
	env       *loadEnv // device b
	objectId  string
	changeIds []string // write order
	addSeq    uint64   // the batch's AddSeq, shared by every change
}

// ltGroupRecord is the record the i-th batch change creates.
func ltGroupRecord(i int) string { return fmt.Sprintf("g%d", i) }

// ltGroupSetup writes n changes on device a, each creating its own record,
// delivers them to device b in one batch, and first-restores each named
// database on b at handler version 1.
func ltGroupSetup(t *testing.T, n int, dbs ...string) ltGroup {
	t.Helper()
	a := newLoadEnv(t, "a")
	w := a.open(t, "writer", 1)
	obj, err := w.st.Create(a.ctx, CreateOpts{ChangeType: ltChangeType})
	require.NoError(t, err)
	g := ltGroup{objectId: obj.Id()}
	for i := 0; i < n; i++ {
		g.changeIds = append(g.changeIds, w.write(obj, ltGroupRecord(i), fmt.Sprintf("v%d", i)))
	}
	w.close()
	payload := a.treePayload(t, g.objectId)
	a.closeApp()

	g.env = newLoadEnv(t, "b")
	r := g.env.open(t, "receiver", 1)
	received, err := r.st.PutTreeFromPayload(g.env.ctx, payload)
	require.NoError(t, err)
	g.env.deliver(t, received, payload)
	r.close()

	seqs := g.env.addSeqs(t, g.objectId)
	require.Len(t, seqs, n+1)
	g.addSeq = seqs[g.changeIds[0]]
	for _, id := range g.changeIds {
		require.Equal(t, g.addSeq, seqs[id], "one AddSeq for the whole batch")
	}
	require.Less(t, seqs[g.objectId], g.addSeq)
	for _, name := range dbs {
		s := g.env.open(t, name, 1)
		s.get(g.objectId)
		applies, _ := g.env.probe.snapshot()
		require.Len(t, applies, n)
		s.close()
	}
	return g
}

// ltKillEnv hands a killed load's settings to the child process.
const ltKillEnv = "SPACEOBJECTS_LOAD_KILL"

// ltKill is a load the child process dies inside.
type ltKill struct {
	Dir, Device, DB, ObjectId string
	Version                   int // handler version
	At                        int // synced apply the process dies inside, before its commit
}

// killedLoad runs k in a child process over e's data directory, with e's
// app closed, and returns the device reopened.
func (e *loadEnv) killedLoad(t *testing.T, k ltKill) *loadEnv {
	t.Helper()
	k.Dir, k.Device = e.dir, e.device
	spec, err := json.Marshal(k)
	require.NoError(t, err)
	e.closeApp()
	cmd := exec.Command(os.Args[0], "-test.run=^TestLoad_KillHelper$", "-test.count=1")
	cmd.Env = append(os.Environ(), ltKillEnv+"="+string(spec))
	out, err := cmd.CombinedOutput()
	if runtime.GOOS == "windows" {
		require.Error(t, err, "child output:\n%s", out)
	} else {
		require.EqualError(t, err, "signal: killed", "child output:\n%s", out)
	}
	return openLoadEnv(t, e.dir, e.device)
}

// ltSelfKill ends the process as SIGKILL does: no commit, deferred call or Close runs.
func ltSelfKill() {
	if p, err := os.FindProcess(os.Getpid()); err == nil {
		_ = p.Kill()
	}
	os.Exit(3)
}

// TestLoad_KillHelper is the child process of killedLoad.
func TestLoad_KillHelper(t *testing.T) {
	spec := os.Getenv(ltKillEnv)
	if spec == "" {
		t.Skip("runs only as the child process of a killed load")
	}
	var k ltKill
	require.NoError(t, json.Unmarshal([]byte(spec), &k))
	env := openLoadEnv(t, k.Dir, k.Device)
	s := env.open(t, k.DB, k.Version)
	env.probe.reset(k.At, ltSelfKill)
	_, err := s.st.Get(env.ctx, k.ObjectId)
	t.Fatalf("the load ended before apply %d: %v", k.At, err)
}
