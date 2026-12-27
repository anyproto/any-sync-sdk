package techspace

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/accountvalues"
	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/spaceobjects"
)

// openTimeout bounds an Open or Close that runs on local storage only.
const openTimeout = time.Minute

type openKeys struct{ account, device []byte }

func (k openKeys) AccountKey(context.Context) ([]byte, error) { return k.account, nil }
func (k openKeys) DeviceKey(context.Context) ([]byte, error)  { return k.device, nil }

func openKey(label string) []byte {
	seed := sha256.Sum256([]byte("techspace-open-test/" + label))
	return ed25519.NewKeyFromSeed(seed[:])
}

// openEnv is an offline headless App with its SDK database: the tech
// space stays local-only and no node is reachable.
type openEnv struct {
	ctx context.Context
	app *anysyncx.App
	db  anystore.DB
	// close closes the App, then the database, once; the test's cleanup
	// calls it.
	close func()
}

func newOpenEnv(t *testing.T) *openEnv {
	t.Helper()
	return newOpenEnvIn(t, t.TempDir())
}

// newOpenEnvIn builds the env over the data directory dir.
func newOpenEnvIn(t *testing.T, dir string) *openEnv {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), openTimeout)
	t.Cleanup(cancel)
	db, err := anystore.Open(ctx, filepath.Join(dir, "sdk.db"), nil)
	require.NoError(t, err)
	e := &openEnv{ctx: ctx, db: db}
	e.close = sync.OnceFunc(func() {
		if e.app != nil {
			_ = e.app.Close(context.Background())
		}
		_ = db.Close()
	})
	t.Cleanup(e.close)
	yaml, err := os.ReadFile(filepath.Join("testdata", "offline-nodeconf.yml"))
	require.NoError(t, err)
	off := false
	e.app, err = anysyncx.New(ctx, config.Config{
		Headless: true,
		Storage:  config.Storage{DataDir: dir, Topology: config.StorageShared},
		Network:  config.Network{NodeConfYAML: yaml},
		P2P:      config.P2P{Enabled: &off},
	}, openKeys{account: openKey("account"), device: openKey("device")})
	require.NoError(t, err)
	return e
}

// service returns a tech space service wired as the App's hooks; the
// test's cleanup closes it before the App.
func (e *openEnv) service(t *testing.T) *Service {
	t.Helper()
	tsp := New(e.app, e.db)
	e.app.SetSpaceHooks(tsp)
	t.Cleanup(func() { _ = tsp.Close(context.Background()) })
	return tsp
}

// loaded reports whether the tech space is in the App's cache.
func (e *openEnv) loaded(tsp *Service) bool {
	_, ok := e.app.PeekSpace(tsp.SpaceId())
	return ok
}

// failingHooks routes the tech space to tsp and fails its first loads:
// attach refuses before anything is built, start fails once the real
// attachment has started.
type failingHooks struct {
	tsp    *Service
	attach int
	start  int
}

var (
	errAttachRefused = errors.New("attach refused")
	errStartFailed   = errors.New("start failed")
)

func (h *failingHooks) Admit(ctx context.Context, spaceId string) error {
	return h.tsp.Admit(ctx, spaceId)
}

func (h *failingHooks) Attach(ctx context.Context, sp commonspace.Space) (anysyncx.SpaceAttachment, error) {
	if h.attach > 0 {
		h.attach--
		return nil, errAttachRefused
	}
	att, err := h.tsp.Attach(ctx, sp)
	if err != nil || h.start == 0 {
		return att, err
	}
	h.start--
	return failingStart{att}, nil
}

// failingStart runs the attachment's Start, then fails.
type failingStart struct{ anysyncx.SpaceAttachment }

func (f failingStart) Start(ctx, life context.Context) error {
	if err := f.SpaceAttachment.Start(ctx, life); err != nil {
		return err
	}
	return errStartFailed
}

// An Attach or Start failure fails Open, leaves the tech space out of
// the cache with its store closed, and the next Open serves.
func TestOpen_AttachFailureFailsCleanly(t *testing.T) {
	for _, tc := range []struct {
		name  string
		hooks failingHooks
		want  error
		// built: the failed load built a store before it failed.
		built bool
	}{
		{name: "attach", hooks: failingHooks{attach: 1}, want: errAttachRefused},
		{name: "start", hooks: failingHooks{start: 1}, want: errStartFailed, built: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newOpenEnv(t)
			tsp := e.service(t)
			hooks := tc.hooks
			hooks.tsp = tsp
			e.app.SetSpaceHooks(&hooks)

			require.ErrorIs(t, tsp.Open(e.ctx), tc.want)
			assert.False(t, e.loaded(tsp), "a failed Open leaves the tech space unloaded")
			_, err := tsp.List(e.ctx)
			require.Error(t, err, "a failed Open serves no reads")
			if tc.built {
				require.NotNil(t, tsp.Store())
				_, err = tsp.Store().Get(e.ctx, tsp.IndexObjectId())
				require.ErrorIs(t, err, ocache2.ErrClosed, "the failed load closes its store")
			} else {
				assert.Nil(t, tsp.Store(), "a refused attach builds no store")
			}

			require.NoError(t, tsp.Open(e.ctx))
			assert.True(t, e.loaded(tsp))
			_, err = tsp.Add(e.ctx, SpaceIndexRecord{Id: "space-a"})
			require.NoError(t, err)
			rec, ok, err := tsp.Lookup(e.ctx, "space-a")
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, "space-a", rec.Id)
		})
	}
}

// Close evicts the tech space and closes its store; Open on the same
// App loads it again with what was written before.
func TestOpen_CloseThenOpenAgain(t *testing.T) {
	e := newOpenEnv(t)
	tsp := e.service(t)
	require.NoError(t, tsp.Open(e.ctx))
	indexId := tsp.IndexObjectId()
	require.NotEmpty(t, indexId)
	_, err := tsp.Add(e.ctx, SpaceIndexRecord{Id: "space-a"})
	require.NoError(t, err)
	first := tsp.Store()

	require.NoError(t, tsp.Close(e.ctx))
	assert.False(t, e.loaded(tsp), "Close evicts the tech space")
	_, err = first.Get(e.ctx, indexId)
	require.ErrorIs(t, err, ocache2.ErrClosed, "Close closes the store")
	_, _, err = tsp.Lookup(e.ctx, "space-a")
	require.Error(t, err, "a closed service serves no reads")

	require.NoError(t, tsp.Open(e.ctx))
	assert.True(t, e.loaded(tsp))
	assert.NotSame(t, first, tsp.Store(), "the reload attaches a new store")
	assert.Equal(t, indexId, tsp.IndexObjectId())
	rec, ok, err := tsp.Lookup(e.ctx, "space-a")
	require.NoError(t, err)
	require.True(t, ok, "the row written before Close")
	assert.Equal(t, "space-a", rec.Id)
	_, err = tsp.Add(e.ctx, SpaceIndexRecord{Id: "space-b"})
	require.NoError(t, err)
}

// attachWatcher routes the tech space to tsp and runs after once its
// Attach has returned, before the attachment starts.
type attachWatcher struct {
	tsp   *Service
	after func()
}

func (h *attachWatcher) Admit(ctx context.Context, spaceId string) error {
	return h.tsp.Admit(ctx, spaceId)
}

func (h *attachWatcher) Attach(ctx context.Context, sp commonspace.Space) (anysyncx.SpaceAttachment, error) {
	att, err := h.tsp.Attach(ctx, sp)
	if err == nil {
		h.after()
	}
	return att, err
}

// The attach seeds the apply sequence before the store's background work
// and the first load: when it returns the backfill is flagged on the
// space's row and the generation is minted.
func TestOpen_AttachSeedsTheApplySequence(t *testing.T) {
	e := newOpenEnv(t)
	tsp := e.service(t)
	var (
		backfilled bool
		generation string
		rowErr     error
	)
	e.app.SetSpaceHooks(&attachWatcher{tsp: tsp, after: func() {
		generation = tsp.store.CachedStoreEpoch()
		meta, err := e.db.Collection(e.ctx, crdt.MetaCollectionName)
		if err != nil {
			rowErr = err
			return
		}
		doc, err := meta.FindId(e.ctx, crdt.SpaceMetaKey(tsp.SpaceId()))
		if err != nil {
			rowErr = err
			return
		}
		backfilled = doc.Value().GetBool("asbf")
	}})
	require.NoError(t, tsp.Open(e.ctx))
	require.NoError(t, rowErr)
	assert.True(t, backfilled)
	assert.NotEmpty(t, generation)
}

// The tech space's row lists its index object as a definition rebuild in
// flight. The next Open settles it in the attach, before the attachment
// starts and loads the index object: one another run finished is
// unlisted, one a restart cut is rebuilt.
func TestOpen_ResumesAListedDefinitionRebuild(t *testing.T) {
	for name, cut := range map[string]bool{"finished elsewhere": false, "cut": true} {
		t.Run(name, func(t *testing.T) {
			e := newOpenEnv(t)
			tsp := e.service(t)
			require.NoError(t, tsp.Open(e.ctx))
			indexId := tsp.IndexObjectId()
			_, err := tsp.Add(e.ctx, SpaceIndexRecord{Id: "space-a"})
			require.NoError(t, err)
			require.NoError(t, tsp.Close(e.ctx))
			meta, err := e.db.Collection(e.ctx, crdt.MetaCollectionName)
			require.NoError(t, err)
			require.NoError(t, crdt.AddRebuildingDefinition(e.ctx, meta, tsp.SpaceId(), indexId))
			if cut {
				require.NoError(t, crdt.MarkSnapshotRowsStale(e.ctx, e.db, tsp.SpaceId(), []string{indexId}))
			}

			var (
				listed    []string
				listedErr error
			)
			e.app.SetSpaceHooks(&attachWatcher{tsp: tsp, after: func() {
				listed, listedErr = crdt.LoadRebuildingDefinitions(e.ctx, meta, tsp.SpaceId())
			}})
			require.NoError(t, tsp.Open(e.ctx))
			require.NoError(t, listedErr)
			assert.Empty(t, listed, "settled when the attach returned")
			_, ok, err := tsp.Lookup(e.ctx, "space-a")
			require.NoError(t, err)
			assert.True(t, ok)
		})
	}
}

// The tech space's attachment serves the tree registry once Open has
// run, and its hooks admit the tech space alone.
func TestOpen_AttachmentServesTheRegistry(t *testing.T) {
	e := newOpenEnv(t)
	tsp := e.service(t)
	require.NoError(t, tsp.Open(e.ctx))
	indexId := tsp.IndexObjectId()

	require.NoError(t, tsp.Admit(e.ctx, tsp.SpaceId()))
	require.ErrorIs(t, tsp.Admit(e.ctx, "other-space"), ErrSpaceRegistryUnknown)

	h, err := e.app.GetSpace(e.ctx, tsp.SpaceId())
	require.NoError(t, err)
	att := h.Attachment()
	require.NotNil(t, att)

	tree, err := att.GetTree(e.ctx, indexId)
	require.NoError(t, err)
	assert.Equal(t, indexId, tree.Id())
	has, err := att.HasTree(e.ctx, indexId)
	require.NoError(t, err)
	assert.True(t, has)
	has, err = att.HasTree(e.ctx, "missing-tree")
	require.NoError(t, err)
	assert.False(t, has)
	require.NoError(t, att.MarkTreeDeleted(e.ctx, indexId), "drops the cached index object")
	require.ErrorContains(t, att.DeleteTree(e.ctx, indexId), "refusing to delete the index tree")
	assert.True(t, att.ShouldPullTree(e.ctx, "any-tree", nil, nil))
	assert.Nil(t, att.PullFirst(e.ctx))
	assert.Nil(t, att.PullFirstTypes())

	_, err = tsp.Add(e.ctx, SpaceIndexRecord{Id: "space-a"})
	require.NoError(t, err, "the index object reloads after the drop")
}

// TestAdmit_RefusesEveryIdBeforeOpen checks that a Service whose tech
// space has no id yet admits no space, the empty id included.
func TestAdmit_RefusesEveryIdBeforeOpen(t *testing.T) {
	tsp := New(nil, nil)
	require.Empty(t, tsp.SpaceId())
	assert.ErrorIs(t, tsp.Admit(context.Background(), ""), ErrSpaceRegistryUnknown)
	assert.ErrorIs(t, tsp.Admit(context.Background(), "space-a"), ErrSpaceRegistryUnknown)
}

// routelessHooks admits every space and attaches nothing.
type routelessHooks struct{}

func (routelessHooks) Admit(context.Context, string) error { return nil }

func (routelessHooks) Attach(context.Context, commonspace.Space) (anysyncx.SpaceAttachment, error) {
	return nil, nil
}

// Open over hooks that do not route the tech space to the service fails
// and leaves nothing loaded: an Open over the right hooks then serves.
func TestOpen_HooksWithoutTechAttachment(t *testing.T) {
	e := newOpenEnv(t)
	tsp := New(e.app, e.db)
	t.Cleanup(func() { _ = tsp.Close(context.Background()) })
	e.app.SetSpaceHooks(routelessHooks{})

	require.ErrorContains(t, tsp.Open(e.ctx), "techspace: space hooks do not attach the tech space")
	assert.False(t, e.loaded(tsp), "a refused Open leaves the tech space unloaded")

	e.app.SetSpaceHooks(tsp)
	require.NoError(t, tsp.Open(e.ctx), "an Open over the right hooks loads the tech space again")
}

func TestDropAccountValues_SkipsUnmaterializedCarrier(t *testing.T) {
	e := newOpenEnv(t)
	tsp := e.service(t)
	require.NoError(t, tsp.Open(e.ctx))

	const targetSpace = "unloaded-space.1"
	carrierId, err := tsp.store.DeriveId(e.ctx, spaceobjects.DeriveOpts{
		ChangePayload: []byte(accountvalues.DeriveSeed(targetSpace)),
	})
	require.NoError(t, err)

	// Dropping a space whose carrier was never derived must not materialize one.
	require.NoError(t, tsp.DropAccountValues(e.ctx, targetSpace))
	entry, err := tsp.store.TreeEntry(e.ctx, carrierId)
	require.NoError(t, err)
	assert.False(t, entry.Present, "DropAccountValues must not derive a missing carrier")

	// Once materialized, DropAccountValues deletes the carrier tree.
	arena := &anyenc.Arena{}
	_, err = tsp.WriteAccountValues(e.ctx, targetSpace, crdt.RecordChange{
		Id:     "obj1/properties/k",
		Upsert: true,
		Ops:    []crdt.Op{{Type: crdt.OpSet, Path: []string{"v"}, Payload: arena.NewString("val")}},
	})
	require.NoError(t, err)
	entry, err = tsp.store.TreeEntry(e.ctx, carrierId)
	require.NoError(t, err)
	require.True(t, entry.Present)
	require.False(t, entry.Deleted)

	require.NoError(t, tsp.DropAccountValues(e.ctx, targetSpace))
	tsp.avMu.Lock()
	_, stillCached := tsp.avIds[targetSpace]
	tsp.avMu.Unlock()
	assert.False(t, stillCached, "DropAccountValues must evict cached carrier id")
	assert.Nil(t, tsp.store.PeekLoaded(carrierId), "DropAccountValues must drop the materialized carrier object")

	// Retrying DropAccountValues after dropping a materialized carrier must stay idempotent.
	require.NoError(t, tsp.DropAccountValues(e.ctx, targetSpace))
}

func TestRemoveSpaceFromIdentities_PropagatesError(t *testing.T) {
	e := newOpenEnv(t)
	tsp := e.service(t)
	require.NoError(t, tsp.Open(e.ctx))

	const targetSpace = "sp-ident.1"
	require.NoError(t, tsp.AddIdentitySpace(e.ctx, "alice", targetSpace))

	// A ReadTx lets ListIdentities read alice's sighting while forcing
	// RemoveIdentitySpace's LocalSet write to fail.
	rtx, err := e.db.ReadTx(e.ctx)
	require.NoError(t, err)
	defer func() { _ = rtx.Commit() }()
	err = tsp.RemoveSpaceFromIdentities(rtx.Context(), targetSpace)
	require.NoError(t, rtx.Commit())
	require.Error(t, err, "RemoveSpaceFromIdentities must propagate RemoveIdentitySpace errors")
}
