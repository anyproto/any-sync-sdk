package spaceobjects

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/object"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync/app/ocache2"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/synctree/updatelistener"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func payloadStore(t *testing.T, load func(in loadInput) error) (*Store, *object.Object) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, t.TempDir()+"/test.db", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
	t.Cleanup(func() { _ = store.Close() })
	ctrl, err := crdt.NewController(ctx, "obj", db, crdt.HandlerReg{Name: "blocks", Handler: &crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}})
	require.NoError(t, err)
	obj, err := object.New(object.Config{SpaceId: "spaceA", Controller: ctrl},
		func(updatelistener.UpdateListener) (objecttree.ObjectTree, error) {
			return &closableStubTree{stubTree{id: "obj"}}, nil
		})
	require.NoError(t, err)
	_ = store.cache.Close(context.Background())
	store.cache = ocache2.New(func(_ context.Context, _ string, in loadInput) (*object.Object, error) {
		if err := load(in); err != nil {
			return nil, err
		}
		return obj, nil
	}, ocache2.Options{})
	return store, obj
}

// scriptedLoad is one object load: foreign runs it with another caller's
// payload; err is its outcome.
type scriptedLoad struct {
	foreign bool
	err     error
}

var (
	errForeign = errors.New("foreign load failed")
	errOwn     = errors.New("own load failed")
)

func TestGetWithPayload(t *testing.T) {
	ctx := context.Background()
	foreignFail := scriptedLoad{foreign: true, err: errForeign}
	repeat := func(l scriptedLoad, n int) []scriptedLoad {
		out := make([]scriptedLoad, n)
		for i := range out {
			out[i] = l
		}
		return out
	}
	cases := []struct {
		name      string
		loads     []scriptedLoad // in order; a load past the end is the caller's own and succeeds
		wantLoads int
		wantErr   error
	}{
		{name: "the caller's own load", wantLoads: 1},
		{name: "a foreign load's success is the caller's result", loads: []scriptedLoad{{foreign: true}}, wantLoads: 1},
		{name: "a foreign load's failure is not the caller's, so Get runs again", loads: []scriptedLoad{foreignFail}, wantLoads: 2},
		{name: "the caller's own failure is returned", loads: []scriptedLoad{{err: errOwn}}, wantLoads: 1, wantErr: errOwn},
		{name: "the own failure after a foreign one is the one returned", loads: []scriptedLoad{foreignFail, {err: errOwn}}, wantLoads: 2, wantErr: errOwn},
		{name: "Get runs again a bounded number of times", loads: repeat(foreignFail, maxForeignRetries+2), wantLoads: 1 + maxForeignRetries, wantErr: errForeign},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			loads := 0
			store, want := payloadStore(t, func(in loadInput) error {
				loads++
				assert.NotNil(t, in.payload)
				var l scriptedLoad
				if loads <= len(tc.loads) {
					l = tc.loads[loads-1]
				}
				if l.err == nil {
					return nil
				}
				if l.foreign {
					in.payload = &treestorage.TreeStorageCreatePayload{}
				}
				return &payloadLoadError{error: l.err, payload: in.payload}
			})
			got, err := store.getWithPayload(ctx, "obj", &treestorage.TreeStorageCreatePayload{})
			require.Equal(t, tc.wantLoads, loads)
			if tc.wantErr != nil {
				require.Equal(t, tc.wantErr, err)
				return
			}
			require.NoError(t, err)
			require.Same(t, want, got)
		})
	}
}

// A caller whose own load Drop revoked joins a load that ran without its
// payload: that load's failure is not the caller's outcome.
func TestGetWithPayload_ForeignLoadAfterRevokedOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &Store{}
		foreignRan := false
		st.cache = ocache2.New(func(ctx context.Context, id string, in loadInput) (*object.Object, error) {
			if in.payload == nil {
				foreignRan = true
				synctest.Wait() // the payload caller has joined
				return nil, errForeign
			}
			obj, err := st.load(ctx, id, in)
			if !foreignRan {
				<-ctx.Done()
			}
			return obj, err
		}, ocache2.Options{})

		own := make(chan error, 1)
		go func() {
			_, err := st.getWithPayload(t.Context(), "obj", &treestorage.TreeStorageCreatePayload{})
			own <- err
		}()
		// Both callers race for the key Drop frees; a Get that lost joins
		// the next payload load and leaves it at the timeout.
		for !foreignRan {
			synctest.Wait()
			st.Drop("obj")
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			_, err := st.Get(ctx, "obj")
			cancel()
			require.Error(t, err)
		}
		require.Equal(t, errNoSpace, <-own)
	})
}

// A ctx cancelled while a foreign load fails ends the loop with the
// ctx's error.
func TestGetWithPayload_CancelledCtx(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	loads := 0
	store, _ := payloadStore(t, func(loadInput) error {
		loads++
		cancel()
		return errForeign
	})
	_, err := store.getWithPayload(ctx, "obj", &treestorage.TreeStorageCreatePayload{})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, loads)
}

// The cache's loader names the payload even when its first step fails:
// an own load that fails at once (a store without a space) is not taken
// for another caller's.
func TestLoad_FailureNamesPayload(t *testing.T) {
	ctx := context.Background()
	db, err := anystore.Open(ctx, t.TempDir()+"/test.db", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	store := NewStore(StoreConfig{DB: db, SpaceId: "spaceA"})
	t.Cleanup(func() { _ = store.Close() })
	payload := &treestorage.TreeStorageCreatePayload{}
	_, err = store.load(ctx, "obj", loadInput{payload: payload})
	var loadErr *payloadLoadError
	require.ErrorAs(t, err, &loadErr)
	require.Equal(t, errNoSpace, loadErr.error)
	require.Same(t, payload, loadErr.payload)
}

// A closed cache answers without a load.
func TestGetWithPayload_ClosedCache(t *testing.T) {
	loads := 0
	store, _ := payloadStore(t, func(loadInput) error {
		loads++
		return nil
	})
	require.NoError(t, store.cache.Close(context.Background()))
	_, err := store.getWithPayload(context.Background(), "obj", &treestorage.TreeStorageCreatePayload{})
	require.ErrorIs(t, err, ocache2.ErrClosed)
	require.Zero(t, loads)
}
