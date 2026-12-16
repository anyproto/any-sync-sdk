package grantsync

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/auth/authclient"
	"github.com/anyproto/any-sync/commonspace/object/keyvalue/keyvaluestorage"
	"github.com/anyproto/any-sync/commonspace/object/keyvalue/keyvaluestorage/innerstorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const selfPeer = "self"

var testConfig = Config{Pause: 30 * time.Millisecond, CacheAge: 80 * time.Millisecond, Margin: time.Minute}

// fakeAuth is a receipt client whose state the test sets.
type fakeAuth struct {
	observers map[int]func(authclient.State)
	st        authclient.State
	mu        sync.Mutex
	refreshes int
	nextObs   int
}

func newFakeAuth(receipt []byte) *fakeAuth {
	return &fakeAuth{observers: map[int]func(authclient.State){}, st: authclient.State{Receipt: receipt, Fetched: true}}
}

func (a *fakeAuth) AuthState() authclient.State {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.st
}

func (a *fakeAuth) AuthRefresh() {
	a.mu.Lock()
	a.refreshes++
	a.mu.Unlock()
}

func (a *fakeAuth) AuthObserve(fn func(authclient.State)) (cancel func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	id := a.nextObs
	a.nextObs++
	a.observers[id] = fn
	return func() {
		a.mu.Lock()
		delete(a.observers, id)
		a.mu.Unlock()
	}
}

// set installs a new receipt and tells the observers, as the client does.
func (a *fakeAuth) set(receipt []byte) {
	a.mu.Lock()
	a.st = authclient.State{Receipt: receipt, Fetched: true}
	fns := make([]func(authclient.State), 0, len(a.observers))
	for _, fn := range a.observers {
		fns = append(fns, fn)
	}
	st := a.st
	a.mu.Unlock()
	for _, fn := range fns {
		fn(st)
	}
}

func (a *fakeAuth) refreshCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.refreshes
}

func (a *fakeAuth) observing() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.observers)
}

// fakeStore keeps one plaintext value per peer under each key.
type fakeStore struct {
	keyvaluestorage.Storage
	values map[string]map[string][]byte
	mu     sync.Mutex
	sets   int
}

func newFakeStore() *fakeStore {
	return &fakeStore{values: map[string]map[string][]byte{}}
}

func (s *fakeStore) put(key, peerId string, raw []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.values[key] == nil {
		s.values[key] = map[string][]byte{}
	}
	s.values[key][peerId] = raw
}

func (s *fakeStore) Set(_ context.Context, key string, value []byte) error {
	s.put(key, selfPeer, value)
	s.mu.Lock()
	s.sets++
	s.mu.Unlock()
	return nil
}

func (s *fakeStore) GetAll(_ context.Context, key string, get func(keyvaluestorage.Decryptor, []innerstorage.KeyValue) error) error {
	s.mu.Lock()
	var kvs []innerstorage.KeyValue
	for peerId, raw := range s.values[key] {
		kvs = append(kvs, keyValue(key, peerId, raw))
	}
	s.mu.Unlock()
	return get(plain, kvs)
}

func (s *fakeStore) own(t *testing.T) Row {
	s.mu.Lock()
	raw := s.values[rowKey][selfPeer]
	s.mu.Unlock()
	row, ok := decodeRow(raw)
	require.True(t, ok)
	return row
}

func (s *fakeStore) setCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sets
}

func keyValue(key, peerId string, raw []byte) innerstorage.KeyValue {
	return innerstorage.KeyValue{Key: key, PeerId: peerId, Value: innerstorage.Value{Value: raw}}
}

func plain(kv innerstorage.KeyValue) ([]byte, error) { return kv.Value.Value, nil }

func startService(t *testing.T, auth *fakeAuth, store *fakeStore) *Service {
	s := New(auth, func(context.Context) (keyvaluestorage.Storage, error) { return store, nil }, selfPeer, testConfig)
	t.Cleanup(s.Close)
	return s
}

func (s *Service) receive(t *testing.T, peerId string, row Row) {
	raw, err := encodeRow(row)
	require.NoError(t, err)
	s.OnKeyValues(plain, []innerstorage.KeyValue{keyValue(rowKey, peerId, raw)})
}

func rowFor(t *testing.T, raw []byte) Row {
	row, ok := rowOf(raw)
	require.True(t, ok)
	return row
}

const (
	settle = 400 * time.Millisecond
	tick   = 5 * time.Millisecond
)

func TestService_PublishesEveryNewReceipt(t *testing.T) {
	is := newIssuer(t)
	first := is.receipt(t, 100, allSpaces(5000, syncWrite))
	auth, store := newFakeAuth(first), newFakeStore()
	startService(t, auth, store)

	require.Eventually(t, func() bool { return store.setCount() == 1 }, settle, tick)
	assert.Equal(t, rowFor(t, first), store.own(t))

	// a renewal gives the same rights and is published all the same: a
	// re-grant that reaches a device still holding the rights is news
	renewed := is.receipt(t, 200, allSpaces(5000, syncWrite))
	auth.set(renewed)
	require.Eventually(t, func() bool { return store.setCount() == 2 }, settle, tick)
	assert.Equal(t, rowFor(t, renewed), store.own(t))
	assert.Zero(t, auth.refreshCount())
}

func TestService_NothingBeforeTheFirstFetch(t *testing.T) {
	auth, store := newFakeAuth(nil), newFakeStore()
	auth.st.Fetched = false
	s := startService(t, auth, store)
	s.receive(t, "sibling", Row{Digest: digest([]string{"SyncWrite:*"}), IssuedAt: 100})

	time.Sleep(4 * testConfig.Pause)
	assert.Zero(t, store.setCount())
	assert.Zero(t, auth.refreshCount())
}

func TestService_RefreshesForSiblingUntilRightsMatch(t *testing.T) {
	is := newIssuer(t)
	auth, store := newFakeAuth(is.receipt(t, 100)), newFakeStore()
	s := startService(t, auth, store)

	granted := is.receipt(t, 150, allSpaces(5000, syncWrite))
	s.receive(t, "sibling", rowFor(t, granted))
	require.Eventually(t, func() bool { return auth.refreshCount() >= 1 }, settle, tick)
	// an answer that changes nothing does not settle the row: it is asked again each pause
	require.Eventually(t, func() bool { return auth.refreshCount() >= 3 }, settle, tick)

	matched := is.receipt(t, 160, allSpaces(5000, syncWrite))
	auth.set(matched)
	require.Eventually(t, func() bool { return store.own(t) == rowFor(t, matched) }, settle, tick)
	// the rights changed: one follow-up CacheAge later, then nothing
	before := auth.refreshCount()
	require.Eventually(t, func() bool { return auth.refreshCount() == before+1 }, settle, tick)
	time.Sleep(2 * testConfig.CacheAge)
	assert.Equal(t, before+1, auth.refreshCount())
}

func TestService_SettlesAgainstOlderSiblingRow(t *testing.T) {
	is := newIssuer(t)
	auth, store := newFakeAuth(is.receipt(t, 1000)), newFakeStore()
	s := startService(t, auth, store)

	// an offline device's row from long before this device's receipt
	s.receive(t, "offline", rowFor(t, is.receipt(t, 100, allSpaces(5000, syncWrite))))
	time.Sleep(4 * testConfig.Pause)
	assert.Zero(t, auth.refreshCount())
}

func TestService_RightsChangeAsksOnceMore(t *testing.T) {
	is := newIssuer(t)
	auth, store := newFakeAuth(is.receipt(t, 100, allSpaces(5000, syncWrite))), newFakeStore()
	startService(t, auth, store)
	require.Eventually(t, func() bool { return store.setCount() == 1 }, settle, tick)

	// same rights, signed later: no follow-up
	auth.set(is.receipt(t, 200, allSpaces(5000, syncWrite)))
	time.Sleep(2 * testConfig.CacheAge)
	assert.Zero(t, auth.refreshCount())

	// rights dropped, whatever fetch brought it: one follow-up
	auth.set(is.receipt(t, 300))
	require.Eventually(t, func() bool { return auth.refreshCount() == 1 }, settle, tick)
	time.Sleep(2 * testConfig.CacheAge)
	assert.Equal(t, 1, auth.refreshCount())
}

func TestService_LoadsRowsAtStart(t *testing.T) {
	is := newIssuer(t)
	mine := is.receipt(t, 100)
	auth, store := newFakeAuth(mine), newFakeStore()
	own, err := encodeRow(rowFor(t, mine))
	require.NoError(t, err)
	store.put(rowKey, selfPeer, own)
	sibling, err := encodeRow(rowFor(t, is.receipt(t, 150, allSpaces(5000, syncWrite))))
	require.NoError(t, err)
	store.put(rowKey, "sibling", sibling)

	startService(t, auth, store)
	require.Eventually(t, func() bool { return auth.refreshCount() >= 1 }, settle, tick)
	// the row in the store is this receipt's already
	assert.Zero(t, store.setCount())
}

func TestService_IgnoresOwnAndOtherKeys(t *testing.T) {
	is := newIssuer(t)
	auth, store := newFakeAuth(is.receipt(t, 100)), newFakeStore()
	s := startService(t, auth, store)

	granted := rowFor(t, is.receipt(t, 150, allSpaces(5000, syncWrite)))
	s.receive(t, selfPeer, granted)
	raw, err := encodeRow(granted)
	require.NoError(t, err)
	s.OnKeyValues(plain, []innerstorage.KeyValue{keyValue("read/space/object", "sibling", raw)})

	time.Sleep(4 * testConfig.Pause)
	assert.Zero(t, auth.refreshCount())
}

func TestService_Close(t *testing.T) {
	is := newIssuer(t)
	auth, store := newFakeAuth(is.receipt(t, 100)), newFakeStore()
	s := New(auth, func(context.Context) (keyvaluestorage.Storage, error) { return store, nil }, selfPeer, testConfig)
	require.Equal(t, 1, auth.observing())

	s.Close()
	s.Close()
	assert.Zero(t, auth.observing())
	// rows after Close are dropped without blocking
	s.receive(t, "sibling", Row{Digest: "x", IssuedAt: 1})
}
