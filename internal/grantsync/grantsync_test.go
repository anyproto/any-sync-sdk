package grantsync

import (
	"context"
	"errors"
	"slices"
	"strings"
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
	times     []time.Time
	st        authclient.State
	mu        sync.Mutex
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
	a.times = append(a.times, time.Now())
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
	return len(a.times)
}

func (a *fakeAuth) refreshTimes() []time.Time {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.times)
}

func (a *fakeAuth) observing() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.observers)
}

// fakeStore keeps one plaintext value per peer under each key and stands for
// the SDK's key-value wiring.
type fakeStore struct {
	keyvaluestorage.Storage
	values  map[string]map[string][]byte
	handler KeyValueHandler
	mu      sync.Mutex
	sets    int
	// openErrs and setErrs are how many opens of the store and writes fail
	openErrs int
	setErrs  int
	// handledAtLoad tells whether the handler was registered when GetAll ran
	handledAtLoad bool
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
	s.mu.Lock()
	if s.setErrs > 0 {
		s.setErrs--
		s.mu.Unlock()
		return errors.New("write failed")
	}
	s.sets++
	s.mu.Unlock()
	s.put(key, selfPeer, value)
	return nil
}

// GetAll reads by prefix, as the real store does.
func (s *fakeStore) GetAll(_ context.Context, prefix string, get func(keyvaluestorage.Decryptor, []innerstorage.KeyValue) error) error {
	s.mu.Lock()
	s.handledAtLoad = s.handler != nil
	var kvs []innerstorage.KeyValue
	for key, values := range s.values {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		for peerId, raw := range values {
			kvs = append(kvs, keyValue(key, peerId, raw))
		}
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

func (s *fakeStore) deps(auth *fakeAuth) Deps {
	return Deps{
		Auth: auth,
		KVStore: func(context.Context) (keyvaluestorage.Storage, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.openErrs > 0 {
				s.openErrs--
				return nil, errors.New("store is not open")
			}
			return s, nil
		},
		OnKeyValues: func(h KeyValueHandler) func() {
			s.mu.Lock()
			s.handler = h
			s.mu.Unlock()
			return func() {
				s.mu.Lock()
				s.handler = nil
				s.mu.Unlock()
			}
		},
		SelfPeerId: selfPeer,
	}
}

func (s *fakeStore) currentHandler() KeyValueHandler {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.handler
}

// deliver hands a peer's row to the registered handler, as an applied write.
func (s *fakeStore) deliver(t *testing.T, peerId string, row Row) {
	h := s.currentHandler()
	require.NotNil(t, h)
	deliverTo(t, h, keyValue(rowKey, peerId, encoded(t, row)))
}

func keyValue(key, peerId string, raw []byte) innerstorage.KeyValue {
	return innerstorage.KeyValue{Key: key, PeerId: peerId, Value: innerstorage.Value{Value: raw}}
}

func plain(kv innerstorage.KeyValue) ([]byte, error) { return kv.Value.Value, nil }

func deliverTo(t *testing.T, h KeyValueHandler, kvs ...innerstorage.KeyValue) {
	t.Helper()
	h(plain, kvs)
}

func encoded(t *testing.T, row Row) []byte {
	raw, err := encodeRow(row)
	require.NoError(t, err)
	return raw
}

func startService(t *testing.T, auth *fakeAuth, store *fakeStore) *Service {
	return startServiceWith(t, auth, store, testConfig)
}

func startServiceWith(t *testing.T, auth *fakeAuth, store *fakeStore, cfg Config) *Service {
	s := New(store.deps(auth), cfg)
	t.Cleanup(s.Close)
	return s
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
	startService(t, auth, store)
	store.deliver(t, "sibling", Row{Digest: digest([]string{"SyncWrite:*"}), IssuedAt: 100})

	time.Sleep(4 * testConfig.Pause)
	assert.Zero(t, store.setCount())
	assert.Zero(t, auth.refreshCount())
}

func TestService_RefreshesForSiblingUntilRightsMatch(t *testing.T) {
	is := newIssuer(t)
	auth, store := newFakeAuth(is.receipt(t, 100)), newFakeStore()
	startService(t, auth, store)

	granted := is.receipt(t, 150, allSpaces(5000, syncWrite))
	store.deliver(t, "sibling", rowFor(t, granted))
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
	startService(t, auth, store)

	// an offline device's row from long before this device's receipt
	store.deliver(t, "offline", rowFor(t, is.receipt(t, 100, allSpaces(5000, syncWrite))))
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
	startService(t, auth, store)

	granted := rowFor(t, is.receipt(t, 150, allSpaces(5000, syncWrite)))
	store.deliver(t, selfPeer, granted)
	deliverTo(t, store.currentHandler(), keyValue("read/space/object", "sibling", encoded(t, granted)))

	time.Sleep(4 * testConfig.Pause)
	assert.Zero(t, auth.refreshCount())
}

func TestService_HandlerBeforeLoad(t *testing.T) {
	is := newIssuer(t)
	auth, store := newFakeAuth(is.receipt(t, 100)), newFakeStore()
	startService(t, auth, store)

	// a row applied between the read and the registration would be lost
	require.Eventually(t, func() bool { return store.setCount() == 1 }, settle, tick)
	store.mu.Lock()
	defer store.mu.Unlock()
	assert.True(t, store.handledAtLoad)
}

func TestService_RetriesLoad(t *testing.T) {
	is := newIssuer(t)
	auth, store := newFakeAuth(is.receipt(t, 100)), newFakeStore()
	store.put(rowKey, "sibling", encoded(t, rowFor(t, is.receipt(t, 150, allSpaces(5000, syncWrite)))))
	store.openErrs = 2

	startService(t, auth, store)
	require.Eventually(t, func() bool { return auth.refreshCount() >= 1 }, settle, tick)
}

func TestService_FollowUpAfterRestart(t *testing.T) {
	is := newIssuer(t)
	// the row of the receipt held before the restart
	store := newFakeStore()
	store.put(rowKey, selfPeer, encoded(t, rowFor(t, is.receipt(t, 100, allSpaces(5000, syncWrite)))))
	// the first answer after it drops the right
	auth := newFakeAuth(is.receipt(t, 200))

	startService(t, auth, store)
	require.Eventually(t, func() bool { return auth.refreshCount() == 1 }, settle, tick)
	time.Sleep(2 * testConfig.CacheAge)
	assert.Equal(t, 1, auth.refreshCount())
}

func TestService_BacksOffWithoutNewReceipt(t *testing.T) {
	is := newIssuer(t)
	cfg := Config{Pause: 20 * time.Millisecond, MaxPause: 160 * time.Millisecond, CacheAge: time.Hour, Margin: time.Minute}
	auth, store := newFakeAuth(is.receipt(t, 100)), newFakeStore()
	startServiceWith(t, auth, store, cfg)

	// the sibling stays pending and the coordinator brings nothing new
	store.deliver(t, "sibling", rowFor(t, is.receipt(t, 150, allSpaces(5000, syncWrite))))
	require.Eventually(t, func() bool { return auth.refreshCount() >= 6 }, 2*time.Second, tick)
	// the times are taken after the service reads its clock: allow for the difference
	const jitter = 2 * time.Millisecond
	times := auth.refreshTimes()
	for i, least := range []time.Duration{20, 40, 80, 160, 160} {
		assert.GreaterOrEqual(t, times[i+1].Sub(times[i]), least*time.Millisecond-jitter, "pause %d", i)
	}

	// a new receipt, still behind the sibling, asks again after Pause
	before := auth.refreshCount()
	auth.set(is.receipt(t, 101))
	require.Eventually(t, func() bool { return auth.refreshCount() > before }, 100*time.Millisecond, tick)
}

func TestService_RestartWithFailedLoad(t *testing.T) {
	is := newIssuer(t)
	store := newFakeStore()
	held := rowFor(t, is.receipt(t, 100, allSpaces(5000, syncWrite)))
	store.put(rowKey, selfPeer, encoded(t, held))
	store.openErrs = 1
	auth := newFakeAuth(is.receipt(t, 200))

	startService(t, auth, store)
	// the change against the row read on the retry still gets its follow-up
	require.Eventually(t, func() bool { return auth.refreshCount() == 1 }, settle, tick)
	assert.Equal(t, 1, store.setCount())
	assert.Equal(t, rowFor(t, is.receipt(t, 200)), store.own(t))
}

func TestService_RetriesPublish(t *testing.T) {
	is := newIssuer(t)
	mine := is.receipt(t, 100)
	auth, store := newFakeAuth(mine), newFakeStore()
	store.setErrs = 2

	startService(t, auth, store)
	require.Eventually(t, func() bool { return store.setCount() == 1 }, settle, tick)
	assert.Equal(t, rowFor(t, mine), store.own(t))
}

func TestService_LoadSkipsKeysUnderThePrefix(t *testing.T) {
	is := newIssuer(t)
	auth, store := newFakeAuth(is.receipt(t, 100)), newFakeStore()
	store.put(rowKey+"/other", "sibling", encoded(t, rowFor(t, is.receipt(t, 150, allSpaces(5000, syncWrite)))))

	startService(t, auth, store)
	require.Eventually(t, func() bool { return store.setCount() == 1 }, settle, tick)
	time.Sleep(4 * testConfig.Pause)
	assert.Zero(t, auth.refreshCount())
}

func TestService_OnlyAPendingRowRestartsThePause(t *testing.T) {
	is := newIssuer(t)
	cfg := Config{Pause: 20 * time.Millisecond, MaxPause: 320 * time.Millisecond, CacheAge: time.Hour, Margin: time.Minute}
	auth, store := newFakeAuth(is.receipt(t, 100)), newFakeStore()
	startServiceWith(t, auth, store, cfg)

	store.deliver(t, "a", rowFor(t, is.receipt(t, 150, allSpaces(5000, syncWrite))))
	// asks at 0, 20, 60 and 140 ms leave a pause of 160 ms
	require.Eventually(t, func() bool { return auth.refreshCount() == 4 }, settle, tick)
	fourth := auth.refreshTimes()[3]

	// a sibling on the same rights changes nothing
	store.deliver(t, "b", rowFor(t, is.receipt(t, 160)))
	require.Eventually(t, func() bool { return auth.refreshCount() == 5 }, time.Second, tick)
	assert.GreaterOrEqual(t, auth.refreshTimes()[4].Sub(fourth), 160*time.Millisecond-2*time.Millisecond)

	// a new pending row is asked about after one Pause
	store.deliver(t, "c", rowFor(t, is.receipt(t, 170, allSpaces(5000, fileWrite))))
	require.Eventually(t, func() bool { return auth.refreshCount() == 6 }, 150*time.Millisecond, tick)
}

func TestService_Close(t *testing.T) {
	is := newIssuer(t)
	auth, store := newFakeAuth(is.receipt(t, 100)), newFakeStore()
	s := New(store.deps(auth), testConfig)
	require.Equal(t, 1, auth.observing())
	h := store.currentHandler()
	require.NotNil(t, h)

	s.Close()
	s.Close()
	assert.Zero(t, auth.observing())
	assert.Nil(t, store.currentHandler())
	// rows after Close are dropped without blocking
	deliverTo(t, h, keyValue(rowKey, "sibling", encoded(t, Row{Digest: "x", IssuedAt: 1})))
}
