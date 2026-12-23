package p2p

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/commonspace/object/keyvalue/keyvaluestorage"
	"github.com/anyproto/any-sync/commonspace/object/keyvalue/keyvaluestorage/innerstorage"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/peerservice"
	"github.com/anyproto/any-sync/net/transport"
	"github.com/anyproto/any-sync/net/transport/iroh"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tmc/go-iroh/endpointticket"
	"github.com/tmc/go-iroh/netaddr"

	"github.com/anyproto/any-sync-sdk/config"
	sdkp2p "github.com/anyproto/any-sync-sdk/p2p"
)

// testPeer is a peer id backed by a real ed25519 key, so its iroh
// endpoint id derives and tickets can be minted for it.
type testPeer struct {
	peerId   string
	identity string
	ticket   string
}

func newTestPeer(t *testing.T, identity string) testPeer {
	t.Helper()
	_, pub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	peerId := pub.PeerId()
	return testPeer{peerId: peerId, identity: identity, ticket: mintTicket(t, peerId, "https://relay.test")}
}

func mintTicket(t *testing.T, peerId, relay string) string {
	t.Helper()
	id, err := iroh.EndpointIdFromPeerId(peerId)
	require.NoError(t, err)
	addr := netaddr.NewEndpointAddr(id)
	if relay != "" {
		u, err := netaddr.ParseRelayURL(relay)
		require.NoError(t, err)
		addr = addr.WithRelayURL(u)
	}
	return endpointticket.Encode(addr)
}

// fakeEndpoint stands in for the iroh transport.
type fakeEndpoint struct {
	mu       sync.Mutex
	ticket   string
	updates  chan struct{}
	filter   func(string) bool
	hsFilter func(string, crypto.PubKey) bool
}

func newFakeEndpoint(ticket string) *fakeEndpoint {
	return &fakeEndpoint{ticket: ticket, updates: make(chan struct{}, 1)}
}

func (f *fakeEndpoint) Ticket() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ticket
}
func (f *fakeEndpoint) TicketUpdates() <-chan struct{} { return f.updates }
func (f *fakeEndpoint) RelayConnected() bool           { return f.Ticket() != "" }
func (f *fakeEndpoint) SetIncomingFilter(fn func(string) bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.filter = fn
}
func (f *fakeEndpoint) SetHandshakeFilter(fn func(string, crypto.PubKey) bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hsFilter = fn
}
func (f *fakeEndpoint) setTicket(ticket string) {
	f.mu.Lock()
	f.ticket = ticket
	f.mu.Unlock()
	select {
	case f.updates <- struct{}{}:
	default:
	}
}

// fakeKV is an in-memory keyvaluestorage.Storage holding one row per
// peer for RecordKey; the decryptor hands the stored bytes back.
type fakeKV struct {
	keyvaluestorage.Storage
	mu   sync.Mutex
	rows map[string]innerstorage.KeyValue
	self testPeer
	now  func() time.Time
	sets int
}

func newFakeKV(self testPeer, now func() time.Time) *fakeKV {
	return &fakeKV{rows: map[string]innerstorage.KeyValue{}, self: self, now: now}
}

func (f *fakeKV) put(p testPeer, ticket string, at time.Time) {
	f.mu.Lock()
	f.rows[p.peerId] = innerstorage.KeyValue{
		KeyPeerId:      RecordKey + "-" + p.peerId,
		Key:            RecordKey,
		PeerId:         p.peerId,
		Identity:       p.identity,
		TimestampMicro: at.UnixMicro(),
		Value:          innerstorage.Value{Value: []byte(ticket)},
	}
	f.mu.Unlock()
}

func decrypt(kv innerstorage.KeyValue) ([]byte, error) { return kv.Value.Value, nil }

func (f *fakeKV) Set(_ context.Context, key string, value []byte) error {
	if key != RecordKey {
		return errors.New("unexpected key")
	}
	f.mu.Lock()
	f.sets++
	f.mu.Unlock()
	f.put(f.self, string(value), f.now())
	return nil
}

func (f *fakeKV) GetAll(_ context.Context, key string, get func(decryptor keyvaluestorage.Decryptor, values []innerstorage.KeyValue) error) error {
	if key != RecordKey {
		return nil
	}
	f.mu.Lock()
	values := make([]innerstorage.KeyValue, 0, len(f.rows))
	for _, kv := range f.rows {
		values = append(values, kv)
	}
	f.mu.Unlock()
	return get(decrypt, values)
}

func (f *fakeKV) setCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sets
}

// fakeSpace is the SpaceKV of one test space.
type fakeSpace struct {
	kv       *fakeKV
	canWrite bool
	members  map[string]bool
}

func (s *fakeSpace) Store() keyvaluestorage.Storage { return s.kv }
func (s *fakeSpace) CanWrite() bool                 { return s.canWrite }
func (s *fakeSpace) IsMember(identity string) bool  { return s.members[identity] }

// fakePeer is a connected peer whose context carries an iroh address.
type fakePeer struct {
	peer.Peer
	id     string
	ctx    context.Context
	closed chan struct{}
	once   sync.Once
	ttl    atomic.Int64
}

func (p *fakePeer) Id() string               { return p.id }
func (p *fakePeer) Context() context.Context { return p.ctx }
func (p *fakePeer) CloseChan() <-chan struct{} {
	return p.closed
}
func (p *fakePeer) IsClosed() bool {
	select {
	case <-p.closed:
		return true
	default:
		return false
	}
}
func (p *fakePeer) SetTTL(ttl time.Duration) { p.ttl.Store(int64(ttl)) }
func (p *fakePeer) Close() error {
	p.once.Do(func() { close(p.closed) })
	return nil
}

func irohPeer(id string) *fakePeer {
	return &fakePeer{id: id, ctx: peer.CtxWithPeerAddr(context.Background(), transport.Iroh+"://x"), closed: make(chan struct{})}
}

// fakeGlobalPool stands in for the pool and the peer service: Pick
// serves the connected map, Dial is scripted, AddPeer connects.
type fakeGlobalPool struct {
	mu        sync.Mutex
	connected map[string]peer.Peer
	dialFn    func(ctx context.Context, id string) (peer.Peer, error)
	dials     []string
	// pickBlocks makes Pick wait for ctx: the pool's Pick waits on an
	// in-flight load for the same id.
	pickBlocks bool
}

func (f *fakeGlobalPool) Pick(ctx context.Context, id string) (peer.Peer, error) {
	f.mu.Lock()
	blocks := f.pickBlocks
	p, ok := f.connected[id]
	f.mu.Unlock()
	if blocks {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if ok && !p.IsClosed() {
		return p, nil
	}
	return nil, errors.New("not connected")
}

func (f *fakeGlobalPool) Dial(ctx context.Context, id string) (peer.Peer, error) {
	f.mu.Lock()
	f.dials = append(f.dials, id)
	fn := f.dialFn
	f.mu.Unlock()
	if fn == nil {
		return nil, errors.New("no dial")
	}
	return fn(ctx, id)
}

func (f *fakeGlobalPool) AddPeer(_ context.Context, p peer.Peer) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.connected == nil {
		f.connected = map[string]peer.Peer{}
	}
	f.connected[p.Id()] = p
	return nil
}

func (f *fakeGlobalPool) dialCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.dials)
}

func (f *fakeGlobalPool) connect(id string) *fakePeer {
	p := irohPeer(id)
	f.mu.Lock()
	if f.connected == nil {
		f.connected = map[string]peer.Peer{}
	}
	f.connected[id] = p
	f.mu.Unlock()
	return p
}

// globalFixture wires a Global with fakes; the subscriber captures
// per-space handlers so tests can feed live rows.
type globalFixture struct {
	g        *Global
	self     testPeer
	ep       *fakeEndpoint
	pool     *fakeGlobalPool
	store    *PeerStore
	status   *StatusBook
	book     *AddrBook
	ps       *fakePeerService
	now      time.Time
	mu       sync.Mutex
	handlers map[string]KVHandler
}

func newGlobalFixture(t *testing.T, cfg config.GlobalP2P) *globalFixture {
	t.Helper()
	cfg = cfg.WithDefaults()
	fx := &globalFixture{
		self:     newTestPeer(t, "me"),
		pool:     &fakeGlobalPool{},
		store:    NewPeerStore(),
		status:   NewStatusBook("", ThresholdsFrom(cfg)),
		now:      time.Date(2026, 8, 25, 12, 0, 0, 0, time.UTC),
		handlers: map[string]KVHandler{},
		ps:       &fakePeerService{},
	}
	fx.ep = newFakeEndpoint(fx.self.ticket)
	fx.book = NewAddrBook()
	fx.book.ps = fx.ps
	fx.store.SetStatus(fx.status)
	fx.status.now = fx.clock
	g := NewGlobal(cfg, fx.self.peerId, fx.self.identity, fx.store, fx.status, fx.book)
	g.now = fx.clock
	g.ep = fx.ep
	g.pool = fx.pool
	g.dialer = fx.pool
	g.publishDebounce = 50 * time.Millisecond
	g.relayChangeDebounce = 50 * time.Millisecond
	g.subscribe = func(spaceId string, h KVHandler) func() {
		fx.mu.Lock()
		fx.handlers[spaceId] = h
		fx.mu.Unlock()
		return func() {
			fx.mu.Lock()
			delete(fx.handlers, spaceId)
			fx.mu.Unlock()
		}
	}
	require.NoError(t, g.Init(nil))
	fx.g = g
	return fx
}

// connect puts a live iroh connection to the peer into the pool and the
// layer's live set, as a connector dial or a sweep would.
func (fx *globalFixture) connect(id string) *fakePeer {
	p := fx.pool.connect(id)
	fx.g.addLive(p)
	return p
}

func (fx *globalFixture) clock() time.Time {
	fx.mu.Lock()
	defer fx.mu.Unlock()
	return fx.now
}

func (fx *globalFixture) advance(d time.Duration) {
	fx.mu.Lock()
	fx.now = fx.now.Add(d)
	fx.mu.Unlock()
}

func (fx *globalFixture) run(t *testing.T) {
	t.Helper()
	require.NoError(t, fx.g.Run(context.Background()))
	t.Cleanup(func() { _ = fx.g.Close(context.Background()) })
}

func (fx *globalFixture) space(members ...testPeer) *fakeSpace {
	sp := &fakeSpace{kv: newFakeKV(fx.self, fx.clock), canWrite: true, members: map[string]bool{fx.self.identity: true}}
	for _, m := range members {
		sp.members[m.identity] = true
	}
	return sp
}

// drain waits until the worker has processed everything queued so far.
func (fx *globalFixture) drain(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return len(fx.g.tasks) == 0 }, 5*time.Second, 5*time.Millisecond)
	// One more hop: the last task may still be executing.
	time.Sleep(20 * time.Millisecond)
}

func (fx *globalFixture) handler(spaceId string) KVHandler {
	fx.mu.Lock()
	defer fx.mu.Unlock()
	return fx.handlers[spaceId]
}

func TestParseTicket(t *testing.T) {
	a := newTestPeer(t, "a")
	b := newTestPeer(t, "b")

	ticket, err := parseTicket(a.peerId, []byte(a.ticket), true)
	require.NoError(t, err)
	require.Equal(t, a.ticket, ticket)

	_, err = parseTicket(a.peerId, []byte(b.ticket), true)
	require.ErrorIs(t, err, errRecordIdentity, "a row may only carry its signer's own endpoint")
	_, err = parseTicket(a.peerId, []byte("garbage"), true)
	require.Error(t, err)
	_, err = parseTicket("not-a-peer-id", []byte(a.ticket), true)
	require.Error(t, err)
	_, err = parseTicket(a.peerId, bytes.Repeat([]byte("x"), maxTicketLen+1), true)
	require.ErrorIs(t, err, errRecordTooLong)

	// With relays configured a row must be relay-only: a direct address
	// would point our dials at a host of the writer's choosing.
	id, err := iroh.EndpointIdFromPeerId(a.peerId)
	require.NoError(t, err)
	relay, _ := netaddr.ParseRelayURL("https://relay.test")
	direct := endpointticket.Encode(netaddr.NewEndpointAddr(id).WithRelayURL(relay).WithIP(netip.MustParseAddrPort("10.0.0.1:4000")))
	_, err = parseTicket(a.peerId, []byte(direct), true)
	require.ErrorIs(t, err, errRecordDirect)
	noRelay := mintTicket(t, a.peerId, "")
	_, err = parseTicket(a.peerId, []byte(noRelay), true)
	require.ErrorIs(t, err, errRecordNoRelay)
	_, err = parseTicket(a.peerId, []byte(direct), false)
	require.NoError(t, err, "direct mode (no local relays) accepts direct addresses")

	require.Equal(t, "https://relay.test/", homeRelay(a.ticket))
	require.Equal(t, "", homeRelay(mintTicket(t, a.peerId, "")))
	require.Equal(t, "", homeRelay("garbage"))
}

func TestGlobalConsumeRecords(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{})
	a := newTestPeer(t, "me")     // own device on another machine
	b := newTestPeer(t, "bob")    // member
	c := newTestPeer(t, "carol")  // signed rows, but removed from the ACL
	d := newTestPeer(t, "dave")   // row carries somebody else's ticket
	old := newTestPeer(t, "old")  // disabled tier
	skew := newTestPeer(t, "skw") // clock in the future

	sp := fx.space(a, b, d, old, skew)
	sp.kv.put(a, a.ticket, fx.now.Add(-time.Minute))
	sp.kv.put(b, b.ticket, fx.now.Add(-2*time.Hour))
	sp.kv.put(c, c.ticket, fx.now)
	sp.kv.put(d, a.ticket, fx.now)
	sp.kv.put(old, old.ticket, fx.now.Add(-40*24*time.Hour))
	sp.kv.put(skew, skew.ticket, fx.now.Add(48*time.Hour))
	sp.kv.put(fx.self, fx.self.ticket, fx.now)
	fx.run(t)

	fx.g.SpaceLoaded("s1", sp)
	fx.drain(t)

	require.Equal(t, []string{skew.peerId, a.peerId, b.peerId}, fx.store.GlobalPeerIds("s1"), "ranked by lastSeen, disabled hidden")
	require.True(t, fx.store.HasGlobalPeer(old.peerId))
	require.False(t, fx.store.HasGlobalPeer(c.peerId), "removed member")
	require.False(t, fx.store.HasGlobalPeer(d.peerId), "foreign ticket")
	require.False(t, fx.store.HasGlobalPeer(fx.self.peerId), "own row")
	require.Equal(t, []string{"iroh://" + b.ticket}, fx.ps.addrs[b.peerId])
	require.Empty(t, fx.ps.addrs[old.peerId], "disabled peers hold no address")
	require.Equal(t, fx.now, fx.status.LastSeen(skew.peerId), "future timestamps clamp to now")
	require.Equal(t, TierStale, fx.status.Tier(b.peerId))
	require.Equal(t, "me", fx.g.peerIdentity(a.peerId))

	// Own record: unchanged and fresh → no rewrite.
	require.Equal(t, 0, sp.kv.setCount())

	// A live row reactivates a disabled peer; a live row with an older
	// timestamp inside the skew window still proves the device is alive
	// now.
	fx.handler("s1")(decrypt, []innerstorage.KeyValue{
		{Key: RecordKey, PeerId: old.peerId, Identity: old.identity, TimestampMicro: fx.now.UnixMicro(), Value: innerstorage.Value{Value: []byte(old.ticket)}},
		{Key: RecordKey, PeerId: b.peerId, Identity: b.identity, TimestampMicro: fx.now.Add(-3 * time.Hour).UnixMicro(), Value: innerstorage.Value{Value: []byte(b.ticket)}},
		{Key: "read/other", PeerId: b.peerId, Identity: b.identity, TimestampMicro: fx.now.UnixMicro(), Value: innerstorage.Value{Value: []byte("ignored")}},
	})
	fx.drain(t)
	require.Equal(t, TierActive, fx.status.Tier(old.peerId))
	require.Equal(t, []string{"iroh://" + old.ticket}, fx.ps.addrs[old.peerId])
	require.Equal(t, fx.now, fx.status.LastSeen(b.peerId), "a live row inside the skew window reads as now")

	// A second space adds coverage; unloading it drops the peers known
	// only through it.
	e := newTestPeer(t, "eve")
	sp2 := fx.space(b, e)
	sp2.kv.put(b, b.ticket, fx.now)
	sp2.kv.put(e, e.ticket, fx.now)
	fx.g.SpaceLoaded("s2", sp2)
	fx.drain(t)
	require.Equal(t, []string{"s1", "s2"}, fx.store.SpaceIds(b.peerId))
	require.Equal(t, fx.now, fx.status.LastSeen(b.peerId), "newest row across spaces wins")
	require.True(t, fx.store.HasGlobalPeer(e.peerId))

	fx.g.SpaceUnloaded("s2")
	require.False(t, fx.store.HasGlobalPeer(e.peerId))
	require.Empty(t, fx.ps.addrs[e.peerId])
	require.Equal(t, []string{"s1"}, fx.store.SpaceIds(b.peerId))
	require.Nil(t, fx.handler("s2"))

	// Space-KV peer with matching selfIdentity is recognized as an own device.
	require.True(t, fx.store.IsOwnPeer(a.peerId))
	require.False(t, fx.store.IsOwnPeer(b.peerId))
	require.Equal(t, []string{a.peerId}, fx.store.OwnGlobalPeerIds("s1"))
	require.Equal(t, []string{a.peerId}, fx.store.OwnGlobalPeerIds("new-space"))
	require.True(t, fx.store.HasSpace(a.peerId, "new-space"))

	fx.g.SpaceUnloaded("s1")
	require.False(t, fx.store.IsOwnPeer(a.peerId))
}

func TestGlobalPublishHeartbeat(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{})
	fx.run(t)

	// No own row yet → publish.
	sp := fx.space()
	fx.g.SpaceLoaded("s1", sp)
	fx.drain(t)
	require.Equal(t, 1, sp.kv.setCount())

	// Fresh, unchanged row → a reload publishes nothing.
	fx.g.SpaceUnloaded("s1")
	fx.g.SpaceLoaded("s1", sp)
	fx.drain(t)
	require.Equal(t, 1, sp.kv.setCount())

	// Ticket change → debounced republish into every loaded space.
	other := fx.space()
	fx.g.SpaceLoaded("s2", other)
	fx.drain(t)
	require.Equal(t, 1, other.kv.setCount())
	fx.ep.setTicket(mintTicket(t, fx.self.peerId, "https://relay2.test"))
	require.Eventually(t, func() bool { return sp.kv.setCount() == 2 && other.kv.setCount() == 2 }, 10*time.Second, 10*time.Millisecond)

	// Row older than the heartbeat threshold → re-set on load.
	fx.advance(heartbeatStaleAfter + time.Minute)
	fx.g.SpaceUnloaded("s1")
	fx.g.SpaceLoaded("s1", sp)
	fx.drain(t)
	require.Equal(t, 3, sp.kv.setCount())

	// Readers never write; an empty ticket never publishes.
	ro := fx.space()
	ro.canWrite = false
	fx.g.SpaceLoaded("ro", ro)
	fx.drain(t)
	require.Equal(t, 0, ro.kv.setCount())
	fx.ep.setTicket("")
	time.Sleep(fx.g.publishDebounce + 100*time.Millisecond)
	fx.drain(t)
	require.Equal(t, 3, sp.kv.setCount())
}

func TestGlobalInboundFilter(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{MaxConnections: 1, MaxInbound: 1})
	require.NotNil(t, fx.ep.filter, "filter installed at Init, before the transport starts")
	a := newTestPeer(t, "a")
	b := newTestPeer(t, "b")
	c := newTestPeer(t, "c")
	old := newTestPeer(t, "old")
	sp := fx.space(a, b, c, old)
	sp.kv.put(a, a.ticket, fx.now)
	sp.kv.put(b, b.ticket, fx.now)
	sp.kv.put(c, c.ticket, fx.now)
	sp.kv.put(old, old.ticket, fx.now.Add(-60*24*time.Hour))
	fx.run(t)
	fx.g.SpaceLoaded("s1", sp)
	fx.drain(t)

	require.False(t, fx.ep.filter("stranger"))
	require.False(t, fx.ep.filter(old.peerId), "disabled tier")
	require.True(t, fx.ep.filter(a.peerId))

	// MaxConnections+MaxInbound distinct live peers → refuse. Inbound
	// connections live only in the pool until the sweep folds them in.
	fx.pool.connect(a.peerId)
	require.True(t, fx.ep.filter(b.peerId))
	fx.g.sweep()
	require.True(t, fx.ep.filter(b.peerId))
	pb := fx.connect(b.peerId)
	require.False(t, fx.ep.filter(c.peerId))
	// A closed connection frees its slot.
	require.NoError(t, pb.Close())
	require.Eventually(t, func() bool { return fx.ep.filter(c.peerId) }, time.Second, 5*time.Millisecond)
}

func TestSelectTargets(t *testing.T) {
	now := time.Date(2026, 8, 25, 12, 0, 0, 0, time.UTC)
	cands := map[string][]string{
		"s1": {"own", "p1"},
		"s2": {"own", "p2"},
		"s3": {"p2", "p3"},
		"s4": {"p3"},
	}
	infos := map[string]peerInfo{
		"own": {lastSeen: now.Add(-time.Hour), own: true},
		"p1":  {lastSeen: now},
		"p2":  {lastSeen: now.Add(-time.Minute)},
		"p3":  {lastSeen: now.Add(-2 * time.Hour)},
	}
	// Greedy cover: own covers s1+s2, then p3 covers s3+s4 (ties on
	// coverage go to p2? p2 covers s2(taken)+s3 = 1, p3 covers 2).
	require.Equal(t, []string{"own", "p3"}, selectTargets(cands, infos, 4))
	// Cap wins over coverage.
	require.Equal(t, []string{"own"}, selectTargets(cands, infos, 1))
	// Same coverage: connected first, then own, then lastSeen, then id.
	tie := map[string][]string{"s": {"a", "b", "c", "d"}}
	tieInfo := map[string]peerInfo{
		"a": {lastSeen: now},
		"b": {lastSeen: now.Add(-time.Hour), own: true},
		"c": {lastSeen: now.Add(-2 * time.Hour), connected: true},
		"d": {lastSeen: now},
	}
	require.Equal(t, []string{"c"}, selectTargets(tie, tieInfo, 4), "one peer covers the only space; no extra dials")
	delete(tieInfo, "c")
	delete(tie, "s")
	tie["s"] = []string{"a", "b", "d"}
	require.Equal(t, []string{"b"}, selectTargets(tie, tieInfo, 4))
	tie["s"] = []string{"a", "d"}
	require.Equal(t, []string{"a"}, selectTargets(tie, tieInfo, 4))
	require.Empty(t, selectTargets(nil, nil, 4))
}

func TestBackoffFor(t *testing.T) {
	require.Equal(t, 30*time.Second, backoffFor(TierActive, 0))
	require.Equal(t, 30*time.Second, backoffFor(TierActive, 1))
	require.Equal(t, time.Minute, backoffFor(TierActive, 2))
	require.Equal(t, 4*time.Minute, backoffFor(TierActive, 4))
	require.Equal(t, activeBackoffMax, backoffFor(TierActive, 40))
	require.Equal(t, staleProbe, backoffFor(TierStale, 3))
	require.Equal(t, dormantProbe, backoffFor(TierDormant, 1))
}

// Peers whose dials failed together must not retry at the same instant,
// and a retry never waits past its backoff.
func TestJittered_SpreadsRetries(t *testing.T) {
	seen := map[time.Duration]bool{}
	for range 100 {
		d := jittered(activeBackoffMax)
		require.LessOrEqual(t, d, activeBackoffMax)
		require.GreaterOrEqual(t, d, activeBackoffMax-activeBackoffMax/4)
		seen[d] = true
	}
	require.Greater(t, len(seen), 50, "retry waits spread out")
}

func TestConnectorDialsBoundedAndRateLimited(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{MaxConnections: 2, MaxDialsPerMinute: 2, DialTimeout: 50 * time.Millisecond})
	a := newTestPeer(t, "a")
	b := newTestPeer(t, "b")
	c := newTestPeer(t, "c")
	// s1 is covered by a (fresher than b); s2 only by c.
	sp := fx.space(a, b)
	sp.kv.put(a, a.ticket, fx.now)
	sp.kv.put(b, b.ticket, fx.now.Add(-time.Minute))
	sp2 := fx.space(c)
	sp2.kv.put(c, c.ticket, fx.now.Add(-2*time.Minute))

	// Every dial hangs until its deadline: the connector must give up
	// at DialTimeout, count the failure, back off, and never exceed the
	// per-minute budget. Dials run one at a time.
	var inflight, maxInflight int
	var mu sync.Mutex
	fx.pool.dialFn = func(ctx context.Context, id string) (peer.Peer, error) {
		dl, ok := ctx.Deadline()
		require.True(t, ok, "dial ctx carries DialTimeout")
		// the deadline is set before the goroutine hop: a slow scheduler
		// can only shrink what is left of it
		left := time.Until(dl)
		require.Greater(t, left, time.Duration(0))
		require.LessOrEqual(t, left, 50*time.Millisecond)
		mu.Lock()
		inflight++
		if inflight > maxInflight {
			maxInflight = inflight
		}
		mu.Unlock()
		<-ctx.Done()
		mu.Lock()
		inflight--
		mu.Unlock()
		return nil, ctx.Err()
	}
	// park the connector until every row is folded in: the first plan
	// must see the whole store, or whichever s1 peer lands first is dialed
	sdkp2p.SetPowerHint(sdkp2p.PowerLow)
	t.Cleanup(func() { sdkp2p.SetPowerHint(sdkp2p.PowerNormal) })
	fx.run(t)
	fx.g.SpaceLoaded("s1", sp)
	fx.g.SpaceLoaded("s2", sp2)
	fx.drain(t)
	sdkp2p.SetPowerHint(sdkp2p.PowerNormal)

	// The cover is a (s1, the fresher row) + c (s2). a's dial fails, so
	// the cover moves on to b for s1 at once; that spends the budget
	// before c gets its turn.
	require.Eventually(t, func() bool { return fx.pool.dialCount() == 2 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	fx.pool.mu.Lock()
	require.Equal(t, []string{a.peerId, b.peerId}, fx.pool.dials)
	fx.pool.mu.Unlock()
	mu.Lock()
	require.Equal(t, 1, maxInflight, "one dial in flight")
	mu.Unlock()
	rec, _ := fx.status.Get(a.peerId)
	require.Equal(t, 1, rec.Failures)

	// Backoff over (30 s) but the per-minute budget is spent → no dial.
	fx.advance(31 * time.Second)
	fx.g.conn.wakeUp()
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, 2, fx.pool.dialCount(), "rate limit: 2 dials per minute")

	// Budget back → the freshest due target is retried first, then the
	// next candidate once it fails again.
	fx.advance(30 * time.Second)
	fx.g.conn.wakeUp()
	require.Eventually(t, func() bool { return fx.pool.dialCount() == 4 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	fx.pool.mu.Lock()
	require.Equal(t, []string{a.peerId, b.peerId, a.peerId, b.peerId}, fx.pool.dials)
	fx.pool.mu.Unlock()

	// A connected peer is never dialed; a LAN-reachable one neither.
	fx.connect(a.peerId)
	fx.book.SetLAN(c.peerId, []string{"yamux://10.0.0.1:1"})
	fx.advance(2 * time.Minute)
	fx.g.conn.reactivate(a.peerId)
	fx.g.conn.reactivate(b.peerId)
	fx.g.conn.reactivate(c.peerId)
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, 4, fx.pool.dialCount())
}

func TestConnectorPowerHintAndAddrsNotFound(t *testing.T) {
	sdkp2p.SetPowerHint(sdkp2p.PowerLow)
	t.Cleanup(func() { sdkp2p.SetPowerHint(sdkp2p.PowerNormal) })

	fx := newGlobalFixture(t, config.GlobalP2P{})
	a := newTestPeer(t, "a")
	sp := fx.space(a)
	sp.kv.put(a, a.ticket, fx.now)
	fx.pool.dialFn = func(context.Context, string) (peer.Peer, error) { return nil, peerservice.ErrAddrsNotFound }
	fx.run(t)
	fx.g.SpaceLoaded("s1", sp)
	fx.drain(t)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, 0, fx.pool.dialCount(), "no dials while low power")

	sdkp2p.SetPowerHint(sdkp2p.PowerNormal)
	require.Eventually(t, func() bool { return fx.pool.dialCount() == 1 }, 5*time.Second, 5*time.Millisecond)
	rec, _ := fx.status.Get(a.peerId)
	require.Equal(t, 0, rec.Failures, "a lost pool load is not a failure")
	require.True(t, rec.LastAttempt.IsZero())
}

func TestGlobalSweepBumpsConnectedPeers(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{})
	a := newTestPeer(t, "a")
	b := newTestPeer(t, "b")
	sp := fx.space(a, b)
	sp.kv.put(a, a.ticket, fx.now.Add(-2*time.Hour))
	sp.kv.put(b, b.ticket, fx.now.Add(-2*time.Hour))
	fx.run(t)
	fx.g.SpaceLoaded("s1", sp)
	fx.drain(t)
	require.Equal(t, TierStale, fx.status.Tier(a.peerId))

	// an inbound connection lives only in the pool until the sweep
	fx.pool.connect(a.peerId)
	require.False(t, fx.g.connected(a.peerId))
	fx.g.sweep()
	require.True(t, fx.g.connected(a.peerId))
	require.Equal(t, TierActive, fx.status.Tier(a.peerId))
	require.Equal(t, TierStale, fx.status.Tier(b.peerId))

	st := fx.g.Status()
	require.True(t, st.Enabled)
	require.NotEmpty(t, st.EndpointId)
	require.Equal(t, fx.self.ticket, st.Ticket)
	require.Equal(t, "https://relay.test/", st.HomeRelay)
	require.True(t, st.RelayConnected)
	require.Len(t, st.Peers, 2)
	require.Equal(t, a.peerId, st.Peers[0].PeerId)
	require.True(t, st.Peers[0].Connected)
	require.Equal(t, "active", st.Peers[0].Tier)
	require.Equal(t, []string{"global"}, st.Peers[0].Sources)
}

// The layer never waits on the pool: with a Pick that blocks until its
// ctx ends (an in-flight load for the same id), the inbound gate,
// connectivity checks and the sweep still answer promptly.
func TestGlobalNeverWaitsOnPool(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{})
	a := newTestPeer(t, "a")
	b := newTestPeer(t, "b")
	sp := fx.space(a, b)
	sp.kv.put(a, a.ticket, fx.now)
	sp.kv.put(b, b.ticket, fx.now)
	fx.run(t)
	fx.g.SpaceLoaded("s1", sp)
	fx.drain(t)
	fx.pool.mu.Lock()
	fx.pool.pickBlocks = true
	fx.pool.mu.Unlock()

	start := time.Now()
	require.True(t, fx.ep.filter(a.peerId))
	require.False(t, fx.g.connected(a.peerId))
	require.Less(t, time.Since(start), 20*time.Millisecond, "filter and connected read the live set, not the pool")

	start = time.Now()
	fx.g.sweep()
	require.Less(t, time.Since(start), 2*PickTimeout+50*time.Millisecond, "sweep bounds each pool lookup")
	require.Equal(t, TierActive, fx.status.Tier(a.peerId), "unchanged: nobody was seen")

	// A connector dial hands the peer to the layer directly.
	fx.connect(a.peerId)
	require.True(t, fx.g.connected(a.peerId))
	require.Equal(t, 1, fx.g.liveCount())
}

func TestCapRecords(t *testing.T) {
	now := time.Date(2026, 8, 25, 12, 0, 0, 0, time.UTC)
	records := map[string]record{}
	for i := 0; i < maxRowsPerIdentity+3; i++ {
		records["same"+string(rune('a'+i))] = record{identity: "one", seen: now.Add(time.Duration(i) * time.Minute)}
	}
	records["other"] = record{identity: "two", seen: now.Add(-time.Hour)}
	capRecords(records)
	require.Len(t, records, maxRowsPerIdentity+1)
	_, oldestKept := records["samea"]
	require.False(t, oldestKept, "the identity's oldest rows go first")
	_, ok := records["other"]
	require.True(t, ok)

	records = map[string]record{}
	for i := 0; i < maxGlobalPeers+10; i++ {
		records["p"+string(rune(i))] = record{identity: "id" + string(rune(i)), seen: now.Add(time.Duration(i) * time.Second)}
	}
	capRecords(records)
	require.Len(t, records, maxGlobalPeers)
}

// A live row for a new device of an identity at its cap evicts that
// identity's oldest device; a new peer past the space cap is ignored.
func TestGlobalApplyHoldsCaps(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{})
	devices := make([]testPeer, 0, maxRowsPerIdentity+1)
	for i := 0; i <= maxRowsPerIdentity; i++ {
		devices = append(devices, newTestPeer(t, "multi"))
	}
	sp := fx.space(devices...)
	fx.run(t)
	fx.g.SpaceLoaded("s1", sp)
	fx.drain(t)
	// oldest row first: device 0 is the identity's oldest device. Rows
	// sit beyond the live skew window so each keeps its own timestamp.
	for i, d := range devices {
		at := fx.now.Add(-time.Duration(maxRowsPerIdentity+1-i) * 25 * time.Hour)
		fx.handler("s1")(decrypt, []innerstorage.KeyValue{{Key: RecordKey, PeerId: d.peerId, Identity: d.identity, TimestampMicro: at.UnixMicro(), Value: innerstorage.Value{Value: []byte(d.ticket)}}})
	}
	fx.drain(t)
	require.False(t, fx.store.HasGlobalPeer(devices[0].peerId), "oldest device of the identity evicted")
	require.True(t, fx.store.HasGlobalPeer(devices[maxRowsPerIdentity].peerId))
	require.Empty(t, fx.ps.addrs[devices[0].peerId])
}

// A peer that left every space is forgotten once past the disable
// threshold; one still fresh keeps its record.
func TestGlobalForgetsDisabledOrphans(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{})
	a := newTestPeer(t, "a")
	old := newTestPeer(t, "old")
	sp := fx.space(a, old)
	sp.kv.put(a, a.ticket, fx.now)
	sp.kv.put(old, old.ticket, fx.now.Add(-40*24*time.Hour))
	fx.run(t)
	fx.g.SpaceLoaded("s1", sp)
	fx.drain(t)
	_, ok := fx.status.Get(old.peerId)
	require.True(t, ok)
	fx.g.SpaceUnloaded("s1")
	_, ok = fx.status.Get(old.peerId)
	require.False(t, ok, "disabled orphan forgotten")
	_, ok = fx.status.Get(a.peerId)
	require.True(t, ok, "fresh orphan kept for its next row")
}

// A row arriving through the apply path is a sign of life regardless of
// the writer's clock, as long as its timestamp is within a day of ours;
// older rows keep their own timestamp and far-future ones clamp to now.
// Reconcile keeps row timestamps.
func TestGlobalLiveRowClockSkew(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{})
	behind := newTestPeer(t, "behind") // clock 2 h behind, row arrives live
	stale := newTestPeer(t, "stale")   // row 3 days old, arrives live
	ahead := newTestPeer(t, "ahead")   // clock far ahead, arrives live
	stored := newTestPeer(t, "stored") // same 2 h skew, but read by reconcile
	sp := fx.space(behind, stale, ahead, stored)
	sp.kv.put(stored, stored.ticket, fx.now.Add(-2*time.Hour))
	fx.run(t)
	fx.g.SpaceLoaded("s1", sp)
	fx.drain(t)
	require.Equal(t, fx.now.Add(-2*time.Hour), fx.status.LastSeen(stored.peerId), "reconcile keeps the row timestamp")
	require.Equal(t, TierStale, fx.status.Tier(stored.peerId))

	row := func(p testPeer, at time.Time) innerstorage.KeyValue {
		return innerstorage.KeyValue{Key: RecordKey, PeerId: p.peerId, Identity: p.identity, TimestampMicro: at.UnixMicro(), Value: innerstorage.Value{Value: []byte(p.ticket)}}
	}
	fx.handler("s1")(decrypt, []innerstorage.KeyValue{
		row(behind, fx.now.Add(-2*time.Hour)),
		row(stale, fx.now.Add(-3*24*time.Hour)),
		row(ahead, fx.now.Add(30*24*time.Hour)),
	})
	fx.drain(t)
	require.Equal(t, fx.now, fx.status.LastSeen(behind.peerId))
	require.Equal(t, TierActive, fx.status.Tier(behind.peerId))
	require.Equal(t, fx.now.Add(-3*24*time.Hour), fx.status.LastSeen(stale.peerId))
	require.Equal(t, TierStale, fx.status.Tier(stale.peerId))
	require.Equal(t, fx.now, fx.status.LastSeen(ahead.peerId), "far-future rows clamp to now")
}

// A device that holds no space yet — a restore working off the
// persisted account record — dials its own devices instead of waiting
// for a space it can only get from them.
func TestConnectorDialsAccountPeersWithoutSpaces(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{MaxConnections: 2, DialTimeout: 50 * time.Millisecond})
	sib := newTestPeer(t, "sibling")
	dialed := make(chan string, 4)
	fx.pool.dialFn = func(_ context.Context, id string) (peer.Peer, error) {
		select {
		case dialed <- id:
		default:
		}
		return nil, errors.New("no answer")
	}
	fx.run(t)

	// the account record named a sibling; no space is loaded
	fx.store.UpdateAccountPeer(sib.peerId)
	fx.book.SetTicket(sib.peerId, sib.ticket)
	fx.status.Seen(sib.peerId, fx.clock())
	fx.g.conn.wakeUp()

	select {
	case id := <-dialed:
		require.Equal(t, sib.peerId, id)
	case <-time.After(5 * time.Second):
		t.Fatal("a sibling known only through the account record was never dialed")
	}
	require.Empty(t, fx.g.LoadedSpaceIds())
}

// A space loading after boot re-plans at once instead of waiting out
// the connector's idle check.
func TestSpaceLoadWakesConnector(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{MaxConnections: 2, DialTimeout: 50 * time.Millisecond})
	a := newTestPeer(t, "a")
	dialed := make(chan string, 4)
	fx.pool.dialFn = func(_ context.Context, id string) (peer.Peer, error) {
		select {
		case dialed <- id:
		default:
		}
		return nil, errors.New("no answer")
	}
	fx.run(t)
	sp := fx.space(a)
	sp.kv.put(a, a.ticket, fx.now)
	fx.g.SpaceLoaded("s1", sp)

	select {
	case id := <-dialed:
		require.Equal(t, a.peerId, id)
	case <-time.After(5 * time.Second):
		t.Fatal("the peer of a freshly loaded space was never dialed")
	}
}

// demandFixture is a running layer with space s1 covered by a connected
// peer, so the connector has nothing to dial on its own, and a dial
// that succeeds unless fail names the peer.
type demandFixture struct {
	*globalFixture
	sp    *fakeSpace
	cover testPeer
	failM sync.Mutex
	fail  map[string]bool
}

func newDemandFixture(t *testing.T, cfg config.GlobalP2P, peers ...testPeer) *demandFixture {
	t.Helper()
	fx := &demandFixture{globalFixture: newGlobalFixture(t, cfg), fail: map[string]bool{}}
	fx.cover = newTestPeer(t, "cover")
	fx.sp = fx.space(append(peers, fx.cover)...)
	fx.sp.kv.put(fx.cover, fx.cover.ticket, fx.now)
	fx.pool.dialFn = func(_ context.Context, id string) (peer.Peer, error) {
		fx.failM.Lock()
		defer fx.failM.Unlock()
		if fx.fail[id] {
			return nil, errors.New("nobody home")
		}
		return irohPeer(id), nil
	}
	fx.connect(fx.cover.peerId)
	return fx
}

// start loads the space once the test has written its rows. The
// connector is parked until every row is folded in: a plan made on half
// of them finds the space uncovered and dials for it.
func (fx *demandFixture) start(t *testing.T) {
	t.Helper()
	sdkp2p.SetPowerHint(sdkp2p.PowerLow)
	t.Cleanup(func() { sdkp2p.SetPowerHint(sdkp2p.PowerNormal) })
	fx.run(t)
	fx.g.SpaceLoaded("s1", fx.sp)
	fx.drain(t)
	sdkp2p.SetPowerHint(sdkp2p.PowerNormal)
}

func (fx *demandFixture) setFail(id string, fail bool) {
	fx.failM.Lock()
	fx.fail[id] = fail
	fx.failM.Unlock()
}

func (fx *demandFixture) dials() []string {
	fx.pool.mu.Lock()
	defer fx.pool.mu.Unlock()
	return append([]string(nil), fx.pool.dials...)
}

func demandCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// A covered space gets no dial from the cover, so a peer outside it is
// reached only when somebody asks: the demand dials it, answers as soon
// as the connection is live, and gives it the short TTL.
func TestConnectorDialsOnDemandBeyondTheCover(t *testing.T) {
	b := newTestPeer(t, "b")
	fx := newDemandFixture(t, config.GlobalP2P{}, b)
	fx.sp.kv.put(b, b.ticket, fx.now.Add(-time.Minute))
	fx.start(t)
	time.Sleep(100 * time.Millisecond)
	require.Empty(t, fx.dials(), "the cover is satisfied: nothing is dialed unasked")

	start := time.Now()
	id, connected := fx.g.ConnectOne(demandCtx(t), "s1", "", []string{fx.cover.peerId})
	require.True(t, connected)
	require.Equal(t, b.peerId, id)
	require.Less(t, time.Since(start), refusedWindow, "the answer does not wait out the refusal window")
	require.Equal(t, []string{b.peerId}, fx.dials())
	require.True(t, fx.g.connected(b.peerId))
	p, err := fx.pool.Pick(context.Background(), b.peerId)
	require.NoError(t, err)
	require.Equal(t, int64(demandPeerTTL), p.(*fakePeer).ttl.Load())
}

// A connected peer the caller has not asked is the answer, with no dial.
func TestConnectorDemandAnswersWithAConnectedPeer(t *testing.T) {
	b := newTestPeer(t, "b")
	fx := newDemandFixture(t, config.GlobalP2P{}, b)
	fx.sp.kv.put(b, b.ticket, fx.now.Add(-time.Minute))
	fx.start(t)

	id, connected := fx.g.ConnectOne(demandCtx(t), "s1", "", nil)
	require.True(t, connected)
	require.Equal(t, fx.cover.peerId, id)
	require.Empty(t, fx.dials())
}

// The file's author is the likeliest holder: its devices are dialed
// before fresher peers of other members, then this account's own.
func TestConnectorDemandPrefersTheAuthorsDevices(t *testing.T) {
	other := newTestPeer(t, "other")
	author := newTestPeer(t, "author")
	fx := newDemandFixture(t, config.GlobalP2P{MaxDialsPerMinute: 60}, other, author)
	own := newTestPeer(t, fx.self.identity)
	fx.sp.kv.put(other, other.ticket, fx.now)
	fx.sp.kv.put(own, own.ticket, fx.now.Add(-time.Hour))
	fx.sp.kv.put(author, author.ticket, fx.now.Add(-2*time.Hour))
	fx.start(t)

	skip := []string{fx.cover.peerId}
	for _, want := range []testPeer{author, own, other} {
		id, connected := fx.g.ConnectOne(demandCtx(t), "s1", "author", skip)
		require.True(t, connected)
		require.Equal(t, want.peerId, id)
		skip = append(skip, id)
	}
	id, _ := fx.g.ConnectOne(demandCtx(t), "s1", "author", skip)
	require.Empty(t, id, "no candidate is left")
	require.Equal(t, []string{author.peerId, own.peerId, other.peerId}, fx.dials())
}

// A demand costs one dial: a dial in vain is the answer, and the peer
// is then left alone by demands until demandRetry has passed.
func TestConnectorDemandSkipsARecentlyFailedPeer(t *testing.T) {
	b := newTestPeer(t, "b")
	c := newTestPeer(t, "c")
	fx := newDemandFixture(t, config.GlobalP2P{MaxDialsPerMinute: 60}, b, c)
	fx.sp.kv.put(b, b.ticket, fx.now)
	fx.sp.kv.put(c, c.ticket, fx.now.Add(-time.Minute))
	fx.setFail(b.peerId, true)
	fx.start(t)

	skip := []string{fx.cover.peerId}
	id, connected := fx.g.ConnectOne(demandCtx(t), "s1", "", skip)
	require.Equal(t, b.peerId, id)
	require.False(t, connected, "b did not answer")
	require.Equal(t, []string{b.peerId}, fx.dials())

	// Not in skip, yet not dialed again: it failed a moment ago.
	id, connected = fx.g.ConnectOne(demandCtx(t), "s1", "", skip)
	require.Equal(t, c.peerId, id)
	require.True(t, connected)
	skip = append(skip, c.peerId)
	id, _ = fx.g.ConnectOne(demandCtx(t), "s1", "", skip)
	require.Empty(t, id)
	require.Equal(t, []string{b.peerId, c.peerId}, fx.dials())

	fx.setFail(b.peerId, false)
	fx.advance(demandRetry + time.Second)
	id, connected = fx.g.ConnectOne(demandCtx(t), "s1", "", skip)
	require.True(t, connected)
	require.Equal(t, b.peerId, id)
}

// Demand connections take at most half of the room kept for inbound
// ones.
func TestConnectorDemandLeavesInboundHeadroom(t *testing.T) {
	require.Equal(t, 8, demandCeiling(config.GlobalP2P{}.WithDefaults()))
	require.Equal(t, 4, demandCeiling(config.GlobalP2P{MaxConnections: 4, MaxInbound: 1}), "no room to spare: none taken")

	b := newTestPeer(t, "b")
	c := newTestPeer(t, "c")
	fx := newDemandFixture(t, config.GlobalP2P{MaxConnections: 1, MaxInbound: 2, MaxDialsPerMinute: 60}, b, c)
	fx.sp.kv.put(b, b.ticket, fx.now)
	fx.sp.kv.put(c, c.ticket, fx.now)
	fx.start(t)

	skip := []string{fx.cover.peerId}
	id, connected := fx.g.ConnectOne(demandCtx(t), "s1", "", skip)
	require.True(t, connected)
	require.Equal(t, 2, fx.g.liveCount())

	id, _ = fx.g.ConnectOne(demandCtx(t), "s1", "", append(skip, id))
	require.Empty(t, id, "at the ceiling nothing is dialed")
	require.Len(t, fx.dials(), 1)
	require.True(t, fx.ep.filter(c.peerId), "and an inbound connection is still let in")
}

// Demands may spend half of the per-minute dials. One that waits for
// the budget does not hold up a demand that needs no dial, and a caller
// whose deadline comes first is told at once.
func TestConnectorDemandSharesTheDialBudget(t *testing.T) {
	b := newTestPeer(t, "b")
	c := newTestPeer(t, "c")
	fx := newDemandFixture(t, config.GlobalP2P{MaxDialsPerMinute: 2}, b, c)
	fx.sp.kv.put(b, b.ticket, fx.now)
	fx.sp.kv.put(c, c.ticket, fx.now)
	fx.start(t)

	skip := []string{fx.cover.peerId}
	id, connected := fx.g.ConnectOne(demandCtx(t), "s1", "", skip)
	require.True(t, connected)
	skip = append(skip, id)
	// the connector records the attempt when it leaves that dial's
	// refusal window; until then it serves nothing
	require.Eventually(t, func() bool {
		rec, _ := fx.status.Get(id)
		return !rec.LastAttempt.IsZero()
	}, 2*refusedWindow, 10*time.Millisecond)

	// The demands' one dial of the minute is spent: a caller with a
	// deadline is refused at once, with a dial still left for the cover.
	start := time.Now()
	id, _ = fx.g.ConnectOne(demandCtx(t), "s1", "", skip)
	require.Empty(t, id)
	require.Less(t, time.Since(start), time.Second)
	require.Len(t, fx.dials(), 1)

	// A caller without a deadline waits for the budget...
	waiting, stop := context.WithCancel(context.Background())
	defer stop()
	go fx.g.ConnectOne(waiting, "s1", "", skip)
	require.Eventually(t, func() bool {
		fx.g.conn.mu.Lock()
		defer fx.g.conn.mu.Unlock()
		return len(fx.g.conn.demands) == 1
	}, time.Second, 5*time.Millisecond)
	// ...and does not block the one behind it, which a connected peer
	// answers.
	start = time.Now()
	_, connected = fx.g.ConnectOne(demandCtx(t), "s1", "", nil)
	require.True(t, connected)
	require.Less(t, time.Since(start), time.Second)
	require.Len(t, fx.dials(), 1)

	fx.advance(rateWindow + time.Second)
	fx.g.conn.wakeUp()
	require.Eventually(t, func() bool { return len(fx.dials()) == 2 }, 5*time.Second, 5*time.Millisecond,
		"the waiting demand dials once the budget is back")
}

// The power hint means no global dials, a demand's included; a peer
// that is connected already still answers.
func TestConnectorDemandHonoursThePowerHint(t *testing.T) {
	b := newTestPeer(t, "b")
	fx := newDemandFixture(t, config.GlobalP2P{}, b)
	fx.sp.kv.put(b, b.ticket, fx.now)
	fx.start(t)
	sdkp2p.SetPowerHint(sdkp2p.PowerLow)
	require.Eventually(t, func() bool { return sdkp2p.PowerHint(fx.g.conn.power.Load()) == sdkp2p.PowerLow }, time.Second, 5*time.Millisecond)

	id, _ := fx.g.ConnectOne(demandCtx(t), "s1", "", []string{fx.cover.peerId})
	require.Empty(t, id)
	require.Empty(t, fx.dials())

	id, connected := fx.g.ConnectOne(demandCtx(t), "s1", "", nil)
	require.True(t, connected)
	require.Equal(t, fx.cover.peerId, id)
}

// A layer that is not running answers at once and queues nothing.
func TestConnectorDemandOnAStoppedLayer(t *testing.T) {
	b := newTestPeer(t, "b")
	fx := newDemandFixture(t, config.GlobalP2P{}, b)

	start := time.Now()
	id, _ := fx.g.ConnectOne(demandCtx(t), "s1", "", nil)
	require.Empty(t, id)
	require.Less(t, time.Since(start), time.Second, "not started")

	fx.start(t)
	require.NoError(t, fx.g.Close(context.Background()))
	start = time.Now()
	id, _ = fx.g.ConnectOne(demandCtx(t), "s1", "", nil)
	require.Empty(t, id)
	require.Less(t, time.Since(start), time.Second, "closed")
	require.Empty(t, fx.g.conn.demands)
}

func TestConnectorPauseCancelsInflightAndResumesCleanly(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{
		MaxConnections:    2,
		MaxDialsPerMinute: 10,
		DialTimeout:       5 * time.Second,
	})
	other := newTestPeer(t, "other")
	kv := newFakeKV(fx.self, fx.clock)
	kv.put(other, other.ticket, fx.now)
	sp := &fakeSpace{kv: kv, canWrite: true, members: map[string]bool{fx.self.identity: true, other.identity: true}}

	dialStarted := make(chan struct{}, 1)
	dialCanceled := make(chan struct{}, 1)
	var allowDial atomic.Bool
	fx.pool.dialFn = func(ctx context.Context, id string) (peer.Peer, error) {
		if !allowDial.Load() {
			select {
			case dialStarted <- struct{}{}:
			default:
			}
			<-ctx.Done()
			select {
			case dialCanceled <- struct{}{}:
			default:
			}
			return nil, ctx.Err()
		}
		return irohPeer(id), nil
	}

	fx.run(t)
	fx.g.SpaceLoaded("s1", sp)

	select {
	case <-dialStarted:
	case <-time.After(3 * time.Second):
		require.FailNow(t, "initial cover dial did not start")
	}

	// Pause cancels the in-flight dial without punishing StatusBook failures.
	fx.g.PauseConnector()
	assert.True(t, fx.g.ConnectorPaused())
	select {
	case <-dialCanceled:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "PauseConnector did not cancel in-flight dial")
	}

	// Demands answer empty while paused and cover does not dial.
	dialsAfterPause := fx.pool.dialCount()
	id, connected := fx.g.ConnectOne(demandCtx(t), "s1", "", nil)
	assert.Empty(t, id)
	assert.False(t, connected)
	time.Sleep(80 * time.Millisecond)
	assert.Equal(t, dialsAfterPause, fx.pool.dialCount())
	rec, _ := fx.status.Get(other.peerId)
	assert.Zero(t, rec.Failures, "pause-cancelled dial must not increment failure count")

	// Seed a long backoff and a pending/live mark, then verify PauseConnector clears live/pending
	// and WakeConnector clears active-peer retry timers and redials immediately.
	oldPeer := fx.connect(other.peerId)
	fx.g.markPending("pending-peer")
	fx.g.PauseConnector()
	require.Eventually(t, oldPeer.IsClosed, 2*time.Second, 10*time.Millisecond)
	assert.False(t, fx.g.connected(other.peerId))
	assert.False(t, fx.g.connected("pending-peer"))

	fx.g.conn.mu.Lock()
	fx.g.conn.next[other.peerId] = fx.now.Add(10 * time.Minute)
	fx.g.conn.mu.Unlock()

	allowDial.Store(true)
	fx.g.WakeConnector()
	assert.False(t, fx.g.ConnectorPaused())
	require.Eventually(t, func() bool {
		return fx.g.connected(other.peerId)
	}, 5*time.Second, 20*time.Millisecond, "WakeConnector must clear backoff and redial immediately")

	// A space loaded while the iroh ticket is empty publishes once NotifyTicketReady fires.
	fx.ep.setTicket("")
	kv2 := newFakeKV(fx.self, fx.clock)
	sp2 := &fakeSpace{kv: kv2, canWrite: true, members: map[string]bool{fx.self.identity: true}}
	fx.g.SpaceLoaded("s2", sp2)
	require.Eventually(t, fx.g.needPublish.Load, 3*time.Second, 10*time.Millisecond)
	assert.Zero(t, kv2.setCount())

	fx.ep.mu.Lock()
	fx.ep.ticket = fx.self.ticket
	fx.ep.mu.Unlock()
	fx.g.NotifyTicketReady()
	require.Eventually(t, func() bool {
		return kv2.setCount() == 1
	}, 3*time.Second, 10*time.Millisecond, "NotifyTicketReady must publish space loaded while ticket was empty")

	// Quick PauseConnector -> WakeConnector while an in-flight dial unwinds late
	// must neither record a StatusBook failure nor install backoff (pauseGen guard).
	releaseLate := make(chan struct{})
	lateStarted := make(chan struct{}, 1)
	lateDone := make(chan struct{}, 1)
	var lateOnce sync.Once
	fx.pool.mu.Lock()
	fx.pool.dialFn = func(ctx context.Context, id string) (peer.Peer, error) {
		var isFirst bool
		lateOnce.Do(func() { isFirst = true })
		if isFirst {
			lateStarted <- struct{}{}
			<-ctx.Done()
			<-releaseLate
			lateDone <- struct{}{}
			return nil, ctx.Err()
		}
		return irohPeer(id), nil
	}
	fx.pool.mu.Unlock()
	fx.g.PauseConnector()
	fx.g.WakeConnector()
	select {
	case <-lateStarted:
	case <-time.After(3 * time.Second):
		require.FailNow(t, "late-unwinding dial did not start")
	}
	fx.g.PauseConnector()
	fx.g.WakeConnector()
	close(releaseLate)
	select {
	case <-lateDone:
	case <-time.After(3 * time.Second):
		require.FailNow(t, "late-unwinding dial did not exit")
	}
	require.Eventually(t, func() bool {
		return fx.g.connected(other.peerId)
	}, 5*time.Second, 20*time.Millisecond, "connector must still redial without backoff after late-unwinding dial")
	rec, _ = fx.status.Get(other.peerId)
	assert.Zero(t, rec.Failures, "late-unwinding pause-aborted dial must not increment failure count")
}

func TestWakeConnectorPreservesDormantAndStaleTimers(t *testing.T) {
	fx := newGlobalFixture(t, config.GlobalP2P{MaxConnections: 2, MaxDialsPerMinute: 60, DialTimeout: time.Second})
	dormant := newTestPeer(t, "dormant")
	stale := newTestPeer(t, "stale")
	kv := newFakeKV(fx.self, fx.clock)
	kv.put(dormant, dormant.ticket, fx.now.Add(-10*24*time.Hour))
	kv.put(stale, stale.ticket, fx.now.Add(-3*time.Hour))
	sp := &fakeSpace{
		kv:       kv,
		canWrite: true,
		members:  map[string]bool{fx.self.identity: true, dormant.identity: true, stale.identity: true},
	}
	fx.pool.dialFn = func(context.Context, string) (peer.Peer, error) { return nil, errors.New("offline") }

	fx.run(t)
	fx.g.SpaceLoaded("s1", sp)
	require.Eventually(t, func() bool {
		fx.g.conn.mu.Lock()
		defer fx.g.conn.mu.Unlock()
		_, hasDormant := fx.g.conn.next[dormant.peerId]
		_, hasStale := fx.g.conn.next[stale.peerId]
		return fx.pool.dialCount() == 2 && hasDormant && hasStale
	}, 3*time.Second, 5*time.Millisecond)
	assert.Equal(t, TierDormant, fx.status.Tier(dormant.peerId))
	assert.Equal(t, TierStale, fx.status.Tier(stale.peerId))

	// Repeated background pauses and foreground wakes within minutes must
	// not clear dormant/stale backoff timers or re-dial those peers.
	for range 5 {
		fx.advance(time.Minute)
		fx.g.PauseConnector()
		fx.g.WakeConnector()
		time.Sleep(40 * time.Millisecond)
	}
	assert.Equal(t, 2, fx.pool.dialCount(), "dormant and stale peers must keep their slow probe timers across wakes")
}

func TestGlobalReopenTwoRelaysSettlesWithoutChurn(t *testing.T) {
	t.Run("pending publish waits for settled ticket", func(t *testing.T) {
		fx := newGlobalFixture(t, config.GlobalP2P{})
		fx.g.publishDebounce = 250 * time.Millisecond
		fx.g.relayChangeDebounce = 250 * time.Millisecond
		tickA := mintTicket(t, fx.self.peerId, "https://relay-de.test")
		tickB := mintTicket(t, fx.self.peerId, "https://relay-fr.test")

		spExisting := fx.space()
		spExisting.kv.put(fx.self, tickB, fx.now)
		spNew := fx.space()

		fx.ep.setTicket("")
		<-fx.ep.updates
		fx.run(t)

		fx.g.SpaceLoaded("existing", spExisting)
		fx.g.SpaceLoaded("new", spNew)
		fx.drain(t)
		assert.Zero(t, spExisting.kv.setCount())
		assert.Zero(t, spNew.kv.setCount())

		for _, tk := range []string{tickA, tickB} {
			fx.ep.setTicket(tk)
			fx.g.NotifyTicketReady()
			time.Sleep(80 * time.Millisecond)
		}
		require.Eventually(t, func() bool {
			return spNew.kv.setCount() == 1
		}, 2*time.Second, 15*time.Millisecond, "new space must publish once after ticket settles")
		time.Sleep(350 * time.Millisecond)
		assert.Zero(t, spExisting.kv.setCount(), "existing space already holding settled ticket must write nothing")
		assert.Equal(t, 1, spNew.kv.setCount(), "new space must write only the settled ticket, not the transient relay")
		assert.False(t, fx.g.needPublish.Load(), "needPublish must be cleared after settled publish")
		spNew.kv.mu.Lock()
		gotTicket := string(spNew.kv.rows[fx.self.peerId].Value.Value)
		spNew.kv.mu.Unlock()
		assert.Equal(t, tickB, gotTicket, "new space must store the settled ticket")
	})

	t.Run("return through far relay back to near relay writes nothing", func(t *testing.T) {
		fx := newGlobalFixture(t, config.GlobalP2P{})
		fx.g.publishDebounce = publishDebounce
		fx.g.relayChangeDebounce = relayChangeDebounce
		far := mintTicket(t, fx.self.peerId, "https://relay-de.test")
		near := mintTicket(t, fx.self.peerId, "https://relay-fr.test")

		fx.ep.setTicket(near)
		<-fx.ep.updates
		fx.run(t)

		spaces := make([]*fakeSpace, 3)
		for i := range spaces {
			spaces[i] = fx.space()
			spaces[i].kv.put(fx.self, near, fx.now)
			fx.g.SpaceLoaded(string(rune('a'+i)), spaces[i])
		}
		fx.drain(t)

		fx.g.PauseConnector()
		fx.ep.mu.Lock()
		fx.ep.ticket = ""
		fx.ep.mu.Unlock()
		fx.g.ResetLive()
		time.Sleep(50 * time.Millisecond)
		fx.g.WakeConnector()
		time.Sleep(130 * time.Millisecond)
		fx.ep.setTicket(far)
		fx.g.NotifyTicketReady()
		time.Sleep(3120 * time.Millisecond)
		fx.ep.setTicket(near)
		fx.g.NotifyTicketReady()
		time.Sleep(3500 * time.Millisecond)

		for _, sp := range spaces {
			assert.Zero(t, sp.kv.setCount(), "returning to the same home relay after a transient far relay must write nothing")
		}
		assert.False(t, fx.g.needPublish.Load())
		assert.False(t, fx.g.ticketSettling.Load())
	})
}
