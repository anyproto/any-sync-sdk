package anysyncx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync/accountservice"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/debugstat"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/auth/authclient"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/acl/aclclient"
	"github.com/anyproto/any-sync/commonspace/acl/aclwaiter"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/acl/recordverifier"
	"github.com/anyproto/any-sync/commonspace/pubsub"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/commonspace/sync/syncdeps"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/coordinator/inboxclient"
	"github.com/anyproto/any-sync/coordinator/nodeconfsource"
	"github.com/anyproto/any-sync/coordinator/subscribeclient"
	"github.com/anyproto/any-sync/net/peerobserver"
	"github.com/anyproto/any-sync/net/peerservice"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/net/rpc/server"
	"github.com/anyproto/any-sync/net/secureservice"
	"github.com/anyproto/any-sync/net/streampool"
	"github.com/anyproto/any-sync/net/transport"
	"github.com/anyproto/any-sync/node/nodeclient"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/nodeconf/nodeconfstore"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/anyproto/any-sync/util/syncqueues"
	"github.com/cheggaaa/mb/v3"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/auth"
	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/files/filep2p"
	filestore "github.com/anyproto/any-sync-sdk/internal/files/store"
	"github.com/anyproto/any-sync-sdk/internal/logx"
	"github.com/anyproto/any-sync-sdk/internal/p2p"
	"github.com/anyproto/any-sync-sdk/internal/p2p/account"
	"github.com/anyproto/any-sync-sdk/internal/syncstatus"
	sdkp2p "github.com/anyproto/any-sync-sdk/p2p"
	"github.com/anyproto/any-sync-sdk/space"
)

// App is the running any-sync app plus the components downstream
// packages need to reach. Constructed by New, torn down by Close.
type App struct {
	a *app.App

	spaceService commonspace.SpaceService
	coord        coordinatorclient.CoordinatorClient
	streamPool   streampool.StreamPool
	joining      aclclient.AclJoiningClient
	nodes        NodeClient
	inbox        inboxclient.InboxClient

	// inboxReceiver holds the live push callback installed by the inbox
	// notifier. The forwarder registered before app.Start delegates to
	// it; nil until the notifier calls OnInboxMessage, so early pushes
	// (before the notifier starts) are dropped — the notifier's initial
	// poll catches anything missed.
	inboxReceiver atomic.Pointer[InboxMessageHandler]

	sync          *spaceSyncHandler
	stream        *streamHandler
	reconnect     *reconnector
	tree          *treeManagerAdapter
	storage       *storageProvider
	discoveryKeys *discoveryKeySource
	nodeConf      nodeconf.Service
	peerStore     *p2p.PeerStore
	p2pServer     *p2pServer
	discovery     *p2p.Discovery
	exchange      *p2p.Exchange
	fileP2PServer *filep2p.Server
	addrBook      *p2p.AddrBook
	// global is the internet-wide p2p layer; nil when cfg.P2P.Global is
	// off. iroh is the reopenable iroh transport wrapper, nil when off.
	global *p2p.Global
	iroh   *managedIroh

	// p2pEnabled / globalEnabled are cfg.P2P.IsEnabled() and
	// cfg.P2P.Global.IsEnabled(), captured for the status surfaces.
	p2pEnabled    bool
	globalEnabled bool

	spaceCache *spaceCache
	// loads holds the ids whose load is in flight.
	loads     *loadSet
	headCache *HeadCache

	syncStatus *syncstatus.Service

	// kvHandlers fans applied key-value writes out per space — see
	// kvdispatcher.go. Guarded by kvMu.
	kvMu       sync.RWMutex
	kvHandlers map[string][]*kvHandlerReg

	// syncers indexes the tree syncer of each loaded space. parked keeps
	// each space's parked trees across reloads; ForgetParked drops them.
	// syncJobsClosed refuses the registration of later loads.
	syncersMu      sync.Mutex
	syncers        map[string]*treeSyncerAdapter
	parked         map[string]*parkedSet
	syncJobsClosed bool
	// treeLimits is the per-peer request budget every space's tree
	// syncer takes from: a peer caps a client's requests across all
	// its spaces.
	treeLimits *peerLimits

	keys *accountdata.AccountKeys

	// guestKeyFn resolves the shared guest identity for a guest-mode
	// space (nil for regular spaces). Set once by sdk.Open after the
	// tech space is up; loadSpaceForCache consults it to open guest
	// spaces signing as that identity. Atomic — space loads can race
	// the wiring during boot, in which case they resolve nil (guest
	// rows aren't eager-loaded before the fn is set).
	guestKeyFn atomic.Pointer[func(spaceId string) (crypto.PrivKey, error)]

	// spaceHooks is the upper layer's part of a space load.
	spaceHooks atomic.Pointer[SpaceHooks]

	// selectiveTreeTypes is cfg.Sync.TreeTypes — the selective-sync
	// tree-type allowlist. Empty = sync and materialize everything.
	selectiveTreeTypes []string

	// headless is cfg.Headless — embedded-backend mode. Gates boot
	// behavior in sdk.Open, the tech space's local-only marking, and
	// skipping user-inbox components (subscribeclient/inboxclient).
	headless bool

	// localOnly pins spaces to this device — no node subscribe, no
	// push, no coordinator receipt. See localOnlySpaces.
	localOnly *localOnlySpaces

	// cred asks the coordinator for space receipts.
	cred *credentialProvider
	// onNodeRound is told each head-sync round a tree node answered.
	onNodeRound atomic.Pointer[func(spaceId string)]

	// pubsub is the commonspace/pubsub engine (ephemeral, ACL-gated
	// pub/sub). Registered as an app component; reached through the
	// PubSub* pass-throughs.
	pubsub pubsub.Service

	auth              authclient.Client
	pushGate          syncdeps.PushGate
	peerManagers      *peerManagerProvider
	onAuthWake        atomic.Pointer[func()]
	authWake          *mb.MB[struct{}]
	authResumeWake    *mb.MB[struct{}]
	authCancel        context.CancelFunc
	authUnsub         func()
	authDone          chan struct{}
	authResumeDone    chan struct{}
	authStopOnce      sync.Once
	authMu            sync.Mutex
	authPrevDefault   bool
	authPrevSpaces    map[string]bool
	authResumePending map[string]commonspace.Space

	authReceiptMu          sync.Mutex
	authLastReceipt        []byte
	authWithheldMu         sync.Mutex
	authWithheld           map[string]uint64
	authWithheldNext       uint64
	authChangeSeq          atomic.Uint64
	authClockOffsetSec     atomic.Int64
	lastCoordDeniedRefresh atomic.Int64
	lastManualAuthRefresh  atomic.Int64
}

var appLog = logger.NewNamed("anysyncx.app")

// componentWrap, when set, may replace the coordinator client, the node
// client and the joining client as New registers them. Test seam: a
// test stands in for a network that is not there.
var componentWrap atomic.Pointer[func(app.Component) app.Component]

// WrapComponentsForTest installs wrap for every App built until the
// returned func is called. Call it before opening the SDK.
func WrapComponentsForTest(wrap func(app.Component) app.Component) (restore func()) {
	prev := componentWrap.Swap(&wrap)
	return func() { componentWrap.Store(prev) }
}

func wrapComponent(c app.Component) app.Component {
	if wrap := componentWrap.Load(); wrap != nil {
		return (*wrap)(c)
	}
	return c
}

// New brings up the any-sync app. Order matters: keys first (provider
// may block on user input), then nodeconf parsing, then component
// registration mirroring the legacy bootstrap order.
//
// Logger setup is the caller's job — call (logger.Config{}).ApplyGlobal
// once before Open. We intentionally don't touch the global logger here
// because ApplyGlobal mutates named-logger structs in place, and a
// second Open in the same process would race goroutines from the first
// SDK that are already using those loggers.
func New(ctx context.Context, cfg config.Config, provider auth.Provider) (*App, error) {
	keys, err := loadAccountKeys(ctx, provider)
	if err != nil {
		return nil, err
	}
	nodeConf, err := parseNodeConf(cfg.Network.NodeConfYAML)
	if err != nil {
		return nil, err
	}

	cfgAdapter := newConfig(cfg, nodeConf)
	accountAdapter := newAccount(keys)
	storage := newStorageProvider(cfg.Storage.DataDir)
	storage.durable = cfg.Storage.DurableSpaceCommits
	sync := newSpaceSyncHandler()
	stream := newStreamHandler(sync)
	tree := newTreeManager()
	tree.registry = runtimeRegistry{h: sync}
	localOnly := newLocalOnlySpaces()
	peerStore := p2p.NewPeerStore()
	stream.peers = peerStore
	addrBook := p2p.NewAddrBook()
	// advertisedSpaceIds is the set the p2p exchange discloses and
	// serves: every locally-stored space EXCEPT local-only ones, which
	// are pinned to this device and must never reach the network (see
	// localOnlySpaces).
	advertisedSpaceIds := func() []string {
		all := storage.AllSpaceIds()
		out := all[:0]
		for _, id := range all {
			if !localOnly.has(id) {
				out = append(out, id)
			}
		}
		return out
	}
	// Discovery keys for the v2 token exchange: derived from each
	// space's first ACL read key, cached in memory. Spaces whose ACL
	// isn't readable yet are skipped until it syncs in.
	discoveryKeys := newDiscoveryKeySource(storage, keys)
	// pubsub engine + its Deps adapters. The adapters are late-bound to
	// the App below (their methods only run post-Start); the engine is
	// registered as a component so the app drives its lifecycle.
	psPeers := &pubsubPeers{}
	psCrypto := &pubsubCrypto{}
	psMembership := &pubsubMembership{}
	psvc := pubsub.New(pubsub.Deps{
		Membership: psMembership,
		Crypto:     psCrypto,
		Peers:      psPeers,
		OnStatus:   psPeers.onStatus,
	})
	// A handshaked local peer's shared space set changed — head-sync
	// whatever we share with it right away rather than on the next
	// diff tick, and re-push pubsub interest so the fresh LAN peer
	// starts relaying to us before the engine's next resync tick.
	exchange := p2p.NewExchange(keys.PeerId, peerStore, advertisedSpaceIds, discoveryKeys.DiscoveryKeys, func(_ string, spaceIds []string) {
		sync.SyncSpaces(spaceIds)
		for _, id := range spaceIds {
			pubsubSyncInterest(psvc, id)
		}
	})
	exchange.SetAccountKeysFn(discoveryKeys.AccountDiscoveryKeys)
	// Resolve the effective p2p config. Headless mode defaults p2p off
	// (see Config.ResolveP2P): an embedded backend has no reason to
	// announce itself over mDNS or accept LAN peers.
	p2pCfg := cfg.ResolveP2P()
	p2pSrv := newP2PServer(p2pCfg, cfg.Storage.DataDir)
	// Global p2p: liveness records persist across restarts; the layer
	// itself (records, connector, inbound gate) exists only when on.
	globalCfg := p2pCfg.Global
	globalEnabled := globalCfg.IsEnabled()
	if err := globalCfg.Validate(); err != nil {
		return nil, fmt.Errorf("anysyncx: %w", err)
	}
	statusBook := p2p.NewStatusBook(filepath.Join(cfg.Storage.DataDir, p2pPeersFileName), p2p.ThresholdsFrom(globalCfg))
	peerStore.SetStatus(statusBook)
	var (
		global *p2p.Global
		subs   *globalSubs
	)
	peerManagers := newPeerManagerProvider(localOnly, peerStore, globalPeersOrNil(peerStore, globalEnabled), globalCfg.MaxConnections)
	if globalEnabled {
		global = p2p.NewGlobal(globalCfg, keys.PeerId, keys.SignKey.GetPublic().Account(), peerStore, statusBook, addrBook)
		// asks from global peers are recorded here and read by the
		// peer managers at send time; a newly connected global peer is
		// asked right away by every node-less space
		subs = newGlobalSubs(globalSubExpiry)
		stream.subs = subs
		peerManagers.subs = subs
		global.SetOnLive(func(string) { peerManagers.wakeGlobalAsks() })
		// The account record: every device of the account registers
		// itself under a key derived from the identity key and resolves
		// its siblings from it — the same path a fresh restore takes.
		if globalCfg.AccountEnabled() {
			signKey, encKey, err := crypto.DeriveDiscoveryKeys(keys.SignKey)
			if err != nil {
				return nil, fmt.Errorf("anysyncx: discovery keys: %w", err)
			}
			acctKeys, err := account.NewKeys(signKey, encKey)
			if err != nil {
				return nil, fmt.Errorf("anysyncx: discovery keys: %w", err)
			}
			acctClient, err := account.NewClient(globalCfg.PkarrRelayURLs)
			if err != nil {
				return nil, fmt.Errorf("anysyncx: %w", err)
			}
			global.SetAccount(acctKeys, acctClient, globalCfg.InsecureRelay, filepath.Join(cfg.Storage.DataDir, accountRecordFileName))
		}
	}
	// A LAN entry that goes away hands the peer's addresses over to its
	// iroh ticket, if any (addr book: LAN xor ticket).
	peerStore.AddSourceObserver(func(src p2p.Source, peerId string, present bool) {
		if src == p2p.SourceLAN && !present {
			addrBook.ClearLAN(peerId)
		}
	})
	discovery := p2p.NewDiscovery(p2pCfg, keys.PeerId, func() (int, bool) {
		return p2pSrv.Port(), p2pSrv.Started()
	}, exchange)
	exchange.SetOwnAddressesFn(func() sdkp2p.OwnAddresses {
		return p2p.CurrentOwnAddresses(p2pSrv.Port())
	})
	// When this device's own space set changes (create, p2p pull,
	// delete) re-handshake known LAN peers so they fold us into the
	// affected spaces' peer sets promptly. Reset the discovery-key
	// negative cache first: a just-pulled space (fresh join) failed
	// derivation moments ago at request time, and its ACL — read key
	// included — arrives with the pull.
	storage.SetOnSetChange(func() {
		discoveryKeys.ResetNegative()
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			exchange.Broadcast(ctx)
		}()
	})

	cred := newCredentialProvider(localOnly)
	// Sync status hears of every pool connection opening or closing
	// (peerservice and pool find the observer at Init) and of a global
	// peer the peer store stops hiding.
	syncStatus := syncstatus.NewService()
	statusBook.SetOnEnable(func(string) { syncStatus.PresenceChanged() })
	presence := &presenceObserver{status: syncStatus}
	a := new(app.App)
	a.Register(cfgAdapter).
		Register(peerobserver.New(presence)).
		Register(accountAdapter).
		Register(debugstat.New()).
		Register(cred).
		Register(nodeconfstore.New()).
		Register(nodeconfsource.New()).
		Register(nodeconf.New()).
		Register(wrapComponent(secureservice.New()))
	registerTransports(a, globalEnabled)
	irohComp, _ := a.Component(transport.IrohCName).(*managedIroh)
	if global != nil && irohComp != nil {
		irohComp.setOnTicketReady(global.NotifyTicketReady)
	}
	var inbox inboxclient.InboxClient
	if !cfg.Headless {
		inbox = inboxclient.New()
	}
	rawNodes := newNodeClient(nil, nil)
	a.Register(peerservice.New()).
		Register(server.New()).
		Register(stream).
		Register(streampool.New()).
		Register(sync).
		Register(pool.New()).
		Register(p2pSrv).
		Register(peerManagers).
		Register(wrapComponent(coordinatorclient.New()))
	var pushGate *trackingPushGate
	if !cfg.Headless {
		pushGate = &trackingPushGate{inner: wrapComponent(authclient.NewPushGate()).(syncdeps.PushGate)}
		a.Register(newReceiptStore(filepath.Join(cfg.Storage.DataDir, receiptsDirName))).
			Register(wrapComponent(authclient.New())).
			Register(pushGate)
	}
	a.Register(wrapComponent(rawNodes)).
		Register(storage).
		Register(tree).
		Register(syncqueues.New()).
		Register(commonspace.New()).
		Register(wrapComponent(aclclient.NewAclJoiningClient()))
	if !cfg.Headless {
		// Headless brokers (e.g. filenode2 embedding the SDK with the node's own
		// peerId) have no user inbox; skipping subscribeclient and inboxclient
		// eliminates the continuous background NotifySubscribe stream collision
		// with the host node's coordinatorclient on coordinator net.Pool.
		// Note: periodic coordinator dials (StartDeletionReconciler, nodeconf
		// refresh) still share PeerKey and can cause occasional evictions until
		// headless mode uses a dedicated peer identity or shared pool (follow-up).
		a.Register(subscribeclient.New()).
			Register(inbox)
	}
	a.Register(peerStore).
		Register(addrBook).
		// The pubsub engine owns a private streampool; pubsubRpc puts
		// its stream handler on the DRPC mux during Init (before the
		// accept loop), so both must be components. Registered after
		// server (mux) and accountAdapter (engine Init resolves it).
		Register(psvc).
		Register(pubsubRpc{}).
		Register(exchange).
		// Discovery is registered last: by the time it announces and
		// starts handshaking, every component it can trigger (server,
		// pool, exchange, spaces) is already running.
		Register(discovery)
	// The global layer runs after the transports, pool and peer store it
	// reads; its Run only starts workers, so ordering after discovery is
	// about Close order (workers stop before the pool closes).
	if global != nil {
		a.Register(global)
	}

	// The p2p file server registers its FileP2P handler on the DRPC mux
	// during Init (before the accept loop), so it must be a component —
	// registering after Start would race concurrent serving. Its file
	// store is injected later (SetFileStore), once sdk.Open builds it.
	// Serves LAN and global peers alike: the peer store's SpaceIds is
	// the union of both sources.
	var fileP2PServer *filep2p.Server
	if p2pCfg.IsEnabled() || globalEnabled {
		// a sibling holds every space of the account — except the ones
		// pinned to this device
		fileP2PServer = filep2p.NewServer(func(peerId, spaceId string) bool {
			return !localOnly.has(spaceId) && peerStore.HasSpace(peerId, spaceId)
		})
		a.Register(fileP2PServer)
	}

	out := &App{
		fileP2PServer:      fileP2PServer,
		sync:               sync,
		stream:             stream,
		tree:               tree,
		storage:            storage,
		discoveryKeys:      discoveryKeys,
		peerStore:          peerStore,
		p2pServer:          p2pSrv,
		discovery:          discovery,
		exchange:           exchange,
		addrBook:           addrBook,
		global:             global,
		iroh:               irohComp,
		p2pEnabled:         p2pCfg.IsEnabled(),
		globalEnabled:      globalEnabled,
		headCache:          newHeadCache(),
		syncStatus:         syncStatus,
		syncers:            map[string]*treeSyncerAdapter{},
		parked:             map[string]*parkedSet{},
		treeLimits:         newPeerLimits(),
		keys:               keys,
		inbox:              inbox,
		selectiveTreeTypes: cfg.Sync.TreeTypes,
		headless:           cfg.Headless,
		localOnly:          localOnly,
		cred:               cred,
		pubsub:             psvc,
		peerManagers:       peerManagers,
		authWake:           mb.New[struct{}](1),
		authResumeWake:     mb.New[struct{}](1),
	}
	if pushGate != nil {
		pushGate.onWithheld = out.noteSpacePushWithheld
	}
	out.auth, _ = a.Component(authclient.CName).(authclient.Client)
	out.pushGate, _ = a.Component(syncdeps.CNamePushGate).(syncdeps.PushGate)
	cred.kick = sync.SyncSpaces
	cred.canWrite = out.CanWrite
	cred.onDenied = out.NoteCoordinatorGrantDenied
	rawNodes.canWrite = out.CanWrite
	rawNodes.onWriteDenied = out.WriteDenied
	peerManagers.canWrite = func(spaceId string) bool {
		return out.CanWrite(authproto.Permission_SyncWrite, spaceId)
	}
	psPeers.app = out
	psCrypto.app = out
	psMembership.app = out
	if global != nil {
		global.SetKVSubscriber(func(spaceId string, h p2p.KVHandler) func() {
			return out.OnKeyValues(spaceId, KeyValueHandler(h))
		})
	}

	// Install the push forwarder BEFORE Start: inboxClient.Run rejects a
	// nil receiver. The forwarder delegates to the notifier's handler
	// once it installs one via OnInboxMessage; until then pushes are
	// dropped (the notifier's poll catches up). Set on `out` so the
	// closure reads the same atomic the notifier writes.
	if inbox != nil {
		if err := inbox.SetMessageReceiver(func(ev *coordinatorproto.NotifySubscribeEvent) {
			if h := out.inboxReceiver.Load(); h != nil {
				(*h)(ev)
			}
		}); err != nil {
			return nil, fmt.Errorf("anysyncx: set inbox receiver: %w", err)
		}
	}

	// Fields the pubsub adapters and inbound handlers read (a, nodeConf,
	// spaceService, spaceCache) are assigned BEFORE Start: listeners
	// come up during Start, and an early inbound frame reading a field
	// assigned after Start returns would be a data race. MustComponent
	// only needs registration, which is complete here.
	out.a = a
	out.nodeConf = a.MustComponent(nodeconf.CName).(nodeconf.Service)
	// A new configuration can move a space's responsible nodes.
	out.nodeConf.ObserveChanges(func(_, _ nodeconf.NodeConf) {
		presence.refreshNodes(out.nodeConf)
		out.syncStatus.PresenceChanged()
	})
	out.spaceService = a.MustComponent(commonspace.CName).(commonspace.SpaceService)
	out.loads = newLoadSet()
	out.spaceCache = out.newSpaceCache()
	discoveryKeys.read = out.tryReadStorage

	if err := a.Start(ctx); err != nil {
		return nil, fmt.Errorf("anysyncx: app start: %w", err)
	}
	logAppStat("any-sync start", a.StartStat())
	presence.refreshNodes(out.nodeConf)

	out.coord = a.MustComponent(coordinatorclient.CName).(coordinatorclient.CoordinatorClient)
	out.streamPool = a.MustComponent(streampool.CName).(streampool.StreamPool)
	out.joining = a.MustComponent(aclclient.CName).(aclclient.AclJoiningClient)
	out.nodes = a.MustComponent(nodeclient.CName).(NodeClient)
	// Wire the responsible-node resolver so per-space trackers can
	// filter inbound HeadsApply senders.
	nc := out.nodeConf
	out.syncStatus.SetNodeIdsFn(nc.NodeIds)
	// The network refusing this client's protocol version is the
	// rollup's Error state: nothing syncs until the app updates.
	out.syncStatus.SetNetworkIncompatibleFn(func() bool {
		return networkRefusesClient(nc.NetworkCompatibilityStatus())
	})
	out.syncStatus.SetCanWriteFn(func(spaceId string) bool {
		return out.CanWrite(authproto.Permission_SyncWrite, spaceId)
	})
	// Connected direct peers (LAN or global) are responsible senders
	// too, so a space synced purely peer-to-peer still advances to
	// Synced.
	out.syncStatus.SetLocalPeerIdsFn(func(spaceId string) []string {
		return append(peerStore.LocalPeerIds(spaceId), peerStore.GlobalPeerIds(spaceId)...)
	})
	// A tree pulled whole because a peer's head update named it is in
	// sync with that peer, like one fetched during a diff round (see
	// treeSyncerAdapter.onFetched); without this a tree that only ever
	// arrives by push never reaches the tracker.
	out.tree.onFetched = func(spaceId, peerId, treeId string, heads []string) {
		out.syncStatus.For(spaceId).HeadsApply(peerId, treeId, heads, true)
	}
	// Sync rounds retry it; an ACL record ends its backoff.
	out.tree.onNoReadKey = func(spaceId, treeId string) {
		// Only a space with a syncer: one that closed has dropped its set.
		out.syncersMu.Lock()
		ts := out.syncers[spaceId]
		out.syncersMu.Unlock()
		if ts != nil {
			ts.parked.park(treeId)
		}
	}
	// Peer presence for sync status: live-connection counts via a
	// pool.Pick that never dials or waits, re-read after a pool
	// connection event, a nodeconf change or a global peer leaving the
	// disabled tier, refreshed when the p2p peer store or the discovery
	// possibility changes, and re-read on a slow backstop
	// (docs/sync-status.md).
	poolComp := a.MustComponent(pool.CName).(pool.Pool)
	pickable := func(id string) bool { return pickNow(poolComp, id) }
	out.syncStatus.SetPeerCountsFn(func(spaceId string) (networkPeers, localPeers, globalPeers int) {
		for _, id := range nc.NodeIds(spaceId) {
			if pickable(id) {
				networkPeers++
			}
		}
		for _, id := range peerStore.LocalPeerIds(spaceId) {
			if pickable(id) {
				localPeers++
			}
		}
		for _, id := range peerStore.GlobalPeerIds(spaceId) {
			if pickable(id) {
				globalPeers++
			}
		}
		return
	})
	out.syncStatus.SetP2PStateFn(func(spaceId string) space.P2PState {
		return p2pStateFor(out.p2pEnabled, globalEnabled, discovery.Possibility(), peerStore.LocalPeerIds(spaceId), peerStore.GlobalPeerIds(spaceId), pickable)
	})
	// A peer's spaces moving in any one source move those spaces' counts,
	// even when its spaces across sources stay the same. A sibling
	// carries no space set and counts for every space's GlobalPeers.
	peerStore.AddSourceSpacesObserver(func(src p2p.Source, _ string, before, after []string) {
		if src == p2p.SourceAccount {
			out.syncStatus.RefreshAll()
			return
		}
		for _, id := range append(slices.Clone(before), after...) {
			out.syncStatus.Refresh(id)
		}
	})
	discovery.RegisterPossibilityHook(func(sdkp2p.Possibility) {
		out.syncStatus.RefreshAll()
	})
	// Start the rollup loop. The loop ticks once per second, drains
	// the dirty set, and dispatches SpaceSyncStatus events to
	// account-wide subscribers. Close() cancels via syncStatus.Close.
	out.syncStatus.Run(context.Background())
	// Wire the head cache into the sync handler so HeadSync's fast
	// path sees the same map updated by space loads, and the app
	// back-reference the peer-facing SpacePush handler loads through.
	sync.headCache = out.headCache
	out.reconnect = newReconnector(out)
	out.reconnect.start()
	out.startAuthObserver()
	sync.app.Store(out)
	return out, nil
}

// ErrSpaceClosing reports that the target space is currently offloading or
// shutting down and cannot serve background sync or readsync store loads.
var ErrSpaceClosing = errors.New("anysyncx: space is closing")

// Close stops the any-sync app and releases resources. The space
// cache is closed first so per-space goroutines wind down before the
// app's components; the space stores close last.
func (a *App) Close(ctx context.Context) error {
	steps := logx.NewSteps(appLog, "any-sync close")
	a.StopReconnect()
	if a.storage != nil {
		a.storage.cancelOpens()
	}
	a.StopAuthObserver()
	a.CloseSyncJobs()
	steps.Step("sync jobs", nil)
	if a.spaceCache != nil {
		a.sync.markAllClosing()
		steps.Step("spaces", a.closeSpaceCache())
	}
	if a.syncStatus != nil {
		a.syncStatus.Close()
		steps.Step("sync status", nil)
	}
	err := a.a.Close(ctx)
	steps.Step("components", err)
	logAppStat("any-sync components closed", a.a.StopStat())
	if a.storage != nil {
		stores, slowestId, slowest := a.storage.closeAll()
		steps.Step("space stores", nil, zap.Int("stores", stores),
			zap.String("slowestSpaceId", slowestId), zap.Duration("slowest", slowest))
	}
	return err
}

const (
	authResumeConcurrency = 4
	authResumeSyncTimeout = 20 * time.Second
)

// CanWrite reports whether writes with perm to spaceId are permitted by
// the local sync-grant state. Always true in headless mode, when
// grants are not enforced, and for local-only spaces.
func (a *App) CanWrite(perm authproto.Permission, spaceId string) bool {
	if a.auth == nil || (spaceId != "" && a.localOnly.has(spaceId)) {
		return true
	}
	return a.auth.CanWrite(perm, spaceId)
}

// WriteDenied reports a node peer's grant denial for (perm, spaceId) to
// the receipt client.
func (a *App) WriteDenied(peerId string, perm authproto.Permission, spaceId string) {
	if a.auth == nil || peerId == "" || (spaceId != "" && a.localOnly.has(spaceId)) {
		return
	}
	a.auth.WriteDenied(peerId, perm, spaceId)
}

// AuthState returns the current sync receipt state.
func (a *App) AuthState() authclient.State {
	if a.auth == nil {
		return authclient.State{}
	}
	return a.auth.State()
}

// AuthRefresh asks the receipt client to fetch a fresh receipt now.
func (a *App) AuthRefresh() {
	if a.auth != nil {
		a.auth.Refresh()
	}
}

const (
	coordDeniedRefreshMinInterval = time.Minute
	manualAuthRefreshMinInterval  = time.Minute
)

// NoteCoordinatorGrantDenied triggers a receipt refresh when the local
// receipt snapshot still considered spaceId writable, debounced so repeated
// coordinator denials against a still-live receipt do not force a fetch per
// space push or profile retry.
func (a *App) NoteCoordinatorGrantDenied(spaceId string) {
	if a.CanWrite(authproto.Permission_SyncWrite, spaceId) &&
		tryEvery(&a.lastCoordDeniedRefresh, coordDeniedRefreshMinInterval) {
		a.AuthRefresh()
	}
}

// RefreshAuthOnManualAction triggers a receipt refresh on an explicit
// user-initiated retry when spaceId is currently write-gated, bounded by a
// one-minute floor so repeated retries do not hammer the coordinator.
func (a *App) RefreshAuthOnManualAction(perm authproto.Permission, spaceId string) {
	if !a.CanWrite(perm, spaceId) &&
		tryEvery(&a.lastManualAuthRefresh, manualAuthRefreshMinInterval) {
		a.AuthRefresh()
	}
}

// HasExpiredAuthReceipt reports whether an enforced receipt is held and
// has expired (or every grant in it has expired) according to both the
// receipt's timestamps and the receipt client's clock-offset-adjusted view.
func (a *App) HasExpiredAuthReceipt() bool {
	if a.auth == nil {
		return false
	}
	st := a.auth.State()
	if !st.Enforced || len(st.Receipt) == 0 {
		return false
	}
	var signed authproto.SignedReceipt
	if err := signed.UnmarshalVT(st.Receipt); err != nil {
		return false
	}
	var payload authproto.ReceiptPayload
	if err := payload.UnmarshalVT(signed.GetPayload()); err != nil {
		return false
	}
	now := uint64(max(time.Now().Unix()+a.authClockOffsetSec.Load(), 0))
	if len(payload.GetGrants()) == 0 {
		end := payload.GetValidUntil()
		if st.ValidUntil > 0 && (end == 0 || st.ValidUntil < end) {
			end = st.ValidUntil
		}
		return end > 0 &&
			end <= now &&
			!a.auth.CanWrite(authproto.Permission_SyncWrite, "") &&
			!a.auth.CanWrite(authproto.Permission_FileWrite, "")
	}
	for _, g := range payload.GetGrants() {
		end := g.GetValidUntil()
		if payload.GetValidUntil() > 0 && (end == 0 || payload.GetValidUntil() < end) {
			end = payload.GetValidUntil()
		}
		if st.ValidUntil > 0 && (end == 0 || st.ValidUntil < end) {
			end = st.ValidUntil
		}
		if end > now {
			return false
		}
		var spaceIds []string
		if g.GetAllSpaces() {
			spaceIds = []string{""}
		} else {
			spaceIds = g.GetSpaces().GetSpaceIds()
		}
		for _, spaceId := range spaceIds {
			for _, perm := range g.GetPerms() {
				if a.auth.CanWrite(perm, spaceId) {
					return false
				}
			}
		}
	}
	return true
}

// AuthExpectGrants starts post-purchase polling for newly issued grants.
func (a *App) AuthExpectGrants() {
	if a.auth != nil {
		a.auth.ExpectGrants()
	}
}

// AuthObserve registers fn for sync receipt and writability changes.
func (a *App) AuthObserve(fn func(authclient.State)) (cancel func()) {
	if a.auth == nil || fn == nil {
		return func() {}
	}
	return a.auth.Observe(fn)
}

// SetOnAuthWake installs an SDK-level callback invoked by the auth
// resume worker whenever the receipt state changes.
func (a *App) SetOnAuthWake(fn func()) {
	if fn == nil {
		a.onAuthWake.Store(nil)
		return
	}
	a.onAuthWake.Store(&fn)
}

// StopAuthObserver stops and joins the auth resume workers. Idempotent.
func (a *App) StopAuthObserver() {
	a.authStopOnce.Do(func() {
		if a.authUnsub != nil {
			a.authUnsub()
		}
		if a.authCancel != nil {
			a.authCancel()
		}
		if a.authWake != nil {
			_ = a.authWake.Close()
		}
		if a.authResumeWake != nil {
			_ = a.authResumeWake.Close()
		}
		if a.authDone != nil {
			<-a.authDone
		}
		if a.authResumeDone != nil {
			<-a.authResumeDone
		}
	})
}

func (a *App) startAuthObserver() {
	if a.auth == nil {
		return
	}
	a.authMu.Lock()
	if a.authWake == nil {
		a.authWake = mb.New[struct{}](1)
	}
	if a.authResumeWake == nil {
		a.authResumeWake = mb.New[struct{}](1)
	}
	authWake := a.authWake
	a.authPrevDefault = a.CanWrite(authproto.Permission_SyncWrite, "")
	a.authPrevSpaces = make(map[string]bool)
	a.authResumePending = make(map[string]commonspace.Space)
	if a.sync != nil {
		for _, sp := range a.sync.snapshotSpaces() {
			if !a.IsLocalOnly(sp.Id()) {
				a.authPrevSpaces[sp.Id()] = a.CanWrite(authproto.Permission_SyncWrite, sp.Id())
			}
		}
	}
	a.authMu.Unlock()

	a.noteAuthReceiptState(a.auth.State())
	ctx, cancel := context.WithCancel(context.Background())
	a.authCancel = cancel
	a.authDone = make(chan struct{})
	a.authResumeDone = make(chan struct{})
	a.authUnsub = a.auth.Observe(func(st authclient.State) {
		a.authChangeSeq.Add(1)
		a.noteAuthReceiptState(st)
		_ = authWake.TryAdd(struct{}{})
	})
	go a.authObserverLoop(ctx)
	go a.authResumeLoop(ctx)
}

func (a *App) noteAuthReceiptState(st authclient.State) {
	if !st.Fetched || len(st.Receipt) == 0 {
		return
	}
	a.authReceiptMu.Lock()
	same := bytes.Equal(a.authLastReceipt, st.Receipt)
	if !same {
		a.authLastReceipt = slices.Clone(st.Receipt)
	}
	a.authReceiptMu.Unlock()
	if same {
		return
	}
	var signed authproto.SignedReceipt
	if err := signed.UnmarshalVT(st.Receipt); err != nil {
		return
	}
	var payload authproto.ReceiptPayload
	if err := payload.UnmarshalVT(signed.GetPayload()); err != nil {
		return
	}
	if issued := payload.GetIssuedAt(); issued > 0 {
		a.authClockOffsetSec.Store(int64(issued) - time.Now().Unix())
	}
}

func (a *App) authObserverLoop(ctx context.Context) {
	defer close(a.authDone)
	for {
		if _, err := a.authWake.WaitOne(ctx); err != nil {
			return
		}
		if ctx.Err() != nil {
			return
		}
		a.handleAuthChange()
	}
}

func (a *App) sampleAuthLoad(spaceId string) authLoadSnap {
	return authLoadSnap{
		authSeq:     a.authChangeSeq.Load(),
		withheldSeq: a.spaceWithheldSeq(spaceId),
		wasWritable: a.CanWrite(authproto.Permission_SyncWrite, spaceId),
	}
}

func (a *App) noteSpacePushWithheld(spaceId string) {
	if spaceId == "" || a.IsLocalOnly(spaceId) {
		return
	}
	a.authWithheldMu.Lock()
	if a.authWithheld == nil {
		a.authWithheld = make(map[string]uint64)
	}
	a.authWithheldNext++
	a.authWithheld[spaceId] = a.authWithheldNext
	a.authWithheldMu.Unlock()
}

func (a *App) spaceWithheldSeq(spaceId string) uint64 {
	a.authWithheldMu.Lock()
	seq := a.authWithheld[spaceId]
	a.authWithheldMu.Unlock()
	return seq
}

func (a *App) clearSpacePushWithheld(spaceId string) {
	a.authWithheldMu.Lock()
	delete(a.authWithheld, spaceId)
	a.authWithheldMu.Unlock()
}

func (a *App) noteAuthSpaceLoaded(spaceId string, snap authLoadSnap, sp commonspace.Space) {
	if a.auth == nil || a.IsLocalOnly(spaceId) {
		return
	}
	queued := false
	var authResumeWake *mb.MB[struct{}]
	a.authMu.Lock()
	cur := a.CanWrite(authproto.Permission_SyncWrite, spaceId)
	if a.authPrevSpaces != nil {
		mayHaveWithheld := !snap.wasWritable ||
			a.authChangeSeq.Load() != snap.authSeq ||
			a.spaceWithheldSeq(spaceId) != snap.withheldSeq
		shouldQueue := mayHaveWithheld && cur && sp != nil && a.authResumePending != nil
		if shouldQueue {
			a.authPrevSpaces[spaceId] = false
			a.authResumePending[spaceId] = sp
			queued = true
			authResumeWake = a.authResumeWake
		} else {
			a.authPrevSpaces[spaceId] = cur
		}
	}
	a.authMu.Unlock()
	if queued && authResumeWake != nil {
		_ = authResumeWake.TryAdd(struct{}{})
	}
}

func (a *App) noteAuthSpaceClosed(spaceId string, sp commonspace.Space) {
	clearWithheld := false
	a.authMu.Lock()
	reg, same := a.authSpaceMatchLocked(spaceId, sp)
	if !reg || same || sp == nil {
		delete(a.authPrevSpaces, spaceId)
		delete(a.authResumePending, spaceId)
		clearWithheld = true
	} else if a.authResumePending[spaceId] == sp {
		delete(a.authResumePending, spaceId)
	}
	a.authMu.Unlock()
	if clearWithheld {
		a.clearSpacePushWithheld(spaceId)
	}
}

func (a *App) handleAuthChange() {
	if a.peerManagers != nil {
		a.peerManagers.noteWritabilityChanged()
	}
	if a.syncStatus != nil {
		a.syncStatus.RefreshAll()
		a.syncStatus.PresenceChanged()
	}
	a.enqueueNewlyWritableSpaces()
	if fn := a.onAuthWake.Load(); fn != nil {
		(*fn)()
	}
}

func (a *App) enqueueNewlyWritableSpaces() {
	if a.sync == nil {
		return
	}
	a.authMu.Lock()
	spaces := a.sync.snapshotSpaces()
	nowDefault := a.CanWrite(authproto.Permission_SyncWrite, "")
	if a.authPrevSpaces == nil {
		a.authPrevSpaces = make(map[string]bool, len(spaces))
	}
	if a.authResumePending == nil {
		a.authResumePending = make(map[string]commonspace.Space)
	}
	nextSpaces := make(map[string]bool, len(spaces))
	queued := false
	for _, sp := range spaces {
		id := sp.Id()
		if a.IsLocalOnly(id) {
			continue
		}
		prev, ok := a.authPrevSpaces[id]
		if !ok {
			prev = a.authPrevDefault
		}
		cur := a.CanWrite(authproto.Permission_SyncWrite, id)
		_, alreadyPending := a.authResumePending[id]
		qNow := !prev && cur
		if qNow {
			a.authResumePending[id] = sp
			queued = true
		} else if !cur {
			delete(a.authResumePending, id)
			alreadyPending = false
		}
		if cur && (alreadyPending || qNow) {
			nextSpaces[id] = false
		} else {
			nextSpaces[id] = cur
		}
	}
	a.authPrevDefault = nowDefault
	a.authPrevSpaces = nextSpaces
	a.authMu.Unlock()

	if queued && a.authResumeWake != nil {
		_ = a.authResumeWake.TryAdd(struct{}{})
	}
}

func (a *App) authResumeLoop(ctx context.Context) {
	defer close(a.authResumeDone)
	for {
		if _, err := a.authResumeWake.WaitOne(ctx); err != nil {
			return
		}
		if ctx.Err() != nil {
			return
		}
		a.runPendingAuthResumes(ctx)
	}
}

func (a *App) runPendingAuthResumes(ctx context.Context) {
	for {
		a.authMu.Lock()
		if len(a.authResumePending) == 0 {
			a.authMu.Unlock()
			return
		}
		batch := slices.Collect(maps.Values(a.authResumePending))
		clear(a.authResumePending)
		a.authMu.Unlock()

		batch = slices.DeleteFunc(batch, func(sp commonspace.Space) bool {
			id := sp.Id()
			if a.IsLocalOnly(id) {
				return true
			}
			if a.sync != nil {
				curSp, err := a.sync.getSpace(id)
				if err != nil {
					a.noteAuthSpaceClosed(id, sp)
					return true
				}
				if curSp != sp {
					a.dropStaleAuthResume(id, sp)
					return true
				}
			}
			if !a.CanWrite(authproto.Permission_SyncWrite, id) {
				a.markAuthResumePendingGate(id, sp)
				return true
			}
			return false
		})
		if len(batch) == 0 {
			continue
		}

		sem := make(chan struct{}, authResumeConcurrency)
		var wg sync.WaitGroup
		for _, sp := range batch {
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				wg.Wait()
				return
			}
			wg.Add(1)
			go func(sp commonspace.Space) {
				defer wg.Done()
				defer func() { <-sem }()
				id := sp.Id()
				if a.sync != nil {
					curSp, err := a.sync.getSpace(id)
					if err != nil {
						a.noteAuthSpaceClosed(id, sp)
						return
					}
					if curSp != sp {
						a.dropStaleAuthResume(id, sp)
						return
					}
				}
				start := a.sampleAuthLoad(id)
				if !start.wasWritable {
					a.markAuthResumePendingGate(id, sp)
					return
				}
				syncCtx, cancel := context.WithTimeout(ctx, authResumeSyncTimeout)
				defer cancel()
				syncHeads := sp.SyncHeads
				if a.sync != nil {
					syncHeads = func(ctx context.Context) error { return a.sync.syncHeads(ctx, sp) }
				}
				if err := syncHeads(syncCtx); err != nil {
					streamLog.Debug("auth resume head-sync", zap.String("spaceId", id), zap.Error(err))
				}
				a.finishAuthResumeRound(ctx, id, sp, start)
			}(sp)
		}
		wg.Wait()
	}
}

func (a *App) dropStaleAuthResume(spaceId string, sp commonspace.Space) {
	a.authMu.Lock()
	if a.authResumePending[spaceId] == sp {
		delete(a.authResumePending, spaceId)
	}
	a.authMu.Unlock()
}

func (a *App) markAuthResumePendingGate(spaceId string, sp commonspace.Space) {
	clearWithheld := false
	a.authMu.Lock()
	reg, same := a.authSpaceMatchLocked(spaceId, sp)
	switch {
	case !reg:
		delete(a.authPrevSpaces, spaceId)
		delete(a.authResumePending, spaceId)
		clearWithheld = true
	case !same:
		if a.authResumePending[spaceId] == sp {
			delete(a.authResumePending, spaceId)
		}
	default:
		if a.authPrevSpaces != nil {
			a.authPrevSpaces[spaceId] = false
		}
	}
	a.authMu.Unlock()
	if clearWithheld {
		a.clearSpacePushWithheld(spaceId)
	}
}

func (a *App) finishAuthResumeRound(ctx context.Context, spaceId string, sp commonspace.Space, start authLoadSnap) {
	var wake *mb.MB[struct{}]
	a.authMu.Lock()
	reg, same := a.authSpaceMatchLocked(spaceId, sp)
	if !reg {
		delete(a.authPrevSpaces, spaceId)
		delete(a.authResumePending, spaceId)
		a.authMu.Unlock()
		a.clearSpacePushWithheld(spaceId)
		return
	}
	if !same {
		if a.authResumePending[spaceId] == sp {
			delete(a.authResumePending, spaceId)
		}
		a.authMu.Unlock()
		return
	}
	cur := a.CanWrite(authproto.Permission_SyncWrite, spaceId)
	continuouslyWritable := cur &&
		a.authChangeSeq.Load() == start.authSeq &&
		a.spaceWithheldSeq(spaceId) == start.withheldSeq
	switch {
	case continuouslyWritable:
		if a.authPrevSpaces != nil {
			a.authPrevSpaces[spaceId] = true
		}
	case cur && ctx.Err() == nil:
		if a.authPrevSpaces != nil {
			a.authPrevSpaces[spaceId] = false
		}
		if a.authResumePending != nil {
			a.authResumePending[spaceId] = sp
			wake = a.authResumeWake
		}
	default:
		if a.authPrevSpaces != nil {
			a.authPrevSpaces[spaceId] = false
		}
	}
	a.authMu.Unlock()
	if wake != nil {
		_ = wake.TryAdd(struct{}{})
	}
}

func (a *App) authSpaceMatchLocked(spaceId string, sp commonspace.Space) (registered, same bool) {
	if a.sync != nil {
		curSp, err := a.sync.getSpace(spaceId)
		if err != nil {
			return false, false
		}
		return true, sp != nil && curSp == sp
	}
	_, ok := a.authPrevSpaces[spaceId]
	if !ok {
		return false, false
	}
	if pending, hasPending := a.authResumePending[spaceId]; hasPending && sp != nil && pending != sp {
		return true, false
	}
	return true, true
}

// SyncStatus exposes the per-account sync-status registry. Its
// Trackers feed commonspace.Deps.SyncStatus; the space layer reads it
// for snapshot + subscribe.
func (a *App) SyncStatus() *syncstatus.Service { return a.syncStatus }

// SpaceService is any-sync's per-account space create/derive/join surface.
func (a *App) SpaceService() commonspace.SpaceService { return a.spaceService }

// Coordinator client — used for SpaceMakeShareable, NetworkConfiguration,
// space delete confirmations, account delete.
func (a *App) Coordinator() coordinatorclient.CoordinatorClient { return a.coord }

// StreamPool is the outbound DRPC stream pool. The space layer uses it
// to send SpaceSubscription messages when a new space loads.
func (a *App) StreamPool() streampool.StreamPool { return a.streamPool }

// JoiningClient is the account-level ACL client used to send
// RequestJoin / CancelJoin RPCs to the coordinator+nodes for a space
// the caller is not yet a member of.
func (a *App) JoiningClient() aclclient.AclJoiningClient { return a.joining }

// AclSnapshot builds an in-memory, verified ACL for spaceId from the
// records the nodes serve — the read the joining client and the ACL
// waiter each make on their own. It needs no local storage and
// materializes nothing, so it is safe on a space this account is not a
// member of: the join controller reads membership / the pending request
// off it for a row whose request was posted elsewhere.
func (a *App) AclSnapshot(ctx context.Context, spaceId string) (list.AclList, error) {
	if a.joining == nil {
		return nil, fmt.Errorf("anysyncx: acl snapshot %q: joining client unavailable", spaceId)
	}
	recs, err := a.joining.AclGetRecords(ctx, spaceId, "")
	if err != nil {
		return nil, fmt.Errorf("anysyncx: acl snapshot %q: %w", spaceId, err)
	}
	if len(recs) == 0 {
		return nil, fmt.Errorf("anysyncx: acl snapshot %q: no records", spaceId)
	}
	storage, err := list.NewInMemoryStorage(recs[0].Id, recs)
	if err != nil {
		return nil, fmt.Errorf("anysyncx: acl snapshot %q: %w", spaceId, err)
	}
	verifier := recordverifier.AcceptorVerifier(recordverifier.NewValidateFull())
	if networkId := a.nodeConf.Configuration().NetworkId; networkId != "" {
		netKey, err := crypto.DecodeNetworkId(networkId)
		if err != nil {
			return nil, fmt.Errorf("anysyncx: acl snapshot: invalid networkId: %w", err)
		}
		verifier = recordverifier.New(netKey)
	}
	acl, err := list.BuildAclListWithIdentity(a.keys, storage, verifier)
	if err != nil {
		return nil, fmt.Errorf("anysyncx: acl snapshot %q: %w", spaceId, err)
	}
	return acl, nil
}

// AclAddRecord posts rec, built on an AclSnapshot of spaceId, to the
// ACL of that space through the nodes.
func (a *App) AclAddRecord(ctx context.Context, spaceId string, rec *consensusproto.RawRecord) error {
	if _, err := a.nodes.AclAddRecord(ctx, spaceId, rec); err != nil {
		return fmt.Errorf("anysyncx: acl add record %q: %w", spaceId, err)
	}
	return nil
}

// InboxMessageHandler is the push callback the inbox notifier installs.
// The body-less NotifySubscribeEvent only signals "new mail" — the
// notifier's handler reacts by fetching.
type InboxMessageHandler = func(*coordinatorproto.NotifySubscribeEvent)

// InboxClient is the coordinator inbox transport (fetch / add-message).
// Nil in headless mode (embedded server-side brokers have no user inbox);
// callers treat a nil return as "inbox unavailable".
func (a *App) InboxClient() inboxclient.InboxClient { return a.inbox }

// OnInboxMessage installs the push callback invoked when the coordinator
// signals a new inbox message. Replaces any previous handler; pass nil
// to detach (the notifier does this on Close). The forwarder registered
// before app.Start reads this atomically.
func (a *App) OnInboxMessage(h InboxMessageHandler) {
	if h == nil {
		a.inboxReceiver.Store(nil)
		return
	}
	a.inboxReceiver.Store(&h)
}

// AccountKeys holds the decoded peer/sign keys.
func (a *App) AccountKeys() *accountdata.AccountKeys { return a.keys }

// NewAclWaiter builds an any-sync ACL waiter bound to the running app:
// a background poller over the network ACL (no local space storage
// needed) that fires onFinish once the account gains permissions on
// spaceId, or onReject once the join request is declined at/after
// aclHeadId. The caller drives its lifecycle via Run(ctx) / Close(ctx).
// Used by the joiner-side post-acceptance loader.
func (a *App) NewAclWaiter(spaceId, aclHeadId string, onFinish, onReject func(list.AclList) error) (aclwaiter.AclWaiter, error) {
	w := aclwaiter.New(spaceId, aclHeadId, onFinish, onReject)
	if err := w.Init(a.a); err != nil {
		return nil, fmt.Errorf("anysyncx: init acl waiter: %w", err)
	}
	return w, nil
}

// NetworkId is the id of the any-sync network this app is bound to.
// Needed to build the signed space-delete confirmation, which the
// coordinator verifies against its own network id.
func (a *App) NetworkId() string { return a.nodeConf.Configuration().NetworkId }

// FileV2Peers is the current fileV2 fleet (nodeconf.NodeTypeFileV2).
// The files broker routes its RPCs across these peers.
func (a *App) FileV2Peers() []string { return a.nodeConf.FileV2Peers() }

// FileNetworkId is the identity of the fileV2 fleet's shared
// receipt-signing key (nodeconf fileNetworkId). Custody receipts
// (networkSign) verify against this one stable key; empty on networks
// without a fileV2 fleet.
func (a *App) FileNetworkId() string { return a.nodeConf.Configuration().FileNetworkId }

// Pool exposes the any-sync peer pool (dial by peerId, addresses
// resolved from the nodeconf). Lets embedders/e2e speak node-side
// protocols (e.g. fileprotov2) over a connection that carries this
// account's identity in the handshake.
func (a *App) Pool() pool.Pool { return a.a.MustComponent(pool.CName).(pool.Pool) }

// SetPeerAddrs registers dial addresses for a peer that is NOT in the
// nodeconf — a direct out-of-band peer like the push-notification node
// (config.Push). After registration Pool().Get(peerId) dials it over
// the same secure transports as any node. Calling again replaces the
// address list; there is no removal (the entry is process-lifetime).
func (a *App) SetPeerAddrs(peerId string, addrs []string) {
	a.a.MustComponent(peerservice.CName).(peerservice.PeerService).SetPeerAddrs(peerId, addrs)
}

// PeerStore exposes the p2p local-peer registry (which LAN peers share
// which spaces). Used by the files p2p source for peer selection.
func (a *App) PeerStore() *p2p.PeerStore { return a.peerStore }

// DRPCServer is the inbound DRPC mux. The files p2p server registers its
// read-only FileP2P handler here after the file store is built.
func (a *App) DRPCServer() server.DRPCServer {
	return a.a.MustComponent(server.CName).(server.DRPCServer)
}

// P2PEnabled reports whether the local-network layer is on (cfg.P2P).
func (a *App) P2PEnabled() bool { return a.p2pEnabled }

// GlobalP2PEnabled reports whether the internet-wide layer is on
// (cfg.P2P.Global).
func (a *App) GlobalP2PEnabled() bool { return a.globalEnabled }

// Global is the internet-wide layer; nil when it is off.
func (a *App) Global() *p2p.Global { return a.global }

// SetFileStore injects the file store into the p2p file server, enabling
// it to serve stored CAR objects to LAN peers. Called by sdk.Open once
// the store is built. No-op when p2p is disabled.
func (a *App) SetFileStore(st *filestore.Store) {
	if a.fileP2PServer != nil {
		a.fileP2PServer.SetStore(st)
	}
}

// SetKnownSpaceIdsFn wires the p2p exchange's probe source: the space
// ids this account knows of (tech-space index), regardless of whether
// they are stored locally. Local-only spaces are filtered out here —
// they must never reach the exchange in any form. Called once by
// sdk.Open after the tech space is up.
func (a *App) SetKnownSpaceIdsFn(fn func() []string) {
	a.exchange.SetKnownSpaceIdsFn(func() []string {
		ids := fn()
		out := ids[:0]
		for _, id := range ids {
			if !a.localOnly.has(id) {
				out = append(out, id)
			}
		}
		return out
	})
}

// SetGuestKeyFn wires the guest-identity resolver for guest-mode
// (public-access) spaces: fn returns the shared guest identity's
// private key for spaceId, or nil for regular spaces. Called once by
// sdk.Open after the tech space is up (the resolver reads the
// tech-space index). Guest spaces load with an account-service
// override so the commonspace signs as the guest identity — see
// loadSpaceForCache.
func (a *App) SetGuestKeyFn(fn func(spaceId string) (crypto.PrivKey, error)) {
	a.guestKeyFn.Store(&fn)
}

// guestKeyFor resolves spaceId's guest identity, nil when the resolver
// isn't wired yet or the space isn't guest-mode. An error means the
// resolver could not tell.
func (a *App) guestKeyFor(spaceId string) (crypto.PrivKey, error) {
	fn := a.guestKeyFn.Load()
	if fn == nil {
		return nil, nil
	}
	return (*fn)(spaceId)
}

// SetSpaceHooks wires the upper layer's part of a space load.
func (a *App) SetSpaceHooks(h SpaceHooks) { a.spaceHooks.Store(&h) }

// BroadcastP2P re-runs the LAN handshake with every known local peer —
// called when the tech-space index changes (new row synced, a joining
// row flipped active) so a fresh device starts probing for the space
// right away instead of on the next discovery resweep. The index change
// is also a "key may be derivable now" signal, so the discovery-key
// negative cache is reset first — without that, a fresh join's failed
// request-time derivation would suppress the space from the handshake
// for up to negativeRetryAfter even though its ACL has synced in.
func (a *App) BroadcastP2P() {
	a.discoveryKeys.ResetNegative()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		a.exchange.Broadcast(ctx)
	}()
}

// SetAdvertiseFn wires the per-space p2p advertising decision (the
// tech-space row's switch; the tech space itself never gets a row —
// own devices come from the account record). Set before the tech
// space loads; loaded spaces are re-evaluated at once.
func (a *App) SetAdvertiseFn(fn func(spaceId string) bool) {
	if a.global != nil {
		a.global.SetAdvertiseFn(fn)
	}
}

// RepublishGlobalRecord re-sets this device's global p2p row in a space
// (advertising switched on).
func (a *App) RepublishGlobalRecord(spaceId string) {
	if a.global != nil {
		a.global.Republish(spaceId)
	}
}

// SelectiveTreeTypes is the selective-sync tree-type allowlist
// (cfg.Sync.TreeTypes). Empty = sync and materialize everything.
func (a *App) SelectiveTreeTypes() []string { return a.selectiveTreeTypes }

// Headless reports whether the SDK runs in embedded-backend mode
// (cfg.Headless). See config.Config.Headless for the contract.
func (a *App) Headless() bool { return a.headless }

// IsLocalOnly reports whether spaceId is pinned to this device. The
// p2p-facing sync handlers use it to refuse serving or advertising
// local-only spaces even if a peer names one directly.
func (a *App) IsLocalOnly(spaceId string) bool { return a.localOnly.has(spaceId) }

// LocalPeerHasSpace reports whether a direct peer is known to share
// spaceId (LAN exchange, global space record, or own-account device).
// The SpacePush handler uses it to bound which spaces a peer may seed
// onto this device.
func (a *App) LocalPeerHasSpace(peerId, spaceId string) bool {
	return a.peerStore.HasSpace(peerId, spaceId)
}

// MarkSpaceLocalOnly pins spaceId to this device: its peer manager
// resolves no peers (no node subscribe, no diff-sync, no push) and the
// credential provider refuses to request a coordinator receipt for it.
// Must be called before the space is first loaded — the peer manager is
// chosen at NewSpace time. Used by the tech space in headless mode.
func (a *App) MarkSpaceLocalOnly(spaceId string) { a.localOnly.mark(spaceId) }

// SpaceExists reports whether any-sync has local storage for spaceId.
// Used by the space layer to decide between Open and Create paths.
func (a *App) SpaceExists(spaceId string) bool { return a.storage.SpaceExists(spaceId) }

// DeleteSpaceStorage removes spaceId's any-sync store,
// `<DataDir>/anysync/<spaceId>.db`, and its cached head hash: a head
// probe for the space is not answered from the cache again. Call it
// inside WithSpaceClosed: a store something still holds is refused.
func (a *App) DeleteSpaceStorage(ctx context.Context, spaceId string) error {
	if err := a.storage.deleteStore(ctx, spaceId); err != nil {
		return err
	}
	a.headCache.Delete(spaceId)
	return nil
}

// HeadCache exposes the per-space hash cache. Useful for tests and
// the eventual SyncStatus integration; the spaceSyncHandler already
// has a direct reference for its fast path.
func (a *App) HeadCache() *HeadCache { return a.headCache }

// buildTreeSyncerForSpace constructs a fresh TreeSyncer bound to spaceId
// for commonspace.Deps without publishing it into a.syncers yet; the
// space load registers it once the runtime is built. It syncs into the
// space's kept parked set.
func (a *App) buildTreeSyncerForSpace(spaceId string) *treeSyncerAdapter {
	// onRound: a 0/0 success round against a responsible peer means
	// the entire space is converged — sweep every tree the tracker
	// has seen to Synced, and anchor lastAllSyncedAt so trees the
	// tracker has never seen (cold-restored, no recent hook) also
	// read as Synced. Non-zero counts or errors are no-ops here;
	// the per-tree HeadsApply path still handles them.
	var ts *treeSyncerAdapter
	onRound := func(out PeerRoundOutcome) {
		a.nodeAnswered(spaceId, out.PeerId)
		if !out.Compared || out.Err != nil || out.New != 0 || out.Changed != 0 {
			return
		}
		if ts != nil && !ts.isCurrentRound(out) {
			return
		}
		a.syncStatus.For(spaceId).BulkSyncedFromPeerSince(out.PeerId, out.StartedAt)
	}
	ts = newTreeSyncer(spaceId, a.tree.registry, onRound)
	ts.parked = a.parkedFor(spaceId)
	ts.limits = a.treeLimits
	ts.keepPeer = func(peerId string) bool { return a.isKnownSyncPeer(spaceId, peerId) }
	if a.pushGate != nil && !a.IsLocalOnly(spaceId) {
		ts.allowPush = func(peerId string) bool {
			return a.pushGate.AllowPush(peerId, spaceId)
		}
	}
	// A tree fetched whole from a responsible peer (node, LAN or global)
	// is in sync with it: without this a space that converges through
	// peer pulls alone would sit in Syncing until a fully empty round.
	ts.onFetched = func(peerId, treeId string, heads []string) {
		a.syncStatus.For(spaceId).HeadsApply(peerId, treeId, heads, true)
	}
	return ts
}

// registerTreeSyncer publishes a loaded space's tree syncer. It refuses
// once the sync jobs are closed.
func (a *App) registerTreeSyncer(spaceId string, ts *treeSyncerAdapter) bool {
	a.syncersMu.Lock()
	defer a.syncersMu.Unlock()
	if a.syncJobsClosed {
		return false
	}
	a.syncers[spaceId] = ts
	return true
}

// parkedFor returns spaceId's parked set, creating it on first use.
func (a *App) parkedFor(spaceId string) *parkedSet {
	a.syncersMu.Lock()
	defer a.syncersMu.Unlock()
	p, ok := a.parked[spaceId]
	if !ok {
		p = newParkedSet()
		a.parked[spaceId] = p
	}
	return p
}

// ClearParkedTree unparks a tree that has nothing left to retry: it was
// deleted, or selective sync declined it.
func (a *App) ClearParkedTree(spaceId, treeId string) {
	a.syncersMu.Lock()
	p := a.parked[spaceId]
	a.syncersMu.Unlock()
	if p == nil {
		return
	}
	p.mu.Lock()
	delete(p.trees, treeId)
	p.mu.Unlock()
}

// RetryParked lets every parked tree of spaceId retry on the next sync
// round, whatever backoff it holds: an ACL record may carry the read key
// a tree was parked for.
func (a *App) RetryParked(spaceId string) {
	a.syncersMu.Lock()
	p := a.parked[spaceId]
	a.syncersMu.Unlock()
	if p != nil {
		p.retryNow()
	}
}

// ForgetParked drops spaceId's parked trees: its storage is gone.
func (a *App) ForgetParked(spaceId string) {
	a.syncersMu.Lock()
	delete(a.parked, spaceId)
	a.syncersMu.Unlock()
}

// unregisterTreeSyncer forgets a closed space's syncer, and its parked
// set once it is empty: the next load starts a new one.
func (a *App) unregisterTreeSyncer(spaceId string, ts *treeSyncerAdapter) {
	a.syncersMu.Lock()
	if a.syncers[spaceId] == ts {
		delete(a.syncers, spaceId)
		if p := a.parked[spaceId]; p != nil && p == ts.parked && p.count() == 0 {
			delete(a.parked, spaceId)
		}
	}
	a.syncersMu.Unlock()
}

// PeerSyncStats returns the latest per-peer SyncAll snapshots for
// spaceId. Empty slice if the space has never had an outbound diff
// round (or was never loaded). In-memory only — cleared on SDK
// restart. Used by the debug API; not a stable surface.
func (a *App) PeerSyncStats(spaceId string) []PeerSyncSnapshot {
	a.syncersMu.Lock()
	ts := a.syncers[spaceId]
	a.syncersMu.Unlock()
	if ts == nil {
		return nil
	}
	return ts.Stats()
}

// ReadConverged reports whether spaceId has confirmed convergence with
// a connected peer in this run — either full two-way sync, or a clean
// inbound pull round while outbound sync-node writes are gated by
// SyncStatePlanRequired.
func (a *App) ReadConverged(spaceId string) bool {
	return a.ReadConvergedSince(spaceId, time.Time{})
}

// ReadConvergedSince reports whether spaceId has confirmed convergence
// with a currently connected responsible peer via a settled read round
// completed at or after since when non-zero.
func (a *App) ReadConvergedSince(spaceId string, since time.Time) bool {
	st := a.syncStatus.Status(spaceId)
	if st.State == space.SyncStateOffline || st.State == space.SyncStateError {
		return false
	}
	if a.CanWrite(authproto.Permission_SyncWrite, spaceId) && a.syncStatus.Converged(spaceId) {
		return true
	}
	// Syncing is read before Parked: a tree is parked before it stops
	// counting as syncing.
	if a.SyncingTreeCount(spaceId) > 0 || a.ParkedTreeCount(spaceId) > 0 {
		return false
	}
	return slices.ContainsFunc(a.PeerSyncStats(spaceId), func(p PeerSyncSnapshot) bool {
		return p.ReadSettled &&
			!p.LastSyncAt.IsZero() &&
			(since.IsZero() || (!p.LastComparedAt.IsZero() && !p.LastComparedAt.Before(since))) &&
			p.LastErr == "" &&
			p.Pending == 0 &&
			a.isLiveResponsiblePeer(spaceId, p.PeerId)
	})
}

// ReadConvergedOrMissing reports whether spaceId has either completed a
// settled read round at or after since, or is confirmed absent on every
// responsible sync node while outbound sync-node writes are gated and
// no responsible direct peers are connected for the space.
func (a *App) ReadConvergedOrMissing(ctx context.Context, spaceId string, since time.Time) bool {
	if a.ReadConvergedSince(spaceId, since) {
		return true
	}
	st := a.syncStatus.Status(spaceId)
	if st.State == space.SyncStateOffline ||
		st.State == space.SyncStateError ||
		st.NetworkPeers == 0 ||
		a.hasDirectReadPeer(spaceId, since, st) ||
		a.SyncingTreeCount(spaceId) > 0 ||
		a.ParkedTreeCount(spaceId) > 0 ||
		a.CanWrite(authproto.Permission_SyncWrite, spaceId) ||
		a.hasRecordedNodeRound(spaceId) ||
		a.nodes == nil {
		return false
	}
	_, err := a.nodes.SpaceHeader(ctx, spaceId)
	return errors.Is(err, spacesyncproto.ErrSpaceMissing)
}

func (a *App) hasDirectReadPeer(spaceId string, since time.Time, st space.SpaceSyncStatus) bool {
	if st.LocalPeers > 0 {
		return true
	}
	if a.peerManagers != nil && a.peerManagers.usedDirectPeerSince(spaceId, since) {
		return true
	}
	if st.GlobalPeers == 0 || (a.peerManagers != nil && a.peerManagers.globalPeers == nil) {
		return false
	}
	if a.peerStore == nil || a.a == nil {
		return true
	}
	pl, ok := a.a.Component(pool.CName).(pool.Pool)
	if !ok {
		return true
	}
	ownOnly := a.streamPool == nil || len(a.streamPool.Streams(nodeStreamTag)) > 0
	var ids []string
	if ownOnly {
		ids = a.peerStore.OwnGlobalPeerIds(spaceId)
	} else {
		ids = a.peerStore.GlobalPeerIds(spaceId)
	}
	return slices.ContainsFunc(ids, func(id string) bool {
		return pickNow(pl, id)
	})
}

func (a *App) hasRecordedNodeRound(spaceId string) bool {
	return slices.ContainsFunc(a.PeerSyncStats(spaceId), func(p PeerSyncSnapshot) bool {
		return !p.LastSyncAt.IsZero() &&
			p.LastErr == "" &&
			(a.nodeConf == nil || slices.Contains(a.nodeConf.NodeIds(spaceId), p.PeerId))
	})
}

// isKnownSyncPeer reports a peer spaceId may sync with again: a
// responsible node, a recorded local or global peer, or any peer with a
// live connection.
func (a *App) isKnownSyncPeer(spaceId, peerId string) bool {
	if a.nodeConf == nil || a.a == nil {
		return true
	}
	if slices.Contains(a.nodeConf.NodeIds(spaceId), peerId) {
		return true
	}
	if a.peerStore != nil &&
		(slices.Contains(a.peerStore.LocalPeerIds(spaceId), peerId) ||
			slices.Contains(a.peerStore.GlobalPeerIds(spaceId), peerId)) {
		return true
	}
	pl, ok := a.a.Component(pool.CName).(pool.Pool)
	return ok && pickNow(pl, peerId)
}

func (a *App) isLiveResponsiblePeer(spaceId, peerId string) bool {
	if peerId == "" {
		return false
	}
	if a.nodeConf == nil || a.a == nil {
		return true
	}
	pl, ok := a.a.Component(pool.CName).(pool.Pool)
	if !ok || !pickNow(pl, peerId) {
		return false
	}
	if slices.Contains(a.nodeConf.NodeIds(spaceId), peerId) {
		return true
	}
	return a.peerStore != nil &&
		(slices.Contains(a.peerStore.LocalPeerIds(spaceId), peerId) ||
			slices.Contains(a.peerStore.GlobalPeerIds(spaceId), peerId))
}

// ParkedTreeCount returns the number of spaceId's parked trees: in
// storage, possibly not in the CRDT projection (see parkedSet). The set
// outlives the space's runtime, so the count holds for a space that is
// not loaded; a closing runtime adds what its sync job still held. 0
// when the space was never loaded this session. Consumed by the
// close-time watermark gate: a space with parked trees keeps its boot
// replay.
func (a *App) ParkedTreeCount(spaceId string) int {
	a.syncersMu.Lock()
	p := a.parked[spaceId]
	a.syncersMu.Unlock()
	if p == nil {
		return 0
	}
	return p.count()
}

// CloseSyncJobs ends every space's sync job, waiting for its workers and
// inline rounds, and refuses the jobs of spaces loaded later. It must not
// be called from inside a sync round's goroutine.
func (a *App) CloseSyncJobs() {
	a.syncersMu.Lock()
	a.syncJobsClosed = true
	all := make([]*treeSyncerAdapter, 0, len(a.syncers))
	for _, ts := range a.syncers {
		all = append(all, ts)
	}
	a.syncersMu.Unlock()
	for _, ts := range all {
		ts.job.close()
	}
}

// SyncingTreeCount returns the number of trees spaceId's sync job holds
// — queued, being fetched or being replayed — plus the ones a round
// syncs inline right now. 0 when the space is not loaded.
func (a *App) SyncingTreeCount(spaceId string) int {
	a.syncersMu.Lock()
	ts := a.syncers[spaceId]
	a.syncersMu.Unlock()
	if ts == nil {
		return 0
	}
	return ts.syncingCount()
}

// pickLive reports a live pool connection to the peer within
// p2p.PickTimeout; it never dials and never waits out somebody else's
// dial.
func pickLive(pl pool.Pool, id string) bool {
	_, err := p2p.PickLive(context.Background(), pl, id)
	return err == nil
}

// p2pStateFor resolves a space's direct-peer state over both layers.
// A live LAN or global peer is Connected. With nobody live, the LAN
// verdicts (NotPossible on missing interfaces, Restricted on a denied
// local-network permission) still surface while the LAN layer is on —
// the global layer does not hide why the LAN path is down. Local
// discovery switched off stops finding peers but keeps the ones already
// known dialable, so a live LAN peer still counts and known ones make
// it NotConnected rather than NotPossible; NotPossible only when no
// layer can find anyone and nobody is known. Pure so it's unit-testable
// without the app graph.
func p2pStateFor(lanEnabled, globalEnabled bool, poss sdkp2p.Possibility, localPeerIds, globalPeerIds []string, pickable func(string) bool) space.P2PState {
	if !lanEnabled && !globalEnabled {
		return space.P2PStateNotPossible
	}
	lanUsable := lanEnabled && poss != sdkp2p.PossibilityNoInterfaces && poss != sdkp2p.PossibilityRestricted
	if lanUsable {
		for _, id := range localPeerIds {
			if pickable(id) {
				return space.P2PStateConnected
			}
		}
	}
	if globalEnabled {
		for _, id := range globalPeerIds {
			if pickable(id) {
				return space.P2PStateConnected
			}
		}
	}
	if lanEnabled {
		switch poss {
		case sdkp2p.PossibilityNoInterfaces:
			return space.P2PStateNotPossible
		case sdkp2p.PossibilityRestricted:
			return space.P2PStateRestricted
		case sdkp2p.PossibilityDisabled:
			if !globalEnabled && len(localPeerIds) == 0 {
				return space.P2PStateNotPossible
			}
		}
	}
	return space.P2PStateNotConnected
}

// globalPeersOrNil hands the peer manager its global peer source only
// when the layer is on, so an opted-out device never consults it.
func globalPeersOrNil(store *p2p.PeerStore, enabled bool) globalPeerSource {
	if !enabled {
		return nil
	}
	return store
}

// SetLocalDiscoveryEnabled switches mDNS announce and browse at runtime.
func (a *App) SetLocalDiscoveryEnabled(enabled bool) { a.discovery.SetEnabled(enabled) }

// LocalDiscoveryEnabled is the mDNS switch state.
func (a *App) LocalDiscoveryEnabled() bool { return a.discovery.Enabled() }

// PauseP2PConnector pauses global P2P connector dials and clears tracked
// live/pending connections.
func (a *App) PauseP2PConnector() {
	if a != nil && a.global != nil {
		a.global.PauseConnector()
	}
}

// WakeP2PConnector unpauses the global P2P connector and clears
// active-peer retry timers.
func (a *App) WakeP2PConnector() {
	if a != nil && a.global != nil {
		a.global.WakeConnector()
	}
}

// SetLocalDiscoveryPaused pauses or resumes mDNS for background state
// without changing the user's local-discovery setting.
func (a *App) SetLocalDiscoveryPaused(paused bool) {
	if a != nil && a.discovery != nil {
		a.discovery.SetPaused(paused)
	}
}

// RestartOrResumeLocalDiscovery clears background pause and restarts
// any still-running mDNS session so foreground recovery never stays on
// stale sockets across fast pause/resume transitions.
func (a *App) RestartOrResumeLocalDiscovery() {
	if a == nil || a.discovery == nil {
		return
	}
	a.discovery.RestartSession()
}

// CloseIroh closes the live iroh endpoint with a bounded wait.
func (a *App) CloseIroh(ctx context.Context) error {
	if a == nil || a.iroh == nil {
		return nil
	}
	return a.iroh.PauseClose(ctx)
}

// ReopenIroh closes any still-open iroh endpoint, resets stale global
// connection tracking, and opens a fresh iroh endpoint.
func (a *App) ReopenIroh(ctx context.Context) error {
	if a == nil || a.iroh == nil {
		return nil
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if err := a.iroh.PauseClose(ctx); err != nil && ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if a.global != nil {
		a.global.ResetLive()
	}
	return a.iroh.Reopen(ctx)
}

// IrohRunning reports whether the iroh endpoint is currently open.
func (a *App) IrohRunning() bool {
	return a != nil && a.iroh != nil && a.iroh.Running()
}

// LocalDiscoveryPaused reports whether mDNS is paused for background state.
func (a *App) LocalDiscoveryPaused() bool {
	return a != nil && a.discovery != nil && a.discovery.Paused()
}

// P2PConnectorPaused reports whether the global P2P connector is paused.
func (a *App) P2PConnectorPaused() bool {
	return a != nil && a.global != nil && a.global.ConnectorPaused()
}

// P2PStatus is the account-wide p2p snapshot for the debug surface:
// LAN listener state, discovery possibility, every LAN peer with its
// live-connection flag, and the global layer.
func (a *App) P2PStatus() sdkp2p.Status {
	pl := a.Pool()
	pickable := func(id string) bool { return pickLive(pl, id) }
	allPeers := a.peerStore.AllLocalPeers()
	st := sdkp2p.Status{
		PeerId:          a.keys.PeerId,
		Enabled:         a.p2pEnabled,
		LocalDiscovery:  a.discovery.Enabled(),
		ListenerStarted: a.p2pServer.Started(),
		Port:            a.p2pServer.Port(),
		Possibility:     a.discovery.Possibility(),
		State:           p2pStateFor(a.p2pEnabled, a.globalEnabled, a.discovery.Possibility(), allPeers, a.peerStore.AllGlobalPeers(), pickable),
		Global:          sdkp2p.GlobalStatus{Enabled: a.globalEnabled},
	}
	for _, peerId := range allPeers {
		ps := sdkp2p.PeerStatus{
			PeerId:    peerId,
			SpaceIds:  a.peerStore.SpaceIds(peerId),
			Connected: pickable(peerId),
		}
		for _, src := range a.peerStore.Sources(peerId) {
			ps.Sources = append(ps.Sources, src.String())
		}
		// liveness fields exist only for peers known through records
		if a.global != nil && a.peerStore.HasGlobalPeer(peerId) {
			gs := a.global.PeerStatus(peerId)
			ps.LastSeen, ps.Tier, ps.Failures = gs.LastSeen, gs.Tier, gs.Failures
		}
		st.Peers = append(st.Peers, ps)
	}
	if a.global != nil {
		st.Global = a.global.Status()
	}
	return st
}

type authLoadSnap struct {
	authSeq     uint64
	withheldSeq uint64
	wasWritable bool
}

type trackingPushGate struct {
	inner      syncdeps.PushGate
	onWithheld func(spaceId string)
}

func (g *trackingPushGate) Init(a *app.App) error { return g.inner.Init(a) }
func (g *trackingPushGate) Name() string          { return g.inner.Name() }

func (g *trackingPushGate) AllowPush(peerId, spaceId string) bool {
	ok := g.inner.AllowPush(peerId, spaceId)
	if !ok && spaceId != "" && g.onWithheld != nil {
		g.onWithheld(spaceId)
	}
	return ok
}

func (g *trackingPushGate) PushFailed(peerId, spaceId string, err error) {
	g.inner.PushFailed(peerId, spaceId, err)
}

// loadAccountKeys decodes the raw seeds from the auth.Provider into
// any-sync crypto keys. Both keys are required — empty seeds are a
// caller bug.
func loadAccountKeys(ctx context.Context, p auth.Provider) (*accountdata.AccountKeys, error) {
	if p == nil {
		return nil, fmt.Errorf("anysyncx: nil auth.Provider")
	}
	accSeed, err := p.AccountKey(ctx)
	if err != nil {
		return nil, fmt.Errorf("anysyncx: AccountKey: %w", err)
	}
	devSeed, err := p.DeviceKey(ctx)
	if err != nil {
		return nil, fmt.Errorf("anysyncx: DeviceKey: %w", err)
	}
	signKey, err := crypto.NewSigningEd25519PrivKeyFromBytes(accSeed)
	if err != nil {
		return nil, fmt.Errorf("anysyncx: account key: %w", err)
	}
	peerKey, err := crypto.NewSigningEd25519PrivKeyFromBytes(devSeed)
	if err != nil {
		return nil, fmt.Errorf("anysyncx: device key: %w", err)
	}
	return accountdata.New(peerKey, signKey), nil
}

// quiet "imported and not used" if accountservice changes.
var _ = accountservice.CName

var monoEpoch = time.Now()

func monoElapsed(epoch, now time.Time) int64 {
	return max(int64(now.Sub(epoch))+1, 1)
}

func tryEvery(last *atomic.Int64, interval time.Duration) bool {
	return tryEveryAt(last, monoElapsed(monoEpoch, time.Now()), interval)
}

func tryEveryAt(last *atomic.Int64, now int64, interval time.Duration) bool {
	for {
		prev := last.Load()
		if prev != 0 && now-prev < int64(interval) {
			return false
		}
		if last.CompareAndSwap(prev, now) {
			return true
		}
	}
}

// logAppStat logs the total and the slowest components of an any-sync
// app start or close.
func logAppStat(msg string, stat app.Stat) {
	appLog.Info(msg, zap.Duration("dur", time.Duration(stat.SpentMsTotal)*time.Millisecond),
		zap.String("slowest", logx.Slowest(logx.Millis(stat.SpentMsPerComp), 5)))
}
