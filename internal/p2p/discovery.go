package p2p

import (
	"context"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync/app"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-sdk/config"
	"github.com/anyproto/any-sync-sdk/internal/logx"
	sdkp2p "github.com/anyproto/any-sync-sdk/p2p"
)

const (
	discoveryCName = "sdk.p2p.discovery"

	// DefaultServiceType is the DNS-SD service type SDK peers announce.
	// Deliberately NOT anytype-heart's "_anytype._tcp" — the protocols
	// are separate networks.
	DefaultServiceType = "_any._tcp"

	// resweepInterval paces the session watcher: interface fingerprint
	// check (restart announce/browse on change) and re-handshake of all
	// known peers (refreshes their space lists; re-dials dropped ones).
	resweepInterval = 60 * time.Second

	// sessionRetryDelay backs off between discovery sessions so a
	// driver that errors instantly can't hot-loop.
	sessionRetryDelay = 5 * time.Second

	// notifyTimeout bounds one PeerDiscovered handshake so a
	// half-reachable peer can't wedge the consumer.
	notifyTimeout = 15 * time.Second

	// closeTimeout bounds Close's wait for driver goroutines. A driver
	// that ignores cancellation past this only leaks dead sockets —
	// nothing is reused after Close.
	closeTimeout = 2 * time.Second
)

// Notifier consumes discovery results; implemented by Exchange.
type Notifier interface {
	PeerDiscovered(ctx context.Context, peer sdkp2p.DiscoveredPeer, own sdkp2p.OwnAddresses)
	// PeerLost reports a peer that left the LAN (driver lost event).
	PeerLost(peerId string)
}

type discoveryEvent struct {
	peer       sdkp2p.DiscoveredPeer
	lostPeerId string
	resweep    bool
}

// Discovery announces this device on the LAN and browses for other SDK
// peers, feeding each sighting to the Notifier (the SpaceExchangeV2
// handshake).
//
// Concurrency model, deliberately simpler than anytype-heart's:
//   - one supervisor goroutine runs announce+browse "sessions",
//     restarting them (scoped child context) when the interface set
//     changes or the driver dies — never tearing down the component;
//   - driver callbacks only enqueue onto a bounded channel;
//   - one consumer goroutine owns the known-peer map and performs all
//     notifier calls serially.
//
// Nothing is ever reassigned after Run; Close cancels one context and
// waits (bounded) on one WaitGroup.
type Discovery struct {
	cfg         config.P2P
	serviceType string
	peerId      string
	portFn      func() (port int, started bool)
	notifier    Notifier
	driver      sdkp2p.Driver

	events  chan discoveryEvent
	refresh chan struct{}
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	port    int

	// enabled is the local-discovery switch (config p2p.localDiscovery,
	// SetEnabled). Read by probe on every cycle; off reads as
	// PossibilityDisabled. paused is the separate background-lifecycle
	// pause switch, leaving the user's setting untouched.
	enabled    atomic.Bool
	paused     atomic.Bool
	restartGen atomic.Uint64

	// timing knobs — the constants above, overridable in tests.
	resweepEvery time.Duration
	retryDelay   time.Duration

	mu          sync.Mutex
	possibility sdkp2p.Possibility
	hooks       []func(sdkp2p.Possibility)
}

func NewDiscovery(cfg config.P2P, peerId string, portFn func() (int, bool), notifier Notifier) *Discovery {
	serviceType := cfg.ServiceName
	if serviceType == "" {
		serviceType = DefaultServiceType
	}
	d := &Discovery{
		cfg:          cfg,
		serviceType:  serviceType,
		peerId:       peerId,
		portFn:       portFn,
		notifier:     notifier,
		events:       make(chan discoveryEvent, 64),
		refresh:      make(chan struct{}, 1),
		resweepEvery: resweepInterval,
		retryDelay:   sessionRetryDelay,
	}
	d.enabled.Store(cfg.IsLocalDiscoveryEnabled())
	return d
}

func (d *Discovery) Init(_ *app.App) error {
	if d.driver == nil {
		if f := sdkp2p.DriverFactory(); f != nil {
			d.driver = f()
		} else {
			d.driver = dnssdDriver{}
		}
	}
	return nil
}

func (d *Discovery) Name() string { return discoveryCName }

func (d *Discovery) Run(_ context.Context) error {
	if !d.cfg.IsEnabled() {
		return nil
	}
	port, started := d.portFn()
	if !started {
		// No inbound listener (e.g. a forced p2p.Port was already taken
		// at boot) — browsing is pointless because no peer could dial
		// back. p2p reports NotPossible for the process lifetime; the
		// listener is bound once at startup and not retried, so this is
		// terminal until restart. Logged loudly so the cause is clear
		// (the possibility enum has no dedicated "listener failed").
		log.Warn("p2p discovery not starting: inbound listener is down (check p2p.Port for a conflict)")
		d.setPossibility(sdkp2p.PossibilityNoInterfaces)
		return nil
	}
	d.port = port
	ctx, cancel := context.WithCancel(context.Background())
	d.cancel = cancel
	d.wg.Add(2)
	go func() { defer d.wg.Done(); d.consumeLoop(ctx) }()
	go func() { defer d.wg.Done(); d.superviseLoop(ctx) }()
	return nil
}

func (d *Discovery) Close(_ context.Context) error {
	if d.cancel == nil {
		return nil
	}
	d.cancel()
	if !waitGroupTimeout(&d.wg, closeTimeout) {
		log.Warn("discovery close timed out waiting for driver goroutines")
	}
	return nil
}

// Possibility is the current discovery-possibility state.
func (d *Discovery) Possibility() sdkp2p.Possibility {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.possibility
}

// Enabled is the local-discovery switch state: config p2p.localDiscovery
// at start, SetEnabled afterwards. Off as well while p2p is disabled in
// config, since discovery never runs then whatever the switch says.
func (d *Discovery) Enabled() bool { return d.cfg.IsEnabled() && d.enabled.Load() }

// Paused reports whether mDNS is paused for device background state.
func (d *Discovery) Paused() bool { return d != nil && d.paused.Load() }

func (d *Discovery) active() bool { return d.enabled.Load() && !d.paused.Load() }

// SetEnabled switches mDNS announce and browse on or off at runtime
// (SDK.SetLocalDiscoveryEnabled has the contract). Off ends a live
// session at once and keeps the supervisor from starting another; on
// starts a session as soon as the probe allows, cutting short any retry
// backoff. A restatement is a no-op.
func (d *Discovery) SetEnabled(enabled bool) {
	if d.enabled.Swap(enabled) == enabled {
		return
	}
	d.nudge()
}

// SetPaused pauses or resumes mDNS for device background state without
// changing the user's local-discovery setting.
func (d *Discovery) SetPaused(paused bool) {
	if d == nil {
		return
	}
	if d.paused.Swap(paused) == paused {
		return
	}
	if !paused {
		d.restartGen.Add(1)
	}
	d.nudge()
	if !paused && d.Enabled() {
		d.emit(discoveryEvent{resweep: true})
	}
}

// RestartSession clears any pause and forces a running session to close
// its sockets and start a fresh one without waiting for retry backoff.
func (d *Discovery) RestartSession() {
	if d == nil {
		return
	}
	d.paused.Store(false)
	d.restartGen.Add(1)
	d.nudge()
	if d.Enabled() {
		d.emit(discoveryEvent{resweep: true})
	}
}

// nudge wakes the supervisor to re-probe now rather than at its next
// cycle. Non-blocking and coalescing: a burst collapses into one
// re-probe, and a nudge sent while nothing is listening is held until
// something is.
func (d *Discovery) nudge() {
	select {
	case d.refresh <- struct{}{}:
	default:
	}
}

// RegisterPossibilityHook adds a callback fired (outside locks) on
// every possibility change. Used by sync status.
func (d *Discovery) RegisterPossibilityHook(fn func(sdkp2p.Possibility)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.hooks = append(d.hooks, fn)
}

// Port is the announced QUIC listen port (zero before Run).
func (d *Discovery) Port() int { return d.port }

func (d *Discovery) setPossibility(p sdkp2p.Possibility) {
	d.mu.Lock()
	if d.possibility == p {
		d.mu.Unlock()
		return
	}
	d.possibility = p
	hooks := d.hooks
	d.mu.Unlock()
	log.Info("discovery possibility changed", zap.Stringer("state", p))
	for _, fn := range hooks {
		fn(p)
	}
}

// superviseLoop re-runs discovery sessions until the component closes.
// Each iteration re-probes possibility, so plugging in a cable or
// granting the iOS permission is picked up within a retry cycle, and
// the switch turning on is picked up at once through its nudge.
func (d *Discovery) superviseLoop(ctx context.Context) {
	for ctx.Err() == nil {
		p := d.probe(ctx)
		// Re-read after the probe: a flip in between must neither
		// publish Possible nor start a session; its nudge is consumed
		// by backOff.
		if !d.active() {
			p = sdkp2p.PossibilityDisabled
		}
		d.setPossibility(p)
		restarted := false
		if p == sdkp2p.PossibilityPossible {
			restarted = d.runSession(ctx)
		}
		if restarted && d.active() {
			continue
		}
		if !d.backOff(ctx) {
			return
		}
	}
}

// backOff paces the supervisor between sessions, cutting the wait short
// on a nudge: a host that has just switched discovery on should not sit
// out a delay it knows is pointless. Reports false when the component
// is closing.
func (d *Discovery) backOff(ctx context.Context) bool {
	timer := time.NewTimer(d.retryDelay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-d.refresh:
		return true
	case <-timer.C:
		return true
	}
}

// runSession runs one announce+browse pair under a child context and
// blocks until it ends: driver death, interface-set change (watcher
// cancels for a clean restart), the switch turning off, pause/restart,
// or component close. Reports whether a restart was requested.
func (d *Discovery) runSession(ctx context.Context) bool {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sessionGen := d.restartGen.Load()
	fingerprint := interfaceFingerprint()
	var swg sync.WaitGroup
	swg.Add(2)
	go func() {
		defer swg.Done()
		defer cancel() // announce died → end the session
		if !d.active() {
			return // switched off or paused since the supervisor's check: no multicast
		}
		if err := d.driver.Announce(sctx, sdkp2p.Announcement{
			PeerId:      d.peerId,
			Port:        d.port,
			ServiceType: d.serviceType,
		}); err != nil && sctx.Err() == nil {
			log.Warn("discovery announce", zap.Error(err))
		}
	}()
	go func() {
		defer swg.Done()
		defer cancel() // browse died → end the session
		if !d.active() {
			return
		}
		if err := d.driver.Browse(sctx, d.serviceType, d.onFound, d.onLost); err != nil && sctx.Err() == nil {
			log.Warn("discovery browse", zap.Error(err))
		}
	}()

	ticker := time.NewTicker(d.resweepEvery)
	defer ticker.Stop()
	endSession := func() {
		cancel()
		if !waitGroupTimeout(&swg, closeTimeout) {
			log.Warn("discovery session end timed out waiting for driver goroutines")
		}
	}
	// ended ends the live session once inactive and records Disabled at
	// once (the supervisor only re-probes between sessions, after its
	// backoff). The platform probe is not re-read here: one flaky answer
	// must not kill a healthy session.
	ended := func() bool {
		if d.active() {
			return false
		}
		log.Info("local discovery inactive, ending session")
		endSession()
		if !d.active() {
			d.setPossibility(sdkp2p.PossibilityDisabled)
		}
		return true
	}
	for {
		select {
		case <-sctx.Done():
			if !waitGroupTimeout(&swg, closeTimeout) {
				log.Warn("discovery session end timed out waiting for driver goroutines")
			}
			return d.restartGen.Load() != sessionGen
		case <-d.refresh:
			if ended() {
				return false
			}
			if d.restartGen.Load() != sessionGen {
				log.Info("restarting discovery session")
				endSession()
				return true
			}
		case <-ticker.C:
			if fp := interfaceFingerprint(); fp != fingerprint {
				log.Info("network interfaces changed, restarting discovery session")
				endSession()
				return false
			}
			d.emit(discoveryEvent{resweep: true})
		}
	}
}

// consumeLoop is the single goroutine that owns the known-peer map and
// calls the notifier. Serial by design: one handshake at a time keeps
// dial storms and lock interplay out of the picture.
func (d *Discovery) consumeLoop(ctx context.Context) {
	known := map[string]sdkp2p.DiscoveredPeer{}
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-d.events:
			switch {
			case ev.resweep:
				if d.paused.Load() {
					continue
				}
				for _, p := range known {
					if d.paused.Load() {
						break
					}
					d.notify(ctx, p)
				}
			case ev.lostPeerId != "":
				delete(known, ev.lostPeerId)
				d.notifier.PeerLost(ev.lostPeerId)
			default:
				if ev.peer.PeerId == "" || ev.peer.PeerId == d.peerId {
					continue
				}
				known[ev.peer.PeerId] = ev.peer
				if d.paused.Load() {
					continue
				}
				d.notify(ctx, ev.peer)
			}
		}
	}
}

func (d *Discovery) notify(ctx context.Context, p sdkp2p.DiscoveredPeer) {
	nctx, cancel := context.WithTimeout(ctx, notifyTimeout)
	defer cancel()
	d.notifier.PeerDiscovered(nctx, p, sdkp2p.OwnAddresses{Addrs: ownIPv4s(), Port: d.port})
}

// onFound / onLost run on driver goroutines — enqueue only, never
// block. A full channel drops the event; the periodic resweep and
// mDNS re-announces recover anything missed.
func (d *Discovery) onFound(p sdkp2p.DiscoveredPeer) { d.emit(discoveryEvent{peer: p}) }
func (d *Discovery) onLost(peerId string)            { d.emit(discoveryEvent{lostPeerId: peerId}) }

// droppedEventLog holds the dropped-event line to one a minute.
var droppedEventLog logx.Every

func (d *Discovery) emit(ev discoveryEvent) {
	select {
	case d.events <- ev:
	default:
		if held, ok := droppedEventLog.Allow(); ok {
			log.Warn("discovery event dropped, queue full", logx.Held(held))
		}
	}
}

// probe determines whether discovery can work right now: Disabled while
// the switch is off; otherwise the injected platform probe if any (iOS),
// else "is there a usable multicast interface with an IPv4 address".
func (d *Discovery) probe(ctx context.Context) sdkp2p.Possibility {
	if !d.active() {
		return sdkp2p.PossibilityDisabled
	}
	if f := sdkp2p.PossibilityProbe(); f != nil {
		p := f(ctx, d.port)
		// A platform probe may take seconds (iOS self-dials); a switch
		// flipped off or paused meanwhile must not be outvoted by its answer.
		if !d.active() {
			return sdkp2p.PossibilityDisabled
		}
		return p
	}
	if len(ownIPv4s()) == 0 {
		return sdkp2p.PossibilityNoInterfaces
	}
	return sdkp2p.PossibilityPossible
}

// CurrentOwnAddresses is this device's announce right now: LAN IPv4s
// plus the given listen port. Used by the exchange's proactive
// re-handshake.
func CurrentOwnAddresses(port int) sdkp2p.OwnAddresses {
	return sdkp2p.OwnAddresses{Addrs: ownIPv4s(), Port: port}
}

// ownIPv4s enumerates this device's LAN IPv4 addresses on usable
// (up, multicast, non-loopback) interfaces.
func ownIPv4s() []string {
	ifaces, err := sdkp2p.InterfaceProvider()()
	if err != nil {
		return nil
	}
	var out []string
	for _, iface := range ifaces {
		if !usableInterface(iface) {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, addr := range addrs {
			ipNet, ok := addr.(*net.IPNet)
			if !ok {
				continue
			}
			if ip4 := ipNet.IP.To4(); ip4 != nil {
				out = append(out, ip4.String())
			}
		}
	}
	return out
}

func usableInterface(iface net.Interface) bool {
	return iface.Flags&net.FlagUp != 0 &&
		iface.Flags&net.FlagMulticast != 0 &&
		iface.Flags&net.FlagLoopback == 0
}

// interfaceFingerprint summarizes the usable-interface set; sessions
// restart when it changes. Names+flags+addrs, order-independent.
func interfaceFingerprint() string {
	ifaces, err := sdkp2p.InterfaceProvider()()
	if err != nil {
		return "err:" + err.Error()
	}
	parts := make([]string, 0, len(ifaces))
	for _, iface := range ifaces {
		if !usableInterface(iface) {
			continue
		}
		p := iface.Name
		if addrs, aErr := iface.Addrs(); aErr == nil {
			for _, a := range addrs {
				p += "|" + a.String()
			}
		}
		parts = append(parts, p)
	}
	slices.Sort(parts)
	return strings.Join(parts, ";")
}

func waitGroupTimeout(wg *sync.WaitGroup, timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}
