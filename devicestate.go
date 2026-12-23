package anysyncsdk

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"
)

// DeviceState reports whether the host application is on screen or may
// be suspended by the operating system.
type DeviceState uint8

const (
	// DeviceForeground is the zero value: a host that never calls
	// SetDeviceState is treated as foreground.
	DeviceForeground DeviceState = iota
	// DeviceBackground reports that the host left the screen and may
	// be suspended at any moment.
	DeviceBackground
)

type deviceAction uint8

const (
	deviceNoAction deviceAction = iota
	deviceReconnectOnly
	deviceFlushAndReconnect
)

const (
	wakeFlushMinAway     = 3 * time.Second
	wakeFlushForceAway   = 60 * time.Second
	backgroundPauseGrace = 3 * time.Second
	reopenIrohRetryMin   = 100 * time.Millisecond
	reopenIrohRetryMax   = 5 * time.Second
)

type p2pSnapshot struct {
	enteredBgAt    time.Time
	grace          time.Duration
	now            time.Time
	bgSeq          uint64
	reopenSeq      uint64
	state          DeviceState
	pauseImmediate bool
	closed         bool
}

type deviceTracker struct {
	mu             sync.Mutex
	nowFn          func() time.Time
	awaySince      time.Time
	enteredBgAt    time.Time
	grace          time.Duration
	bgSeq          uint64
	reopenSeq      uint64
	p2pWake        chan struct{}
	p2pCancel      context.CancelFunc
	p2pDone        chan struct{}
	state          DeviceState
	pauseImmediate bool
	bgReconnected  bool
	closed         bool
}

func (d *deviceTracker) nowLocked() time.Time {
	if d.nowFn != nil {
		return d.nowFn().Round(0)
	}
	return time.Now().Round(0)
}

func (d *deviceTracker) graceLocked() time.Duration {
	if d.grace > 0 {
		return d.grace
	}
	return backgroundPauseGrace
}

func (d *deviceTracker) updateLocked(state DeviceState, socketsLost bool, needsWakeFlush func() bool) deviceAction {
	now := d.nowLocked()
	switch state {
	case DeviceBackground:
		if d.state == DeviceForeground {
			d.state = DeviceBackground
			d.awaySince = now
			d.enteredBgAt = now
			d.bgSeq++
			d.pauseImmediate = socketsLost
			d.bgReconnected = socketsLost
			if socketsLost {
				return deviceFlushAndReconnect
			}
			return deviceNoAction
		}
		bgClockMovedBack := !d.enteredBgAt.IsZero() && now.Before(d.enteredBgAt)
		var bgAway time.Duration
		if !d.enteredBgAt.IsZero() && !bgClockMovedBack {
			bgAway = now.Sub(d.enteredBgAt)
		}
		if socketsLost || bgClockMovedBack || bgAway >= d.graceLocked() {
			d.pauseImmediate = true
		}

		clockMovedBack := !d.awaySince.IsZero() && now.Before(d.awaySince)
		var away time.Duration
		if !d.awaySince.IsZero() && !clockMovedBack {
			away = now.Sub(d.awaySince)
		}
		checkWake := clockMovedBack || away >= wakeFlushMinAway
		if socketsLost || away >= wakeFlushForceAway || (checkWake && needsWakeFlush()) {
			d.awaySince = now
			d.bgReconnected = true
			return deviceFlushAndReconnect
		}
		if clockMovedBack {
			d.awaySince = now
		}
		if checkWake {
			d.bgReconnected = true
			return deviceReconnectOnly
		}
		return deviceNoAction
	case DeviceForeground:
		wasBackground := d.state == DeviceBackground
		bgClockMovedBack := wasBackground && !d.enteredBgAt.IsZero() && now.Before(d.enteredBgAt)
		var bgAway time.Duration
		if wasBackground && !d.enteredBgAt.IsZero() && !bgClockMovedBack {
			bgAway = now.Sub(d.enteredBgAt)
		}

		clockMovedBack := wasBackground && !d.awaySince.IsZero() && now.Before(d.awaySince)
		var away time.Duration
		if wasBackground && !d.awaySince.IsZero() && !clockMovedBack {
			away = now.Sub(d.awaySince)
		}
		wasPauseImmediate := d.pauseImmediate
		d.state = DeviceForeground
		d.awaySince = time.Time{}
		d.enteredBgAt = time.Time{}
		d.pauseImmediate = false
		d.bgReconnected = false
		if socketsLost || (wasBackground && (wasPauseImmediate || bgClockMovedBack || bgAway >= wakeFlushMinAway)) {
			d.reopenSeq++
		}
		checkWake := wasBackground && (clockMovedBack || away >= wakeFlushMinAway)
		if socketsLost || away >= wakeFlushForceAway || (checkWake && needsWakeFlush()) {
			return deviceFlushAndReconnect
		}
		if checkWake {
			return deviceReconnectOnly
		}
		return deviceNoAction
	default:
		if socketsLost {
			if d.state == DeviceBackground {
				d.pauseImmediate = true
				d.bgReconnected = true
			} else {
				d.reopenSeq++
			}
			return deviceFlushAndReconnect
		}
		return deviceNoAction
	}
}

func (d *deviceTracker) snapshot() p2pSnapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	return p2pSnapshot{
		enteredBgAt:    d.enteredBgAt,
		grace:          d.graceLocked(),
		now:            d.nowLocked(),
		bgSeq:          d.bgSeq,
		reopenSeq:      d.reopenSeq,
		state:          d.state,
		pauseImmediate: d.pauseImmediate,
		closed:         d.closed,
	}
}

func (d *deviceTracker) markPauseDue(bgSeq uint64) {
	d.mu.Lock()
	if d.state == DeviceBackground && d.bgSeq == bgSeq {
		d.pauseImmediate = true
	}
	d.mu.Unlock()
}

func (d *deviceTracker) wakeLocked() {
	if d.p2pWake == nil {
		return
	}
	select {
	case d.p2pWake <- struct{}{}:
	default:
	}
}

func (d *deviceTracker) setNow(fn func() time.Time) {
	d.mu.Lock()
	d.nowFn = fn
	d.mu.Unlock()
}

func (d *deviceTracker) setGrace(grace time.Duration) {
	d.mu.Lock()
	d.grace = grace
	d.mu.Unlock()
}

func (d *deviceTracker) inBackground() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.state == DeviceBackground
}

// SetDeviceState updates the host lifecycle state. When a flush is due,
// it flushes the connection pool before returning and wakes the
// background workers that reconnect sync-node streams and pause or
// reopen P2P transports.
//
// Once background pause takes effect (after the grace window or
// immediately when socketsLost is true), mDNS and the global P2P
// connector pause, the iroh endpoint closes, and while no sync-node
// stream is open each space parks its node-subscription retries and
// resolves periodic head-sync and KeepAlive sync nodes only from
// already-live pooled connections without dialing. With a live
// sync-node stream open in the background, subscriptions and periodic
// head-sync continue as normal; explicit fetches and outbound writes
// always dial sync nodes on demand. If no reconnect pass ran on entry
// and no sync-node stream is open, one bounded reconnect pass runs.
// Opening a sync-node stream or transitioning to DeviceForeground wakes
// parked loops immediately without waiting for iroh to reopen.
func (s *SDK) SetDeviceState(state DeviceState, socketsLost bool) {
	if s == nil || s.app == nil {
		return
	}
	s.device.mu.Lock()
	defer s.device.mu.Unlock()
	if s.device.closed {
		return
	}
	action := s.device.updateLocked(state, socketsLost, s.app.NeedsWakeFlush)
	s.app.SetDeviceInBackground(s.device.state == DeviceBackground)
	s.startP2PWorkerLocked()
	s.device.wakeLocked()
	switch action {
	case deviceFlushAndReconnect:
		s.app.FlushAndReconnect()
	case deviceReconnectOnly:
		s.app.WakeReconnect()
	}
	if state == DeviceForeground {
		s.app.SetBackgroundNodePaused(false)
	}
}

func (s *SDK) activateBackgroundNodePause(bgSeq uint64) (active, needReconnect bool) {
	s.device.mu.Lock()
	if !s.device.closed && s.device.state == DeviceBackground && s.device.bgSeq == bgSeq {
		active = true
		needReconnect = !s.device.bgReconnected
		s.device.bgReconnected = true
		s.app.SetBackgroundNodePaused(true)
	}
	s.device.mu.Unlock()
	return active, needReconnect
}

func (s *SDK) startP2PWorkerLocked() {
	if s.device.p2pDone != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	wake := make(chan struct{}, 1)
	done := make(chan struct{})
	s.device.p2pWake = wake
	s.device.p2pCancel = cancel
	s.device.p2pDone = done
	go s.p2pLoop(ctx, done, wake)
}

func (s *SDK) p2pLoop(ctx context.Context, done chan struct{}, wake <-chan struct{}) {
	defer close(done)
	var (
		paused           bool
		nodePausedBgSeq  uint64
		handledReopenSeq uint64
		irohRetryDelay   time.Duration
	)
	for ctx.Err() == nil {
		snap := s.device.snapshot()
		if snap.closed {
			return
		}
		switch snap.state {
		case DeviceBackground:
			if !paused || nodePausedBgSeq != snap.bgSeq {
				clockMovedBack := !snap.enteredBgAt.IsZero() && snap.now.Before(snap.enteredBgAt)
				var elapsed time.Duration
				if !snap.enteredBgAt.IsZero() && !clockMovedBack {
					elapsed = snap.now.Sub(snap.enteredBgAt)
				}
				if snap.pauseImmediate || snap.reopenSeq != handledReopenSeq || clockMovedBack || elapsed >= snap.grace {
					active, needReconnect := s.activateBackgroundNodePause(snap.bgSeq)
					if !active {
						continue
					}
					nodePausedBgSeq = snap.bgSeq
					if needReconnect {
						s.app.EnsureBackgroundReconnect()
					} else {
						s.app.ArmBackgroundReconnectIfNoSpaces()
					}
					if !paused {
						s.app.PauseP2PConnector()
						s.app.SetLocalDiscoveryPaused(true)
						_ = s.app.CloseIroh(ctx)
						if ctx.Err() != nil {
							return
						}
						paused = true
						irohRetryDelay = 0
					}
					handledReopenSeq = snap.reopenSeq
					continue
				}
				timer := time.NewTimer(snap.grace - elapsed)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-wake:
					timer.Stop()
				case <-timer.C:
					s.device.markPauseDue(snap.bgSeq)
				}
				continue
			}
		case DeviceForeground:
			nodePausedBgSeq = 0
			if paused || snap.reopenSeq != handledReopenSeq || irohRetryDelay > 0 {
				s.app.SetBackgroundNodePaused(false)
				needWake := paused || snap.reopenSeq != handledReopenSeq
				if !paused && irohRetryDelay == 0 {
					s.app.PauseP2PConnector()
				}
				if needWake {
					s.app.RestartOrResumeLocalDiscovery()
				}
				if err := s.app.ReopenIroh(ctx); err != nil {
					if ctx.Err() != nil {
						return
					}
					log.Warn("reopen iroh on foreground", zap.Error(err))
					paused = false
					handledReopenSeq = snap.reopenSeq
					if irohRetryDelay <= 0 {
						irohRetryDelay = reopenIrohRetryMin
					} else {
						irohRetryDelay = min(irohRetryDelay*2, reopenIrohRetryMax)
					}
					timer := time.NewTimer(irohRetryDelay)
					select {
					case <-ctx.Done():
						timer.Stop()
						return
					case <-wake:
						timer.Stop()
					case <-timer.C:
					}
					continue
				}
				if ctx.Err() != nil {
					return
				}
				s.app.WakeP2PConnector()
				paused = false
				irohRetryDelay = 0
				handledReopenSeq = snap.reopenSeq
				continue
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		}
	}
}

func (s *SDK) closeDeviceState() {
	if s == nil {
		return
	}
	if s.app != nil {
		s.app.CancelReconnect()
	}
	s.device.mu.Lock()
	s.device.closed = true
	p2pCancel := s.device.p2pCancel
	p2pDone := s.device.p2pDone
	s.device.mu.Unlock()
	if p2pCancel != nil {
		p2pCancel()
	}
	if p2pDone != nil {
		<-p2pDone
	}
	if s.app != nil {
		s.app.StopReconnect()
	}
}

func (s *SDK) setWallClockForTest(fn func() time.Time) {
	s.device.setNow(fn)
}

func (s *SDK) setBackgroundGraceForTest(d time.Duration) {
	s.device.setGrace(d)
}

func (s *SDK) inBackgroundForTest() bool {
	return s.device.inBackground()
}
