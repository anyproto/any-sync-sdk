package anysyncsdk

import (
	"sync"
	"time"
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
	wakeFlushMinAway   = 3 * time.Second
	wakeFlushForceAway = 60 * time.Second
)

type deviceTracker struct {
	mu        sync.Mutex
	nowFn     func() time.Time
	awaySince time.Time
	state     DeviceState
	closed    bool
}

func (d *deviceTracker) nowLocked() time.Time {
	if d.nowFn != nil {
		return d.nowFn().Round(0)
	}
	return time.Now().Round(0)
}

func (d *deviceTracker) updateLocked(state DeviceState, socketsLost bool, needsWakeFlush func() bool) deviceAction {
	now := d.nowLocked()
	switch state {
	case DeviceBackground:
		if d.state == DeviceForeground {
			d.state = DeviceBackground
			d.awaySince = now
			if socketsLost {
				return deviceFlushAndReconnect
			}
			return deviceNoAction
		}
		clockMovedBack := !d.awaySince.IsZero() && now.Before(d.awaySince)
		var away time.Duration
		if !d.awaySince.IsZero() && !clockMovedBack {
			away = now.Sub(d.awaySince)
		}
		checkWake := clockMovedBack || away >= wakeFlushMinAway
		if socketsLost || away >= wakeFlushForceAway || (checkWake && needsWakeFlush()) {
			d.awaySince = now
			return deviceFlushAndReconnect
		}
		if clockMovedBack {
			d.awaySince = now
		}
		if checkWake {
			return deviceReconnectOnly
		}
		return deviceNoAction
	case DeviceForeground:
		wasBackground := d.state == DeviceBackground
		clockMovedBack := wasBackground && !d.awaySince.IsZero() && now.Before(d.awaySince)
		var away time.Duration
		if wasBackground && !d.awaySince.IsZero() && !clockMovedBack {
			away = now.Sub(d.awaySince)
		}
		d.state = DeviceForeground
		d.awaySince = time.Time{}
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
			return deviceFlushAndReconnect
		}
		return deviceNoAction
	}
}

func (d *deviceTracker) setNow(fn func() time.Time) {
	d.mu.Lock()
	d.nowFn = fn
	d.mu.Unlock()
}

func (d *deviceTracker) inBackground() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.state == DeviceBackground
}

// SetDeviceState updates the host lifecycle state. When a flush is due,
// it flushes the connection pool before returning and wakes the
// background worker that reconnects sync-node streams.
func (s *SDK) SetDeviceState(state DeviceState, socketsLost bool) {
	if s == nil || s.app == nil {
		return
	}
	s.device.mu.Lock()
	defer s.device.mu.Unlock()
	if s.device.closed {
		return
	}
	switch s.device.updateLocked(state, socketsLost, s.app.NeedsWakeFlush) {
	case deviceFlushAndReconnect:
		s.app.FlushAndReconnect()
	case deviceReconnectOnly:
		s.app.WakeReconnect()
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
	s.device.mu.Unlock()
	if s.app != nil {
		s.app.StopReconnect()
	}
}

func (s *SDK) setWallClockForTest(fn func() time.Time) {
	s.device.setNow(fn)
}

func (s *SDK) inBackgroundForTest() bool {
	return s.device.inBackground()
}
