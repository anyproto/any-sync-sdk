package anysyncsdk

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	anystorev1 "github.com/anyproto/any-store"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/headsync/headstorage"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/anysyncx"
	"github.com/anyproto/any-sync-sdk/space"
)

// closeBound bounds an SDK Close, and the calls that run alongside it,
// on local storage only.
const closeBound = time.Minute

// headWatermark reads the head store's MaxLastAddSeq of spaceId from its
// database; the SDK over dataDir must be closed.
func headWatermark(t *testing.T, ctx context.Context, dataDir, spaceId string) uint64 {
	t.Helper()
	db, err := anystorev1.Open(ctx, spaceDBPath(dataDir, spaceId), nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	hs, err := headstorage.New(ctx, db)
	require.NoError(t, err)
	seq, err := hs.MaxLastAddSeq(ctx)
	require.NoError(t, err)
	return seq
}

// countFor returns a count hook that reports n for spaceId alone.
func countFor(spaceId string, n int) func(string) int {
	return func(id string) int {
		if id == spaceId {
			return n
		}
		return 0
	}
}

// Close saves a caught-up space's watermark from its runtime close, once
// nothing stores or applies past it: the saved value is the head store's
// MaxLastAddSeq. A space with parked trees or an apply gap keeps the
// boot replay and saves nothing.
func TestClose_WatermarkSavedInsideClose(t *testing.T) {
	for _, tc := range []struct {
		name  string
		hook  *func(string) int
		saved bool
	}{
		{name: "caught up", saved: true},
		{name: "parked trees", hook: &parkedCountHook},
		{name: "apply gap", hook: &applyGapCountHook},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			sdk, closeSDK := openOffline(t, ctx, dir)
			waitBoot(t, ctx, sdk)
			sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "WM"})
			require.NoError(t, err)
			wmWrite(t, ctx, sp, 5)
			if tc.hook != nil {
				*tc.hook = countFor(sp.Id(), 1)
				t.Cleanup(func() { *tc.hook = nil })
			}
			require.NoError(t, closeSDK())

			head := headWatermark(t, ctx, dir, sp.Id())
			require.Positive(t, head)
			if tc.saved {
				assert.Equal(t, head, wmRead(t, dir, sp.Id()))
			} else {
				assert.Zero(t, wmRead(t, dir, sp.Id()))
			}
		})
	}
}

// A space evicted and loaded again in the session saves its watermark at
// Close; a space evicted and not loaded again saves nothing.
func TestClose_WatermarkAfterEvict(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	sdk, closeSDK := openOffline(t, ctx, dir)
	waitBoot(t, ctx, sdk)
	reloaded, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Reloaded"})
	require.NoError(t, err)
	wmWrite(t, ctx, reloaded, 3)
	evicted, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "Evicted"})
	require.NoError(t, err)
	wmWrite(t, ctx, evicted, 3)

	require.NoError(t, sdk.Spaces().Evict(ctx, reloaded.Id()))
	require.NoError(t, sdk.Spaces().Evict(ctx, evicted.Id()))
	require.False(t, resident(sdk, reloaded.Id()))
	require.False(t, resident(sdk, evicted.Id()))
	again, err := sdk.Spaces().Get(ctx, reloaded.Id())
	require.NoError(t, err)
	wmWrite(t, ctx, again, 3)
	require.False(t, resident(sdk, evicted.Id()), "nothing loads the evicted space again")
	require.NoError(t, closeSDK())

	assert.Equal(t, headWatermark(t, ctx, dir, reloaded.Id()), wmRead(t, dir, reloaded.Id()),
		"a space loaded again saves its watermark at Close")
	require.Positive(t, headWatermark(t, ctx, dir, evicted.Id()))
	assert.Zero(t, wmRead(t, dir, evicted.Id()), "an evicted space saves nothing")
}

// loadHold is where one load of an evicted space waits across Close.
type loadHold int

const (
	holdNone loadHold = iota
	// holdAdmit holds the load in its admission until Close cancels it.
	holdAdmit
	// holdAttach holds the load in its Attach, past admission, and lets
	// it go while Close runs.
	holdAttach
	// holdAttachPastClose lets the load held in its Attach go once Close
	// has returned.
	holdAttachPastClose
)

// Close with several loaded spaces returns and leaves no goroutine of
// the SDK or any-sync behind, also while evicted spaces load alongside
// it: one held across Close, two others loaded and evicted in a loop.
func TestClose_SeveralSpacesAndConcurrentLoads(t *testing.T) {
	for _, tc := range []struct {
		name string
		hold loadHold
	}{
		{name: "loaded spaces", hold: holdNone},
		{name: "load held in admission", hold: holdAdmit},
		{name: "load held in attach", hold: holdAttach},
		{name: "load held in attach past close", hold: holdAttachPastClose},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := goroutineIds()
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			sdk, closeSDK := openOffline(t, ctx, dir)
			waitBoot(t, ctx, sdk)
			ids := make([]string, 6)
			for i := range ids {
				sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: fmt.Sprintf("Close %d", i)})
				require.NoError(t, err)
				wmWrite(t, ctx, sp, 2)
				ids[i] = sp.Id()
			}

			var (
				loaders sync.WaitGroup
				gate    *admissionGate
			)
			heldDone := make(chan struct{})
			if tc.hold != holdNone {
				for _, id := range ids[3:] {
					require.NoError(t, sdk.Spaces().Evict(ctx, id))
				}
				if tc.hold == holdAdmit {
					gate = holdAdmission(t, sdk, ids[3])
				} else {
					gate = holdInAttach(t, sdk, ids[3])
				}
				loaders.Go(func() {
					defer close(heldDone)
					_, err := sdk.spaces.StoreFor(ctx, ids[3])
					switch tc.hold {
					case holdAdmit:
						assert.Error(t, err, "a load held in admission across Close does not publish")
					case holdAttach:
						assert.ErrorIs(t, err, anysyncx.ErrSpaceClosing, "a load let go after the sync jobs closed does not publish")
					}
				})
				gate.waitHeld(t)
				for _, id := range ids[4:] {
					loaders.Go(func() {
						for ctx.Err() == nil {
							if _, err := sdk.spaces.StoreFor(ctx, id); err != nil {
								return
							}
							_ = sdk.app.EvictSpace(ctx, id)
						}
					})
				}
			}

			if tc.hold == holdAttach {
				gate.releaseInClose(t, ids[0], heldDone)
			}
			require.NotEmpty(t, goroutinesSince(before, "github.com/anyproto/any-sync"), "the open SDK runs goroutines")
			closed := make(chan error, 1)
			go func() { closed <- closeSDK() }()
			select {
			case err := <-closed:
				require.NoError(t, err)
			case <-time.After(closeBound):
				require.FailNow(t, "Close does not return", "%s", allStacks())
			}
			if tc.hold == holdAttachPastClose {
				gate.release()
			}
			loadersDone := make(chan struct{})
			go func() {
				loaders.Wait()
				close(loadersDone)
			}()
			select {
			case <-loadersDone:
			case <-time.After(closeBound):
				require.FailNow(t, "loads do not return after Close", "%s", allStacks())
			}

			var left []string
			if !assert.Eventually(t, func() bool {
				left = goroutinesSince(before, "github.com/anyproto/any-sync")
				return len(left) == 0
			}, 20*time.Second, 100*time.Millisecond) {
				t.Logf("goroutines left after Close:\n%s", strings.Join(left, "\n\n"))
			}
		})
	}
}

// attachGate holds every load of one space in its Attach, past
// admission, until release, whatever the load's ctx: an Attach blocked
// on I/O.
type attachGate struct{ *admissionGate }

func (g attachGate) Admit(ctx context.Context, spaceId string) error {
	return g.sdk.spaces.Admit(ctx, spaceId)
}

func (g attachGate) Attach(ctx context.Context, sp commonspace.Space) (anysyncx.SpaceAttachment, error) {
	if sp.Id() == g.id {
		g.markHeld()
		<-g.released
	}
	return g.sdk.spaces.Attach(ctx, sp)
}

// releaseInClose lets the held load go when the SDK's Close closes
// spaceId, past the sync jobs' close, and holds that close until the
// load has returned.
func (g *admissionGate) releaseInClose(t *testing.T, spaceId string, loaded <-chan struct{}) {
	t.Helper()
	var once sync.Once
	g.sdk.spaces.SetOnWatermark(func(id string, st spacestorage.SpaceStorage) {
		if id == spaceId {
			once.Do(func() {
				g.release()
				select {
				case <-loaded:
				case <-time.After(closeBound):
					assert.Fail(t, "the held load does not return during Close")
				}
			})
		}
		g.sdk.saveWatermark(id, st)
	})
}

// holdInAttach puts an attachGate for spaceId in front of sdk's hooks
// until the test ends.
func holdInAttach(t *testing.T, sdk *SDK, spaceId string) *admissionGate {
	t.Helper()
	g := &admissionGate{sdk: sdk, id: spaceId, held: make(chan struct{}), released: make(chan struct{})}
	g.markHeld = sync.OnceFunc(func() { close(g.held) })
	g.release = sync.OnceFunc(func() { close(g.released) })
	sdk.app.SetSpaceHooks(attachGate{g})
	t.Cleanup(func() {
		g.release()
		sdk.app.SetSpaceHooks(sdk.spaces)
	})
	return g
}

// allStacks is the stack of every goroutine.
func allStacks() string {
	buf := make([]byte, 16<<20)
	return string(buf[:runtime.Stack(buf, true)])
}

// goroutineIds is the set of running goroutine ids.
func goroutineIds() map[string]struct{} {
	ids := map[string]struct{}{}
	for _, g := range strings.Split(allStacks(), "\n\n") {
		ids[goroutineId(g)] = struct{}{}
	}
	return ids
}

// goroutineId is the id in a goroutine's stack header.
func goroutineId(stack string) string {
	header, _, _ := strings.Cut(stack, " [")
	return strings.TrimPrefix(header, "goroutine ")
}

// goroutinesSince lists the stacks of goroutines started after before
// that run code under pkg, the calling goroutine aside.
func goroutinesSince(before map[string]struct{}, pkg string) []string {
	var out []string
	// runtime.Stack lists the calling goroutine first.
	for _, g := range strings.Split(allStacks(), "\n\n")[1:] {
		if _, ok := before[goroutineId(g)]; ok || !strings.Contains(g, pkg) {
			continue
		}
		out = append(out, g)
	}
	return out
}
