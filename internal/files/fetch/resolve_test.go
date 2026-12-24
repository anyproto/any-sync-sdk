package fetch

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const signedQuery = "sig=secret"

// goneServer is a public read that answers every request with status
// while gone is set, and serves car otherwise.
type goneServer struct {
	url      string
	gone     atomic.Bool
	requests atomic.Int64
}

func newGoneServer(t *testing.T, status int, car []byte) *goneServer {
	t.Helper()
	g := &goneServer{}
	g.gone.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.requests.Add(1)
		if g.gone.Load() {
			http.Error(w, "gone", status)
			return
		}
		http.ServeContent(w, r, "", time.Unix(0, 0), bytes.NewReader(car))
	}))
	t.Cleanup(srv.Close)
	g.url = srv.URL
	return g
}

// serveSigned is the object store behind a signed URL: a path unlike
// the public one, readable only with the signature in the query. A nil
// car answers 404.
func serveSigned(t *testing.T, car []byte) (signedURL string, requests *atomic.Int64) {
	t.Helper()
	requests = &atomic.Int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/bucket/object" || r.URL.RawQuery != signedQuery || car == nil {
			http.NotFound(w, r)
			return
		}
		http.ServeContent(w, r, "", time.Unix(0, 0), bytes.NewReader(car))
	}))
	t.Cleanup(srv.Close)
	return srv.URL + "/bucket/object?" + signedQuery, requests
}

// fakeResolver is a URLResolver with a fixed answer.
type fakeResolver struct {
	url   string
	err   error
	calls atomic.Int64

	spaceId string
	root    cid.Cid
}

func (f *fakeResolver) resolve(_ context.Context, spaceId string, root cid.Cid) (string, error) {
	f.calls.Add(1)
	f.spaceId, f.root = spaceId, root
	return f.url, f.err
}

// countingTransport counts the requests that got an answer; onAnswer,
// when set, runs before the client sees each.
type countingTransport struct {
	onAnswer func()
	answered atomic.Int64
}

func (c *countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	c.answered.Add(1)
	if c.onAnswer != nil {
		c.onAnswer()
	}
	return resp, err
}

func shrinkPromotionDelay(t *testing.T) {
	t.Helper()
	restore := promotionDelay
	promotionDelay = 10 * time.Millisecond
	t.Cleanup(func() { promotionDelay = restore })
}

// A gone public object is read from the resolver's URL at once, with no
// promotion wait.
func TestGonePublicObjectReadsFromResolvedURL(t *testing.T) {
	ctx := context.Background()
	car, root, key, plain := buildSource(t, 3_200_000)

	for name, status := range map[string]int{"404": http.StatusNotFound, "403": http.StatusForbidden} {
		t.Run(name, func(t *testing.T) {
			public := newGoneServer(t, status, car)
			signedURL, signedRequests := serveSigned(t, car)
			res := &fakeResolver{url: signedURL}
			svc := New(newStore(t), staticBase(public.url))
			svc.SetURLResolver(res.resolve)

			f, err := svc.Open(ctx, Object{SpaceId: spaceId, Root: root, Durable: true}, key, "file1")
			require.NoError(t, err)
			got, err := io.ReadAll(f)
			require.NoError(t, err)
			require.NoError(t, f.Close())

			assert.True(t, bytes.Equal(plain, got), "plaintext round-trip")
			assert.EqualValues(t, 1, res.calls.Load())
			assert.Equal(t, spaceId, res.spaceId)
			assert.True(t, root.Equals(res.root))
			assert.EqualValues(t, 1, public.requests.Load(), "no promotion retry: the reader stays on the resolved url")
			assert.Greater(t, signedRequests.Load(), int64(1))
		})
	}
}

// An object that goes missing under an open file is resolved by the
// range read that meets it.
func TestGoneMidReadResolves(t *testing.T) {
	ctx := context.Background()
	car, root, key, plain := buildSource(t, 3_200_000)
	public := newGoneServer(t, http.StatusNotFound, car)
	public.gone.Store(false)
	signedURL, _ := serveSigned(t, car)
	res := &fakeResolver{url: signedURL}
	svc := New(newStore(t), staticBase(public.url))
	svc.SetURLResolver(res.resolve)

	f, err := svc.Open(ctx, Object{SpaceId: spaceId, Root: root, Durable: true}, key, "file1")
	require.NoError(t, err)
	require.Zero(t, res.calls.Load())
	public.gone.Store(true)
	got, err := io.ReadAll(f)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	assert.True(t, bytes.Equal(plain, got), "plaintext round-trip")
	assert.EqualValues(t, 1, res.calls.Load())
}

// A resolver that fails, or that is not set, leaves the promotion
// retries and ErrRemoteGone as they are.
func TestGonePublicObjectWithoutResolvedURL(t *testing.T) {
	shrinkPromotionDelay(t)
	ctx := context.Background()
	_, root, key, _ := buildSource(t, 100_000)
	wantRequests := int64(promotionRetries + 1)

	for name, status := range map[string]int{"404": http.StatusNotFound, "403": http.StatusForbidden} {
		t.Run("resolver fails/"+name, func(t *testing.T) {
			public := newGoneServer(t, status, nil)
			res := &fakeResolver{err: errors.New("forbidden")}
			svc := New(newStore(t), staticBase(public.url))
			svc.SetURLResolver(res.resolve)

			_, err := svc.Open(ctx, Object{SpaceId: spaceId, Root: root, Durable: true}, key, "file1")
			require.ErrorIs(t, err, ErrRemoteGone)
			assert.EqualValues(t, 1, res.calls.Load())
			assert.Equal(t, wantRequests, public.requests.Load())
		})

		t.Run("no resolver/"+name, func(t *testing.T) {
			public := newGoneServer(t, status, nil)
			svc := New(newStore(t), staticBase(public.url))

			_, err := svc.Open(ctx, Object{SpaceId: spaceId, Root: root, Durable: true}, key, "file1")
			require.ErrorIs(t, err, ErrRemoteGone)
			assert.Equal(t, wantRequests, public.requests.Load())
		})
	}
}

// A resolved URL that is gone too is retried like the public one, and
// its query stays out of the error.
func TestResolvedURLGone(t *testing.T) {
	shrinkPromotionDelay(t)
	ctx := context.Background()
	_, root, key, _ := buildSource(t, 100_000)
	public := newGoneServer(t, http.StatusNotFound, nil)
	signedURL, signedRequests := serveSigned(t, nil)
	res := &fakeResolver{url: signedURL}
	svc := New(newStore(t), staticBase(public.url))
	svc.SetURLResolver(res.resolve)

	_, err := svc.Open(ctx, Object{SpaceId: spaceId, Root: root, Durable: true}, key, "file1")
	require.ErrorIs(t, err, ErrRemoteGone)
	assert.NotContains(t, err.Error(), signedQuery)
	assert.EqualValues(t, 1, res.calls.Load())
	assert.EqualValues(t, 1, signedRequests.Load(), "a resolved url that failed is not asked again")
	assert.EqualValues(t, promotionRetries+1, public.requests.Load())
}

// A signed URL that stops answering sends the open file back to the
// public URL, where the object is by then.
func TestExpiredResolvedURLReturnsToPublic(t *testing.T) {
	ctx := context.Background()
	car, root, key, plain := buildSource(t, 3_200_000)
	public := newGoneServer(t, http.StatusNotFound, car)
	var expired atomic.Bool
	signed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if expired.Load() {
			http.Error(w, "expired", http.StatusForbidden)
			return
		}
		http.ServeContent(w, r, "", time.Unix(0, 0), bytes.NewReader(car))
	}))
	t.Cleanup(signed.Close)
	res := &fakeResolver{url: signed.URL + "/bucket/object?" + signedQuery}
	svc := New(newStore(t), staticBase(public.url))
	svc.SetURLResolver(res.resolve)

	f, err := svc.Open(ctx, Object{SpaceId: spaceId, Root: root, Durable: true}, key, "file1")
	require.NoError(t, err)
	expired.Store(true)
	public.gone.Store(false)
	got, err := io.ReadAll(f)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	assert.True(t, bytes.Equal(plain, got), "plaintext round-trip")
	assert.EqualValues(t, 1, res.calls.Load())
}

// A signed URL that cannot be reached keeps its query out of the error.
func TestUnreachableResolvedURLHidesQuery(t *testing.T) {
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL + "/bucket/object?" + signedQuery
	dead.Close()

	rc := &remoteCar{hc: http.DefaultClient, public: deadURL, url: deadURL}
	_, err := rc.ReadRange(context.Background(), 0, 16)
	require.ErrorIs(t, err, ErrNotAvailable)
	assert.Contains(t, err.Error(), "/bucket/object")
	assert.NotContains(t, err.Error(), signedQuery)
}

// Concurrent reads that all meet a gone object share one resolve.
func TestConcurrentGoneReadsResolveOnce(t *testing.T) {
	const readers = 8
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	body := bytes.Repeat([]byte("0123456789abcdef"), 64)
	signedURL, _ := serveSigned(t, body)

	// Every reader is refused before the resolver answers.
	var (
		refused    atomic.Int64
		allRefused = make(chan struct{})
	)
	public := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
		if refused.Add(1) == readers {
			close(allRefused)
		}
	}))
	t.Cleanup(public.Close)

	var calls atomic.Int64
	rc := &remoteCar{hc: http.DefaultClient, public: public.URL, url: public.URL, resolve: func(ctx context.Context) (string, error) {
		calls.Add(1)
		select {
		case <-allRefused:
		case <-ctx.Done():
			return "", ctx.Err()
		}
		return signedURL, nil
	}}

	var (
		wg   sync.WaitGroup
		errs [readers]error
		data [readers][]byte
	)
	for i := range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i%2 == 0 {
				data[i], errs[i] = rc.ReadRange(ctx, int64(i), 16)
				return
			}
			var head []byte
			head, _, errs[i] = rc.ReadProbe(ctx)
			if len(head) >= i+16 {
				data[i] = head[i : i+16]
			}
		}()
	}
	wg.Wait()

	for i := range readers {
		require.NoError(t, errs[i])
		assert.Equal(t, body[i:i+16], data[i])
	}
	assert.EqualValues(t, 1, calls.Load())
	assert.EqualValues(t, readers, refused.Load(), "the reader stays on the resolved url")
}

// A read that gives up while another read's resolve is in flight ends
// with the gone answer it already has.
func TestCancelledReadDoesNotWaitForResolve(t *testing.T) {
	public := newGoneServer(t, http.StatusNotFound, nil)
	release := make(chan struct{})
	resolving := make(chan struct{})
	var calls atomic.Int64
	transport := &countingTransport{}
	rc := &remoteCar{hc: &http.Client{Transport: transport}, public: public.url, url: public.url, resolve: func(context.Context) (string, error) {
		if calls.Add(1) == 1 {
			close(resolving)
		}
		<-release
		return "", errors.New("forbidden")
	}}

	first := make(chan error, 1)
	go func() {
		_, err := rc.ReadRange(context.Background(), 0, 16)
		first <- err
	}()
	<-resolving

	ctx, cancel := context.WithCancel(context.Background())
	second := make(chan error, 1)
	go func() {
		_, err := rc.ReadRange(ctx, 0, 16)
		second <- err
	}()
	// The second read has its gone answer and parks behind the first's
	// resolve.
	require.Eventually(t, func() bool { return transport.answered.Load() == 2 }, 5*time.Second, 5*time.Millisecond)
	cancel()
	select {
	case err := <-second:
		require.ErrorIs(t, err, ErrRemoteGone)
	case <-time.After(5 * time.Second):
		require.Fail(t, "a cancelled read waited for the resolve")
	}

	close(release)
	require.ErrorIs(t, <-first, ErrRemoteGone)
	assert.EqualValues(t, 1, calls.Load())
}

// A read that gives up while the resolved URL answers does not retire that
// URL: the reader's other reads go on using it.
func TestCancelledReadKeepsTheResolvedURL(t *testing.T) {
	body := bytes.Repeat([]byte("0123456789abcdef"), 4)
	public := newGoneServer(t, http.StatusNotFound, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var requests atomic.Int64
	signed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			cancel()
			<-r.Context().Done()
			return
		}
		http.ServeContent(w, r, "", time.Unix(0, 0), bytes.NewReader(body))
	}))
	t.Cleanup(signed.Close)
	var calls atomic.Int64
	rc := &remoteCar{hc: http.DefaultClient, public: public.url, url: public.url, resolve: func(context.Context) (string, error) {
		calls.Add(1)
		return signed.URL + "/bucket/object?" + signedQuery, nil
	}}

	_, err := rc.ReadRange(ctx, 0, 16)
	require.ErrorIs(t, err, context.Canceled)
	data, err := rc.ReadRange(context.Background(), 0, 16)
	require.NoError(t, err)
	assert.Equal(t, body[:16], data)
	assert.EqualValues(t, 1, calls.Load())
	assert.EqualValues(t, 1, public.requests.Load())
}

// A signed URL that redirects is followed without a Referer: the host it
// leads to does not get the signature.
func TestSignedRedirectSendsNoReferer(t *testing.T) {
	ctx := context.Background()
	car, root, key, plain := buildSource(t, 100_000)
	var requests, referers atomic.Int64
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Referer() != "" {
			referers.Add(1)
		}
		http.ServeContent(w, r, "", time.Unix(0, 0), bytes.NewReader(car))
	}))
	t.Cleanup(other.Close)
	signed := httptest.NewServer(http.RedirectHandler(other.URL+"/object", http.StatusTemporaryRedirect))
	t.Cleanup(signed.Close)
	public := newGoneServer(t, http.StatusNotFound, nil)
	res := &fakeResolver{url: signed.URL + "/bucket/object?" + signedQuery}
	svc := New(newStore(t), staticBase(public.url))
	svc.SetURLResolver(res.resolve)

	f, err := svc.Open(ctx, Object{SpaceId: spaceId, Root: root, Durable: true}, key, "file1")
	require.NoError(t, err)
	got, err := io.ReadAll(f)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	assert.True(t, bytes.Equal(plain, got), "plaintext round-trip")
	assert.Positive(t, requests.Load())
	assert.Zero(t, referers.Load())
}

// A URL that only ever redirects fails after net/http's usual limit.
func TestRedirectLoopEnds(t *testing.T) {
	var requests atomic.Int64
	loop := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Redirect(w, r, r.URL.String(), http.StatusFound)
	}))
	t.Cleanup(loop.Close)
	rc := &remoteCar{hc: New(newStore(t), staticBase("")).hc, public: loop.URL}
	_, _, err := rc.getFrom(context.Background(), loop.URL, 0, 16)
	require.ErrorContains(t, err, "redirects")
	assert.EqualValues(t, maxRedirects, requests.Load())
}

// A resolved URL that cannot serve the object does not take the place
// of the public URL: an object still in its promotion window is read
// from the public URL once it appears there.
func TestUselessResolvedURLKeepsPromotionRetries(t *testing.T) {
	shrinkPromotionDelay(t)
	ctx := context.Background()
	car, root, key, plain := buildSource(t, 100_000)

	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL + "/bucket/object?" + signedQuery
	dead.Close()
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	t.Cleanup(failing.Close)

	for name, resolved := range map[string]string{
		"unreachable": deadURL,
		"503":         failing.URL + "/bucket/object?" + signedQuery,
		"malformed":   "http://signed.invalid/bucket/object?" + signedQuery + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			var requests atomic.Int64
			public := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) <= 2 {
					http.NotFound(w, r)
					return
				}
				http.ServeContent(w, r, "", time.Unix(0, 0), bytes.NewReader(car))
			}))
			t.Cleanup(public.Close)
			res := &fakeResolver{url: resolved}
			svc := New(newStore(t), staticBase(public.URL))
			svc.SetURLResolver(res.resolve)

			f, err := svc.Open(ctx, Object{SpaceId: spaceId, Root: root, Durable: true}, key, "file1")
			require.NoError(t, err)
			got, err := io.ReadAll(f)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			assert.True(t, bytes.Equal(plain, got), "plaintext round-trip")
			assert.EqualValues(t, 1, res.calls.Load())
		})
	}
}

// A resolved URL that starts failing with something other than gone
// sends the open file back to the public URL too.
func TestFailingResolvedURLReturnsToPublic(t *testing.T) {
	ctx := context.Background()
	car, root, key, plain := buildSource(t, 3_200_000)
	for name, status := range map[string]int{"400": http.StatusBadRequest, "503": http.StatusServiceUnavailable} {
		t.Run(name, func(t *testing.T) {
			public := newGoneServer(t, http.StatusNotFound, car)
			var failing atomic.Bool
			signed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if failing.Load() {
					http.Error(w, "no "+r.URL.RawQuery, status)
					return
				}
				http.ServeContent(w, r, "", time.Unix(0, 0), bytes.NewReader(car))
			}))
			t.Cleanup(signed.Close)
			res := &fakeResolver{url: signed.URL + "/bucket/object?" + signedQuery}
			svc := New(newStore(t), staticBase(public.url))
			svc.SetURLResolver(res.resolve)

			f, err := svc.Open(ctx, Object{SpaceId: spaceId, Root: root, Durable: true}, key, "file1")
			require.NoError(t, err)
			failing.Store(true)
			public.gone.Store(false)
			got, err := io.ReadAll(f)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			assert.True(t, bytes.Equal(plain, got), "plaintext round-trip")
			assert.EqualValues(t, 1, res.calls.Load())
		})
	}
}

// A node that answers with the public URL has put the object back
// there: the read repeats on it at once, without a promotion wait.
func TestResolvedToPublicURLRepeatsAtOnce(t *testing.T) {
	restore := promotionRetries
	promotionRetries = 0
	t.Cleanup(func() { promotionRetries = restore })
	ctx := context.Background()
	car, root, key, plain := buildSource(t, 100_000)
	public := newGoneServer(t, http.StatusNotFound, car)
	svc := New(newStore(t), staticBase(public.url))
	var calls atomic.Int64
	svc.SetURLResolver(func(_ context.Context, spaceId string, root cid.Cid) (string, error) {
		calls.Add(1)
		public.gone.Store(false)
		return blobURL(public.url, spaceId, root), nil
	})

	f, err := svc.Open(ctx, Object{SpaceId: spaceId, Root: root, Durable: true}, key, "file1")
	require.NoError(t, err)
	got, err := io.ReadAll(f)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	assert.True(t, bytes.Equal(plain, got), "plaintext round-trip")
	assert.EqualValues(t, 1, calls.Load())
}

// Nothing a signed URL fails with puts its query in the error: not a
// URL the client cannot parse, not a body that echoes the request, not
// a redirect that quotes it.
func TestSignedQueryStaysOutOfErrors(t *testing.T) {
	echo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			w.Header().Set("Location", "http://%zz/?"+r.URL.RawQuery)
			w.WriteHeader(http.StatusFound)
			return
		}
		http.Error(w, "bad request "+r.URL.RequestURI(), http.StatusBadRequest)
	}))
	t.Cleanup(echo.Close)
	for name, signed := range map[string]string{
		"malformed": "http://signed.invalid/bucket/object?" + signedQuery + "\n",
		"echo":      echo.URL + "/bucket/object?" + signedQuery,
		"redirect":  echo.URL + "/redirect?" + signedQuery,
	} {
		t.Run(name, func(t *testing.T) {
			rc := &remoteCar{hc: http.DefaultClient, public: "http://public.invalid/blob/object"}
			_, _, err := rc.getFrom(context.Background(), signed, 0, 16)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), signedQuery)
		})
	}
	t.Run("redirect of a read that gives up", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		transport := &countingTransport{onAnswer: cancel}
		rc := &remoteCar{hc: &http.Client{Transport: transport}, public: "http://public.invalid/blob/object"}
		_, _, err := rc.getFrom(ctx, echo.URL+"/redirect?"+signedQuery, 0, 16)
		require.ErrorIs(t, err, context.Canceled)
		assert.NotContains(t, err.Error(), signedQuery)
	})
}

// The resolve does not end with the read that started it: a read that
// waits for it gets the answer after that read gave up.
func TestResolveOutlivesTheReadThatStartedIt(t *testing.T) {
	body := bytes.Repeat([]byte("0123456789abcdef"), 4)
	signedURL, _ := serveSigned(t, body)
	public := newGoneServer(t, http.StatusNotFound, nil)
	release := make(chan struct{})
	resolving := make(chan struct{})
	rc := &remoteCar{hc: http.DefaultClient, public: public.url, url: public.url, resolve: func(ctx context.Context) (string, error) {
		close(resolving)
		select {
		case <-release:
			return signedURL, nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}}

	firstCtx, cancelFirst := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() {
		_, err := rc.ReadRange(firstCtx, 0, 16)
		first <- err
	}()
	<-resolving
	second := make(chan []byte, 1)
	go func() {
		data, err := rc.ReadRange(context.Background(), 0, 16)
		if assert.NoError(t, err) {
			second <- data
		}
		close(second)
	}()
	cancelFirst()
	require.Error(t, <-first)
	close(release)
	assert.Equal(t, body[:16], <-second)
}
