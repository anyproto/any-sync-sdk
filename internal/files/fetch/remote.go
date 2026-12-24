package fetch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	syncnet "github.com/anyproto/any-sync/net"
	"golang.org/x/net/http2"
)

// headProbeLen is the first-touch Range: it always covers the CARv2
// pragma + v2 header + CARv1 header (root), and its Content-Range
// reveals the object size for the index tail read.
const headProbeLen = 4096

// promotionRetries × promotionDelay bounds the wait for a just-signed
// object to appear under blob/ (the staging→blob promotion window a
// reader can hit right after upload). Vars so tests shrink the wait.
var (
	promotionRetries = 5
	promotionDelay   = 2 * time.Second
)

// ErrRemoteGone — the object is not (or not yet) readable at its URL.
var ErrRemoteGone = errors.New("filefetch: object not available at public url")

// remoteCar range-reads one CARv2 object over HTTP. The object is
// immutable and content-addressed, so responses need no validators.
// Safe for concurrent use.
type remoteCar struct {
	hc *http.Client
	// resolve returns another URL for the object; nil means none.
	resolve func(ctx context.Context) (string, error)

	// public is the object's public URL; url is the one in use.
	public string

	mu  sync.Mutex
	url string
	// resolved is nil until resolve is asked and closed once it answers.
	resolved chan struct{}
}

// readRange fetches [off, off+length). A short read only happens at
// the object end; the caller knows the geometry, so short is an error
// except during the head probe (readProbe).
func (r *remoteCar) ReadRange(ctx context.Context, off, length int64) ([]byte, error) {
	data, _, err := r.get(ctx, off, length)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != length {
		return nil, fmt.Errorf("filefetch: range [%d,%d): got %d bytes", off, off+length, len(data))
	}
	return data, nil
}

// readProbe fetches the head range and the total object size, retrying
// through the staging→blob promotion window on a gone answer.
func (r *remoteCar) ReadProbe(ctx context.Context) (head []byte, total int64, err error) {
	for attempt := 0; ; attempt++ {
		head, total, err = r.get(ctx, 0, headProbeLen)
		if err == nil || !errors.Is(err, ErrRemoteGone) || attempt >= promotionRetries {
			return head, total, err
		}
		select {
		case <-ctx.Done():
			return nil, 0, err
		case <-time.After(promotionDelay):
		}
	}
}

// get performs one Range GET on the reader's current URL. On the
// reader's first gone answer it asks resolve for another URL and repeats
// the request there at once. A resolved URL that answers gone, as a
// signed one does once it expires, sends the reader back to the public
// URL.
func (r *remoteCar) get(ctx context.Context, off, length int64) (data []byte, total int64, err error) {
	target := r.currentURL()
	data, total, err = r.getFrom(ctx, target, off, length)
	if !errors.Is(err, ErrRemoteGone) {
		return data, total, err
	}
	next, ok := r.backToPublic(target)
	if !ok {
		next, ok = r.resolvedURL(ctx, target)
	}
	if !ok {
		return nil, 0, err
	}
	return r.getFrom(ctx, next, off, length)
}

// backToPublic returns the public URL when failed is a resolved one,
// and makes it the reader's URL unless a concurrent read already moved
// it.
func (r *remoteCar) backToPublic(failed string) (string, bool) {
	if failed == r.public {
		return "", false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.url == failed {
		r.url = r.public
	}
	return r.public, true
}

func (r *remoteCar) currentURL() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.url
}

// resolvedURL returns the URL to repeat a request on after failed
// answered gone, and false when there is none. resolve runs at most once
// per reader: a concurrent read that also met gone waits for that answer
// and reuses it. A failed resolve leaves the reader on its URL.
func (r *remoteCar) resolvedURL(ctx context.Context, failed string) (string, bool) {
	if r.resolve == nil {
		return "", false
	}
	r.mu.Lock()
	answered := r.resolved
	first := answered == nil
	if first {
		answered = make(chan struct{})
		r.resolved = answered
	}
	r.mu.Unlock()
	if first {
		next, err := r.resolve(ctx)
		r.mu.Lock()
		if err == nil && next != "" {
			r.url = next
		}
		r.mu.Unlock()
		close(answered)
	} else {
		select {
		case <-answered:
		case <-ctx.Done():
			return "", false
		}
	}
	next := r.currentURL()
	return next, next != failed
}

// getFrom performs one Range GET on target. total is parsed from
// Content-Range when the server answers 206 (a 200 means the whole
// object fit the range).
func (r *remoteCar) getFrom(ctx context.Context, target string, off, length int64) (data []byte, total int64, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+length-1))
	resp, err := r.hc.Do(req)
	if err != nil {
		if ue := (*url.Error)(nil); errors.As(err, &ue) {
			ue.URL = withoutQuery(ue.URL)
		}
		return nil, 0, unreachable(ctx, err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusPartialContent:
		// RFC 9110 requires Content-Range on a 206; the object size
		// drives the index-tail read, so a guess is not acceptable —
		// underestimating it makes seed treat a truncated probe as the
		// whole object.
		total = parseContentRangeTotal(resp.Header.Get("Content-Range"))
		if total <= 0 {
			return nil, 0, fmt.Errorf("filefetch: GET %s: 206 without a parseable Content-Range", withoutQuery(target))
		}
	case http.StatusOK:
		// Whole-object answer (server ignored Range): only acceptable
		// from offset 0; the body is the entire object.
		if off != 0 {
			return nil, 0, fmt.Errorf("filefetch: server ignored range at offset %d", off)
		}
		total = resp.ContentLength
	case http.StatusNotFound, http.StatusForbidden:
		return nil, 0, fmt.Errorf("%w: %s (%d)", ErrRemoteGone, withoutQuery(target), resp.StatusCode)
	default:
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			return nil, 0, fmt.Errorf("%w: public read answered %d", ErrNotAvailable, resp.StatusCode)
		}
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, 0, fmt.Errorf("filefetch: GET %s: %d %s", withoutQuery(target), resp.StatusCode, string(msg))
	}
	data, err = io.ReadAll(io.LimitReader(resp.Body, length))
	if err != nil {
		return nil, 0, unreachable(ctx, err)
	}
	if total <= 0 {
		total = off + int64(len(data))
	}
	return data, total, nil
}

// withoutQuery is target as an error may show it: a signed URL carries
// its credential in the query.
func withoutQuery(target string) string {
	base, _, _ := strings.Cut(target, "?")
	return base
}

// parseContentRangeTotal extracts the total size from
// "bytes start-end/total"; 0 when absent or unparseable.
func parseContentRangeTotal(v string) int64 {
	i := strings.LastIndexByte(v, '/')
	if i < 0 {
		return 0
	}
	n, err := strconv.ParseInt(v[i+1:], 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// unreachable marks a failure to reach the network as ErrNotAvailable:
// the bytes exist, this device cannot fetch them now. A cancelled
// caller and any other failure keep their own error.
func unreachable(ctx context.Context, err error) error {
	if ctx.Err() != nil || !networkFailure(err) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrNotAvailable, err)
}

// networkFailure reports a DNS, dial or I/O failure, a cut connection or
// a reset stream, not a refusal or a local fault such as a rejected
// certificate.
func networkFailure(err error) bool {
	if ue := (*url.Error)(nil); errors.As(err, &ue) {
		if errors.Is(ue.Err, io.EOF) {
			return true // closed before a response
		}
		err = ue.Err // url.Error is a net.Error itself
	}
	var (
		ne net.Error
		se http2.StreamError
	)
	return errors.As(err, &ne) || errors.As(err, &se) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syncnet.ErrUnableToConnect)
}
