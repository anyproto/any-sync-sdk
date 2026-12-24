package fetch

import (
	"cmp"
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

// errRequestFailed stands for a cause that may quote a signed URL.
var errRequestFailed = errors.New("request failed")

// maxRedirects is net/http's own limit, which a CheckRedirect replaces.
const maxRedirects = 10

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
	// resolved is nil until resolve is asked and closed once it answers;
	// resolvedTo is its answer, empty when it failed.
	resolved   chan struct{}
	resolvedTo string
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

// get performs one Range GET on the reader's current URL. On a gone
// answer from the public URL it asks resolve, once per reader, and
// repeats the request at once on the URL it returns. A resolved URL
// that fails for any reason, as a signed one does once it expires,
// sends the reader back to the public URL.
func (r *remoteCar) get(ctx context.Context, off, length int64) (data []byte, total int64, err error) {
	target := r.currentURL()
	data, total, err = r.getFrom(ctx, target, off, length)
	if err == nil || ctx.Err() != nil {
		return data, total, err
	}
	if target != r.public {
		r.backToPublic(target)
		return r.getFrom(ctx, r.public, off, length)
	}
	if !errors.Is(err, ErrRemoteGone) {
		return nil, 0, err
	}
	next, ok := r.resolvedURL(ctx)
	if !ok {
		return nil, 0, err
	}
	// The request for a URL may have put the object back at the public
	// one, so an answer naming that URL is repeated too.
	data, total, rerr := r.getFrom(ctx, next, off, length)
	if rerr == nil {
		return data, total, nil
	}
	if ctx.Err() != nil {
		// The read gave up, not the URL: the reader's other reads keep it.
		return nil, 0, rerr
	}
	r.backToPublic(next)
	// The public answer stands: the probe retries on it.
	return nil, 0, err
}

func (r *remoteCar) currentURL() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.url
}

// backToPublic makes the public URL the reader's URL again after the
// resolved URL failed, and retires that URL: the reader does not go
// back to it.
func (r *remoteCar) backToPublic(failed string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.url == failed {
		r.url = r.public
	}
	if r.resolvedTo == failed {
		r.resolvedTo = ""
	}
}

// resolvedURL returns the URL resolve gave this reader and makes it the
// reader's URL; false when there is no resolver or it failed. resolve
// runs once per reader, detached from the read that started it: every
// read that meets gone waits for the one answer, each under its own
// context.
func (r *remoteCar) resolvedURL(ctx context.Context) (string, bool) {
	if r.resolve == nil {
		return "", false
	}
	r.mu.Lock()
	answered := r.resolved
	if answered == nil {
		answered = make(chan struct{})
		r.resolved = answered
		go r.runResolve(context.WithoutCancel(ctx), answered)
	}
	r.mu.Unlock()
	select {
	case <-answered:
	case <-ctx.Done():
		return "", false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.resolvedTo, r.resolvedTo != ""
}

// runResolve asks resolve and records its answer.
func (r *remoteCar) runResolve(ctx context.Context, answered chan struct{}) {
	defer close(answered)
	next, err := r.resolve(ctx)
	if err != nil || next == "" {
		return
	}
	r.mu.Lock()
	r.resolvedTo, r.url = next, next
	r.mu.Unlock()
}

// getFrom performs one Range GET on target. total is parsed from
// Content-Range when the server answers 206 (a 200 means the whole
// object fit the range).
func (r *remoteCar) getFrom(ctx context.Context, target string, off, length int64) (data []byte, total int64, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		// The cause quotes the URL, signature included.
		return nil, 0, fmt.Errorf("filefetch: GET %s: malformed url", withoutQuery(target))
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+length-1))
	resp, err := r.hc.Do(req)
	if err != nil {
		if ue := (*url.Error)(nil); errors.As(err, &ue) {
			ue.URL = withoutQuery(ue.URL)
		}
		if target != r.public && !networkFailure(err) {
			// The cause may quote a redirect of the signed URL.
			cause := cmp.Or(ctx.Err(), errRequestFailed)
			return nil, 0, fmt.Errorf("filefetch: GET %s: %w", withoutQuery(target), cause)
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
		if target != r.public {
			// The body of a signed request may echo its URL.
			return nil, 0, fmt.Errorf("filefetch: GET %s: %d", withoutQuery(target), resp.StatusCode)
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

// withoutReferer follows a redirect without telling its target the URL it
// came from: a signed one carries its credential in the query.
func withoutReferer(req *http.Request, via []*http.Request) error {
	if len(via) >= maxRedirects {
		return fmt.Errorf("stopped after %d redirects", maxRedirects)
	}
	req.Header.Del("Referer")
	return nil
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
