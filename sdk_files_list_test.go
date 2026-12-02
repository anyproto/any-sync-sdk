package anysyncsdk

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/spaceimpl"
	"github.com/anyproto/any-sync-sdk/space"
)

func payloadsOf(t testing.TB, sp space.Space) *spaceimpl.PayloadsAPI {
	t.Helper()
	pa, ok := sp.(interface{ PayloadsInternal() *spaceimpl.PayloadsAPI })
	require.True(t, ok, "space impl exposes the internal payloads API")
	return pa.PayloadsInternal()
}

// seedFiles creates owners objects with perOwner inline files each and
// returns the owners and every fileId by owner.
func seedFiles(t testing.TB, ctx context.Context, sp space.Space, owners, perOwner int) ([]string, map[string][]string) {
	t.Helper()
	ids := make([]string, 0, owners)
	files := make(map[string][]string, owners)
	for i := range owners {
		owner, err := sp.Objects().Create(ctx, space.CreateObjectOpts{Type: "wm-blocks-type"})
		require.NoError(t, err)
		ids = append(ids, owner)
		for j := range perOwner {
			info, err := sp.Files().Attach(ctx, owner, bytes.NewReader(fmt.Appendf(nil, "file %d of owner %d", j, i)),
				space.AttachOpts{Name: fmt.Sprintf("f%d-%d.txt", i, j), Mime: "text/plain"})
			require.NoError(t, err)
			require.True(t, info.Inline)
			files[owner] = append(files[owner], info.FileId)
		}
	}
	return ids, files
}

// reopen closes the SDK and opens it again on the same data, so no
// object is resident when the test reads.
func reopen(t *testing.T, ctx context.Context, sdk *SDK, dataDir, spaceId string) (*SDK, space.Space) {
	t.Helper()
	require.NoError(t, sdk.Close())
	sdk, err := Open(ctx, wmConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	sp, err := sdk.Spaces().Get(ctx, spaceId)
	require.NoError(t, err)
	return sdk, sp
}

// TestFiles_ListPage walks a space's files page by page: every live
// file exactly once, grouped by object and in fileId order within it, a
// deleted owner's files left out, an empty cursor on the last page, and
// no payloads object loaded to list them.
func TestFiles_ListPage(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	sdk, err := Open(ctx, wmConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "FilesList"})
	require.NoError(t, err)
	spaceId := sp.Id()

	owners, files := seedFiles(t, ctx, sp, 5, 3)
	require.NoError(t, sp.Objects().Delete(ctx, owners[4]))
	pa := payloadsOf(t, sp)
	payloadsIds := map[string]string{}
	for _, owner := range owners[:4] {
		objId, err := pa.ObjectId(ctx, owner)
		require.NoError(t, err)
		payloadsIds[owner] = objId
	}

	sdk, sp = reopen(t, ctx, sdk, dataDir, spaceId)
	defer func() { _ = sdk.Close() }()
	pa = payloadsOf(t, sp)

	// Expected order: by payloads object id, then fileId.
	live := owners[:4]
	sort.Slice(live, func(i, j int) bool { return payloadsIds[live[i]] < payloadsIds[live[j]] })
	var want []string
	for _, owner := range live {
		ids := append([]string(nil), files[owner]...)
		sort.Strings(ids)
		want = append(want, ids...)
	}

	var got []string
	cursor := ""
	pages := 0
	for {
		page, err := sp.Files().ListPage(ctx, space.FileListOpts{Limit: 5, Cursor: cursor})
		require.NoError(t, err)
		pages++
		for _, f := range page.Files {
			got = append(got, f.FileId)
			assert.NotEqual(t, owners[4], f.ObjectId, "a deleted owner's files are not listed")
			assert.NotEmpty(t, f.Name, "the member view is unsealed")
		}
		if page.Cursor == "" {
			break
		}
		require.Len(t, page.Files, 5, "a page with a cursor is full")
		cursor = page.Cursor
		require.Less(t, pages, 10)
	}
	assert.Equal(t, want, got, "every live file once, in cursor order")
	assert.Equal(t, 3, pages, "12 files in pages of 5")

	for owner, objId := range payloadsIds {
		assert.False(t, pa.ObjectResident(objId), "listing loads no payloads object (owner %s)", owner)
	}

	all, err := sp.Files().List(ctx, space.FileListOpts{})
	require.NoError(t, err)
	assert.Len(t, all, 12)
	capped, err := sp.Files().List(ctx, space.FileListOpts{Limit: 4})
	require.NoError(t, err)
	assert.Len(t, capped, 4)

	// One object's files, paged.
	owner := live[1]
	first, err := sp.Files().ListPage(ctx, space.FileListOpts{ObjectId: owner, Limit: 2})
	require.NoError(t, err)
	require.Len(t, first.Files, 2)
	require.NotEmpty(t, first.Cursor)
	rest, err := sp.Files().ListPage(ctx, space.FileListOpts{ObjectId: owner, Limit: 2, Cursor: first.Cursor})
	require.NoError(t, err)
	require.Len(t, rest.Files, 1)
	assert.Empty(t, rest.Cursor)
	ownerIds := []string{first.Files[0].FileId, first.Files[1].FileId, rest.Files[0].FileId}
	wantOwner := append([]string(nil), files[owner]...)
	sort.Strings(wantOwner)
	assert.Equal(t, wantOwner, ownerIds)

	// A deleted owner lists nothing.
	gone, err := sp.Files().ListPage(ctx, space.FileListOpts{ObjectId: owners[4]})
	require.NoError(t, err)
	assert.Empty(t, gone.Files)

	// Cursors ListPage did not issue.
	for _, bad := range []string{"%%%", "bm8tc2xhc2g", "Lw"} {
		_, err = sp.Files().ListPage(ctx, space.FileListOpts{Cursor: bad})
		assert.ErrorIs(t, err, space.ErrInvalidCursor, "cursor %q", bad)
	}
	_, err = sp.Files().ListPage(ctx, space.FileListOpts{ObjectId: live[0], Cursor: first.Cursor})
	assert.ErrorIs(t, err, space.ErrInvalidCursor, "a cursor of another object")

	// An object that gets its first file after a listing is in the
	// next one: the set of payloads objects follows new trees.
	late, lateFiles := seedFiles(t, ctx, sp, 1, 2)
	all, err = sp.Files().List(ctx, space.FileListOpts{})
	require.NoError(t, err)
	assert.Len(t, all, 14)
	listed := map[string]bool{}
	for _, f := range all {
		listed[f.FileId] = true
	}
	for _, id := range lateFiles[late[0]] {
		assert.True(t, listed[id], "a file of an object first seen after the last listing")
	}
	require.NoError(t, sp.Objects().Delete(ctx, late[0]))
	all, err = sp.Files().List(ctx, space.FileListOpts{})
	require.NoError(t, err)
	assert.Len(t, all, 12, "a deleted owner's files leave the listing")

	// A file found by id resolves without loading the other objects.
	_, err = sp.Files().Get(ctx, want[len(want)-1])
	require.NoError(t, err)
}

// TestFiles_ListPageLarge seeds owners×perOwner files, reopens, and
// lists them all in pages of 100. It bounds the time and the heap the
// listing keeps: the old listing built every payloads object's tree
// and kept it loaded.
func TestFiles_ListPageLarge(t *testing.T) {
	if testing.Short() {
		t.Skip("seeds a large space")
	}
	const owners, perOwner = 400, 5
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	sdk, err := Open(ctx, wmConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "FilesListLarge"})
	require.NoError(t, err)
	spaceId := sp.Id()
	ownerIds, _ := seedFiles(t, ctx, sp, owners, perOwner)
	pa := payloadsOf(t, sp)
	payloadsIds := make([]string, 0, len(ownerIds))
	for _, owner := range ownerIds {
		objId, err := pa.ObjectId(ctx, owner)
		require.NoError(t, err)
		payloadsIds = append(payloadsIds, objId)
	}

	sdk, sp = reopen(t, ctx, sdk, dataDir, spaceId)
	defer func() { _ = sdk.Close() }()
	pa = payloadsOf(t, sp)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	start := time.Now()
	total, pages, cursor := 0, 0, ""
	var slowest time.Duration
	for {
		pageStart := time.Now()
		page, err := sp.Files().ListPage(ctx, space.FileListOpts{Limit: 100, Cursor: cursor})
		require.NoError(t, err)
		if d := time.Since(pageStart); d > slowest {
			slowest = d
		}
		total += len(page.Files)
		pages++
		if page.Cursor == "" {
			break
		}
		cursor = page.Cursor
	}
	elapsed := time.Since(start)
	runtime.GC()
	runtime.ReadMemStats(&after)
	retained := int64(after.HeapInuse) - int64(before.HeapInuse)
	t.Logf("%d files in %d pages: %s total, slowest page %s, heap retained %d KiB",
		total, pages, elapsed, slowest, retained/1024)

	assert.Equal(t, owners*perOwner, total)
	for _, objId := range payloadsIds {
		require.False(t, pa.ObjectResident(objId), "listing loads no payloads object")
	}
	assert.Less(t, slowest, time.Second, "a page answers well under a second")
	assert.Less(t, retained, int64(32<<20), "the listing keeps no per-file state")
}

// TestFiles_ListPageWhileAttaching pages through the files while other
// goroutines attach to the same objects, which loads them: a handle the
// listing opened and releases must never be one a loaded object's
// controller reads through, and a listing must survive a handle closed
// under it.
func TestFiles_ListPageWhileAttaching(t *testing.T) {
	dataDir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	sdk, err := Open(ctx, wmConfig(t, dataDir), wmProvider(t, dataDir))
	require.NoError(t, err)
	sp, err := sdk.Spaces().Create(ctx, space.CreateRequest{Name: "FilesListRace"})
	require.NoError(t, err)
	spaceId := sp.Id()
	owners, _ := seedFiles(t, ctx, sp, 20, 2)
	sdk, sp = reopen(t, ctx, sdk, dataDir, spaceId)
	defer func() { _ = sdk.Close() }()

	const rounds = 10
	errs := make(chan error, 64)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for r := range rounds {
			for i, owner := range owners {
				if _, err := sp.Files().Attach(ctx, owner, bytes.NewReader(fmt.Appendf(nil, "late %d %d", r, i)),
					space.AttachOpts{Name: "late.txt"}); err != nil {
					errs <- fmt.Errorf("attach: %w", err)
					return
				}
			}
		}
	}()
	for listers := 0; listers < 3; listers++ {
		go func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				cursor := ""
				for {
					page, err := sp.Files().ListPage(ctx, space.FileListOpts{Limit: 7, Cursor: cursor})
					if err != nil {
						errs <- fmt.Errorf("list: %w", err)
						return
					}
					if cursor = page.Cursor; cursor == "" {
						break
					}
				}
			}
		}()
	}
	<-done
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	all, err := sp.Files().List(ctx, space.FileListOpts{})
	require.NoError(t, err)
	assert.Len(t, all, len(owners)*(2+rounds))
	// The loaded objects still read and write through their handles.
	for _, owner := range owners {
		_, err := sp.Files().Attach(ctx, owner, bytes.NewReader([]byte("after")), space.AttachOpts{Name: "after.txt"})
		require.NoError(t, err)
		rows, err := sp.Files().List(ctx, space.FileListOpts{ObjectId: owner})
		require.NoError(t, err)
		assert.Len(t, rows, 2+rounds+1)
	}
}
