package readstate

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var ctx = context.Background()

// fixture DAG (versionIds = v01..): read gaps are changes the engine
// never saw as rows (self-authored / untracked).
type fakeChange struct {
	prev []string
	v    string
}

type fixture struct {
	*Engine
	seq      uint64
	changes  map[string]fakeChange // resolver backing: "all changes on device"
	resolves int
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	db, err := anystore.Open(ctx, filepath.Join(t.TempDir(), "readstate.db"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	f := &fixture{changes: map[string]fakeChange{}, seq: 1000}
	f.Engine = New(db, "space1", func(context.Context) (uint64, error) {
		f.seq++
		return f.seq, nil
	}, func(_ context.Context, _, changeId string) ([]string, string, bool, error) {
		f.resolves++
		ch, ok := f.changes[changeId]
		if !ok {
			return nil, "", false, nil
		}
		return ch.prev, ch.v, true, nil
	}, nil)
	require.NoError(t, f.Open(ctx))
	return f
}

func (f *fixture) track(t *testing.T, tr Track) {
	t.Helper()
	f.changes[tr.ChangeId] = fakeChange{prev: tr.PrevIds, v: tr.VersionId}
	require.NoError(t, f.TrackChange(ctx, tr))
}

func mkTrack(obj, ch, v string, prev []string, tags ...string) Track {
	return Track{
		ObjectId: obj, ChangeId: ch, VersionId: v, PrevIds: prev,
		AddSeq: 1, ApplySeq: 1, RecordIds: []string{"rec-" + ch}, Tags: tags,
		Tracked: true,
	}
}

func TestTrack_InsertCountersTransitions(t *testing.T) {
	f := newFixture(t)
	tr := mkTrack("obj", "c1", "v01", nil, "message", "mention")
	tr.ApplySeq = 7
	f.track(t, tr)

	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "c1", entries[0].ChangeId)
	assert.Equal(t, []string{"rec-c1"}, entries[0].RecordIds)

	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"message": 1, "mention": 1}, counts)

	dirty, err := f.ChangedSince(ctx, 0, 0)
	require.NoError(t, err)
	require.Len(t, dirty, 1)
	assert.Equal(t, "obj", dirty[0].ObjectId)
	assert.Equal(t, uint64(7), dirty[0].StateSeq)
}

func TestTrack_SelfAuthoredAdvancesFrontier(t *testing.T) {
	f := newFixture(t)
	self := mkTrack("obj", "c1", "v01", nil, "message")
	self.SelfAuthored = true
	f.track(t, self)

	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, entries)
	heads, _, err := f.Frontier(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, []string{"c1"}, heads)

	// Next self change replaces its prev in the frontier.
	self2 := mkTrack("obj", "c2", "v02", []string{"c1"}, "message")
	self2.SelfAuthored = true
	f.track(t, self2)
	heads, _, err = f.Frontier(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, []string{"c2"}, heads)
}

func TestMarkRead_ClosureWithBranchAndGap(t *testing.T) {
	f := newFixture(t)
	// DAG: c1 <- c2(unread) <- gap(self) <- c4(unread)
	//        \<- b1(unread, concurrent branch off c1)
	f.track(t, mkTrack("obj", "c1", "v01", nil, "message"))
	f.track(t, mkTrack("obj", "c2", "v02", []string{"c1"}, "message"))
	self := mkTrack("obj", "gap", "v03", []string{"c2"}, "message")
	self.SelfAuthored = true
	f.track(t, self)
	f.track(t, mkTrack("obj", "c4", "v04", []string{"gap"}, "message"))
	f.track(t, mkTrack("obj", "b1", "v05", []string{"c1"}, "message"))

	// Mark c4: closure crosses the self-authored gap down to c2, c1.
	// Branch b1 stays unread.
	res, err := f.MarkRead(ctx, "obj", []string{"c4"})
	require.NoError(t, err)
	removedIds := entryIds(res.Removed)
	assert.ElementsMatch(t, []string{"c4", "c2", "c1"}, removedIds)

	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "b1", entries[0].ChangeId)

	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"message": 1}, counts)

	// Now mark the branch too.
	res, err = f.MarkRead(ctx, "obj", []string{"b1"})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"b1"}, entryIds(res.Removed))
	counts, err = f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, counts)
}

func TestMarkReadUpTo_RangeAndReadAll(t *testing.T) {
	f := newFixture(t)
	for i := 1; i <= 5; i++ {
		prev := []string{fmt.Sprintf("c%d", i-1)}
		if i == 1 {
			prev = nil
		}
		f.track(t, mkTrack("obj", fmt.Sprintf("c%d", i), fmt.Sprintf("v%02d", i), prev, "message"))
	}
	res, err := f.MarkReadUpTo(ctx, "obj", "v03")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"c1", "c2", "c3"}, entryIds(res.Removed))
	assert.Equal(t, []string{"c3"}, res.Frontier)

	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"message": 2}, counts)

	// "" = read all.
	res, err = f.MarkReadUpTo(ctx, "obj", "")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"c4", "c5"}, entryIds(res.Removed))
	assert.Equal(t, []string{"c5"}, res.Frontier)
	counts, err = f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, counts)
}

func TestTrack_CoveredByFrontierBornRead(t *testing.T) {
	f := newFixture(t)
	f.track(t, mkTrack("obj", "c1", "v01", nil, "message"))
	_, err := f.MarkRead(ctx, "obj", []string{"c1"})
	require.NoError(t, err)

	// Replay of c1 (e.g. rebuild) must not resurrect an unread row.
	f.track(t, mkTrack("obj", "c1", "v01", nil, "message"))
	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, entries)
}

func TestMarkRead_UnknownIdParksPendingAndResolves(t *testing.T) {
	f := newFixture(t)
	f.track(t, mkTrack("obj", "c1", "v01", nil, "message"))

	// Another device published head c2 we haven't synced yet.
	res, err := f.MarkRead(ctx, "obj", []string{"c2"})
	require.NoError(t, err)
	assert.Equal(t, []string{"c2"}, res.Pending)

	_, pending, err := f.Frontier(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, []string{"c2"}, pending)

	// c2 arrives: it resolves the pending head and covers c1.
	f.track(t, mkTrack("obj", "c2", "v02", []string{"c1"}, "message"))
	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, entries)
	heads, pending, err := f.Frontier(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, pending)
	assert.Equal(t, []string{"c2"}, heads)
	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, counts)
}

func TestTrack_SupersedeKey(t *testing.T) {
	f := newFixture(t)
	react := mkTrack("obj", "r1", "v01", nil, "reaction")
	react.Key = "reaction:+1:alice:msg1"
	f.track(t, react)

	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"reaction": 1}, counts)

	// Un-react: untracked change with the same key clears the entry.
	unreact := mkTrack("obj", "r2", "v02", []string{"r1"})
	unreact.Key = "reaction:+1:alice:msg1"
	unreact.Tracked = false
	f.track(t, unreact)

	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, entries)
	counts, err = f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, counts)
}

func TestClearRecords_DeleteDropsAndSheds(t *testing.T) {
	f := newFixture(t)
	solo := mkTrack("obj", "c1", "v01", nil, "message")
	solo.RecordIds = []string{"m1"}
	f.track(t, solo)
	multi := mkTrack("obj", "c2", "v02", []string{"c1"}, "message")
	multi.RecordIds = []string{"m1", "m2"}
	f.track(t, multi)

	require.NoError(t, f.ClearRecords(ctx, "obj", []string{"m1"}, 0))

	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "c2", entries[0].ChangeId)
	assert.Equal(t, []string{"m2"}, entries[0].RecordIds)

	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"message": 1}, counts)

	// The clear advanced the object's dirty watermark past the inserts.
	dirty, err := f.ChangedSince(ctx, 1, 0)
	require.NoError(t, err)
	require.Len(t, dirty, 1)
	assert.Equal(t, "obj", dirty[0].ObjectId)
}

func TestChangedSince_DirtyObjectsCursor(t *testing.T) {
	f := newFixture(t)
	for i := 1; i <= 3; i++ {
		tr := mkTrack(fmt.Sprintf("obj%d", i), fmt.Sprintf("c%d", i), fmt.Sprintf("v%02d", i), nil, "message")
		tr.ApplySeq = uint64(i * 10)
		f.track(t, tr)
	}
	dirty, err := f.ChangedSince(ctx, 10, 0)
	require.NoError(t, err)
	require.Len(t, dirty, 2)
	assert.Equal(t, uint64(20), dirty[0].StateSeq)
	assert.Equal(t, uint64(30), dirty[1].StateSeq)

	dirty, err = f.ChangedSince(ctx, 10, 1)
	require.NoError(t, err)
	require.Len(t, dirty, 1)

	// An object marked later reappears past the consumer's cursor —
	// one row per object, always at its latest watermark.
	_, err = f.MarkReadUpTo(ctx, "obj1", "")
	require.NoError(t, err)
	dirty, err = f.ChangedSince(ctx, 30, 0)
	require.NoError(t, err)
	require.Len(t, dirty, 1)
	assert.Equal(t, "obj1", dirty[0].ObjectId)
}

func entryIds(entries []Entry) []string {
	out := make([]string, 0, len(entries))
	for _, en := range entries {
		out = append(out, en.ChangeId)
	}
	return out
}

func TestSeedFrontier_DurableAndIdempotent(t *testing.T) {
	f := newFixture(t)
	f.track(t, mkTrack("obj", "c1", "v01", nil, "message"))

	// Simulate a pending remote head so we can assert it survives.
	_, err := f.MarkRead(ctx, "obj", []string{"future"})
	require.NoError(t, err)

	seeded, err := f.Seeded(ctx, "obj")
	require.NoError(t, err)
	assert.False(t, seeded)

	ran, err := f.SeedFrontier(ctx, "obj", []string{"c1"})
	require.NoError(t, err)
	assert.True(t, ran)

	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, entries, "seed drops unread entries")
	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, counts)
	heads, pending, err := f.Frontier(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, []string{"c1"}, heads)
	assert.Equal(t, []string{"future"}, pending, "pending remote heads survive the seed")

	seeded, err = f.Seeded(ctx, "obj")
	require.NoError(t, err)
	assert.True(t, seeded)

	// Second seed is a no-op even with new heads.
	ran, err = f.SeedFrontier(ctx, "obj", []string{"c9"})
	require.NoError(t, err)
	assert.False(t, ran)
	heads, _, err = f.Frontier(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, []string{"c1"}, heads)
}

func TestChangedSince_MarkAdvancesWatermarkOnce(t *testing.T) {
	f := newFixture(t)
	for i := 1; i <= 5; i++ {
		tr := mkTrack("obj", fmt.Sprintf("c%d", i), fmt.Sprintf("v%02d", i), nil, "message")
		tr.ApplySeq = uint64(i)
		f.track(t, tr)
	}
	res, err := f.MarkReadUpTo(ctx, "obj", "")
	require.NoError(t, err)

	// One dirty element regardless of how many entries the mark
	// covered; the consumer re-pulls the (now empty) snapshot.
	dirty, err := f.ChangedSince(ctx, 5, 0)
	require.NoError(t, err)
	require.Len(t, dirty, 1)
	assert.Equal(t, res.StateSeq, dirty[0].StateSeq)
	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, entries)

	// Cursor past the mark: clean.
	dirty, err = f.ChangedSince(ctx, res.StateSeq, 0)
	require.NoError(t, err)
	assert.Empty(t, dirty)
}

func TestMarkRead_FullyReadObjectDoesNotWalk(t *testing.T) {
	f := newFixture(t)
	for i := 1; i <= 4; i++ {
		prev := []string{fmt.Sprintf("c%d", i-1)}
		if i == 1 {
			prev = nil
		}
		f.track(t, mkTrack("obj", fmt.Sprintf("c%d", i), fmt.Sprintf("v%02d", i), prev, "message"))
	}
	_, err := f.MarkReadUpTo(ctx, "obj", "")
	require.NoError(t, err)

	// Another device's frontier names c3 (read here, not our frontier
	// head). With zero unread rows the mark must not walk ancestry —
	// at most one resolver lookup for the marked id itself.
	f.resolves = 0
	res, err := f.MarkRead(ctx, "obj", []string{"c3"})
	require.NoError(t, err)
	assert.Empty(t, res.Removed)
	assert.LessOrEqual(t, f.resolves, 1, "no ancestor walk on a fully-read object")
	heads, _, err := f.Frontier(ctx, "obj")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"c3", "c4"}, heads)
}

func TestTrack_UntrackedChangeResolvesPending(t *testing.T) {
	f := newFixture(t)
	f.track(t, mkTrack("obj", "c1", "v01", nil, "message"))
	// Another device marked head c2 before it synced here.
	_, err := f.MarkRead(ctx, "obj", []string{"c2"})
	require.NoError(t, err)

	// c2 arrives as an UNTRACKED change (e.g. an edit) — it must still
	// resolve the pending head and cover c1.
	edit := mkTrack("obj", "c2", "v02", []string{"c1"})
	edit.Tracked = false
	f.track(t, edit)

	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, entries)
	_, pending, err := f.Frontier(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, pending)
}

func TestMarkReadUpToChunk_BoundedRounds(t *testing.T) {
	f := newFixture(t)
	for i := 1; i <= 10; i++ {
		prev := []string{fmt.Sprintf("c%d", i-1)}
		if i == 1 {
			prev = nil
		}
		f.track(t, mkTrack("obj", fmt.Sprintf("c%d", i), fmt.Sprintf("v%02d", i), prev, "message"))
	}
	total := 0
	rounds := 0
	for {
		res, done, err := f.MarkReadUpToChunk(ctx, "obj", "", 3)
		require.NoError(t, err)
		total += len(res.Removed)
		rounds++
		if done {
			break
		}
		// Every chunk is a durable, valid frontier advance.
		require.NotEmpty(t, res.Frontier)
	}
	assert.Equal(t, 10, total)
	assert.Equal(t, 4, rounds) // 3+3+3+1
	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, entries)
	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, counts)
}

func TestCompactFrontier_CapsOldest(t *testing.T) {
	f := newFixture(t)
	// Fully-read object; merge maxFrontierSize+16 known heads so the
	// no-entries path accumulates frontier members past the cap.
	var ids []string
	for i := 0; i < maxFrontierSize+16; i++ {
		id := fmt.Sprintf("h%03d", i)
		f.changes[id] = fakeChange{v: fmt.Sprintf("v%03d", i)}
		ids = append(ids, id)
	}
	_, err := f.MarkRead(ctx, "obj", ids)
	require.NoError(t, err)

	heads, _, err := f.Frontier(ctx, "obj")
	require.NoError(t, err)
	require.Len(t, heads, maxFrontierSize)
	// The oldest (smallest versionId) members were dropped.
	for _, h := range heads {
		assert.GreaterOrEqual(t, h, "h016")
	}
}

func TestMarkSeeded_KeepsEntriesAndFrontier(t *testing.T) {
	f := newFixture(t)
	f.track(t, mkTrack("obj", "c1", "v01", nil, "message"))

	require.NoError(t, f.MarkSeeded(ctx, "obj"))
	seeded, err := f.Seeded(ctx, "obj")
	require.NoError(t, err)
	assert.True(t, seeded)

	// Unlike SeedFrontier, entries survive — the published-frontier
	// merges decide what flips.
	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	require.Len(t, entries, 1)

	// A later SeedFrontier is a no-op (already seeded).
	ran, err := f.SeedFrontier(ctx, "obj", []string{"c1"})
	require.NoError(t, err)
	assert.False(t, ran)
	entries, _, err = f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Len(t, entries, 1)
}

// A read mark mints its stateSeq from the space's apply-sequence
// allocator and persists it only in the read-state table; the
// allocator's seed reads it back from here.
func TestMaxStateSeq_CoversReadMarks(t *testing.T) {
	f := newFixture(t)
	seq, err := MaxStateSeq(ctx, f.db, "space1")
	require.NoError(t, err)
	assert.Zero(t, seq, "no read-state rows yet")

	for i, obj := range []string{"obj1", "obj2", "obj3"} {
		tr := mkTrack(obj, fmt.Sprintf("c%d", i), fmt.Sprintf("v%02d", i), nil, "message")
		tr.ApplySeq = uint64(30 - 10*i) // 30, 20, 10: the max is not the last row
		f.track(t, tr)
	}
	seq, err = MaxStateSeq(ctx, f.db, "space1")
	require.NoError(t, err)
	assert.Equal(t, uint64(30), seq)

	_, err = f.MarkReadUpTo(ctx, "obj2", "")
	require.NoError(t, err)
	seq, err = MaxStateSeq(ctx, f.db, "space1")
	require.NoError(t, err)
	assert.Equal(t, f.seq, seq, "the mark's freshly minted stateSeq")
	assert.Greater(t, seq, uint64(1000))

	other, err := MaxStateSeq(ctx, f.db, "space2")
	require.NoError(t, err)
	assert.Zero(t, other, "scoped to the space")
}

func changeIds(entries []Entry) []string {
	out := make([]string, len(entries))
	for i, en := range entries {
		out[i] = en.ChangeId
	}
	return out
}

// applied tracks a change the way an apply does: at the next seq of
// the allocator marks share.
func (f *fixture) applied(t *testing.T, tr Track) uint64 {
	t.Helper()
	f.seq++
	tr.ApplySeq = f.seq
	f.track(t, tr)
	return tr.ApplySeq
}

// The order is the order changes became unread here, across objects: a
// change that merges into mid-history (c3, the lowest versionId) comes
// last.
func TestUnreadSince_ArrivalOrder(t *testing.T) {
	f := newFixture(t)
	start := f.seq
	s1 := f.applied(t, mkTrack("a", "c1", "v05", nil, "message"))
	s2 := f.applied(t, mkTrack("b", "c2", "v01", nil, "message"))
	s3 := f.applied(t, mkTrack("a", "c3", "v02", nil, "message"))

	all, err := f.UnreadSince(ctx, start, 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"c1", "c2", "c3"}, changeIds(all))
	assert.Equal(t, s3, all[2].StateSeq)

	after, err := f.UnreadSince(ctx, s1, 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"c2", "c3"}, changeIds(after))

	none, err := f.UnreadSince(ctx, s3, 0)
	require.NoError(t, err)
	assert.Empty(t, none)

	page, err := f.UnreadSince(ctx, start, 2)
	require.NoError(t, err)
	assert.Equal(t, []string{"c1", "c2"}, changeIds(page))
	assert.Equal(t, s2, page[1].StateSeq)
	page, err = f.UnreadSince(ctx, s2, 2)
	require.NoError(t, err)
	assert.Equal(t, []string{"c3"}, changeIds(page))

	out, err := f.UnreadSince(ctx, math.MaxUint64, 0)
	require.NoError(t, err)
	assert.Empty(t, out, "a seq past the axis has nothing above it")
}

// Marks and deletes allocate from the same axis and leave the entries
// they do not cover where they were.
func TestUnreadSince_OnlyStillUnread(t *testing.T) {
	f := newFixture(t)
	start := f.seq
	f.applied(t, mkTrack("a", "c1", "v01", nil, "message"))
	s2 := f.applied(t, mkTrack("a", "c2", "v02", nil, "message"))
	f.applied(t, mkTrack("b", "c3", "v01", nil, "message"))

	_, err := f.MarkReadUpTo(ctx, "a", "v01")
	require.NoError(t, err)
	require.NoError(t, f.ClearRecords(ctx, "b", []string{"rec-c3"}, 0))

	left, err := f.UnreadSince(ctx, start, 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"c2"}, changeIds(left))
	assert.Equal(t, s2, left[0].StateSeq)

	s4 := f.applied(t, mkTrack("a", "c4", "v03", nil, "message"))
	assert.Greater(t, s4, s2)
	next, err := f.UnreadSince(ctx, s2, 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"c4"}, changeIds(next))
}

// A change that replaces a still-unread entry is a new entry at its own
// seq: a consumer past the first one is handed the second.
func TestUnreadSince_SupersedeIsNewEntry(t *testing.T) {
	f := newFixture(t)
	start := f.seq
	first := mkTrack("a", "e1", "v02", nil, "mention")
	first.Key = "mention:m1"
	s1 := f.applied(t, first)
	second := mkTrack("a", "e2", "v03", nil, "mention")
	second.Key = "mention:m1"
	s2 := f.applied(t, second)

	after, err := f.UnreadSince(ctx, s1, 0)
	require.NoError(t, err)
	require.Equal(t, []string{"e2"}, changeIds(after))
	assert.Equal(t, s2, after[0].StateSeq)
	all, err := f.UnreadSince(ctx, start, 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"e2"}, changeIds(all))
}

// Spaces share the collections of one DB.
func TestUnreadSince_SpaceScoped(t *testing.T) {
	f := newFixture(t)
	other := New(f.db, "space2", nil, nil, nil)
	require.NoError(t, other.Open(ctx))
	f.applied(t, mkTrack("a", "c1", "v01", nil, "message"))
	theirs := mkTrack("x", "c9", "v01", nil, "message")
	theirs.ApplySeq = 9
	require.NoError(t, other.TrackChange(ctx, theirs))

	mine, err := f.UnreadSince(ctx, 0, 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"c1"}, changeIds(mine))
	got, err := other.UnreadSince(ctx, 0, 0)
	require.NoError(t, err)
	assert.Equal(t, []string{"c9"}, changeIds(got))
}

func TestUnreadSince_IndexServed(t *testing.T) {
	f := newFixture(t)
	for i := 0; i < 200; i++ {
		f.applied(t, mkTrack(fmt.Sprintf("o%d", i%7), fmt.Sprintf("c%d", i), fmt.Sprintf("v%03d", i), nil, "message"))
	}
	ex, err := f.unreadSinceQuery(f.seq-50, 10).Explain(ctx)
	require.NoError(t, err)
	used := ""
	for _, ix := range ex.Indexes {
		if ix.Used {
			used = ix.Name
		}
	}
	assert.Equal(t, "idx__read_sp_ss", used, ex.Plan)
}

func TestTrack_LateDrainedAncestorOfFrontierBornRead(t *testing.T) {
	f := newFixture(t)
	// DAG: c1(parked) <- c2 <- c3; concurrent branch b1(parked, v015 < v03) off root.
	f.changes["c1"] = fakeChange{prev: nil, v: "v01"}
	f.changes["b1"] = fakeChange{prev: nil, v: "v015"}
	f.track(t, mkTrack("obj", "c2", "v02", []string{"c1"}, "message"))
	f.track(t, mkTrack("obj", "c3", "v03", []string{"c2"}, "message"))

	_, err := f.MarkRead(ctx, "obj", []string{"c3"})
	require.NoError(t, err)

	// c1 drains late: causal ancestor of frontier head c3 -> born read.
	f.track(t, mkTrack("obj", "c1", "v01", nil, "message"))
	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, entries)
	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, counts)

	// b1 drains late with smaller OrderId ("v015" < "v03") on a concurrent branch -> stays unread.
	f.track(t, mkTrack("obj", "b1", "v015", nil, "message"))
	entries, _, err = f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "b1", entries[0].ChangeId)
}

func TestMarkRead_ClearsUnreadAncestorBehindFrontierHead(t *testing.T) {
	f := newFixture(t)
	// Simulate pre-existing unread entry c1 sitting behind frontier head c3,
	// plus concurrent unread branch b1 (v015 < v03).
	f.changes["c1"] = fakeChange{prev: nil, v: "v01"}
	f.changes["c2"] = fakeChange{prev: []string{"c1"}, v: "v02"}
	f.changes["c3"] = fakeChange{prev: []string{"c2"}, v: "v03"}
	f.track(t, mkTrack("obj", "c1", "v01", nil, "message"))
	f.track(t, mkTrack("obj", "b1", "v015", nil, "message"))
	require.NoError(t, f.persistState(ctx, "obj", &objState{
		frontier: map[string]struct{}{"c3": {}},
		pending:  map[string]struct{}{},
		counters: map[string]int{"message": 2},
		stateSeq: 10,
	}))

	// Calling MarkRead with c3 (already in frontier) must walk past c3 to clear c1,
	// while leaving concurrent branch b1 unread.
	res, err := f.MarkRead(ctx, "obj", []string{"c3"})
	require.NoError(t, err)
	assert.Equal(t, []string{"c1"}, entryIds(res.Removed))

	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "b1", entries[0].ChangeId)
	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"message": 1}, counts)
}
