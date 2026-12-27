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

// A rebuild or a drain applies a change again: the entry it made stays as it is.
func TestTrack_ChangeAppliedAgainKeepsItsEntry(t *testing.T) {
	for _, key := range []string{"", "reaction:+1:alice:msg1"} {
		t.Run("key "+key, func(t *testing.T) {
			f := newFixture(t)
			tr := mkTrack("obj", "c1", "v01", nil, "message", "mention")
			tr.Key = key
			tr.ApplySeq = 7
			f.track(t, tr)
			before, seq, err := f.UnreadEntries(ctx, "obj")
			require.NoError(t, err)
			require.Len(t, before, 1)

			tr.ApplySeq = 9
			f.track(t, tr)
			f.track(t, tr)

			after, seqAfter, err := f.UnreadEntries(ctx, "obj")
			require.NoError(t, err)
			assert.Equal(t, before, after)
			assert.Equal(t, seq, seqAfter, "nothing changed, nothing to announce")
			counts, err := f.Counts(ctx, "obj")
			require.NoError(t, err)
			assert.Equal(t, map[string]int{"message": 1, "mention": 1}, counts)

			res, err := f.MarkRead(ctx, "obj", []string{"c1"})
			require.NoError(t, err)
			assert.Equal(t, []string{"c1"}, entryIds(res.Removed))
			counts, err = f.Counts(ctx, "obj")
			require.NoError(t, err)
			assert.Empty(t, counts)
		})
	}
}

// Two changes share a key and the older one applies last, as a parked
// change does: the newer change's entry stays and the older adds none.
func TestTrack_OlderKeyedChangeKeepsTheNewerEntry(t *testing.T) {
	f := newFixture(t)
	older := mkTrack("obj", "c1", "v01", nil, "message")
	newer := mkTrack("obj", "c2", "v02", []string{"c1"}, "message")
	older.Key, newer.Key = "k", "k"
	older.ApplySeq, newer.ApplySeq = 9, 2
	f.track(t, newer)
	before, seq, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	require.Equal(t, []string{"c2"}, entryIds(before))

	f.track(t, older)
	after, seqAfter, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, before, after)
	assert.Equal(t, seq, seqAfter)
	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"message": 1}, counts)
}

// An older change of a key applies last without an entry of its own: it
// clears nothing a newer change of the key made.
func TestTrack_OlderKeyedChangeWithoutAnEntryKeepsTheNewerOne(t *testing.T) {
	newer := func(t *testing.T, f *fixture) (entries []Entry, seq uint64) {
		t.Helper()
		react := mkTrack("obj", "c2", "v02", []string{"c1"}, "reaction")
		react.Key, react.ApplySeq = "k", 2
		f.track(t, react)
		entries, seq, err := f.UnreadEntries(ctx, "obj")
		require.NoError(t, err)
		require.Equal(t, []string{"c2"}, entryIds(entries))
		return entries, seq
	}
	older := func() Track {
		tr := mkTrack("obj", "c1", "v01", nil, "reaction")
		tr.Key, tr.ApplySeq = "k", 9
		return tr
	}
	check := func(t *testing.T, f *fixture, before []Entry) {
		t.Helper()
		after, _, err := f.UnreadEntries(ctx, "obj")
		require.NoError(t, err)
		assert.Equal(t, before, after)
		counts, err := f.Counts(ctx, "obj")
		require.NoError(t, err)
		assert.Equal(t, map[string]int{"reaction": 1}, counts)
	}

	t.Run("untracked", func(t *testing.T) {
		f := newFixture(t)
		before, seq := newer(t, f)
		unreact := older()
		unreact.Tracked = false
		f.track(t, unreact)
		check(t, f, before)
		_, seqAfter, err := f.UnreadEntries(ctx, "obj")
		require.NoError(t, err)
		assert.Equal(t, seq, seqAfter, "nothing changed, nothing to announce")
	})

	t.Run("self-authored", func(t *testing.T) {
		f := newFixture(t)
		before, _ := newer(t, f)
		own := older()
		own.SelfAuthored = true
		f.track(t, own)
		check(t, f, before)
	})

	t.Run("marked read before it arrived", func(t *testing.T) {
		f := newFixture(t)
		res, err := f.MarkRead(ctx, "obj", []string{"c1"})
		require.NoError(t, err)
		require.Equal(t, []string{"c1"}, res.Pending)
		before, _ := newer(t, f)
		f.track(t, older())
		check(t, f, before)
		heads, pending, err := f.Frontier(ctx, "obj")
		require.NoError(t, err)
		assert.Equal(t, []string{"c1"}, heads)
		assert.Empty(t, pending)
	})
}

// A chain of changes with one key classified a second time ends on the
// entry it had: the newest change's, with its stateSeq.
func TestTrack_KeyedChainAppliedAgainKeepsItsEntry(t *testing.T) {
	f := newFixture(t)
	first := mkTrack("obj", "c1", "v01", nil, "message")
	second := mkTrack("obj", "c2", "v02", []string{"c1"}, "message")
	first.Key, second.Key = "k", "k"
	first.ApplySeq, second.ApplySeq = 1, 2
	f.track(t, first)
	f.track(t, second)
	before, seq, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	require.Equal(t, []string{"c2"}, entryIds(before))

	first.ApplySeq, second.ApplySeq = 11, 12
	f.track(t, first)
	f.track(t, second)
	after, seqAfter, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, before, after)
	assert.Equal(t, seq, seqAfter)
}

func TestClearRecords_DeleteDropsAndSheds(t *testing.T) {
	f := newFixture(t)
	solo := mkTrack("obj", "c1", "v01", nil, "message")
	solo.RecordIds = []string{"m1"}
	f.track(t, solo)
	multi := mkTrack("obj", "c2", "v02", []string{"c1"}, "message")
	multi.RecordIds = []string{"m1", "m2"}
	f.track(t, multi)

	require.NoError(t, f.ClearRecords(ctx, Cleared{ObjectId: "obj", RecordIds: []string{"m1"}}, 0))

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

// A delete clears the record from the entries of its dataset, whatever
// their version. The delete's own entry and another dataset's keep it.
func TestClearRecords_KeepsTheDeletesOwnEntryAndOtherDatasets(t *testing.T) {
	f := newFixture(t)
	entry := func(change, version, dataset string) {
		tr := mkTrack("obj", change, version, nil, "message")
		tr.Dataset, tr.RecordIds = dataset, []string{"m1"}
		f.track(t, tr)
	}
	entry("older", "v01", "chat")
	entry("other", "v02", "notes")
	entry("delete", "v03", "chat")
	entry("newer", "v04", "chat")

	cleared := Cleared{ObjectId: "obj", Dataset: "chat", By: "delete", RecordIds: []string{"m1"}}
	require.NoError(t, f.ClearRecords(ctx, cleared, 0))
	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, []string{"other", "delete"}, entryIds(entries))
	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"message": 2}, counts)

	// No dataset: every dataset's entries of the record.
	require.NoError(t, f.ClearRecords(ctx, Cleared{ObjectId: "obj", RecordIds: []string{"m1"}}, 0))
	entries, _, err = f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, entries)
}

// A delete that applies again reaches the entries older changes of its
// dataset made. A newer entry, the delete's own and another dataset's
// keep the record.
func TestClearRecordsBefore_ReachesOlderEntriesOfTheDataset(t *testing.T) {
	f := newFixture(t)
	entry := func(change, version, dataset string) {
		tr := mkTrack("obj", change, version, nil, "message")
		tr.Dataset, tr.RecordIds = dataset, []string{"m1"}
		f.track(t, tr)
	}
	entry("older", "v01", "chat")
	entry("other", "v02", "notes")
	entry("delete", "v03", "chat")
	entry("newer", "v04", "chat")
	_, seq, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)

	cleared := Cleared{ObjectId: "obj", Dataset: "chat", Before: "v03", RecordIds: []string{"m1"}}
	require.NoError(t, f.ClearRecordsBefore(ctx, cleared, 0))
	entries, seqAfter, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, []string{"other", "delete", "newer"}, entryIds(entries))
	assert.Greater(t, seqAfter, seq)
	counts, err := f.Counts(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"message": 3}, counts)

	require.NoError(t, f.ClearRecordsBefore(ctx, cleared, 0))
	_, seqAgain, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Equal(t, seqAfter, seqAgain, "nothing cleared, nothing to announce")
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
	require.NoError(t, f.ClearRecords(ctx, Cleared{ObjectId: "b", RecordIds: []string{"rec-c3"}}, 0))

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

func TestMarkRead_SweptFrontierCacheAndChangedSinceOverflow(t *testing.T) {
	f := newFixture(t)
	f.changes["c1"] = fakeChange{prev: nil, v: "v01"}
	f.changes["c2"] = fakeChange{prev: []string{"c1"}, v: "v02"}
	f.changes["c3"] = fakeChange{prev: []string{"c2"}, v: "v03"}
	f.changes["c4"] = fakeChange{prev: []string{"c3"}, v: "v04"}
	f.track(t, mkTrack("obj", "c1", "v01", nil, "message"))
	f.track(t, mkTrack("obj", "b1", "v015", nil, "message"))
	require.NoError(t, f.persistState(ctx, "obj", &objState{
		frontier: map[string]struct{}{"c3": {}},
		pending:  map[string]struct{}{},
		counters: map[string]int{"message": 2},
		stateSeq: 10,
	}))

	before := f.resolves
	_, err := f.MarkRead(ctx, "obj", []string{"c3"})
	require.NoError(t, err)
	assert.Greater(t, f.resolves, before, "first sweep walks c3 ancestors")

	afterFirst := f.resolves
	_, err = f.MarkRead(ctx, "obj", []string{"c3"})
	require.NoError(t, err)
	assert.Equal(t, afterFirst, f.resolves, "sweptFrontier cache skips repeat walk of c3")

	f.track(t, mkTrack("obj", "c4", "v04", []string{"c3"}, "message"))
	_, err = f.MarkRead(ctx, "obj", []string{"c4"})
	require.NoError(t, err)
	st, err := f.loadState(ctx, "obj")
	require.NoError(t, err)
	assert.False(t, f.isStateFrontierSwept("obj", st, "c3"), "superseded head c3 pruned from swept cache")
	assert.True(t, f.isStateFrontierSwept("obj", st, "c4"), "new head c4 cached in swept cache")

	f.EvictCache("obj")
	assert.False(t, f.isStateFrontierSwept("obj", st, "c4"), "EvictCache drops cached object state")

	dirty, err := f.ChangedSince(ctx, math.MaxUint64, 10)
	require.NoError(t, err)
	assert.Empty(t, dirty, "ChangedSince at MaxUint64 returns empty without int overflow")
}

func TestTrackAndMarkRead_LinearCostOnDeepHistoryAndOldUnreadBranch(t *testing.T) {
	const n = 2000
	f := newFixture(t)
	id := func(i int) string { return fmt.Sprintf("c%06d", i) }
	ver := func(i int) string { return fmt.Sprintf("v%06d", i) }
	for i := 0; i < n; i++ {
		var prev []string
		if i > 0 {
			prev = []string{id(i - 1)}
		}
		f.changes[id(i)] = fakeChange{prev: prev, v: ver(i)}
	}
	_, err := f.MarkRead(ctx, "obj", []string{id(n - 1)})
	require.NoError(t, err)

	// Late ancestor near head resolves only down to its depth, not to root.
	f.resolves = 0
	f.track(t, mkTrack("obj", id(n-5), ver(n-5), []string{id(n - 6)}, "message"))
	assert.LessOrEqual(t, f.resolves, 10, "near-head ancestor expands only down to its version")

	// Draining 100 oldest ancestors walks the chain once, not 100x.
	f.resolves = 0
	for k := 1; k <= 100; k++ {
		f.track(t, mkTrack("obj", id(k), ver(k), []string{id(k - 1)}, "message"))
	}
	assert.LessOrEqual(t, f.resolves, n, "100 drained oldest ancestors reuse progressive frontier closure")

	// Subsequent drained ancestors and low-version concurrent branches cost 0 resolves.
	f.resolves = 0
	f.track(t, mkTrack("obj", id(105), ver(105), []string{id(104)}, "message"))
	f.changes["branch"] = fakeChange{prev: []string{id(10)}, v: ver(10) + "x"}
	f.track(t, mkTrack("obj", "branch", ver(10)+"x", []string{id(10)}, "message"))
	assert.Zero(t, f.resolves, "expanded frontier closure answers both covered and concurrent changes in O(1)")

	// Reading new head messages while an old unread branch row sits far below stops at swept frontier.
	for j := 0; j < 3; j++ {
		cur := n + j
		f.resolves = 0
		f.track(t, mkTrack("obj", id(cur), ver(cur), []string{id(cur - 1)}, "message"))
		_, err := f.MarkRead(ctx, "obj", []string{id(cur)})
		require.NoError(t, err)
		assert.Zero(t, f.resolves, "MarkRead stops immediately at swept frontier head")
	}
}

func TestReadState_NotFoundGapAndIncompleteSweepDoNotStickInCache(t *testing.T) {
	f := newFixture(t)
	f.changes["c0"] = fakeChange{v: "v01"}
	f.changes["c1"] = fakeChange{prev: []string{"c0"}, v: "v02"}
	f.changes["c2"] = fakeChange{prev: []string{"c1"}, v: "v03"}
	f.changes["c4"] = fakeChange{prev: []string{"c3"}, v: "v05"} // c3 missing initially

	_, err := f.MarkRead(ctx, "obj", []string{"c4"})
	require.NoError(t, err)

	// c3 missing: c2 tracks unread, and c3 must not be permanently marked expanded.
	f.track(t, mkTrack("obj", "c2", "v03", []string{"c1"}, "message"))
	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	require.Len(t, entries, 1)

	// Once c3 arrives, c1 is recognized as covered by frontier head c4 and MarkRead(c4) sweeps c2.
	f.changes["c3"] = fakeChange{prev: []string{"c2"}, v: "v04"}
	f.track(t, mkTrack("obj", "c1", "v02", []string{"c0"}, "message"))
	_, err = f.MarkRead(ctx, "obj", []string{"c4"})
	require.NoError(t, err)

	entries, _, err = f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, entries)
}

func TestReadState_RawTxRollbackInvalidatesCachedSweptHeads(t *testing.T) {
	f := newFixture(t)
	f.changes["r0"] = fakeChange{v: "v01"}
	f.changes["r1"] = fakeChange{prev: []string{"r0"}, v: "v02"}
	f.changes["a"] = fakeChange{prev: []string{"r1"}, v: "v03"}

	_, err := f.MarkRead(ctx, "obj", []string{"a"})
	require.NoError(t, err)

	// Simulate a legacy unread row below frontier head "a" and a pending remote head "p".
	require.NoError(t, f.insertEntry(ctx, mkTrack("obj", "r1", "v02", []string{"r0"}, "message")))
	st, err := f.loadState(ctx, "obj")
	require.NoError(t, err)
	st.counters["message"] = 1
	st.stateSeq = 2000
	require.NoError(t, f.persistState(ctx, "obj", st))
	f.ClearCache()

	_, err = f.MergeHeads(ctx, "obj", []string{"p"})
	require.NoError(t, err)
	f.changes["p"] = fakeChange{prev: []string{"a"}, v: "v04"}

	selfP := mkTrack("obj", "p", "v04", []string{"a"}, "message")
	selfP.SelfAuthored = true
	selfP.ApplySeq = 2001

	tx, err := f.db.WriteTx(ctx)
	require.NoError(t, err)
	require.NoError(t, f.TrackChange(tx.Context(), selfP))
	require.NoError(t, tx.Rollback())

	selfP.ApplySeq = 2002
	require.NoError(t, f.TrackChange(ctx, selfP))
	entries, _, err := f.UnreadEntries(ctx, "obj")
	require.NoError(t, err)
	assert.Empty(t, entries, "replayed pending head after raw tx rollback must still sweep r1")
}

func TestReadState_WarmCacheSurvivesConcurrentReaderSupersedeAndSelfAdvance(t *testing.T) {
	f := newFixture(t)
	const n = 2_000
	id := func(i int) string { return fmt.Sprintf("c%05d", i) }
	ver := func(i int) string { return fmt.Sprintf("v%05d0", i) }
	for i := 0; i < n; i++ {
		var prev []string
		if i > 0 {
			prev = []string{id(i - 1)}
		}
		f.changes[id(i)] = fakeChange{prev: prev, v: ver(i)}
	}
	head := id(n - 1)
	_, err := f.SeedFrontier(ctx, "obj", []string{head})
	require.NoError(t, err)
	f.changes["old"] = fakeChange{prev: []string{id(10)}, v: ver(10) + "5"}
	f.track(t, mkTrack("obj", "old", ver(10)+"5", []string{id(10)}, "message"))
	_, err = f.MarkRead(ctx, "obj", []string{head})
	require.NoError(t, err)
	f.track(t, mkTrack("obj", id(1), ver(1), []string{id(0)}, "message"))

	// Concurrent committed-state reader during an open WriteTx keeps both closure and swept heads.
	f.resolves = 0
	f.changes["m0"] = fakeChange{prev: []string{id(n - 2)}, v: ver(n-2) + "5"}
	require.NoError(t, f.WriteTx(ctx, func(txCtx context.Context) error {
		if err := f.TrackChange(txCtx, mkTrack("obj", "m0", ver(n-2)+"5", []string{id(n - 2)}, "message")); err != nil {
			return err
		}
		_, _, err := f.UnreadEntries(ctx, "obj")
		return err
	}))
	_, err = f.MarkRead(ctx, "obj", []string{head})
	require.NoError(t, err)
	f.track(t, mkTrack("obj", id(2), ver(2), []string{id(1)}, "message"))
	assert.Zero(t, f.resolves)

	// Keyed supersede keeps the warm closure and swept heads intact.
	f.changes["k1"] = fakeChange{prev: []string{id(n - 2)}, v: ver(n-2) + "6"}
	f.changes["k2"] = fakeChange{prev: []string{"k1"}, v: ver(n-2) + "7"}
	tk1 := mkTrack("obj", "k1", ver(n-2)+"6", []string{id(n - 2)}, "message")
	tk1.Key = "edit:1"
	tk2 := mkTrack("obj", "k2", ver(n-2)+"7", []string{"k1"}, "message")
	tk2.Key = "edit:1"
	f.track(t, tk1)
	f.track(t, tk2)
	f.resolves = 0
	f.track(t, mkTrack("obj", id(3), ver(3), []string{id(2)}, "message"))
	assert.Zero(t, f.resolves)

	// Self-authored advances expand in place when their parents are known, so a concurrent incoming change costs 0 lookups.
	f.resolves = 0
	curHead := head
	for r := 0; r < 5; r++ {
		for k := 0; k < 3; k++ {
			sid := fmt.Sprintf("self-%d-%d", r, k)
			sv := fmt.Sprintf("v%05d0", n+r*10+k)
			f.changes[sid] = fakeChange{prev: []string{curHead}, v: sv}
			self := mkTrack("obj", sid, sv, []string{curHead}, "message")
			self.SelfAuthored = true
			f.track(t, self)
			curHead = sid
		}
		incId := fmt.Sprintf("inc-%d", r)
		incV := fmt.Sprintf("v%05d0", n+r*10+5)
		f.changes[incId] = fakeChange{prev: []string{head}, v: incV}
		f.track(t, mkTrack("obj", incId, incV, []string{head}, "message"))
	}
	assert.Zero(t, f.resolves)
}

func TestReadState_ClosureSlackAndRebuildAboveCap(t *testing.T) {
	f := newFixture(t)
	const n = 130_000
	rounds := maxObjectClosureSlack + 16
	id := func(p string, i int) string { return fmt.Sprintf("%s%07d", p, i) }
	ver := func(i int) string { return fmt.Sprintf("v%07d0", i) }
	for _, p := range []string{"a", "b"} {
		for i := 0; i < n+rounds+5; i++ {
			var prev []string
			if i > 0 {
				prev = []string{id(p, i-1)}
			}
			f.changes[id(p, i)] = fakeChange{prev: prev, v: ver(i)}
		}
		_, err := f.SeedFrontier(ctx, p, []string{id(p, n-1)})
		require.NoError(t, err)
	}

	// Two objects near maxObjectClosureNodes coexist without evicting each other.
	f.track(t, mkTrack("a", id("a", n-127_000), ver(n-127_000), []string{id("a", n-127_001)}, "message"))
	f.track(t, mkTrack("b", id("b", n-127_000), ver(n-127_000), []string{id("b", n-127_001)}, "message"))
	f.resolves = 0
	for i := 1; i <= 3; i++ {
		f.track(t, mkTrack("a", id("a", n-127_000+i), ver(n-127_000+i), []string{id("a", n-127_000+i-1)}, "message"))
		f.track(t, mkTrack("b", id("b", n-127_000+i), ver(n-127_000+i), []string{id("b", n-127_000+i-1)}, "message"))
	}
	assert.Zero(t, f.resolves)

	// Fill closure "a" to maxObjectClosureNodes, then advance past maxObjectClosureSlack to exercise slack carry and rebuild.
	f.track(t, mkTrack("a", id("a", 1), ver(1), []string{id("a", 0)}, "message"))
	f.resolves = 0
	for j := 0; j < 20; j++ {
		hd := id("a", n+j)
		f.track(t, mkTrack("a", hd, ver(n+j), []string{id("a", n+j-1)}, "message"))
		_, err := f.MarkRead(ctx, "a", []string{hd})
		require.NoError(t, err)
		f.track(t, mkTrack("a", id("a", 2+j), ver(2+j), []string{id("a", 1+j)}, "message"))
		require.LessOrEqual(t, len(f.closures["a"].ancestors), maxObjectClosureNodes+maxObjectClosureSlack)
	}
	assert.Less(t, f.resolves, 50_000, "marks within slack reuse the 128k closure without rebuilding")

	for j := 20; j < rounds; j++ {
		hd := id("a", n+j)
		f.track(t, mkTrack("a", hd, ver(n+j), []string{id("a", n+j-1)}, "message"))
		_, err := f.MarkRead(ctx, "a", []string{hd})
		require.NoError(t, err)
		f.track(t, mkTrack("a", id("a", 2+j), ver(2+j), []string{id("a", 1+j)}, "message"))
		require.LessOrEqual(t, len(f.closures["a"].ancestors), maxObjectClosureNodes+maxObjectClosureSlack)
	}

	// Verify exact answers after the post-slack rebuild: ancestors inside and below the closure are read, concurrent branches are unread.
	f.track(t, mkTrack("a", id("a", n-500), ver(n-500), []string{id("a", n-501)}, "message"))
	f.track(t, mkTrack("a", id("a", 500), ver(500), []string{id("a", 499)}, "message"))
	f.changes["branch-top"] = fakeChange{prev: []string{id("a", n-500)}, v: ver(n-500) + "x"}
	f.changes["branch-deep"] = fakeChange{prev: []string{id("a", 500)}, v: ver(500) + "x"}
	f.track(t, mkTrack("a", "branch-top", ver(n-500)+"x", []string{id("a", n-500)}, "message"))
	f.track(t, mkTrack("a", "branch-deep", ver(500)+"x", []string{id("a", 500)}, "message"))

	entries, _, err := f.UnreadEntries(ctx, "a")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"branch-deep", "branch-top"}, entryIds(entries))
	assert.LessOrEqual(t, f.cachedNodes, maxCachedNodes)

	// An unexpanded frontier head whose parents exceed slack must set floorV to its resolved version, never "\xff".
	f.ClearCache()
	f.track(t, mkTrack("b", id("b", n-maxObjectClosureNodes+1), ver(n-maxObjectClosureNodes+1), []string{id("b", n-maxObjectClosureNodes)}, "message"))
	require.Empty(t, f.closures["b"].floorV)
	wideParents := make([]string, 0, maxObjectClosureSlack+2)
	for k := 0; k < maxObjectClosureSlack+2; k++ {
		pid := fmt.Sprintf("wp-%03d", k)
		f.changes[pid] = fakeChange{prev: []string{id("b", 0)}, v: ver(1)}
		wideParents = append(wideParents, pid)
	}
	f.changes["wide-head"] = fakeChange{prev: wideParents, v: ver(n + 100)}
	_, err = f.MarkRead(ctx, "b", []string{id("b", n-1), "wide-head"})
	require.NoError(t, err)
	f.track(t, mkTrack("b", id("b", 1), ver(1), []string{id("b", 0)}, "message"))
	require.NotNil(t, f.closures["b"])
	assert.Equal(t, ver(n+100), f.closures["b"].floorV)
}

func TestReadState_RawTxRollbackAndCommitStampValidation(t *testing.T) {
	id := func(i int) string { return fmt.Sprintf("c%04d", i) }
	ver := func(i int) string { return fmt.Sprintf("v%04d0", i) }

	hasUnread := func(t *testing.T, f *fixture, txc context.Context, changeId string) bool {
		t.Helper()
		entries, _, err := f.UnreadEntries(txc, "obj")
		require.NoError(t, err)
		for _, en := range entries {
			if en.ChangeId == changeId {
				return true
			}
		}
		return false
	}

	t.Run("rolled-back pending head arrival invalidates closure stamp", func(t *testing.T) {
		f := newFixture(t)
		for i := 0; i < 200; i++ {
			var prev []string
			if i > 0 {
				prev = []string{id(i - 1)}
			}
			if i != 150 {
				f.changes[id(i)] = fakeChange{prev: prev, v: ver(i)}
			}
		}
		_, err := f.SeedFrontier(ctx, "obj", []string{id(50)})
		require.NoError(t, err)
		f.track(t, mkTrack("obj", id(10), ver(10), []string{id(9)}, "message"))
		_, err = f.MarkRead(ctx, "obj", []string{id(150)})
		require.NoError(t, err)
		f.changes[id(150)] = fakeChange{prev: []string{id(149)}, v: ver(150)}

		tx, err := f.db.WriteTx(ctx)
		require.NoError(t, err)
		arr := mkTrack("obj", id(150), ver(150), []string{id(149)})
		arr.Tracked = false
		arr.ApplySeq = 300
		require.NoError(t, f.TrackChange(tx.Context(), arr))
		t120 := mkTrack("obj", id(120), ver(120), []string{id(119)}, "message")
		t120.ApplySeq = 301
		require.NoError(t, f.TrackChange(tx.Context(), t120))
		require.False(t, hasUnread(t, f, tx.Context(), id(120)))
		require.NoError(t, tx.Rollback())

		t120.ApplySeq = 302
		require.NoError(t, f.TrackChange(ctx, t120))
		assert.True(t, hasUnread(t, f, ctx, id(120)), "rolled-back closure must not classify c0120 as read")
	})

	t.Run("rolled-back merge invalidates swept stamp for tagged and untagged rows", func(t *testing.T) {
		f := newFixture(t)
		for i := 0; i < 20; i++ {
			var prev []string
			if i > 0 {
				prev = []string{id(i - 1)}
			}
			f.changes[id(i)] = fakeChange{prev: prev, v: ver(i)}
		}
		_, err := f.SeedFrontier(ctx, "obj", []string{id(9)})
		require.NoError(t, err)

		for idx, tags := range [][]string{nil, {"message"}} {
			target := id(5 - idx)
			gap := f.changes[id(7)]
			delete(f.changes, id(7))

			tr := mkTrack("obj", target, ver(5-idx), []string{id(4 - idx)}, tags...)
			tr.ApplySeq = uint64(10 + idx)
			require.NoError(t, f.TrackChange(ctx, tr))
			require.True(t, hasUnread(t, f, ctx, target))

			f.changes[id(7)] = gap
			tx, err := f.db.WriteTx(ctx)
			require.NoError(t, err)
			_, err = f.MergeHeads(tx.Context(), "obj", []string{id(9)})
			require.NoError(t, err)
			require.False(t, hasUnread(t, f, tx.Context(), target))
			require.NoError(t, tx.Rollback())

			_, err = f.MergeHeads(ctx, "obj", []string{id(9)})
			require.NoError(t, err)
			assert.False(t, hasUnread(t, f, ctx, target), "merge after rolled-back merge must sweep %s", target)
		}
	})

	t.Run("committed raw tx reuses warm closure despite concurrent committed reader", func(t *testing.T) {
		f := newFixture(t)
		for i := 0; i < 200; i++ {
			var prev []string
			if i > 0 {
				prev = []string{id(i - 1)}
			}
			f.changes[id(i)] = fakeChange{prev: prev, v: ver(i)}
		}
		_, err := f.SeedFrontier(ctx, "obj", []string{id(50)})
		require.NoError(t, err)

		tx, err := f.db.WriteTx(ctx)
		require.NoError(t, err)
		_, err = f.MarkRead(tx.Context(), "obj", []string{id(150)})
		require.NoError(t, err)
		t100 := mkTrack("obj", id(100), ver(100), []string{id(99)}, "message")
		t100.ApplySeq = 10
		require.NoError(t, f.TrackChange(tx.Context(), t100))
		require.False(t, hasUnread(t, f, tx.Context(), id(100)))
		_, _, err = f.Frontier(ctx, "obj")
		require.NoError(t, err)
		_, _, err = f.UnreadEntries(ctx, "obj")
		require.NoError(t, err)
		require.NoError(t, tx.Commit())

		f.resolves = 0
		f.track(t, mkTrack("obj", id(120), ver(120), []string{id(119)}, "message"))
		assert.False(t, hasUnread(t, f, ctx, id(120)))
		assert.Zero(t, f.resolves)
	})
}
