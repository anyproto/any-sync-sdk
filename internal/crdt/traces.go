package crdt

import "github.com/anyproto/any-store/v2/anyenc"

// TracesKey is the reserved field that holds per-versionId trace lists on a
// record. Shape: `{ "<versionId>": ["traceA", "traceB"], ... }`. Keyed by
// versionId purely for compaction — multiple fields stamped by the same
// change share one entry.
const TracesKey = "_traces"

// updateTraces reflects ch.TraceIds on a synced record's `_traces` map and
// prunes entries whose versionId is no longer live in `_ver`. Non-synced
// routes never write or delete `_traces`.
func updateTraces(arena *anyenc.Arena, rec *anyenc.Value, ch Change) bool {
	if rec == nil || !ch.IsSynced() {
		return false
	}
	existingTraces := rec.Get(TracesKey)
	if len(ch.TraceIds) == 0 && existingTraces == nil {
		return false
	}
	ver := rec.Get(VersionsKey)
	if ver == nil {
		if existingTraces != nil {
			rec.Del(TracesKey)
			return true
		}
		return false
	}
	inUse := collectVersionIds(ver)
	if len(inUse) == 0 {
		if existingTraces != nil {
			rec.Del(TracesKey)
			return true
		}
		return false
	}

	changed := false
	verKey := string(ch.VersionId)
	if _, landed := inUse[verKey]; landed {
		if len(ch.TraceIds) == 0 {
			if existingTraces != nil && existingTraces.Type() == anyenc.TypeObject && existingTraces.Get(verKey) != nil {
				existingTraces.Del(verKey)
				changed = true
			}
		} else {
			t := existingTraces
			if t != nil && t.Type() == anyenc.TypeObject && traceEntryEquals(t.Get(verKey), ch.TraceIds) {
				// Entry already matches ch.TraceIds.
			} else {
				if t == nil || t.Type() != anyenc.TypeObject {
					t = arena.NewObject()
					rec.Set(TracesKey, t)
					existingTraces = t
				}
				arr := arena.NewArray()
				for i, s := range ch.TraceIds {
					arr.SetArrayItem(i, arena.NewString(s))
				}
				t.Set(verKey, arr)
				changed = true
			}
		}
	}

	t := rec.Get(TracesKey)
	if t == nil || t.Type() != anyenc.TypeObject {
		return changed
	}
	obj, _ := t.Object()
	var stale []string
	obj.Visit(func(k []byte, _ *anyenc.Value) {
		if _, ok := inUse[string(k)]; !ok {
			stale = append(stale, string(k))
		}
	})
	for _, k := range stale {
		t.Del(k)
		changed = true
	}
	obj, _ = t.Object()
	empty := true
	obj.Visit(func(_ []byte, _ *anyenc.Value) { empty = false })
	if empty {
		rec.Del(TracesKey)
		changed = true
	}
	return changed
}

// updateTracesNoVerChange updates `_traces` for ch.VersionId when `_ver` did not change, avoiding map allocation on no-op replays.
func updateTracesNoVerChange(arena *anyenc.Arena, rec *anyenc.Value, ch Change) bool {
	if rec == nil || !ch.IsSynced() {
		return false
	}
	t := rec.Get(TracesKey)
	verKey := string(ch.VersionId)
	if len(ch.TraceIds) == 0 {
		if t == nil || t.Type() != anyenc.TypeObject || t.Get(verKey) == nil {
			return false
		}
		if !hasVersionId(rec.Get(VersionsKey), verKey) {
			return false
		}
		t.Del(verKey)
		obj, _ := t.Object()
		empty := true
		obj.Visit(func(_ []byte, _ *anyenc.Value) { empty = false })
		if empty {
			rec.Del(TracesKey)
		}
		return true
	}
	if !hasVersionId(rec.Get(VersionsKey), verKey) {
		return false
	}
	if t != nil && t.Type() == anyenc.TypeObject && traceEntryEquals(t.Get(verKey), ch.TraceIds) {
		return false
	}
	return updateTraces(arena, rec, ch)
}

func traceEntryEquals(v *anyenc.Value, want []string) bool {
	if v == nil || v.Type() != anyenc.TypeArray {
		return false
	}
	items, _ := v.Array()
	if len(items) != len(want) {
		return false
	}
	for i, it := range items {
		if it.Type() != anyenc.TypeString || string(it.GetStringBytes()) != want[i] {
			return false
		}
	}
	return true
}

func hasVersionId(node *anyenc.Value, want string) bool {
	n := wrapVer(node)
	switch n.kind() {
	case verScalar:
		return string(n.scalar()) == want
	case verMap:
		obj, _ := n.v.Object()
		found := false
		obj.Visit(func(_ []byte, v *anyenc.Value) {
			if !found && hasVersionId(v, want) {
				found = true
			}
		})
		return found
	}
	return false
}

// collectVersionIds walks a `_ver` subtree and returns the set of all string
// version values (both explicit keys and `*` defaults).
func collectVersionIds(verNode *anyenc.Value) map[string]struct{} {
	out := make(map[string]struct{})
	collectVersionIdsInto(verNode, out)
	return out
}

func collectVersionIdsInto(node *anyenc.Value, out map[string]struct{}) {
	n := wrapVer(node)
	switch n.kind() {
	case verScalar:
		if s := string(n.scalar()); s != "" {
			out[s] = struct{}{}
		}
	case verMap:
		obj, _ := n.v.Object()
		obj.Visit(func(_ []byte, v *anyenc.Value) {
			collectVersionIdsInto(v, out)
		})
	}
}
