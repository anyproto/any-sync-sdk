package crdt

import (
	"math"
	"strings"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/anyenc/anyencutil"
)

// opFieldHeads returns the top-level field name(s) an op writes: the
// first path segment for a single-path op, or — for a multi-field
// $set/$unset (empty Path, object payload keyed by dotted paths) — the
// head segment of each payload key. Used by the controller's field-class
// enforcement to look each touched field up in the dataset schema.
func opFieldHeads(op Op) []string {
	if len(op.Path) > 0 {
		return []string{op.Path[0]}
	}
	if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
		return nil
	}
	var heads []string
	obj, _ := op.Payload.Object()
	obj.Visit(func(k []byte, _ *anyenc.Value) {
		heads = append(heads, strings.SplitN(string(k), ".", 2)[0])
	})
	return heads
}

// applyOp dispatches one op to its arena-parameterized handler and returns
// the landed paths (when changed is true).
func applyOp(arena *anyenc.Arena, rec *anyenc.Value, ch Change, op Op) (LandedOp, bool) {
	switch op.Type {
	case OpSet:
		return applySet(arena, rec, ch, op)
	case OpUnset:
		return applyUnset(arena, rec, ch, op)
	case OpAddToSet:
		if applyAddToSet(arena, rec, ch, op) {
			return LandedOp{Type: OpAddToSet, Path: op.Path}, true
		}
	case OpPull:
		if applyPull(arena, rec, ch, op) {
			return LandedOp{Type: OpPull, Path: op.Path}, true
		}
	case OpInc:
		if applyInc(arena, rec, ch, op) {
			return LandedOp{Type: OpInc, Path: op.Path}, true
		}
	case OpIncGated:
		if applyIncGated(arena, rec, ch, op) {
			return LandedOp{Type: OpIncGated, Path: op.Path}, true
		}
	case OpDelete:
		// delete is handled at a higher level (buildModifier / applyDelete)
		// because it replaces the whole record rather than mutating it.
	}
	return LandedOp{}, false
}

// ----------------------------------------------------------------------------
// $set / $unset
// ----------------------------------------------------------------------------

func applySet(arena *anyenc.Arena, rec *anyenc.Value, ch Change, op Op) (LandedOp, bool) {
	if len(op.Path) == 0 {
		if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
			return LandedOp{}, false
		}
		obj, _ := op.Payload.Object()
		var keys []string
		obj.Visit(func(k []byte, v *anyenc.Value) {
			key := string(k)
			path := strings.Split(key, ".")
			if gatedSet(arena, rec, ch.VersionId, Op{Path: path, Payload: v}) {
				if keys == nil {
					keys = make([]string, 0, obj.Len())
				}
				keys = append(keys, key)
			}
		})
		if len(keys) == 0 {
			return LandedOp{}, false
		}
		return LandedOp{Type: OpSet, MultiKeys: keys}, true
	}
	if op.Payload == nil {
		return LandedOp{}, false
	}
	if !gatedSet(arena, rec, ch.VersionId, op) {
		return LandedOp{}, false
	}
	return LandedOp{Type: OpSet, Path: op.Path}, true
}

func gatedSet(arena *anyenc.Arena, rec *anyenc.Value, version VersionId, op Op) bool {
	path, value := op.Path, op.Payload
	gate, subtree := gateVersion(rec, path)
	if subtree == nil {
		if gate >= version {
			return false
		}
		setNested(arena, rec, path, cloneInto(arena, value))
		SetRecordVersion(arena, rec, version, path...)
		return true
	}
	merged, mergedVer, changed := mergeReplace(arena, mergeInput{
		oldVal: rec.Get(path...),
		rawVer: subtree,
		newVal: value,
		ver:    version,
	})
	if !changed {
		return false
	}
	if merged == nil {
		unsetNested(arena, rec, path)
	} else {
		setNested(arena, rec, path, merged)
	}
	setVersionNodeAt(arena, rec, mergedVer, path)
	return true
}

func applyUnset(arena *anyenc.Arena, rec *anyenc.Value, ch Change, op Op) (LandedOp, bool) {
	if len(op.Path) == 0 {
		if op.Payload == nil || op.Payload.Type() != anyenc.TypeObject {
			return LandedOp{}, false
		}
		obj, _ := op.Payload.Object()
		var keys []string
		obj.Visit(func(k []byte, _ *anyenc.Value) {
			key := string(k)
			path := strings.Split(key, ".")
			if gatedUnset(arena, rec, ch.VersionId, path) {
				if keys == nil {
					keys = make([]string, 0, obj.Len())
				}
				keys = append(keys, key)
			}
		})
		if len(keys) == 0 {
			return LandedOp{}, false
		}
		return LandedOp{Type: OpUnset, MultiKeys: keys}, true
	}
	if !gatedUnset(arena, rec, ch.VersionId, op.Path) {
		return LandedOp{}, false
	}
	return LandedOp{Type: OpUnset, Path: op.Path}, true
}

func gatedUnset(arena *anyenc.Arena, rec *anyenc.Value, version VersionId, path []string) bool {
	gate, subtree := gateVersion(rec, path)
	if subtree == nil {
		if gate >= version {
			return false
		}
		unsetNested(arena, rec, path)
		SetRecordVersion(arena, rec, version, path...)
		return true
	}
	merged, mergedVer, changed := mergeReplace(arena, mergeInput{
		oldVal: rec.Get(path...),
		rawVer: subtree,
		ver:    version,
	})
	if !changed {
		return false
	}
	if merged == nil {
		unsetNested(arena, rec, path)
	} else {
		setNested(arena, rec, path, merged)
	}
	setVersionNodeAt(arena, rec, mergedVer, path)
	return true
}

type mergeInput struct {
	oldVal *anyenc.Value
	rawVer *anyenc.Value
	newVal *anyenc.Value
	ver    VersionId
}

// mergeReplace merges a broad $set or $unset at in.ver over a _ver map subtree.
// Nil mergedVal removes the position; when changed is false callers must leave the record untouched.
func mergeReplace(arena *anyenc.Arena, in mergeInput) (mergedVal, mergedVer *anyenc.Value, changed bool) {
	oldVal, rawVer, newVal, v := in.oldVal, in.rawVer, in.newVal, in.ver
	ver := wrapVer(rawVer)
	if def, ok := ver.defaultScalar(); ok && def >= v {
		return oldVal, rawVer, false
	}
	newIsObj := newVal != nil && newVal.Type() == anyenc.TypeObject

	outVal := arena.NewObject()
	outVer := arena.NewObject()
	outVer.Set(defaultKey, arena.NewString(string(v)))
	survivors := 0

	verObj, _ := rawVer.Object()
	verObj.Visit(func(kb []byte, entry *anyenc.Value) {
		k := string(kb)
		if k == defaultKey {
			return
		}
		var incoming *anyenc.Value
		if newIsObj {
			incoming = newVal.Get(k)
		}
		ev := wrapVer(entry)
		switch ev.kind() {
		case verScalar:
			if ev.scalar() >= v {
				if oldVal != nil {
					if ov := oldVal.Get(k); ov != nil {
						outVal.Set(k, ov)
					}
				}
				outVer.Set(k, entry)
				survivors++
				return
			}
			if incoming != nil {
				outVal.Set(k, cloneInto(arena, incoming))
			}
		case verMap:
			var childOld *anyenc.Value
			if oldVal != nil {
				childOld = oldVal.Get(k)
			}
			cv, cver, _ := mergeReplace(arena, mergeInput{
				oldVal: childOld,
				rawVer: entry,
				newVal: incoming,
				ver:    v,
			})
			if cv != nil {
				outVal.Set(k, cv)
			}
			if cver != nil {
				if cvn := wrapVer(cver); cvn.kind() == verScalar && cvn.scalar() == v {
					return
				}
				outVer.Set(k, cver)
				survivors++
			}
		}
	})

	if newIsObj {
		nobj, _ := newVal.Object()
		nobj.Visit(func(kb []byte, nv *anyenc.Value) {
			k := string(kb)
			if k != defaultKey && ver.child(k).kind() != verEmpty {
				return
			}
			outVal.Set(k, cloneInto(arena, nv))
		})
	}

	if survivors == 0 {
		// Whole-subtree authority: collapsed version.
		switch {
		case newVal == nil:
			return nil, arena.NewString(string(v)), true
		case newIsObj:
			return outVal, arena.NewString(string(v)), true
		default:
			return cloneInto(arena, newVal), arena.NewString(string(v)), true
		}
	}
	// Survivors keep the position an object; a non-object incoming value
	// is superseded per-leaf and does not land.
	return outVal, outVer, true
}

// ----------------------------------------------------------------------------
// $addToSet / $pull (commutative, _ver NOT updated)
// ----------------------------------------------------------------------------

func applyAddToSet(arena *anyenc.Arena, rec *anyenc.Value, ch Change, op Op) bool {
	if len(op.Path) == 0 || op.Payload == nil {
		return false
	}
	if GetRecordVersion(rec, op.Path...) >= ch.VersionId {
		return false
	}
	if existing := rec.Get(op.Path...); existing != nil && existing.Type() != anyenc.TypeArray {
		return false
	}
	return addToSet(arena, rec, op.Path, cloneInto(arena, op.Payload))
}

func applyPull(arena *anyenc.Arena, rec *anyenc.Value, ch Change, op Op) bool {
	if len(op.Path) == 0 || op.Payload == nil {
		return false
	}
	if GetRecordVersion(rec, op.Path...) >= ch.VersionId {
		return false
	}
	if existing := rec.Get(op.Path...); existing != nil && existing.Type() != anyenc.TypeArray {
		return false
	}
	return pullFromSet(arena, rec, op.Path, op.Payload)
}

// ----------------------------------------------------------------------------
// $inc / $incGated
// ----------------------------------------------------------------------------

func applyInc(arena *anyenc.Arena, rec *anyenc.Value, ch Change, op Op) bool {
	if len(op.Path) == 0 || op.Payload == nil || op.Payload.Type() != anyenc.TypeNumber {
		return false
	}
	if GetRecordVersion(rec, op.Path...) >= ch.VersionId {
		return false
	}
	existing := rec.Get(op.Path...)
	if existing != nil && existing.Type() != anyenc.TypeNumber {
		return false
	}
	delta := op.Payload.GetFloat64()
	cur := getNumber(rec, op.Path)
	next := cur + delta
	if existing != nil && next == cur && math.Signbit(next) == math.Signbit(cur) {
		return false
	}
	setNested(arena, rec, op.Path, arena.NewNumberFloat64(next))
	return true
}

func applyIncGated(arena *anyenc.Arena, rec *anyenc.Value, ch Change, op Op) bool {
	if len(op.Path) == 0 || op.Payload == nil || op.Payload.Type() != anyenc.TypeNumber {
		return false
	}
	if GetRecordVersion(rec, op.Path...) >= ch.VersionId {
		return false
	}
	if existing := rec.Get(op.Path...); existing != nil && existing.Type() != anyenc.TypeNumber {
		return false
	}
	delta := op.Payload.GetFloat64()
	cur := getNumber(rec, op.Path)
	setNested(arena, rec, op.Path, arena.NewNumberFloat64(cur+delta))
	SetRecordVersion(arena, rec, ch.VersionId, op.Path...)
	return true
}

// ----------------------------------------------------------------------------
// Record lifecycle helpers (used by Controller.buildModifier)
// ----------------------------------------------------------------------------

// stampAddSeq records the change's any-sync AddSeq on the record root as
// _addSeq, advancing monotonically. An out-of-order replay (parked-change
// drain, cold-restore re-apply) can carry a lower AddSeq than the record
// already holds; the CRDT applies it idempotently, but the "changed since
// N" watermark must not regress, so we keep the max. A zero AddSeq (unit
// tests, device-local materialisations with no any-sync envelope) is a
// no-op — there's nothing meaningful to stamp.
func stampAddSeq(arena *anyenc.Arena, rec *anyenc.Value, addSeq uint64) {
	if rec == nil || addSeq == 0 {
		return
	}
	if cur := rec.Get(AddSeqField); cur != nil && cur.Type() == anyenc.TypeNumber {
		if uint64(cur.GetInt()) >= addSeq {
			return
		}
	}
	rec.Set(AddSeqField, arena.NewNumberInt(int(addSeq)))
}

// stampApplySeq records the change's apply sequence on the record root
// as _applySeq, advancing monotonically — the record-level twin of the
// per-object maxApplySeq watermark, used by consumer-side chunkers to
// scan "records changed since cursor N". Unlike _addSeq it advances on
// EVERY apply source (DAG, account mirror, local writes). Zero (no
// allocator wired) is a no-op.
func stampApplySeq(arena *anyenc.Arena, rec *anyenc.Value, applySeq uint64) {
	if rec == nil || applySeq == 0 {
		return
	}
	if cur := rec.Get(ApplySeqField); cur != nil && cur.Type() == anyenc.TypeNumber {
		if uint64(cur.GetInt()) >= applySeq {
			return
		}
	}
	rec.Set(ApplySeqField, arena.NewNumberInt(int(applySeq)))
}

// newRecord allocates an empty record with the _ver.id creation marker.
func newRecord(arena *anyenc.Arena, id string, version VersionId) *anyenc.Value {
	rec := arena.NewObject()
	rec.Set(IdField, arena.NewString(id))
	ver := arena.NewObject()
	ver.Set(IdField, arena.NewString(string(version)))
	rec.Set(VersionsKey, ver)
	return rec
}

// newTombstone builds a tombstone record. `_ver.id` follows the min rule:
// the lower of the existing creation marker and the delete version, which
// is what a peer that applied the delete before the create ends with.
func newTombstone(arena *anyenc.Arena, id string, ch Change, existing *anyenc.Value) *anyenc.Value {
	var idVersion VersionId
	if existing != nil {
		if v := existing.Get(VersionsKey); v != nil {
			if idVer := v.Get(IdField); idVer != nil && idVer.Type() == anyenc.TypeString {
				idVersion = VersionId(idVer.GetStringBytes())
			}
		}
	}
	if idVersion == "" || ch.VersionId < idVersion {
		idVersion = ch.VersionId
	}
	tomb := arena.NewObject()
	tomb.Set(IdField, arena.NewString(id))
	// An instant, like every other change-timestamp stamp — and int()
	// would truncate the int64 envelope on 32-bit builds (the mobile
	// ABIs), recording a pre-1970 delete time past 2038.
	tomb.Set(DeletedAtField, arena.NewDateTimeMillis(ch.Timestamp*1000))
	o := arena.NewObject()
	o.Set(IdField, arena.NewString(string(idVersion)))
	o.Set(defaultKey, arena.NewString(string(ch.VersionId)))
	tomb.Set(VersionsKey, o)
	// Preserve _traces across delete. GC in updateTraces prunes entries for
	// versionIds that no longer appear in the shrunken _ver (typically keeps
	// only the creation-marker entry, plus the delete's own entry).
	if existing != nil {
		if t := existing.Get(TracesKey); t != nil && t.Type() == anyenc.TypeObject {
			tomb.Set(TracesKey, cloneInto(arena, t))
		}
	}
	// A delete is itself a change touching the object — carry the
	// AddSeq/ApplySeq onto the tombstone so it surfaces in "changed
	// since N" scans (consumer-side deletion streaming).
	stampAddSeq(arena, tomb, ch.AddSeq)
	stampApplySeq(arena, tomb, ch.ApplySeq)
	return tomb
}

// lowerCreationMarker applies the min-rule to `_ver.id`: if `version` is
// strictly smaller than the current marker (or the marker is absent), write
// it. Returns true if the marker was actually changed (used by the
// any-store modifier to decide whether to persist a tombstone update).
func lowerCreationMarker(arena *anyenc.Arena, rec *anyenc.Value, version VersionId) bool {
	ver := rec.Get(VersionsKey)
	if ver == nil || ver.Type() != anyenc.TypeObject {
		ver = arena.NewObject()
		rec.Set(VersionsKey, ver)
	}
	cur := ver.Get(IdField)
	if cur == nil || cur.Type() != anyenc.TypeString {
		ver.Set(IdField, arena.NewString(string(version)))
		return true
	}
	if version < VersionId(cur.GetStringBytes()) {
		ver.Set(IdField, arena.NewString(string(version)))
		return true
	}
	return false
}

// cloneInto deep-copies v onto the given arena. Delegates to
// anyencutil.Copy so every anyenc type — including the ones a CRDT
// payload gained later, like dateTime — is carried through; a
// hand-rolled switch silently turned an unlisted type into null.
func cloneInto(arena *anyenc.Arena, v *anyenc.Value) *anyenc.Value {
	if v == nil {
		return nil
	}
	return anyencutil.Copy(arena, v)
}

// HasDelete reports whether any op in ops is OpDelete.
func HasDelete(ops []Op) bool {
	return hasDelete(ops)
}

// hasDelete returns true if any op in the list is OpDelete.
func hasDelete(ops []Op) bool {
	for _, op := range ops {
		if op.Type == OpDelete {
			return true
		}
	}
	return false
}

// ----------------------------------------------------------------------------
// Value helpers
// ----------------------------------------------------------------------------

func setNested(arena *anyenc.Arena, record *anyenc.Value, path []string, value *anyenc.Value) {
	if len(path) == 0 {
		return
	}
	cur := record
	for i, key := range path {
		if i == len(path)-1 {
			cur.Set(key, value)
			return
		}
		next := cur.Get(key)
		if next == nil || next.Type() != anyenc.TypeObject {
			next = arena.NewObject()
			cur.Set(key, next)
		}
		cur = next
	}
}

// unsetNested removes the last key of path and leaves an object at every
// ancestor: a missing or non-object ancestor becomes {}, as under
// setNested. A landed $unset then shapes its ancestors exactly like a
// landed $set, so the shape of a position never depends on which of the
// two reached the peer first.
func unsetNested(arena *anyenc.Arena, record *anyenc.Value, path []string) {
	if len(path) == 0 {
		return
	}
	parent, leaf := walkParent(arena, record, path)
	parent.Del(leaf)
}

func addToSet(arena *anyenc.Arena, record *anyenc.Value, path []string, value *anyenc.Value) bool {
	parent, leaf := walkParent(arena, record, path)
	arr := parent.Get(leaf)
	if arr == nil || arr.Type() != anyenc.TypeArray {
		fresh := arena.NewArray()
		fresh.SetArrayItem(0, value)
		parent.Set(leaf, fresh)
		return true
	}
	items, _ := arr.Array()
	for _, it := range items {
		if anyencutil.Equal(it, value) {
			return false
		}
	}
	arr.SetArrayItem(len(items), value)
	return true
}

func pullFromSet(arena *anyenc.Arena, record *anyenc.Value, path []string, value *anyenc.Value) bool {
	if len(path) == 0 {
		return false
	}
	parent, leaf := walkParentReadOnly(record, path)
	if parent == nil {
		return false
	}
	arr := parent.Get(leaf)
	if arr == nil || arr.Type() != anyenc.TypeArray {
		return false
	}
	items, _ := arr.Array()
	kept := make([]*anyenc.Value, 0, len(items))
	for _, it := range items {
		if !anyencutil.Equal(it, value) {
			kept = append(kept, it)
		}
	}
	if len(kept) == len(items) {
		return false
	}
	fresh := arena.NewArray()
	for i, it := range kept {
		fresh.SetArrayItem(i, it)
	}
	parent.Set(leaf, fresh)
	return true
}

func walkParentReadOnly(record *anyenc.Value, path []string) (*anyenc.Value, string) {
	cur := record
	for i := 0; i < len(path)-1; i++ {
		next := cur.Get(path[i])
		if next == nil || next.Type() != anyenc.TypeObject {
			return nil, ""
		}
		cur = next
	}
	return cur, path[len(path)-1]
}

func walkParent(arena *anyenc.Arena, record *anyenc.Value, path []string) (*anyenc.Value, string) {
	cur := record
	for i := 0; i < len(path)-1; i++ {
		key := path[i]
		next := cur.Get(key)
		if next == nil || next.Type() != anyenc.TypeObject {
			next = arena.NewObject()
			cur.Set(key, next)
		}
		cur = next
	}
	return cur, path[len(path)-1]
}

func getNumber(record *anyenc.Value, path []string) float64 {
	v := record.Get(path...)
	if v == nil || v.Type() != anyenc.TypeNumber {
		return 0
	}
	return v.GetFloat64()
}
