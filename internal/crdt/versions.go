package crdt

import (
	"bytes"

	"github.com/anyproto/any-store/v2/anyenc"
)

// VersionsKey is the reserved field on every record holding the per-field version map.
const VersionsKey = "_ver"

// defaultKey holds the inherited version for unenumerated siblings inside a _ver map node.
const defaultKey = "*"

type verKind uint8

const (
	verEmpty verKind = iota
	verScalar
	verMap
	verOther
)

// verNode wraps one node in a record's _ver tree:
//   - a string node (verScalar) claims its version at and below that path;
//   - an object node (verMap) enumerates diverged child keys and may hold "*"
//     (defaultKey) as the inherited version for unenumerated siblings;
//   - lookup walks explicit children to return the subtree's max leaf version,
//     or falls back to the nearest defaultKey when a key is absent;
//   - descending for write expands a scalar or missing child into an object,
//     copying the inherited version onto "*";
//   - compaction runs bottom-up, dropping entries equal to their parent's "*"
//     and collapsing inner maps where "*" is present and every entry equals it.
type verNode struct {
	v *anyenc.Value
}

func wrapVer(v *anyenc.Value) verNode { return verNode{v: v} }

func (n verNode) raw() *anyenc.Value { return n.v }

// kind classifies n as absent (verEmpty), string (verScalar), object (verMap), or malformed (verOther).
func (n verNode) kind() verKind {
	if n.v == nil {
		return verEmpty
	}
	switch n.v.Type() {
	case anyenc.TypeString:
		return verScalar
	case anyenc.TypeObject:
		return verMap
	default:
		return verOther
	}
}

// scalar returns n's VersionId when n is a string node, or "".
func (n verNode) scalar() VersionId {
	if n.kind() == verScalar {
		return VersionId(n.v.GetStringBytes())
	}
	return ""
}

// defaultScalar returns the "*" entry's version on a map node when present as a string.
func (n verNode) defaultScalar() (VersionId, bool) {
	if n.kind() != verMap {
		return "", false
	}
	def := wrapVer(n.v.Get(defaultKey))
	if def.kind() != verScalar {
		return "", false
	}
	return def.scalar(), true
}

// defaultVer returns the "*" entry's version on a map node, or "".
func (n verNode) defaultVer() VersionId {
	ver, _ := n.defaultScalar()
	return ver
}

// isSet reports whether n is a set _ver node carrying setBaseKey (".").
func (n verNode) isSet() bool {
	return n.kind() == verMap && wrapVer(n.v.Get(setBaseKey)).kind() == verScalar
}

// setBase returns the baseline "." version on a set _ver node, or "".
func (n verNode) setBase() VersionId {
	if n.kind() != verMap {
		return ""
	}
	return wrapVer(n.v.Get(setBaseKey)).scalar()
}

// child returns the child node at key on a map node, or an empty verNode.
func (n verNode) child(key string) verNode {
	if n.kind() != verMap {
		return verNode{}
	}
	return wrapVer(n.v.Get(key))
}

// max returns the highest version string anywhere at or under n.
func (n verNode) max() VersionId {
	switch n.kind() {
	case verScalar:
		return n.scalar()
	case verMap:
		var best VersionId
		obj, _ := n.v.Object()
		obj.Visit(func(_ []byte, v *anyenc.Value) {
			if c := wrapVer(v).max(); c > best {
				best = c
			}
		})
		return best
	default:
		return ""
	}
}

// get resolves path to the max version under an explicit subtree, or the nearest defaultKey when absent.
func (n verNode) get(path []string) VersionId {
	cur := n
	for _, key := range path {
		switch cur.kind() {
		case verScalar:
			return cur.scalar()
		case verMap:
			if cur.isSet() {
				return cur.max()
			}
			next := cur.child(key)
			if next.kind() != verEmpty {
				cur = next
				continue
			}
			return cur.defaultVer()
		default:
			return ""
		}
	}
	return cur.max()
}

// gate resolves path to either a scalar gate version or an explicit child map requiring per-leaf merge.
func (n verNode) gate(path []string) (VersionId, verNode) {
	cur := n
	for _, key := range path {
		switch cur.kind() {
		case verScalar:
			return cur.scalar(), verNode{}
		case verMap:
			if cur.isSet() {
				return cur.max(), verNode{}
			}
			next := cur.child(key)
			if next.kind() != verEmpty {
				cur = next
				continue
			}
			return cur.defaultVer(), verNode{}
		default:
			return "", verNode{}
		}
	}
	switch cur.kind() {
	case verScalar:
		return cur.scalar(), verNode{}
	case verMap:
		return "", cur
	default:
		return "", verNode{}
	}
}

// descendForWrite returns the map child at key, expanding missing, scalar, or malformed children.
func (n verNode) descendForWrite(arena *anyenc.Arena, key string) verNode {
	ch := n.child(key)
	switch ch.kind() {
	case verMap:
		if ch.isSet() {
			expanded := arena.NewObject()
			if base := ch.setBase(); base != "" {
				expanded.Set(defaultKey, arena.NewString(string(base)))
			}
			n.v.Set(key, expanded)
			return wrapVer(expanded)
		}
		return ch
	case verScalar:
		expanded := arena.NewObject()
		expanded.Set(defaultKey, arena.NewStringBytes(ch.v.GetStringBytes()))
		n.v.Set(key, expanded)
		return wrapVer(expanded)
	case verOther:
		created := arena.NewObject()
		n.v.Set(key, created)
		return wrapVer(created)
	default:
		created := arena.NewObject()
		if def := n.v.Get(defaultKey); wrapVer(def).kind() == verScalar {
			created.Set(defaultKey, def)
		}
		n.v.Set(key, created)
		return wrapVer(created)
	}
}

// collapsible reports whether n has "*" and every entry is a scalar equal to it.
func (n verNode) collapsible() (VersionId, bool) {
	if n.kind() != verMap {
		return "", false
	}
	obj, _ := n.v.Object()
	var common VersionId
	count := 0
	hasDefault := false
	ok := true
	obj.Visit(func(k []byte, v *anyenc.Value) {
		if !ok {
			return
		}
		cv := wrapVer(v)
		if cv.kind() != verScalar {
			ok = false
			return
		}
		s := cv.scalar()
		if count == 0 {
			common = s
		} else if s != common {
			ok = false
			return
		}
		count++
		if string(k) == defaultKey {
			hasDefault = true
		}
	})
	if !ok || count == 0 || !hasDefault {
		return "", false
	}
	return common, true
}

func ensureRootVer(arena *anyenc.Arena, record *anyenc.Value) verNode {
	o := wrapVer(record.Get(VersionsKey))
	if o.kind() != verMap {
		raw := arena.NewObject()
		record.Set(VersionsKey, raw)
		return wrapVer(raw)
	}
	return o
}

// GetRecordVersion returns the version stored in record._ver for path, or "".
func GetRecordVersion(record *anyenc.Value, path ...string) VersionId {
	if record == nil {
		return ""
	}
	return wrapVer(record.Get(VersionsKey)).get(path)
}

// HasExplicitRecordVersion reports whether record._ver carries an explicit entry for path without inheriting from root "*".
func HasExplicitRecordVersion(record *anyenc.Value, path ...string) bool {
	if record == nil || len(path) == 0 {
		return false
	}
	cur := wrapVer(record.Get(VersionsKey))
	for i, key := range path {
		if i > 0 && (cur.kind() == verScalar || cur.isSet()) {
			return cur.max() != ""
		}
		if cur.kind() != verMap || cur.isSet() {
			return false
		}
		cur = cur.child(key)
		if cur.kind() == verEmpty {
			return false
		}
	}
	return cur.max() != ""
}

// getVersion resolves path under node to the max subtree version or nearest defaultKey.
func getVersion(node *anyenc.Value, path []string) VersionId {
	return wrapVer(node).get(path)
}

// maxVersion returns the highest version string anywhere at or under node.
func maxVersion(node *anyenc.Value) VersionId {
	return wrapVer(node).max()
}

// SetRecordVersion writes version to record._ver at path, expanding collapsed ancestors as needed.
func SetRecordVersion(arena *anyenc.Arena, record *anyenc.Value, version VersionId, path ...string) {
	if record == nil {
		return
	}
	setVersion(arena, ensureRootVer(arena, record).raw(), version, path)
}

// setVersion mutates object node in place to record version at path, expanding ancestors as needed.
func setVersion(arena *anyenc.Arena, node *anyenc.Value, version VersionId, path []string) {
	if len(path) == 0 {
		return
	}
	cur := wrapVer(node)
	for len(path) > 1 {
		cur = cur.descendForWrite(arena, path[0])
		path = path[1:]
	}
	cur.v.Set(path[0], arena.NewString(string(version)))
}

// setVersionNodeAt writes node into record._ver at path, expanding collapsed ancestors as needed.
func setVersionNodeAt(arena *anyenc.Arena, record *anyenc.Value, node *anyenc.Value, path []string) {
	if record == nil || len(path) == 0 {
		return
	}
	cur := ensureRootVer(arena, record)
	for len(path) > 1 {
		cur = cur.descendForWrite(arena, path[0])
		path = path[1:]
	}
	cur.v.Set(path[0], node)
}

// gateVersion returns a scalar gate version for path, or ("", subtree) when an explicit map below path requires per-leaf merge.
func gateVersion(record *anyenc.Value, path []string) (VersionId, *anyenc.Value) {
	if record == nil {
		return "", nil
	}
	ver, sub := wrapVer(record.Get(VersionsKey)).gate(path)
	return ver, sub.raw()
}

// IsCollapsible reports whether node is a _ver map reducible to a single string version without changing lookups.
func IsCollapsible(node *anyenc.Value) (VersionId, bool) {
	return wrapVer(node).collapsible()
}

// compactVersions applies lossless bottom-up compaction to rec._ver (skipping tombstones), preserving _ver.id, the root map, and the set of referenced version IDs.
func compactVersions(rec *anyenc.Value) {
	if rec == nil || rec.Get(DeletedAtField) != nil {
		return
	}
	v := wrapVer(rec.Get(VersionsKey))
	if v.kind() != verMap {
		return
	}
	compactSubtree(v, true)
}

// compactSubtree collapses uniform inner maps and drops entries equal to node's "*" bottom-up.
func compactSubtree(node verNode, isRoot bool) {
	if node.isSet() {
		return
	}
	obj, _ := node.v.Object()
	obj.Visit(func(k []byte, v *anyenc.Value) {
		cv := wrapVer(v)
		if cv.kind() != verMap {
			return
		}
		if cv.isSet() {
			if cobj, _ := cv.v.Object(); cobj.Len() == 1 && cv.setBase() != "" {
				node.v.Set(string(k), cv.v.Get(setBaseKey))
			}
			return
		}
		compactSubtree(cv, false)
		if _, ok := cv.collapsible(); ok {
			node.v.Set(string(k), cv.v.Get(defaultKey))
		}
	})
	def := wrapVer(node.v.Get(defaultKey))
	if def.kind() != verScalar {
		return
	}
	defVer := def.v.GetStringBytes()
	var redundant []string
	obj, _ = node.v.Object()
	obj.Visit(func(k []byte, v *anyenc.Value) {
		if string(k) == defaultKey || (isRoot && string(k) == IdField) {
			return
		}
		if wrapVer(v).kind() == verScalar && bytes.Equal(v.GetStringBytes(), defVer) {
			redundant = append(redundant, string(k))
		}
	})
	for _, k := range redundant {
		node.v.Del(k)
	}
}
