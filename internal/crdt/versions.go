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
)

type verNode struct {
	v *anyenc.Value
}

func wrapVer(v *anyenc.Value) verNode { return verNode{v: v} }

func (n verNode) raw() *anyenc.Value { return n.v }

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
		return verEmpty
	}
}

func (n verNode) scalar() VersionId {
	if n.kind() == verScalar {
		return VersionId(n.v.GetStringBytes())
	}
	return ""
}

func (n verNode) defaultVer() VersionId {
	if n.kind() != verMap {
		return ""
	}
	return wrapVer(n.v.Get(defaultKey)).scalar()
}

func (n verNode) child(key string) verNode {
	if n.kind() != verMap {
		return verNode{}
	}
	return wrapVer(n.v.Get(key))
}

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

func (n verNode) get(path []string) VersionId {
	cur := n
	for _, key := range path {
		switch cur.kind() {
		case verScalar:
			return cur.scalar()
		case verMap:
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

func (n verNode) gate(path []string) (VersionId, verNode) {
	cur := n
	for _, key := range path {
		switch cur.kind() {
		case verScalar:
			return cur.scalar(), verNode{}
		case verMap:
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

// descendForWrite returns the map child at key, expanding missing or scalar children while propagating defaultKey.
func (n verNode) descendForWrite(arena *anyenc.Arena, key string) verNode {
	ch := n.child(key)
	switch ch.kind() {
	case verMap:
		return ch
	case verScalar:
		expanded := arena.NewObject()
		expanded.Set(defaultKey, arena.NewStringBytes(ch.v.GetStringBytes()))
		n.v.Set(key, expanded)
		return wrapVer(expanded)
	default:
		created := arena.NewObject()
		if def := n.v.Get(defaultKey); wrapVer(def).kind() == verScalar {
			created.Set(defaultKey, def)
		}
		n.v.Set(key, created)
		return wrapVer(created)
	}
}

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

func getVersion(node *anyenc.Value, path []string) VersionId {
	return wrapVer(node).get(path)
}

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

func compactVersions(_ *anyenc.Arena, rec *anyenc.Value) {
	if rec == nil || rec.Get(DeletedAtField) != nil {
		return
	}
	v := wrapVer(rec.Get(VersionsKey))
	if v.kind() != verMap {
		return
	}
	compactSubtree(v, true)
}

func compactSubtree(node verNode, isRoot bool) {
	obj, _ := node.v.Object()
	obj.Visit(func(k []byte, v *anyenc.Value) {
		cv := wrapVer(v)
		if cv.kind() != verMap {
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
