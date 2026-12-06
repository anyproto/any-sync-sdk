package crdt

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/anyproto/any-store/v2/anyenc"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

// setBaseKey holds the baseline $set/$unset VersionId inside a set _ver node.
// User path segments cannot contain '.' (validatePath), so "." unambiguously marks set _ver maps.
const setBaseKey = "."

// ErrInvalidSetElement is returned when a set element cannot be canonicalized (NaN, duplicate object keys, or unknown anyenc tag).
var ErrInvalidSetElement = errors.New("crdt: invalid set element")

// SetPathRelation classifies a field path relative to declared array/set fields.
type SetPathRelation uint8

const (
	SetPathNone SetPathRelation = iota
	SetPathSelf
	SetPathBelow
	SetPathAbove
)

// SetPathResolver is implemented by handlers with dynamic per-key schemas (such as SystemPropertiesHandler)
// to report declared array/set paths across all write routes.
type SetPathResolver interface {
	ClassifySetPath(path []string) SetPathRelation
	ValidateAncestorSetPayload(path []string, obj *anyenc.Value) error
}

// ValidateSetElement checks that v can be canonically encoded and hashed as a set element.
func ValidateSetElement(v *anyenc.Value) error {
	var stack [128]byte
	_, err := appendCanon(stack[:0], v)
	return err
}

// ValidateSetArray checks that v is an array whose elements all pass ValidateSetElement.
func ValidateSetArray(v *anyenc.Value) error {
	if v == nil || v.Type() != anyenc.TypeArray {
		return fmt.Errorf("%w: set payload must be an array", ErrInvalidSetElement)
	}
	items, _ := v.Array()
	for i, it := range items {
		if err := ValidateSetElement(it); err != nil {
			return fmt.Errorf("[%d]: %w", i, err)
		}
	}
	return nil
}

// elemHash returns the 14-char unpadded base64url encoding of SHA-256(canon(v))[:10] (80 bits).
func elemHash(v *anyenc.Value) (string, error) {
	var stack [128]byte
	buf, err := appendCanon(stack[:0], v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(buf)
	var enc [14]byte
	base64.RawURLEncoding.Encode(enc[:], sum[:10])
	return string(enc[:]), nil
}

type canonKV struct {
	key []byte
	val *anyenc.Value
}

const (
	canonTagNull byte = iota + 1
	canonTagFalse
	canonTagTrue
	canonTagString
	canonTagNumber
	canonTagBinary
	canonTagObjectID
	canonTagDateTime
	canonTagVectorF32
	canonTagArray
	canonTagObject
)

func appendCanon(dst []byte, v *anyenc.Value) (out []byte, err error) {
	if v == nil {
		return nil, fmt.Errorf("%w: nil value", ErrInvalidSetElement)
	}
	switch v.Type() {
	case anyenc.TypeNull:
		return append(dst, canonTagNull), nil
	case anyenc.TypeFalse:
		return append(dst, canonTagFalse), nil
	case anyenc.TypeTrue:
		return append(dst, canonTagTrue), nil
	case anyenc.TypeString:
		s := v.GetStringBytes()
		dst = append(dst, canonTagString)
		dst = binary.BigEndian.AppendUint64(dst, uint64(len(s)))
		return append(dst, s...), nil
	case anyenc.TypeNumber:
		f := v.GetFloat64()
		if math.IsNaN(f) {
			return nil, fmt.Errorf("%w: NaN number is not allowed", ErrInvalidSetElement)
		}
		if f == 0 {
			f = 0 // normalize -0.0 to +0.0
		}
		dst = append(dst, canonTagNumber)
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(f)), nil
	case anyenc.TypeBinary:
		b := v.GetBytes()
		dst = append(dst, canonTagBinary)
		dst = binary.BigEndian.AppendUint64(dst, uint64(len(b)))
		return append(dst, b...), nil
	case anyenc.TypeObjectID:
		id, err := v.ObjectID()
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidSetElement, err)
		}
		dst = append(dst, canonTagObjectID)
		return append(dst, id[:]...), nil
	case anyenc.TypeDateTime:
		ms, err := v.DateTimeMillis()
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidSetElement, err)
		}
		dst = append(dst, canonTagDateTime)
		return binary.BigEndian.AppendUint64(dst, uint64(ms)), nil
	case anyenc.TypeVectorF32:
		raw := v.VectorBytes()
		if len(raw)%4 != 0 {
			return nil, fmt.Errorf("%w: malformed vectorF32 byte length %d", ErrInvalidSetElement, len(raw))
		}
		dst = append(dst, canonTagVectorF32)
		dst = binary.BigEndian.AppendUint64(dst, uint64(len(raw)/4))
		for i := 0; i < len(raw); i += 4 {
			f := math.Float32frombits(binary.LittleEndian.Uint32(raw[i:]))
			if math.IsNaN(float64(f)) {
				return nil, fmt.Errorf("%w: NaN in vectorF32 is not allowed", ErrInvalidSetElement)
			}
			if f == 0 {
				f = 0
			}
			dst = binary.BigEndian.AppendUint32(dst, math.Float32bits(f))
		}
		return dst, nil
	case anyenc.TypeArray:
		items, _ := v.Array()
		dst = append(dst, canonTagArray)
		dst = binary.BigEndian.AppendUint64(dst, uint64(len(items)))
		var err error
		for i, it := range items {
			dst, err = appendCanon(dst, it)
			if err != nil {
				return nil, fmt.Errorf("[%d]: %w", i, err)
			}
		}
		return dst, nil
	case anyenc.TypeObject:
		kvs, ok := sortedObjectEntries(v)
		if !ok {
			return nil, fmt.Errorf("%w: duplicate object key", ErrInvalidSetElement)
		}
		dst = append(dst, canonTagObject)
		dst = binary.BigEndian.AppendUint64(dst, uint64(len(kvs)))
		var err error
		for _, kv := range kvs {
			dst = binary.BigEndian.AppendUint64(dst, uint64(len(kv.key)))
			dst = append(dst, kv.key...)
			dst, err = appendCanon(dst, kv.val)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", string(kv.key), err)
			}
		}
		return dst, nil
	default:
		return nil, fmt.Errorf("%w: unsupported anyenc type %d", ErrInvalidSetElement, v.Type())
	}
}

func sortedObjectEntries(v *anyenc.Value) ([]canonKV, bool) {
	obj, err := v.Object()
	if err != nil {
		return nil, false
	}
	n := obj.Len()
	if n == 0 {
		return nil, true
	}
	kvs := make([]canonKV, 0, n)
	obj.Visit(func(k []byte, val *anyenc.Value) {
		kvs = append(kvs, canonKV{key: k, val: val})
	})
	slices.SortFunc(kvs, func(a, b canonKV) int {
		return bytes.Compare(a.key, b.key)
	})
	for i := 1; i < len(kvs); i++ {
		if bytes.Equal(kvs[i-1].key, kvs[i].key) {
			return nil, false
		}
	}
	return kvs, true
}

// canonEqual reports whether a and b are valid values in the same canonical equivalence class.
func canonEqual(a, b *anyenc.Value) (eq bool) {
	if a == nil || b == nil || a.Type() != b.Type() {
		return false
	}
	switch a.Type() {
	case anyenc.TypeNull, anyenc.TypeFalse, anyenc.TypeTrue:
		return true
	case anyenc.TypeString:
		return bytes.Equal(a.GetStringBytes(), b.GetStringBytes())
	case anyenc.TypeNumber:
		fa, fb := a.GetFloat64(), b.GetFloat64()
		if math.IsNaN(fa) || math.IsNaN(fb) {
			return false
		}
		return fa == fb
	case anyenc.TypeBinary:
		return bytes.Equal(a.GetBytes(), b.GetBytes())
	case anyenc.TypeObjectID:
		ai, errA := a.ObjectID()
		bi, errB := b.ObjectID()
		return errA == nil && errB == nil && ai == bi
	case anyenc.TypeDateTime:
		am, errA := a.DateTimeMillis()
		bm, errB := b.DateTimeMillis()
		return errA == nil && errB == nil && am == bm
	case anyenc.TypeVectorF32:
		ra, rb := a.VectorBytes(), b.VectorBytes()
		if len(ra) != len(rb) || len(ra)%4 != 0 {
			return false
		}
		for i := 0; i < len(ra); i += 4 {
			fa := math.Float32frombits(binary.LittleEndian.Uint32(ra[i:]))
			fb := math.Float32frombits(binary.LittleEndian.Uint32(rb[i:]))
			if math.IsNaN(float64(fa)) || math.IsNaN(float64(fb)) || fa != fb {
				return false
			}
		}
		return true
	case anyenc.TypeArray:
		ia, _ := a.Array()
		ib, _ := b.Array()
		if len(ia) != len(ib) {
			return false
		}
		for i := range ia {
			if !canonEqual(ia[i], ib[i]) {
				return false
			}
		}
		return true
	case anyenc.TypeObject:
		ka, okA := sortedObjectEntries(a)
		if !okA {
			return false
		}
		kb, okB := sortedObjectEntries(b)
		if !okB || len(ka) != len(kb) {
			return false
		}
		for i := range ka {
			if !bytes.Equal(ka[i].key, kb[i].key) || !canonEqual(ka[i].val, kb[i].val) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// setPathRules resolves declared array/set paths for one dataset.
type setPathRules struct {
	ds              schema.Dataset
	enforceAdditive bool
	hasArrays       bool
	resolver        SetPathResolver
}

func newSetPathRules(ds schema.Dataset, handler Handler, enforceAdditive bool) setPathRules {
	r := setPathRules{
		ds:              ds,
		enforceAdditive: enforceAdditive,
		hasArrays:       datasetHasArrayShape(ds, enforceAdditive),
	}
	if res, ok := handler.(SetPathResolver); ok {
		r.resolver = res
	}
	return r
}

func (r setPathRules) active() bool {
	return r.hasArrays || r.resolver != nil
}

func datasetHasArrayShape(ds schema.Dataset, enforceAdditive bool) bool {
	for i := range ds.Fields {
		f := &ds.Fields[i]
		if !enforceAdditive && ds.Dynamic && f.Additive {
			continue
		}
		if schemaContainsArray(f.Schema) {
			return true
		}
	}
	return false
}

func schemaContainsArray(s *schema.Schema) bool {
	if s == nil {
		return false
	}
	if s.Kind == schema.KindArray {
		return true
	}
	if s.Kind == schema.KindObject {
		for _, sub := range s.Properties {
			if schemaContainsArray(sub) {
				return true
			}
		}
	}
	return false
}

func (r setPathRules) fieldSchema(head string) *schema.Schema {
	if !r.hasArrays {
		return nil
	}
	for i := range r.ds.Fields {
		f := &r.ds.Fields[i]
		if f.Id != head {
			continue
		}
		if !r.enforceAdditive && r.ds.Dynamic && f.Additive {
			return nil
		}
		return f.Schema
	}
	return nil
}

func (r setPathRules) classify(path []string) SetPathRelation {
	if len(path) == 0 || !r.active() {
		return SetPathNone
	}
	if s := r.fieldSchema(path[0]); s != nil {
		for i := 1; i < len(path); i++ {
			if s.Kind == schema.KindArray {
				return SetPathBelow
			}
			if s.Kind != schema.KindObject || s.Properties == nil {
				return SetPathNone
			}
			next, ok := s.Properties[path[i]]
			if !ok || next == nil {
				return SetPathNone
			}
			s = next
		}
		if s.Kind == schema.KindArray {
			return SetPathSelf
		}
		if schemaContainsArray(s) {
			return SetPathAbove
		}
		return SetPathNone
	}
	if r.resolver != nil {
		return r.resolver.ClassifySetPath(path)
	}
	return SetPathNone
}

func (r setPathRules) isSet(path []string) bool {
	return r.classify(path) == SetPathSelf
}

func (r setPathRules) validatePathOp(opType OpType, path []string, payload *anyenc.Value) (err error) {
	if !r.active() || opType == OpDelete {
		return nil
	}
	switch r.classify(path) {
	case SetPathSelf:
		switch opType {
		case OpUnset:
			return nil
		case OpSet:
			if err := ValidateSetArray(payload); err != nil {
				return fmt.Errorf("%w: field %q: %w", ErrValidation, strings.Join(path, "."), err)
			}
			return nil
		case OpAddToSet, OpPull:
			if err := ValidateSetElement(payload); err != nil {
				return fmt.Errorf("%w: field %q: %w", ErrValidation, strings.Join(path, "."), err)
			}
			return nil
		default:
			return fmt.Errorf("%w: field %q: %s on a declared array field", ErrValidation, strings.Join(path, "."), opType)
		}
	case SetPathBelow:
		return fmt.Errorf("%w: field %q: path descends below a declared array field", ErrValidation, strings.Join(path, "."))
	case SetPathAbove:
		switch opType {
		case OpUnset:
			return nil
		case OpSet:
			if payload == nil || payload.Type() != anyenc.TypeObject {
				return fmt.Errorf("%w: field %q: ancestor of declared array field requires an object payload", ErrValidation, strings.Join(path, "."))
			}
			return r.validateAncestorObject(path, payload)
		default:
			return fmt.Errorf("%w: field %q: %s on an object containing a declared array field", ErrValidation, strings.Join(path, "."), opType)
		}
	default:
		return nil
	}
}

func (r setPathRules) filterValidOp(allocArena func() *anyenc.Arena, op Op) (filtered Op, ok bool) {
	if !r.active() || op.Type == OpDelete {
		return op, true
	}
	isMultiField := (op.Type == OpSet || op.Type == OpUnset) && len(op.Path) == 0 &&
		op.Payload != nil && op.Payload.Type() == anyenc.TypeObject
	if !isMultiField {
		return op, r.validatePathOp(op.Type, op.Path, op.Payload) == nil
	}
	obj, _ := op.Payload.Object()
	var badKeys []string
	obj.Visit(func(k []byte, v *anyenc.Value) {
		key := string(k)
		if r.validatePathOp(op.Type, strings.Split(key, "."), v) != nil {
			badKeys = append(badKeys, key)
		}
	})
	if len(badKeys) == 0 {
		return op, true
	}
	if len(badKeys) == obj.Len() {
		return Op{}, false
	}
	kept := allocArena().NewObject()
	obj.Visit(func(k []byte, v *anyenc.Value) {
		key := string(k)
		if !slices.Contains(badKeys, key) {
			kept.Set(key, v)
		}
	})
	return Op{Type: op.Type, Payload: kept}, true
}

func (r setPathRules) validateAncestorObject(path []string, payload *anyenc.Value) error {
	if s := r.fieldSchema(path[0]); s != nil {
		for i := 1; i < len(path); i++ {
			if s == nil || s.Kind != schema.KindObject || s.Properties == nil {
				return nil
			}
			s = s.Properties[path[i]]
		}
		return validateSchemaArraysInValue(s, strings.Join(path, "."), payload)
	}
	if r.resolver != nil {
		if err := r.resolver.ValidateAncestorSetPayload(path, payload); err != nil {
			return fmt.Errorf("%w: %w", ErrValidation, err)
		}
	}
	return nil
}

func validateSchemaArraysInValue(s *schema.Schema, prefix string, v *anyenc.Value) (err error) {
	if s == nil || v == nil {
		return nil
	}
	switch s.Kind {
	case schema.KindArray:
		if err := ValidateSetArray(v); err != nil {
			return fmt.Errorf("%w: field %q: %w", ErrValidation, prefix, err)
		}
	case schema.KindObject:
		if v.Type() != anyenc.TypeObject {
			if schemaContainsArray(s) {
				return fmt.Errorf("%w: field %q: ancestor of declared array field requires an object payload", ErrValidation, prefix)
			}
			return nil
		}
		if s.Properties == nil {
			return nil
		}
		obj, _ := v.Object()
		var firstErr error
		obj.Visit(func(k []byte, child *anyenc.Value) {
			if firstErr != nil {
				return
			}
			sub, ok := s.Properties[string(k)]
			if !ok || !schemaContainsArray(sub) {
				return
			}
			p := string(k)
			if prefix != "" {
				p = prefix + "." + p
			}
			firstErr = validateSchemaArraysInValue(sub, p, child)
		})
		return firstErr
	}
	return nil
}

// setEntryVersions resolves the pre-change baseline version and element version for path under preVer.
func setEntryVersions(preVer *anyenc.Value, path []string, elemKey string) (base, elemVer VersionId) {
	if preVer == nil {
		return "", ""
	}
	gate, sub := wrapVer(preVer).gate(path)
	if sub.kind() != verMap {
		return gate, gate
	}
	if !sub.isSet() {
		m := sub.max()
		return m, m
	}
	base = sub.setBase()
	if elemKey != "" {
		if ev := sub.child(elemKey); ev.kind() == verScalar {
			return base, ev.scalar()
		}
	}
	return base, base
}

type setVerElem struct {
	val *anyenc.Value
	ver VersionId
}

type setMergeIn struct {
	oldVal *anyenc.Value
	curVer verNode
	preVer *anyenc.Value
	newVal *anyenc.Value
	path   []string
	ver    VersionId
}

// mergeSetAt applies a whole-field $set (newVal != nil) or $unset (newVal == nil) at in.ver to a declared set field.
func mergeSetAt(arena *anyenc.Arena, in setMergeIn) (mergedVal, mergedVer *anyenc.Value, changed bool) {
	entryBase, _ := setEntryVersions(in.preVer, in.path, "")
	if entryBase >= in.ver {
		return in.oldVal, in.curVer.raw(), false
	}
	if in.newVal != nil && in.newVal.Type() != anyenc.TypeArray {
		return in.oldVal, in.curVer.raw(), false
	}

	var survEm map[string]VersionId
	if in.curVer.isSet() {
		obj, _ := in.curVer.v.Object()
		obj.Visit(func(kb []byte, ev *anyenc.Value) {
			k := string(kb)
			if k == setBaseKey {
				return
			}
			if sv := wrapVer(ev).scalar(); sv > in.ver {
				if survEm == nil {
					survEm = make(map[string]VersionId)
				}
				survEm[k] = sv
			}
		})
	}

	if len(survEm) == 0 {
		verStr := arena.NewString(string(in.ver))
		if in.newVal == nil {
			return nil, verStr, true
		}
		return cloneInto(arena, in.newVal), verStr, true
	}

	var combined []setVerElem
	if in.newVal != nil {
		inItems, _ := in.newVal.Array()
		combined = make([]setVerElem, 0, len(inItems)+len(survEm))
		for _, it := range inItems {
			h, err := elemHash(it)
			if err != nil {
				return in.oldVal, in.curVer.raw(), false
			}
			if _, survived := survEm[h]; !survived {
				combined = append(combined, setVerElem{val: cloneInto(arena, it), ver: in.ver})
			}
		}
	}
	if in.oldVal != nil && in.oldVal.Type() == anyenc.TypeArray {
		oldItems, _ := in.oldVal.Array()
		for _, it := range oldItems {
			h, err := elemHash(it)
			if err != nil {
				continue
			}
			if sv, survived := survEm[h]; survived {
				combined = append(combined, setVerElem{val: cloneInto(arena, it), ver: sv})
			}
		}
	}

	slices.SortStableFunc(combined, func(a, b setVerElem) int {
		return cmp.Compare(a.ver, b.ver)
	})
	outArr := arena.NewArray()
	for i, e := range combined {
		outArr.SetArrayItem(i, e.val)
	}
	return outArr, buildSetVerNode(arena, in.ver, survEm), true
}

func applySetReplace(ac *applyCtx, path []string, newArr *anyenc.Value) bool {
	_, rawSub := gateVersion(ac.rec, path)
	merged, mergedVer, changed := mergeSetAt(ac.arena, setMergeIn{
		oldVal: ac.rec.Get(path...),
		curVer: wrapVer(rawSub),
		preVer: ac.preVerFor(path),
		newVal: newArr,
		path:   path,
		ver:    ac.ch.VersionId,
	})
	if !changed {
		return false
	}
	if merged == nil {
		unsetNested(ac.arena, ac.rec, path)
	} else {
		setNested(ac.arena, ac.rec, path, merged)
	}
	setVersionNodeAt(ac.arena, ac.rec, mergedVer, path)
	return true
}

func applySetElemOp(ac *applyCtx, path []string, elem *anyenc.Value, isAdd bool) (changed bool) {
	if len(path) == 0 || elem == nil {
		return false
	}
	h, err := elemHash(elem)
	if err != nil {
		return false
	}
	v := ac.ch.VersionId
	entryBase, entryElem := setEntryVersions(ac.preVerFor(path), path, h)
	if entryBase >= v || entryElem >= v {
		return false
	}
	curVal := ac.rec.Get(path...)
	if curVal != nil && curVal.Type() != anyenc.TypeArray {
		return false
	}

	curGate, rawSub := gateVersion(ac.rec, path)
	curSub := wrapVer(rawSub)
	stIsSet := curSub.isSet()
	stBase := curGate
	maxVer := curGate
	var (
		setObj      *anyenc.Object
		sortedClean = true
	)
	if stIsSet {
		stBase = curSub.setBase()
		maxVer = stBase
		setObj, _ = curSub.v.Object()
		var prevElem string
		setObj.Visit(func(kb []byte, ev *anyenc.Value) {
			k := string(kb)
			if k == setBaseKey {
				return
			}
			if !isCleanSetKey(k) || (prevElem != "" && k <= prevElem) {
				sortedClean = false
			}
			prevElem = k
			if sv := wrapVer(ev).scalar(); sv > maxVer {
				maxVer = sv
			}
		})
	} else if curSub.kind() == verMap {
		stBase = curSub.max()
		maxVer = stBase
	}

	var curItems []*anyenc.Value
	if curVal != nil {
		curItems, _ = curVal.Array()
	}
	rawItems := make([]*anyenc.Value, 0, len(curItems)+1)
	for _, it := range curItems {
		if !canonEqual(it, elem) {
			rawItems = append(rawItems, it)
		}
	}
	if isAdd {
		rawItems = append(rawItems, cloneInto(ac.arena, elem))
	}

	if stBase == v && !stIsSet {
		outArr := ac.arena.NewArray()
		for i, it := range rawItems {
			outArr.SetArrayItem(i, it)
		}
		setNested(ac.arena, ac.rec, path, outArr)
		SetRecordVersion(ac.arena, ac.rec, v, path...)
		return true
	}

	outArr := ac.arena.NewArray()
	if !isAdd || v >= maxVer {
		// In-order $addToSet (v >= every existing version) and $pull keep rawItems sorted without re-hashing.
		for i, it := range rawItems {
			outArr.SetArrayItem(i, it)
		}
		setNested(ac.arena, ac.rec, path, outArr)
		if stIsSet && sortedClean {
			setVersionNodeAt(ac.arena, ac.rec, mergeSortedSetVerNode(setObj, stBase, h, v), path)
			return true
		}
		var baseEm map[string]VersionId
		if stIsSet {
			baseEm = extractSetElemVersions(setObj)
		} else {
			baseEm = make(map[string]VersionId, 1)
		}
		if stBase != v {
			baseEm[h] = v
		}
		setVersionNodeAt(ac.arena, ac.rec, buildSetVerNode(ac.arena, stBase, baseEm), path)
		return true
	}

	var baseEm map[string]VersionId
	if stIsSet {
		baseEm = extractSetElemVersions(setObj)
	} else {
		baseEm = make(map[string]VersionId, 1)
	}
	if stBase != v {
		baseEm[h] = v
	}
	tagged := make([]setVerElem, len(rawItems))
	for i, it := range rawItems {
		ver := stBase
		if isAdd && i == len(rawItems)-1 {
			if ev, ok := baseEm[h]; ok {
				ver = ev
			}
		} else if ih, herr := elemHash(it); herr == nil {
			if ev, ok := baseEm[ih]; ok {
				ver = ev
			}
		}
		tagged[i] = setVerElem{val: it, ver: ver}
	}
	slices.SortStableFunc(tagged, func(a, b setVerElem) int {
		return cmp.Compare(a.ver, b.ver)
	})
	for i, e := range tagged {
		outArr.SetArrayItem(i, e.val)
	}

	setNested(ac.arena, ac.rec, path, outArr)
	setVersionNodeAt(ac.arena, ac.rec, buildSetVerNode(ac.arena, stBase, baseEm), path)
	return true
}

func extractSetElemVersions(obj *anyenc.Object) map[string]VersionId {
	em := make(map[string]VersionId, obj.Len())
	obj.Visit(func(kb []byte, ev *anyenc.Value) {
		k := string(kb)
		if k != setBaseKey {
			em[k] = wrapVer(ev).scalar()
		}
	})
	return em
}

func isCleanSetKey(k string) bool {
	if len(k) == 0 || len(k) > 32 || k[0] == anyenc.EOS || k[0] == ^anyenc.EOS {
		return false
	}
	for i := 0; i < len(k); i++ {
		if k[i] == anyenc.EOS {
			return false
		}
	}
	return true
}

func appendSetVerEntry(dst []byte, k string, ver VersionId) []byte {
	dst = append(dst, k...)
	dst = append(dst, anyenc.EOS)
	return anyenc.AppendAnyValue(dst, string(ver))
}

// mergeSortedSetVerNode builds a set _ver object in O(K) by merging (h, v) into an already-sorted set object.
func mergeSortedSetVerNode(obj *anyenc.Object, base VersionId, h string, v VersionId) *anyenc.Value {
	includeH := base != v
	buf := make([]byte, 0, (obj.Len()+2)*28)
	buf = append(buf, byte(anyenc.TypeObject))
	buf = appendSetVerEntry(buf, setBaseKey, base)
	inserted := !includeH
	obj.Visit(func(kb []byte, ev *anyenc.Value) {
		k := string(kb)
		if k == setBaseKey {
			return
		}
		if !inserted && k >= h {
			buf = appendSetVerEntry(buf, h, v)
			inserted = true
			if k == h {
				return
			}
		}
		buf = append(buf, kb...)
		buf = append(buf, anyenc.EOS)
		buf = ev.MarshalTo(buf)
	})
	if !inserted {
		buf = appendSetVerEntry(buf, h, v)
	}
	buf = append(buf, anyenc.EOS)
	return anyenc.MustParse(buf)
}

// buildSetVerNode encodes base ("." first) and sorted element versions into an anyenc object in O(K).
func buildSetVerNode(arena *anyenc.Arena, base VersionId, em map[string]VersionId) *anyenc.Value {
	keys := make([]string, 0, len(em))
	allClean := true
	for k := range em {
		keys = append(keys, k)
		if !isCleanSetKey(k) {
			allClean = false
		}
	}
	slices.Sort(keys)
	if !allClean {
		node := arena.NewObject()
		node.Set(setBaseKey, arena.NewString(string(base)))
		for _, k := range keys {
			node.Set(k, arena.NewString(string(em[k])))
		}
		return node
	}
	buf := make([]byte, 0, (len(keys)+2)*28)
	buf = append(buf, byte(anyenc.TypeObject))
	buf = appendSetVerEntry(buf, setBaseKey, base)
	for _, k := range keys {
		buf = appendSetVerEntry(buf, k, em[k])
	}
	buf = append(buf, anyenc.EOS)
	return anyenc.MustParse(buf)
}
