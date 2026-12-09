// Package object owns the change-payload wire codec, the per-space
// VersionId allocator, and the binder that ties one any-sync ObjectTree
// to one crdt.Controller. See doc.go for the broader role.
package object

import (
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
)

// Wire format for the bytes that go inside any-sync's
// objecttree.Change.Data. anyenc-encoded object with short keys to keep
// the on-wire payload small. Path/Type strings dominate; arenas
// are pooled by the caller (Codec).
//
// Structure:
//
//	{
//	  p?:  <protoVersion>,    // int >= 2 (omitted when 1)
//	  d:   <dataset>,         // string
//	  fv?: <formatVersion>,   // int >= 2 (omitted when 1)
//	  v?:  <schemaRefs>,      // optional "<typeId>:<shortId>[;...]"
//	  t?:  [<traceIds...>],   // optional []string
//	  r:   [<record...>],     // []record
//	}
//	record: { i?:id, u?:upsert, o:[op...] }
//	op:     { t:opType, p?:[path...], v?:payload }
//
// VersionId, ChangeId, AddSeq, ObjectId, SpaceId, Timestamp travel on
// the any-sync envelope and are NOT part of this payload.
//
// Encoded via anyenc MarshalCompressed: payloads above CompressMinSize
// land as S2-compressed objects (TypeCompressedObjectS2 marker byte);
// smaller ones fall back to plain MarshalTo. Decode goes through
// anyenc.Parser which transparently handles both.
const (
	keyProtoVersion  = "p"
	keyDataset       = "d"
	keyFormatVersion = "fv"
	keyDataVersion   = "v"
	keyTraceIds      = "t"
	keyRecords       = "r"

	keyRecordId     = "i"
	keyRecordUpsert = "u"
	keyRecordOps    = "o"

	keyOpType    = "t"
	keyOpPath    = "p"
	keyOpPayload = "v"
)

// ErrEmptyPayload is returned by Decode when the wire bytes are empty
// or the parsed top-level value is not an object.
var ErrEmptyPayload = errors.New("object: empty or non-object change payload")

// ErrNonCRDTPayload is returned by Decode when the wire bytes carry a valid
// non-CRDT any-sync payload (e.g. a settings-tree SettingsData record).
var ErrNonCRDTPayload = errors.New("object: non-CRDT change payload")

// Codec encodes/decodes the change payload. Pools its own arena and
// parser — both are cheap to reuse across many writes.
//
// Not safe for concurrent use; the apply path is single-threaded per
// object and writes go through a per-object lock anyway.
type Codec struct {
	arena  anyenc.Arena
	parser anyenc.Parser
	// scratch is the reusable intermediate buffer threaded through
	// MarshalCompressed across Encode calls — holds the uncompressed
	// marshal so the next call can reuse the allocation.
	scratch []byte
}

const maxPooledCodecRawLen = 32 << 10

var codecPool = sync.Pool{
	New: func() any { return NewCodec() },
}

// NewCodec returns a fresh codec.
func NewCodec() *Codec { return &Codec{} }

// AcquireCodec borrows a reusable Codec from the package pool.
func AcquireCodec() *Codec {
	return codecPool.Get().(*Codec)
}

// ReleaseCodec returns c to the package pool when rawLen is within the pooled size cap.
func ReleaseCodec(c *Codec, rawLen int) {
	if c == nil || rawLen > maxPooledCodecRawLen || cap(c.scratch) > maxPooledCodecRawLen {
		return
	}
	codecPool.Put(c)
}

// Encode serialises the caller-supplied portion of a Change into
// wire bytes. Reuses the codec's arena across calls.
//
// The CRDT envelope fields (VersionId, ChangeId, AddSeq, ObjectId,
// SpaceId, Timestamp) are NOT encoded — they're carried by any-sync's
// outer Change struct.
func (c *Codec) Encode(ch *crdt.Change) ([]byte, error) {
	c.arena.Reset()
	a := &c.arena

	root := a.NewObject()
	if ch.ProtoVersion >= 2 {
		root.Set(keyProtoVersion, a.NewNumberInt(ch.ProtoVersion))
	}
	if ch.Dataset != "" {
		root.Set(keyDataset, a.NewString(ch.Dataset))
	}
	if ch.FormatVersion >= 2 {
		root.Set(keyFormatVersion, a.NewNumberInt(ch.FormatVersion))
	}
	if ch.DataVersion != "" {
		root.Set(keyDataVersion, a.NewString(ch.DataVersion))
	}
	if len(ch.TraceIds) > 0 {
		traces := a.NewArray()
		for i, t := range ch.TraceIds {
			traces.SetArrayItem(i, a.NewString(t))
		}
		root.Set(keyTraceIds, traces)
	}
	recs := a.NewArray()
	for i := range ch.Records {
		recs.SetArrayItem(i, encodeRecord(a, &ch.Records[i]))
	}
	root.Set(keyRecords, recs)

	var out []byte
	out, c.scratch = root.MarshalCompressed(nil, c.scratch)
	return out, nil
}

func encodeRecord(a *anyenc.Arena, rec *crdt.RecordChange) *anyenc.Value {
	obj := a.NewObject()
	if rec.Id != "" {
		obj.Set(keyRecordId, a.NewString(rec.Id))
	}
	if rec.Upsert {
		obj.Set(keyRecordUpsert, a.NewTrue())
	}
	ops := a.NewArray()
	for i := range rec.Ops {
		ops.SetArrayItem(i, encodeOp(a, &rec.Ops[i]))
	}
	obj.Set(keyRecordOps, ops)
	return obj
}

func encodeOp(a *anyenc.Arena, op *crdt.Op) *anyenc.Value {
	obj := a.NewObject()
	obj.Set(keyOpType, a.NewString(string(op.Type)))
	if len(op.Path) > 0 {
		path := a.NewArray()
		for i, seg := range op.Path {
			path.SetArrayItem(i, a.NewString(seg))
		}
		obj.Set(keyOpPath, path)
	}
	if op.Payload != nil {
		// Cross-arena Set is fine here — Op.Payload may live on the
		// caller's arena, but we only need it valid during MarshalTo
		// (Encode marshals before returning, so the caller's arena
		// won't have been reset yet).
		obj.Set(keyOpPayload, op.Payload)
	}
	return obj
}

func decodeWireVersion(root *anyenc.Value, key string) (ver int, err error) {
	v := root.Get(key)
	if v == nil {
		return 1, nil
	}
	if v.Type() != anyenc.TypeNumber {
		return 0, fmt.Errorf("%w: non-numeric wire %s", crdt.ErrInvalidChange, key)
	}
	f := v.GetFloat64()
	if !(f >= 2 && f <= math.MaxInt32 && float64(int32(f)) == f) {
		return 0, fmt.Errorf("%w: invalid wire %s", crdt.ErrInvalidChange, key)
	}
	return int(int32(f)), nil
}

// Decode parses wire bytes into the caller-portion of a crdt.Change.
// The returned Change has ProtoVersion, FormatVersion, OriginalFormatVersion,
// Dataset, DataVersion, TraceIds, and Records populated; the CRDT envelope
// fields stay zero — the caller fills them in from the any-sync Change
// envelope before passing to Controller.ApplyChange.
//
// Op.Payload values point into the codec's parser arena. They remain
// valid until the next Decode call. Callers that retain Records past
// the next Decode must clone the payload bytes.
func (c *Codec) Decode(raw []byte) (out crdt.Change, err error) {
	if len(raw) == 0 {
		return crdt.Change{}, ErrEmptyPayload
	}
	root, err := c.parser.Parse(raw)
	if err != nil {
		if isSettingsPayload(raw) {
			return crdt.Change{}, ErrNonCRDTPayload
		}
		return crdt.Change{}, fmt.Errorf("object: parse change payload: %w", err)
	}
	if root == nil || root.Type() != anyenc.TypeObject {
		return crdt.Change{}, ErrEmptyPayload
	}
	p, err := decodeWireVersion(root, keyProtoVersion)
	if err != nil {
		return crdt.Change{}, err
	}
	if p > crdt.SupportedProtoVersion {
		return crdt.Change{
			ProtoVersion: p,
			Dataset:      root.GetString(keyDataset),
		}, nil
	}
	fv, err := decodeWireVersion(root, keyFormatVersion)
	if err != nil {
		return crdt.Change{}, err
	}
	out = crdt.Change{
		ProtoVersion:          p,
		FormatVersion:         fv,
		OriginalFormatVersion: fv,
		Dataset:               root.GetString(keyDataset),
		DataVersion:           root.GetString(keyDataVersion),
	}
	if traces := root.GetArray(keyTraceIds); len(traces) > 0 {
		out.TraceIds = make([]string, len(traces))
		for i, t := range traces {
			out.TraceIds[i] = string(t.GetStringBytes())
		}
	}
	if recs := root.GetArray(keyRecords); len(recs) > 0 {
		out.Records = make([]crdt.RecordChange, len(recs))
		for i, rec := range recs {
			out.Records[i] = decodeRecord(rec)
		}
	}
	return out, nil
}

func decodeRecord(v *anyenc.Value) crdt.RecordChange {
	rec := crdt.RecordChange{
		Id:     v.GetString(keyRecordId),
		Upsert: v.GetBool(keyRecordUpsert),
	}
	if ops := v.GetArray(keyRecordOps); len(ops) > 0 {
		rec.Ops = make([]crdt.Op, len(ops))
		for i, op := range ops {
			rec.Ops[i] = decodeOp(op)
		}
	}
	return rec
}

func decodeOp(v *anyenc.Value) crdt.Op {
	op := crdt.Op{Type: crdt.OpType(v.GetString(keyOpType))}
	if path := v.GetArray(keyOpPath); len(path) > 0 {
		op.Path = make([]string, len(path))
		for i, seg := range path {
			op.Path[i] = string(seg.GetStringBytes())
		}
	}
	if p := v.Get(keyOpPayload); p != nil {
		op.Payload = p
	}
	return op
}

func isSettingsPayload(raw []byte) bool {
	if len(raw) == 0 || (raw[0] != 0x0a && raw[0] != 0x12) {
		return false
	}
	var sd spacesyncproto.SettingsData
	if sd.UnmarshalVT(raw) != nil {
		return false
	}
	return len(sd.Content) > 0 || sd.Snapshot != nil
}
