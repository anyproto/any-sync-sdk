package crdt

import (
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
)

// Adapters: the only callers of the functions under test in the
// versions_direct_ tests. JSON "" stands for a nil value.

func vdGetRecord(rec *anyenc.Value, path ...string) VersionId {
	return GetRecordVersion(rec, path...)
}

// vdGet runs getVersion on rec._ver (nil when rec or _ver is absent).
func vdGet(rec *anyenc.Value, path ...string) VersionId {
	return getVersion(rec.Get(VersionsKey), path)
}

func vdSetRecord(rec *anyenc.Value, v VersionId, path ...string) {
	SetRecordVersion(&anyenc.Arena{}, rec, v, path...)
}

// vdSet runs setVersion on rec._ver, which must be an object.
func vdSet(rec *anyenc.Value, v VersionId, path ...string) {
	setVersion(&anyenc.Arena{}, rec.Get(VersionsKey), v, path)
}

func vdSetNodeAt(rec *anyenc.Value, node string, path ...string) {
	setVersionNodeAt(&anyenc.Arena{}, rec, vdParse(node), path)
}

// vdGate returns the gate version and the subtree as JSON.
func vdGate(rec *anyenc.Value, path ...string) (VersionId, string) {
	v, sub := gateVersion(rec, path)
	return v, vdJSON(sub)
}

// vdMergeIn is mergeReplace's input as JSON; ver must be an object.
type vdMergeIn struct {
	old, ver, val string
	v             VersionId
}

// vdMergeOut is mergeReplace's result as JSON.
type vdMergeOut struct {
	val, ver string
	changed  bool
}

func vdMergeReplace(in vdMergeIn) vdMergeOut {
	val, ver, changed := mergeReplace(&anyenc.Arena{}, mergeInput{oldVal: vdParse(in.old), rawVer: vdParse(in.ver), newVal: vdParse(in.val), ver: in.v})
	return vdMergeOut{val: vdJSON(val), ver: vdJSON(ver), changed: changed}
}

func vdLowerMarker(rec *anyenc.Value, v VersionId) bool {
	return lowerCreationMarker(&anyenc.Arena{}, rec, v)
}

func vdGatedSet(rec *anyenc.Value, v VersionId, path []string, val string) {
	gatedSet(&anyenc.Arena{}, rec, v, Op{Path: path, Payload: vdParse(val)})
}

func vdGatedUnset(rec *anyenc.Value, v VersionId, path ...string) {
	gatedUnset(&anyenc.Arena{}, rec, v, path)
}

func vdSetNested(rec *anyenc.Value, path []string, val string) {
	setNested(&anyenc.Arena{}, rec, path, vdParse(val))
}

func vdUnsetNested(rec *anyenc.Value, path ...string) {
	unsetNested(&anyenc.Arena{}, rec, path)
}

// JSON helpers.

func vdParse(js string) *anyenc.Value {
	if js == "" {
		return nil
	}
	return anyenc.MustParseJson(js)
}

func vdJSON(v *anyenc.Value) string {
	if v == nil {
		return ""
	}
	return v.String()
}

// vdJSONEq compares JSON ignoring key order; "" matches only "".
func vdJSONEq(t *testing.T, want, got string, msg ...any) {
	t.Helper()
	if want == "" || got == "" {
		assert.Equal(t, want, got, msg...)
		return
	}
	assert.JSONEq(t, want, got, msg...)
}

func vdP(keys ...string) []string { return keys }

// Branch tables.

func TestVersionsDirect_GetBranches(t *testing.T) {
	tests := []struct {
		name string
		rec  string
		path []string
		want VersionId
	}{
		{"nil record", "", vdP("a"), ""},
		{"nil record empty path", "", nil, ""},
		{"no _ver", `{"a":1}`, vdP("a"), ""},
		{"no _ver empty path", `{"a":1}`, nil, ""},
		{"string _ver covers path", `{"_ver":"v3"}`, vdP("a", "b"), "v3"},
		{"string _ver empty path", `{"_ver":"v3"}`, nil, "v3"},
		{"number _ver", `{"_ver":7}`, vdP("a"), ""},
		{"number _ver empty path", `{"_ver":7}`, nil, ""},
		{"null _ver", `{"_ver":null}`, vdP("a"), ""},
		{"array _ver not indexed", `{"_ver":["v3"]}`, vdP("0"), ""},
		{"array _ver empty path", `{"_ver":["v3"]}`, nil, ""},
		{"bool _ver", `{"_ver":true}`, vdP("a"), ""},
		{"empty path max includes id", `{"_ver":{"id":"v9","a":"v3","b":{"*":"v4","c":"v8"}}}`, nil, "v9"},
		{"empty path max nested", `{"_ver":{"id":"v1","b":{"*":"v4","c":{"d":"v8"}}}}`, nil, "v8"},
		{"empty path max skips non-strings", `{"_ver":{"a":7,"b":["v9"],"c":null,"d":"v2","e":true}}`, nil, "v2"},
		{"empty object", `{"_ver":{}}`, nil, ""},
		{"leaf string", `{"_ver":{"a":"v3"}}`, vdP("a"), "v3"},
		{"leaf object max", `{"_ver":{"a":{"*":"v2","b":"v6","c":{"d":"v7"}}}}`, vdP("a"), "v7"},
		{"leaf empty object", `{"_ver":{"a":{}}}`, vdP("a"), ""},
		{"leaf number", `{"_ver":{"a":7}}`, vdP("a"), ""},
		{"missing key root default", `{"_ver":{"*":"v2"}}`, vdP("a"), "v2"},
		{"missing key no default", `{"_ver":{"x":"v2"}}`, vdP("a"), ""},
		{"missing key non-string default", `{"_ver":{"*":7}}`, vdP("a"), ""},
		{"ancestor default not inherited", `{"_ver":{"*":"v9","a":{"x":"v1"}}}`, vdP("a", "b"), ""},
		{"collapsed ancestor", `{"_ver":{"a":"v3"}}`, vdP("a", "b", "c"), "v3"},
		{"number ancestor", `{"_ver":{"*":"v9","a":7}}`, vdP("a", "b"), ""},
		{"path through default key", `{"_ver":{"*":"v2"}}`, vdP("*"), "v2"},
		{"path through id", `{"_ver":{"id":"v1","*":"v2"}}`, vdP("id"), "v1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := vdParse(tt.rec)
			assert.Equal(t, tt.want, vdGetRecord(rec, tt.path...), "GetRecordVersion")
			assert.Equal(t, tt.want, vdGet(rec, tt.path...), "getVersion")
			vdJSONEq(t, tt.rec, vdJSON(rec), "record mutated")
		})
	}
}

func TestVersionsDirect_GateBranches(t *testing.T) {
	tests := []struct {
		name  string
		rec   string
		path  []string
		wantV VersionId
		sub   string
	}{
		{"nil record", "", vdP("a"), "", ""},
		{"nil record empty path", "", nil, "", ""},
		{"no _ver", `{"a":1}`, vdP("a"), "", ""},
		{"no _ver empty path", `{"a":1}`, nil, "", ""},
		{"string _ver covers path", `{"_ver":"v3"}`, vdP("a", "b"), "v3", ""},
		{"string _ver empty path", `{"_ver":"v3"}`, nil, "v3", ""},
		{"number _ver", `{"_ver":7}`, vdP("a"), "", ""},
		{"number _ver empty path", `{"_ver":7}`, nil, "", ""},
		{"null _ver empty path", `{"_ver":null}`, nil, "", ""},
		{"object _ver empty path", `{"_ver":{"id":"v1","a":"v3"}}`, nil, "", `{"id":"v1","a":"v3"}`},
		{"leaf string", `{"_ver":{"a":"v3"}}`, vdP("a"), "v3", ""},
		{"leaf object", `{"_ver":{"a":{"*":"v2","b":"v6"}}}`, vdP("a"), "", `{"*":"v2","b":"v6"}`},
		{"leaf empty object", `{"_ver":{"a":{}}}`, vdP("a"), "", `{}`},
		{"leaf number", `{"_ver":{"a":7}}`, vdP("a"), "", ""},
		{"leaf array", `{"_ver":{"a":["v3"]}}`, vdP("a"), "", ""},
		{"leaf null", `{"_ver":{"a":null}}`, vdP("a"), "", ""},
		{"leaf bool", `{"_ver":{"a":false}}`, vdP("a"), "", ""},
		{"missing key root default", `{"_ver":{"*":"v2"}}`, vdP("a"), "v2", ""},
		{"missing key no default", `{"_ver":{"x":"v2"}}`, vdP("a"), "", ""},
		{"missing key non-string default", `{"_ver":{"*":7}}`, vdP("a"), "", ""},
		{"ancestor default not inherited", `{"_ver":{"*":"v9","a":{"x":"v1"}}}`, vdP("a", "b"), "", ""},
		{"collapsed ancestor", `{"_ver":{"a":"v3"}}`, vdP("a", "b", "c"), "v3", ""},
		{"number ancestor", `{"_ver":{"*":"v9","a":7}}`, vdP("a", "b"), "", ""},
		{"array ancestor not indexed", `{"_ver":{"a":["v3"]}}`, vdP("a", "0"), "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := vdParse(tt.rec)
			v, sub := vdGate(rec, tt.path...)
			assert.Equal(t, tt.wantV, v)
			vdJSONEq(t, tt.sub, sub)
			vdJSONEq(t, tt.rec, vdJSON(rec), "record mutated")
		})
	}
}

// Root shapes for SetRecordVersion and setVersionNodeAt writing "v5".
func TestVersionsDirect_SetRootBranches(t *testing.T) {
	tests := []struct {
		rec    string
		path   []string
		setRec string // after SetRecordVersion
		nodeAt string // after setVersionNodeAt
	}{
		{"", nil, "", ""},
		{"", vdP("a"), "", ""},
		{`{"f":1}`, nil, `{"f":1,"_ver":{}}`, `{"f":1}`},
		{`{"f":1}`, vdP("a"), `{"f":1,"_ver":{"a":"v5"}}`, `{"f":1,"_ver":{"a":"v5"}}`},
		{`{"f":1}`, vdP("a", "b"), `{"f":1,"_ver":{"a":{"b":"v5"}}}`, `{"f":1,"_ver":{"a":{"b":"v5"}}}`},
		{`{"_ver":"v3"}`, nil, `{"_ver":{}}`, `{"_ver":"v3"}`},
		{`{"_ver":"v3"}`, vdP("a"), `{"_ver":{"a":"v5"}}`, `{"_ver":{"a":"v5"}}`},
		{`{"_ver":"v3"}`, vdP("a", "b"), `{"_ver":{"a":{"b":"v5"}}}`, `{"_ver":{"a":{"b":"v5"}}}`},
		{`{"_ver":7}`, nil, `{"_ver":{}}`, `{"_ver":7}`},
		{`{"_ver":7}`, vdP("a"), `{"_ver":{"a":"v5"}}`, `{"_ver":{"a":"v5"}}`},
		{`{"_ver":null}`, vdP("a"), `{"_ver":{"a":"v5"}}`, `{"_ver":{"a":"v5"}}`},
		{`{"_ver":["v3"]}`, vdP("a"), `{"_ver":{"a":"v5"}}`, `{"_ver":{"a":"v5"}}`},
		{`{"_ver":["v3"]}`, vdP("0"), `{"_ver":{"0":"v5"}}`, `{"_ver":{"0":"v5"}}`},
		{`{"_ver":true}`, vdP("a"), `{"_ver":{"a":"v5"}}`, `{"_ver":{"a":"v5"}}`},
		{`{"_ver":{}}`, nil, `{"_ver":{}}`, `{"_ver":{}}`},
		{`{"_ver":{"id":"v1","*":"v2"}}`, nil, `{"_ver":{"id":"v1","*":"v2"}}`, `{"_ver":{"id":"v1","*":"v2"}}`},
		{`{"_ver":{"id":"v1","*":"v2"}}`, vdP("a", "b"),
			`{"_ver":{"id":"v1","*":"v2","a":{"*":"v2","b":"v5"}}}`,
			`{"_ver":{"id":"v1","*":"v2","a":{"*":"v2","b":"v5"}}}`},
		{`{"_ver":{"*":"v2"}}`, vdP("*"), `{"_ver":{"*":"v5"}}`, `{"_ver":{"*":"v5"}}`},
		{`{"_ver":{"id":"v1"}}`, vdP("id"), `{"_ver":{"id":"v5"}}`, `{"_ver":{"id":"v5"}}`},
	}
	for _, tt := range tests {
		t.Run(tt.rec+"/"+vdPathName(tt.path), func(t *testing.T) {
			rec := vdParse(tt.rec)
			vdSetRecord(rec, "v5", tt.path...)
			vdJSONEq(t, tt.setRec, vdJSON(rec), "SetRecordVersion")

			rec = vdParse(tt.rec)
			vdSetNodeAt(rec, `"v5"`, tt.path...)
			vdJSONEq(t, tt.nodeAt, vdJSON(rec), "setVersionNodeAt")
		})
	}
}

// Direct setVersion on an object _ver, including the empty path.
func TestVersionsDirect_SetBranches(t *testing.T) {
	tests := []struct {
		rec  string
		path []string
		want string
	}{
		{`{"_ver":{"a":"v3"}}`, nil, `{"_ver":{"a":"v3"}}`},
		{`{"_ver":{}}`, vdP("a"), `{"_ver":{"a":"v5"}}`},
		{`{"_ver":{"a":{"*":"v3","b":"v7"}}}`, vdP("a"), `{"_ver":{"a":"v5"}}`},
		{`{"_ver":{"a":"v7"}}`, vdP("a"), `{"_ver":{"a":"v5"}}`},
		{`{"_ver":{"*":"v2","a":{"b":"v3"}}}`, vdP("a", "b"), `{"_ver":{"*":"v2","a":{"b":"v5"}}}`},
		{`{"_ver":{"*":7}}`, vdP("a", "b"), `{"_ver":{"*":7,"a":{"b":"v5"}}}`},
		{`{"_ver":{"*":"v2","a":7}}`, vdP("a", "b"), `{"_ver":{"*":"v2","a":{"b":"v5"}}}`},
		{`{"_ver":{"a":"v3"}}`, vdP("a", "*"), `{"_ver":{"a":{"*":"v5"}}}`},
	}
	for _, tt := range tests {
		t.Run(tt.rec+"/"+vdPathName(tt.path), func(t *testing.T) {
			rec := vdParse(tt.rec)
			vdSet(rec, "v5", tt.path...)
			vdJSONEq(t, tt.want, vdJSON(rec))
		})
	}
}

// setVersionNodeAt with an object node.
func TestVersionsDirect_SetNodeAtObject(t *testing.T) {
	const node = `{"*":"v5","q":"v9"}`
	tests := []struct {
		rec  string
		path []string
		want string
	}{
		{`{"_ver":{"*":"v2","a":"v3"}}`, vdP("a"), `{"_ver":{"*":"v2","a":{"*":"v5","q":"v9"}}}`},
		{`{"_ver":{"a":{"*":"v1","x":"v8"}}}`, vdP("a"), `{"_ver":{"a":{"*":"v5","q":"v9"}}}`},
		{`{"_ver":{"a":"v3"}}`, vdP("a", "b"), `{"_ver":{"a":{"*":"v3","b":{"*":"v5","q":"v9"}}}}`},
		{`{"_ver":{"*":"v2"}}`, vdP("a", "b"), `{"_ver":{"*":"v2","a":{"*":"v2","b":{"*":"v5","q":"v9"}}}}`},
		{`{"_ver":{"*":"v2","a":7}}`, vdP("a", "b", "c"), `{"_ver":{"*":"v2","a":{"b":{"c":{"*":"v5","q":"v9"}}}}}`},
		{`{"f":1}`, vdP("a"), `{"f":1,"_ver":{"a":{"*":"v5","q":"v9"}}}`},
	}
	for _, tt := range tests {
		t.Run(tt.rec+"/"+vdPathName(tt.path), func(t *testing.T) {
			rec := vdParse(tt.rec)
			vdSetNodeAt(rec, node, tt.path...)
			vdJSONEq(t, tt.want, vdJSON(rec))
		})
	}
}

func TestVersionsDirect_MergeReplaceBranches(t *testing.T) {
	tests := []struct {
		name string
		in   vdMergeIn
		want vdMergeOut
	}{
		{"default higher gates",
			vdMergeIn{old: `{"a":1,"b":2}`, ver: `{"*":"v7","a":"v9"}`, val: `{"a":3}`, v: "v5"},
			vdMergeOut{val: `{"a":1,"b":2}`, ver: `{"*":"v7","a":"v9"}`}},
		{"default equal gates",
			vdMergeIn{old: `{"a":1}`, ver: `{"*":"v5"}`, val: `{"a":3}`, v: "v5"},
			vdMergeOut{val: `{"a":1}`, ver: `{"*":"v5"}`}},
		{"default equal gates nil old",
			vdMergeIn{ver: `{"*":"v5","a":"v6"}`, v: "v5"},
			vdMergeOut{ver: `{"*":"v5","a":"v6"}`}},
		{"default lower object value no survivors",
			vdMergeIn{old: `{"a":1,"b":2}`, ver: `{"*":"v3","a":"v4"}`, val: `{"a":3,"c":4}`, v: "v5"},
			vdMergeOut{val: `{"a":3,"c":4}`, ver: `"v5"`, changed: true}},
		{"unset no survivors",
			vdMergeIn{old: `{"a":1,"b":2}`, ver: `{"*":"v3","a":"v4"}`, v: "v5"},
			vdMergeOut{ver: `"v5"`, changed: true}},
		{"scalar value no survivors",
			vdMergeIn{old: `{"a":1}`, ver: `{"*":"v3","a":"v4"}`, val: `"S"`, v: "v5"},
			vdMergeOut{val: `"S"`, ver: `"v5"`, changed: true}},
		{"array value no survivors",
			vdMergeIn{old: `{"a":1}`, ver: `{"*":"v3","a":"v4"}`, val: `[1,{"x":2}]`, v: "v5"},
			vdMergeOut{val: `[1,{"x":2}]`, ver: `"v5"`, changed: true}},
		{"higher entry survives lower replaced",
			vdMergeIn{old: `{"a":1,"b":2,"c":3}`, ver: `{"*":"v3","a":"v7","b":"v4"}`, val: `{"a":10,"b":20,"d":40}`, v: "v5"},
			vdMergeOut{val: `{"a":1,"b":20,"d":40}`, ver: `{"*":"v5","a":"v7"}`, changed: true}},
		{"equal entry survives",
			vdMergeIn{old: `{"a":1,"b":2}`, ver: `{"*":"v3","a":"v5"}`, val: `{"a":10,"b":20}`, v: "v5"},
			vdMergeOut{val: `{"a":1,"b":20}`, ver: `{"*":"v5","a":"v5"}`, changed: true}},
		{"lower entry without incoming removed",
			vdMergeIn{old: `{"a":1,"b":2}`, ver: `{"*":"v3","a":"v7","b":"v4"}`, val: `{"c":3}`, v: "v5"},
			vdMergeOut{val: `{"a":1,"c":3}`, ver: `{"*":"v5","a":"v7"}`, changed: true}},
		{"survivor without old value drops incoming",
			vdMergeIn{old: `{"b":2}`, ver: `{"*":"v3","a":"v7"}`, val: `{"a":10}`, v: "v5"},
			vdMergeOut{val: `{}`, ver: `{"*":"v5","a":"v7"}`, changed: true}},
		{"survivor with nil old",
			vdMergeIn{ver: `{"*":"v3","a":"v7"}`, val: `{"a":10,"b":20}`, v: "v5"},
			vdMergeOut{val: `{"b":20}`, ver: `{"*":"v5","a":"v7"}`, changed: true}},
		{"scalar value with survivors does not land",
			vdMergeIn{old: `{"a":1,"b":2}`, ver: `{"*":"v3","a":"v7"}`, val: `"S"`, v: "v5"},
			vdMergeOut{val: `{"a":1}`, ver: `{"*":"v5","a":"v7"}`, changed: true}},
		{"unset with survivors",
			vdMergeIn{old: `{"a":1,"b":2}`, ver: `{"*":"v3","a":"v7"}`, v: "v5"},
			vdMergeOut{val: `{"a":1}`, ver: `{"*":"v5","a":"v7"}`, changed: true}},
		{"no default not gated",
			vdMergeIn{old: `{"a":1}`, ver: `{"a":"v3"}`, val: `{"a":2}`, v: "v5"},
			vdMergeOut{val: `{"a":2}`, ver: `"v5"`, changed: true}},
		{"non-string default not gated",
			vdMergeIn{old: `{"a":1}`, ver: `{"*":7,"a":"v7"}`, val: `{"a":2,"b":3}`, v: "v5"},
			vdMergeOut{val: `{"a":1,"b":3}`, ver: `{"*":"v5","a":"v7"}`, changed: true}},
		{"empty ver node",
			vdMergeIn{old: `{"a":1}`, ver: `{}`, val: `{"b":2}`, v: "v5"},
			vdMergeOut{val: `{"b":2}`, ver: `"v5"`, changed: true}},
		{"empty ver node unset",
			vdMergeIn{old: `{"a":1}`, ver: `{}`, v: "v5"},
			vdMergeOut{ver: `"v5"`, changed: true}},
		{"nested child gated survives",
			vdMergeIn{old: `{"a":{"x":1},"b":2}`, ver: `{"*":"v3","a":{"*":"v7"}}`, val: `{"a":{"x":9},"b":3}`, v: "v5"},
			vdMergeOut{val: `{"a":{"x":1},"b":3}`, ver: `{"*":"v5","a":{"*":"v7"}}`, changed: true}},
		{"nested child fully replaced",
			vdMergeIn{old: `{"a":{"x":1,"y":2}}`, ver: `{"*":"v3","a":{"*":"v4","x":"v4"}}`, val: `{"a":{"x":9}}`, v: "v5"},
			vdMergeOut{val: `{"a":{"x":9}}`, ver: `"v5"`, changed: true}},
		{"nested child partial",
			vdMergeIn{old: `{"a":{"x":1,"y":2,"z":3}}`, ver: `{"*":"v3","a":{"*":"v3","x":"v7","y":"v4"}}`, val: `{"a":{"y":20,"w":40}}`, v: "v5"},
			vdMergeOut{val: `{"a":{"x":1,"y":20,"w":40}}`, ver: `{"*":"v5","a":{"*":"v5","x":"v7"}}`, changed: true}},
		{"nested child unset fully",
			vdMergeIn{old: `{"a":{"x":1}}`, ver: `{"*":"v3","a":{"x":"v4"}}`, v: "v5"},
			vdMergeOut{ver: `"v5"`, changed: true}},
		{"nested child scalar incoming with survivor",
			vdMergeIn{old: `{"a":{"x":1}}`, ver: `{"*":"v3","a":{"x":"v7"}}`, val: `{"a":5}`, v: "v5"},
			vdMergeOut{val: `{"a":{"x":1}}`, ver: `{"*":"v5","a":{"*":"v5","x":"v7"}}`, changed: true}},
		{"nested child scalar incoming no survivor",
			vdMergeIn{old: `{"a":{"x":1}}`, ver: `{"*":"v3","a":{"x":"v4"}}`, val: `{"a":5}`, v: "v5"},
			vdMergeOut{val: `{"a":5}`, ver: `"v5"`, changed: true}},
		{"number entry drops value and incoming",
			vdMergeIn{old: `{"a":1,"b":2}`, ver: `{"*":"v3","a":7}`, val: `{"a":10,"b":20}`, v: "v5"},
			vdMergeOut{val: `{"b":20}`, ver: `"v5"`, changed: true}},
		{"incoming default-key field lands with default",
			vdMergeIn{old: `{"a":1}`, ver: `{"*":"v3","a":"v7"}`, val: `{"*":9,"b":2}`, v: "v5"},
			vdMergeOut{val: `{"a":1,"*":9,"b":2}`, ver: `{"*":"v5","a":"v7"}`, changed: true}},
		{"incoming default-key field lands without default",
			vdMergeIn{old: `{"a":1}`, ver: `{"a":"v7"}`, val: `{"*":9,"b":2}`, v: "v5"},
			vdMergeOut{val: `{"a":1,"*":9,"b":2}`, ver: `{"*":"v5","a":"v7"}`, changed: true}},
		{"scalar old with survivor",
			vdMergeIn{old: `5`, ver: `{"*":"v3","a":"v7"}`, v: "v5"},
			vdMergeOut{val: `{}`, ver: `{"*":"v5","a":"v7"}`, changed: true}},
		{"array old indexed by survivor key",
			vdMergeIn{old: `[10,20]`, ver: `{"*":"v3","0":"v7"}`, v: "v5"},
			vdMergeOut{val: `{"0":10}`, ver: `{"*":"v5","0":"v7"}`, changed: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := vdMergeReplace(tt.in)
			vdJSONEq(t, tt.want.val, got.val, "value")
			vdJSONEq(t, tt.want.ver, got.ver, "ver")
			assert.Equal(t, tt.want.changed, got.changed, "changed")
		})
	}
}

func TestVersionsDirect_LowerCreationMarker(t *testing.T) {
	tests := []struct {
		rec  string
		v    VersionId
		want bool
		out  string
	}{
		{"", "v5", true, ""},
		{`{"f":1}`, "v5", true, `{"f":1,"_ver":{"id":"v5"}}`},
		{`{"_ver":"v3"}`, "v5", true, `{"_ver":{"id":"v5"}}`},
		{`{"_ver":7}`, "v5", true, `{"_ver":{"id":"v5"}}`},
		{`{"_ver":null}`, "v5", true, `{"_ver":{"id":"v5"}}`},
		{`{"_ver":["v3"]}`, "v5", true, `{"_ver":{"id":"v5"}}`},
		{`{"_ver":true}`, "v5", true, `{"_ver":{"id":"v5"}}`},
		{`{"_ver":{}}`, "v5", true, `{"_ver":{"id":"v5"}}`},
		{`{"_ver":{"*":"v2","a":"v3"}}`, "v5", true, `{"_ver":{"*":"v2","a":"v3","id":"v5"}}`},
		{`{"_ver":{"id":7}}`, "v5", true, `{"_ver":{"id":"v5"}}`},
		{`{"_ver":{"id":null}}`, "v5", true, `{"_ver":{"id":"v5"}}`},
		{`{"_ver":{"id":{"x":"v1"}}}`, "v5", true, `{"_ver":{"id":"v5"}}`},
		{`{"_ver":{"id":"v3","a":"v9"}}`, "v5", false, `{"_ver":{"id":"v3","a":"v9"}}`},
		{`{"_ver":{"id":"v5"}}`, "v5", false, `{"_ver":{"id":"v5"}}`},
		{`{"_ver":{"id":"v7","a":"v9"}}`, "v5", true, `{"_ver":{"id":"v5","a":"v9"}}`},
		{`{"_ver":{"id":"v3"}}`, "", true, `{"_ver":{"id":""}}`},
		{`{"_ver":{"id":""}}`, "", false, `{"_ver":{"id":""}}`},
	}
	for _, tt := range tests {
		t.Run(tt.rec+"/"+string(tt.v), func(t *testing.T) {
			rec := vdParse(tt.rec)
			assert.Equal(t, tt.want, vdLowerMarker(rec, tt.v))
			vdJSONEq(t, tt.out, vdJSON(rec))
		})
	}
}

func TestVersionsDirect_SetNested(t *testing.T) {
	tests := []struct {
		rec  string
		path []string
		val  string
		want string
	}{
		{`{"a":1}`, nil, `2`, `{"a":1}`},
		{`{"a":1}`, vdP("b"), `2`, `{"a":1,"b":2}`},
		{`{"a":{"x":1}}`, vdP("a"), `"s"`, `{"a":"s"}`},
		{`{}`, vdP("a", "b"), `2`, `{"a":{"b":2}}`},
		{`{"a":5}`, vdP("a", "b"), `2`, `{"a":{"b":2}}`},
		{`{"a":[1,2]}`, vdP("a", "0"), `9`, `{"a":{"0":9}}`},
		{`{"a":null}`, vdP("a", "b"), `2`, `{"a":{"b":2}}`},
		{`{"a":{"x":1}}`, vdP("a", "b"), `{"y":2}`, `{"a":{"x":1,"b":{"y":2}}}`},
		{`{"a":{"b":"s"}}`, vdP("a", "b", "c"), `true`, `{"a":{"b":{"c":true}}}`},
	}
	for _, tt := range tests {
		t.Run(tt.rec+"/"+vdPathName(tt.path), func(t *testing.T) {
			rec := vdParse(tt.rec)
			vdSetNested(rec, tt.path, tt.val)
			vdJSONEq(t, tt.want, vdJSON(rec))
		})
	}
}

// unsetNested leaves an object at every ancestor, even when the leaf is absent.
func TestVersionsDirect_UnsetNested(t *testing.T) {
	tests := []struct {
		rec  string
		path []string
		want string
	}{
		{`{"a":1}`, nil, `{"a":1}`},
		{`{"a":1,"b":2}`, vdP("a"), `{"b":2}`},
		{`{"b":2}`, vdP("a"), `{"b":2}`},
		{`{"a":{"b":1}}`, vdP("a", "b"), `{"a":{}}`},
		{`{"a":{"b":1,"c":2}}`, vdP("a", "b"), `{"a":{"c":2}}`},
		{`{}`, vdP("a", "b"), `{"a":{}}`},
		{`{}`, vdP("a", "b", "c"), `{"a":{"b":{}}}`},
		{`{"a":5}`, vdP("a", "b"), `{"a":{}}`},
		{`{"a":[1,2]}`, vdP("a", "0"), `{"a":{}}`},
		{`{"a":null}`, vdP("a", "b"), `{"a":{}}`},
		{`{"a":{"b":"s"}}`, vdP("a", "b", "c"), `{"a":{"b":{}}}`},
	}
	for _, tt := range tests {
		t.Run(tt.rec+"/"+vdPathName(tt.path), func(t *testing.T) {
			rec := vdParse(tt.rec)
			vdUnsetNested(rec, tt.path...)
			vdJSONEq(t, tt.want, vdJSON(rec))
		})
	}
}

// gatedSet / gatedUnset branches the shape matrix does not reach.
func TestVersionsDirect_GatedBranches(t *testing.T) {
	tests := []struct {
		name  string
		rec   string
		path  []string
		val   string // "" = nil value
		unset bool
		want  string
	}{
		{"set no _ver lands", `{"f":1}`, vdP("a", "b"), `2`, false,
			`{"f":1,"a":{"b":2},"_ver":{"a":{"b":"v5"}}}`},
		{"unset no _ver lands", `{"f":1}`, vdP("a", "b"), "", true,
			`{"f":1,"a":{},"_ver":{"a":{"b":"v5"}}}`},
		{"set empty path no _ver", `{"f":1}`, nil, `{"x":1}`, false,
			`{"f":1,"_ver":{}}`},
		{"set empty path object _ver", `{"f":1,"_ver":{"*":"v3","f":"v7"}}`, nil, `{"x":1}`, false,
			`{"f":1,"_ver":{"*":"v3","f":"v7"}}`},
		{"set empty path string _ver", `{"f":1,"_ver":"v3"}`, nil, `{"x":1}`, false,
			`{"f":1,"_ver":{}}`},
		{"set nil value lands as null", `{"a":1,"_ver":{"a":"v3"}}`, vdP("a"), "", false,
			`{"a":null,"_ver":{"a":"v5"}}`},
		{"set nil value over subtree unsets", `{"a":{"x":1},"_ver":{"a":{"*":"v3","x":"v4"}}}`, vdP("a"), "", false,
			`{"_ver":{"a":"v5"}}`},
		{"set over subtree gated", `{"a":{"x":1},"_ver":{"a":{"*":"v7"}}}`, vdP("a"), `{"x":2}`, false,
			`{"a":{"x":1},"_ver":{"a":{"*":"v7"}}}`},
		{"unset over subtree gated", `{"a":{"x":1},"_ver":{"a":{"*":"v5"}}}`, vdP("a"), "", true,
			`{"a":{"x":1},"_ver":{"a":{"*":"v5"}}}`},
		{"unset over subtree all superseded", `{"a":{"x":1},"b":2,"_ver":{"a":{"*":"v3","x":"v4"}}}`, vdP("a"), "", true,
			`{"b":2,"_ver":{"a":"v5"}}`},
		{"unset over subtree with survivor", `{"a":{"x":1,"y":2},"_ver":{"a":{"*":"v3","x":"v7"}}}`, vdP("a"), "", true,
			`{"a":{"x":1},"_ver":{"a":{"*":"v5","x":"v7"}}}`},
		{"set scalar over subtree with survivor", `{"a":{"x":1,"y":2},"_ver":{"a":{"*":"v3","x":"v7"}}}`, vdP("a"), `"s"`, false,
			`{"a":{"x":1},"_ver":{"a":{"*":"v5","x":"v7"}}}`},
		{"set nested value missing in record", `{"_ver":{"a":{"*":"v3","x":"v7"}}}`, vdP("a"), `{"x":2,"y":3}`, false,
			`{"a":{"y":3},"_ver":{"a":{"*":"v5","x":"v7"}}}`},
		{"set under number _ver", `{"a":1,"_ver":{"a":7}}`, vdP("a"), `2`, false,
			`{"a":2,"_ver":{"a":"v5"}}`},
		{"set under array _ver ancestor", `{"_ver":{"*":"v9","a":["v9"]}}`, vdP("a", "b"), `2`, false,
			`{"a":{"b":2},"_ver":{"*":"v9","a":{"b":"v5"}}}`},
		{"set under non-string default", `{"_ver":{"*":7}}`, vdP("a"), `2`, false,
			`{"a":2,"_ver":{"*":7,"a":"v5"}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := vdParse(tt.rec)
			if tt.unset {
				vdGatedUnset(rec, "v5", tt.path...)
			} else {
				vdGatedSet(rec, "v5", tt.path, tt.val)
			}
			vdJSONEq(t, tt.want, vdJSON(rec))
		})
	}
}

func vdPathName(path []string) string {
	if len(path) == 0 {
		return "-"
	}
	s := path[0]
	for _, k := range path[1:] {
		s += "." + k
	}
	return s
}
