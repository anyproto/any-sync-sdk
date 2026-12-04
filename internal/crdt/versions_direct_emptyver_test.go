package crdt

import "testing"

// A broad write with an empty version over a subtree: what mergeReplace returns.
func TestVersionsDirect_MergeReplaceEmptyVersion(t *testing.T) {
	tests := []struct {
		name string
		in   vdMergeIn
		want vdMergeOut
	}{
		{"scalar over leaves", vdMergeIn{old: `{"b":1,"c":2}`, ver: `{"b":"v1","c":"v1"}`, val: `7`},
			vdMergeOut{val: `{"b":1,"c":2}`, ver: `{"*":"","b":"v1","c":"v1"}`, changed: true}},
		{"unset over leaves", vdMergeIn{old: `{"b":1,"c":2}`, ver: `{"b":"v1","c":"v1"}`},
			vdMergeOut{val: `{"b":1,"c":2}`, ver: `{"*":"","b":"v1","c":"v1"}`, changed: true}},
		{"object drops the uncovered key", vdMergeIn{old: `{"b":1,"c":2}`, ver: `{"b":"v6"}`, val: `{"b":10,"z":30}`},
			vdMergeOut{val: `{"b":1,"z":30}`, ver: `{"*":"","b":"v6"}`, changed: true}},
		{"scalar drops the uncovered key", vdMergeIn{old: `{"b":1,"c":2}`, ver: `{"b":"v6"}`, val: `7`},
			vdMergeOut{val: `{"b":1}`, ver: `{"*":"","b":"v6"}`, changed: true}},
		{"empty default gates", vdMergeIn{old: `{"b":1,"c":2}`, ver: `{"*":"","b":"v6"}`, val: `7`},
			vdMergeOut{val: `{"b":1,"c":2}`, ver: `{"*":"","b":"v6"}`, changed: false}},
		{"nested map, object", vdMergeIn{old: `{"b":{"x":1},"c":2}`, ver: `{"b":{"x":"v1"},"c":"v1"}`, val: `{"b":{"x":5}}`},
			vdMergeOut{val: `{"b":{"x":1},"c":2}`, ver: `{"*":"","b":{"*":"","x":"v1"},"c":"v1"}`, changed: true}},
		{"nested map, scalar", vdMergeIn{old: `{"b":{"x":1},"c":2}`, ver: `{"b":{"x":"v1"},"c":"v1"}`, val: `7`},
			vdMergeOut{val: `{"b":{"x":1},"c":2}`, ver: `{"*":"","b":{"*":"","x":"v1"},"c":"v1"}`, changed: true}},
		{"empty ver map", vdMergeIn{old: `{"b":1}`, ver: `{}`, val: `{"b":2}`},
			vdMergeOut{val: `{"b":2}`, ver: `""`, changed: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := vdMergeReplace(tt.in)
			vdJSONEq(t, tt.want.val, got.val, "value")
			vdJSONEq(t, tt.want.ver, got.ver, "ver")
			if got.changed != tt.want.changed {
				t.Errorf("changed = %v, want %v", got.changed, tt.want.changed)
			}
		})
	}
}

// gatedSet and gatedUnset at path a with an empty version.
func TestVersionsDirect_GatedEmptyVersion(t *testing.T) {
	tests := []struct {
		name string
		rec  string
		want string
	}{
		{"leaves below", `{"a":{"b":1,"c":2},"_ver":{"id":"v1","a":{"b":"v1","c":"v1"}}}`,
			`{"a":{"b":1,"c":2},"_ver":{"id":"v1","a":{"*":"","b":"v1","c":"v1"}}}`},
		{"uncovered key below", `{"a":{"b":1,"c":2},"_ver":{"id":"v1","a":{"b":"v6"}}}`,
			`{"a":{"b":1},"_ver":{"id":"v1","a":{"*":"","b":"v6"}}}`},
		{"nested map below", `{"a":{"b":{"x":1}},"_ver":{"id":"v1","a":{"b":{"x":"v1"}}}}`,
			`{"a":{"b":{"x":1}},"_ver":{"id":"v1","a":{"*":"","b":{"*":"","x":"v1"}}}}`},
		{"untracked leaf", `{"a":1,"_ver":{"id":"v1"}}`, `{"a":1,"_ver":{"id":"v1"}}`},
		{"tracked leaf", `{"a":1,"_ver":{"id":"v1","a":"v1"}}`, `{"a":1,"_ver":{"id":"v1","a":"v1"}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name+"/set", func(t *testing.T) {
			rec := vdParse(tt.rec)
			vdGatedSet(rec, "", vdP("a"), `7`)
			vdJSONEq(t, tt.want, vdJSON(rec))
		})
		t.Run(tt.name+"/unset", func(t *testing.T) {
			rec := vdParse(tt.rec)
			vdGatedUnset(rec, "", "a")
			vdJSONEq(t, tt.want, vdJSON(rec))
		})
	}
}
