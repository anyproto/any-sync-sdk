package crdt

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Shape matrices for the _ver helpers; adapters live in versions_direct_test.go.

// vdShapes are _ver nodes placed on the walked path; "" = absent.
var vdShapes = map[string]string{
	"absent":   "",
	"str":      `"v3"`,
	"objDef":   `{"*":"v6","z":"v8"}`,
	"objNoDef": `{"z":"v8"}`,
	"objEmpty": `{}`,
	"num":      `7`,
	"arr":      `["v9"]`,
	"null":     `null`,
	"bool":     `true`,
}

// vdSlots are (path depth, position of the shape on the path a.b.c).
var vdSlots = [6][2]int{{1, 0}, {2, 0}, {2, 1}, {3, 0}, {3, 1}, {3, 2}}

// vdVerAt returns a _ver JSON holding shape at a.b.c[:pos+1]; with defs each
// ancestor object carries `*` = "v4<level>".
func vdVerAt(pos int, shape string, defs bool) string {
	keys := []string{"a", "b", "c"}
	node := shape
	for lvl := pos; lvl >= 0; lvl-- {
		var kv []string
		if defs {
			kv = append(kv, fmt.Sprintf(`"*":"v4%d"`, lvl))
		}
		if node != "" {
			kv = append(kv, fmt.Sprintf("%q:%s", keys[lvl], node))
		}
		node = "{" + strings.Join(kv, ",") + "}"
	}
	return node
}

func vdSlotPath(slot [2]int) []string { return []string{"a", "b", "c"}[:slot[0]] }

// Reads per shape and slot; a gate cell starting with "{" is the expected
// subtree (version ""), otherwise the expected version (no subtree).
func TestVersionsDirect_ReadMatrix(t *testing.T) {
	rows := []struct {
		shape string
		defs  bool
		get   [6]VersionId
		gate  [6]string
	}{
		{"absent", false, [6]VersionId{"", "", "", "", "", ""}, [6]string{``, ``, ``, ``, ``, ``}},
		{"str", false, [6]VersionId{"v3", "v3", "v3", "v3", "v3", "v3"}, [6]string{`v3`, `v3`, `v3`, `v3`, `v3`, `v3`}},
		{"objDef", false, [6]VersionId{"v8", "v6", "v8", "v6", "v6", "v8"}, [6]string{`{"*":"v6","z":"v8"}`, `v6`, `{"*":"v6","z":"v8"}`, `v6`, `v6`, `{"*":"v6","z":"v8"}`}},
		{"objNoDef", false, [6]VersionId{"v8", "", "v8", "", "", "v8"}, [6]string{`{"z":"v8"}`, ``, `{"z":"v8"}`, ``, ``, `{"z":"v8"}`}},
		{"objEmpty", false, [6]VersionId{"", "", "", "", "", ""}, [6]string{`{}`, ``, `{}`, ``, ``, `{}`}},
		{"num", false, [6]VersionId{"", "", "", "", "", ""}, [6]string{``, ``, ``, ``, ``, ``}},
		{"arr", false, [6]VersionId{"", "", "", "", "", ""}, [6]string{``, ``, ``, ``, ``, ``}},
		{"null", false, [6]VersionId{"", "", "", "", "", ""}, [6]string{``, ``, ``, ``, ``, ``}},
		{"bool", false, [6]VersionId{"", "", "", "", "", ""}, [6]string{``, ``, ``, ``, ``, ``}},
		{"absent", true, [6]VersionId{"v40", "v40", "v41", "v40", "v41", "v42"}, [6]string{`v40`, `v40`, `v41`, `v40`, `v41`, `v42`}},
		{"str", true, [6]VersionId{"v3", "v3", "v3", "v3", "v3", "v3"}, [6]string{`v3`, `v3`, `v3`, `v3`, `v3`, `v3`}},
		{"objDef", true, [6]VersionId{"v8", "v6", "v8", "v6", "v6", "v8"}, [6]string{`{"*":"v6","z":"v8"}`, `v6`, `{"*":"v6","z":"v8"}`, `v6`, `v6`, `{"*":"v6","z":"v8"}`}},
		{"objNoDef", true, [6]VersionId{"v8", "", "v8", "", "", "v8"}, [6]string{`{"z":"v8"}`, ``, `{"z":"v8"}`, ``, ``, `{"z":"v8"}`}},
		{"objEmpty", true, [6]VersionId{"", "", "", "", "", ""}, [6]string{`{}`, ``, `{}`, ``, ``, `{}`}},
		{"num", true, [6]VersionId{"", "", "", "", "", ""}, [6]string{``, ``, ``, ``, ``, ``}},
		{"arr", true, [6]VersionId{"", "", "", "", "", ""}, [6]string{``, ``, ``, ``, ``, ``}},
		{"null", true, [6]VersionId{"", "", "", "", "", ""}, [6]string{``, ``, ``, ``, ``, ``}},
		{"bool", true, [6]VersionId{"", "", "", "", "", ""}, [6]string{``, ``, ``, ``, ``, ``}},
	}
	for _, r := range rows {
		for i, slot := range vdSlots {
			ver := vdVerAt(slot[1], vdShapes[r.shape], r.defs)
			path := vdSlotPath(slot)
			t.Run(ver+"/"+vdPathName(path), func(t *testing.T) {
				rec := vdParse(`{"_ver":` + ver + `}`)
				assert.Equal(t, r.get[i], vdGetRecord(rec, path...), "GetRecordVersion")
				assert.Equal(t, r.get[i], vdGet(rec, path...), "getVersion")
				v, sub := vdGate(rec, path...)
				if strings.HasPrefix(r.gate[i], "{") {
					assert.Equal(t, VersionId(""), v, "gateVersion version")
					vdJSONEq(t, r.gate[i], sub, "gateVersion subtree")
				} else {
					assert.Equal(t, VersionId(r.gate[i]), v, "gateVersion version")
					assert.Equal(t, "", sub, "gateVersion subtree")
				}
			})
		}
	}
}

// Writing "v5" per shape and slot: SetRecordVersion, setVersion and
// setVersionNodeAt with a string node all leave the same _ver.
func TestVersionsDirect_WriteMatrix(t *testing.T) {
	rows := []struct {
		shape string
		defs  bool
		want  [6]string // _ver after the write
	}{
		{"absent", false, [6]string{
			`{"a":"v5"}`,             // in: {}
			`{"a":{"b":"v5"}}`,       // in: {}
			`{"a":{"b":"v5"}}`,       // in: {"a":{}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{"b":{}}}
		}},
		{"str", false, [6]string{
			`{"a":"v5"}`,                               // in: {"a":"v3"}
			`{"a":{"*":"v3","b":"v5"}}`,                // in: {"a":"v3"}
			`{"a":{"b":"v5"}}`,                         // in: {"a":{"b":"v3"}}
			`{"a":{"*":"v3","b":{"*":"v3","c":"v5"}}}`, // in: {"a":"v3"}
			`{"a":{"b":{"*":"v3","c":"v5"}}}`,          // in: {"a":{"b":"v3"}}
			`{"a":{"b":{"c":"v5"}}}`,                   // in: {"a":{"b":{"c":"v3"}}}
		}},
		{"objDef", false, [6]string{
			`{"a":"v5"}`,                         // in: {"a":{"*":"v6","z":"v8"}}
			`{"a":{"*":"v6","z":"v8","b":"v5"}}`, // in: {"a":{"*":"v6","z":"v8"}}
			`{"a":{"b":"v5"}}`,                   // in: {"a":{"b":{"*":"v6","z":"v8"}}}
			`{"a":{"*":"v6","z":"v8","b":{"*":"v6","c":"v5"}}}`, // in: {"a":{"*":"v6","z":"v8"}}
			`{"a":{"b":{"*":"v6","z":"v8","c":"v5"}}}`,          // in: {"a":{"b":{"*":"v6","z":"v8"}}}
			`{"a":{"b":{"c":"v5"}}}`,                            // in: {"a":{"b":{"c":{"*":"v6","z":"v8"}}}}
		}},
		{"objNoDef", false, [6]string{
			`{"a":"v5"}`,                      // in: {"a":{"z":"v8"}}
			`{"a":{"z":"v8","b":"v5"}}`,       // in: {"a":{"z":"v8"}}
			`{"a":{"b":"v5"}}`,                // in: {"a":{"b":{"z":"v8"}}}
			`{"a":{"z":"v8","b":{"c":"v5"}}}`, // in: {"a":{"z":"v8"}}
			`{"a":{"b":{"z":"v8","c":"v5"}}}`, // in: {"a":{"b":{"z":"v8"}}}
			`{"a":{"b":{"c":"v5"}}}`,          // in: {"a":{"b":{"c":{"z":"v8"}}}}
		}},
		{"objEmpty", false, [6]string{
			`{"a":"v5"}`,             // in: {"a":{}}
			`{"a":{"b":"v5"}}`,       // in: {"a":{}}
			`{"a":{"b":"v5"}}`,       // in: {"a":{"b":{}}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{"b":{}}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{"b":{"c":{}}}}
		}},
		{"num", false, [6]string{
			`{"a":"v5"}`,             // in: {"a":7}
			`{"a":{"b":"v5"}}`,       // in: {"a":7}
			`{"a":{"b":"v5"}}`,       // in: {"a":{"b":7}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":7}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{"b":7}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{"b":{"c":7}}}
		}},
		{"arr", false, [6]string{
			`{"a":"v5"}`,             // in: {"a":["v9"]}
			`{"a":{"b":"v5"}}`,       // in: {"a":["v9"]}
			`{"a":{"b":"v5"}}`,       // in: {"a":{"b":["v9"]}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":["v9"]}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{"b":["v9"]}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{"b":{"c":["v9"]}}}
		}},
		{"null", false, [6]string{
			`{"a":"v5"}`,             // in: {"a":null}
			`{"a":{"b":"v5"}}`,       // in: {"a":null}
			`{"a":{"b":"v5"}}`,       // in: {"a":{"b":null}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":null}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{"b":null}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{"b":{"c":null}}}
		}},
		{"bool", false, [6]string{
			`{"a":"v5"}`,             // in: {"a":true}
			`{"a":{"b":"v5"}}`,       // in: {"a":true}
			`{"a":{"b":"v5"}}`,       // in: {"a":{"b":true}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":true}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{"b":true}}
			`{"a":{"b":{"c":"v5"}}}`, // in: {"a":{"b":{"c":true}}}
		}},
		{"absent", true, [6]string{
			`{"*":"v40","a":"v5"}`,                                 // in: {"*":"v40"}
			`{"*":"v40","a":{"*":"v40","b":"v5"}}`,                 // in: {"*":"v40"}
			`{"*":"v40","a":{"*":"v41","b":"v5"}}`,                 // in: {"*":"v40","a":{"*":"v41"}}
			`{"*":"v40","a":{"*":"v40","b":{"*":"v40","c":"v5"}}}`, // in: {"*":"v40"}
			`{"*":"v40","a":{"*":"v41","b":{"*":"v41","c":"v5"}}}`, // in: {"*":"v40","a":{"*":"v41"}}
			`{"*":"v40","a":{"*":"v41","b":{"*":"v42","c":"v5"}}}`, // in: {"*":"v40","a":{"*":"v41","b":{"*":"v42"}}}
		}},
		{"str", true, [6]string{
			`{"*":"v40","a":"v5"}`,                                 // in: {"*":"v40","a":"v3"}
			`{"*":"v40","a":{"*":"v3","b":"v5"}}`,                  // in: {"*":"v40","a":"v3"}
			`{"*":"v40","a":{"*":"v41","b":"v5"}}`,                 // in: {"*":"v40","a":{"*":"v41","b":"v3"}}
			`{"*":"v40","a":{"*":"v3","b":{"*":"v3","c":"v5"}}}`,   // in: {"*":"v40","a":"v3"}
			`{"*":"v40","a":{"*":"v41","b":{"*":"v3","c":"v5"}}}`,  // in: {"*":"v40","a":{"*":"v41","b":"v3"}}
			`{"*":"v40","a":{"*":"v41","b":{"*":"v42","c":"v5"}}}`, // in: {"*":"v40","a":{"*":"v41","b":{"*":"v42","c":"v3"}}}
		}},
		{"objDef", true, [6]string{
			`{"*":"v40","a":"v5"}`,                                         // in: {"*":"v40","a":{"*":"v6","z":"v8"}}
			`{"*":"v40","a":{"*":"v6","z":"v8","b":"v5"}}`,                 // in: {"*":"v40","a":{"*":"v6","z":"v8"}}
			`{"*":"v40","a":{"*":"v41","b":"v5"}}`,                         // in: {"*":"v40","a":{"*":"v41","b":{"*":"v6","z":"v8"}}}
			`{"*":"v40","a":{"*":"v6","z":"v8","b":{"*":"v6","c":"v5"}}}`,  // in: {"*":"v40","a":{"*":"v6","z":"v8"}}
			`{"*":"v40","a":{"*":"v41","b":{"*":"v6","z":"v8","c":"v5"}}}`, // in: {"*":"v40","a":{"*":"v41","b":{"*":"v6","z":"v8"}}}
			`{"*":"v40","a":{"*":"v41","b":{"*":"v42","c":"v5"}}}`,         // in: {"*":"v40","a":{"*":"v41","b":{"*":"v42","c":{"*":"v6","z":"v8"}}}}
		}},
		{"objNoDef", true, [6]string{
			`{"*":"v40","a":"v5"}`,                                 // in: {"*":"v40","a":{"z":"v8"}}
			`{"*":"v40","a":{"z":"v8","b":"v5"}}`,                  // in: {"*":"v40","a":{"z":"v8"}}
			`{"*":"v40","a":{"*":"v41","b":"v5"}}`,                 // in: {"*":"v40","a":{"*":"v41","b":{"z":"v8"}}}
			`{"*":"v40","a":{"z":"v8","b":{"c":"v5"}}}`,            // in: {"*":"v40","a":{"z":"v8"}}
			`{"*":"v40","a":{"*":"v41","b":{"z":"v8","c":"v5"}}}`,  // in: {"*":"v40","a":{"*":"v41","b":{"z":"v8"}}}
			`{"*":"v40","a":{"*":"v41","b":{"*":"v42","c":"v5"}}}`, // in: {"*":"v40","a":{"*":"v41","b":{"*":"v42","c":{"z":"v8"}}}}
		}},
		{"objEmpty", true, [6]string{
			`{"*":"v40","a":"v5"}`,                                 // in: {"*":"v40","a":{}}
			`{"*":"v40","a":{"b":"v5"}}`,                           // in: {"*":"v40","a":{}}
			`{"*":"v40","a":{"*":"v41","b":"v5"}}`,                 // in: {"*":"v40","a":{"*":"v41","b":{}}}
			`{"*":"v40","a":{"b":{"c":"v5"}}}`,                     // in: {"*":"v40","a":{}}
			`{"*":"v40","a":{"*":"v41","b":{"c":"v5"}}}`,           // in: {"*":"v40","a":{"*":"v41","b":{}}}
			`{"*":"v40","a":{"*":"v41","b":{"*":"v42","c":"v5"}}}`, // in: {"*":"v40","a":{"*":"v41","b":{"*":"v42","c":{}}}}
		}},
		{"num", true, [6]string{
			`{"*":"v40","a":"v5"}`,                                 // in: {"*":"v40","a":7}
			`{"*":"v40","a":{"b":"v5"}}`,                           // in: {"*":"v40","a":7}
			`{"*":"v40","a":{"*":"v41","b":"v5"}}`,                 // in: {"*":"v40","a":{"*":"v41","b":7}}
			`{"*":"v40","a":{"b":{"c":"v5"}}}`,                     // in: {"*":"v40","a":7}
			`{"*":"v40","a":{"*":"v41","b":{"c":"v5"}}}`,           // in: {"*":"v40","a":{"*":"v41","b":7}}
			`{"*":"v40","a":{"*":"v41","b":{"*":"v42","c":"v5"}}}`, // in: {"*":"v40","a":{"*":"v41","b":{"*":"v42","c":7}}}
		}},
		{"arr", true, [6]string{
			`{"*":"v40","a":"v5"}`,                                 // in: {"*":"v40","a":["v9"]}
			`{"*":"v40","a":{"b":"v5"}}`,                           // in: {"*":"v40","a":["v9"]}
			`{"*":"v40","a":{"*":"v41","b":"v5"}}`,                 // in: {"*":"v40","a":{"*":"v41","b":["v9"]}}
			`{"*":"v40","a":{"b":{"c":"v5"}}}`,                     // in: {"*":"v40","a":["v9"]}
			`{"*":"v40","a":{"*":"v41","b":{"c":"v5"}}}`,           // in: {"*":"v40","a":{"*":"v41","b":["v9"]}}
			`{"*":"v40","a":{"*":"v41","b":{"*":"v42","c":"v5"}}}`, // in: {"*":"v40","a":{"*":"v41","b":{"*":"v42","c":["v9"]}}}
		}},
		{"null", true, [6]string{
			`{"*":"v40","a":"v5"}`,                                 // in: {"*":"v40","a":null}
			`{"*":"v40","a":{"b":"v5"}}`,                           // in: {"*":"v40","a":null}
			`{"*":"v40","a":{"*":"v41","b":"v5"}}`,                 // in: {"*":"v40","a":{"*":"v41","b":null}}
			`{"*":"v40","a":{"b":{"c":"v5"}}}`,                     // in: {"*":"v40","a":null}
			`{"*":"v40","a":{"*":"v41","b":{"c":"v5"}}}`,           // in: {"*":"v40","a":{"*":"v41","b":null}}
			`{"*":"v40","a":{"*":"v41","b":{"*":"v42","c":"v5"}}}`, // in: {"*":"v40","a":{"*":"v41","b":{"*":"v42","c":null}}}
		}},
		{"bool", true, [6]string{
			`{"*":"v40","a":"v5"}`,                                 // in: {"*":"v40","a":true}
			`{"*":"v40","a":{"b":"v5"}}`,                           // in: {"*":"v40","a":true}
			`{"*":"v40","a":{"*":"v41","b":"v5"}}`,                 // in: {"*":"v40","a":{"*":"v41","b":true}}
			`{"*":"v40","a":{"b":{"c":"v5"}}}`,                     // in: {"*":"v40","a":true}
			`{"*":"v40","a":{"*":"v41","b":{"c":"v5"}}}`,           // in: {"*":"v40","a":{"*":"v41","b":true}}
			`{"*":"v40","a":{"*":"v41","b":{"*":"v42","c":"v5"}}}`, // in: {"*":"v40","a":{"*":"v41","b":{"*":"v42","c":true}}}
		}},
	}
	for _, r := range rows {
		for i, slot := range vdSlots {
			in := `{"_ver":` + vdVerAt(slot[1], vdShapes[r.shape], r.defs) + `}`
			want := `{"_ver":` + r.want[i] + `}`
			path := vdSlotPath(slot)
			t.Run(in+"/"+vdPathName(path), func(t *testing.T) {
				rec := vdParse(in)
				vdSetRecord(rec, "v5", path...)
				vdJSONEq(t, want, vdJSON(rec), "SetRecordVersion")

				rec = vdParse(in)
				vdSet(rec, "v5", path...)
				vdJSONEq(t, want, vdJSON(rec), "setVersion")

				rec = vdParse(in)
				vdSetNodeAt(rec, `"v5"`, path...)
				vdJSONEq(t, want, vdJSON(rec), "setVersionNodeAt")
			})
		}
	}
}

// vdMergeEntries are `_ver` entries for key k under {"*":"v3","k":<entry>}.
var vdMergeEntries = map[string]string{
	"strLow":   `"v4"`,
	"strEq":    `"v5"`,
	"strHigh":  `"v7"`,
	"objLow":   `{"*":"v4"}`,
	"objEq":    `{"*":"v5"}`,
	"objHigh":  `{"*":"v7"}`,
	"objMixed": `{"*":"v4","m":"v7"}`,
	"objNoDef": `{"m":"v4"}`,
	"num":      `7`,
	"null":     `null`,
	"arr":      `["v7"]`,
	"bool":     `true`,
}

// Broad write at "v5" over old {"k":{"m":"OM","o":"OO"},"u":"OU"} per entry
// shape at k and incoming value ("" = unset).
func TestVersionsDirect_MergeReplaceMatrix(t *testing.T) {
	const old = `{"k":{"m":"OM","o":"OO"},"u":"OU"}`
	rows := []struct {
		entry string
		val   string
		want  vdMergeOut
	}{
		{"strLow", ``, vdMergeOut{``, `"v5"`, true}},
		{"strLow", `"N"`, vdMergeOut{`"N"`, `"v5"`, true}},
		{"strLow", `{"w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"strLow", `{"k":"NK","w":"NW"}`, vdMergeOut{`{"k":"NK","w":"NW"}`, `"v5"`, true}},
		{"strLow", `{"k":{"m":"NM","n":"NN"},"w":"NW"}`, vdMergeOut{`{"k":{"m":"NM","n":"NN"},"w":"NW"}`, `"v5"`, true}},
		{"strEq", ``, vdMergeOut{`{"k":{"m":"OM","o":"OO"}}`, `{"*":"v5","k":"v5"}`, true}},
		{"strEq", `"N"`, vdMergeOut{`{"k":{"m":"OM","o":"OO"}}`, `{"*":"v5","k":"v5"}`, true}},
		{"strEq", `{"w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","o":"OO"},"w":"NW"}`, `{"*":"v5","k":"v5"}`, true}},
		{"strEq", `{"k":"NK","w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","o":"OO"},"w":"NW"}`, `{"*":"v5","k":"v5"}`, true}},
		{"strEq", `{"k":{"m":"NM","n":"NN"},"w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","o":"OO"},"w":"NW"}`, `{"*":"v5","k":"v5"}`, true}},
		{"strHigh", ``, vdMergeOut{`{"k":{"m":"OM","o":"OO"}}`, `{"*":"v5","k":"v7"}`, true}},
		{"strHigh", `"N"`, vdMergeOut{`{"k":{"m":"OM","o":"OO"}}`, `{"*":"v5","k":"v7"}`, true}},
		{"strHigh", `{"w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","o":"OO"},"w":"NW"}`, `{"*":"v5","k":"v7"}`, true}},
		{"strHigh", `{"k":"NK","w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","o":"OO"},"w":"NW"}`, `{"*":"v5","k":"v7"}`, true}},
		{"strHigh", `{"k":{"m":"NM","n":"NN"},"w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","o":"OO"},"w":"NW"}`, `{"*":"v5","k":"v7"}`, true}},
		{"objLow", ``, vdMergeOut{``, `"v5"`, true}},
		{"objLow", `"N"`, vdMergeOut{`"N"`, `"v5"`, true}},
		{"objLow", `{"w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"objLow", `{"k":"NK","w":"NW"}`, vdMergeOut{`{"k":"NK","w":"NW"}`, `"v5"`, true}},
		{"objLow", `{"k":{"m":"NM","n":"NN"},"w":"NW"}`, vdMergeOut{`{"k":{"m":"NM","n":"NN"},"w":"NW"}`, `"v5"`, true}},
		{"objEq", ``, vdMergeOut{`{"k":{"m":"OM","o":"OO"}}`, `{"*":"v5","k":{"*":"v5"}}`, true}},
		{"objEq", `"N"`, vdMergeOut{`{"k":{"m":"OM","o":"OO"}}`, `{"*":"v5","k":{"*":"v5"}}`, true}},
		{"objEq", `{"w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","o":"OO"},"w":"NW"}`, `{"*":"v5","k":{"*":"v5"}}`, true}},
		{"objEq", `{"k":"NK","w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","o":"OO"},"w":"NW"}`, `{"*":"v5","k":{"*":"v5"}}`, true}},
		{"objEq", `{"k":{"m":"NM","n":"NN"},"w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","o":"OO"},"w":"NW"}`, `{"*":"v5","k":{"*":"v5"}}`, true}},
		{"objHigh", ``, vdMergeOut{`{"k":{"m":"OM","o":"OO"}}`, `{"*":"v5","k":{"*":"v7"}}`, true}},
		{"objHigh", `"N"`, vdMergeOut{`{"k":{"m":"OM","o":"OO"}}`, `{"*":"v5","k":{"*":"v7"}}`, true}},
		{"objHigh", `{"w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","o":"OO"},"w":"NW"}`, `{"*":"v5","k":{"*":"v7"}}`, true}},
		{"objHigh", `{"k":"NK","w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","o":"OO"},"w":"NW"}`, `{"*":"v5","k":{"*":"v7"}}`, true}},
		{"objHigh", `{"k":{"m":"NM","n":"NN"},"w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","o":"OO"},"w":"NW"}`, `{"*":"v5","k":{"*":"v7"}}`, true}},
		{"objMixed", ``, vdMergeOut{`{"k":{"m":"OM"}}`, `{"*":"v5","k":{"*":"v5","m":"v7"}}`, true}},
		{"objMixed", `"N"`, vdMergeOut{`{"k":{"m":"OM"}}`, `{"*":"v5","k":{"*":"v5","m":"v7"}}`, true}},
		{"objMixed", `{"w":"NW"}`, vdMergeOut{`{"k":{"m":"OM"},"w":"NW"}`, `{"*":"v5","k":{"*":"v5","m":"v7"}}`, true}},
		{"objMixed", `{"k":"NK","w":"NW"}`, vdMergeOut{`{"k":{"m":"OM"},"w":"NW"}`, `{"*":"v5","k":{"*":"v5","m":"v7"}}`, true}},
		{"objMixed", `{"k":{"m":"NM","n":"NN"},"w":"NW"}`, vdMergeOut{`{"k":{"m":"OM","n":"NN"},"w":"NW"}`, `{"*":"v5","k":{"*":"v5","m":"v7"}}`, true}},
		{"objNoDef", ``, vdMergeOut{``, `"v5"`, true}},
		{"objNoDef", `"N"`, vdMergeOut{`"N"`, `"v5"`, true}},
		{"objNoDef", `{"w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"objNoDef", `{"k":"NK","w":"NW"}`, vdMergeOut{`{"k":"NK","w":"NW"}`, `"v5"`, true}},
		{"objNoDef", `{"k":{"m":"NM","n":"NN"},"w":"NW"}`, vdMergeOut{`{"k":{"m":"NM","n":"NN"},"w":"NW"}`, `"v5"`, true}},
		{"num", ``, vdMergeOut{``, `"v5"`, true}},
		{"num", `"N"`, vdMergeOut{`"N"`, `"v5"`, true}},
		{"num", `{"w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"num", `{"k":"NK","w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"num", `{"k":{"m":"NM","n":"NN"},"w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"null", ``, vdMergeOut{``, `"v5"`, true}},
		{"null", `"N"`, vdMergeOut{`"N"`, `"v5"`, true}},
		{"null", `{"w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"null", `{"k":"NK","w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"null", `{"k":{"m":"NM","n":"NN"},"w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"arr", ``, vdMergeOut{``, `"v5"`, true}},
		{"arr", `"N"`, vdMergeOut{`"N"`, `"v5"`, true}},
		{"arr", `{"w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"arr", `{"k":"NK","w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"arr", `{"k":{"m":"NM","n":"NN"},"w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"bool", ``, vdMergeOut{``, `"v5"`, true}},
		{"bool", `"N"`, vdMergeOut{`"N"`, `"v5"`, true}},
		{"bool", `{"w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"bool", `{"k":"NK","w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
		{"bool", `{"k":{"m":"NM","n":"NN"},"w":"NW"}`, vdMergeOut{`{"w":"NW"}`, `"v5"`, true}},
	}
	for _, r := range rows {
		ver := `{"*":"v3","k":` + vdMergeEntries[r.entry] + `}`
		t.Run(r.entry+"/"+r.val, func(t *testing.T) {
			got := vdMergeReplace(vdMergeIn{old: old, ver: ver, val: r.val, v: "v5"})
			vdJSONEq(t, r.want.val, got.val, "value")
			vdJSONEq(t, r.want.ver, got.ver, "ver")
			assert.Equal(t, r.want.changed, got.changed, "changed")
		})
	}
}

// gatedSet {"z":"N","x":"X"} and gatedUnset at "v5" over
// {"a":{"b":{"c":{"z":"Z","y":"Y"}}}} per _ver template, with R stored as
// v3, v5 and v7 (lower, equal, higher).
func TestVersionsDirect_GatedMatrix(t *testing.T) {
	const body = `{"a":{"b":{"c":{"z":"Z","y":"Y"}}}`
	stored := [3]string{"v3", "v5", "v7"}
	rows := []struct {
		ver  string
		path []string
		want [3][2]string // per stored version: after set, after unset
	}{
		{`{"a":R}`, vdP("a"), [3][2]string{
			{`{"a":{"z":"N","x":"X"},"_ver":{"a":"v5"}}`, `{"_ver":{"a":"v5"}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":"v5"}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":"v5"}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":"v7"}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":"v7"}}`},
		}},
		{`{"*":R}`, vdP("a"), [3][2]string{
			{`{"a":{"z":"N","x":"X"},"_ver":{"*":"v3","a":"v5"}}`, `{"_ver":{"*":"v3","a":"v5"}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v5"}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v5"}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v7"}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v7"}}`},
		}},
		{`{"a":{"*":R,"b":"v7"}}`, vdP("a"), [3][2]string{
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}},"z":"N","x":"X"},"_ver":{"a":{"*":"v5","b":"v7"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v5","b":"v7"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v5","b":"v7"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v5","b":"v7"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v7","b":"v7"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v7","b":"v7"}}}`},
		}},
		{`{"a":{"*":"v3","b":R}}`, vdP("a"), [3][2]string{
			{`{"a":{"z":"N","x":"X"},"_ver":{"a":"v5"}}`, `{"_ver":{"a":"v5"}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}},"z":"N","x":"X"},"_ver":{"a":{"*":"v5","b":"v5"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v5","b":"v5"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}},"z":"N","x":"X"},"_ver":{"a":{"*":"v5","b":"v7"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v5","b":"v7"}}}`},
		}},
		{`{"a":{"b":R}}`, vdP("a", "b"), [3][2]string{
			{`{"a":{"b":{"z":"N","x":"X"}},"_ver":{"a":{"b":"v5"}}}`, `{"a":{},"_ver":{"a":{"b":"v5"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":"v5"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":"v5"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":"v7"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":"v7"}}}`},
		}},
		{`{"*":"v7","a":{"b":R}}`, vdP("a", "b"), [3][2]string{
			{`{"a":{"b":{"z":"N","x":"X"}},"_ver":{"*":"v7","a":{"b":"v5"}}}`, `{"a":{},"_ver":{"*":"v7","a":{"b":"v5"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v7","a":{"b":"v5"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v7","a":{"b":"v5"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v7","a":{"b":"v7"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v7","a":{"b":"v7"}}}`},
		}},
		{`{"a":R}`, vdP("a", "b"), [3][2]string{
			{`{"a":{"b":{"z":"N","x":"X"}},"_ver":{"a":{"*":"v3","b":"v5"}}}`, `{"a":{},"_ver":{"a":{"*":"v3","b":"v5"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":"v5"}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":"v5"}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":"v7"}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":"v7"}}`},
		}},
		{`{"*":R}`, vdP("a", "b"), [3][2]string{
			{`{"a":{"b":{"z":"N","x":"X"}},"_ver":{"*":"v3","a":{"*":"v3","b":"v5"}}}`, `{"a":{},"_ver":{"*":"v3","a":{"*":"v3","b":"v5"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v5"}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v5"}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v7"}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v7"}}`},
		}},
		{`{"a":{"*":R}}`, vdP("a", "b"), [3][2]string{
			{`{"a":{"b":{"z":"N","x":"X"}},"_ver":{"a":{"*":"v3","b":"v5"}}}`, `{"a":{},"_ver":{"a":{"*":"v3","b":"v5"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v5"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v5"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v7"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v7"}}}`},
		}},
		{`{"a":{"b":{"*":R,"c":"v7"}}}`, vdP("a", "b"), [3][2]string{
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"},"z":"N","x":"X"}},"_ver":{"a":{"b":{"*":"v5","c":"v7"}}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"*":"v5","c":"v7"}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"*":"v5","c":"v7"}}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"*":"v5","c":"v7"}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"*":"v7","c":"v7"}}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"*":"v7","c":"v7"}}}}`},
		}},
		{`{"a":{"b":{"*":"v3","c":R}}}`, vdP("a", "b"), [3][2]string{
			{`{"a":{"b":{"z":"N","x":"X"}},"_ver":{"a":{"b":"v5"}}}`, `{"a":{},"_ver":{"a":{"b":"v5"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"},"z":"N","x":"X"}},"_ver":{"a":{"b":{"*":"v5","c":"v5"}}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"*":"v5","c":"v5"}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"},"z":"N","x":"X"}},"_ver":{"a":{"b":{"*":"v5","c":"v7"}}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"*":"v5","c":"v7"}}}}`},
		}},
		{`{"a":{"b":{"c":R}}}`, vdP("a", "b", "c"), [3][2]string{
			{`{"a":{"b":{"c":{"z":"N","x":"X"}}},"_ver":{"a":{"b":{"c":"v5"}}}}`, `{"a":{"b":{}},"_ver":{"a":{"b":{"c":"v5"}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"c":"v5"}}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"c":"v5"}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"c":"v7"}}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"c":"v7"}}}}`},
		}},
		{`{"a":R}`, vdP("a", "b", "c"), [3][2]string{
			{`{"a":{"b":{"c":{"z":"N","x":"X"}}},"_ver":{"a":{"*":"v3","b":{"*":"v3","c":"v5"}}}}`, `{"a":{"b":{}},"_ver":{"a":{"*":"v3","b":{"*":"v3","c":"v5"}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":"v5"}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":"v5"}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":"v7"}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":"v7"}}`},
		}},
		{`{"a":{"b":R}}`, vdP("a", "b", "c"), [3][2]string{
			{`{"a":{"b":{"c":{"z":"N","x":"X"}}},"_ver":{"a":{"b":{"*":"v3","c":"v5"}}}}`, `{"a":{"b":{}},"_ver":{"a":{"b":{"*":"v3","c":"v5"}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":"v5"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":"v5"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":"v7"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":"v7"}}}`},
		}},
		{`{"*":R}`, vdP("a", "b", "c"), [3][2]string{
			{`{"a":{"b":{"c":{"z":"N","x":"X"}}},"_ver":{"*":"v3","a":{"*":"v3","b":{"*":"v3","c":"v5"}}}}`, `{"a":{"b":{}},"_ver":{"*":"v3","a":{"*":"v3","b":{"*":"v3","c":"v5"}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v5"}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v5"}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v7"}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"*":"v7"}}`},
		}},
		{`{"a":{"*":R}}`, vdP("a", "b", "c"), [3][2]string{
			{`{"a":{"b":{"c":{"z":"N","x":"X"}}},"_ver":{"a":{"*":"v3","b":{"*":"v3","c":"v5"}}}}`, `{"a":{"b":{}},"_ver":{"a":{"*":"v3","b":{"*":"v3","c":"v5"}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v5"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v5"}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v7"}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"*":"v7"}}}`},
		}},
		{`{"a":{"b":{"*":R}}}`, vdP("a", "b", "c"), [3][2]string{
			{`{"a":{"b":{"c":{"z":"N","x":"X"}}},"_ver":{"a":{"b":{"*":"v3","c":"v5"}}}}`, `{"a":{"b":{}},"_ver":{"a":{"b":{"*":"v3","c":"v5"}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"*":"v5"}}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"*":"v5"}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"*":"v7"}}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"*":"v7"}}}}`},
		}},
		{`{"a":{"b":{"c":{"*":R,"z":"v7"}}}}`, vdP("a", "b", "c"), [3][2]string{
			{`{"a":{"b":{"c":{"z":"Z","x":"X"}}},"_ver":{"a":{"b":{"c":{"*":"v5","z":"v7"}}}}}`, `{"a":{"b":{"c":{"z":"Z"}}},"_ver":{"a":{"b":{"c":{"*":"v5","z":"v7"}}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"c":{"*":"v5","z":"v7"}}}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"c":{"*":"v5","z":"v7"}}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"c":{"*":"v7","z":"v7"}}}}}`, `{"a":{"b":{"c":{"z":"Z","y":"Y"}}},"_ver":{"a":{"b":{"c":{"*":"v7","z":"v7"}}}}}`},
		}},
		{`{"a":{"b":{"c":{"*":"v3","z":R}}}}`, vdP("a", "b", "c"), [3][2]string{
			{`{"a":{"b":{"c":{"z":"N","x":"X"}}},"_ver":{"a":{"b":{"c":"v5"}}}}`, `{"a":{"b":{}},"_ver":{"a":{"b":{"c":"v5"}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","x":"X"}}},"_ver":{"a":{"b":{"c":{"*":"v5","z":"v5"}}}}}`, `{"a":{"b":{"c":{"z":"Z"}}},"_ver":{"a":{"b":{"c":{"*":"v5","z":"v5"}}}}}`},
			{`{"a":{"b":{"c":{"z":"Z","x":"X"}}},"_ver":{"a":{"b":{"c":{"*":"v5","z":"v7"}}}}}`, `{"a":{"b":{"c":{"z":"Z"}}},"_ver":{"a":{"b":{"c":{"*":"v5","z":"v7"}}}}}`},
		}},
	}
	for _, r := range rows {
		for i, s := range stored {
			in := body + `,"_ver":` + strings.ReplaceAll(r.ver, "R", `"`+s+`"`) + `}`
			t.Run(in+"/"+vdPathName(r.path), func(t *testing.T) {
				rec := vdParse(in)
				vdGatedSet(rec, "v5", r.path, `{"z":"N","x":"X"}`)
				vdJSONEq(t, r.want[i][0], vdJSON(rec), "gatedSet")

				rec = vdParse(in)
				vdGatedUnset(rec, "v5", r.path...)
				vdJSONEq(t, r.want[i][1], vdJSON(rec), "gatedUnset")
			})
		}
	}
}
