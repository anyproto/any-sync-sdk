package tla_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
	"github.com/anyproto/any-sync-sdk/internal/schema"
)

// Regenerate with: go test ./tla -run Conformance -update
// It needs tlx, the only checker whose dump format parseTLA is known to read;
// $TLA_CHECK overrides the command, default "tlx check".
var updateConformance = flag.Bool("update", false, "rebuild testdata/conformance.gz from the TLA+ models")

const conformanceFile = "testdata/conformance.gz"

type conformCase struct {
	cfg, spec, start string
	reg              crdt.HandlerReg
	root             []crdt.Op // applied as change v0 before every path; nil starts from no row
	set              bool      // the model holds one declared set field, "tags"
	unordered        bool      // model arrays are sets
	nested           bool      // set, with the field inside the object "meta"
}

func conformCases() []conformCase {
	dyn := crdt.HandlerReg{Name: testDS, Handler: crdt.DefaultHandler{}, Schema: schema.Dataset{Dynamic: true}}
	declared := dyn
	declared.Schema.Fields = []schema.Field{{Id: "tags", Schema: schema.Leaf(schema.KindArray)}}
	inObject := declared
	inObject.Schema.Fields = append(slices.Clone(declared.Schema.Fields), schema.Field{Id: "meta", Schema: &schema.Schema{
		Kind:       schema.KindObject,
		Properties: map[string]*schema.Schema{"tags": schema.Leaf(schema.KindArray), "note": schema.Leaf(schema.KindString)},
	}})
	const live, absent = `{"_ver":{"id":"v0"}}`, "null"
	return []conformCase{
		{cfg: "ConformNested", spec: "ConformConvergence", start: live, reg: dyn, root: []crdt.Op{}},
		{cfg: "ConformDeep", spec: "ConformConvergence", start: live, reg: dyn, root: []crdt.Op{}},
		{cfg: "ConformPairs", spec: "ConformConvergence", start: live, reg: dyn, root: []crdt.Op{}},
		{cfg: "ConformMulti", spec: "ConformConvergence", start: live, reg: dyn, root: []crdt.Op{}},
		{cfg: "ConformLifecycle", spec: "ConformDAG", start: absent, reg: dyn, unordered: true},
		{cfg: "ConformOps", spec: "ConformDAG", start: absent, reg: dyn, unordered: true},
		{cfg: "ConformSet", spec: "ConformSet", start: live, reg: declared, root: []crdt.Op{}, set: true},
		{cfg: "ConformNestedSet", spec: "ConformNestedSet", start: live, reg: inObject, root: []crdt.Op{}, set: true, nested: true},
	}
}

// TestTLC_Conformance runs every transition the record models can take on a
// real Controller and compares the stored row: content, _ver, _ver.id,
// _traces, _deletedAt and, for declared sets, array order. A state's first
// path stands for all of them, since equal rows take equal steps.
func TestTLC_Conformance(t *testing.T) {
	models := modelsHash(t)
	if *updateConformance {
		writeConformance(t, models)
	}
	hash, tables := readConformance(t)
	require.Equal(t, hash, models, "a .tla model or Conform*.cfg changed: rerun with -update")
	for _, tc := range conformCases() {
		t.Run(tc.cfg, func(t *testing.T) {
			t.Parallel()
			steps := tables[tc.cfg]
			require.NotEmpty(t, steps)
			r := newConformRunner(t, tc)
			require.Equal(t, tc.start, r.run(nil))
			paths := map[string][]string{tc.start: {}}
			queue := []string{tc.start}
			total, bad := 0, 0
			for ; len(queue) > 0; queue = queue[1:] {
				pre := queue[0]
				for _, s := range steps[pre] {
					total++
					path := append(slices.Clone(paths[pre]), s.change)
					if got := r.run(path); got != s.post {
						if bad++; bad <= 5 {
							t.Errorf("row    %s\nchange %s\nmodel  %s\ngo     %s\npath   %s", pre, s.change, s.post, got, paths[pre])
						}
						continue
					}
					if _, seen := paths[s.post]; !seen {
						paths[s.post] = path
						queue = append(queue, s.post)
					}
				}
			}
			t.Logf("%d transitions over %d rows, %d differ", total, len(paths), bad)
			if bad == 0 {
				require.Len(t, paths, len(rowsOf(steps)), "unreached model rows")
			}
		})
	}
}

type conformStep struct{ change, post string }

func rowsOf(steps map[string][]conformStep) map[string]struct{} {
	rows := map[string]struct{}{}
	for pre, ss := range steps {
		rows[pre] = struct{}{}
		for _, s := range ss {
			rows[s.post] = struct{}{}
		}
	}
	return rows
}

// ---------------------------------------------------------------------------
// Go side
// ---------------------------------------------------------------------------

type modelOp struct {
	Type    string   `json:"t"`
	Path    []string `json:"p"`
	Payload any      `json:"x"`
}

type modelChange struct {
	Version int       `json:"v"`
	Upsert  bool      `json:"upsert"`
	Trace   bool      `json:"trace"`
	Ops     []modelOp `json:"ops"`
}

type conformRunner struct {
	t       *testing.T
	tc      conformCase
	c       *crdt.Controller
	a       *anyenc.Arena
	elems   map[string]string // declared-set element hash -> element
	changes map[string]crdt.Change
	n       int
}

func newConformRunner(t *testing.T, tc conformCase) *conformRunner {
	ctx := context.Background()
	db, err := anystore.Open(ctx, ":memory:", &anystore.Config{InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	c, err := crdt.NewController(ctx, "obj1", db, tc.reg)
	require.NoError(t, err)
	r := &conformRunner{t: t, tc: tc, c: c, a: &anyenc.Arena{}, changes: map[string]crdt.Change{}}
	if tc.set {
		r.elems = map[string]string{}
		for _, e := range []string{"a", "b", "c"} {
			ch := makeChange("v1", true, 1, nil, crdt.Op{Type: crdt.OpAddToSet, Path: []string{"tags"}, Payload: r.a.NewString(e)})
			ch.Records[0].Id = "elem-" + e
			require.NoError(t, c.ApplyChange(ctx, ch))
			node, _ := anyencToGo(c.Get(ctx, testDS, "elem-"+e).Get(crdt.VersionsKey, "tags")).(map[string]any)
			for k := range node {
				if k != "." {
					r.elems[k] = "#" + e
				}
			}
		}
		require.Len(t, r.elems, 3)
	}
	return r
}

// run applies path to a fresh record and returns the stored row.
func (r *conformRunner) run(path []string) string {
	ctx := context.Background()
	r.n++
	id := "r" + strconv.Itoa(r.n)
	if r.tc.root != nil {
		root := makeChange("v0", true, 0, nil, r.tc.root...)
		root.Records[0].Id = id
		require.NoError(r.t, r.c.ApplyChange(ctx, root))
	}
	for _, s := range path {
		ch := r.change(s)
		ch.Records = []crdt.RecordChange{{Id: id, Upsert: ch.Records[0].Upsert, Ops: ch.Records[0].Ops}}
		require.NoError(r.t, r.c.ApplyChange(ctx, ch))
	}
	return r.row(r.c.Get(ctx, testDS, id))
}

func (r *conformRunner) change(s string) crdt.Change {
	if ch, ok := r.changes[s]; ok {
		return ch
	}
	var m modelChange
	require.NoError(r.t, json.Unmarshal([]byte(s), &m))
	var traces []string
	if m.Trace {
		traces = []string{"t" + strconv.Itoa(m.Version)}
	}
	ops := make([]crdt.Op, len(m.Ops))
	for i, o := range m.Ops {
		ops[i] = crdt.Op{Type: crdt.OpType(o.Type), Path: o.Path, Payload: r.value(o.Payload)}
	}
	ch := makeChange(crdt.VersionId("v"+strconv.Itoa(m.Version)), m.Upsert, int64(m.Version), traces, ops...)
	r.changes[s] = ch
	return ch
}

func (r *conformRunner) value(x any) *anyenc.Value {
	switch x := x.(type) {
	case string:
		return r.a.NewString(x)
	case float64:
		return r.a.NewNumberFloat64(x)
	case []any:
		arr := r.a.NewArray()
		for i, it := range x {
			arr.SetArrayItem(i, r.value(it))
		}
		return arr
	case map[string]any:
		obj := r.a.NewObject()
		for k, v := range x {
			obj.Set(k, r.value(v))
		}
		return obj
	}
	return nil
}

// row renders a stored row the way modelRow renders a model record.
func (r *conformRunner) row(v *anyenc.Value) string {
	if v == nil {
		return "null"
	}
	m := anyencToGo(v).(map[string]any)
	delete(m, crdt.IdField)
	if at := v.Get(crdt.DeletedAtField); at != nil {
		ms, err := at.DateTimeMillis()
		require.NoError(r.t, err)
		m[crdt.DeletedAtField] = float64(ms / 1000)
	}
	ver := m[crdt.VersionsKey].(map[string]any)
	if meta, ok := ver["meta"].(map[string]any); ok && r.tc.nested {
		ver = meta
	}
	if set, ok := ver["tags"].(map[string]any); ok && r.tc.set {
		for hash, elem := range r.elems {
			if ver, ok := set[hash]; ok {
				delete(set, hash)
				set[elem] = ver
			}
		}
	}
	if tags, ok := m["tags"].([]any); ok && r.tc.unordered {
		slices.SortFunc(tags, func(a, b any) int { return strings.Compare(a.(string), b.(string)) })
	}
	return toJSON(r.t, m)
}

func toJSON(t *testing.T, v any) string {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	require.NoError(t, enc.Encode(v))
	return strings.TrimSuffix(b.String(), "\n")
}

// ---------------------------------------------------------------------------
// Model side: checker dump -> transition tables
// ---------------------------------------------------------------------------

var (
	tlaComment   = regexp.MustCompile(`(?s)\s*(\(\*.*?\*\)|\\\*[^\n]*)`)
	dumpState    = regexp.MustCompile(`(?m)^State \d+:.*\n`)
	dumpVariable = regexp.MustCompile(`(?m)^/\\ (\w+) = (.*)$`)
)

// modelsHash ignores comments: they don't change a transition.
func modelsHash(t *testing.T) string {
	h := sha256.New()
	files := []string{"CRDTModel.tla", "CRDTConvergence.tla", "CRDTDAG.tla", "OrderedSetCheck4.tla", "NestedSetCheck.tla"}
	more, err := filepath.Glob("Conform*")
	require.NoError(t, err)
	for _, f := range append(files, more...) {
		b, err := os.ReadFile(f)
		require.NoError(t, err)
		b = tlaComment.ReplaceAll(b, nil)
		fmt.Fprintf(h, "%s %d\n%s", f, len(b), b)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// writeConformance stores each table as its rows, its changes and index triples.
func writeConformance(t *testing.T, models string) {
	var out bytes.Buffer
	fmt.Fprintln(&out, models)
	for _, tc := range conformCases() {
		dump := filepath.Join(t.TempDir(), tc.cfg)
		cmd := strings.Fields(os.Getenv("TLA_CHECK"))
		if len(cmd) == 0 {
			cmd = []string{"tlx", "check"}
		}
		cmd = append(cmd, tc.spec+".tla", "-config", tc.cfg+".cfg", "-dump", dump)
		if strings.Contains(cmd[0], "tlx") {
			cmd = append(cmd, "-tlc") // no symmetry or projection: the dump must hold every state
		}
		log, err := exec.Command(cmd[0], cmd[1:]...).CombinedOutput()
		require.NoErrorf(t, err, "%s", log)
		raw, err := os.ReadFile(dump + ".dump")
		require.NoError(t, err)

		rows, changes, triples := map[string]int{}, map[string]int{}, map[string]struct{}{}
		var rowList, changeList []string
		index := func(m map[string]int, list *[]string, s string) int {
			i, ok := m[s]
			if !ok {
				i = len(m)
				m[s] = i
				*list = append(*list, s)
			}
			return i
		}
		states := dumpState.Split(string(raw), -1)[1:]
		slices.Sort(states) // the checker's order varies between runs
		for _, st := range states {
			vars := map[string]any{}
			for _, ln := range dumpVariable.FindAllStringSubmatch(st, -1) {
				if ln[1] == "pre" || ln[1] == "ev" || ln[1] == "rec" {
					vars[ln[1]] = parseTLA(ln[2])
				}
			}
			ch, ok := vars["ev"].(map[string]any)["ch"]
			if !ok {
				continue
			}
			triples[fmt.Sprint(
				index(rows, &rowList, toJSON(t, modelRow(vars["pre"].(map[string]any), tc))),
				index(changes, &changeList, toJSON(t, modelChangeOf(ch.(map[string]any), tc))),
				index(rows, &rowList, toJSON(t, modelRow(vars["rec"].(map[string]any), tc))))] = struct{}{}
		}
		fmt.Fprintln(&out, tc.cfg, len(rowList), len(changeList), len(triples))
		for _, s := range append(rowList, changeList...) {
			fmt.Fprintln(&out, s)
		}
		for _, s := range slices.Sorted(func(yield func(string) bool) {
			for s := range triples {
				if !yield(s) {
					return
				}
			}
		}) {
			fmt.Fprintln(&out, s)
		}
	}
	var gz bytes.Buffer
	w, err := gzip.NewWriterLevel(&gz, gzip.BestCompression)
	require.NoError(t, err)
	_, err = w.Write(out.Bytes())
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, os.MkdirAll(filepath.Dir(conformanceFile), 0o755))
	require.NoError(t, os.WriteFile(conformanceFile, gz.Bytes(), 0o644))
}

func readConformance(t *testing.T) (models string, tables map[string]map[string][]conformStep) {
	f, err := os.Open(conformanceFile)
	require.NoError(t, err)
	defer f.Close()
	gz, err := gzip.NewReader(f)
	require.NoError(t, err)
	raw, err := io.ReadAll(gz)
	require.NoError(t, err)
	require.NoError(t, gz.Close())
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	models, lines = lines[0], lines[1:]
	tables = map[string]map[string][]conformStep{}
	for len(lines) > 0 {
		var name string
		var nr, nc, nt int
		_, err := fmt.Sscan(lines[0], &name, &nr, &nc, &nt)
		require.NoError(t, err)
		rows, changes, triples := lines[1:1+nr], lines[1+nr:1+nr+nc], lines[1+nr+nc:1+nr+nc+nt]
		lines = lines[1+nr+nc+nt:]
		steps := map[string][]conformStep{}
		for _, s := range triples {
			var a, c, b int
			_, err := fmt.Sscan(s, &a, &c, &b)
			require.NoError(t, err)
			steps[rows[a]] = append(steps[rows[a]], conformStep{change: changes[c], post: rows[b]})
		}
		tables[name] = steps
	}
	return models, tables
}

func version(n any) string { return "v" + strconv.Itoa(n.(int)) }

// modelRow renders a model record as the row the Controller stores.
func modelRow(m map[string]any, tc conformCase) any {
	out := map[string]any{}
	ver := map[string]any{}
	switch {
	case tc.nested: // NestedSetCheck's object: a child version equal to meta's own is compacted away
		own := m["own"].(int)
		meta, entry := map[string]any{}, map[string]any{}
		putSet(meta, entry, m["tags"].(map[string]any), own)
		if m["note"] != "" {
			meta["note"] = m["note"]
		}
		if m["noteV"] != own {
			entry["note"] = version(m["noteV"])
		}
		if m["meta"].(bool) {
			out["meta"] = meta
		}
		ver["id"] = "v0"
		if len(entry) > 0 && own > 0 {
			entry["*"] = version(own)
		}
		if len(entry) > 0 {
			ver["meta"] = entry
		} else if own > 0 {
			ver["meta"] = version(own)
		}
	case tc.set: // OrderedSetCheck4's field state
		ver["id"] = "v0"
		putSet(out, ver, m, 0)
	case m["state"] == "absent":
		return nil
	default:
		if m["state"] == "tomb" {
			out[crdt.DeletedAtField] = m["deletedAt"]
		} else {
			out = modelValue(m["doc"].(map[string]any)).(map[string]any)
		}
		ver = modelVer(m["ver"].(map[string]any)).(map[string]any)
		if traces := tlaMap(m["traces"]); len(traces) > 0 {
			tr := map[string]any{}
			for v := range traces {
				tr["v"+v] = []string{"t" + v}
			}
			out[crdt.TracesKey] = tr
		}
	}
	out[crdt.VersionsKey] = ver
	return out
}

// putSet adds a declared array and its version, unless that is the inherited one.
func putSet(doc, ver, m map[string]any, inherited int) {
	if m["present"].(bool) {
		doc["tags"] = m["arr"]
	}
	if m["verKind"] == "set" {
		node := map[string]any{".": ""}
		if m["base"] != 0 {
			node["."] = version(m["base"])
		}
		for e, v := range tlaMap(m["em"]) {
			node["#"+e] = version(v)
		}
		ver["tags"] = node
	} else if m["base"] != inherited {
		ver["tags"] = version(m["base"])
	}
}

func modelVer(n map[string]any) any {
	if n["kind"] == "str" {
		return version(n["v"])
	}
	out := map[string]any{}
	for k, v := range tlaMap(n["m"]) {
		out[k] = modelVer(v.(map[string]any))
	}
	return out
}

func modelValue(v map[string]any) any {
	switch v["kind"] {
	case "scalar":
		return v["s"]
	case "num":
		return v["n"]
	case "set":
		items := []string{}
		for _, e := range v["set"].([]any) {
			items = append(items, e.(string))
		}
		slices.Sort(items)
		return items
	case "obj":
		out := map[string]any{}
		for k, x := range tlaMap(v["m"]) {
			out[k] = modelValue(x.(map[string]any))
		}
		return out
	}
	return nil
}

func modelChangeOf(ch map[string]any, tc conformCase) modelChange {
	out := modelChange{Version: ch["v"].(int)}
	out.Upsert, _ = ch["upsert"].(bool)
	out.Trace, _ = ch["hasTrace"].(bool)
	setOps := map[any]string{"set": "$set", "unset": "$unset", "add": "$addToSet", "pull": "$pull",
		"setMeta": "$set", "unsetMeta": "$unset", "note": "$set"}
	for _, x := range ch["ops"].([]any) {
		op := x.(map[string]any)
		if typ, ok := setOps[op["kind"]]; ok {
			payload := op["elem"]
			if payload == nil {
				payload = op["seq"]
			}
			path := []string{"tags"}
			switch op["kind"] {
			case "setMeta":
				obj := map[string]any{}
				if op["hasTags"].(bool) {
					obj["tags"] = op["seq"]
				}
				if op["note"] != "" {
					obj["note"] = op["note"]
				}
				path, payload = nil, obj
			case "unsetMeta":
				path = nil
			case "note":
				path, payload = []string{"note"}, op["val"]
			}
			if tc.nested {
				path = append([]string{"meta"}, path...)
			}
			out.Ops = append(out.Ops, modelOp{Type: typ, Path: path, Payload: payload})
			continue
		}
		var path []string
		for _, p := range op["path"].([]any) {
			path = append(path, p.(string))
		}
		out.Ops = append(out.Ops, modelOp{Type: op["type"].(string), Path: path, Payload: modelValue(op["val"].(map[string]any))})
	}
	return out
}

// tlaMap returns a function value by string key; the checker prints one whose
// domain is 1..n as a sequence.
func tlaMap(v any) map[string]any {
	switch v := v.(type) {
	case map[string]any:
		return v
	case []any:
		out := map[string]any{}
		for i, x := range v {
			out[strconv.Itoa(i+1)] = x
		}
		return out
	}
	return nil
}

var tlaToken = regexp.MustCompile(`<<|>>|\|->|:>|@@|[\[\]{}(),]|"[^"]*"|-?\d+|\w+`)

// parseTLA parses a value as TLC prints it: records and functions become maps,
// sequences and sets become slices.
func parseTLA(s string) any {
	toks := tlaToken.FindAllString(s, -1)
	next := func() string { t := toks[0]; toks = toks[1:]; return t }
	var value func() any
	list := func(end string) any {
		out := []any{}
		for toks[0] != end {
			if out = append(out, value()); toks[0] == "," {
				next()
			}
		}
		next()
		return out
	}
	mapping := func(end string) any {
		out := map[string]any{}
		for {
			key := strings.Trim(next(), `"`)
			next() // |-> or :>
			out[key] = value()
			if next() == end {
				return out
			}
		}
	}
	value = func() any {
		switch t := next(); t {
		case "<<":
			return list(">>")
		case "{":
			return list("}")
		case "[":
			return mapping("]")
		case "(":
			return mapping(")")
		case "TRUE", "FALSE":
			return t == "TRUE"
		default:
			if n, err := strconv.Atoi(t); err == nil {
				return n
			}
			return strings.Trim(t, `"`)
		}
	}
	return value()
}
