package crdt

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

var updateCorpus = flag.Bool("update", false, "rewrite the apply corpus golden files")

const (
	corpusSeeds     = 5000
	corpusDumpSeeds = 50

	corpusObject     = "obj1"
	corpusSpace      = "space1"
	corpusBlocks     = "blocks"
	corpusNotes      = "notes"
	corpusObjs       = "objs"
	corpusShared     = "objects"
	corpusSharedColl = "space_objects"
)

var (
	corpusHashFile = filepath.Join("testdata", "apply_corpus.sha256")
	corpusDumpFile = filepath.Join("testdata", "apply_corpus_dumps.txt")
)

// corpusNotesSchema declares one field of every scope; undeclared heads
// are rejected.
var corpusNotesSchema = schema.Dataset{Fields: []schema.Field{
	{Id: "a", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeSynced},
	{Id: "x", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeSynced},
	{Id: "l", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeLocal},
	{Id: "acc", Schema: schema.Leaf(schema.KindString), Scope: schema.ScopeAccount},
	{Id: "cr", Schema: schema.Leaf(schema.KindNumber), Scope: schema.ScopeDerived},
	{Id: "mt", Schema: schema.Leaf(schema.KindNumber), Scope: schema.ScopeDerived},
}}

// corpusObjsSchema is a per-key-scoped dynamic dataset with derived stamps.
var corpusObjsSchema = schema.Dataset{Dynamic: true, Fields: []schema.Field{
	{Id: "cr", Schema: schema.Leaf(schema.KindNumber), Scope: schema.ScopeDerived},
	{Id: "mt", Schema: schema.Leaf(schema.KindNumber), Scope: schema.ScopeDerived},
}}

var (
	errCorpusVeto     = errors.New("corpus: create vetoed")
	errCorpusReadOnly = errors.New("corpus: x is read-only")
	errCorpusPinned   = errors.New("corpus: a record holding x cannot be deleted")
)

// corpusHandler makes its hook calls visible in the rows: it vetoes
// creates and modifies by content, refuses some deletes, stamps derived
// fields and projects sibling writes onto the blocks row "idx".
type corpusHandler struct{ DefaultHandler }

func (corpusHandler) BeforeCreate(ctx *ChangeCtx, rec *RecordChange, sink *Sink) error {
	for i := range rec.Ops {
		if holdsVeto(rec.Ops[i].Payload) {
			return errCorpusVeto
		}
	}
	a := &anyenc.Arena{}
	sink.Derive(Op{Type: OpSet, Path: []string{"cr"}, Payload: a.NewNumberInt(int(ctx.Change.Timestamp))})
	sink.Project(corpusBlocks, RecordChange{Id: "idx", Upsert: true, Ops: []Op{
		{Type: OpInc, Path: []string{"creates"}, Payload: a.NewNumberInt(1)},
	}})
	switch {
	case rec.Id == "r2":
		sink.Project("ghost", RecordChange{Id: "idx", Upsert: true, Ops: []Op{{Type: OpDelete}}})
	case rec.Id == "r3" && ctx.Change.Dataset == corpusObjs:
		sink.Project(corpusBlocks, RecordChange{Id: "idx", Ops: []Op{{Type: OpDelete}}})
	}
	return nil
}

func (corpusHandler) BeforeModify(ctx *ChangeCtx, _ *RecordChange, op *Op, sink *Sink) error {
	if writesHead(op, "x") {
		return errCorpusReadOnly
	}
	a := &anyenc.Arena{}
	sink.DeriveOnce(Op{Type: OpSet, Path: []string{"mt"}, Payload: a.NewNumberInt(int(ctx.Change.Timestamp))})
	return nil
}

func (corpusHandler) BeforeDelete(ctx *ChangeCtx, _ *RecordChange, sink *Sink) error {
	if ctx.Before != nil && ctx.Before.Get("x") != nil {
		return errCorpusPinned
	}
	a := &anyenc.Arena{}
	sink.Project(corpusBlocks, RecordChange{Id: "idx", Ops: []Op{
		{Type: OpInc, Path: []string{"deletes"}, Payload: a.NewNumberInt(1)},
	}})
	return nil
}

// corpusStamper stamps the object's shared row on synced changes elsewhere:
// nothing for objs, one multi-field $set for notes, single-path ops
// otherwise.
type corpusStamper struct{ DefaultHandler }

func (corpusStamper) StampObject(ctx *ChangeCtx, sink *Sink) {
	a := &anyenc.Arena{}
	at := a.NewNumberInt(int(ctx.Change.Timestamp))
	switch ctx.Change.Dataset {
	case corpusObjs:
	case corpusNotes:
		obj := a.NewObject()
		obj.Set("modifiedAt", at)
		obj.Set("modifiedBy", a.NewString(ctx.Change.Creator))
		sink.Derive(Op{Type: OpSet, Payload: obj})
	default:
		sink.DeriveOnce(Op{Type: OpSet, Path: []string{"modifiedAt"}, Payload: at})
		if ctx.Change.Creator != "" {
			sink.DeriveOnce(Op{Type: OpSet, Path: []string{"modifiedBy"}, Payload: a.NewString(ctx.Change.Creator)})
		}
	}
}

func holdsVeto(v *anyenc.Value) bool {
	if v == nil {
		return false
	}
	switch v.Type() {
	case anyenc.TypeString:
		return string(v.GetStringBytes()) == "veto"
	case anyenc.TypeArray:
		items, _ := v.Array()
		return slices.ContainsFunc(items, holdsVeto)
	case anyenc.TypeObject:
		found := false
		obj, _ := v.Object()
		obj.Visit(func(_ []byte, child *anyenc.Value) { found = found || holdsVeto(child) })
		return found
	}
	return false
}

func writesHead(op *Op, head string) bool {
	if len(op.Path) > 0 {
		return op.Path[0] == head
	}
	return slices.Contains(opFieldHeads(*op), head)
}

// newCorpusController builds the corpus controller over db.
func newCorpusController(ctx context.Context, db anystore.DB) (*Controller, error) {
	shared, err := db.Collection(ctx, corpusSharedColl)
	if err != nil {
		return nil, err
	}
	c, err := NewControllerWithShared(ctx, corpusObject, db, SharedCollections{corpusShared: shared},
		HandlerReg{Name: corpusBlocks, Handler: DefaultHandler{}, Schema: dynSchema},
		HandlerReg{Name: corpusNotes, Handler: corpusHandler{}, Schema: corpusNotesSchema},
		HandlerReg{Name: corpusObjs, Handler: corpusHandler{}, Schema: corpusObjsSchema, DynamicScopeByKey: true},
		HandlerReg{Name: corpusShared, Handler: corpusStamper{}, Schema: dynSchema},
	)
	if err != nil {
		return nil, err
	}
	c.SetSpaceId(corpusSpace)
	c.SetApplySeqAllocator(NewApplySeqAllocator(nil))
	return c, nil
}

// stampRoute marks ch for route r as its real caller does: Object.LocalSet
// mints the version from the current rows, Object.InjectedSet keeps the
// caller's version.
func stampRoute(ctx context.Context, c *Controller, ch *Change, r corpusRoute) {
	switch r {
	case routeLocal:
		ch.Route = RouteLocal
		ch.VersionId = c.NextLocalVersion(ctx, ch)
	case routeInjected:
		ch.Route = RouteInjected
	}
}

// corpusOutcome is what the controller returned for one change.
type corpusOutcome struct {
	validate error
	res      ApplyResult
	err      error
}

// rejectionKey strips the payload key from a rejection, so the stats
// group rejections by reason.
var rejectionKey = regexp.MustCompile(`key "[^"]*": `)

// corpusStats counts what a corpus exercised.
type corpusStats struct {
	routes     map[string]int
	ops        map[string]int
	rejections map[string]int
	applyErrs  map[string]int
}

func newCorpusStats() corpusStats {
	return corpusStats{
		routes:     map[string]int{},
		ops:        map[string]int{},
		rejections: map[string]int{},
		applyErrs:  map[string]int{},
	}
}

func (s corpusStats) add(o corpusStats) {
	for _, pair := range [][2]map[string]int{{s.routes, o.routes}, {s.ops, o.ops}, {s.rejections, o.rejections}, {s.applyErrs, o.applyErrs}} {
		for k, n := range pair[1] {
			pair[0][k] += n
		}
	}
}

func (s corpusStats) record(r corpusRoute, ch Change, out corpusOutcome) {
	s.routes[r.String()]++
	for _, rc := range ch.Records {
		for _, op := range rc.Ops {
			s.ops[string(op.Type)]++
		}
	}
	if out.err != nil {
		s.applyErrs[oneLine(out.err)]++
	}
	for _, rej := range out.res.Rejections {
		s.rejections[rejectionKey.ReplaceAllString(oneLine(rej.Err), "")]++
	}
}

func (s corpusStats) String() string {
	var b strings.Builder
	for _, sec := range []struct {
		name string
		m    map[string]int
	}{{"route", s.routes}, {"op", s.ops}, {"rejection", s.rejections}, {"apply error", s.applyErrs}} {
		keys := make([]string, 0, len(sec.m))
		for k := range sec.m {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			fmt.Fprintf(&b, "%s %6d  %s\n", sec.name, sec.m[k], k)
		}
	}
	return b.String()
}

// runScript applies seed's script to a fresh store and dumps every
// result and every row.
func runScript(seed int64) (dump string, stats corpusStats, err error) {
	stats = newCorpusStats()
	db, err := anystore.Open(ctx, ":memory:", &anystore.Config{InMemory: true})
	if err != nil {
		return "", stats, err
	}
	defer func() { _ = db.Close() }()
	c, err := newCorpusController(ctx, db)
	if err != nil {
		return "", stats, err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "seed %d\n", seed)
	for i, step := range genScript(seed) {
		ch := step.ch
		stampRoute(ctx, c, &ch, step.route)
		writeChange(&b, i, step.route, ch)
		var out corpusOutcome
		out.validate = c.ValidateChange(ch)
		out.res, out.err = c.ApplyChangeWithResult(ctx, ch)
		writeOutcome(&b, ch, out)
		stats.record(step.route, ch, out)
	}
	if err := writeRows(ctx, &b, db); err != nil {
		return "", stats, err
	}
	return b.String(), stats, nil
}

func writeChange(b *strings.Builder, i int, r corpusRoute, ch Change) {
	fmt.Fprintf(b, "#%d %s %s v=%s", i, r, ch.Dataset, ch.VersionId)
	if ch.ChangeId != "" {
		fmt.Fprintf(b, " cid=%s add=%d by=%s", ch.ChangeId, ch.AddSeq, ch.Creator)
	}
	if len(ch.TraceIds) > 0 {
		fmt.Fprintf(b, " traces=%s", strings.Join(ch.TraceIds, ","))
	}
	fmt.Fprintf(b, " ts=%d\n", ch.Timestamp)
	for ri, rc := range ch.Records {
		fmt.Fprintf(b, "  r%d %q", ri, rc.Id)
		if rc.Upsert {
			b.WriteString(" upsert")
		}
		b.WriteString(":")
		for oi, op := range rc.Ops {
			if oi > 0 {
				b.WriteString(";")
			}
			b.WriteString(" ")
			writeOp(b, op)
		}
		b.WriteString("\n")
	}
}

func writeOp(b *strings.Builder, op Op) {
	b.WriteString(string(op.Type))
	if len(op.Path) > 0 {
		b.WriteString(" ")
		b.WriteString(pathText(op.Path))
	}
	if op.Payload != nil {
		b.WriteString(" ")
		writeValue(b, op.Payload)
	}
}

// pathText joins a path with dots, or quotes it when a dot join would be
// ambiguous.
func pathText(path []string) string {
	for _, p := range path {
		if p == "" || strings.ContainsAny(p, ". ") {
			return fmt.Sprintf("%q", path)
		}
	}
	return strings.Join(path, ".")
}

func writeOutcome(b *strings.Builder, ch Change, out corpusOutcome) {
	b.WriteString("  validate: ")
	if out.validate != nil {
		b.WriteString(oneLine(out.validate))
	} else {
		b.WriteString("ok")
	}
	b.WriteString("\n")
	if out.err != nil {
		fmt.Fprintf(b, "  apply error: %s\n", oneLine(out.err))
		return
	}
	ids, _ := ResolveRecordIds(ch)
	fmt.Fprintf(b, "  apply ok seq=%d ids=%q\n", out.res.ApplySeq, ids)
	for _, rej := range out.res.Rejections {
		fmt.Fprintf(b, "  reject r%d op%d %q: %s\n", rej.RecordIndex, rej.OpIndex, rej.RecordId, oneLine(rej.Err))
	}
	for ri, ops := range out.res.DerivedOps {
		if len(ops) == 0 {
			continue
		}
		fmt.Fprintf(b, "  derived r%d:", ri)
		writeOps(b, ops)
	}
	for _, st := range out.res.ObjectStamps {
		fmt.Fprintf(b, "  stamp %s/%s:", st.Dataset, st.RowId)
		writeOps(b, st.Ops)
	}
}

func writeOps(b *strings.Builder, ops []Op) {
	for i, op := range ops {
		if i > 0 {
			b.WriteString(";")
		}
		b.WriteString(" ")
		writeOp(b, op)
	}
	b.WriteString("\n")
}

func oneLine(err error) string {
	return strings.ReplaceAll(err.Error(), "\n", " | ")
}

// writeRows dumps every row of every collection, rows sorted by id.
func writeRows(ctx context.Context, b *strings.Builder, db anystore.DB) error {
	names, err := db.GetCollectionNames(ctx)
	if err != nil {
		return err
	}
	slices.Sort(names)
	for _, name := range names {
		coll, err := db.OpenCollection(ctx, name)
		if err != nil {
			return err
		}
		rows, err := collectionRows(ctx, coll)
		if err != nil {
			return err
		}
		fmt.Fprintf(b, "rows %s\n", name)
		for _, row := range rows {
			fmt.Fprintf(b, "  %s\n", row)
		}
	}
	return nil
}

func collectionRows(ctx context.Context, coll anystore.Collection) ([]string, error) {
	iter, err := coll.Find(nil).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = iter.Close() }()
	var rows []string
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			return nil, err
		}
		var rb strings.Builder
		fmt.Fprintf(&rb, "%q ", doc.Value().GetString(IdField))
		writeValue(&rb, doc.Value())
		rows = append(rows, rb.String())
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}
	slices.Sort(rows)
	return rows, nil
}

// writeValue writes v as JSON with object keys sorted; a dateTime is
// date(<unix millis>).
func writeValue(b *strings.Builder, v *anyenc.Value) {
	switch v.Type() {
	case anyenc.TypeObject:
		var keys []string
		obj, _ := v.Object()
		obj.Visit(func(k []byte, _ *anyenc.Value) { keys = append(keys, string(k)) })
		slices.Sort(keys)
		b.WriteString("{")
		for i, k := range keys {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString(strconv.Quote(k))
			b.WriteString(":")
			writeValue(b, v.Get(k))
		}
		b.WriteString("}")
	case anyenc.TypeArray:
		items, _ := v.Array()
		b.WriteString("[")
		for i, it := range items {
			if i > 0 {
				b.WriteString(",")
			}
			writeValue(b, it)
		}
		b.WriteString("]")
	case anyenc.TypeString:
		b.WriteString(strconv.Quote(string(v.GetStringBytes())))
	case anyenc.TypeNumber:
		b.WriteString(strconv.FormatFloat(v.GetFloat64(), 'f', -1, 64))
	case anyenc.TypeTrue:
		b.WriteString("true")
	case anyenc.TypeFalse:
		b.WriteString("false")
	case anyenc.TypeNull:
		b.WriteString("null")
	case anyenc.TypeDateTime:
		ms, _ := v.DateTimeMillis()
		fmt.Fprintf(b, "date(%d)", ms)
	default:
		fmt.Fprintf(b, "<%s %s>", v.Type(), v.String())
	}
}

func corpusHash(dump string) string {
	sum := sha256.Sum256([]byte(dump))
	return hex.EncodeToString(sum[:])
}

// runCorpus runs every seed, in parallel, and returns the dumps by seed.
func runCorpus(t *testing.T) (dumps []string, stats corpusStats) {
	t.Helper()
	dumps = make([]string, corpusSeeds)
	perSeed := make([]corpusStats, corpusSeeds)
	errs := make([]error, corpusSeeds)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for {
				s := next.Add(1) - 1
				if s >= corpusSeeds {
					return
				}
				dumps[s], perSeed[s], errs[s] = runScript(s)
			}
		})
	}
	wg.Wait()
	stats = newCorpusStats()
	for s := range corpusSeeds {
		if errs[s] != nil {
			t.Fatalf("seed %d: %v", s, errs[s])
		}
		stats.add(perSeed[s])
	}
	return dumps, stats
}

func corpusGoldens(dumps []string) (hashes, firstDumps string) {
	var hb, fb strings.Builder
	for s, d := range dumps {
		fmt.Fprintf(&hb, "%d %s\n", s, corpusHash(d))
		if s < corpusDumpSeeds {
			fb.WriteString(d)
			fb.WriteString("\n")
		}
	}
	return hb.String(), fb.String()
}

func readCorpusHashes(t *testing.T) map[int]string {
	t.Helper()
	f, err := os.Open(corpusHashFile)
	if err != nil {
		t.Fatalf("read golden (regenerate with -update): %v", err)
	}
	defer func() { _ = f.Close() }()
	out := map[int]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		seed, hash, ok := strings.Cut(sc.Text(), " ")
		n, err := strconv.Atoi(seed)
		if !ok || err != nil {
			t.Fatalf("%s: malformed line %q", corpusHashFile, sc.Text())
		}
		out[n] = hash
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// TestApplyCorpus pins the controller's results and rows for a seeded
// corpus of random change scripts.
func TestApplyCorpus(t *testing.T) {
	dumps, stats := runCorpus(t)
	if testing.Verbose() {
		t.Logf("corpus of %d seeds:\n%s", corpusSeeds, stats)
	}
	hashes, firstDumps := corpusGoldens(dumps)
	if *updateCorpus {
		if err := os.WriteFile(corpusHashFile, []byte(hashes), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(corpusDumpFile, []byte(firstDumps), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want := readCorpusHashes(t)
	if len(want) != corpusSeeds {
		t.Errorf("%s holds %d seeds, the corpus has %d", corpusHashFile, len(want), corpusSeeds)
	}
	first, differ := -1, 0
	for s, d := range dumps {
		if want[s] != corpusHash(d) {
			differ++
			if first < 0 {
				first = s
			}
		}
	}
	gotDumps, err := os.ReadFile(corpusDumpFile)
	if err != nil {
		t.Fatalf("read golden (regenerate with -update): %v", err)
	}
	if differ > 0 {
		t.Errorf("%d of %d seeds differ from %s (accept with -update); first is seed %d, its dump now:\n%s",
			differ, corpusSeeds, corpusHashFile, first, dumps[first])
		if first < corpusDumpSeeds {
			line, now, was := firstDiff(dumps[first], goldenDump(string(gotDumps), first))
			t.Errorf("seed %d line %d\n  was: %s\n  now: %s", first, line, was, now)
		}
	}
	if string(gotDumps) != firstDumps {
		t.Errorf("%s is stale (regenerate with -update)", corpusDumpFile)
	}
}

// goldenDump cuts seed's dump out of the dumps golden.
func goldenDump(all string, seed int) string {
	_, rest, ok := strings.Cut("\n"+all, fmt.Sprintf("\nseed %d\n", seed))
	if !ok {
		return ""
	}
	body, _, _ := strings.Cut(rest, "\nseed ")
	return fmt.Sprintf("seed %d\n%s", seed, body)
}

// firstDiff returns the first line, 1-based, where got and want differ.
func firstDiff(got, want string) (line int, gotLine, wantLine string) {
	g, w := strings.Split(got, "\n"), strings.Split(want, "\n")
	for i := 0; i < max(len(g), len(w)); i++ {
		gotLine, wantLine = "", ""
		if i < len(g) {
			gotLine = g[i]
		}
		if i < len(w) {
			wantLine = w[i]
		}
		if gotLine != wantLine {
			return i + 1, gotLine, wantLine
		}
	}
	return 0, "", ""
}
