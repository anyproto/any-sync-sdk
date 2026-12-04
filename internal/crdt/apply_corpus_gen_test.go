package crdt

import (
	"fmt"
	"math/rand"
	"strings"

	"github.com/anyproto/any-store/v2/anyenc"
)

// corpusRoute is the route a corpus change arrives on.
type corpusRoute uint8

const (
	routeSynced corpusRoute = iota
	routeLocal
	routeInjected
)

func (r corpusRoute) String() string {
	switch r {
	case routeLocal:
		return "local"
	case routeInjected:
		return "injected"
	default:
		return "synced"
	}
}

// corpusStep is one change of a script and the route it arrives on.
type corpusStep struct {
	route corpusRoute
	ch    Change
}

const (
	corpusEpoch    = int64(1_700_000_000)
	corpusAuthor   = "acct-A"
	corpusCoAuthor = "acct-B"
	opUnknown      = OpType("$rename")
)

// corpusHeads are the top-level fields a dataset's ops pick from. Each
// mixes heads the route may write with heads it may not.
var corpusHeads = map[string][]string{
	corpusBlocks: {"a", "e", "g"},
	corpusNotes:  {"a", "a", "x", "e", "l", "acc", "cr"},
	corpusObjs:   {"a", "e", "x", "cr"},
	corpusShared: {"a", "e", "modifiedAt"},
}

// corpusRouteHead is the head a route writes on a dataset with declared
// scopes, preferred over the dataset's whole head list.
var corpusRouteHead = map[corpusRoute]string{routeLocal: "l", routeInjected: "acc"}

var (
	corpusBadPaths = [][]string{{"_x"}, {"id"}, {"a", ""}, {"*"}, {"a", "*"}, {"a.b"}, {}}
	corpusBadKeys  = []string{"_x", "a..b", "*", "id", "", "a.*"}
	corpusStrings  = []string{"s1", "s2", "s3"}
	corpusSubKeys  = []string{"b", "c", "d", "k"}
)

// scriptGen draws one script from a seeded source.
type scriptGen struct {
	rng          *rand.Rand
	arena        *anyenc.Arena
	versions     []VersionId
	addSeq       uint64
	steps        []corpusStep
	lastSynced   VersionId
	lastInjected VersionId
	// hot is the path a script keeps returning to, per dataset and route,
	// so writes to one position meet.
	hot map[string][]string
}

// genScript returns the 5 to 25 changes of seed's script.
func genScript(seed int64) []corpusStep {
	rng := rand.New(rand.NewSource(seed))
	n := 5 + rng.Intn(21)
	g := &scriptGen{rng: rng, arena: &anyenc.Arena{}, hot: map[string][]string{}}
	vg := newVersionGen()
	for i := 0; i < n+6; i++ {
		g.versions = append(g.versions, vg.Next())
	}
	for i := 0; i < n; i++ {
		g.steps = append(g.steps, g.step(i))
	}
	return g.steps
}

func (g *scriptGen) pct(p int) bool { return g.rng.Intn(100) < p }

func (g *scriptGen) step(i int) corpusStep {
	if len(g.steps) > 0 && g.pct(8) {
		if prev := g.steps[g.rng.Intn(len(g.steps))]; prev.route != routeLocal {
			return prev // re-delivery, verbatim
		}
	}
	route := routeSynced
	switch r := g.rng.Intn(100); {
	case r < 15:
		route = routeLocal
	case r < 30:
		route = routeInjected
	}
	ds := g.dataset(route)
	ch := Change{
		SpaceId:         corpusSpace,
		ObjectId:        corpusObject,
		Dataset:         ds,
		DataVersion:     "dv1",
		Timestamp:       corpusEpoch + int64(i)*7,
		ObjectAuthor:    corpusAuthor,
		ObjectCreatedAt: corpusEpoch - 100,
	}
	switch route {
	case routeSynced:
		ch.ChangeId = fmt.Sprintf("ch%02d", i)
		ch.VersionId = g.syncedVersion(i)
		ch.AddSeq = g.nextAddSeq()
		ch.Creator = corpusAuthor
		if g.pct(40) {
			ch.Creator = corpusCoAuthor
		}
		switch r := g.rng.Intn(100); {
		case r < 25:
			ch.TraceIds = []string{fmt.Sprintf("tr%d", i)}
		case r < 35:
			ch.TraceIds = []string{fmt.Sprintf("tr%d", i), "trX"}
		}
	case routeInjected:
		ch.VersionId = g.injectedVersion()
	}
	nrec := 1
	switch r := g.rng.Intn(100); {
	case r < 10:
		nrec = 3
	case r < 30:
		nrec = 2
	}
	for r := 0; r < nrec; r++ {
		ch.Records = append(ch.Records, g.record(ds, route))
	}
	if route == routeSynced && g.pct(3) { // malformed inbound change
		switch g.rng.Intn(3) {
		case 0:
			ch.DataVersion = ""
		case 1:
			ch.ObjectId = "obj2"
		default:
			ch.Dataset = "ghost"
		}
	}
	return corpusStep{route: route, ch: ch}
}

func (g *scriptGen) dataset(route corpusRoute) string {
	r := g.rng.Intn(100)
	if route == routeSynced {
		switch {
		case r < 40:
			return corpusBlocks
		case r < 65:
			return corpusNotes
		case r < 85:
			return corpusObjs
		}
		return corpusShared
	}
	switch {
	case r < 45:
		return corpusNotes
	case r < 85:
		return corpusObjs
	case r < 95:
		return corpusBlocks
	}
	return corpusShared
}

// syncedVersion is near the change's position in the pool: sometimes
// shifted (delivery out of version order), sometimes equal to the last
// synced change's (a tie).
func (g *scriptGen) syncedVersion(i int) VersionId {
	idx := i + 3
	switch r := g.rng.Intn(100); {
	case r < 12 && g.lastSynced != "":
		return g.lastSynced
	case r < 40:
		idx += g.rng.Intn(7) - 3
	}
	idx = max(0, min(idx, len(g.versions)-1))
	g.lastSynced = g.versions[idx]
	return g.lastSynced
}

// injectedVersion is any version of the pool, or the last injected one
// again (a stale mirror replay).
func (g *scriptGen) injectedVersion() VersionId {
	if g.lastInjected != "" && g.pct(30) {
		return g.lastInjected
	}
	g.lastInjected = g.versions[g.rng.Intn(len(g.versions))]
	return g.lastInjected
}

func (g *scriptGen) nextAddSeq() uint64 {
	if g.addSeq == 0 || !g.pct(20) {
		g.addSeq++
	}
	return g.addSeq
}

func (g *scriptGen) record(ds string, route corpusRoute) RecordChange {
	rc := RecordChange{Id: g.recordId(ds, route), Upsert: g.pct(65)}
	if rc.Id == "" && route == routeSynced && g.pct(92) {
		rc.Upsert = true
	}
	nops := 1
	switch r := g.rng.Intn(100); {
	case r < 10:
		nops = 3
	case r < 40:
		nops = 2
	}
	for j := 0; j < nops; j++ {
		op := g.op(ds, route)
		if op.Type == OpDelete && j == 0 && !g.pct(20) {
			rc.Ops = []Op{op}
			return rc
		}
		rc.Ops = append(rc.Ops, op)
	}
	return rc
}

func (g *scriptGen) recordId(ds string, route corpusRoute) string {
	if ds == corpusShared {
		if route != routeSynced {
			return []string{corpusObject, "r1"}[g.rng.Intn(2)]
		}
		return []string{corpusObject, "r1", ""}[g.rng.Intn(3)]
	}
	if route != routeSynced {
		if g.pct(2) {
			return ""
		}
		return []string{"r1", "r2", "r3"}[g.rng.Intn(3)]
	}
	return []string{"r1", "r1", "r1", "r2", "r2", "r2", "r3", "r3", "", ""}[g.rng.Intn(10)]
}

func (g *scriptGen) op(ds string, route corpusRoute) Op {
	a := g.arena
	switch r := g.rng.Intn(100); {
	case r < 24:
		return Op{Type: OpSet, Path: g.path(ds, route, 35), Payload: g.value(0)}
	case r < 36:
		return Op{Type: OpSet, Payload: g.multiPayload(ds, route, false)}
	case r < 45:
		return Op{Type: OpUnset, Path: g.path(ds, route, 35)}
	case r < 49:
		return Op{Type: OpUnset, Payload: g.multiPayload(ds, route, true)}
	case r < 60:
		return Op{Type: OpAddToSet, Path: g.path(ds, route, 60), Payload: g.opElement()}
	case r < 69:
		return Op{Type: OpPull, Path: g.path(ds, route, 60), Payload: g.opElement()}
	case r < 77:
		return Op{Type: OpInc, Path: g.path(ds, route, 35), Payload: g.delta()}
	case r < 86:
		return Op{Type: OpIncGated, Path: g.path(ds, route, 35), Payload: g.delta()}
	case r < 90:
		if ds == corpusShared && g.pct(60) {
			return Op{Type: OpSet, Path: g.path(ds, route, 35), Payload: g.value(0)}
		}
		return Op{Type: OpDelete}
	case r < 92:
		return Op{Type: OpSet, Path: g.path(ds, route, 35)} // no payload
	case r < 94:
		return Op{Type: OpSet} // multi-field form without payload
	case r < 96:
		return Op{Type: OpSet, Payload: a.NewString("s1")} // multi-field form, scalar payload
	case r < 98:
		return Op{Type: opUnknown, Path: g.path(ds, route, 35), Payload: g.value(0)}
	}
	return Op{Type: OpUnset, Path: g.path(ds, route, 35), Payload: g.value(0)}
}

// path draws a path over the dataset's heads: the script's hot path with
// probability hotPct, rarely a malformed or reserved one.
func (g *scriptGen) path(ds string, route corpusRoute, hotPct int) []string {
	if g.pct(4) {
		return append([]string(nil), corpusBadPaths[g.rng.Intn(len(corpusBadPaths))]...)
	}
	return g.validPath(ds, route, hotPct)
}

func (g *scriptGen) validPath(ds string, route corpusRoute, hotPct int) []string {
	key := ds + "/" + route.String()
	if hot, ok := g.hot[key]; ok && g.pct(hotPct) {
		return append([]string(nil), hot...)
	}
	head := g.head(ds, route)
	var p []string
	switch r := g.rng.Intn(10); {
	case r < 4:
		p = []string{head}
	case r < 7:
		p = []string{head, "b"}
	case r < 9:
		p = []string{head, "b", "c"}
	default:
		p = []string{head, "d"}
	}
	if _, ok := g.hot[key]; !ok {
		g.hot[key] = p
	}
	return append([]string(nil), p...)
}

func (g *scriptGen) head(ds string, route corpusRoute) string {
	if h, ok := corpusRouteHead[route]; ok && ds == corpusNotes && g.pct(60) {
		return h
	}
	heads := corpusHeads[ds]
	return heads[g.rng.Intn(len(heads))]
}

// multiPayload is the object payload of a multi-field $set or $unset:
// 1 to 4 dotted keys, rarely a malformed one.
func (g *scriptGen) multiPayload(ds string, route corpusRoute, unset bool) *anyenc.Value {
	a := g.arena
	obj := a.NewObject()
	n := 1 + g.rng.Intn(4)
	for k := 0; k < n; k++ {
		key := strings.Join(g.validPath(ds, route, 30), ".")
		if g.pct(5) {
			key = corpusBadKeys[g.rng.Intn(len(corpusBadKeys))]
		}
		val := g.value(0)
		if unset {
			val = a.NewNull()
		}
		obj.Set(key, val)
	}
	return obj
}

func (g *scriptGen) str() string {
	if g.pct(8) {
		return "veto"
	}
	return corpusStrings[g.rng.Intn(len(corpusStrings))]
}

// value draws a $set payload of any kind.
func (g *scriptGen) value(depth int) *anyenc.Value {
	a := g.arena
	switch g.rng.Intn(13) {
	case 0, 1, 2:
		return a.NewString(g.str())
	case 3:
		return a.NewNumberInt([]int{-1, 0, 1, 2, 7}[g.rng.Intn(5)])
	case 4:
		return a.NewNumberFloat64([]float64{0.5, 2.25, -1.5}[g.rng.Intn(3)])
	case 5:
		if g.pct(50) {
			return a.NewTrue()
		}
		return a.NewFalse()
	case 6:
		return a.NewNull()
	case 7, 8, 9:
		arr := a.NewArray()
		n := g.rng.Intn(4)
		for i := 0; i < n; i++ {
			arr.SetArrayItem(i, g.element())
		}
		return arr
	}
	if depth >= 2 {
		return a.NewString(g.str())
	}
	obj := a.NewObject()
	n := 1 + g.rng.Intn(3)
	for i := 0; i < n; i++ {
		obj.Set(corpusSubKeys[g.rng.Intn(len(corpusSubKeys))], g.value(depth+1))
	}
	return obj
}

// opElement is an $addToSet / $pull payload, rarely missing.
func (g *scriptGen) opElement() *anyenc.Value {
	if g.pct(5) {
		return nil
	}
	return g.element()
}

// element draws an array element from a small pool, so pulls match
// earlier adds and arrays get repeated elements.
func (g *scriptGen) element() *anyenc.Value {
	a := g.arena
	switch g.rng.Intn(9) {
	case 0, 1:
		return a.NewString("s1")
	case 2:
		return a.NewString("s2")
	case 3:
		return a.NewNumberInt(1)
	case 4:
		return a.NewNumberInt(2)
	case 5:
		obj := a.NewObject()
		obj.Set("k", a.NewString("s1"))
		return obj
	case 6:
		arr := a.NewArray()
		arr.SetArrayItem(0, a.NewString("s1"))
		return arr
	case 7:
		return a.NewTrue()
	}
	return a.NewNull()
}

func (g *scriptGen) delta() *anyenc.Value {
	a := g.arena
	switch g.rng.Intn(20) {
	case 0:
		return a.NewString("s1")
	case 1:
		return nil
	}
	return a.NewNumberFloat64([]float64{1, 2, -1, 0.5}[g.rng.Intn(4)])
}
