package crdt

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

// ApplyChange is the simple entry point — wraps ApplyChangeWithResult
// and discards the per-op rejection list. Existing callers that
// don't need rejection info (tests, replay paths) keep the original
// signature.
func (c *Controller) ApplyChange(ctx context.Context, ch Change) error {
	_, err := c.ApplyChangeWithResult(ctx, ch)
	return err
}

// ApplyOptions customizes replay cursor updates and in-transaction callbacks (ClaimInTx and BeforeMetaTx run inside the apply WriteTx).
type ApplyOptions struct {
	Cursor           *CursorPos
	PreserveCursor   bool
	KeepReindexLocal bool
	ClaimInTx        func(txCtx context.Context) (bool, error)
	BeforeMetaTx     func(txCtx context.Context) error
}

// ApplyChangeWithResult applies a single change per spec §7 and returns per-op rejections.
func (c *Controller) ApplyChangeWithResult(ctx context.Context, ch Change) (res ApplyResult, err error) {
	res, _, err = c.ApplyChangeWithOptions(ctx, ch, ApplyOptions{})
	return res, err
}

// ApplyChangeWithOptions applies ch inside a WriteTx, honoring opts for replay cursor advancement and _detached claiming.
func (c *Controller) ApplyChangeWithOptions(ctx context.Context, ch Change, opts ApplyOptions) (res ApplyResult, applied bool, err error) {
	prep, err := c.prepareChange(ctx, &ch, opts, &res)
	if err != nil {
		return res, false, err
	}
	var origCh *Change
	if c.applyHook != nil {
		cp := ch
		origCh = &cp
	}
	var filterArena anyenc.Arena // backs rewritten multi-field payloads; lives through apply
	opIndices := c.filterChangeOps(&filterArena, &ch, prep.route, prep.resolvedIds, &res)

	var (
		tx        anystore.WriteTx
		txCtx     = ctx
		committed = false
	)
	if !c.inBatch {
		tx, err = c.db.WriteTx(ctx)
		if err != nil {
			return res, false, fmt.Errorf("crdt: begin tx: %w", err)
		}
		txCtx = tx.Context()
		defer func() {
			if !committed && tx != nil {
				_ = tx.Rollback()
			}
		}()
	}

	if opts.ClaimInTx != nil {
		claimed, cerr := opts.ClaimInTx(txCtx)
		if cerr != nil {
			return res, false, cerr
		}
		if !claimed {
			return ApplyResult{}, false, nil
		}
	}
	if c.applySeqs != nil {
		if err := c.applySeqs.Seed(txCtx); err != nil {
			return res, false, fmt.Errorf("crdt: seed applySeq: %w", err)
		}
	}
	ensureSeq := func() uint64 {
		if ch.ApplySeq == 0 && c.applySeqs != nil {
			ch.ApplySeq = c.applySeqs.nextSeeded()
		}
		return ch.ApplySeq
	}

	var (
		subSp anystore.WriteTx
		opCtx = txCtx
	)
	if c.inBatch {
		subSp, err = c.db.WriteTx(txCtx)
		if err != nil {
			return res, false, fmt.Errorf("crdt: begin step apply savepoint: %w", err)
		}
		opCtx = subSp.Context()
	}

	var touchedBuf [4]string
	touched := touchedBuf[:1]
	touched[0] = ch.Dataset
	touched, anyStoredWrite, err := c.applyRecordsInTx(opCtx, touched, applyRecordsIn{
		coll:         prep.coll,
		handler:      prep.handler,
		ch:           &ch,
		ensureSeq:    ensureSeq,
		resolvedIds:  prep.resolvedIds,
		localLeafIds: prep.localLeafIds,
		opIndices:    opIndices,
	}, &res)
	if err != nil {
		if subSp != nil {
			_ = subSp.Rollback()
		}
		if isStorageDepthErr(err) {
			return res, false, fmt.Errorf("%w: %w", ErrInvalidChange, err)
		}
		return res, false, err
	}
	if err := c.runPostApplyHooksInTx(opCtx, postApplyIn{
		ch:             &ch,
		origCh:         origCh,
		ensureSeq:      ensureSeq,
		beforeMetaTx:   opts.BeforeMetaTx,
		resolvedIds:    prep.resolvedIds,
		localLeafIds:   prep.localLeafIds,
		anyStoredWrite: anyStoredWrite,
		keepReindex:    opts.KeepReindexLocal,
	}, &res); err != nil {
		if subSp != nil {
			_ = subSp.Rollback()
		}
		if isStorageDepthErr(err) {
			return res, false, fmt.Errorf("%w: %w", ErrInvalidChange, err)
		}
		return res, false, err
	}
	if subSp != nil {
		if err := subSp.Commit(); err != nil {
			_ = subSp.Rollback()
			return res, false, err
		}
	}
	newMaxAddSeq, nextWin, err := c.resolveNextCursor(ch, prep.route, opts)
	if err != nil {
		return res, false, err
	}
	committed, err = c.commitChangeMeta(txCtx, touched, metaCommitIn{
		tx:             tx,
		nextWin:        nextWin,
		dataset:        ch.Dataset,
		newMaxAddSeq:   newMaxAddSeq,
		applySeq:       ch.ApplySeq,
		regFV:          prep.regFV,
		origFV:         prep.origFV,
		route:          prep.route,
		anyStoredWrite: anyStoredWrite,
	}, &res)
	if err != nil {
		return res, false, err
	}
	return res, true, nil
}

type preparedChange struct {
	coll         anystore.Collection
	handler      Handler
	resolvedIds  []string
	localLeafIds []string
	regFV        int
	origFV       int
	route        WriteRoute
}

func (c *Controller) prepareChange(ctx context.Context, ch *Change, opts ApplyOptions, res *ApplyResult) (preparedChange, error) {
	if ch.ProtoVersion < 0 || ch.FormatVersion < 0 {
		return preparedChange{}, fmt.Errorf("%w: negative wire version", ErrInvalidChange)
	}
	route, err := ch.ResolveRoute()
	if err != nil {
		return preparedChange{}, fmt.Errorf("%w: %w", ErrInvalidChange, err)
	}
	ch.Route = route
	protoVer := NormalizedVersion(ch.ProtoVersion)
	if protoVer > SupportedProtoVersion {
		return preparedChange{}, fmt.Errorf("%w: %w", ErrInvalidChange, ErrUnsupportedProtoVersion)
	}
	wireFV := NormalizedVersion(ch.FormatVersion)
	origFV := wireFV
	if ch.OriginalFormatVersion > 0 {
		origFV = ch.OriginalFormatVersion
	}
	ch.ProtoVersion = protoVer
	ch.FormatVersion = wireFV
	ch.OriginalFormatVersion = origFV
	prep := preparedChange{
		origFV: origFV,
		route:  route,
	}
	if ch.ObjectId != "" && c.objectId != "" && ch.ObjectId != c.objectId {
		return preparedChange{}, fmt.Errorf("%w: change for object %q applied to controller for %q", ErrInvalidChange, ch.ObjectId, c.objectId)
	}
	handler, ok := c.handlers[ch.Dataset]
	if !ok {
		return preparedChange{}, ErrUnknownDataset
	}
	regFV := c.formatVersions[ch.Dataset]
	if prep.route.IsSynced() && ch.FormatVersion < regFV {
		if norm := c.normalizers[ch.Dataset]; norm != nil {
			if nch, changed := norm(ch); changed {
				*ch = nch
				ch.Route = prep.route
				ch.ProtoVersion = protoVer
				ch.OriginalFormatVersion = prep.origFV
				ch.FormatVersion = regFV
				ncopy := *ch
				res.NormalizedChange = &ncopy
			} else {
				ch.FormatVersion = regFV
			}
		} else {
			ch.FormatVersion = regFV
		}
	}
	// A change on a shared dataset may create its row: forget that it
	// was absent (see objectStamper.absent).
	for i := range c.objectStampers {
		if c.objectStampers[i].dataset == ch.Dataset {
			c.objectStampers[i].absent = false
		}
	}
	// Lazy-open the per-object collection on first write. Reads stay
	// tolerant of "not yet materialised" — see collectionForRead.
	coll, err := c.collectionForWrite(ctx, ch.Dataset)
	if err != nil {
		return preparedChange{}, err
	}

	// Resolve empty ids from ChangeId. For shared (per-space) datasets,
	// every record write coalesces into a single row keyed by the
	// change's ObjectId — collapse all resolved ids onto that.
	resolvedIds, err := resolveRecordIds(*ch)
	if err != nil {
		return preparedChange{}, fmt.Errorf("%w: %w", ErrInvalidChange, err)
	}
	if c.IsShared(ch.Dataset) && ch.ObjectId != "" {
		for i := range resolvedIds {
			resolvedIds[i] = ch.ObjectId
		}
	}
	if ch.Route == RouteLocal && !opts.KeepReindexLocal {
		prep.localLeafIds = slices.Clone(resolvedIds)
	}
	// A keyed dataset stores each record under the object's prefix;
	// handlers keep seeing the record id the change carries.
	c.StoreIds(ch.Dataset, resolvedIds)
	prep.coll = coll
	prep.handler = handler
	prep.resolvedIds = resolvedIds
	prep.regFV = regFV
	return prep, nil
}

// filterChangeOps enforces field-class scopes, salvaging valid multi-field keys and recording dropped ops in res.Rejections.
func (c *Controller) filterChangeOps(arena *anyenc.Arena, ch *Change, route WriteRoute, resolvedIds []string, res *ApplyResult) [][]int {
	rules := fieldScopeRules{
		ds:         c.schemas[ch.Dataset],
		route:      route.scope(),
		scopeByKey: c.scopeByKey[ch.Dataset],
	}
	recordsCopied := false
	var opIndices [][]int
	for i := range ch.Records {
		ops := ch.Records[i].Ops
		kept := ops
		var keptIdx []int
		filtered := false
		for j, op := range ops {
			outOp, rejErrs, drop := rules.filterOp(arena, op)
			for _, e := range rejErrs {
				res.Rejections = append(res.Rejections, OpRejection{
					RecordIndex: i,
					OpIndex:     j,
					RecordId:    resolvedIds[i],
					Err:         errors.Join(ErrValidation, fmt.Errorf("op %s: %w", op.Type, e)),
				})
			}
			if (drop || len(rejErrs) > 0) && !filtered {
				var keptCopy []Op
				if j > 0 {
					keptCopy = slices.Clone(ops[:j])
				}
				kept = keptCopy
				keptIdx = make([]int, j, len(ops))
				for k := range j {
					keptIdx[k] = k
				}
				filtered = true
			}
			if drop {
				continue
			}
			if filtered {
				kept = append(kept, outOp)
				keptIdx = append(keptIdx, j)
			}
		}
		if filtered {
			if !recordsCopied {
				ch.Records = slices.Clone(ch.Records)
				recordsCopied = true
			}
			ch.Records[i].Ops = kept
			if opIndices == nil {
				opIndices = make([][]int, len(ch.Records))
			}
			opIndices[i] = keptIdx
		}
	}
	return opIndices
}

type applyRecordsIn struct {
	coll         anystore.Collection
	handler      Handler
	ch           *Change
	ensureSeq    func() uint64
	resolvedIds  []string
	localLeafIds []string
	opIndices    [][]int
}

func (c *Controller) applyRecordsInTx(txCtx context.Context, touched []string, in applyRecordsIn, res *ApplyResult) (_ []string, anyStoredWrite bool, err error) {
	captureDocs := c.postDocFilter != nil && c.postDocFilter(in.ch.Dataset, in.ch.ObjectId)
	getter := c.RecordGetter(txCtx)
	setRules := c.setRules[in.ch.Dataset]
	pvc := c.pvcPool.Get().(*preVerCache)
	defer func() {
		pvc.reset()
		c.pvcPool.Put(pvc)
	}()
	stampEligible := false
	var projectedOnce map[siblingKey]struct{}
	if len(in.ch.Records) > 0 {
		res.Records = make([]AppliedRecord, len(in.ch.Records))
	}
	for i := range in.ch.Records {
		id := in.resolvedIds[i]
		var recIdx []int
		if i < len(in.opIndices) {
			recIdx = in.opIndices[i]
		}
		recOut, err := c.applyRecordChange(txCtx, recordApplyIn{
			coll:          in.coll,
			handler:       in.handler,
			finalizer:     c.finalizers[in.ch.Dataset],
			setRules:      setRules,
			pvc:           pvc,
			ch:            in.ch,
			id:            id,
			rc:            &in.ch.Records[i],
			opIndices:     recIdx,
			getter:        getter,
			ensureSeq:     in.ensureSeq,
			projectedOnce: projectedOnce,
			captureDoc:    captureDocs,
		})
		if err != nil {
			return nil, false, err
		}
		if recOut.projectedOnce != nil {
			projectedOnce = recOut.projectedOnce
		}
		if !recOut.wrote && i < len(in.localLeafIds) {
			in.localLeafIds[i] = ""
		}
		stampEligible = stampEligible || recOut.stampEligible
		anyStoredWrite = anyStoredWrite || recOut.storedChanged
		touched = append(touched, recOut.siblings...)
		if recOut.wrote {
			res.Records[i] = AppliedRecord{
				Id:        id,
				Created:   recOut.created,
				Deleted:   recOut.deleted,
				Wrote:     true,
				LandedOps: recOut.landedOps,
				PostDoc:   recOut.postDoc,
			}
		}
		for j := range recOut.rejections {
			recOut.rejections[j].RecordIndex = i
			recOut.rejections[j].RecordId = id
		}
		res.Rejections = append(res.Rejections, recOut.rejections...)
		if recOut.derived != nil {
			if res.DerivedOps == nil {
				res.DerivedOps = make([][]Op, len(in.ch.Records))
			}
			res.DerivedOps[i] = recOut.derived
		}
	}

	if stampEligible {
		stampChanged, err := c.applyObjectStamps(txCtx, objectStampIn{
			ch:        in.ch,
			pvc:       pvc,
			getter:    getter,
			ensureSeq: in.ensureSeq,
			res:       res,
		})
		if err != nil {
			return nil, false, err
		}
		anyStoredWrite = anyStoredWrite || stampChanged
		for i := range res.ObjectStamps {
			touched = append(touched, res.ObjectStamps[i].Dataset)
		}
	}
	return touched, anyStoredWrite, nil
}

type postApplyIn struct {
	ch             *Change
	origCh         *Change
	ensureSeq      func() uint64
	beforeMetaTx   func(txCtx context.Context) error
	resolvedIds    []string
	localLeafIds   []string
	anyStoredWrite bool
	keepReindex    bool
}

func (c *Controller) runPostApplyHooksInTx(txCtx context.Context, in postApplyIn, res *ApplyResult) error {
	if c.applyHook != nil && in.origCh != nil {
		res.StateSeq = in.ch.ApplySeq
		in.origCh.ApplySeq = in.ch.ApplySeq
		origCh, ensureSeq := in.origCh, in.ensureSeq
		res.ensureState = func() uint64 {
			seq := ensureSeq()
			origCh.ApplySeq = seq
			return seq
		}
		err := c.applyHook(txCtx, in.origCh, in.resolvedIds, res)
		res.ensureState = nil
		if err != nil {
			return fmt.Errorf("crdt: apply hook: %w", err)
		}
	}
	if in.anyStoredWrite && in.ch.Route == RouteLocal && !in.keepReindex {
		if err := c.pruneReindexLocalInTx(txCtx, *in.ch, in.localLeafIds); err != nil {
			return fmt.Errorf("crdt: prune reindex local: %w", err)
		}
	}
	if in.beforeMetaTx != nil {
		if err := in.beforeMetaTx(txCtx); err != nil {
			return err
		}
	}
	return nil
}

func (c *Controller) resolveNextCursor(ch Change, route WriteRoute, opts ApplyOptions) (newMaxAddSeq uint64, nextWin *ReplayWindow, err error) {
	newMaxAddSeq = c.maxAddSeq
	nextWin = c.replayWindow
	switch {
	case opts.Cursor != nil:
		return opts.Cursor.MaxAddSeq, opts.Cursor.Window, nil
	case opts.PreserveCursor || !route.IsSynced():
		// Drained, local, and injected applies leave {MaxAddSeq, ReplayWindow} untouched.
		return newMaxAddSeq, nextWin, nil
	default:
		if c.replayWindow != nil {
			return 0, nil, errors.New("crdt: active replay window requires explicit cursor or PreserveCursor")
		}
		if ch.AddSeq > newMaxAddSeq {
			newMaxAddSeq = ch.AddSeq
		}
		return newMaxAddSeq, nil, nil
	}
}

type metaCommitIn struct {
	tx             anystore.WriteTx
	nextWin        *ReplayWindow
	dataset        string
	newMaxAddSeq   uint64
	applySeq       uint64
	regFV          int
	origFV         int
	route          WriteRoute
	anyStoredWrite bool
}

func (c *Controller) commitChangeMeta(txCtx context.Context, touched []string, in metaCommitIn, res *ApplyResult) (committed bool, err error) {
	newMaxApplySeq := c.maxApplySeq.Load()
	if c.inBatch && c.batchMaxApplySeq > newMaxApplySeq {
		newMaxApplySeq = c.batchMaxApplySeq
	}
	if in.anyStoredWrite && in.applySeq > newMaxApplySeq {
		newMaxApplySeq = in.applySeq
	}
	needUVMark := in.route.IsSynced() && in.origFV > in.regFV
	if !c.inBatch {
		nextHV := make(map[string]int, len(c.touchedVersions)+len(touched))
		maps.Copy(nextHV, c.touchedVersions)
		for _, ds := range touched {
			if ver, ok := c.versions[ds]; ok {
				nextHV[ds] = ver
			}
		}
		var uvMarks map[string]int
		if needUVMark {
			uvMarks = map[string]int{in.dataset: in.regFV}
		}
		if c.metaColl != nil {
			err := WriteMetaRow(txCtx, c.metaColl, MetaWrite{
				ObjectId:        c.objectId,
				SpaceId:         c.spaceId,
				MaxAddSeq:       in.newMaxAddSeq,
				MaxApplySeq:     newMaxApplySeq,
				Window:          in.nextWin,
				HandlerVersions: nextHV,
				UpgradeMarks:    uvMarks,
			})
			if err != nil {
				return false, fmt.Errorf("crdt: persist meta: %w", err)
			}
			if err := c.recordSpaceUnsatisfiedInTx(txCtx, uvMarks); err != nil {
				return false, fmt.Errorf("crdt: persist space upgrade mark: %w", err)
			}
		}
		if err := in.tx.Commit(); err != nil {
			return true, fmt.Errorf("crdt: commit: %w", err)
		}
		c.touchedVersions = nextHV
		if needUVMark {
			c.recordUpgradeMark(in.dataset, in.regFV)
			c.notifyUnsatisfiedUpgrade()
		}
	} else {
		for _, ds := range touched {
			if ver, ok := c.versions[ds]; ok {
				if prev, had := c.touchedVersions[ds]; !had || prev != ver {
					c.batchHVUndo = append(c.batchHVUndo, hvUndoEntry{ds: ds, prev: prev, had: had})
					c.touchedVersions[ds] = ver
				}
			}
		}
		if needUVMark {
			c.recordBatchUpgradeMark(in.dataset, in.regFV)
		}
		c.batchMetaDirty = true
		c.batchTouchedHV = true
	}

	c.maxAddSeq = in.newMaxAddSeq
	c.replayWindow = cloneReplayWindow(in.nextWin)
	if c.inBatch {
		if newMaxApplySeq > c.batchMaxApplySeq {
			c.batchMaxApplySeq = newMaxApplySeq
		}
	} else {
		c.RaiseMaxApplySeq(newMaxApplySeq)
	}
	if in.anyStoredWrite {
		res.ApplySeq = in.applySeq
		if res.StateSeq == 0 {
			res.StateSeq = in.applySeq
		}
	}
	return true, nil
}

type fieldScopeRules struct {
	ds         schema.Dataset
	route      schema.Scope
	scopeByKey bool
}

// classifyWrite enforces field-class scope rules; assumes validateOpPaths already ran.
func (r fieldScopeRules) classifyWrite(field string) error {
	sc, declared := r.ds.ScopeOf(field)
	if !declared {
		if !r.ds.Dynamic {
			return fmt.Errorf("undeclared field on a non-dynamic dataset")
		}
		if r.scopeByKey {
			return nil
		}
		sc = schema.ScopeSynced
	}
	if sc == schema.ScopeDerived {
		return fmt.Errorf("derived field is handler-only, not writable by an input op")
	}
	if sc != r.route {
		return fmt.Errorf("%s field is not writable by the %s route", sc, r.route)
	}
	return nil
}

func (r fieldScopeRules) contentValid(op Op) error {
	if err := validateOpPaths(op); err != nil {
		return err
	}
	for _, field := range opFieldHeads(op) {
		if err := r.classifyWrite(field); err != nil {
			return err
		}
	}
	return nil
}

// filterOp validates op and salvages valid multi-field keys; out.Payload aliases arena and the input Change through apply.
func (r fieldScopeRules) filterOp(arena *anyenc.Arena, op Op) (out Op, rejErrs []error, drop bool) {
	isMultiField := (op.Type == OpSet || op.Type == OpUnset) && len(op.Path) == 0 &&
		op.Payload != nil && op.Payload.Type() == anyenc.TypeObject
	if !isMultiField {
		if err := r.contentValid(op); err != nil {
			return op, []error{err}, true
		}
		return op, nil, false
	}

	kept := arena.NewObject()
	survivors := 0
	obj, _ := op.Payload.Object()
	obj.Visit(func(k []byte, v *anyenc.Value) {
		key := string(k)
		segments := strings.Split(key, ".")
		if err := validatePath(segments); err != nil {
			rejErrs = append(rejErrs, fmt.Errorf("key %q: %w", key, err))
			return
		}
		if err := r.classifyWrite(segments[0]); err != nil {
			rejErrs = append(rejErrs, fmt.Errorf("key %q: %w", key, err))
			return
		}
		kept.Set(key, v)
		survivors++
	})

	if len(rejErrs) == 0 {
		return op, nil, false
	}
	if survivors == 0 {
		return op, rejErrs, true
	}
	out = op
	out.Payload = kept
	return out, rejErrs, false
}

// ResolveRecordIds replaces empty RecordChange.Ids with ChangeId-
// derived values and returns the resolved id per record. First
// empty-id gets `base58(xxh3-64(ChangeId))`; subsequent empty ids get
// that seed with `:<index>` appended. Caller-supplied ids pass through
// unchanged.
//
// The suffix separator is `:` (not `/`) so resolved ids are safe to
// embed in REST URL path segments without extra encoding.
//
// Exposed so the write path can return the resolved record ids
// alongside VersionId/ChangeId — useful for property creates where
// the propId is the resolved (auto-derived) record id.
func ResolveRecordIds(ch Change) ([]string, error) { return resolveRecordIds(ch) }

func resolveRecordIds(ch Change) ([]string, error) {
	out := make([]string, len(ch.Records))
	emptySeen := 0
	var seed string
	for i, rc := range ch.Records {
		if rc.Id != "" {
			out[i] = rc.Id
			continue
		}
		if !rc.Upsert {
			return nil, fmt.Errorf("%w (record index %d)", ErrEmptyIdRequiresUpsert, i)
		}
		if ch.ChangeId == "" {
			return nil, ErrMissingRecordId
		}
		if seed == "" {
			seed = DeriveRecordId(ch.ChangeId)
		}
		if emptySeen == 0 {
			out[i] = seed
		} else {
			out[i] = seed + ":" + strconv.Itoa(emptySeen)
		}
		emptySeen++
	}
	return out, nil
}
