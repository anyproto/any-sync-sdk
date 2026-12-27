package space

import (
	"errors"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/cheggaaa/mb/v3"

	"github.com/anyproto/any-sync-sdk/internal/crdt"
)

// EventOp is one $set or $unset operation inside a SubRecord.Ops
// slice. Path is the dotted-segment field path; for $set, an empty
// Path activates the multi-field form (Payload is an object whose
// keys are dot-separated paths). $inc / $addToSet / $pull /
// $incGated / delete never reach the wire — those are projected
// down to $set / $unset against the post-apply value before
// delivery.
type EventOp struct {
	Type    crdt.OpType
	Path    []string
	Payload *anyenc.Value
}

// QuerySubscription is the live handle returned by Query.Subscribe.
// It mirrors the shape of Subscription but carries SubscriptionEvent
// (added/updated/removed within a windowed view) instead of the raw
// per-change Event.
//
// The mailbox closes for one of four reasons:
//   - Caller invoked Close: Err() returns nil.
//   - Mailbox overflowed: Err() returns ErrSubscriptionOverflow.
//   - The engine could not keep the window equal to storage: Err()
//     returns ErrSubscriptionDrifted.
//   - The object a per-object query reads was deleted: Err() returns
//     ErrObjectDeleted, after a Removed for its row where one applies.
//     Nothing will reach the query again; there is nothing to
//     resubscribe to.
//
// In the overflow and drift cases the client should resubscribe to
// recover.
type QuerySubscription interface {
	// Events returns the underlying mb/v3 mailbox. Use Wait for
	// batched delivery or WaitOne for single events.
	Events() *mb.MB[SubscriptionEvent]

	// Err returns the close reason after the mailbox closes. nil
	// while the subscription is live or after a user-initiated Close;
	// see the type's doc for the reasons.
	Err() error

	// Close releases the subscription. Idempotent.
	Close() error
}

// RemoveReason classifies why a record left the visible window, carried
// per id on SubscriptionEvent.Removed. RemoveDeleted means the object is
// gone from the database; the other two mean it left your result set but
// still exists, so a Snapshot/Query.One would still return it.
type RemoveReason uint8

const (
	// RemoveDeleted: the record was tombstoned; it no longer exists in
	// the database. A Query.One for this id now returns ErrNotFound.
	RemoveDeleted RemoveReason = iota
	// RemoveFilteredOut: an update changed a field so the query's filter
	// no longer matches the record. The record still exists.
	RemoveFilteredOut
	// RemoveDisplaced: a higher-priority arrival (or the record's own
	// sort-key change) pushed it past the Limit boundary. The record
	// still matches the filter; it just sits outside the visible window.
	RemoveDisplaced
)

// String renders the reason for logging and test output.
func (r RemoveReason) String() string {
	switch r {
	case RemoveDeleted:
		return "deleted"
	case RemoveFilteredOut:
		return "filtered-out"
	case RemoveDisplaced:
		return "displaced"
	default:
		return "unknown"
	}
}

// RemovedRecord is one id that left the visible window, tagged with the
// cause. Symmetric with SubRecord on Added/Updated, minus the doc/ops —
// a removed record carries no post-apply payload.
type RemovedRecord struct {
	Id     string
	Reason RemoveReason
}

// SubscriptionEvent is one batch of windowed transitions delivered to a
// QuerySubscription after commit: records entering the window (Added), records
// in the window whose state changed (Updated), and records leaving the window
// (Removed). Branch on RemovedRecord.Reason: RemoveDeleted means the row is
// gone from the database, whereas RemoveFilteredOut and RemoveDisplaced mean it
// left this window but still exists in storage (see RemoveReason). Total is
// intentionally absent; call Snapshot for a refreshed count.
//
// An event with an empty VersionId is a storage window refill, a purge/rebuild
// removal, or a derived collection-parent pass update — never an own write.
//
// Client reconciliation rules (never drop whole events by VersionId <= lastSeen,
// because concurrent peers and out-of-order replays legitimately land older
// VersionIds on untouched paths):
//  1. Own-write echo match: correlate optimistic mutations via TraceIds (or
//     ChangeId for synced writes), while still applying window side effects
//     (promoted/displaced rows).
//  2. Snapshot / refill ordering: compare ApplySeq only when StoreEpoch matches;
//     if StoreEpoch changes, treat the local store as rebuilt and resubscribe.
//     An event of an `objects` row that a collection member pass rewrote after
//     the change committed carries the stored row and reports that row's
//     ApplySeq; its VersionId, and its ChangeId and TraceIds when it has them,
//     stay the change's. An event of a change of any dataset that finds its row
//     deleted or purged by the time it is built reports the row as
//     RemoveDeleted under its own ChangeId and ApplySeq.
//  3. Per-path optimistic rebase: compare field versions via record._ver, never
//     whole-event VersionId.
//
// Non-standard event shapes to account for:
//   - Account-scope writes return carrier IDs with ApplySeq == 0 until mirrored;
//     mirrored InjectedSet events carry no ChangeId or TraceIds.
//   - Object purges and shared-dataset rebuild wipes emit Removed{Reason:
//     RemoveDeleted} with empty VersionId and the deletion transaction's
//     committed ApplySeq.
//   - Writes where zero ops land leave the target dataset's _applySeq untouched
//     and emit no Updated event on that dataset; ModifyResult.ApplySeq is 0
//     unless a synced write on another dataset advanced the object's shared
//     `objects` row (modifiedAt/modifiedBy), which allocates an ApplySeq and
//     emits an `objects` Updated event. Note that on declared array/set fields,
//     $addToSet of a present element or $pull of an absent element still writes
//     an element _ver entry unless gated out by an equal or newer version, so it lands,
//     allocates an ApplySeq, and emits an Updated event.
//   - Events across distinct objects may arrive out of ApplySeq order. On one
//     object, an event that carries a row a member pass wrote reports the
//     pass's ApplySeq, which can exceed the write's ModifyResult.ApplySeq and
//     equal the pass event's own; a pass event sent after a newer write keeps
//     the pass's ApplySeq while it carries the newer row. Compare ApplySeq
//     with snapshot and refill watermarks only, to order a read against a
//     write: never to skip or deduplicate delivered events, or to match own
//     writes.
//   - Transport retries of $inc / $addToSet / $pull are not idempotent unless
//     deduplicated by the caller.
type SubscriptionEvent struct {
	VersionId  crdt.VersionId
	ChangeId   string
	TraceIds   []string
	ApplySeq   uint64
	StoreEpoch string
	Added      []SubRecord
	Updated    []SubRecord
	Removed    []RemovedRecord
}

// SubRecord is one record's worth of state inside a SubscriptionEvent.
// Doc carries the full post-apply value (cloned, safe to retain past
// the event). Ops carries the per-field $set / $unset ops from the
// triggering change — same payload shape as EventOp on the raw event
// stream, so callers can apply atomic updates against a local mirror
// without re-materialising the whole record. Ops is empty on resync/delete
// events (which carry no VersionId, though derived collection-pass updates
// with empty VersionId still populate Ops), and for a record of a change the
// engine could not read: Doc is then the state to take as a whole. Ops can
// omit modifiedAt / modifiedBy that Doc carries; take those two from Doc.
type SubRecord struct {
	Id  string
	Doc *anyenc.Value
	Ops []EventOp
}

// ErrSubscriptionOverflow is returned by QuerySubscription.Err when
// the per-sub mailbox filled before the consumer could drain it. The
// engine drops the rest of the batch and closes the mailbox. The
// client should resubscribe to recover.
var ErrSubscriptionOverflow = errors.New("space: subscription overflowed; resubscribe required")

// ErrSubscriptionDrifted is returned by QuerySubscription.Err when the
// engine could not keep the window equal to storage: the drift budget
// (QueryOpts.DriftBudgetPercent) is spent, a change's row could not be
// read and no re-read could settle it, or the window could not be
// re-read after its object's rebuild. Resubscribe to recover.
var ErrSubscriptionDrifted = errors.New("space: subscription drifted (the window could not be kept equal to storage); resubscribe required")

// ErrSubscribeUnsupported is returned by Query.Subscribe for query
// shapes the engine doesn't support yet (members in v1).
var ErrSubscribeUnsupported = errors.New("space: live subscription not supported for this query target")
