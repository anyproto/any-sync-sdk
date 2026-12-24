package space

import "context"

// PayloadsView is the read-only surface over the space's file
// `payloads` objects — the node-readable per-file index of the files
// subsystem. It exposes exactly the cleartext row fields, so a keyless
// embedder (the filenode-v2 broker: headless + selective sync) can
// enumerate and index every registered file without holding any space
// key; the member-only secrets stay sealed and are never surfaced here.
//
// Obtained from Space.Payloads.
type PayloadsView interface {
	// ListObjects returns the objectIds of the materialized payloads
	// objects in this space (one per file owner, derived lazily on the
	// owner's first registration). Classified by the tree root's
	// changeType — signed and content-addressed, so the set can't be
	// spoofed. Trees known only as heads-only stubs (selective sync) or
	// deleted trees are excluded.
	ListObjects(ctx context.Context) ([]string, error)

	// ListRows returns every live row of one payloads object. The
	// object must be materialized locally (an id from ListObjects);
	// rows come back in collection order. A deleted object, and the
	// rows of a deleted owner, list nothing.
	ListRows(ctx context.Context, payloadsObjectId string) ([]PayloadRow, error)
}

// PayloadsInspector is an optional interface implemented by PayloadsView
// values that expose completeness and replay-watermark metadata alongside
// materialized payloads objects.
type PayloadsInspector interface {
	// InspectObjects classifies every non-deleted, non-system head entry in
	// the space, returning materialized payloads trees with their local
	// watermark state alongside any entries that could not be safely
	// classified as a non-payloads tree.
	InspectObjects(ctx context.Context) (PayloadsInspection, error)
}

// PayloadsInspection is the result of PayloadsInspector.InspectObjects: an
// ordered two-step snapshot. Storage state (MaxLastAddSeq and each tree's
// Heads, LastAddSeq and MaxStoredAddSeq) is read in one transaction;
// projection state (Generation, MaxApplySeq and each tree's MaxAddSeq, flags
// and Health) is read in a second one that starts after the first ends. A
// change is stored before it is replayed, so a tree that reports Complete
// has every change stored at the first step replayed; a concurrent write can
// only make a tree report incomplete.
//
// The proof holds while the space's sync storage keeps every commit the
// projection was built from. A storage file that lost its last commits, to a
// power loss without config.Storage.DurableSpaceCommits or to a restored
// backup, can reuse their add sequences for other changes.
type PayloadsInspection struct {
	Materialized []PayloadsTreeInfo
	Unresolved   []string
	// Generation is the store's rebuild epoch; MaxApplySeq compares only
	// within one Generation.
	Generation string
	// MaxApplySeq is the space's highest committed apply sequence.
	MaxApplySeq uint64
	// MaxLastAddSeq is the highest LastAddSeq across the space's head entries.
	MaxLastAddSeq uint64
}

// PayloadsTreeInfo describes one materialized payloads tree and its local
// replay-watermark state.
type PayloadsTreeInfo struct {
	Heads  []string
	TreeId string
	// Health carries the tree's unsatisfied upgrade marks and parked changes.
	Health ObjectHealth
	// LastAddSeq is the add sequence of the tree's last storage write. A
	// redelivery of known changes moves it without storing a change.
	LastAddSeq uint64
	// MaxAddSeq is the add sequence the projection has replayed up to.
	MaxAddSeq uint64
	// MaxStoredAddSeq is the highest add sequence among the tree's stored,
	// attached, non-root changes; 0 for a root-only tree.
	MaxStoredAddSeq  uint64
	ReindexPending   bool
	ReplayWindowOpen bool
	// Stale reports that the projection was built by handler, format or
	// protocol versions other than the running ones and awaits a rebuild.
	Stale bool
}

// Complete reports that every stored change of the tree has been replayed:
// applied to the rows, or skipped for good as undecodable or not addressed to
// a dataset the store projects.
func (t PayloadsTreeInfo) Complete() bool {
	return t.MaxAddSeq >= t.MaxStoredAddSeq &&
		!t.ReindexPending &&
		!t.ReplayWindowOpen &&
		!t.Stale &&
		t.Health.ParkedCount == 0 &&
		!t.Health.NeedsClientUpgrade()
}

// PayloadRow is the cleartext (broker) view of one payloads record —
// everything a node needs for refcount / GC / quota / durability. The
// sealed member-only secrets (wrapped file key, name, sha256, mime,
// inline bytes) are not exposed on this surface.
type PayloadRow struct {
	// FileId identifies the row — derived from the creating change,
	// deterministic and never reused.
	FileId string

	// RootCid is the UnixFS root of the encrypted file. Empty for
	// inline-tier rows (bytes ride inside the sealed blob).
	RootCid string

	// Size is the plaintext byte size (cleartext hint; quota uses the
	// node's own measurement).
	Size int64

	// NetworkSign is the node's durable-custody receipt. Empty until
	// the file is durable; always empty for inline rows.
	NetworkSign string

	// Author is the account that registered the file (derived from the
	// creating change's signer).
	Author string

	// ObjectId is the object the file is bound to (the cleartext parent
	// reference).
	ObjectId string

	// Sealed reports whether the row's member-only secrets remain
	// closed to this identity. True for a keyless reader (the broker
	// view — not an error); false when the local account holds the
	// space key, even though the secrets are still not exposed here.
	Sealed bool
}
