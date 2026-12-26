# Files

Files are encrypted on the client, bound to an object, and registered in
the space's CRDT. Content is cached locally and backed up to the
network's fileV2 nodes. There are no standalone file objects.

Surface: `Space.Files()` (`space/files.go`) for members,
`Space.Payloads()` (`space/payloads.go`) for keyless readers, and the
cache controls on `SDK` (`FileCacheSize`, `FreeUpFileCache`,
`SweepFileCache`).

## The `payloads` dataset

Each file is one row in the `payloads` dataset on a **payloads object**:
a derived child of the object the file is bound to, created on the
first `Attach`.

- Signed owner: seed `builtin:payloads` with `ParentId = ownerId`.
  any-sync cascade-deletes it with the owner.
- Derived owner: unparented seed `builtin:payloads/<ownerId>`. any-sync
  rejects a derived object as a parent, so the owner id goes into the
  seed to keep the child id unique per owner. Being derived itself, it
  is never deleted and outlives its owner.

A deleted owner's files are gone from the delete on, for both shapes:
reads check the owner, so its rows neither list, resolve by fileId nor
count in stats, even while the payloads object is loaded. GC reclaims
their CARs and the queue drops their pending uploads.

A payloads object's tree changes are **plaintext** at the any-sync
level, so nodes can read rows for refcount, GC, quota and durability
without a space key. The privacy boundary is the sealed `enc` field.

| Field | Scope | Meaning |
|---|---|---|
| row id | — | `fileId`, derived from the creating change |
| `rootCid` | synced | UnixFS root of the encrypted file; absent for inline files |
| `size` | synced | plaintext size in bytes |
| `networkSign` | synced | verified custody receipt `{fileNetworkId}/{base64(sig)}`; absent until durable, never on inline rows |
| `objectId` | synced | the object the file is bound to |
| `author` | derived | account that attached the file |
| `enc` | synced | `{kid, ct}`: member-only secrets |

`ct` is AES-256-GCM under a key derived from the space read key; `kid`
is the ACL key-record id of that read key, so rows sealed before a key
rotation still open. The sealed payload is
`{key, name, sha256, mime, inline, variant, variantOf}`. Unknown keys
are ignored on read, so metadata can grow without breaking older
readers. The schema is non-dynamic: undeclared cleartext fields are
rejected on both routes.

## Storage tiers

`Attach` picks the tier from the content; callers never choose. The one
exception is the account avatar (`identities.md` § Avatars), which the
SDK itself pins to the full tier so non-members can fetch it by
`rootCid`.

- **Inline** — size < 4096 bytes. The bytes ride inside `enc`. No
  `rootCid`, no upload, durable by construction.
- **Bound** — the per-space dedup index (plaintext SHA-256) finds an
  existing file with the same content. The new row reuses the donor's
  `rootCid`, wrapped key and receipt; no bytes move. A row bound to a
  not-yet-durable donor gets its own backup job.
- **Full** — a random per-file key, AES-256-CFB with a zero IV
  (byte-compatible with anytype-heart), a UnixFS DAG over the
  ciphertext, and one CARv2 per file keyed by its root CID. The zero IV
  is safe because keys are never reused. Integrity comes from the CIDs,
  so only CID-verified bytes reach the decryptor.

Dedup is per space. Per-file random keys mean a `rootCid` never repeats
across spaces.

## Attach and backup

0. Check the owner before touching the reader: `ErrNotFound` when it
   isn't on this device, `ErrObjectDeleted` when it is deleted or
   queued for deletion (a child cascaded from its parent included).
1. Spool the reader, compute SHA-256, choose the tier.
2. Full tier: encrypt, build the DAG, finalize the local CAR.
3. Register the row: one CRDT change. The file now exists for every
   member, whether or not backup succeeds.
4. Enqueue a `durable` job and return. Attach never waits on the
   network: `FileInfo.Durable` is true only for an inline file or one
   bound to a durable donor.
5. A queue worker runs the durable phase: broker `Upload` → presigned
   HTTP PUT of the CAR → `RequestSign` → verify the receipt → write
   `networkSign`. The flip reaches every member as a row update and the
   local status stream as a `durable` transition.

The bytes are servable to peers from the moment Attach returns: the P2P
file source reads the local CAR and does not look at `networkSign`.

The receipt is signed by the file fleet key (`fileNetworkId` from the
network config) over `{networkId, spaceId, rootCid, size, signedAt}`;
every field is checked before `networkSign` is recorded. A network
config without `fileNetworkId` leaves files registered but never
durable.

Transport failures (offline, node down, object store unreachable) end
the attempt and leave the job to the queue's backoff. Broker outcomes
from lazy space activation, `NotResponsible` routing and the post-PUT
visibility window retry the broker call alone, inside the durable-wait
budget; the bytes move once per attempt. Limit and auth refusals are
terminal for the attempt. A PUT that moves no byte for a minute is
aborted; a slow one runs as long as it progresses.

Rows that share a root share one upload: drives of one root are
serialized, and a row whose sibling already holds a receipt takes that
receipt.

Crash safety: each attach writes its own intent marker on the root
before the row write, and the job is persisted before Attach returns,
so a crash never leaves an unsigned row that GC treats as garbage or
the queue forgets. When registration fails before the row write, for
any reason (the owner was deleted during the upload, the space key is
unavailable, the context ended), no row references the new CAR, so it
and its marker are dropped; a bound upload drops only its marker, the
CAR being the donor's. A failure in the write itself keeps both for the
sweep. When a root still carries a marker past the grace window — whether
or not a live row already references the root — the sweep re-links and
re-queues every row of each marking owner that holds the root, then clears
the markers; when no marking owner has such a row (its owner was deleted
since, or the crash preceded the row) and no other live row references the
root, the orphaned CAR is deleted as well.

## Background work

One persistent queue (`internal/files/status`) with two job kinds:

- `durable` — drive an unsigned row to a verified receipt.
- `pin` — fetch a file's full content (`Files().Pin`).

Up to four jobs run at once, and the two kinds alternate when both are
due. Deleting a file removes its jobs and cancels a running attempt.

Jobs survive restarts, and a backoff does not: every job that ran in
an earlier session without succeeding is due when the queue starts and
its backoff starts over, so a file attached offline backs up as soon as
the app next runs online. Within a session failures back off from 30 s,
doubling to 10 min.

- **Storage limit**: the job parks on a 10-minute cadence and the file
  reports `limited`. `Files().Retry` makes it due immediately (e.g.
  after a quota raise).
- **No file nodes in the network config** (a local-only network):
  nothing is attempted and no failure is counted; the job re-checks
  every minute, so the backup starts once a config with file nodes
  arrives. The file reports `inflight`.

## Open

`Open(ctx, fileId, variant)` returns a seekable reader over verified
plaintext. `Seek` reads nothing: a position whose bytes cannot be had
fails the `Read` there. Content resolves through a source ladder:

1. Local store.
2. A peer holding the CAR, when p2p is enabled (`internal/files/filep2p`):
   a LAN peer, then a connected global peer. For a file with no public
   object to read (not durable, or no public read base), global peers
   that are not connected are dialed too ([global-p2p](global-p2p.md)
   § Budget). Peers serve ciphertext and
   every block is CID-verified, so a peer can neither read nor corrupt
   content.
3. Public HTTP GET with Range on `{publicReadBaseUrl}/blob/{spaceId}/{rootCid}`,
   for durable files only. The base URL is resolved once from the
   network's fileV2 nodes and cached; `config.Files.PublicReadBaseUrl`
   overrides it for deployments that front the object store themselves.
   When that URL answers 404 or 403, the SDK asks a fileV2 node for a
   URL of the object (`RequestDownload`) and repeats the read there at
   once. An open or a background fetch asks at most once, and each node
   has 8 s to answer before the next one is asked. A URL from the node
   that fails, for any reason, sends the read back to the public URL
   and is not used again.
   When the node refuses, as it does for a caller that is not a member
   of the space, or does not know the object, the first read of the
   object retries the public URL five times, 2 s apart, and then fails.

Every fetched block is verified and persisted into a sparse local CAR,
so streaming, seeking and interrupted reads accrete toward a complete
copy. A file that is neither local, durable, nor held by a reachable
peer fails with `ErrFileNotAvailable`, as does a read whose only source
is a peer that stops answering, or whose public read cannot reach its
host or gets a 429 or 5xx.

A peer that fails a dial or an availability check is skipped for 5 s,
doubling per consecutive failure up to a minute, and asked again after
that; any answer clears it. A peer that answers with a refusal, because
it does not list this device with the space yet, is not skipped at all.
A peer that serves invalid content is skipped for 5 minutes. The error
says when peers that may hold the file are only waiting out that
backoff.

## Status

`Status` derives state on read from the row and the queue:

| State | Meaning |
|---|---|
| `durable` | receipt recorded, or inline |
| `inflight` | registered; backup queued, running, or driven by another device |
| `limited` | the network refused backup for storage limit |

A device that completes its local copy of a file that is not durable, by
reading it to the end or by a pin, and that may write to the space queues
the backup itself 45–90 s later. The file then survives a creator that
never uploads it; the job does nothing if the row gained `networkSign`
in the meantime. Tech-space files are taken over by a pin only: there a
queued backup marks the device that set an avatar.

`FileStatus` also reports `Cached` (complete local copy), `Attempts` and
`LastErr`. `SubscribeStatus` delivers local transitions only (attach,
backup progress and failure, pin completion, retries); a backup finished
by another device shows up through `Status` / `Get`. `Stats` returns
per-space counts.

## Variants

A variant (e.g. a thumbnail the embedder rendered) is an ordinary sibling
row on the same object, tagged with `variant` / `variantOf` inside `enc`.
It has its own tier, durability and lifecycle; the network sees
independent files. `Attach` requires both fields together and an original
bound to the same object (`ErrFileVariantInvalid`).
`Open(originalId, variant)` resolves the sibling.

## Delete

`Delete` removes the row in one synced change, cancels pending work and
releases the local content ref. Deleting an original also deletes its
variants; a keyless reader cannot see `variantOf` and deletes only the
addressed row. Content shared with a surviving row stays. fileprotov2
has no delete RPC: the broker's row-driven accounting stops counting a
file once the deletion syncs. A second `Delete` returns `ErrNotFound`.

## Local cache

Layout under the store root:

```
<root>/tmp/<rand>.car                    in-progress builds, swept on open
<root>/<spaceId>/<shard>/<rootCid>.car   one CARv2 per file
```

The CAR is byte-identical to the uploaded object. Hot metadata
(download bitmap, refs, dedup index, LRU access time) lives in any-store;
blob bytes never enter the DB. Space deletion is one recursive remove.

Reclamation is embedder-driven. The rule everywhere: bytes are dropped
only when refetchable (a referencing row carries a receipt, or the file
is a contact's avatar) or unreferenced; the only copy of a
not-yet-durable file is never dropped.

- `Files().Offload(fileId)` — drop one file's local bytes.
  `ErrFileNotBackedUp` unless durable; inline files are a no-op. Content
  shared through dedup is offloaded for every row that uses it.
- `SDK.FreeUpFileCache(bytes)` — LRU sweep toward a byte target; returns
  what was actually freed. If any consulted space cannot be resolved, its
  cached files are retained and `*FileCacheBlockedError` is returned
  alongside the bytes freed from healthy spaces.
- `SDK.SweepFileCache` — safety pass: prune refs of deleted rows, delete
  CARs unreferenced for 24 h, offload partials of durable files untouched
  for 7 days. Runs periodically only when `config.Files.GCInterval > 0`.
- `SDK.FileCacheSize` — local bytes across all spaces.

## Listing and queries

- `List(opts)` — typed `FileInfo`s; `ObjectId` is the indexed fast path,
  `Limit` caps the result. An unfiltered listing walks every file in the
  space; large-space consumers page or use `Query` / `Changes`.
- `Query(objectId)` — the generic query surface over one object's rows
  (cleartext fields only). `ErrNotFound` until the object's first file is
  attached.
- `Get(fileId)` — one `FileInfo`. Member-only fields (`Name`, `Mime`,
  `Variant`, `VariantOf`) are empty without the space key.

## Keyless readers

`Space.Payloads()` exposes the cleartext index for an embedder without
the space key, such as the filenode-v2 broker running headless with
selective sync: `ListObjects` returns payloads objects classified by their
signed root change type, `ListRows` returns one object's rows with the
sealed secrets withheld.

The view also implements `PayloadsInspector`, the completeness check for a
reader that indexes every payloads object. `InspectObjects` lists the
materialized payloads trees with their watermarks, and in `Unresolved` the
head entries it cannot prove to be another tree type. It is an ordered
two-step snapshot:

1. One any-sync storage transaction reads `MaxLastAddSeq`, the head entries
   and each tree's `MaxStoredAddSeq`: the highest add sequence among its
   stored, attached, non-root changes, 0 for a root-only tree.
2. One SDK-db transaction, opened after the first ends, reads `Generation`,
   `MaxApplySeq` and each tree's `MaxAddSeq`, `ReindexPending`,
   `ReplayWindowOpen`, `Stale` and `Health`.

Storage commits a change before the SDK replays it, so
`PayloadsTreeInfo.Complete()` proves that every change stored at step 1 has
been replayed: `MaxAddSeq >= MaxStoredAddSeq` with no pending rebuild, open
replay window, stale handler version, parked change or unsatisfied upgrade
mark. Replayed means applied to the rows, or skipped for good: a payload
that does not decode and a change for a dataset the store does not project
move the cursor without a row. A concurrent write can only make a tree
report incomplete. `LastAddSeq` also moves when known changes are
redelivered, so it is not the bound to compare `MaxAddSeq` with.

The proof needs the sync storage to keep every commit the rows were built
from: a storage file that loses its last commits reuses their add sequences
for other changes, and a tree replayed past a lost change then reports
complete without the change stored in its place. A reader that deletes data
on this proof sets `config.Storage.DurableSpaceCommits`, which syncs every
storage commit to disk, and does not run on a storage file restored from a
backup older than its SDK db.

A tree can stay incomplete for as long as its cause lasts: a change sealed
with a read key the reader does not hold, a change for a type the reader
does not sync, or a change of a protocol version the SDK does not support.
