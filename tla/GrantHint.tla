------------------------------ MODULE GrantHint ------------------------------
(***************************************************************************)
(* The devices of one account share a hint through the tech-space          *)
(* key-value store. Each device keeps one row, keyed by its peer id: the   *)
(* rights of the sync receipt it holds and the coordinator time the        *)
(* receipt was signed at, rewritten with every new receipt.                *)
(*                                                                         *)
(* Pending: a sibling's row gives other rights, and the device's receipt   *)
(* is not signed Margin after that row's. A pending device asks the        *)
(* coordinator for a receipt, at most once per Pause.                      *)
(*                                                                         *)
(* Follow-up: a device whose receipt changes rights, by whatever fetch,    *)
(* asks once more CacheAge later. A replica whose clock runs ahead may     *)
(* answer from a cache older than a grant change and sign it after the     *)
(* fresh receipt; the auth client then takes it as the newer one.          *)
(*                                                                         *)
(* The coordinator has replicas, each with a receipt cache: an entry is    *)
(* served until it expires, TTL after it was computed. A grant change      *)
(* clears the cache of the one replica that took it. Each replica signs    *)
(* with its own clock, Skew ahead of true time.                            *)
(*                                                                         *)
(* The auth client keeps the receipt it holds against an answer signed     *)
(* before it, and refetches CacheAge after an answer signed before it or   *)
(* in its second with other rights.                                        *)
(*                                                                         *)
(* Time is discrete. The store delivers a sibling's latest row within      *)
(* Deliver of the time a device fell behind it. Devices fetch on their     *)
(* own schedule (renewals, ExpectGrants) at most MaxOwn times in all and   *)
(* nothing requires them to: past the grant change, convergence must come  *)
(* from the hint, the follow-up and the auth client's refetch alone.       *)
(*                                                                         *)
(* Variant injects one known mistake:                                      *)
(*   "hashEnds"          the hash covers the receipt's end as well         *)
(*   "settleFirstAnswer" a row counts as checked after one refresh         *)
(*   "equalityOnly"      any differing row is pending, whatever its age    *)
(*   "publishOnChange"   a device republishes only when its rights change  *)
(*   "noFollowUp"        no refresh CacheAge after a change of rights      *)
(*   "followOnHint"      that refresh follows hint refreshes instead       *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    Devices,
    Replicas,
    Skew,        \* [Replicas -> Nat]: how far each replica's clock runs ahead
    Rights,      \* the rights values a receipt can give
    InitGrant,
    MaxT,        \* the last tick
    TTL,         \* receipt cache lifetime on a replica
    Pause,       \* least time between two hint refreshes of a device
    Deliver,     \* the store delivers a row within this time
    Margin,      \* a receipt signed this long after a row's settles it
    CacheAge,    \* the follow-up and the auth client's refetch come this long after
    MaxChanges,  \* grant changes in a behavior
    MaxOwn,      \* own-schedule fetches in a behavior, all devices together
    MaxDown,     \* devices that go offline for good
    Window,      \* Quiet: time after the last event within which hint refreshes stop
    Variant

ASSUME Variant \in {"correct", "hashEnds", "settleFirstAnswer", "equalityOnly",
                    "publishOnChange", "noFollowUp", "followOnHint"}

VARIABLES
    now,
    grant,      \* rights the coordinator's store gives the account
    epoch,      \* grant changes so far
    cache,      \* [Replicas -> [r, t, exp, ep]]: t the signing time, ep the epoch computed in
    rc,         \* [Devices -> [r, t, ep]]: the receipt each device holds
    row,        \* [Devices -> [r, t, ep]]: each device's row in the store
    seen,       \* [Devices -> [Devices -> [r, t, ep]]]: the rows each device has received
    due,        \* [Devices -> [Devices -> Int]]: when a device must have a sibling's latest row, -1 when it has it
    checked,    \* settleFirstAnswer only: the rows a device has refreshed for
    refetchAt,  \* when the auth client refetches after an unsettled answer, -1 for none
    followAt,   \* when a device refreshes after its rights changed, -1 for none
    lastHint,   \* when each device last refreshed for the hint
    own,
    down,
    known,      \* a device has taken a receipt computed after the last grant change
    lost,       \* a device has gone offline since then
    lastEvent   \* when the grant last changed or a device last fetched on its own schedule

vars == <<now, grant, epoch, cache, rc, row, seen, due, checked, refetchAt, followAt,
          lastHint, own, down, known, lost, lastEvent>>

Up == Devices \ down

Fresh(x) == x.ep = epoch /\ x.r = grant

Hash(x) == IF Variant = "hashEnds" THEN <<x.r, x.t>> ELSE x.r

RowPending(d, e) ==
    LET s == seen[d][e] IN
    /\ Hash(s) # Hash(rc[d])
    /\ CASE Variant = "equalityOnly"      -> TRUE
         [] Variant = "settleFirstAnswer" -> checked[d][e] # s
         [] OTHER                         -> rc[d].t < s.t + Margin

Pending(d) == \E e \in Devices \ {d} : RowPending(d, e)

\* What replica r answers now: its cached receipt while it lasts, else a fresh one.
Answer(r) ==
    IF now < cache[r].exp THEN cache[r]
    ELSE [r |-> grant, t |-> now + Skew[r], exp |-> now + TTL, ep |-> epoch]

\* Receipts are the same when they give the same rights and were signed in the
\* same second: the coordinator's signature is deterministic.
Same(x, y) == x.r = y.r /\ x.t = y.t

\* The auth client keeps the receipt it holds when the answer was signed before it.
Take(d, a) == IF a.t < rc[d].t \/ Same(a, rc[d]) THEN rc[d] ELSE [r |-> a.r, t |-> a.t, ep |-> a.ep]

Unsettled(d, a) == a.t < rc[d].t \/ (a.t = rc[d].t /\ a.r # rc[d].r)

Publishes(old, new) ==
    IF Variant = "publishOnChange" THEN Hash(old) # Hash(new) ELSE ~Same(old, new)

\* kind is "hint", "follow", "auth" or "own": what asked for the fetch.
Fetch(d, r, kind) ==
    LET a    == Answer(r)
        nrc  == Take(d, a)
        \* the follow-up a fetch leaves when it changes no rights
        rest == IF kind = "follow" THEN -1 ELSE followAt[d]
    IN
    /\ cache' = [cache EXCEPT ![r] = a]
    /\ rc' = [rc EXCEPT ![d] = nrc]
    /\ IF Publishes(rc[d], nrc)
         THEN /\ row' = [row EXCEPT ![d] = nrc]
              \* a device already behind keeps its deadline
              /\ due' = [x \in Devices |-> [due[x] EXCEPT ![d] =
                            IF x = d \/ @ >= 0 THEN @ ELSE now + Deliver]]
         ELSE UNCHANGED <<row, due>>
    /\ refetchAt' = [refetchAt EXCEPT ![d] = IF Unsettled(d, a) THEN now + CacheAge ELSE -1]
    /\ followAt' = [followAt EXCEPT ![d] =
                      CASE Variant = "noFollowUp"   -> -1
                        [] Variant = "followOnHint" -> IF kind = "hint" THEN now + CacheAge ELSE rest
                        [] OTHER                    -> IF nrc.r # rc[d].r THEN now + CacheAge ELSE rest]
    /\ known' = (known \/ Fresh(nrc))

HintFetch(d, r) ==
    /\ d \in Up
    /\ Pending(d)
    /\ now >= lastHint[d] + Pause
    /\ Fetch(d, r, "hint")
    /\ lastHint' = [lastHint EXCEPT ![d] = now]
    /\ checked' = IF Variant = "settleFirstAnswer" THEN [checked EXCEPT ![d] = seen[d]] ELSE checked
    /\ UNCHANGED <<now, grant, epoch, seen, own, down, lost, lastEvent>>

FollowFetch(d, r) ==
    /\ d \in Up
    /\ followAt[d] >= 0
    /\ now >= followAt[d]
    /\ Fetch(d, r, "follow")
    /\ UNCHANGED <<now, grant, epoch, seen, checked, lastHint, own, down, lost, lastEvent>>

AuthRefetch(d, r) ==
    /\ d \in Up
    /\ refetchAt[d] >= 0
    /\ now >= refetchAt[d]
    /\ Fetch(d, r, "auth")
    /\ UNCHANGED <<now, grant, epoch, seen, checked, lastHint, own, down, lost, lastEvent>>

OwnFetch(d, r) ==
    /\ d \in Up
    /\ own < MaxOwn
    /\ Fetch(d, r, "own")
    /\ own' = own + 1
    /\ lastEvent' = now
    /\ UNCHANGED <<now, grant, epoch, seen, checked, lastHint, down, lost>>

SetGrant(g, r0) ==
    /\ epoch < MaxChanges
    /\ g # grant
    /\ grant' = g
    /\ epoch' = epoch + 1
    /\ known' = FALSE
    /\ lost' = FALSE
    /\ lastEvent' = now
    /\ cache' = [cache EXCEPT ![r0].exp = 0]
    /\ UNCHANGED <<now, rc, row, seen, due, checked, refetchAt, followAt, lastHint, own, down>>

Receive(d, e) ==
    /\ d \in Up
    /\ d # e
    /\ seen[d][e] # row[e]
    /\ seen' = [seen EXCEPT ![d][e] = row[e]]
    /\ due' = [due EXCEPT ![d][e] = -1]
    /\ UNCHANGED <<now, grant, epoch, cache, rc, row, checked, refetchAt, followAt,
                   lastHint, own, down, known, lost, lastEvent>>

GoDown(d) ==
    /\ Cardinality(down) < MaxDown
    /\ d \notin down
    /\ down' = down \cup {d}
    /\ lost' = (lost \/ known)
    /\ UNCHANGED <<now, grant, epoch, cache, rc, row, seen, due, checked, refetchAt, followAt,
                   lastHint, own, known, lastEvent>>

\* Time does not pass a delivery or a refresh that is due.
Overdue ==
    \E d \in Up :
        \/ \E e \in Devices : due[d][e] >= 0 /\ now >= due[d][e]
        \/ Pending(d) /\ now >= lastHint[d] + Pause
        \/ refetchAt[d] >= 0 /\ now >= refetchAt[d]
        \/ followAt[d] >= 0 /\ now >= followAt[d]

Tick ==
    /\ now < MaxT
    /\ ~Overdue
    /\ now' = now + 1
    /\ UNCHANGED <<grant, epoch, cache, rc, row, seen, due, checked, refetchAt, followAt,
                   lastHint, own, down, known, lost, lastEvent>>

Init ==
    /\ now = 0
    /\ grant = InitGrant
    /\ epoch = 0
    /\ cache = [r \in Replicas |-> [r |-> InitGrant, t |-> 0, exp |-> 0, ep |-> 0]]
    /\ rc = [d \in Devices |-> [r |-> InitGrant, t |-> 0, ep |-> 0]]
    /\ row = rc
    /\ seen = [d \in Devices |-> rc]
    /\ due = [d \in Devices |-> [e \in Devices |-> -1]]
    /\ checked = seen
    /\ refetchAt = [d \in Devices |-> -1]
    /\ followAt = [d \in Devices |-> -1]
    /\ lastHint = [d \in Devices |-> -Pause]
    /\ own = 0
    /\ down = {}
    /\ known = TRUE
    /\ lost = FALSE
    /\ lastEvent = 0

Next ==
    \/ Tick
    \/ \E d \in Devices, r \in Replicas :
           HintFetch(d, r) \/ FollowFetch(d, r) \/ AuthRefetch(d, r) \/ OwnFetch(d, r)
    \/ \E g \in Rights, r \in Replicas : SetGrant(g, r)
    \/ \E d, e \in Devices : Receive(d, e)
    \/ \E d \in Devices : GoDown(d)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------

TypeOK ==
    /\ now \in 0..MaxT
    /\ grant \in Rights
    /\ epoch \in 0..MaxChanges
    /\ down \subseteq Devices

\* Nothing is left to happen without a new event: every row delivered, no device
\* pending, no refetch or follow-up due.
Quiescent ==
    \A d \in Up :
        /\ ~Pending(d)
        /\ followAt[d] < 0
        /\ refetchAt[d] < 0
        /\ \A e \in Devices : due[d][e] < 0

\* No behavior comes to rest with an online device on stale rights once a device
\* that stays online took a fresh receipt, or the store holds a fresh row.
NoStuck ==
    (Quiescent /\ ((known /\ ~lost) \/ \E e \in Devices : Fresh(row[e])))
        => \A d \in Up : rc[d].r = grant

\* Hint refreshes stop within Window of the last grant change or own fetch: no
\* device keeps another asking.
Quiet ==
    \A d \in Devices : lastHint[d] <= lastEvent + Window

=============================================================================
