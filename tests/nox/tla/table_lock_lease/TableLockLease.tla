---------------------------- MODULE TableLockLease ----------------------------
\* Table lock v2: queries queue by PutSequential revision, the smallest live
\* revision owns the lock, waiters watch their predecessor, and a LeaseKeeper
\* renews each revision until the holder is dropped. Meta TTL expiry is the
\* environment. One table; queries Q; each query takes the lock once.
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    N,              \* number of queries
    KillOwner,      \* fix: on_renew_failed kills the query context that holds the lock
    Relist          \* code fact: after the predecessor is deleted, list all revisions again

Q == 1..N
None == 0

VARIABLES
    pc,       \* per query: "idle" "check" "waiting" "holding" "done" "failed" "aborted"
    rev,      \* per query: its revision, None before create_lock_revision
    prev,     \* per waiting query: the revision it watches
    rows,     \* live lock rows in Meta (revisions)
    seq,      \* PutSequential counter
    keeper,   \* per query: "none" "running" "stopping" "released" "failed"
    aborted,  \* per query: QueryContextShared aborting flag
    lost,     \* per query: on_renew_failed ran
    lateCommit \* some query committed after its on_renew_failed ran

vars == <<pc, rev, prev, rows, seq, keeper, aborted, lost, lateCommit>>

Terminal == {"done", "failed", "aborted"}
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Max(S) == CHOOSE x \in S : \A y \in S : x >= y

Init ==
    /\ pc = [q \in Q |-> "idle"]
    /\ rev = [q \in Q |-> None]
    /\ prev = [q \in Q |-> None]
    /\ rows = {}
    /\ seq = 0
    /\ keeper = [q \in Q |-> "none"]
    /\ aborted = [q \in Q |-> FALSE]
    /\ lost = [q \in Q |-> FALSE]
    /\ lateCommit = FALSE

\* LockHolder::start: create_lock_revision, then LeaseKeeper::start, with no
\* await in between.
Create(q) ==
    /\ pc[q] = "idle"
    /\ seq' = seq + 1
    /\ rows' = rows \cup {seq + 1}
    /\ rev' = [rev EXCEPT ![q] = seq + 1]
    /\ keeper' = [keeper EXCEPT ![q] = "running"]
    /\ pc' = [pc EXCEPT ![q] = "check"]
    /\ UNCHANGED <<prev, aborted, lost, lateCommit>>

\* Dropping the LockHolder (acquisition error or cancellation, or the guard
\* after release) calls LeaseKeeper::shutdown: CAS RUNNING -> SHUTDOWN_REQUESTED.
DropHolder(q, to) ==
    /\ pc' = [pc EXCEPT ![q] = to]
    /\ keeper' = [keeper EXCEPT ![q] = IF @ = "running" THEN "stopping" ELSE @]

\* LockHolder::acquire loop body: list, sort, find own position.
Check(q) ==
    /\ pc[q] = "check"
    /\ IF rev[q] \notin rows
       THEN \* ErrorCode::LeaseExpired
            /\ DropHolder(q, "failed")
            /\ UNCHANGED prev
       ELSE IF rev[q] = Min(rows)
       THEN \* extend_lock_revision(acquired) succeeds on the live row
            /\ pc' = [pc EXCEPT ![q] = "holding"]
            /\ UNCHANGED <<keeper, prev>>
       ELSE \* watch_deletion(prev) then get_lock(prev): prev is still live
            /\ prev' = [prev EXCEPT ![q] = Max({r \in rows : r < rev[q]})]
            /\ pc' = [pc EXCEPT ![q] = "waiting"]
            /\ UNCHANGED keeper
    /\ UNCHANGED <<rows, seq, rev, aborted, lost, lateCommit>>

\* The delete event of the watched predecessor arrives.
Wake(q) ==
    /\ pc[q] = "waiting"
    /\ prev[q] \notin rows
    /\ IF Relist
       THEN pc' = [pc EXCEPT ![q] = "check"]
       ELSE pc' = [pc EXCEPT ![q] = "holding"]
    /\ prev' = [prev EXCEPT ![q] = None]
    /\ UNCHANGED <<rows, seq, rev, keeper, aborted, lost, lateCommit>>

\* acquire_timeout elapses, or the statement is cancelled while it waits.
GiveUp(q) ==
    /\ pc[q] \in {"check", "waiting"}
    /\ DropHolder(q, "failed")
    /\ UNCHANGED <<rows, seq, rev, prev, aborted, lost, lateCommit>>

\* The holder commits the table while it believes it owns the lock.
Commit(q) ==
    /\ pc[q] = "holding"
    /\ ~aborted[q]
    /\ lateCommit' = (lateCommit \/ lost[q])
    /\ UNCHANGED <<pc, rev, prev, rows, seq, keeper, aborted, lost>>

\* The statement finishes and drops its LockGuard.
Finish(q) ==
    /\ pc[q] = "holding"
    /\ ~aborted[q]
    /\ DropHolder(q, "done")
    /\ UNCHANGED <<rows, seq, rev, prev, aborted, lost, lateCommit>>

\* A killed query unwinds and drops its guard.
Unwind(q) ==
    /\ pc[q] = "holding"
    /\ aborted[q]
    /\ DropHolder(q, "aborted")
    /\ UNCHANGED <<rows, seq, rev, prev, aborted, lost, lateCommit>>

\* Environment: renewals do not reach Meta for a full TTL and the row expires.
Expire(q) ==
    /\ keeper[q] = "running"
    /\ rev[q] \in rows
    /\ rows' = rows \ {rev[q]}
    /\ UNCHANGED <<pc, rev, prev, seq, keeper, aborted, lost, lateCommit>>

\* LeaseKeeper::try_extend on a missing row: LeaseExpired is not retryable, so
\* finish_renew_failure runs and the keeper calls on_renew_failed.
RenewFail(q) ==
    \* finish_renew_failure: CAS RUNNING -> RENEW_FAILED; a requested shutdown wins.
    /\ keeper[q] = "running"
    /\ rev[q] \notin rows
    /\ keeper' = [keeper EXCEPT ![q] = "failed"]
    /\ lost' = [lost EXCEPT ![q] = TRUE]
    \* Code before the fix looked the query id up as a session id and found nothing.
    /\ aborted' = [aborted EXCEPT ![q] = IF KillOwner THEN TRUE ELSE @]
    /\ UNCHANGED <<pc, rev, prev, rows, seq, lateCommit>>

\* LeaseKeeper::run after shutdown: try_delete removes the row.
Release(q) ==
    /\ keeper[q] = "stopping"
    /\ rows' = rows \ {rev[q]}
    /\ keeper' = [keeper EXCEPT ![q] = "released"]
    /\ UNCHANGED <<pc, rev, prev, seq, aborted, lost, lateCommit>>

Next ==
    \E q \in Q :
        \/ Create(q) \/ Check(q) \/ Wake(q) \/ GiveUp(q)
        \/ Commit(q) \/ Finish(q) \/ Unwind(q)
        \/ Expire(q) \/ RenewFail(q) \/ Release(q)

-----------------------------------------------------------------------------
TypeOK ==
    /\ pc \in [Q -> {"idle", "check", "waiting", "holding"} \cup Terminal]
    /\ keeper \in [Q -> {"none", "running", "stopping", "released", "failed"}]
    /\ rows \subseteq 1..seq
    /\ aborted \in [Q -> BOOLEAN] /\ lost \in [Q -> BOOLEAN]

\* The protocol: at most one query holds the lock on a live row.
AtMostOneLiveHolder ==
    Cardinality({q \in Q : pc[q] = "holding" /\ rev[q] \in rows}) <= 1

\* LeaseKeeper contract: once renewal failed and on_renew_failed ran, the owner
\* is stopped, so it cannot commit as the lock holder afterwards.
NoCommitAfterLeaseLoss == ~lateCommit

\* A dropped holder never leaves its keeper renewing.
NoOrphanKeeper == \A q \in Q : pc[q] \in Terminal => keeper[q] # "running"

\* A released keeper has deleted its row.
ReleaseDeletes == \A q \in Q : keeper[q] = "released" => rev[q] \notin rows

\* Witnesses (expected to be violated).
NeverHolds == \A q \in Q : pc[q] # "holding"
NeverWaitThenHold == ~\E q \in Q : pc[q] = "holding" /\ rev[q] > 1
NeverLeaseLost == \A q \in Q : ~(lost[q] /\ pc[q] = "aborted")
\* Even with the fix a holder can still commit between expiry and the failed
\* renewal; the commit itself is guarded by table-version OCC.
NoStaleHolderOverlap ==
    ~\E p, q \in Q : p # q /\ pc[p] = "holding" /\ pc[q] = "holding"
=============================================================================
