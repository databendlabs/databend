----------------------------- MODULE SegmentClaim -----------------------------
\* Segment claims of one table: a claim is put with PutSequential and a TTL,
\* then Meta lists the table's claims; the claim wins iff no smaller live claim
\* overlaps its segments, the loser deletes its own record, and the winner
\* refreshes its TTL and hands the claim to a LeaseKeeper.
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    N,           \* number of reclustering queries (1..3)
    PutFirst     \* code fact: put the claim before listing the other claims

Q == 1..N
\* Fixed candidate sets: 1 and 2 overlap, 2 and 3 overlap, 1 and 3 are disjoint.
Segs == <<{1, 2}, {2, 3}, {3, 4}>>
None == 0

VARIABLES
    pc,      \* "idle" "put" "listed" "owner" "lost" "failed" "done" "aborted"
    id,      \* claim id of each query, None before the put
    seen,    \* ids and sets listed before the put (PutFirst = FALSE only)
    claims,  \* live claim records: id -> owner query
    seq,
    keeper,  \* "none" "running" "stopping" "released" "failed"
    aborted,
    lost,
    lateCommit

vars == <<pc, id, seen, claims, seq, keeper, aborted, lost, lateCommit>>

Live == DOMAIN claims
OwnerOf(c) == claims[c]
Overlaps(q, c) == Segs[q] \cap Segs[OwnerOf(c)] # {}
Without(f, c) == [x \in DOMAIN f \ {c} |-> f[x]]
With(f, c, v) == [x \in DOMAIN f \cup {c} |-> IF x = c THEN v ELSE f[x]]

Init ==
    /\ pc = [q \in Q |-> "idle"]
    /\ id = [q \in Q |-> None]
    /\ seen = [q \in Q |-> {}]
    /\ claims = [c \in {} |-> 0]
    /\ seq = 0
    /\ keeper = [q \in Q |-> "none"]
    /\ aborted = [q \in Q |-> FALSE]
    /\ lost = [q \in Q |-> FALSE]
    /\ lateCommit = FALSE

\* create_segment_claim: PutSequential with TTL.
Put(q) ==
    /\ pc[q] = "idle"
    /\ seq' = seq + 1
    /\ claims' = With(claims, seq + 1, q)
    /\ id' = [id EXCEPT ![q] = seq + 1]
    /\ pc' = [pc EXCEPT ![q] = IF PutFirst THEN "put" ELSE "listed"]
    /\ UNCHANGED <<seen, keeper, aborted, lost, lateCommit>>

\* Mutation only: the other claims were listed before this put.
ListEarly(q) ==
    /\ ~PutFirst
    /\ pc[q] = "idle"
    /\ seen' = [seen EXCEPT ![q] = {c \in Live : Overlaps(q, c)}]
    /\ UNCHANGED <<pc, id, claims, seq, keeper, aborted, lost, lateCommit>>

\* list_segment_claims, then the overlap check against smaller claim ids.
Decide(q) ==
    /\ pc[q] \in {"put", "listed"}
    /\ LET conflict ==
             IF PutFirst
             THEN \E c \in Live : c < id[q] /\ Overlaps(q, c)
             ELSE seen[q] # {}
       IN IF conflict
          THEN \* delete_segment_claim; claim_id = None
               /\ claims' = Without(claims, id[q])
               /\ pc' = [pc EXCEPT ![q] = "lost"]
               /\ UNCHANGED keeper
          ELSE IF id[q] \in Live
          THEN \* crud_update_existing refreshes the full TTL; the holder starts
               /\ pc' = [pc EXCEPT ![q] = "owner"]
               /\ keeper' = [keeper EXCEPT ![q] = "running"]
               /\ UNCHANGED claims
          ELSE \* LeaseExpired while acquiring
               /\ pc' = [pc EXCEPT ![q] = "failed"]
               /\ UNCHANGED <<claims, keeper>>
    /\ UNCHANGED <<id, seen, seq, aborted, lost, lateCommit>>

Commit(q) ==
    /\ pc[q] = "owner" /\ ~aborted[q]
    /\ lateCommit' = (lateCommit \/ lost[q])
    /\ UNCHANGED <<pc, id, seen, claims, seq, keeper, aborted, lost>>

\* The recluster pipeline finishes or unwinds after a kill and drops its guard.
Finish(q) ==
    /\ pc[q] = "owner"
    /\ pc' = [pc EXCEPT ![q] = IF aborted[q] THEN "aborted" ELSE "done"]
    /\ keeper' = [keeper EXCEPT ![q] = IF @ = "running" THEN "stopping" ELSE @]
    /\ UNCHANGED <<id, seen, claims, seq, aborted, lost, lateCommit>>

\* Environment: the record's TTL runs out (before acquisition or during an outage).
Expire(c) ==
    /\ c \in Live
    /\ keeper[OwnerOf(c)] \in {"none", "running"}
    /\ claims' = Without(claims, c)
    /\ UNCHANGED <<pc, id, seen, seq, keeper, aborted, lost, lateCommit>>

\* LeaseKeeper renewal fails on the missing record; on_renew_failed = ctx.kill.
RenewFail(q) ==
    /\ keeper[q] = "running" /\ id[q] \notin Live
    /\ keeper' = [keeper EXCEPT ![q] = "failed"]
    /\ lost' = [lost EXCEPT ![q] = TRUE]
    /\ aborted' = [aborted EXCEPT ![q] = TRUE]
    /\ UNCHANGED <<pc, id, seen, claims, seq, lateCommit>>

Release(q) ==
    /\ keeper[q] = "stopping"
    /\ claims' = IF id[q] \in Live THEN Without(claims, id[q]) ELSE claims
    /\ keeper' = [keeper EXCEPT ![q] = "released"]
    /\ UNCHANGED <<pc, id, seen, seq, aborted, lost, lateCommit>>

Next ==
    \/ \E q \in Q : Put(q) \/ ListEarly(q) \/ Decide(q) \/ Commit(q) \/ Finish(q)
                    \/ RenewFail(q) \/ Release(q)
    \/ \E c \in Live : Expire(c)

-----------------------------------------------------------------------------
TypeOK ==
    /\ pc \in [Q -> {"idle", "put", "listed", "owner", "lost", "failed", "done", "aborted"}]
    /\ Live \subseteq 1..seq
    /\ \A c \in Live : OwnerOf(c) \in Q /\ id[OwnerOf(c)] = c

\* Two owners whose claims are both live never share a segment.
NoOverlappingLiveOwners ==
    \A p, q \in Q :
        (p # q /\ pc[p] = "owner" /\ pc[q] = "owner" /\ id[p] \in Live /\ id[q] \in Live)
            => Segs[p] \cap Segs[q] = {}

\* A loser or a failed acquisition leaves no record behind (apart from TTL).
LoserLeavesNoClaim == \A q \in Q : pc[q] = "lost" => id[q] \notin Live

NoCommitAfterLeaseLoss == ~lateCommit

\* Witnesses (expected to be violated).
NeverTwoOwners == Cardinality({q \in Q : pc[q] = "owner"}) < 2
\* Every claim fails and at least two lose to an overlap: a claim can lose to
\* a smaller claim that itself does not become the owner.
NeverSpuriousLoss ==
    ~/\ \A q \in Q : pc[q] \in {"lost", "failed"}
     /\ Cardinality({q \in Q : pc[q] = "lost"}) >= 2
=============================================================================
