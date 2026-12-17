------------------------------ MODULE FuseCommit ------------------------------
\* CommitSink of one Fuse table: each writer reads a base snapshot, prepares
\* its change, and commits with table-version CAS. On TABLE_VERSION_MISMATCHED
\* it refreshes the table and regenerates its snapshot on the latest one:
\* appends are put in front of the latest segments, mutations apply only if the
\* segments they removed or replaced still exist in the latest snapshot.
EXTENDS Integers, FiniteSets, Sequences, TLC

CONSTANTS
    N,              \* writers 1..N; each runs one append, compaction or delete
    MaxRetries,     \* backoff budget, in failed CAS attempts
    CheckExists,    \* code fact: is_modified_segments_exists_in_latest
    LostReply,      \* environment: Meta applies a CAS but the reply is lost and
                    \* the client retries it, which then fails the version check
    DetectOwnCommit \* candidate fix: after a mismatch, find the own snapshot in the history

W == 1..N
InitSegs == {1, 2}
InitRows == {1, 2}
\* Segment and row ids handed out to writers: writer i creates segment 10+i and row 10+i.
NewSeg(i) == 10 + i
NewRow(i) == 10 + i

VARIABLES
    head,      \* segments of the table's current snapshot
    ver,       \* table version (seq)
    history,   \* writers whose snapshot was committed, in order
    content,   \* segment -> rows
    wr,        \* per writer state
    lostOnce   \* per writer: its one lost reply was used

vars == <<head, ver, history, content, wr, lostOnce>>

Committed(i) == \E k \in 1..Len(history) : history[k] = i
Rows(S) == UNION {content[s] : s \in S}

Init ==
    /\ head = InitSegs
    /\ ver = 1
    /\ history = <<>>
    /\ content = [s \in InitSegs \cup {NewSeg(i) : i \in W} |->
                    IF s \in InitSegs THEN {s} ELSE {}]
    /\ wr = [i \in W |-> [pc |-> "idle", removed |-> {}, added |-> {}, snap |-> {},
                          expect |-> 0, retries |-> 0, del |-> {}, kind |-> "none"]]
    /\ lostOnce = [i \in W |-> FALSE]

\* The writer's pipeline reads the base snapshot and produces its CommitMeta.
Start(i) ==
    /\ wr[i].pc = "idle"
    /\ \/ /\ content' = [content EXCEPT ![NewSeg(i)] = {NewRow(i)}]
          /\ wr' = [wr EXCEPT ![i] = [@ EXCEPT !.pc = "commit", !.kind = "append", !.removed = {},
                      !.added = {NewSeg(i)}, !.snap = head \cup {NewSeg(i)}, !.expect = ver]]
       \/ /\ Cardinality(head) >= 2
          /\ \E a, b \in head :
                /\ a # b
                /\ content' = [content EXCEPT ![NewSeg(i)] = content[a] \cup content[b]]
                /\ wr' = [wr EXCEPT ![i] = [@ EXCEPT !.pc = "commit", !.kind = "compact",
                            !.removed = {a, b},
                            !.added = {NewSeg(i)},
                            !.snap = (head \ {a, b}) \cup {NewSeg(i)}, !.expect = ver]]
       \/ /\ \E a \in head : \E r \in content[a] :
                LET rest == content[a] \ {r}
                    added == IF rest = {} THEN {} ELSE {NewSeg(i)}
                IN /\ content' = [content EXCEPT ![NewSeg(i)] = rest]
                   /\ wr' = [wr EXCEPT ![i] = [@ EXCEPT !.pc = "commit", !.kind = "delete",
                               !.removed = {a},
                               !.added = added, !.snap = (head \ {a}) \cup added,
                               !.expect = ver, !.del = {r}]]
    /\ UNCHANGED <<head, ver, history, lostOnce>>

\* update_table_meta: CAS on the table version.
Apply(i) ==
    /\ head' = wr[i].snap
    /\ ver' = ver + 1
    /\ history' = Append(history, i)

TryCommit(i) ==
    /\ wr[i].pc = "commit"
    /\ IF ver = wr[i].expect
       THEN /\ Apply(i)
            /\ wr' = [wr EXCEPT ![i].pc = "ok"]
       ELSE /\ wr' = [wr EXCEPT ![i].pc = "mismatch"]
            /\ UNCHANGED <<head, ver, history>>
    /\ UNCHANGED <<content, lostOnce>>

\* Environment: the CAS is applied, the reply is lost, and the client's retry
\* of the same request fails the version check.
TryCommitLost(i) ==
    /\ LostReply /\ ~lostOnce[i]
    /\ wr[i].pc = "commit"
    /\ ver = wr[i].expect
    /\ Apply(i)
    /\ lostOnce' = [lostOnce EXCEPT ![i] = TRUE]
    /\ wr' = [wr EXCEPT ![i].pc = "mismatch"]
    /\ UNCHANGED content

\* Recoverable error: back off, or abort when the budget is spent.
\* With DetectOwnCommit, a mismatch first looks for the own snapshot in the history.
Backoff(i) ==
    /\ wr[i].pc = "mismatch"
    /\ wr' = IF DetectOwnCommit /\ Committed(i)
             THEN [wr EXCEPT ![i].pc = "ok"]
             ELSE [wr EXCEPT ![i] = [@ EXCEPT
                !.pc = IF wr[i].retries < MaxRetries THEN "refresh" ELSE "err",
                !.retries = wr[i].retries + 1]]
    /\ UNCHANGED <<head, ver, history, content, lostOnce>>

\* RefreshTable, then GenerateSnapshot on the latest snapshot.
Refresh(i) ==
    /\ wr[i].pc = "refresh"
    /\ IF wr[i].kind = "append"
       THEN \* ensure_segments_unique rejects an append already in the latest snapshot
            IF wr[i].added \cap head # {}
            THEN wr' = [wr EXCEPT ![i].pc = "err"]
            ELSE wr' = [wr EXCEPT ![i] = [@ EXCEPT !.pc = "commit",
                          !.snap = head \cup wr[i].added, !.expect = ver]]
       ELSE IF CheckExists /\ ~(wr[i].removed \subseteq head)
            THEN \* UnresolvableConflict
                 wr' = [wr EXCEPT ![i].pc = "err"]
            ELSE wr' = [wr EXCEPT ![i] = [@ EXCEPT !.pc = "commit",
                          !.snap = (head \ wr[i].removed) \cup wr[i].added, !.expect = ver]]
    /\ UNCHANGED <<head, ver, history, content, lostOnce>>

Next ==
    \E i \in W : Start(i) \/ TryCommit(i) \/ TryCommitLost(i) \/ Backoff(i) \/ Refresh(i)

-----------------------------------------------------------------------------
TypeOK ==
    /\ head \subseteq DOMAIN content
    /\ \A i \in W : wr[i].pc \in {"idle", "commit", "mismatch", "refresh", "ok", "err"}

\* Expected rows: the initial rows plus committed appends minus committed deletes.
Expected ==
    (InitRows \cup {NewRow(i) : i \in {j \in W : wr[j].kind = "append" /\ Committed(j)}})
        \ UNION {wr[i].del : i \in {j \in W : wr[j].kind = "delete" /\ Committed(j)}}

\* No committed change is lost and none is applied twice.
RowsMatchCommits == Rows(head) = Expected
NoDuplicateRows == \A s, t \in head : s # t => content[s] \cap content[t] = {}

\* What the statement reports matches what Meta holds.
ErrorMeansNotCommitted == \A i \in W : wr[i].pc = "err" => ~Committed(i)
OkMeansCommitted == \A i \in W : wr[i].pc = "ok" => Committed(i)

\* Witnesses (expected to be violated).
NeverRebasedCommit == ~\E i \in W : wr[i].pc = "ok" /\ wr[i].retries > 0
NeverUnresolvable == ~\E i \in W : wr[i].pc = "err" /\ wr[i].kind # "append"
=============================================================================
