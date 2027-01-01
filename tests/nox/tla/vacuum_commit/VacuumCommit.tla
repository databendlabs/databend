----------------------------- MODULE VacuumCommit -----------------------------
\* VACUUM (vacuum2) of one Fuse table against concurrent commits. Writers run
\* a statement (CommitSink, append or compaction) or an explicit transaction
\* (append, committed by commit_with_backoff). Vacuum selects a GC root and
\* deletes the segments older than the root that the root does not reference.
\* Time is integer ticks; a timestamp is the UUIDv7 time of an object key.
EXTENDS Integers, FiniteSets, Sequences, TLC

CONSTANTS
    N,             \* writers
    Delta,         \* segment_block_timestamp - snapshot_timestamp (retention or max_execute_time; 0 if transient)
    Retention,     \* vacuum retention period; 0 means vacuum all
    MaxTime,
    StmtTsCheck,   \* code fact: TableSnapshot::try_new rejects seg ts < adjusted snapshot ts
    TxnTsCheck,    \* code fact: try_rebuild_req aborts if txn_begin_timestamp < latest ts
    RootTs         \* code fact: delete only objects older than the GC root (not the LVT)

W == 1..N
Seg(i) == i            \* segment written by writer i; segment 0 is initial
Max2(a, b) == IF a > b THEN a ELSE b
Min2(a, b) == IF a < b THEN a ELSE b

VARIABLES
    now,
    snaps,    \* committed snapshots in order: [ts, segs]
    segTs,    \* segment -> timestamp
    alive,    \* segments not deleted
    wr,       \* per writer
    vac       \* vacuum: [pc, root (index), lvt]

vars == <<now, snaps, segTs, alive, wr, vac>>

Latest == snaps[Len(snaps)]

Init ==
    /\ now = 1
    /\ snaps = << [ts |-> 0, segs |-> {0}] >>
    /\ segTs = [s \in {0} \cup W |-> 0]
    /\ alive = {0}
    /\ wr = [i \in W |-> [pc |-> "idle", kind |-> "none", base |-> 0, snapTs |-> 0,
                          segTs |-> 0, removed |-> {}]]
    /\ vac = [pc |-> "idle", root |-> 0, lvt |-> 0]

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<snaps, segTs, alive, wr, vac>>

\* get_table_meta_timestamps: snapshot ts = max(now, base ts + 1),
\* segment/block ts = snapshot ts + Delta; the writer then writes its segment.
\* A transaction records the segment ts as its txn_begin_timestamp.
Start(i) ==
    /\ wr[i].pc = "idle"
    /\ LET st == Max2(now, Latest.ts + 1)
           sg == st + Delta
       IN \E kind \in {"append", "compact", "txn"} :
            /\ kind = "compact" => Latest.segs # {}
            /\ \E rm \in (IF kind = "compact" THEN {{s} : s \in Latest.segs} ELSE {{}}) :
                 /\ wr' = [wr EXCEPT ![i] = [pc |-> "written", kind |-> kind, base |-> Len(snaps),
                             snapTs |-> st, segTs |-> sg, removed |-> rm]]
                 /\ segTs' = [segTs EXCEPT ![Seg(i)] = sg]
                 /\ alive' = alive \cup {Seg(i)}
    /\ UNCHANGED <<now, snaps, vac>>

Publish(i, ts) ==
    /\ snaps' = Append(snaps, [ts |-> ts, segs |-> (Latest.segs \ wr[i].removed) \cup {Seg(i)}])
    /\ wr' = [wr EXCEPT ![i].pc = "committed"]

Abort(i) ==
    /\ wr' = [wr EXCEPT ![i].pc = "aborted"]
    /\ UNCHANGED snaps

\* CommitSink: commit on the base, or rebase on the latest snapshot after a
\* version mismatch (adjusted ts = max(snapshot ts, latest ts + 1)).
CommitStmt(i) ==
    /\ wr[i].pc = "written" /\ wr[i].kind \in {"append", "compact"}
    /\ IF Len(snaps) = wr[i].base
       THEN Publish(i, wr[i].snapTs)
       ELSE LET adj == Max2(wr[i].snapTs, Latest.ts + 1)
            IN IF ~(wr[i].removed \subseteq Latest.segs)
               THEN Abort(i)                    \* UnresolvableConflict
               ELSE IF StmtTsCheck /\ wr[i].segTs < adj
               THEN Abort(i)                    \* SnapshotTimestampConflict
               ELSE Publish(i, adj)
    /\ UNCHANGED <<now, segTs, alive, vac>>

\* COMMIT: commit the buffered snapshot, or rebuild it on the latest snapshot.
\* The rebuild uses the COMMIT statement's own timestamps, so only the
\* txn_begin_timestamp check guards the objects written earlier.
CommitTxn(i) ==
    /\ wr[i].pc = "written" /\ wr[i].kind = "txn"
    /\ IF Len(snaps) = wr[i].base
       THEN Publish(i, wr[i].snapTs)
       ELSE IF TxnTsCheck /\ wr[i].segTs < Latest.ts
            THEN Abort(i)                       \* SnapshotTimestampConflict
            ELSE Publish(i, Max2(now, Latest.ts + 1))
    /\ UNCHANGED <<now, segTs, alive, vac>>

\* prepare_snapshot_gc_selection / select_gc_root. Retention 0: the latest
\* snapshot is the root. Otherwise LVT = min(now - retention, latest ts); the
\* anchor is the last snapshot older than the LVT and the root is its parent.
VacSelect ==
    /\ vac.pc = "idle"
    /\ LET lvt == Min2(now - Retention, Latest.ts)
           before == {k \in 1..Len(snaps) : snaps[k].ts < lvt}
       IN IF Retention = 0
          THEN vac' = [pc |-> "selected", root |-> Len(snaps), lvt |-> Latest.ts]
          ELSE IF before = {}
          THEN vac' = [vac EXCEPT !.pc = "done"]
          ELSE LET anchor == CHOOSE k \in before : \A j \in before : j <= k
               IN IF anchor = 1
                  THEN vac' = [vac EXCEPT !.pc = "done"]   \* no prev_snapshot_id
                  ELSE vac' = [pc |-> "selected", root |-> anchor - 1, lvt |-> lvt]
    /\ UNCHANGED <<now, snaps, segTs, alive, wr>>

\* do_vacuum2: list segments before the GC root timestamp, keep those the root
\* references, delete the rest.
VacDelete ==
    /\ vac.pc = "selected"
    /\ LET root == snaps[vac.root]
           until == IF RootTs THEN root.ts ELSE vac.lvt
       IN alive' = {s \in alive : ~(segTs[s] < until /\ s \notin root.segs)}
    /\ vac' = [vac EXCEPT !.pc = "done"]
    /\ UNCHANGED <<now, snaps, segTs, wr>>

\* The next VACUUM.
VacAgain ==
    /\ vac.pc = "done"
    /\ vac' = [vac EXCEPT !.pc = "idle"]
    /\ UNCHANGED <<now, snaps, segTs, alive, wr>>

Next ==
    \/ Tick \/ VacSelect \/ VacDelete \/ VacAgain
    \/ \E i \in W : Start(i) \/ CommitStmt(i) \/ CommitTxn(i)

-----------------------------------------------------------------------------
TypeOK ==
    /\ now \in 1..MaxTime
    /\ alive \subseteq {0} \cup W
    /\ vac.pc \in {"idle", "selected", "done"}

\* The latest snapshot never references a deleted segment.
LatestIntact == Latest.segs \subseteq alive

\* Snapshots are timestamp-ordered (monotonically_increased_timestamp).
MonotonicSnapshots == \A k \in 2..Len(snaps) : snaps[k - 1].ts < snaps[k].ts

\* Witnesses (expected to be violated).
NeverDeletes == alive = {0} \cup {Seg(i) : i \in {j \in W : wr[j].pc # "idle"}}
NeverTsAbort == ~\E i \in W : wr[i].pc = "aborted" /\ wr[i].kind \in {"append", "txn"}
NeverTxnRebuilt ==
    ~\E i \in W : wr[i].kind = "txn" /\ wr[i].pc = "committed" /\ Len(snaps) > wr[i].base + 1
=============================================================================
