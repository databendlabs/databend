----------------------------- MODULE ExplicitTxn -----------------------------
\* One session running BEGIN / writes / COMMIT / ROLLBACK and DDL against one
\* table, with another session committing to the same table concurrently.
\* TxnManager states AutoCommit, Active and Fail; writes in a transaction are
\* buffered and published by COMMIT through commit_with_backoff.
EXTENDS Integers, FiniteSets, Sequences, TLC

CONSTANTS
    MaxStmts,       \* statements the session runs
    MaxRetries,     \* commit_with_backoff budget, in failed CAS attempts
    LostReply,      \* environment: Meta applies the commit, the reply is lost and the retry mismatches
    DetectOwnCommit,\* candidate fix: after a mismatch, find the own snapshot in the history
    DdlCommitsFirst \* code fact: DDL (not allowed in multi-statement) commits the txn before running

VARIABLES
    st,        \* "auto" "active" "fail"
    buf,       \* rows buffered by the transaction
    table,     \* published rows
    ver,       \* table version
    nstmt,     \* statements run so far
    nextRow,
    commit,    \* COMMIT in progress: [pc, base, retries, applied]
    txnRows,   \* rows written by the current or last transaction
    reported,  \* result of the last COMMIT: "none" "ok" "err"
    lastApplied, \* the last COMMIT's rows were published
    other,     \* the other session committed
    ranInFail  \* a non-transaction statement ran while the transaction was Fail

vars == <<st, buf, table, ver, nstmt, nextRow, commit, txnRows, reported,
          lastApplied, other, ranInFail>>

Idle == commit.pc = "none"

Init ==
    /\ st = "auto" /\ buf = {} /\ table = {} /\ ver = 0
    /\ nstmt = 0 /\ nextRow = 1
    /\ commit = [pc |-> "none", base |-> 0, retries |-> 0]
    /\ txnRows = {} /\ reported = "none" /\ lastApplied = FALSE
    /\ other = FALSE /\ ranInFail = FALSE

Stmt == nstmt < MaxStmts /\ Idle
Count == nstmt' = nstmt + 1

\* auto_commit_if_not_allowed_in_transaction, then the Fail check.
Rejected == st = "fail"

Begin ==
    /\ Stmt /\ Count
    /\ IF st = "auto"
       THEN /\ st' = "active" /\ txnRows' = {} /\ buf' = {}
       ELSE UNCHANGED <<st, txnRows, buf>>
    /\ UNCHANGED <<table, ver, nextRow, commit, reported, lastApplied, other, ranInFail>>

\* A write that succeeds: autocommit publishes, a transaction buffers.
WriteOk ==
    /\ Stmt /\ Count /\ ~Rejected
    /\ nextRow' = nextRow + 1
    /\ IF st = "auto"
       THEN /\ table' = table \cup {nextRow} /\ ver' = ver + 1
            /\ UNCHANGED <<buf, txnRows>>
       ELSE /\ buf' = buf \cup {nextRow} /\ txnRows' = txnRows \cup {nextRow}
            /\ UNCHANGED <<table, ver>>
    /\ UNCHANGED <<st, commit, reported, lastApplied, other, ranInFail>>

\* A statement fails (or is rejected): set_fail turns Active into Fail.
StmtErr ==
    /\ Stmt /\ Count
    /\ st' = IF st = "active" THEN "fail" ELSE st
    /\ UNCHANGED <<buf, table, ver, nextRow, commit, txnRows, reported, lastApplied, other, ranInFail>>

Rollback ==
    /\ Stmt /\ Count
    /\ st' = "auto" /\ buf' = {}
    /\ UNCHANGED <<table, ver, nextRow, commit, txnRows, reported, lastApplied, other, ranInFail>>

\* commit_transaction: only an Active transaction is committed; the
\* ClearTxnManagerGuard returns the session to AutoCommit either way.
Commit ==
    /\ Stmt /\ Count
    /\ IF st = "active"
       THEN /\ commit' = [pc |-> "stmt", base |-> ver, retries |-> 0]
            /\ lastApplied' = FALSE
            /\ UNCHANGED <<st, buf, reported>>
       ELSE /\ st' = "auto" /\ buf' = {} /\ reported' = "ok"
            /\ UNCHANGED <<commit, lastApplied>>
    /\ UNCHANGED <<table, ver, nextRow, txnRows, other, ranInFail>>

\* A DDL: commits an Active transaction first, ends a failed one, then runs.
Ddl ==
    /\ Stmt /\ Count
    /\ IF DdlCommitsFirst
       THEN IF st = "active"
            THEN /\ commit' = [pc |-> "ddl", base |-> ver, retries |-> 0]
                 /\ lastApplied' = FALSE
                 /\ UNCHANGED <<st, buf, ranInFail>>
            ELSE /\ ranInFail' = (ranInFail \/ st = "fail")
                 /\ st' = "auto" /\ buf' = {}
                 /\ UNCHANGED <<commit, lastApplied>>
       ELSE \* rejected in a failed transaction, runs in AutoCommit
            /\ ~Rejected
            /\ UNCHANGED <<st, buf, commit, ranInFail, lastApplied>>
    /\ UNCHANGED <<table, ver, nextRow, txnRows, reported, other>>

Publish ==
    /\ table' = table \cup buf
    /\ ver' = ver + 1

Finish(result) ==
    /\ commit' = [commit EXCEPT !.pc = "none"]
    /\ st' = "auto" /\ buf' = {}
    /\ reported' = result

\* retryable_update_multi_table_meta.
CommitTry ==
    /\ commit.pc \in {"stmt", "ddl"}
    /\ IF ver = commit.base
       THEN /\ Publish /\ Finish("ok") /\ lastApplied' = TRUE
       ELSE /\ commit' = [commit EXCEPT !.pc = "mismatch:" \o commit.pc]
            /\ UNCHANGED <<table, ver, st, buf, reported, lastApplied>>
    /\ UNCHANGED <<nstmt, nextRow, txnRows, other, ranInFail>>

CommitLost ==
    /\ LostReply
    /\ commit.pc \in {"stmt", "ddl"}
    /\ ver = commit.base
    /\ Publish /\ lastApplied' = TRUE
    /\ commit' = [commit EXCEPT !.pc = "mismatch:" \o commit.pc]
    /\ UNCHANGED <<st, buf, reported, nstmt, nextRow, txnRows, other, ranInFail>>

\* try_rebuild_req: apply the transaction's segment diff to the latest
\* snapshot; ensure_segments_unique fails if the diff is already there.
Rebuild ==
    /\ commit.pc \in {"mismatch:stmt", "mismatch:ddl"}
    /\ IF DetectOwnCommit /\ lastApplied
       THEN Finish("ok") /\ UNCHANGED <<table, ver>>
       ELSE IF commit.retries >= MaxRetries \/ (buf # {} /\ buf \subseteq table)
       THEN Finish("err") /\ UNCHANGED <<table, ver>>
       ELSE /\ commit' = [pc |-> IF commit.pc = "mismatch:stmt" THEN "stmt" ELSE "ddl",
                          base |-> ver, retries |-> commit.retries + 1]
            /\ UNCHANGED <<st, buf, reported, table, ver>>
    /\ UNCHANGED <<nstmt, nextRow, txnRows, lastApplied, other, ranInFail>>

\* Another session commits to the table once.
Other ==
    /\ ~other
    /\ other' = TRUE
    /\ table' = table \cup {0} /\ ver' = ver + 1
    /\ UNCHANGED <<st, buf, nstmt, nextRow, commit, txnRows, reported, lastApplied, ranInFail>>

Next ==
    \/ Begin \/ WriteOk \/ StmtErr \/ Rollback \/ Commit \/ Ddl
    \/ CommitTry \/ CommitLost \/ Rebuild \/ Other

-----------------------------------------------------------------------------
TypeOK ==
    /\ st \in {"auto", "active", "fail"}
    /\ buf \subseteq txnRows
    /\ reported \in {"none", "ok", "err"}

\* A transaction publishes all of its writes or none of them.
Atomic == txnRows \cap table \in {{}, txnRows}

\* Buffered rows are published only by COMMIT.
NoPublishWhileOpen == (Idle /\ st # "auto") => buf \cap table = {}

\* COMMIT leaves the session in AutoCommit with an empty buffer.
CommitClears == (Idle /\ reported # "none" /\ st = "auto") => buf = {}

\* The reported COMMIT result matches Meta.
ErrorMeansNotCommitted == (Idle /\ reported = "err") => ~lastApplied

\* PostgreSQL-style rule: a failed transaction ignores commands until it ends.
FailedTxnBlocksStatements == ~ranInFail

\* Witnesses (expected to be violated).
NeverRebuiltCommit == ~(reported = "ok" /\ txnRows # {} /\ 0 \in table /\ txnRows \subseteq table)
=============================================================================
