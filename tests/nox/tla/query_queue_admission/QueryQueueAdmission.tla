------------------------- MODULE QueryQueueAdmission -------------------------
\* One queued query B on one node passing the admission stages of
\* QueueManager::acquire, with a clock, competing permit holders (environment),
\* a concurrent KILL, and the abort-notify select around acquire_inner.
EXTENDS Integers, Sequences, TLC

CONSTANTS T, QT, MaxTime, WG, Global, DeadlineBudget, BoundedMutex, CheckRemoved
VARIABLES now, b, sf, entry, ctxAborted, kill, held
vars == <<now, b, sf, entry, ctxAborted, kill, held>>

Stages == (IF WG THEN <<"wgLocal", "wgMutex", "wgGlobal">> ELSE <<>>)
          \o <<"whLocal">>
          \o (IF Global THEN <<"whMutex", "whGlobal">> ELSE <<>>)
Cur == Stages[b.i]
IsMutex(s) == s \in {"wgMutex", "whMutex"}
Min(x, y) == IF x < y THEN x ELSE y
Waiting == {"pending", "mutex"}
Active == {"start", "poll1", "pending", "woken", "inner", "mutex"}
NoSf == [registered |-> FALSE, isAbort |-> FALSE, limitAt |-> 0, result |-> "none"]

Init ==
    /\ now = 0
    \* acquire_inner: instant = now, timeout = data.timeout().
    /\ b = [pc |-> "start", i |-> 1, budget |-> T, panicked |-> FALSE, err |-> "none"]
    /\ sf = NoSf /\ entry = FALSE /\ ctxAborted = FALSE
    /\ kill = [pc |-> "idle", kind |-> "none", removed |-> FALSE, target |-> 0]
    /\ held = {}

\* Absolute tick at which the stage's tokio::time::timeout fires.
\* Current code: wgLocal and the warehouse stages use the `timeout` variable,
\* wgGlobal uses min(query_queued_timeout, statement timeout), each from now.
\* DeadlineBudget: every stage is also clipped to the statement deadline T.
LimitAt(s) ==
    IF DeadlineBudget
    THEN CASE s = "wgGlobal" -> Min(now + QT, T)
           [] OTHER -> T
    ELSE CASE s = "wgLocal" -> now + b.budget
           [] s = "wgGlobal" -> now + Min(QT, T)
           [] s = "whLocal" -> now + b.budget
           [] s = "whGlobal" -> now + b.budget
           [] OTHER -> MaxTime

Fail(err) ==
    /\ b' = [b EXCEPT !.pc = "failed", !.err = err]
    /\ held' = {}

\* After an Ok stage. Current code: `timeout -= instant.elapsed()` after the
\* two workload group stages; Duration subtraction panics on underflow.
\* acquire_warehouse_queue receives the resulting `timeout` for both of its
\* stages, each measured from its own start.
Advance ==
    LET s == Cur
        sub == ~DeadlineBudget /\ s \in {"wgLocal", "wgGlobal"}
        under == sub /\ now > b.budget
        nb == IF sub /\ ~under THEN b.budget - now ELSE b.budget
        last == b.i = Len(Stages)
    IN IF under
       THEN /\ b' = [b EXCEPT !.pc = "failed", !.panicked = TRUE, !.err = "panic"]
            /\ held' = {}
       ELSE /\ b' = [b EXCEPT !.pc = IF last THEN "admitted" ELSE "start",
                              !.i = IF last THEN @ ELSE @ + 1, !.budget = nb]
            /\ held' = held \cup {s}

----------------------------------------------------------------------------
\* B: one AcquireQueueFuture per semaphore stage; plain awaits for mutexes.

StageStart ==
    /\ b.pc = "start"
    /\ IF IsMutex(Cur)
       THEN /\ b' = [b EXCEPT !.pc = "mutex"]
            /\ sf' = [NoSf EXCEPT !.limitAt = IF BoundedMutex THEN T ELSE MaxTime]
       ELSE /\ b' = [b EXCEPT !.pc = "poll1"]
            /\ sf' = [NoSf EXCEPT !.limitAt = LimitAt(Cur)]
    /\ UNCHANGED <<now, entry, ctxAborted, kill, held>>

\* First poll: is_abort is fresh (FALSE). Inner Ready at once (no queue
\* entry), timer already elapsed, or Pending, which registers add_entity.
Poll1Grant ==
    /\ b.pc = "poll1" /\ now <= sf.limitAt
    /\ Advance
    /\ UNCHANGED <<now, sf, entry, ctxAborted, kill>>
Poll1Timeout ==
    /\ b.pc = "poll1" /\ now >= sf.limitAt
    /\ Fail("timeout")
    /\ UNCHANGED <<now, sf, entry, ctxAborted, kill>>
Poll1Pending ==
    /\ b.pc = "poll1" /\ now < sf.limitAt
    /\ b' = [b EXCEPT !.pc = "pending"]
    /\ sf' = [sf EXCEPT !.registered = TRUE]
    /\ entry' = TRUE
    /\ UNCHANGED <<now, ctxAborted, kill, held>>

\* Environment: a competing holder releases (semaphore or meta permit), or
\* the timer fires; either wakes the task.
Grant ==
    /\ b.pc = "pending" /\ sf.result = "none" /\ now <= sf.limitAt
    /\ sf' = [sf EXCEPT !.result = "grant"]
    /\ b' = [b EXCEPT !.pc = "woken"]
    /\ UNCHANGED <<now, entry, ctxAborted, kill, held>>
TimerFires ==
    /\ b.pc = "pending" /\ sf.result = "none" /\ now >= sf.limitAt
    /\ sf' = [sf EXCEPT !.result = "timeout"]
    /\ b' = [b EXCEPT !.pc = "woken"]
    /\ UNCHANGED <<now, entry, ctxAborted, kill, held>>

\* AcquireQueueFuture::poll, first statement: is_abort.load().
PollCheck ==
    /\ b.pc = "woken"
    /\ IF sf.isAbort
       THEN Fail("killed")
       ELSE /\ b' = [b EXCEPT !.pc = "inner"]
            /\ UNCHANGED held
    /\ UNCHANGED <<now, sf, entry, ctxAborted, kill>>

\* inner.poll, then on Ready remove_entity(key) under the queue lock; a
\* missing entry means KILL removed it: return the removal error.
PollInner ==
    /\ b.pc = "inner"
    /\ IF sf.result = "none"
       THEN /\ b' = [b EXCEPT !.pc = "pending"]
            /\ UNCHANGED <<entry, held>>
       ELSE /\ entry' = FALSE
            /\ IF CheckRemoved /\ ~entry THEN Fail("killed")
               ELSE IF sf.result = "timeout" THEN Fail("timeout")
               ELSE Advance
    /\ UNCHANGED <<now, sf, ctxAborted, kill>>

\* Mutex wait: lock_owned().await, not registered in the queue map.
MutexAcquired ==
    /\ b.pc = "mutex" /\ now <= sf.limitAt
    /\ Advance
    /\ UNCHANGED <<now, sf, entry, ctxAborted, kill>>
MutexTimeout ==
    /\ b.pc = "mutex" /\ BoundedMutex /\ now >= sf.limitAt
    /\ Fail("timeout")
    /\ UNCHANGED <<now, sf, entry, ctxAborted, kill>>

\* QueueManager::acquire: select(acquire_inner, abort_notify). The abort
\* branch is taken only while acquire_inner is suspended; dropping it runs
\* AcquireQueueFuture's PinnedDrop (remove_entity) and drops held guards.
AbortSelected ==
    /\ ctxAborted /\ b.pc \in Waiting
    /\ Fail("aborted")
    /\ entry' = IF b.pc = "pending" THEN FALSE ELSE entry
    /\ UNCHANGED <<now, sf, ctxAborted, kill>>

Tick ==
    /\ b.pc \in Waiting /\ now < MaxTime /\ now < sf.limitAt
    /\ now' = now + 1
    /\ UNCHANGED <<b, sf, entry, ctxAborted, kill, held>>

----------------------------------------------------------------------------
\* KILL. Session: interpreter_kill.rs remove(queue key); on success it returns
\* without killing the context. Otherwise force_kill_query (ctx.kill, which
\* notifies abort). Query id: session_ctx.rs::force_kill_query_if_id removes
\* the entry and always kills the context. remove() drops the queue lock
\* before setting is_abort and waking.
KillRemove(kind) ==
    /\ kill.pc = "idle" /\ b.pc \notin {"admitted", "failed"}
    /\ IF entry
       THEN /\ entry' = FALSE
            /\ kill' = [kill EXCEPT !.pc = "setAbort", !.kind = kind,
                                    !.removed = TRUE, !.target = b.i]
       ELSE /\ kill' = [kill EXCEPT !.pc = "ctxKill", !.kind = kind]
            /\ UNCHANGED entry
    /\ UNCHANGED <<now, b, sf, ctxAborted, held>>

KillSetAbort ==
    /\ kill.pc = "setAbort"
    \* The flag belongs to the future that registered the removed entry.
    /\ IF b.i = kill.target /\ b.pc \in {"pending", "woken", "inner"}
       THEN /\ sf' = [sf EXCEPT !.isAbort = TRUE]
            /\ b' = IF b.pc = "pending" THEN [b EXCEPT !.pc = "woken"] ELSE b
       ELSE UNCHANGED <<sf, b>>
    /\ kill' = [kill EXCEPT !.pc = IF kill.kind = "query" THEN "ctxKill" ELSE "done"]
    /\ UNCHANGED <<now, entry, ctxAborted, held>>

KillCtx ==
    /\ kill.pc = "ctxKill"
    /\ ctxAborted' = TRUE
    /\ kill' = [kill EXCEPT !.pc = "done"]
    /\ UNCHANGED <<now, b, sf, entry, held>>

Next ==
    \/ StageStart \/ Poll1Grant \/ Poll1Timeout \/ Poll1Pending
    \/ Grant \/ TimerFires \/ PollCheck \/ PollInner
    \/ MutexAcquired \/ MutexTimeout \/ AbortSelected \/ Tick
    \/ KillRemove("session") \/ KillRemove("query") \/ KillSetAbort \/ KillCtx

----------------------------------------------------------------------------
StageNames == {"wgLocal", "wgMutex", "wgGlobal", "whLocal", "whMutex", "whGlobal"}
TypeOK ==
    /\ now \in 0..MaxTime
    /\ b.pc \in Active \cup {"admitted", "failed"}
    /\ b.i \in 1..Len(Stages) /\ b.budget \in Int
    /\ b.panicked \in BOOLEAN
    /\ b.err \in {"none", "timeout", "killed", "aborted", "panic"}
    /\ sf \in [registered : BOOLEAN, isAbort : BOOLEAN, limitAt : Int,
               result : {"none", "grant", "timeout"}]
    /\ entry \in BOOLEAN /\ ctxAborted \in BOOLEAN
    /\ kill \in [pc : {"idle", "setAbort", "ctxKill", "done"},
                 kind : {"none", "session", "query"}, removed : BOOLEAN,
                 target : 0..Len(Stages)]
    /\ held \subseteq StageNames

\* Queue bookkeeping never panics (Duration subtraction underflow).
NoPanic == ~b.panicked
\* statement_queued_timeout_in_seconds: "The maximum waiting seconds in the
\* queue". B is never still waiting for admission after T.
WaitWithinTimeout == b.pc \in Active => now <= T
\* A session KILL that removed the queued entry returns success without
\* killing the context; B must then not be admitted.
KillNotLost == (kill.removed /\ kill.kind = "session") => b.pc # "admitted"
\* The queue map (system.queries_queue, KILL lookup) holds B only while B is
\* suspended in a registered AcquireQueueFuture.
EntryOnlyWhileQueued == entry => (b.pc \in {"pending", "woken", "inner"} /\ sf.registered)
\* Guards are dropped on every failure.
NoPermitAfterFailure == b.pc = "failed" => held = {}

NeverKillRemovedEntry == ~kill.removed
NeverAbortWhileMutex == ~(b.err = "aborted" /\ IsMutex(Cur))
NeverAdmittedAfterWait == ~(b.pc = "admitted" /\ now = T)
NeverStageTimeout == b.err # "timeout"
=============================================================================
