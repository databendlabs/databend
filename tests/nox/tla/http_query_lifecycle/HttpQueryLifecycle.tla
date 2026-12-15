------------------------ MODULE HttpQueryLifecycle ------------------------
\* One HTTP query: worker (try_start_query), page handlers (original and
\* retried requests), client, and close paths (final, cancel, timeout).
EXTENDS Integers, TLC

CONSTANTS Rows, InitTxn, MaxReq, MaxLoss, AllowAbandon, AllowTimeout,
          SessionPolicy, BailIfStopped, PageSavesTxn
VARIABLES ex, txn, ch, pm, kill, hs, nh, cli
vars == <<ex, txn, ch, pm, kill, hs, nh, cli>>

NoPage == -1
TxnStates == {"AutoCommit", "Active", "Fail"}
Kinds == {"Starting", "Running", "Succeeded", "Failed"}
Stopped(s) == s \in {"Succeeded", "Failed"}
Reqs == 1..MaxReq
UnusedH == [pc |-> "unused", kind |-> "page", page |-> 0, err |-> FALSE,
            next |-> NoPage, st |-> "Starting", sess |-> "none",
            retry |-> FALSE, stale |-> FALSE]
NewH(kind, page) == [UnusedH EXCEPT !.pc = "start", !.kind = kind, !.page = page]

Init ==
    /\ ex = [pc |-> "plan", st |-> "Starting", applied |-> FALSE,
             aborting |-> FALSE, abortNotified |-> FALSE,
             killedInStarting |-> FALSE]
    /\ txn = [srv |-> InitTxn, lastConf |-> "none", sentPage |-> NoPage,
              replied |-> NoPage, superseded |-> FALSE, unneeded |-> 0, firstOnly |-> FALSE, lastReplayable |-> FALSE,
              saved |-> FALSE, savedBy |-> "none"]
    /\ ch = [produced |-> 0, taken |-> 0, sendStopped |-> FALSE,
             recvClosed |-> FALSE]
    /\ pm = [pr |-> 0, end |-> FALSE]
    /\ kill = [pc |-> "none", reason |-> "none"]
    \* query_handler: try_create, start_query (spawns worker), add_query,
    \* then get_response_page(0) of the first POST.
    /\ hs = [i \in Reqs |-> IF i = 1 THEN NewH("post", 0) ELSE UnusedH]
    /\ nh = 1
    /\ cli = [pc |-> "wait", cur |-> 1, view |-> InitTxn, losses |-> 0]

\* Executor::save_active_txn: needs an announced Active conf, a successful
\* stop and a still-Active transaction; saved at most once.
SaveTxn(t, st, by) ==
    IF ~t.saved /\ t.lastConf = "Active" /\ st = "Succeeded" /\ t.srv = "Active"
    THEN [t EXCEPT !.saved = TRUE, !.savedBy = by] ELSE t

SetFail(s) == IF s = "Active" THEN "Fail" ELSE s

\* Executor::stop(Err(reason)) under the executor mutex; no-op once stopped.
\* Starting: notify abort, set_fail unless CLOSED_QUERY, no force_kill_query.
\* Running: set_fail unless CLOSED_QUERY, force_kill_query sets aborting.
StopErrEx(e) ==
    CASE e.st = "Starting" ->
            [e EXCEPT !.st = "Failed", !.abortNotified = TRUE,
                      !.killedInStarting = TRUE]
      [] e.st = "Running" ->
            [e EXCEPT !.st = "Failed", !.aborting = TRUE, !.abortNotified = TRUE]
      [] OTHER -> e
StopErrTxn(e, t, reason) ==
    IF ~Stopped(e.st) /\ reason # "closed"
    THEN [t EXCEPT !.srv = SetFail(@)] ELSE t

----------------------------------------------------------------------------
\* Worker: ExecuteState::try_start_query and pull_and_send.

\* interpreter_plan_sql + InterpreterFactory::get. These awaits check no abort
\* flag; only the queue acquire watches the abort notify (PlanAborted).
PlanOk ==
    /\ ex.pc = "plan"
    /\ ex' = [ex EXCEPT !.pc = "planned"]
    /\ UNCHANGED <<txn, ch, pm, kill, hs, nh, cli>>

\* QueriesQueueManager::acquire sees the abort notify. start_query error path:
\* Executor::fail_to_start (only from Starting) then block_sender_closer.abort.
PlanAborted ==
    /\ ex.pc = "plan" /\ ex.abortNotified
    /\ ex' = [ex EXCEPT !.pc = "abortSend",
                        !.st = IF @ = "Starting" THEN "Failed" ELSE @]
    /\ txn' = IF ex.st = "Starting" THEN [txn EXCEPT !.srv = SetFail(@)] ELSE txn
    /\ UNCHANGED <<ch, pm, kill, hs, nh, cli>>

\* Executor::start_to_running is a no-op unless Starting. The current code
\* then executes anyway; BailIfStopped returns before executing.
StartToRunning ==
    /\ ex.pc = "planned"
    /\ ex' = IF ex.st = "Starting"
             THEN [ex EXCEPT !.pc = "running", !.st = "Running"]
             ELSE [ex EXCEPT !.pc = IF BailIfStopped THEN "abortSend" ELSE "running"]
    /\ UNCHANGED <<txn, ch, pm, kill, hs, nh, cli>>

\* build_pipeline_before_execute: ctx.check_aborting(), then the statement
\* takes effect (BEGIN from AutoCommit, or a DML buffered in an Active txn).
Execute ==
    /\ ex.pc = "running"
    /\ IF ex.aborting
       THEN /\ ex' = [ex EXCEPT !.pc = "abortSend"]
            /\ UNCHANGED txn
       ELSE /\ ex' = [ex EXCEPT !.pc = "sending", !.applied = TRUE]
            /\ txn' = [txn EXCEPT !.srv = IF @ = "AutoCommit" THEN "Active" ELSE @]
    /\ UNCHANGED <<ch, pm, kill, hs, nh, cli>>

Send ==
    /\ ex.pc = "sending" /\ ch.produced < Rows
    /\ ch' = [ch EXCEPT !.produced = @ + 1]
    /\ UNCHANGED <<ex, txn, pm, kill, hs, nh, cli>>

\* Stream error: Executor::stop(Err) then sender.abort().
RunError ==
    /\ ex.pc = "sending"
    /\ ex' = [StopErrEx(ex) EXCEPT !.pc = "abortSend"]
    /\ txn' = StopErrTxn(ex, txn, "abort")
    /\ UNCHANGED <<ch, pm, kill, hs, nh, cli>>

\* Executor::stop(Ok): only from Running, then save_active_txn.
StopOk ==
    /\ ex.pc = "sending" /\ ch.produced = Rows
    /\ IF ex.st = "Running"
       THEN /\ ex' = [ex EXCEPT !.pc = "finishing", !.st = "Succeeded"]
            /\ txn' = SaveTxn(txn, "Succeeded", "stop")
       ELSE /\ ex' = [ex EXCEPT !.pc = "finishing"]
            /\ UNCHANGED txn
    /\ UNCHANGED <<ch, pm, kill, hs, nh, cli>>

\* sender.finish() / sender.abort(): stop_send under the buffer mutex.
StopSend ==
    /\ ex.pc \in {"finishing", "abortSend"}
    /\ ch' = [ch EXCEPT !.sendStopped = TRUE]
    /\ ex' = [ex EXCEPT !.pc = "exit"]
    /\ UNCHANGED <<txn, pm, kill, hs, nh, cli>>

----------------------------------------------------------------------------
\* Close paths: HttpQueryManager::close_query. mark_closed is atomic under the
\* queries write lock; kill = Executor::stop(Err) then page_manager.close().

MarkClosed(reason) ==
    kill' = IF kill.pc = "none" THEN [pc |-> "stop", reason |-> reason] ELSE kill

KillStop ==
    /\ kill.pc = "stop"
    /\ ex' = [StopErrEx(ex) EXCEPT !.pc = ex.pc]
    /\ txn' = StopErrTxn(ex, txn, kill.reason)
    /\ kill' = [kill EXCEPT !.pc = "close"]
    /\ UNCHANGED <<ch, pm, hs, nh, cli>>

\* PageManager::close -> SizedChannelReceiver::close: stop_recv, clear pages;
\* also drops last_page.
KillClose ==
    /\ kill.pc = "close"
    /\ ch' = [ch EXCEPT !.recvClosed = TRUE]
    /\ kill' = [kill EXCEPT !.pc = "done"]
    /\ UNCHANGED <<ex, txn, pm, hs, nh, cli>>

\* Server timeout task. Clock abstracted: it may fire at any time.
TimeoutClose ==
    /\ AllowTimeout /\ kill.pc = "none"
    /\ MarkClosed("abort")
    /\ UNCHANGED <<ex, txn, ch, pm, hs, nh, cli>>
----------------------------------------------------------------------------
\* Page handlers: query_page_handler / query_handler retry path, then
\* HttpQuery::get_response_page = get_page; get_state; get_response_session.

\* query_page_handler checks check_closed() first; the POST retry path
\* (is_query_id_from_client) and the first POST call get_response_page(0).
HandlerStart(i) ==
    /\ hs[i].pc = "start"
    /\ hs' = [hs EXCEPT ![i] =
                IF hs[i].kind = "page" /\ kill.pc # "none"
                THEN [@ EXCEPT !.pc = "resp", !.err = TRUE]
                ELSE [@ EXCEPT !.pc = "getpage"]]
    /\ UNCHANGED <<ex, txn, ch, pm, kill, nh, cli>>

\* PageManager::get_a_page under the page_manager tokio mutex, collapsed with
\* SizedChannelReceiver::next_page. A long-poll wait is the same as firing later.
GetPage(i) ==
    LET p == hs[i].page
        Reply(npm, err) ==
            /\ pm' = npm
            /\ hs' = [hs EXCEPT ![i].pc = "state", ![i].err = err,
                                ![i].next = IF npm.end THEN NoPage ELSE npm.pr]
    IN
    /\ hs[i].pc = "getpage"
    /\ CASE p = pm.pr /\ pm.end ->
              \* Retry after end: empty page, next_page_no = None.
              Reply(pm, FALSE) /\ UNCHANGED ch
         [] p = pm.pr /\ ch.recvClosed ->
              \* Receiver closed and cleared: end iff sender stopped.
              Reply([pm EXCEPT !.end = ch.sendStopped], FALSE) /\ UNCHANGED ch
         [] p = pm.pr /\ ch.taken < ch.produced ->
              /\ ch' = [ch EXCEPT !.taken = @ + 1]
              /\ Reply([pr |-> pm.pr + 1,
                        end |-> ch.sendStopped /\ ch.taken + 1 = ch.produced], FALSE)
         [] p = pm.pr ->
              \* No page: end if sender stopped, else long-poll timeout.
              Reply([pm EXCEPT !.end = ch.sendStopped], FALSE) /\ UNCHANGED ch
         [] p + 1 = pm.pr ->
              \* Retry of the last page; close() dropped last_page.
              Reply(pm, ch.recvClosed) /\ UNCHANGED ch
         [] OTHER -> Reply(pm, TRUE) /\ UNCHANGED ch
    /\ UNCHANGED <<ex, txn, kill, nh, cli>>

HandlerState(i) ==
    /\ hs[i].pc = "state"
    /\ hs' = [hs EXCEPT ![i] =
                IF @.err THEN [@ EXCEPT !.pc = "resp"]
                ELSE [@ EXCEPT !.pc = "sess", !.st = ex.st]]
    /\ UNCHANGED <<ex, txn, ch, pm, kill, nh, cli>>

\* get_response_session, second executor lock: txn state is read live from
\* the shared TxnManager, then SentSession::reply, then save_active_txn.
\* SessionPolicy:
\* - "replay" (the fix): send a changed session. Resend it unchanged to a
\*   retried POST; to a request for a page up to the last one whose replayable
\*   reply carried it (a reply that does not point to its own page again); and
\*   once to the next request after a reply carried a new one that a request
\*   for the same page cannot replay: another reply for the page, or a reply
\*   that points to its own page again.
\* - "dedupe" (main): send only a changed session.
\* - "stopped" (first version of the fix): also send it on every stopped reply.
\* - "v2" (second version): every reply is replayable, no retried-POST flag,
\*   and the resend after another reply sticks until a new page.
\* - "v3" (third version): like "replay", but the first reply (to the POST)
\*   also arms the one-time resend when it points to page 0 again.
\* - Mutations of "replay": "pollsReplay" (every reply replayable), "sticky"
\*   (resend sticks), "noRetriedPost", "noSupersede".
Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b
HandlerSession(i) ==
    LET h == hs[i]
        P == SessionPolicy
        conf == txn.srv
        changed == txn.lastConf # conf
        replayable == IF P \in {"v2", "pollsReplay"} THEN TRUE
                      ELSE h.st = "Failed" \/ h.next # h.page
        retried == h.kind = "postRetry" /\ P \notin {"v2", "noRetriedPost"}
        replay == retried \/ (txn.sentPage # NoPage /\ h.page <= txn.sentPage)
        first == txn.lastConf = "none"
        answered == txn.replied # NoPage /\ h.page <= txn.replied
        superseded == txn.superseded /\ P # "noSupersede"
        send == CASE P = "dedupe" -> changed
                  [] P = "stopped" -> changed \/ Stopped(h.st)
                  [] OTHER -> changed \/ replay \/ superseded
        sticky == P \in {"v2", "sticky"}
        \* An unchanged session that the client already holds, sent to a
        \* request that is not a retry and whose reply the client reads.
        unneeded == /\ send /\ ~changed /\ conf = cli.view /\ i = cli.cur
                    /\ ~h.retry
        t1 == [txn EXCEPT !.lastConf = conf,
                          !.replied = IF replayable \/ P \in {"v2", "v3", "v4", "sticky"}
                                      THEN Max(@, h.page) ELSE @,
                          !.sentPage = IF send /\ replayable THEN Max(@, h.page) ELSE @,
                          !.superseded = IF send
                                         THEN \/ answered /\ (changed \/ (sticky /\ @))
                                              \/ changed /\ ~replayable
                                                 /\ P \notin {"v2", "pollsReplay"}
                                                 /\ (~first \/ P = "v3")
                                         ELSE @,
                          !.unneeded = CASE send /\ changed -> 0
                                         [] unneeded -> Min(@ + 1, 3)
                                         [] OTHER -> @,
                          !.firstOnly = IF first THEN send /\ changed
                                        ELSE @ /\ ~send /\ ~h.retry,
                          !.lastReplayable = h.st = "Failed" \/ h.next # h.page]
        stale == unneeded /\ (txn.unneeded >= 2 \/ txn.firstOnly
                              \/ (cli.losses = 0 /\ txn.lastReplayable))
    IN
    /\ h.pc = "sess"
    /\ txn' = IF PageSavesTxn THEN SaveTxn(t1, ex.st, "page") ELSE t1
    /\ hs' = [hs EXCEPT ![i].pc = "resp", ![i].sess = IF send THEN conf ELSE "none",
                        ![i].stale = stale]
    /\ UNCHANGED <<ex, ch, pm, kill, nh, cli>>

----------------------------------------------------------------------------
\* Client (bendsql): one outstanding request; retries the same request on a
\* timeout or a lost/unreadable response; session applied only when present.

FinalPointing(h) == ~h.err /\ (h.st = "Failed" \/ (h.st = "Succeeded" /\ h.next = NoPage))
StateUri(h) == ~h.err /\ h.st \in {"Starting", "Running"} /\ h.next = NoPage

Deliver ==
    LET h == hs[cli.cur]
        v == IF h.sess = "none" THEN cli.view ELSE h.sess
    IN
    /\ cli.pc = "wait" /\ h.pc = "resp"
    /\ IF h.err
       THEN /\ cli' = [cli EXCEPT !.pc = "failed"]
            /\ UNCHANGED <<hs, nh>>
       ELSE IF FinalPointing(h) \/ StateUri(h) \/ nh = MaxReq
       THEN /\ cli' = [cli EXCEPT !.view = v,
                         !.pc = CASE FinalPointing(h) -> "done"
                                  [] StateUri(h) -> "stateUri"
                                  [] OTHER -> "budget"]
            /\ UNCHANGED <<hs, nh>>
       ELSE /\ hs' = [hs EXCEPT ![nh + 1] = NewH("page", h.next)]
            /\ nh' = nh + 1
            /\ cli' = [cli EXCEPT !.view = v, !.cur = nh + 1]
    /\ UNCHANGED <<ex, txn, ch, pm, kill>>

\* The previous handler keeps running as a stale request.
Retry ==
    LET h == hs[cli.cur] IN
    /\ cli.pc = "wait" /\ cli.losses < MaxLoss /\ nh < MaxReq
    /\ hs' = [hs EXCEPT ![nh + 1] =
                [NewH(IF h.kind = "page" THEN "page" ELSE "postRetry", h.page)
                 EXCEPT !.retry = TRUE]]
    /\ nh' = nh + 1
    /\ cli' = [cli EXCEPT !.cur = nh + 1, !.losses = @ + 1]
    /\ UNCHANGED <<ex, txn, ch, pm, kill>>

\* Client gives up early: /final (CLOSED_QUERY) or /kill (AbortedQuery).
Abandon(reason) ==
    /\ AllowAbandon /\ cli.pc = "wait"
    /\ MarkClosed(reason)
    /\ cli' = [cli EXCEPT !.pc = "abandoned"]
    /\ UNCHANGED <<ex, txn, ch, pm, hs, nh>>

ClientFinal ==
    /\ cli.pc = "done"
    /\ MarkClosed("closed")
    /\ cli' = [cli EXCEPT !.pc = "finalized"]
    /\ UNCHANGED <<ex, txn, ch, pm, hs, nh>>

Next ==
    \/ PlanOk \/ PlanAborted \/ StartToRunning \/ Execute \/ Send \/ RunError
    \/ StopOk \/ StopSend \/ KillStop \/ KillClose \/ TimeoutClose
    \/ \E i \in Reqs : HandlerStart(i) \/ GetPage(i) \/ HandlerState(i)
                       \/ HandlerSession(i)
    \/ Deliver \/ Retry \/ Abandon("closed") \/ Abandon("abort") \/ ClientFinal

----------------------------------------------------------------------------
HState == [pc : {"unused", "start", "getpage", "state", "sess", "resp"},
           kind : {"post", "postRetry", "page"}, page : 0..Rows + 1,
           err : BOOLEAN, next : {NoPage} \cup 0..Rows + 1, st : Kinds,
           sess : TxnStates \cup {"none"}, retry : BOOLEAN, stale : BOOLEAN]
TypeOK ==
    /\ ex \in [pc : {"plan", "planned", "running", "sending", "finishing",
                     "abortSend", "exit"},
               st : Kinds, applied : BOOLEAN, aborting : BOOLEAN,
               abortNotified : BOOLEAN, killedInStarting : BOOLEAN]
    /\ txn \in [srv : TxnStates, lastConf : TxnStates \cup {"none"},
                sentPage : {NoPage} \cup 0..Rows + 1,
                replied : {NoPage} \cup 0..Rows + 1, superseded : BOOLEAN,
                unneeded : 0..3, firstOnly : BOOLEAN, lastReplayable : BOOLEAN,
                saved : BOOLEAN, savedBy : {"none", "stop", "page"}]
    /\ ch \in [produced : 0..Rows, taken : 0..Rows, sendStopped : BOOLEAN,
               recvClosed : BOOLEAN]
    /\ pm \in [pr : 0..Rows, end : BOOLEAN]
    /\ kill \in [pc : {"none", "stop", "close", "done"},
                 reason : {"none", "closed", "abort"}]
    /\ hs \in [Reqs -> HState] /\ nh \in Reqs
    /\ cli \in [pc : {"wait", "done", "finalized", "failed", "abandoned",
                      "stateUri", "budget"},
                cur : Reqs, view : TxnStates, losses : 0..MaxLoss]

Finished == cli.pc \in {"done", "finalized"}
\* The response that sends the client to /final carries the latest session
\* (doc of query_final_handler); the next request is built from it.
SessionHandoff == Finished => cli.view = txn.srv
\* The next request resumes a transaction iff one was saved for it.
TxnHandoff == Finished => (txn.saved <=> cli.view = "Active")
\* A query closed while Starting must not take effect afterwards.
NoExecAfterStartingKill == ~(ex.applied /\ ex.killedInStarting)
\* Code fact: a page response never points to the /state URI.
NoStateUri == cli.pc # "stateUri"
\* Between two changes of the session, at most two replies that the client
\* reads carry an unchanged session that it already holds, unless the request
\* is a retry. The server cannot tell a lost reply from a delivered one: one
\* resend follows a change, and a retried request whose stale original
\* finishes the page while the client still polls it can add one more.
\* Resending on every poll or page, as a reply-independent rule would, fails.
\* Stricter after the first reply: until another session is sent or a retry
\* is answered, no reply may resend the POST's session. A lost POST reply is
\* retried as a POST, so a poll that repeated it would only undo what the
\* client changed with that session meanwhile. Otherwise a page of this query
\* fetched after the client ran another query on the session, or a poll after
\* a USE in a script, would overwrite that query's session (#18162; tests/nox
\* http_handler/test_concurrent_query.py).
NoUnchangedResend == \A i \in Reqs : ~hs[i].stale

NeverDoneAfterRetry == ~(Finished /\ cli.losses > 0)
NeverPageSave == txn.savedBy # "page"
NeverStopSave == txn.savedBy # "stop"
NeverStartingKill == ~ex.killedInStarting
=============================================================================
