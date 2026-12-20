------------------------- MODULE SketchSummaryMaintenance -------------------------
(***************************************************************************)
(* FM-CORE-SKETCH-001: a stored sketch summary kept up to date from the    *)
(* commits of its base table, across crashes and restarts, for             *)
(* alopex-db/alopex#1044 (design stage, on top of #507/#481).              *)
(*                                                                         *)
(* The base table is the source of truth.  Every commit appends one delta  *)
(* (insert or delete of one row) to the commit log.  The summary is a      *)
(* derived state with a frontier: the last commit it reflects.  It is kept *)
(* in memory, written durably from time to time, lost from memory on a     *)
(* crash and reloaded on restart.  Queries read either the summary or the  *)
(* base table at their snapshot.                                           *)
(*                                                                         *)
(* Two classes, as in FM-SQL-SKETCH-001:                                   *)
(*   - union class (HLL): the state is the set of values of the live rows  *)
(*     (vals); an insert adds a value, a value cannot be removed;          *)
(*   - additive class (KLL n, Count-Min): the state counts the live rows   *)
(*     it summarizes (cnt).                                                *)
(*                                                                         *)
(* Rules (same names as alopex-db/docs design/probabilistic-sketch-        *)
(* implementation-study.md §7.2):                                          *)
(*   R-FRONTIER       the summary and its frontier are written durably in  *)
(*                    one write (#481 StateFrontier)       RFrontierAtomic *)
(*   R-DELTA-AFTER    apply exactly the next delta after the frontier, in  *)
(*                    commit order; never one at or before it  RDeltaAfter *)
(*   R-DELETE-REBUILD a delete is not applied as a delta; the summary is   *)
(*                    rebuilt from the base table at a snapshot that       *)
(*                    includes it (#507 MIN/MAX deletes)    RDeleteRebuild *)
(*   R-RETAIN         deltas after the durable frontier are kept; a        *)
(*                    missing delta leads to a rebuild, never a skip       *)
(*                                                                RRetain  *)
(*   R-SERVE          a query uses the summary only when its frontier is   *)
(*                    the query's snapshot; otherwise it reads the base    *)
(*                    table                                       RServe   *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS Rows, Vals, Val, MaxSeq, MaxCrash,
          RFrontierAtomic, RDeltaAfter, RDeleteRebuild, RRetain, RServe

VARIABLES log,      \* commit log: Seq of [op, row]; its length is the last commit
          mem,      \* in-memory summary [vals, cnt, f, valid]
          dur,      \* durable summary [vals, cnt, f]
          durF,     \* durable frontier (one field of dur under R-FRONTIER)
          trunc,    \* deltas 1..trunc have been removed from the log
          crashes,
          ans       \* last answer [s, vals, cnt, set]

vars == <<log, mem, dur, durF, trunc, crashes, ans>>

seq == Len(log)

LiveAt(s) == {x \in Rows :
                /\ \E i \in 1..s : log[i] = [op |-> "ins", row |-> x]
                /\ ~\E i \in 1..s : log[i] = [op |-> "del", row |-> x]}
SketchAt(s) == [vals |-> {Val[x] : x \in LiveAt(s)}, cnt |-> Cardinality(LiveAt(s))]

Inserted(x) == \E i \in 1..seq : log[i].op = "ins" /\ log[i].row = x
Deleted(x) == \E i \in 1..seq : log[i].op = "del" /\ log[i].row = x

TypeOK ==
    /\ seq \in 0..MaxSeq
    /\ mem.f \in 0..MaxSeq /\ mem.valid \in BOOLEAN /\ mem.vals \subseteq Vals
    /\ dur.f \in 0..MaxSeq /\ durF \in 0..MaxSeq
    /\ trunc \in 0..MaxSeq
    /\ crashes \in 0..MaxCrash

Init ==
    /\ log = <<>>
    /\ mem = [vals |-> {}, cnt |-> 0, f |-> 0, valid |-> TRUE]
    /\ dur = [vals |-> {}, cnt |-> 0, f |-> 0]
    /\ durF = 0
    /\ trunc = 0
    /\ crashes = 0
    /\ ans = [s |-> 0, vals |-> {}, cnt |-> 0, set |-> FALSE]

\* Each row is inserted at most once and deleted at most once (bound).
Insert(x) ==
    /\ seq < MaxSeq /\ ~Inserted(x)
    /\ log' = Append(log, [op |-> "ins", row |-> x])
    /\ UNCHANGED <<mem, dur, durF, trunc, crashes, ans>>

Delete(x) ==
    /\ seq < MaxSeq /\ x \in LiveAt(seq)
    /\ log' = Append(log, [op |-> "del", row |-> x])
    /\ UNCHANGED <<mem, dur, durF, trunc, crashes, ans>>

ApplyAt(i) ==
    LET d == log[i] IN
    IF d.op = "ins"
    THEN [vals |-> mem.vals \cup {Val[d.row]}, cnt |-> mem.cnt + 1,
          f |-> IF i > mem.f THEN i ELSE mem.f, valid |-> TRUE]
    ELSE \* a value cannot be taken out of a sketch
         [vals |-> mem.vals, cnt |-> mem.cnt,
          f |-> IF i > mem.f THEN i ELSE mem.f, valid |-> TRUE]

\* Maintenance applies a delta from the log to the in-memory summary.
Apply ==
    /\ mem.valid /\ mem.f < seq
    /\ \E i \in 1..seq :
          /\ IF RDeltaAfter THEN i = mem.f + 1 ELSE (i <= mem.f + 1 /\ i > trunc)
          /\ RDeleteRebuild => log[i].op = "ins"
          /\ IF RRetain THEN i > trunc
             ELSE TRUE   \* a removed delta is skipped below
          /\ mem' = IF i <= trunc
                    THEN [mem EXCEPT !.f = trunc]   \* skip what was removed
                    ELSE ApplyAt(i)
    /\ UNCHANGED <<log, dur, durF, trunc, crashes, ans>>

\* Rebuild from the base table at the current snapshot.
Rebuild ==
    /\ mem' = [vals |-> SketchAt(seq).vals, cnt |-> SketchAt(seq).cnt,
               f |-> seq, valid |-> TRUE]
    /\ mem /= mem'
    /\ UNCHANGED <<log, dur, durF, trunc, crashes, ans>>

\* Durable write of the summary.  Under R-FRONTIER the state and the
\* frontier go in one write; otherwise the frontier is written first and
\* the state second, and a crash can fall between them.
Persist ==
    /\ mem.valid
    /\ IF RFrontierAtomic
       THEN /\ dur' = [vals |-> mem.vals, cnt |-> mem.cnt, f |-> mem.f]
            /\ durF' = mem.f
       ELSE /\ durF' = mem.f
            /\ UNCHANGED dur
    /\ <<dur', durF'>> /= <<dur, durF>>
    /\ UNCHANGED <<log, mem, trunc, crashes, ans>>

PersistState ==
    /\ ~RFrontierAtomic /\ mem.valid /\ mem.f = durF
    /\ dur' = [vals |-> mem.vals, cnt |-> mem.cnt, f |-> mem.f]
    /\ dur' /= dur
    /\ UNCHANGED <<log, mem, durF, trunc, crashes, ans>>

\* Remove old deltas.  Under R-RETAIN only those the durable frontier covers.
Truncate ==
    /\ trunc < (IF RRetain THEN durF ELSE seq)
    /\ trunc' = trunc + 1
    /\ UNCHANGED <<log, mem, dur, durF, crashes, ans>>

Crash ==
    /\ crashes < MaxCrash
    /\ crashes' = crashes + 1
    /\ mem' = [mem EXCEPT !.valid = FALSE]
    /\ UNCHANGED <<log, dur, durF, trunc, ans>>

\* Restart: load the durable summary with the durable frontier.  Under
\* R-RETAIN a summary whose next deltas were removed is not loaded; the
\* restart rebuilds instead (Rebuild is always enabled).
Recover ==
    /\ ~mem.valid
    /\ RRetain => durF >= trunc
    /\ mem' = [vals |-> dur.vals, cnt |-> dur.cnt, f |-> durF, valid |-> TRUE]
    /\ UNCHANGED <<log, dur, durF, trunc, crashes, ans>>

\* A query at the current snapshot.
Serve ==
    /\ LET useSummary == IF RServe THEN mem.valid /\ mem.f = seq ELSE mem.valid
           a == IF useSummary THEN [vals |-> mem.vals, cnt |-> mem.cnt]
                ELSE SketchAt(seq)
       IN ans' = [s |-> seq, vals |-> a.vals, cnt |-> a.cnt, set |-> TRUE]
    /\ ans' /= ans
    /\ UNCHANGED <<log, mem, dur, durF, trunc, crashes>>

InsertSome == \E x \in Rows : Insert(x)
DeleteSome == \E x \in Rows : Delete(x)

\* Every commit has been made; nothing else is required to happen.
Done == seq = MaxSeq /\ UNCHANGED vars

Next == InsertSome \/ DeleteSome \/ Apply \/ Rebuild \/ Persist \/ PersistState
        \/ Truncate \/ Crash \/ Recover \/ Serve \/ Done

Spec == Init /\ [][Next]_vars

ValFix == [x \in Rows |-> IF x = 2 THEN "b" ELSE "a"]

\* Union class: the summary in memory, and every answer, equal the sketch
\* of the base table at their frontier or snapshot.
MemUnion == mem.valid => mem.vals = SketchAt(mem.f).vals
ServeUnion == ans.set => ans.vals = SketchAt(ans.s).vals
\* Additive class: the same for the count of rows summarized.
MemCount == mem.valid => mem.cnt = SketchAt(mem.f).cnt
ServeCount == ans.set => ans.cnt = SketchAt(ans.s).cnt
==================================================================================
