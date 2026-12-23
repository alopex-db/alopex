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
(* implementation-study.md §7.2, in docs PR #62, not merged yet):          *)
(*   R-FRONTIER       the summary and its frontier are written durably in  *)
(*                    one write (#481 StateFrontier)       RFrontierAtomic *)
(*   R-DELTA-AFTER    apply exactly the next delta after the frontier, in  *)
(*                    commit order; never one at or before it  RDeltaAfter *)
(*   R-DELETE-REBUILD a delete is not applied as a delta; the summary is   *)
(*                    rebuilt from the base table at a snapshot that       *)
(*                    includes it (#507 MIN/MAX deletes)    RDeleteRebuild *)
(*   R-REBUILD-SNAPSHOT a rebuild reads the base table at one snapshot and *)
(*                    takes that snapshot as its frontier, even when       *)
(*                    commits land while it runs           RRebuildSnapshot *)
(*   R-NO-SKIP        a summary whose next delta is gone from the log is   *)
(*                    neither advanced past it nor loaded on restart; it   *)
(*                    is rebuilt (the safety part)               RNoSkip   *)
(*   R-SERVE          a query uses the summary only when its frontier is   *)
(*                    the query's snapshot; otherwise it reads the base    *)
(*                    table                                       RServe   *)
(*                                                                         *)
(* Log retention (keep the deltas after the durable frontier) is not a    *)
(* safety rule: it only saves rebuilds.  RRetainLog switches it; the       *)
(* TruncAny config turns it off and keeps R-NO-SKIP on, so that the        *)
(* fallback is exercised.                                                  *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS Rows, Vals, Val, MaxSeq, MaxCrash,
          RFrontierAtomic, RDeltaAfter, RDeleteRebuild, RRebuildSnapshot,
          RNoSkip, RRetainLog, RServe

VARIABLES log,      \* commit log: Seq of [op, row]; its length is the last commit
          mem,      \* in-memory summary [vals, cnt, f, valid]
          dur,      \* durable summary [vals, cnt, f]
          durF,     \* durable frontier (one field of dur under R-FRONTIER)
          trunc,    \* deltas 1..trunc have been removed from the log
          crashes,
          rb,       \* snapshot of the rebuild in progress, NoRebuild if none
          ans       \* last answer [s, vals, cnt, set]

vars == <<log, mem, dur, durF, trunc, crashes, rb, ans>>

NoRebuild == MaxSeq + 1

seq == Len(log)

LiveAt(s) == {x \in Rows :
                /\ \E i \in 1..s : log[i] = [op |-> "ins", row |-> x]
                /\ ~\E i \in 1..s : log[i] = [op |-> "del", row |-> x]}
SketchAt(s) == [vals |-> {Val[x] : x \in LiveAt(s)}, cnt |-> Cardinality(LiveAt(s))]

Inserted(x) == \E i \in 1..seq : log[i].op = "ins" /\ log[i].row = x

TypeOK ==
    /\ seq \in 0..MaxSeq
    /\ \A i \in 1..seq : log[i] \in [op : {"ins", "del"}, row : Rows]
    /\ mem \in [vals : SUBSET Vals, cnt : Nat, f : 0..MaxSeq, valid : BOOLEAN]
    /\ dur \in [vals : SUBSET Vals, cnt : Nat, f : 0..MaxSeq]
    /\ durF \in 0..MaxSeq
    /\ trunc \in 0..MaxSeq
    /\ crashes \in 0..MaxCrash
    /\ rb \in 0..NoRebuild
    /\ ans \in [s : 0..MaxSeq, vals : SUBSET Vals, cnt : Nat, set : BOOLEAN]

Init ==
    /\ log = <<>>
    /\ mem = [vals |-> {}, cnt |-> 0, f |-> 0, valid |-> TRUE]
    /\ dur = [vals |-> {}, cnt |-> 0, f |-> 0]
    /\ durF = 0
    /\ trunc = 0
    /\ crashes = 0
    /\ rb = NoRebuild
    /\ ans = [s |-> 0, vals |-> {}, cnt |-> 0, set |-> FALSE]

\* Each row is inserted at most once and deleted at most once (bound).
Insert(x) ==
    /\ seq < MaxSeq /\ ~Inserted(x)
    /\ log' = Append(log, [op |-> "ins", row |-> x])
    /\ UNCHANGED <<mem, dur, durF, trunc, crashes, rb, ans>>

Delete(x) ==
    /\ seq < MaxSeq /\ x \in LiveAt(seq)
    /\ log' = Append(log, [op |-> "del", row |-> x])
    /\ UNCHANGED <<mem, dur, durF, trunc, crashes, rb, ans>>

ApplyAt(i) ==
    LET d == log[i] IN
    IF d.op = "ins"
    THEN [vals |-> mem.vals \cup {Val[d.row]}, cnt |-> mem.cnt + 1,
          f |-> IF i > mem.f THEN i ELSE mem.f, valid |-> TRUE]
    ELSE \* a value cannot be taken out of a sketch
         [vals |-> mem.vals, cnt |-> mem.cnt,
          f |-> IF i > mem.f THEN i ELSE mem.f, valid |-> TRUE]

\* Maintenance applies a delta from the log to the in-memory summary.
\* Under R-NO-SKIP a delta gone from the log is never passed over: Apply is
\* blocked and only a rebuild moves the summary on.  Without it, the summary
\* is advanced to the truncation point as if the removed deltas were empty.
Apply ==
    /\ mem.valid /\ mem.f < seq
    /\ \E i \in 1..seq :
          /\ IF RDeltaAfter THEN i = mem.f + 1 ELSE i <= mem.f + 1
          /\ RDeleteRebuild => (i > trunc => log[i].op = "ins")
          /\ RNoSkip => i > trunc
          /\ mem' = IF i <= trunc
                    THEN [mem EXCEPT !.f = IF trunc > mem.f THEN trunc ELSE mem.f]
                    ELSE ApplyAt(i)
    /\ mem' /= mem
    /\ UNCHANGED <<log, dur, durF, trunc, crashes, rb, ans>>

\* Rebuild from the base table, in two steps so that commits can land while
\* it runs.  StartRebuild takes the snapshot; FinishRebuild installs the
\* sketch of the base table at that snapshot.  Under R-REBUILD-SNAPSHOT the
\* frontier is that snapshot; without it, the commit current at the end.
\* A rebuild may start whenever; it is how a summary that cannot apply its
\* next delta, or cannot be loaded, moves on.
StartRebuild ==
    /\ rb = NoRebuild
    /\ rb' = seq
    /\ UNCHANGED <<log, mem, dur, durF, trunc, crashes, ans>>

FinishRebuild ==
    /\ rb # NoRebuild
    /\ mem' = [vals |-> SketchAt(rb).vals, cnt |-> SketchAt(rb).cnt,
               f |-> IF RRebuildSnapshot THEN rb ELSE seq, valid |-> TRUE]
    /\ rb' = NoRebuild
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
    /\ UNCHANGED <<log, mem, trunc, crashes, rb, ans>>

PersistState ==
    /\ ~RFrontierAtomic /\ mem.valid /\ mem.f = durF
    /\ dur' = [vals |-> mem.vals, cnt |-> mem.cnt, f |-> mem.f]
    /\ dur' /= dur
    /\ UNCHANGED <<log, mem, durF, trunc, crashes, rb, ans>>

\* Remove old deltas.  With log retention only those the durable frontier
\* covers; without it, any committed delta.
Truncate ==
    /\ trunc < (IF RRetainLog THEN durF ELSE seq)
    /\ trunc' = trunc + 1
    /\ UNCHANGED <<log, mem, dur, durF, crashes, rb, ans>>

Crash ==
    /\ crashes < MaxCrash
    /\ crashes' = crashes + 1
    /\ mem' = [mem EXCEPT !.valid = FALSE]
    /\ rb' = NoRebuild        \* a rebuild in progress is lost
    /\ UNCHANGED <<log, dur, durF, trunc, ans>>

\* Restart: load the durable summary with the durable frontier.  Under
\* R-NO-SKIP a summary whose next deltas were removed is not loaded; the
\* restart rebuilds instead (StartRebuild is always enabled).
Recover ==
    /\ ~mem.valid
    /\ RNoSkip => durF >= trunc
    /\ mem' = [vals |-> dur.vals, cnt |-> dur.cnt, f |-> durF, valid |-> TRUE]
    /\ UNCHANGED <<log, dur, durF, trunc, crashes, rb, ans>>

\* A query at the current snapshot.
Serve ==
    /\ LET useSummary == IF RServe THEN mem.valid /\ mem.f = seq ELSE mem.valid
           a == IF useSummary THEN [vals |-> mem.vals, cnt |-> mem.cnt]
                ELSE SketchAt(seq)
       IN ans' = [s |-> seq, vals |-> a.vals, cnt |-> a.cnt, set |-> TRUE]
    /\ ans' /= ans
    /\ UNCHANGED <<log, mem, dur, durF, trunc, crashes, rb>>

InsertSome == \E x \in Rows : Insert(x)
DeleteSome == \E x \in Rows : Delete(x)

\* Every commit has been made; nothing else is required to happen.
Done == seq = MaxSeq /\ UNCHANGED vars

Next == InsertSome \/ DeleteSome \/ Apply \/ StartRebuild \/ FinishRebuild
        \/ Persist \/ PersistState \/ Truncate \/ Crash \/ Recover \/ Serve \/ Done

Spec == Init /\ [][Next]_vars

ValFix == [x \in Rows |-> IF x = 2 THEN "b" ELSE "a"]

\* Union class: the summary in memory, and every answer, equal the sketch
\* of the base table at their frontier or snapshot.
MemUnion == mem.valid => mem.vals = SketchAt(mem.f).vals
ServeUnion == ans.set => ans.vals = SketchAt(ans.s).vals
\* Additive class: the same for the count of rows summarized.
MemCount == mem.valid => mem.cnt = SketchAt(mem.f).cnt
ServeCount == ans.set => ans.cnt = SketchAt(ans.s).cnt

\* Reachability witnesses for R-NO-SKIP (configs *Reach.cfg, expected to be
\* violated): the states its two guards act on do occur, so the guards are
\* not vacuous.
NextDeltaPresent == (mem.valid /\ mem.f < seq) => mem.f + 1 > trunc
DurableLoadable == ~mem.valid => durF >= trunc
==================================================================================
