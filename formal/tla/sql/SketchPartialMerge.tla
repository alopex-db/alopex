---------------------------- MODULE SketchPartialMerge ----------------------------
(***************************************************************************)
(* FM-SQL-SKETCH-001: distributed merge of partial sketch states and its   *)
(* retries, for alopex-db/alopex#1042 R6 (design stage).                   *)
(*                                                                         *)
(* A distributed aggregate reads a table split into ranges.  Every range   *)
(* is read on some replica at one read fence and returns a partial state.  *)
(* The coordinator accepts one input per range, waits for every planned    *)
(* range, and merges the states.  Workers fail over to another replica,    *)
(* and the network may deliver the same input more than once.             *)
(*                                                                         *)
(* Two merge classes are checked against the same run:                     *)
(*   - union class (HLL, CPC ICON, MinHash, Bloom): the state is a         *)
(*     function of the set of input values, so the merge is the union;     *)
(*     the abstract state here is that set (result.vals);                  *)
(*   - additive class (KLL, REQ, Count-Min, top-K, reservoir): the state   *)
(*     carries how many input rows it summarizes (KLL's n), and the merge  *)
(*     adds them; the abstract state here is that count (result.cnt).      *)
(*                                                                         *)
(* Rules (same names as alopex-db/docs design/probabilistic-sketch-        *)
(* implementation-study.md §7.1; each has a switch so that an ablation can *)
(* turn it off):                                                           *)
(*   R-COVER       ranges cover the table without overlap (planner,        *)
(*                 IncompleteOrOverlappingCoverage); switched by Owner     *)
(*   R-FENCE       every attempt of every range reads at the one read      *)
(*                 fence, on a replica that has applied it (ReadFence,     *)
(*                 compatible_failover)                       RFence       *)
(*   R-RANGE-ONCE  the coordinator accepts one input per range and         *)
(*                 rejects a second one (push_range, DuplicateRange)       *)
(*                                                             RRangeOnce  *)
(*   R-ALL-RANGES  no result before every planned range has an input       *)
(*                 (prepare, expected_ranges)                  RAllRanges  *)
(*   R-FAIL-CLOSED a failed range fails the whole read and leaves no       *)
(*                 result (prepare, Failed)                    RFailClosed *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Rows, Vals, Ranges, Nodes,
          Val,        \* [Rows -> Vals]
          Owner,      \* [Rows -> SUBSET Ranges]; one range each under R-COVER
          MaxTs, MaxAttempt, MaxDeliver,
          RFence, RRangeOnce, RAllRanges, RFailClosed

NoFence == MaxTs + 1
NoResult == [vals |-> {}, cnt |-> 0, set |-> FALSE]

VARIABLES clock,    \* last commit timestamp
          cts,      \* commit timestamp of each row, 0 = not committed
          applied,  \* timestamp each replica has applied through
          fence,    \* the read fence, NoFence before planning
          attempts, \* attempts started per range
          msgs,     \* inputs in flight; delivery does not remove them
          accN,     \* inputs the coordinator accepted per range
          accVals,  \* union of accepted value sets per range
          accCnt,   \* sum of accepted row counts per range
          accFail,  \* an accepted input reported failure
          status,   \* "pending", "prepared", "failed"
          result

vars == <<clock, cts, applied, fence, attempts, msgs, accN, accVals, accCnt,
          accFail, status, result>>

RECURSIVE SumOver(_, _)
SumOver(f, S) == IF S = {} THEN 0
                 ELSE LET x == CHOOSE y \in S : TRUE IN f[x] + SumOver(f, S \ {x})

Msg == [r : Ranges, ok : BOOLEAN, vals : SUBSET Vals, cnt : 0..Cardinality(Rows)]

TypeOK ==
    /\ clock \in 0..MaxTs
    /\ cts \in [Rows -> 0..MaxTs]
    /\ applied \in [Nodes -> 0..MaxTs]
    /\ fence \in 0..NoFence
    /\ attempts \in [Ranges -> 0..MaxAttempt]
    /\ msgs \subseteq Msg
    /\ accN \in [Ranges -> 0..MaxDeliver]
    /\ accVals \in [Ranges -> SUBSET Vals]
    /\ accCnt \in [Ranges -> Nat]
    /\ accFail \in [Ranges -> BOOLEAN]
    /\ status \in {"pending", "prepared", "failed"}

Init ==
    /\ clock = 0
    /\ cts = [x \in Rows |-> 0]
    /\ applied = [n \in Nodes |-> 0]
    /\ fence = NoFence
    /\ attempts = [r \in Ranges |-> 0]
    /\ msgs = {}
    /\ accN = [r \in Ranges |-> 0]
    /\ accVals = [r \in Ranges |-> {}]
    /\ accCnt = [r \in Ranges |-> 0]
    /\ accFail = [r \in Ranges |-> FALSE]
    /\ status = "pending"
    /\ result = NoResult

\* A write commits on the leader at the next timestamp.
Commit(x) ==
    /\ cts[x] = 0 /\ clock < MaxTs
    /\ clock' = clock + 1
    /\ cts' = [cts EXCEPT ![x] = clock + 1]
    /\ UNCHANGED <<applied, fence, attempts, msgs, accN, accVals, accCnt, accFail, status, result>>

\* A replica applies the next committed timestamp.
Replicate(n) ==
    /\ applied[n] < clock
    /\ applied' = [applied EXCEPT ![n] = applied[n] + 1]
    /\ UNCHANGED <<clock, cts, fence, attempts, msgs, accN, accVals, accCnt, accFail, status, result>>

\* The coordinator issues the read fence at the current commit point.
Plan ==
    /\ fence = NoFence
    /\ fence' = clock
    /\ UNCHANGED <<clock, cts, applied, attempts, msgs, accN, accVals, accCnt, accFail, status, result>>

RowsSeen(r, at) == {x \in Rows : r \in Owner[x] /\ cts[x] # 0 /\ cts[x] <= at}

\* An attempt of range r on replica n returns its partial state.  Under
\* R-FENCE it reads at the fence and runs only on a replica that has applied
\* the fence; without it, it reads whatever the replica has applied.
Dispatch(r, n) ==
    /\ fence # NoFence /\ status = "pending" /\ attempts[r] < MaxAttempt
    /\ RFence => applied[n] >= fence
    /\ LET at == IF RFence THEN fence ELSE applied[n]
           seen == RowsSeen(r, at)
       IN msgs' = msgs \cup {[r |-> r, ok |-> TRUE,
                              vals |-> {Val[x] : x \in seen},
                              cnt |-> Cardinality(seen)]}
    /\ attempts' = [attempts EXCEPT ![r] = attempts[r] + 1]
    /\ UNCHANGED <<clock, cts, applied, fence, accN, accVals, accCnt, accFail, status, result>>

\* An attempt fails; the transport may fail over (another Dispatch) or, out
\* of attempts, report the range as failed.
AttemptFail(r) ==
    /\ fence # NoFence /\ status = "pending" /\ attempts[r] < MaxAttempt
    /\ attempts' = [attempts EXCEPT ![r] = attempts[r] + 1]
    /\ UNCHANGED <<clock, cts, applied, fence, msgs, accN, accVals, accCnt, accFail, status, result>>

GiveUp(r) ==
    /\ fence # NoFence /\ status = "pending" /\ attempts[r] = MaxAttempt
    /\ msgs' = msgs \cup {[r |-> r, ok |-> FALSE, vals |-> {}, cnt |-> 0]}
    /\ UNCHANGED <<clock, cts, applied, fence, attempts, accN, accVals, accCnt, accFail, status, result>>

\* The coordinator receives an input (possibly again: msgs keeps it).
Deliver(m) ==
    /\ status = "pending"
    /\ accN[m.r] < MaxDeliver     \* bound on accepted inputs, for the state space
    /\ IF RRangeOnce /\ accN[m.r] > 0
       THEN UNCHANGED <<accN, accVals, accCnt, accFail>>   \* DuplicateRange
       ELSE /\ accN' = [accN EXCEPT ![m.r] = accN[m.r] + 1]
            /\ accVals' = [accVals EXCEPT ![m.r] = accVals[m.r] \cup m.vals]
            /\ accCnt' = [accCnt EXCEPT ![m.r] = accCnt[m.r] + m.cnt]
            /\ accFail' = [accFail EXCEPT ![m.r] = accFail[m.r] \/ ~m.ok]
    /\ UNCHANGED <<clock, cts, applied, fence, attempts, msgs, status, result>>

Prepare ==
    /\ status = "pending" /\ fence # NoFence
    /\ RAllRanges => \A r \in Ranges : accN[r] > 0
    /\ IF RFailClosed /\ \E r \in Ranges : accFail[r]
       THEN /\ status' = "failed"
            /\ result' = NoResult
       ELSE /\ status' = "prepared"
            /\ result' = [vals |-> UNION {accVals[r] : r \in Ranges},
                          cnt |-> SumOver(accCnt, Ranges),
                          set |-> TRUE]
    /\ UNCHANGED <<clock, cts, applied, fence, attempts, msgs, accN, accVals, accCnt, accFail>>

\* The read has ended; nothing more happens to it.
Done == status # "pending" /\ UNCHANGED vars

DeliverSome == \E m \in msgs : Deliver(m)

Next ==
    \/ \E x \in Rows : Commit(x)
    \/ \E n \in Nodes : Replicate(n)
    \/ Plan
    \/ \E r \in Ranges, n \in Nodes : Dispatch(r, n)
    \/ \E r \in Ranges : AttemptFail(r) \/ GiveUp(r)
    \/ DeliverSome
    \/ Prepare
    \/ Done

Spec == Init /\ [][Next]_vars

\* Fixtures substituted for Val and Owner by the configs.  Rows 1 and 3
\* carry the same value, so the union and the count differ.
ValFix == [x \in Rows |-> IF x = 2 THEN "b" ELSE "a"]
\* R-COVER: row 1 in r1, rows 2 and 3 in r2.
OwnerCover == [x \in Rows |-> IF x = 1 THEN {"r1"} ELSE {"r2"}]
\* R-COVER off: row 3 is in both ranges.
OwnerOverlap == [x \in Rows |-> CASE x = 1 -> {"r1"} [] x = 2 -> {"r2"} [] OTHER -> {"r1", "r2"}]

\* The rows of the table at the fence.
AtFence == {x \in Rows : cts[x] # 0 /\ cts[x] <= fence}

\* Union class: the merged state equals the state built from the table at the fence.
UnionExact == status = "prepared" => result.vals = {Val[x] : x \in AtFence}

\* Additive class: the merged state summarizes exactly the rows at the fence.
CountExact == status = "prepared" => result.cnt = Cardinality(AtFence)

\* A failed read leaves no result.
FailedNoResult == status = "failed" => result = NoResult
==================================================================================
