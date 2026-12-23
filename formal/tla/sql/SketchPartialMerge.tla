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
(*   - additive class (KLL, REQ, Count-Min, top-K, reservoir): the merge   *)
(*     adds what each state summarizes; the abstract state here is how     *)
(*     many times it has taken in each row (result.bag), so a missing row  *)
(*     and a row taken in twice cannot cancel out in a total (KLL's n is   *)
(*     the sum of the bag).                                                *)
(*                                                                         *)
(* Rules (same names as alopex-db/docs design/probabilistic-sketch-        *)
(* implementation-study.md §7.1, in docs PR #62, not merged yet; each has  *)
(* a switch so that an ablation can turn it off):                          *)
(*   R-COVER-COMPLETE every row of the table is in some range (planner,    *)
(*                 IncompleteOrOverlappingCoverage); both classes need it; *)
(*                 switched by the Owner fixture (OwnerGap)                *)
(*   R-COVER-DISJOINT no row is in two ranges (the same planner check);    *)
(*                 only the additive class needs it; switched by the       *)
(*                 Owner fixture (OwnerOverlap)                            *)
(*   R-FENCE       every attempt of every range reads at the one read      *)
(*                 fence, on a replica that has applied it (range_target,  *)
(*                 validate_before_open, open_read_at)         RFence      *)
(*   R-RANGE-ONCE  the coordinator accepts one input per range and         *)
(*                 rejects a second one (push_range, DuplicateRange)       *)
(*                                                             RRangeOnce  *)
(*   R-ALL-RANGES  no result before every planned range has a terminal     *)
(*                 input (validate_range_terminals)            RAllRanges  *)
(*   R-FAIL-CLOSED a failed range fails the whole read and leaves no       *)
(*                 result (validate_range_terminals, prepare)  RFailClosed *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Rows, Vals, Ranges, Nodes,
          Val,        \* [Rows -> Vals]
          Owner,      \* [Rows -> SUBSET Ranges]; exactly one range each under both R-COVER rules
          MaxTs, MaxAttempt, MaxDeliver,
          RFence, RRangeOnce, RAllRanges, RFailClosed

NoFence == MaxTs + 1
NoBag == [x \in Rows |-> 0]
NoResult == [vals |-> {}, bag |-> NoBag, set |-> FALSE]

VARIABLES clock,    \* last commit timestamp
          cts,      \* commit timestamp of each row, 0 = not committed
          applied,  \* timestamp each replica has applied through
          fence,    \* the read fence, NoFence before planning
          attempts, \* attempts started per range
          msgs,     \* inputs in flight; delivery does not remove them
          accN,     \* inputs the coordinator accepted per range
          accVals,  \* union of accepted value sets per range
          accBag,   \* sum of accepted row bags per range
          accFail,  \* an accepted input reported failure
          status,   \* "pending", "prepared", "failed"
          result

vars == <<clock, cts, applied, fence, attempts, msgs, accN, accVals, accBag,
          accFail, status, result>>

\* Pointwise sum of two bags, and of the bags of a set of ranges.
BagAdd(a, b) == [x \in Rows |-> a[x] + b[x]]
RECURSIVE SumBags(_, _)
SumBags(f, S) == IF S = {} THEN NoBag
                 ELSE LET r == CHOOSE y \in S : TRUE IN BagAdd(f[r], SumBags(f, S \ {r}))

Msg == [r : Ranges, ok : BOOLEAN, vals : SUBSET Vals, bag : [Rows -> 0..1]]
MaxTaken == MaxDeliver * Cardinality(Ranges)

TypeOK ==
    /\ clock \in 0..MaxTs
    /\ cts \in [Rows -> 0..MaxTs]
    /\ applied \in [Nodes -> 0..MaxTs]
    /\ fence \in 0..NoFence
    /\ attempts \in [Ranges -> 0..MaxAttempt]
    /\ msgs \subseteq Msg
    /\ accN \in [Ranges -> 0..MaxDeliver]
    /\ accVals \in [Ranges -> SUBSET Vals]
    /\ accBag \in [Ranges -> [Rows -> 0..MaxDeliver]]
    /\ accFail \in [Ranges -> BOOLEAN]
    /\ status \in {"pending", "prepared", "failed"}
    /\ result \in [vals : SUBSET Vals, bag : [Rows -> 0..MaxTaken], set : BOOLEAN]

Init ==
    /\ clock = 0
    /\ cts = [x \in Rows |-> 0]
    /\ applied = [n \in Nodes |-> 0]
    /\ fence = NoFence
    /\ attempts = [r \in Ranges |-> 0]
    /\ msgs = {}
    /\ accN = [r \in Ranges |-> 0]
    /\ accVals = [r \in Ranges |-> {}]
    /\ accBag = [r \in Ranges |-> NoBag]
    /\ accFail = [r \in Ranges |-> FALSE]
    /\ status = "pending"
    /\ result = NoResult

\* A write commits on the leader at the next timestamp.
Commit(x) ==
    /\ cts[x] = 0 /\ clock < MaxTs
    /\ clock' = clock + 1
    /\ cts' = [cts EXCEPT ![x] = clock + 1]
    /\ UNCHANGED <<applied, fence, attempts, msgs, accN, accVals, accBag, accFail, status, result>>

\* A replica applies the next committed timestamp.
Replicate(n) ==
    /\ applied[n] < clock
    /\ applied' = [applied EXCEPT ![n] = applied[n] + 1]
    /\ UNCHANGED <<clock, cts, fence, attempts, msgs, accN, accVals, accBag, accFail, status, result>>

\* The coordinator issues the read fence at the current commit point.
Plan ==
    /\ fence = NoFence
    /\ fence' = clock
    /\ UNCHANGED <<clock, cts, applied, attempts, msgs, accN, accVals, accBag, accFail, status, result>>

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
                              bag |-> [x \in Rows |-> IF x \in seen THEN 1 ELSE 0]]}
    /\ attempts' = [attempts EXCEPT ![r] = attempts[r] + 1]
    /\ UNCHANGED <<clock, cts, applied, fence, accN, accVals, accBag, accFail, status, result>>

\* An attempt fails; the transport may fail over (another Dispatch) or, out
\* of attempts, report the range as failed.
AttemptFail(r) ==
    /\ fence # NoFence /\ status = "pending" /\ attempts[r] < MaxAttempt
    /\ attempts' = [attempts EXCEPT ![r] = attempts[r] + 1]
    /\ UNCHANGED <<clock, cts, applied, fence, msgs, accN, accVals, accBag, accFail, status, result>>

\* Out of attempts, the transport reports the range as failed.  GiveUp does
\* not need a preceding AttemptFail: an attempt counted by Dispatch may have
\* sent its state and still time out at the transport, so a range whose
\* every attempt "succeeded" can still be given up.  This over-approximates
\* a timeout, and a state from such an attempt may also be delivered.
GiveUp(r) ==
    /\ fence # NoFence /\ status = "pending" /\ attempts[r] = MaxAttempt
    /\ msgs' = msgs \cup {[r |-> r, ok |-> FALSE, vals |-> {}, bag |-> NoBag]}
    /\ UNCHANGED <<clock, cts, applied, fence, attempts, accN, accVals, accBag, accFail, status, result>>

\* The coordinator receives an input (possibly again: msgs keeps it).
Deliver(m) ==
    /\ status = "pending"
    /\ accN[m.r] < MaxDeliver     \* bound on accepted inputs, for the state space
    /\ IF RRangeOnce /\ accN[m.r] > 0
       THEN UNCHANGED <<accN, accVals, accBag, accFail>>   \* DuplicateRange
       ELSE /\ accN' = [accN EXCEPT ![m.r] = accN[m.r] + 1]
            /\ accVals' = [accVals EXCEPT ![m.r] = accVals[m.r] \cup m.vals]
            /\ accBag' = [accBag EXCEPT ![m.r] = BagAdd(accBag[m.r], m.bag)]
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
                          bag |-> SumBags(accBag, Ranges),
                          set |-> TRUE]
    /\ UNCHANGED <<clock, cts, applied, fence, attempts, msgs, accN, accVals, accBag, accFail>>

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
\* Both R-COVER rules: row 1 in r1, rows 2 and 3 in r2.
OwnerCover == [x \in Rows |-> IF x = 1 THEN {"r1"} ELSE {"r2"}]
\* R-COVER-DISJOINT off (still complete): row 3 is in both ranges.
OwnerOverlap == [x \in Rows |-> CASE x = 1 -> {"r1"} [] x = 2 -> {"r2"} [] OTHER -> {"r1", "r2"}]
\* R-COVER-COMPLETE off (still disjoint): row 2, the only "b", is in no range.
OwnerGap == [x \in Rows |-> CASE x = 1 -> {"r1"} [] x = 2 -> {} [] OTHER -> {"r2"}]
\* Both off at once: row 2 in no range, row 3 in both.  The total row count
\* at the fence is still right (one row missing, one taken twice), so only
\* a per-row comparison sees the error.
OwnerGapOverlap == [x \in Rows |-> CASE x = 1 -> {"r1"} [] x = 2 -> {} [] OTHER -> {"r1", "r2"}]

\* The rows of the table at the fence.
AtFence == {x \in Rows : cts[x] # 0 /\ cts[x] <= fence}

\* Union class: the merged state equals the state built from the table at the fence.
UnionExact == status = "prepared" => result.vals = {Val[x] : x \in AtFence}

\* Additive class: the merged state has taken in every row at the fence
\* exactly once and no other row (so its total is the row count at the fence).
BagExact == status = "prepared" => result.bag = [x \in Rows |-> IF x \in AtFence THEN 1 ELSE 0]

\* Witness for the review of #1046: a check of the total alone (the earlier
\* CountExact) does not see every error.  This holds only if every wrong bag
\* also has a wrong total; the gap_overlap ablation shows that it does not.
RECURSIVE SumRows(_, _)
SumRows(b, S) == IF S = {} THEN 0
                 ELSE LET x == CHOOSE y \in S : TRUE IN b[x] + SumRows(b, S \ {x})
CountSeesEveryError ==
    (status = "prepared" /\ SumRows(result.bag, Rows) = Cardinality(AtFence)) => BagExact

\* A failed read leaves no result.
FailedNoResult == status = "failed" => result = NoResult
==================================================================================
