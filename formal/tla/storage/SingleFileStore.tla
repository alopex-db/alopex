------------------------------ MODULE SingleFileStore ------------------------------
(***************************************************************************)
(* FM-STORAGE-001: one X.alopex file holds every table, the journal and   *)
(* two checkpoint slots. Models design rules F1-F8 of                      *)
(* alopex-db/docs design/storage-layer-boundaries-design.md (r10).         *)
(* Power loss may keep, drop or tear every write that was not synced.      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Blocks,       \* data blocks inside X.alopex
          MaxWrites,    \* bound on committed writes (unique ids)
          MaxGen,       \* bound on checkpoint generations
          MaxRestarts,  \* bound on crash + reopen cycles
          Features,     \* subset of {"compact", "reader"} explored in this run
          Unsafe        \* "none" or the name of one rule switched off

Slots == {0, 1}
NoBlock == 0

Empty == [k |-> "none", lsn |-> 0, ep |-> 0, id |-> 0, rows |-> {}]
Torn  == [k |-> "torn", lsn |-> 0, ep |-> 0, id |-> 0, rows |-> {}]
Rec(l, e, i) == [k |-> "rec", lsn |-> l, ep |-> e, id |-> i, rows |-> {}]
Tab(r) == [k |-> "table", lsn |-> 0, ep |-> 0, id |-> 0, rows |-> r]

NoCk == [ok |-> FALSE, gen |-> 0, tabs |-> {}, jbl |-> <<>>, flushed |-> 0, ep |-> 0]
Ck(g, t, j, f, e) == [ok |-> TRUE, gen |-> g, tabs |-> t, jbl |-> j, flushed |-> f, ep |-> e]

Range(s) == {s[i] : i \in DOMAIN s}
Max(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
Lsns(R) == {r[1] : r \in R}
Ids(R) == {r[2] : r \in R}

VARIABLES
    dur, cache,     \* block contents on media / in the page cache
    mdur, mcache,   \* checkpoint slots on media / in the page cache
    alive, opening,
    ver,            \* in-memory version: tables, journal blocks, flushed lsn, epoch
    jpos,           \* journal positions of ver.jbl already holding records
    dck, dslot,     \* newest checkpoint known synced, and its slot
    pck, pslot,     \* checkpoint written but not yet synced
    mem,            \* rows not yet in a table: set of <<lsn, id>>
    nextLsn, nextId,
    pend,           \* written, not acknowledged: set of <<lsn, id, block>>
    acked,          \* ghost: acknowledged write ids
    lost,           \* ghost: write ids a crash discarded
    rpin,           \* reader: set of <<block, content>> it is reading
    gen, restarts

vars == <<dur, cache, mdur, mcache, alive, opening, ver, jpos, dck, dslot, pck, pslot,
          mem, nextLsn, nextId, pend, acked, lost, rpin, gen, restarts>>

(* ---------------- recovery: what any opener reads from media ---------------- *)

Valid(s) == mdur[s].ok
Best == IF Valid(0) /\ Valid(1)
          THEN IF mdur[0].gen > mdur[1].gen THEN 0 ELSE 1
          ELSE IF Valid(0) THEN 0 ELSE 1
RecCk == mdur[Best]
RecOk == (Valid(0) \/ Valid(1)) /\ \A b \in RecCk.tabs : dur[b].k = "table"

RECURSIVE Replay(_, _, _)
Replay(c, i, expect) ==
    IF i > Len(c.jbl) THEN {}
    ELSE LET x == dur[c.jbl[i]] IN
         IF x.k = "rec" /\ x.lsn = expect /\ (x.ep = c.ep \/ Unsafe = "no_epoch")
           THEN {<<x.lsn, x.id>>} \cup Replay(c, i + 1, expect + 1)
           ELSE {}

RecTables == UNION {dur[b].rows : b \in RecCk.tabs}
RecJournal == Replay(RecCk, 1, RecCk.flushed + 1)
RecRows == RecTables \cup RecJournal

(* ---------------- free space: F5, one owner = the versions ---------------- *)

InUse ==
    ver.tabs \cup Range(ver.jbl)
    \cup (IF Unsafe = "reuse_durable" THEN {} ELSE dck.tabs \cup Range(dck.jbl))
    \cup (IF Unsafe = "reuse_pending" \/ ~pck.ok THEN {} ELSE pck.tabs \cup Range(pck.jbl))
    \cup (IF Unsafe = "reuse_reader" THEN {} ELSE {p[1] : p \in rpin})
Free == Blocks \ InUse

(* ---------------- initial state: a freshly created X.alopex ---------------- *)

FirstJ == CHOOSE b \in Blocks : \A c \in Blocks : b <= c

Init ==
    /\ dur = [b \in Blocks |-> Empty]
    /\ cache = dur
    /\ mdur = [s \in Slots |-> IF s = 0 THEN Ck(1, {}, <<FirstJ>>, 0, 1) ELSE NoCk]
    /\ mcache = mdur
    /\ alive = TRUE
    /\ opening = FALSE
    /\ ver = [tabs |-> {}, jbl |-> <<FirstJ>>, flushed |-> 0, ep |-> 1]
    /\ jpos = 0
    /\ dck = Ck(1, {}, <<FirstJ>>, 0, 1)
    /\ dslot = 0
    /\ pck = NoCk
    /\ pslot = 1
    /\ mem = {}
    /\ nextLsn = 1
    /\ nextId = 1
    /\ pend = {}
    /\ acked = {}
    /\ lost = {}
    /\ rpin = {}
    /\ gen = 1
    /\ restarts = 0

(* F1: a commit appends one record to the next reserved journal block. *)
Write ==
    /\ alive /\ ~opening
    /\ nextId <= MaxWrites
    /\ jpos < Len(ver.jbl)
    /\ LET b == ver.jbl[jpos + 1] IN
       /\ cache' = [cache EXCEPT ![b] = Rec(nextLsn, ver.ep, nextId)]
       /\ pend' = pend \cup {<<nextLsn, nextId, b>>}
    /\ mem' = mem \cup {<<nextLsn, nextId>>}
    /\ jpos' = jpos + 1
    /\ nextLsn' = nextLsn + 1
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<dur, mdur, mcache, alive, opening, ver, dck, dslot, pck, pslot,
                   acked, lost, rpin, gen, restarts>>

SyncBlock(b) ==
    /\ alive
    /\ dur[b] # cache[b]
    /\ dur' = [dur EXCEPT ![b] = cache[b]]
    /\ UNCHANGED <<cache, mdur, mcache, alive, opening, ver, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, rpin, gen, restarts>>

(* F2: acknowledge in lsn order, once the record is synced in a journal  *)
(* block that a synced checkpoint lists, or its row is in a synced table. *)
DurableRow(l, i, b) ==
    \/ /\ dur[b] = Rec(l, ver.ep, i)
       /\ dck.ep = ver.ep
       /\ (b \in Range(dck.jbl) \/ Unsafe = "ack_unreserved")
    \/ \E t \in dck.tabs : <<l, i>> \in dur[t].rows

Ack ==
    /\ alive
    /\ pend # {}
    /\ LET p == CHOOSE q \in pend : \A r \in pend : q[1] <= r[1] IN
       /\ DurableRow(p[1], p[2], p[3])
       /\ pend' = pend \ {p}
       /\ acked' = acked \cup {p[2]}
    /\ UNCHANGED <<dur, cache, mdur, mcache, alive, opening, ver, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, lost, rpin, gen, restarts>>

(* F3: take a free block for the journal; usable for acks after a checkpoint. *)
Reserve ==
    /\ alive
    /\ Len(ver.jbl) < 2
    /\ \E b \in Free :
         ver' = [ver EXCEPT !.jbl = Append(ver.jbl, b)]
    /\ UNCHANGED <<dur, cache, mdur, mcache, alive, opening, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, rpin, gen, restarts>>

(* F4: flush the whole memtable into a table in a free block and drop the *)
(* journal positions it covers from the in-memory version.               *)
Flush ==
    /\ alive
    /\ mem # {}
    /\ \E b \in Free :
         /\ cache' = [cache EXCEPT ![b] = Tab(mem)]
         /\ ver' = [tabs |-> ver.tabs \cup {b},
                    jbl |-> SubSeq(ver.jbl, jpos + 1, Len(ver.jbl)),
                    flushed |-> Max(Lsns(mem)),
                    ep |-> ver.ep]
    /\ jpos' = 0
    /\ mem' = {}
    /\ UNCHANGED <<dur, mdur, mcache, alive, opening, dck, dslot, pck, pslot,
                   nextLsn, nextId, pend, acked, lost, rpin, gen, restarts>>

(* Compaction merges two tables into a new free block. *)
Compact ==
    /\ "compact" \in Features
    /\ alive
    /\ \E b1, b2 \in ver.tabs, b \in Free :
         /\ b1 < b2
         /\ cache' = [cache EXCEPT ![b] = Tab(cache[b1].rows \cup cache[b2].rows)]
         /\ ver' = [ver EXCEPT !.tabs = (ver.tabs \ {b1, b2}) \cup {b}]
    /\ UNCHANGED <<dur, mdur, mcache, alive, opening, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, rpin, gen, restarts>>

(* F6: write the in-memory version into the older slot. Tables it lists *)
(* must be synced first; during open the replayed rows must be flushed.  *)
Checkpoint ==
    /\ alive
    /\ ~pck.ok
    /\ gen < MaxGen
    /\ Unsafe = "table_unsynced" \/ \A b \in ver.tabs : dur[b] = cache[b]
    /\ ~opening \/ mem = {} \/ Unsafe = "no_open_flush"
    /\ LET c == Ck(gen + 1, ver.tabs, ver.jbl, ver.flushed, ver.ep) IN
       /\ mcache' = [mcache EXCEPT ![1 - dslot] = c]
       /\ pck' = c
       /\ pslot' = 1 - dslot
    /\ gen' = gen + 1
    /\ UNCHANGED <<dur, cache, mdur, alive, opening, ver, jpos, dck, dslot,
                   mem, nextLsn, nextId, pend, acked, lost, rpin, restarts>>

SyncMeta ==
    /\ alive
    /\ pck.ok
    /\ mdur' = [mdur EXCEPT ![pslot] = mcache[pslot]]
    /\ dck' = pck
    /\ dslot' = pslot
    /\ pck' = NoCk
    /\ opening' = FALSE
    /\ UNCHANGED <<dur, cache, mcache, alive, ver, jpos, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, rpin, gen, restarts>>

(* F7: a reader holds the tables of the version it started on. *)
ReaderOpen ==
    /\ "reader" \in Features
    /\ alive /\ rpin = {}
    /\ rpin' = {<<b, cache[b]>> : b \in ver.tabs}
    /\ UNCHANGED <<dur, cache, mdur, mcache, alive, opening, ver, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, gen, restarts>>

ReaderClose ==
    /\ alive /\ rpin # {}
    /\ rpin' = {}
    /\ UNCHANGED <<dur, cache, mdur, mcache, alive, opening, ver, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, gen, restarts>>

(* Power loss: every unsynced block or slot keeps its old bytes, gets the *)
(* new bytes, or is torn.                                                  *)
Outcome(old, new, o) == CASE o = "old" -> old [] o = "new" -> new [] OTHER -> Torn
MetaOutcome(old, new, o) == CASE o = "old" -> old [] o = "new" -> new [] OTHER -> NoCk

Crash ==
    /\ alive
    /\ restarts < MaxRestarts
    /\ \E bo \in [Blocks -> {"old", "new", "torn"}], mo \in [Slots -> {"old", "new", "torn"}] :
         /\ \A b \in Blocks : dur[b] = cache[b] => bo[b] = "old"
         /\ \A s \in Slots : mdur[s] = mcache[s] => mo[s] = "old"
         /\ dur' = [b \in Blocks |-> Outcome(dur[b], cache[b], bo[b])]
         /\ mdur' = [s \in Slots |-> MetaOutcome(mdur[s], mcache[s], mo[s])]
    /\ cache' = dur'
    /\ mcache' = mdur'
    /\ alive' = FALSE
    /\ rpin' = {}
    /\ pend' = {}
    /\ UNCHANGED <<opening, ver, jpos, dck, dslot, pck, pslot, mem, nextLsn, nextId,
                   acked, lost, gen, restarts>>

(* F8: open = pick the valid slot with the highest generation, replay the *)
(* journal from its flushed lsn with its epoch, start a new epoch, flush  *)
(* the replayed rows and write a checkpoint before accepting writes.      *)
Restart ==
    /\ ~alive
    /\ RecOk
    /\ LET c == RecCk
           R == RecRows
       IN
       /\ alive' = TRUE
       /\ opening' = TRUE
       /\ ver' = [tabs |-> c.tabs, jbl |-> c.jbl, flushed |-> c.flushed, ep |-> c.ep + 1]
       /\ jpos' = Cardinality(RecJournal)
       /\ mem' = RecJournal
       /\ dck' = c
       /\ dslot' = Best
       /\ nextLsn' = Max(Lsns(R)) + 1
       /\ lost' = lost \cup ({i \in 1..(nextId - 1) : TRUE} \ Ids(R))
       /\ gen' = Max({gen, c.gen})
    /\ pck' = NoCk
    /\ pslot' = 1 - Best
    /\ restarts' = restarts + 1
    /\ UNCHANGED <<dur, cache, mdur, mcache, nextId, pend, acked, rpin>>

Next ==
    \/ Write \/ Ack \/ Reserve \/ Flush \/ Compact \/ Checkpoint \/ SyncMeta
    \/ \E b \in Blocks : SyncBlock(b)
    \/ ReaderOpen \/ ReaderClose \/ Crash \/ Restart

Spec == Init /\ [][Next]_vars

(* ---------------- properties ---------------- *)

TypeOK ==
    /\ alive \in BOOLEAN /\ opening \in BOOLEAN
    /\ dslot \in Slots /\ pslot \in Slots
    /\ ver.tabs \subseteq Blocks /\ Range(ver.jbl) \subseteq Blocks
    /\ acked \subseteq 1..MaxWrites /\ lost \subseteq 1..MaxWrites

\* After any power loss the file opens, and what it shows is a prefix of the
\* commit order that holds every acknowledged write and no discarded one.
RecoverOpens == ~alive => RecOk
AckedSurvive == ~alive => acked \subseteq Ids(RecRows)
NoResurrection == ~alive => Ids(RecRows) \cap lost = {}
CommitOrderPrefix == ~alive => Lsns(RecRows) = 1..Max(Lsns(RecRows))
OneRowPerLsn == ~alive => Cardinality(Lsns(RecRows)) = Cardinality(RecRows)

\* A reader keeps seeing the bytes of the tables it started on.
ReaderStable == \A p \in rpin : cache[p[1]] = p[2]
\* The live version only lists table blocks.
VersionIntact == alive => \A b \in ver.tabs : cache[b].k = "table"

Bound == /\ nextId <= MaxWrites + 1 /\ gen <= MaxGen /\ restarts <= MaxRestarts
=============================================================================
