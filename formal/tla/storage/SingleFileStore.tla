------------------------------ MODULE SingleFileStore ------------------------------
(***************************************************************************)
(* FM-STORAGE-001: one X.alopex file holds every table, the journal and   *)
(* two checkpoint slots. Models design rules F1-F8 of                      *)
(* alopex-db/docs design/storage-layer-boundaries-design.md (r12).         *)
(* Two faults: a process exit (Kill) keeps the page cache, so the next     *)
(* open reads writes that were never synced; a power loss keeps, drops or  *)
(* tears every write that was not synced.                                  *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Blocks,       \* data blocks inside X.alopex
          MaxWrites,    \* bound on committed writes (unique ids)
          MaxGen,       \* bound on checkpoint generations
          MaxFaults,    \* bound on process exits + power losses
          Features,     \* subset of {"compact", "reader", "ingest"} explored in this run
          Unsafe        \* "none" or the name of one rule switched off

Slots == {0, 1}
NoBlock == 0

Empty == [k |-> "none", lsn |-> 0, ep |-> 0, id |-> 0, rows |-> {}, t |-> NoBlock]
Torn  == [k |-> "torn", lsn |-> 0, ep |-> 0, id |-> 0, rows |-> {}, t |-> NoBlock]
Rec(l, e, i) == [k |-> "rec", lsn |-> l, ep |-> e, id |-> i, rows |-> {}, t |-> NoBlock]
Tab(r) == [k |-> "table", lsn |-> 0, ep |-> 0, id |-> 0, rows |-> r, t |-> NoBlock]
\* F9: the commit record of an ingested table names the table's block.
Ing(l, e, i, b) == [k |-> "ing", lsn |-> l, ep |-> e, id |-> i, rows |-> {}, t |-> b]

\* A checkpoint carries, besides its tables and journal, the commit lsn of
\* each ingested table (ots), whose rows were written with lsn 0 before
\* the commit lsn was known (RocksDB's global sequence number).
NoCk == [ok |-> FALSE, gen |-> 0, tabs |-> {}, jbl |-> <<>>, flushed |-> 0, ep |-> 0, ots |-> {}]
Ck(g, t, j, f, e, o) == [ok |-> TRUE, gen |-> g, tabs |-> t, jbl |-> j, flushed |-> f, ep |-> e,
                         ots |-> IF Unsafe = "no_ingest_ts" THEN {} ELSE o]

Range(s) == {s[i] : i \in DOMAIN s}
Max(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
Lsns(R) == {r[1] : r \in R}
Ids(R) == {r[2] : r \in R}
\* The rows of table b in content D, with lsn 0 read as the table's commit lsn.
TsOf(b, O) == IF \E o \in O : o[1] = b THEN (CHOOSE o \in O : o[1] = b)[2] ELSE 0
Resolve(D, b, O) == {IF r[1] = 0 THEN <<TsOf(b, O), r[2]>> ELSE r : r \in D[b].rows}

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
    stage,          \* block of a table being ingested, not yet committed
    gen, faults

vars == <<dur, cache, mdur, mcache, alive, opening, ver, jpos, dck, dslot, pck, pslot,
          mem, nextLsn, nextId, pend, acked, lost, rpin, stage, gen, faults>>

(* ---------------- recovery: what an opener reads ---------------- *)

\* An opener reads the file through the page cache: after a process exit
\* that includes writes never synced; after a power loss cache = media.
\* (D, M) is the block and slot content it reads.
ValidIn(M, s) == M[s].ok
BestIn(M) == IF ValidIn(M, 0) /\ ValidIn(M, 1)
               THEN IF M[0].gen > M[1].gen THEN 0 ELSE 1
               ELSE IF ValidIn(M, 0) THEN 0 ELSE 1
CkIn(M) == M[BestIn(M)]
OkIn(D, M) == (ValidIn(M, 0) \/ ValidIn(M, 1)) /\ \A b \in CkIn(M).tabs : D[b].k = "table"

RECURSIVE Replay(_, _, _, _)
Replay(D, c, i, expect) ==
    IF i > Len(c.jbl) THEN {}
    ELSE LET x == D[c.jbl[i]] IN
         IF /\ x.k \in {"rec", "ing"} /\ x.lsn = expect /\ (x.ep = c.ep \/ Unsafe = "no_epoch")
           /\ (x.k = "ing" => D[x.t].k = "table" /\ <<0, x.id>> \in D[x.t].rows)
           THEN {<<x.lsn, x.id>>} \cup Replay(D, c, i + 1, expect + 1)
           ELSE {}

JournalIn(D, M) == Replay(D, CkIn(M), 1, CkIn(M).flushed + 1)
\* The ingested tables whose commit records the replay accepts, with their
\* commit lsn. Recovery puts these tables back into the version; it does
\* not copy their rows (section 5.3).
IngIn(D, M) ==
    LET c == CkIn(M) IN
    {<<D[c.jbl[i]].t, D[c.jbl[i]].lsn>> :
        i \in {k \in 1..Len(c.jbl) : D[c.jbl[k]].k = "ing"
                                   /\ <<D[c.jbl[k]].lsn, D[c.jbl[k]].id>> \in JournalIn(D, M)}}
RowsIn(D, M) == UNION {Resolve(D, b, CkIn(M).ots) : b \in CkIn(M).tabs} \cup JournalIn(D, M)

\* What the next open reads (cache), and what survives on media.
Best == BestIn(mcache)
RecCk == CkIn(mcache)
RecOk == OkIn(cache, mcache)
RecJournal == JournalIn(cache, mcache)
RecIng == IngIn(cache, mcache)
RecRows == RowsIn(cache, mcache)

(* ---------------- free space: F5, one owner = the versions ---------------- *)

\* F5 also holds an ingested table while its commit record lies in the
\* journal of any version: a replay from that version needs the table.
JBlocks == Range(ver.jbl) \cup Range(dck.jbl) \cup (IF pck.ok THEN Range(pck.jbl) ELSE {})
IngHeld == IF Unsafe = "ingest_unheld" THEN {}
           ELSE {cache[b].t : b \in {j \in JBlocks : cache[j].k = "ing"}}
                \cup {dur[b].t : b \in {j \in JBlocks : dur[j].k = "ing"}}

InUse ==
    ver.tabs \cup ver.ing \cup Range(ver.jbl) \cup IngHeld \cup {stage}
    \cup (IF Unsafe = "reuse_durable" THEN {} ELSE dck.tabs \cup Range(dck.jbl))
    \cup (IF Unsafe = "reuse_pending" \/ ~pck.ok THEN {} ELSE pck.tabs \cup Range(pck.jbl))
    \cup (IF Unsafe = "reuse_reader" THEN {} ELSE {p[1] : p \in rpin})
Free == Blocks \ (InUse \cup {NoBlock})

(* ---------------- initial state: a freshly created X.alopex ---------------- *)

FirstJ == CHOOSE b \in Blocks : \A c \in Blocks : b <= c

Init ==
    /\ dur = [b \in Blocks |-> Empty]
    /\ cache = dur
    /\ mdur = [s \in Slots |-> IF s = 0 THEN Ck(1, {}, <<FirstJ>>, 0, 1, {}) ELSE NoCk]
    /\ mcache = mdur
    /\ alive = TRUE
    /\ opening = FALSE
    /\ ver = [tabs |-> {}, jbl |-> <<FirstJ>>, flushed |-> 0, ep |-> 1, ots |-> {}, ing |-> {}]
    /\ jpos = 0
    /\ dck = Ck(1, {}, <<FirstJ>>, 0, 1, {})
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
    /\ stage = NoBlock
    /\ gen = 1
    /\ faults = 0

(* F1: a commit appends one record to the next reserved journal block. *)
Write ==
    /\ alive /\ ~opening
    /\ stage = NoBlock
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
                   acked, lost, rpin, stage, gen, faults>>

SyncBlock(b) ==
    /\ alive
    /\ dur[b] # cache[b]
    /\ dur' = [dur EXCEPT ![b] = cache[b]]
    /\ UNCHANGED <<cache, mdur, mcache, alive, opening, ver, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, rpin, stage, gen, faults>>

(* F2: acknowledge in lsn order, once the record is synced in a journal  *)
(* block that a synced checkpoint lists, or its row is in a synced table. *)
DurableRow(l, i, b) ==
    \/ /\ dur[b].k \in {"rec", "ing"}
       /\ dur[b].lsn = l /\ dur[b].id = i /\ dur[b].ep = ver.ep
       /\ dck.ep = ver.ep
       /\ (b \in Range(dck.jbl) \/ Unsafe = "ack_unreserved")
    \/ \E t \in dck.tabs : <<l, i>> \in Resolve(dur, t, dck.ots)

Ack ==
    /\ alive
    /\ pend # {}
    /\ LET p == CHOOSE q \in pend : \A r \in pend : q[1] <= r[1] IN
       /\ DurableRow(p[1], p[2], p[3])
       /\ pend' = pend \ {p}
       /\ acked' = acked \cup {p[2]}
    /\ UNCHANGED <<dur, cache, mdur, mcache, alive, opening, ver, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, lost, rpin, stage, gen, faults>>

(* F3: take a free block for the journal; usable for acks after a checkpoint. *)
Reserve ==
    /\ alive
    /\ Len(ver.jbl) < 2
    /\ \E b \in Free :
         ver' = [ver EXCEPT !.jbl = Append(ver.jbl, b)]
    /\ UNCHANGED <<dur, cache, mdur, mcache, alive, opening, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, rpin, stage, gen, faults>>

(* F4: flush the whole memtable into a table in a free block and drop the *)
(* journal positions it covers from the in-memory version. Tables that  *)
(* were ingested since the last flush join the table set here, not at   *)
(* their commit: a checkpoint lists a table only with a flushed lsn that *)
(* covers every commit before it.                                       *)
FlushTo(T) ==
    /\ ver' = [tabs |-> ver.tabs \cup T \cup ver.ing,
               jbl |-> SubSeq(ver.jbl, jpos + 1, Len(ver.jbl)),
               flushed |-> nextLsn - 1,
               ep |-> ver.ep,
               ots |-> ver.ots,
               ing |-> {}]
    /\ jpos' = 0
    /\ mem' = {}

Flush ==
    /\ alive
    /\ \/ /\ mem # {}
          /\ \E b \in Free :
               /\ cache' = [cache EXCEPT ![b] = Tab(mem)]
               /\ FlushTo({b})
       \/ /\ mem = {} /\ ver.ing # {}
          /\ cache' = cache
          /\ FlushTo({})
    /\ UNCHANGED <<dur, mdur, mcache, alive, opening, dck, dslot, pck, pslot,
                   nextLsn, nextId, pend, acked, lost, rpin, stage, gen, faults>>

(* Compaction merges two tables into a new free block. *)
Compact ==
    /\ "compact" \in Features
    /\ alive
    /\ \E b1, b2 \in ver.tabs, b \in Free :
         /\ b1 < b2
         /\ cache' = [cache EXCEPT ![b] = Tab(Resolve(cache, b1, ver.ots) \cup Resolve(cache, b2, ver.ots))]
         /\ ver' = [ver EXCEPT !.tabs = (ver.tabs \ {b1, b2}) \cup {b},
                               !.ots = {o \in ver.ots : o[1] \notin {b1, b2}}]
    /\ UNCHANGED <<dur, mdur, mcache, alive, opening, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, rpin, stage, gen, faults>>

(* F6: write the in-memory version into the older slot. Tables it lists *)
(* must be synced first; during open the replayed rows must be flushed.  *)
Checkpoint ==
    /\ alive
    /\ ~pck.ok
    /\ gen < MaxGen
    /\ Unsafe = "table_unsynced" \/ \A b \in ver.tabs : dur[b] = cache[b]
    /\ ~opening \/ (mem = {} /\ ver.ing = {}) \/ Unsafe = "no_open_flush"
    /\ LET c == Ck(gen + 1, ver.tabs, ver.jbl, ver.flushed, ver.ep, ver.ots) IN
       /\ mcache' = [mcache EXCEPT ![1 - dslot] = c]
       /\ pck' = c
       /\ pslot' = 1 - dslot
    /\ gen' = gen + 1
    /\ UNCHANGED <<dur, cache, mdur, alive, opening, ver, jpos, dck, dslot,
                   mem, nextLsn, nextId, pend, acked, lost, rpin, stage, faults>>

SyncMeta ==
    /\ alive
    /\ pck.ok
    /\ mdur' = [mdur EXCEPT ![pslot] = mcache[pslot]]
    /\ dck' = pck
    /\ dslot' = pslot
    /\ pck' = NoCk
    /\ opening' = FALSE
    /\ UNCHANGED <<dur, cache, mcache, alive, ver, jpos, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, rpin, stage, gen, faults>>

(* F7: a reader holds the tables of the version it started on. *)
ReaderOpen ==
    /\ "reader" \in Features
    /\ alive /\ rpin = {}
    /\ rpin' = {<<b, cache[b]>> : b \in ver.tabs \cup ver.ing}
    /\ UNCHANGED <<dur, cache, mdur, mcache, alive, opening, ver, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, stage, gen, faults>>

ReaderClose ==
    /\ alive /\ rpin # {}
    /\ rpin' = {}
    /\ UNCHANGED <<dur, cache, mdur, mcache, alive, opening, ver, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, stage, gen, faults>>

(* F9: ingest a table built outside the write path (bulk load). Like    *)
(* RocksDB's IngestExternalFile: the table is written into a free block *)
(* with lsn 0 and synced; then one commit record, which names the block, *)
(* gives it its commit lsn. Reads see it from the commit; it joins the  *)
(* table set at the next flush (F4).                                    *)
IngestStage ==
    /\ "ingest" \in Features
    /\ alive /\ ~opening
    /\ stage = NoBlock
    /\ nextId <= MaxWrites
    /\ \E t \in Free :
         /\ cache' = [cache EXCEPT ![t] = Tab({<<0, nextId>>})]
         /\ stage' = t
    /\ UNCHANGED <<dur, mdur, mcache, alive, opening, ver, jpos, dck, dslot, pck, pslot,
                   mem, nextLsn, nextId, pend, acked, lost, rpin, gen, faults>>

IngestCommit ==
    /\ alive /\ ~opening
    /\ stage # NoBlock
    /\ dur[stage] = cache[stage] \/ Unsafe = "ingest_unsynced"
    /\ jpos < Len(ver.jbl)
    /\ LET b == ver.jbl[jpos + 1] IN
       /\ cache' = [cache EXCEPT ![b] = Ing(nextLsn, ver.ep, nextId, stage)]
       /\ pend' = pend \cup {<<nextLsn, nextId, b>>}
    /\ ver' = IF Unsafe = "ingest_early_tabs"
               THEN [ver EXCEPT !.tabs = @ \cup {stage}, !.ots = @ \cup {<<stage, nextLsn>>}]
               ELSE [ver EXCEPT !.ing = @ \cup {stage}, !.ots = @ \cup {<<stage, nextLsn>>}]
    /\ stage' = NoBlock
    /\ jpos' = jpos + 1
    /\ nextLsn' = nextLsn + 1
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<dur, mdur, mcache, alive, opening, dck, dslot, pck, pslot,
                   mem, acked, lost, rpin, gen, faults>>

(* Process exit: the process stops between system calls. The page cache *)
(* keeps everything it wrote; nothing new reaches the media.             *)
Kill ==
    /\ alive
    /\ faults < MaxFaults
    /\ alive' = FALSE
    /\ rpin' = {}
    /\ stage' = NoBlock
    /\ pend' = {}
    /\ faults' = faults + 1
    /\ UNCHANGED <<dur, cache, mdur, mcache, opening, ver, jpos, dck, dslot, pck, pslot, mem,
                   nextLsn, nextId, acked, lost, gen>>

(* Power loss, with the process running or not: every unsynced block or *)
(* slot keeps its old bytes, gets the new bytes, or is torn.             *)
Outcome(old, new, o) == CASE o = "old" -> old [] o = "new" -> new [] OTHER -> Torn
MetaOutcome(old, new, o) == CASE o = "old" -> old [] o = "new" -> new [] OTHER -> NoCk

Crash ==
    /\ faults < MaxFaults
    /\ \E bo \in [Blocks -> {"old", "new", "torn"}], mo \in [Slots -> {"old", "new", "torn"}] :
         /\ \A b \in Blocks : dur[b] = cache[b] => bo[b] = "old"
         /\ \A s \in Slots : mdur[s] = mcache[s] => mo[s] = "old"
         /\ dur' = [b \in Blocks |-> Outcome(dur[b], cache[b], bo[b])]
         /\ mdur' = [s \in Slots |-> MetaOutcome(mdur[s], mcache[s], mo[s])]
    /\ cache' = dur'
    /\ mcache' = mdur'
    /\ alive' = FALSE
    /\ rpin' = {}
    /\ stage' = NoBlock
    /\ pend' = {}
    /\ faults' = faults + 1
    /\ UNCHANGED <<opening, ver, jpos, dck, dslot, pck, pslot, mem, nextLsn, nextId,
                   acked, lost, gen>>

(* F8: open first syncs X.alopex, so what the page cache shows is what is *)
(* on media; then it picks the valid slot with the highest generation,   *)
(* replays the journal from its flushed lsn with its epoch, starts a new *)
(* epoch, flushes the replayed rows and writes a checkpoint before       *)
(* accepting writes. Without the sync, the checkpoint it picks may exist *)
(* only in the page cache, and F5 would free blocks the synced one needs. *)
Restart ==
    /\ ~alive
    /\ RecOk
    /\ IF Unsafe = "no_open_sync" THEN UNCHANGED <<dur, mdur>>
                                  ELSE dur' = cache /\ mdur' = mcache
    /\ LET c == RecCk
           R == RecRows
       IN
       /\ alive' = TRUE
       /\ opening' = TRUE
       /\ ver' = [tabs |-> c.tabs, jbl |-> c.jbl, flushed |-> c.flushed, ep |-> c.ep + 1,
                  ots |-> c.ots \cup RecIng, ing |-> {t[1] : t \in RecIng}]
       /\ jpos' = Cardinality(RecJournal)
       /\ mem' = {r \in RecJournal : r[1] \notin {t[2] : t \in RecIng}}
       /\ dck' = c
       /\ dslot' = Best
       /\ nextLsn' = Max(Lsns(R)) + 1
       /\ lost' = lost \cup ({i \in 1..(nextId - 1) : TRUE} \ Ids(R))
       /\ gen' = Max({gen, c.gen})
    /\ pck' = NoCk
    /\ pslot' = 1 - Best
    /\ UNCHANGED <<cache, mcache, nextId, pend, acked, rpin, stage, faults>>

Next ==
    \/ Write \/ Ack \/ Reserve \/ Flush \/ Compact \/ Checkpoint \/ SyncMeta
    \/ \E b \in Blocks : SyncBlock(b)
    \/ ReaderOpen \/ ReaderClose \/ IngestStage \/ IngestCommit
    \/ Kill \/ Crash \/ Restart

Spec == Init /\ [][Next]_vars

(* ---------------- properties ---------------- *)

TypeOK ==
    /\ alive \in BOOLEAN /\ opening \in BOOLEAN
    /\ dslot \in Slots /\ pslot \in Slots
    /\ ver.tabs \subseteq Blocks /\ Range(ver.jbl) \subseteq Blocks
    /\ acked \subseteq 1..MaxWrites /\ lost \subseteq 1..MaxWrites

\* After a process exit or a power loss the file opens, and what the next
\* open reads is a prefix of the commit order that holds every acknowledged
\* write and no discarded one. After a power loss the page cache equals the
\* media, so these also hold for what survives on media.
RecoverOpens == ~alive => RecOk
AckedSurvive == ~alive => acked \subseteq Ids(RecRows)
NoResurrection == ~alive => Ids(RecRows) \cap lost = {}
CommitOrderPrefix == ~alive => Lsns(RecRows) = 1..Max(Lsns(RecRows))
OneRowPerLsn == ~alive => Cardinality(Lsns(RecRows)) = Cardinality(RecRows)

\* A reader keeps seeing the bytes of the tables it started on.
ReaderStable == \A p \in rpin : cache[p[1]] = p[2]
\* The live version only lists table blocks.
VersionIntact == alive => \A b \in ver.tabs \cup ver.ing : cache[b].k = "table"

Bound == /\ nextId <= MaxWrites + 1 /\ gen <= MaxGen /\ faults <= MaxFaults
=============================================================================
