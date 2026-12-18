------------------------------ MODULE SidecarConvergence ------------------------------
(***************************************************************************)
(* FM-STORAGE-003: the v0.8.8 sidecar + convergence method                 *)
(* (alopex docs/single-file-convergence.md) with the two #920 changes that *)
(* the design document alopex-db/docs design/storage-layer-boundaries-     *)
(* design.md r15 maps to precedents:                                        *)
(*                                                                         *)
(*  - reads stay in X.alopex after open (no rehydrate copy, D13(A)), so    *)
(*    the sidecar X.alopex.d/ holds only what changed since the open;      *)
(*  - close writes only that change into X.alopex, by one of two methods   *)
(*    with a precedent (constant Method):                                  *)
(*      "append"   : append sections, sync, append Metadata + SectionIndex *)
(*                   + FileFooter at the end, sync (CouchDB couch_file /   *)
(*                   couch_bt_engine commit_data, OpenBSD ldapd btree.c    *)
(*                   btree_txn_commit); an open after a crash takes the    *)
(*                   footer at the end, else the one at the length the     *)
(*                   sidecar recorded (SQLite wal.c commit frame size);    *)
(*      "freelist" : write into free blocks, sync, write the header into   *)
(*                   the inactive of two slots, sync; blocks freed since   *)
(*                   the last header are reused only after the next header *)
(*                   is synced (DuckDB single_file_block_manager.cpp       *)
(*                   WriteHeader / MarkBlockAsModified, LMDB two meta      *)
(*                   pages).                                               *)
(*                                                                         *)
(* Rule names (R-...) are the design document's names, one to one.         *)
(* Data is a set of items; a write puts a new item, so deletes and         *)
(* NoResurrection are not modeled here (the LSM tombstone path is not      *)
(* changed by #920).                                                       *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Items,          \* items a session may write; item 0 is the legacy data
    MaxTab,         \* table ids 1..MaxTab (table 1 = the legacy table)
    NBlocks,        \* freelist: number of data blocks
    Method,         \* "append" or "freelist"
    Fault,          \* "kill" (process kill: page cache survives) or "power"
    MaxFaults,
    MaxOpens,       \* bound on new-version opens (keeps X.alopex finite)
    \* rule switches; TRUE in the safe configs, one switched off per unsafe config
    RFence,             \* R-FENCE: a sidecar without the base tables carries a WAL version v0.8.17 rejects
    RBaseFallback,      \* R-A-OPEN: with lsm.wal, the footer at the end, else the one at the base length the sidecar recorded
    RBaseRerecord,      \* R-A-OPEN: an open that used the footer at the end records that end as the new base
    RSyncBeforeFooter,  \* R-A-SYNC1 / R-B-SYNC1: sync data before the footer/header
    RSyncBeforePrune,   \* R-PRUNE: lsm.wal is removed only after X.alopex is synced
    RDeferredReuse      \* R-B-REUSE: freed blocks wait for the next synced header

ASSUME Method \in {"append", "freelist"} /\ Fault \in {"kill", "power"}

Tab == 1..MaxTab
Blocks == 1..NBlocks
NoRec == [k |-> "none", t |-> 0, live |-> {}]
Sec(t) == [k |-> "sec", t |-> t, live |-> {}]
Foot(L) == [k |-> "foot", t |-> 0, live |-> L]
Junk == [k |-> "junk", t |-> 0, live |-> {}]
NoHdr == [iter |-> 0, map |-> {}, ok |-> FALSE]
JunkBlk == MaxTab + 1                   \* a block holding torn bytes
EmptyBlk == 0

VARIABLES
    alive,      \* a new-version process holds the database
    phase,      \* close progress: "run", "sec", "foot", "sync2", "pruneWal", "pruneRest", "done"
    acked,      \* items whose commit was acknowledged (WAL synced: BatchSync)
    mem,        \* items in the MemTable (volatile)
    wal,        \* items in lsm.wal (written and synced on commit)
    walEx,      \* lsm.wal exists on media (removal is followed by a directory sync)
    walNew,     \* lsm.wal carries the version v0.8.17 rejects
    walBase,    \* length of X.alopex recorded in the new sidecar when it was created (0: none)
    sideTabs,   \* tables in sidecar sst/ listed by checkpoint.meta (durable)
    dropped,    \* container tables superseded by a compaction (in checkpoint.meta)
    tabItems,   \* table id -> items (fixed when the table is written)
    nextTab,
    \* append method
    contC, contD,   \* X.alopex as records: page cache / media
    baseLive,       \* the footer the process opened: set of <<pos, table>>
    placed,         \* this close: table -> position, as a set of <<pos, table>>
    \* freelist method
    blkC, blkD,     \* block -> table id, EmptyBlk or JunkBlk
    hdrC, hdrD,     \* slot 1..2 -> header
    pendFree,       \* blocks freed since the last synced header (DuckDB modified_blocks)
    \* history
    faults,
    opens,
    lastOpen,       \* [who, res, vis, need = items acknowledged when it opened]
    clean           \* the last process ended by a completed close

vars == <<alive, phase, acked, mem, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems,
          nextTab, contC, contD, baseLive, placed, blkC, blkD, hdrC, hdrD, pendFree,
          faults, opens, lastOpen, clean>>

ItemsOf(T) == UNION {tabItems[t] : t \in T}

(***************************** append: reading ****************************)
FooterOK(c, p) ==
    \* magic, footer CRC and file_size = p's end are all modeled by "a footer record at p"
    p >= 1 /\ p <= Len(c) /\ c[p].k = "foot"
LiveOK(c, L) == \A e \in L : e[1] <= Len(c) /\ c[e[1]] = Sec(e[2])
\* Which footer an open uses. Without lsm.wal: the footer at the exact end (the
\* shipped reader). With lsm.wal (R-A-OPEN): the footer at the exact end if it is
\* valid, else the footer that ends at the base length the sidecar recorded when it
\* was created (SQLite wal.c: a commit frame carries the database size and content
\* past it is not used). A footer that is valid but names a damaged section is an
\* error, never a reason to fall back (single-file-convergence.md D4).
FooterPos(c) ==
    IF FooterOK(c, Len(c)) THEN Len(c)
    ELSE IF RBaseFallback /\ walEx /\ walBase > 0 /\ FooterOK(c, walBase) THEN walBase
    ELSE 0
\* the existing v0.8.8-v0.8.17 reader: footer at the exact end, sections by the index
OldAppendRead(c) ==
    IF FooterOK(c, Len(c)) /\ LiveOK(c, c[Len(c)].live)
    THEN [res |-> "ok", vis |-> ItemsOf({e[2] : e \in c[Len(c)].live}), live |-> c[Len(c)].live]
    ELSE [res |-> "err", vis |-> {}, live |-> {}]
NewAppendRead(c) ==
    LET p == FooterPos(c) IN
    IF p > 0 /\ LiveOK(c, c[p].live)
    THEN [res |-> "ok", vis |-> ItemsOf({e[2] : e \in c[p].live}), live |-> c[p].live]
    ELSE [res |-> "err", vis |-> {}, live |-> {}]

(**************************** freelist: reading ***************************)
NewestHdr(h) ==
    LET ok == {s \in 1..2 : h[s].ok}
    IN IF ok = {} THEN 0 ELSE CHOOSE s \in ok : \A r \in ok : h[r].iter <= h[s].iter
FreeRead(b, h) ==
    LET s == NewestHdr(h) IN
    IF s > 0 /\ \A e \in h[s].map : b[e[1]] = e[2]
    THEN [res |-> "ok", vis |-> ItemsOf({e[2] : e \in h[s].map}), live |-> h[s].map]
    ELSE [res |-> "err", vis |-> {}, live |-> {}]

ContRead == IF Method = "append" THEN NewAppendRead(contC) ELSE FreeRead(blkC, hdrC)
LiveTabs(L) == {e[2] : e \in L}

(********************************* init ***********************************)
Init ==
    /\ alive = FALSE /\ phase = "run"
    /\ acked = {0} /\ mem = {} /\ wal = {} /\ walEx = FALSE /\ walNew = FALSE /\ walBase = 0
    /\ sideTabs = {} /\ dropped = {}
    /\ tabItems = [t \in Tab |-> IF t = 1 THEN {0} ELSE {}]
    /\ nextTab = 2
    \* a database written by v0.8.17 and closed: one table, footer at the end
    /\ contC = <<Sec(1), Foot({<<1, 1>>})>> /\ contD = contC
    /\ baseLive = {} /\ placed = {}
    /\ blkC = [b \in Blocks |-> IF b = 1 THEN 1 ELSE EmptyBlk] /\ blkD = blkC
    /\ hdrC = [s \in 1..2 |-> IF s = 1 THEN [iter |-> 1, map |-> {<<1, 1>>}, ok |-> TRUE] ELSE NoHdr]
    /\ hdrD = hdrC
    /\ pendFree = {}
    /\ faults = 0 /\ opens = 0
    /\ lastOpen = [who |-> "none", res |-> "none", vis |-> {}, need |-> {}]
    /\ clean = TRUE

(************************* new-version process ****************************)
\* Open: lsm.wal exists -> the sidecar is authoritative (D7) together with the
\* container footer chosen by R-A-OPEN; otherwise open the container in place and
\* create a fresh sidecar, durably, before the first commit (R-FENCE: its WAL
\* version is one v0.8.17 rejects; wal-overflow-format.md "Format activation").
\* R-A-OPEN: the sidecar records the container length L whose footer this open
\* used; an open that finds a valid footer at the exact end records that end
\* again (after R-A-REWRITE's rename the old L no longer names a footer).
Open ==
    /\ ~alive /\ opens < MaxOpens
    /\ opens' = opens + 1
    /\ LET r == ContRead
           vis == IF r.res = "ok" THEN r.vis \cup ItemsOf(sideTabs) \cup wal ELSE {}
       IN /\ lastOpen' = [who |-> "new", res |-> r.res, vis |-> vis, need |-> acked]
          /\ IF r.res = "ok"
             THEN /\ alive' = TRUE /\ phase' = "run"
                  /\ baseLive' = r.live
                  /\ mem' = wal \ ItemsOf(sideTabs \cup LiveTabs(r.live))
                  /\ IF walEx
                     THEN /\ walBase' = IF RBaseRerecord /\ FooterOK(contC, Len(contC)) THEN Len(contC) ELSE walBase
                          /\ UNCHANGED <<walEx, walNew, wal, sideTabs, dropped>>
                     ELSE /\ walEx' = TRUE /\ walNew' = RFence /\ wal' = {} /\ walBase' = Len(contC)
                          /\ sideTabs' = {} /\ dropped' = {}
             ELSE UNCHANGED <<alive, phase, baseLive, mem, walEx, walNew, walBase, wal, sideTabs, dropped>>
    /\ placed' = {} /\ clean' = FALSE
    /\ UNCHANGED <<acked, tabItems, nextTab, contC, contD, blkC, blkD, hdrC, hdrD, pendFree, faults>>

Write(i) ==
    /\ alive /\ phase = "run" /\ i \notin acked /\ i \notin wal
    /\ wal' = wal \cup {i} /\ mem' = mem \cup {i} /\ acked' = acked \cup {i}
    /\ UNCHANGED <<alive, phase, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab, contC, contD,
                   baseLive, placed, blkC, blkD, hdrC, hdrD, pendFree, faults, opens, lastOpen, clean>>

\* Flush: MemTable -> a synced SST in sidecar sst/, then checkpoint.meta (shipped
\* path, unchanged; one durable step here). Flush no longer converges.
Flush ==
    /\ alive /\ phase = "run" /\ mem # {} /\ nextTab <= MaxTab
    /\ tabItems' = [tabItems EXCEPT ![nextTab] = mem]
    /\ sideTabs' = sideTabs \cup {nextTab} /\ nextTab' = nextTab + 1 /\ mem' = {}
    /\ UNCHANGED <<alive, phase, acked, wal, walEx, walNew, walBase, dropped, contC, contD, baseLive, placed,
                   blkC, blkD, hdrC, hdrD, pendFree, faults, opens, lastOpen, clean>>

\* Compaction: merge two live tables into a new sidecar SST; checkpoint.meta records
\* the live set (RocksDB MANIFEST discipline). Superseded container tables are
\* recorded in `dropped`; in the freelist method their blocks become pending free.
Compact ==
    /\ alive /\ phase = "run" /\ nextTab <= MaxTab
    /\ LET live == (LiveTabs(baseLive) \ dropped) \cup sideTabs IN
       \E a, b \in live :
          /\ a # b
          /\ tabItems' = [tabItems EXCEPT ![nextTab] = tabItems[a] \cup tabItems[b]]
          /\ sideTabs' = (sideTabs \ {a, b}) \cup {nextTab}
          /\ dropped' = dropped \cup ({a, b} \cap LiveTabs(baseLive))
          /\ pendFree' = IF Method = "freelist"
                          THEN pendFree \cup {e[1] : e \in {x \in baseLive : x[2] \in {a, b}}}
                          ELSE pendFree
    /\ nextTab' = nextTab + 1
    /\ UNCHANGED <<alive, phase, acked, mem, wal, walEx, walNew, walBase, contC, contD, baseLive, placed,
                   blkC, blkD, hdrC, hdrD, faults, opens, lastOpen, clean>>

\* Close begins: flush what is left (only when the MemTable is empty here)
CloseBegin ==
    /\ alive /\ phase = "run" /\ mem = {}
    /\ phase' = "sec"
    /\ UNCHANGED <<alive, acked, mem, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab,
                   contC, contD, baseLive, placed, blkC, blkD, hdrC, hdrD, pendFree, faults, opens, lastOpen, clean>>

NewLive ==
    IF Method = "append"
    THEN {e \in baseLive : e[2] \notin dropped} \cup placed
    ELSE {e \in baseLive : e[2] \notin dropped} \cup placed

(*** append method ***)
\* R-A-APPEND: each sidecar table becomes a section appended at the end
AppSec ==
    /\ Method = "append" /\ alive /\ phase = "sec"
    /\ \E t \in sideTabs \ LiveTabs(placed) :
          /\ contC' = Append(contC, Sec(t))
          /\ placed' = placed \cup {<<Len(contC) + 1, t>>}
    /\ UNCHANGED <<alive, phase, acked, mem, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab,
                   contD, baseLive, blkC, blkD, hdrC, hdrD, pendFree, faults, opens, lastOpen, clean>>
\* R-A-SYNC1: sync the sections before the footer is written
AppSync1 ==
    /\ Method = "append" /\ alive /\ phase = "sec" /\ LiveTabs(placed) = sideTabs
    /\ contD' = IF RSyncBeforeFooter THEN contC ELSE contD
    /\ phase' = "foot"
    /\ UNCHANGED <<alive, acked, mem, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab,
                   contC, baseLive, placed, blkC, blkD, hdrC, hdrD, pendFree, faults, opens, lastOpen, clean>>
\* R-A-FOOT: Metadata + SectionIndex + FileFooter appended at the end (one record here)
AppFoot ==
    /\ Method = "append" /\ alive /\ phase = "foot"
    /\ contC' = Append(contC, Foot(NewLive))
    /\ phase' = "sync2"
    /\ UNCHANGED <<alive, acked, mem, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab,
                   contD, baseLive, placed, blkC, blkD, hdrC, hdrD, pendFree, faults, opens, lastOpen, clean>>

\* R-A-REWRITE: reclaim dead sections with the shipped full convergence (write
\* X.alopex.tmp with every live table, sync, rename, directory sync: D11,
\* storage::publication); the same as CouchDB compaction (.compact, rename) and
\* btree.c btree_compact. One durable step here, as shipped.
RECURSIVE SetToSeq(_)
SetToSeq(S) ==
    IF S = {} THEN <<>>
    ELSE LET m == CHOOSE x \in S : \A y \in S : x <= y IN <<m>> \o SetToSeq(S \ {m})
AppRewrite ==
    /\ Method = "append" /\ alive /\ phase = "sec" /\ placed = {}
    /\ LET q == SetToSeq((LiveTabs(baseLive) \ dropped) \cup sideTabs)
           n == Len(q)
           c == [j \in 1..n |-> Sec(q[j])] \o <<Foot({<<j, q[j]>> : j \in 1..n})>>
       IN contC' = c /\ contD' = c
    /\ phase' = "pruneWal"
    /\ UNCHANGED <<alive, acked, mem, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab,
                   baseLive, placed, blkC, blkD, hdrC, hdrD, pendFree, faults, opens, lastOpen, clean>>

(*** freelist method ***)
Mapped(m) == {e[1] : e \in m}
\* R-B-REUSE: a block is free unless a header a reader can pick maps it (the
\* newest in the page cache or on media), or it was freed since the last synced
\* header (DuckDB keeps such blocks in modified_blocks until WriteHeader's sync)
HdrMap(h) == IF NewestHdr(h) = 0 THEN {} ELSE h[NewestHdr(h)].map
Protected ==
    (Mapped(HdrMap(hdrC)) \cup Mapped(HdrMap(hdrD)))
        \ (IF RDeferredReuse THEN {} ELSE pendFree)
FreeBlocks == Blocks \ (Protected \cup Mapped(placed))
FlWrite ==
    /\ Method = "freelist" /\ alive /\ phase = "sec"
    /\ \E t \in sideTabs \ LiveTabs(placed), b \in FreeBlocks :
          /\ blkC' = [blkC EXCEPT ![b] = t]
          /\ placed' = placed \cup {<<b, t>>}
    /\ UNCHANGED <<alive, phase, acked, mem, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab,
                   contC, contD, baseLive, blkD, hdrC, hdrD, pendFree, faults, opens, lastOpen, clean>>
FlSync1 ==
    /\ Method = "freelist" /\ alive /\ phase = "sec" /\ LiveTabs(placed) = sideTabs
    /\ blkD' = IF RSyncBeforeFooter THEN blkC ELSE blkD
    /\ phase' = "foot"
    /\ UNCHANGED <<alive, acked, mem, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab,
                   contC, contD, baseLive, placed, blkC, hdrC, hdrD, pendFree, faults, opens, lastOpen, clean>>
\* R-B-HDR: the header goes to the slot that is not the newest
FlHdr ==
    /\ Method = "freelist" /\ alive /\ phase = "foot"
    /\ LET s == IF NewestHdr(hdrC) = 1 THEN 2 ELSE 1 IN
       hdrC' = [hdrC EXCEPT ![s] = [iter |-> hdrC[NewestHdr(hdrC)].iter + 1, map |-> NewLive, ok |-> TRUE]]
    /\ phase' = "sync2"
    /\ UNCHANGED <<alive, acked, mem, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab,
                   contC, contD, baseLive, placed, blkC, blkD, hdrD, pendFree, faults, opens, lastOpen, clean>>

\* sync of X.alopex after the footer/header; for freelist, pending blocks become free
Sync2 ==
    /\ alive /\ phase = "sync2"
    /\ contD' = contC /\ blkD' = blkC /\ hdrD' = hdrC
    /\ pendFree' = {}
    /\ phase' = "pruneWal"
    /\ UNCHANGED <<alive, acked, mem, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab,
                   contC, baseLive, placed, blkC, hdrC, faults, opens, lastOpen, clean>>

\* R-PRUNE: remove lsm.wal (then a directory sync, prune_sidecar), the commit
\* point after which X.alopex alone is authoritative (D8 order)
PruneWal ==
    /\ alive
    /\ \/ phase = "pruneWal"
       \/ (~RSyncBeforePrune /\ phase = "sync2")
    /\ walEx' = FALSE /\ walNew' = FALSE /\ walBase' = 0 /\ wal' = {}
    /\ phase' = "pruneRest"
    /\ UNCHANGED <<alive, acked, mem, sideTabs, dropped, tabItems, nextTab, contC, contD, baseLive,
                   placed, blkC, blkD, hdrC, hdrD, pendFree, faults, opens, lastOpen, clean>>
PruneRest ==
    /\ alive /\ phase = "pruneRest"
    /\ sideTabs' = {} /\ dropped' = {}
    /\ phase' = "done"
    /\ UNCHANGED <<alive, acked, mem, wal, walEx, walNew, walBase, tabItems, nextTab, contC, contD, baseLive,
                   placed, blkC, blkD, hdrC, hdrD, pendFree, faults, opens, lastOpen, clean>>
CloseEnd ==
    /\ alive /\ phase = "done"
    /\ alive' = FALSE /\ phase' = "run" /\ clean' = TRUE /\ placed' = {} /\ baseLive' = {}
    /\ UNCHANGED <<acked, mem, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab, contC, contD,
                   blkC, blkD, hdrC, hdrD, pendFree, faults, opens, lastOpen>>

(******************************** faults **********************************)
Kill ==
    /\ alive /\ faults < MaxFaults
    /\ alive' = FALSE /\ phase' = "run" /\ mem' = {} /\ placed' = {} /\ baseLive' = {}
    /\ pendFree' = {}
    /\ faults' = faults + 1
    /\ UNCHANGED <<acked, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab, contC, contD,
                   blkC, blkD, hdrC, hdrD, opens, lastOpen, clean>>

\* power loss: what was not synced may be kept, lost or torn (record/block grain)
PowerTail(d, c) ==
    {d \o [j \in 1..k |-> IF m[j] THEN c[Len(d) + j] ELSE Junk] :
        k \in 0..(Len(c) - Len(d)), m \in [1..(Len(c) - Len(d)) -> BOOLEAN]}
Power ==
    /\ Fault = "power" /\ faults < MaxFaults
    /\ alive' = FALSE /\ phase' = "run" /\ mem' = {} /\ placed' = {} /\ baseLive' = {}
    /\ pendFree' = {}
    /\ faults' = faults + 1
    /\ IF Method = "append"
       THEN /\ \E c \in PowerTail(contD, contC) : contC' = c /\ contD' = c
            /\ UNCHANGED <<blkC, blkD, hdrC, hdrD>>
       ELSE /\ \E nb \in [Blocks -> Tab \cup {EmptyBlk, JunkBlk}] :
                 /\ \A b \in Blocks : nb[b] \in {blkD[b], blkC[b], JunkBlk}
                 /\ \A b \in Blocks : blkD[b] = blkC[b] => nb[b] = blkD[b]
                 /\ blkC' = nb /\ blkD' = nb
            /\ \E nh \in [1..2 -> {hdrD[1], hdrD[2], hdrC[1], hdrC[2], NoHdr}] :
                 /\ \A s \in 1..2 : nh[s] \in {hdrD[s], hdrC[s], NoHdr}
                 /\ \A s \in 1..2 : hdrD[s] = hdrC[s] => nh[s] = hdrD[s]
                 /\ hdrC' = nh /\ hdrD' = nh
            /\ UNCHANGED <<contC, contD>>
    /\ UNCHANGED <<acked, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab, opens, lastOpen, clean>>

(************************* v0.8.17 opens the files *************************)
\* v0.8.17: lsm.wal present -> the sidecar alone is authoritative unless the WAL
\* version is rejected (wal.rs L278-L283); otherwise rehydrate the manifest tables
\* of the footer at the exact end. A freelist container has a FileVersion
\* v0.8.17 rejects (>= 0.3.0).
OldOpen ==
    /\ ~alive
    /\ lastOpen' =
         IF walEx
         THEN IF walNew THEN [who |-> "old", res |-> "fenced", vis |-> {}, need |-> acked]
              ELSE [who |-> "old", res |-> "ok", vis |-> ItemsOf(sideTabs) \cup wal, need |-> acked]
         ELSE IF Method = "freelist" THEN [who |-> "old", res |-> "fenced", vis |-> {}, need |-> acked]
              ELSE LET r == OldAppendRead(contC) IN [who |-> "old", res |-> r.res, vis |-> r.vis, need |-> acked]
    /\ UNCHANGED <<clean, alive, phase, acked, mem, wal, walEx, walNew, walBase, sideTabs, dropped, tabItems, nextTab,
                   contC, contD, baseLive, placed, blkC, blkD, hdrC, hdrD, pendFree, faults, opens>>

Next ==
    \/ Open \/ \E i \in Items : Write(i) \/ Flush \/ Compact \/ CloseBegin
    \/ AppSec \/ AppSync1 \/ AppFoot \/ AppRewrite \/ FlWrite \/ FlSync1 \/ FlHdr
    \/ Sync2 \/ PruneWal \/ PruneRest \/ CloseEnd
    \/ Kill \/ Power \/ OldOpen

Spec == Init /\ [][Next]_vars

(****************************** properties ********************************)
TypeOK ==
    /\ alive \in BOOLEAN
    /\ acked \subseteq Items \cup {0}
    /\ sideTabs \subseteq Tab

\* every open that succeeds shows every acknowledged item, for either version
AckedSurvive == lastOpen.res = "ok" => lastOpen.need \subseteq lastOpen.vis
\* a new-version open after any fault opens (never "err")
RecoverOpens == lastOpen.who = "new" => lastOpen.res # "err"
\* v0.8.17 never reads a damaged or partial state: it reads all of it or is fenced
OldNeverErr == lastOpen.who = "old" => lastOpen.res # "err"
\* after a completed close: no sidecar, and X.alopex alone holds every acknowledged item
SingleFileAtRest ==
    (clean /\ ~alive) =>
        /\ ~walEx /\ sideTabs = {}
        /\ LET r == ContRead IN r.res = "ok" /\ acked \subseteq r.vis
\* after a completed close the v0.8.8-v0.8.17 reader opens X.alopex (append only)
OldReadsAtRest ==
    (clean /\ ~alive /\ Method = "append") =>
        LET r == OldAppendRead(contC) IN r.res = "ok" /\ acked \subseteq r.vis
==========================================================================================
