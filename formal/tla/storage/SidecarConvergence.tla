------------------------------ MODULE SidecarConvergence ------------------------------
(***************************************************************************)
(* FM-STORAGE-003 r16: the v0.8.8 sidecar + convergence method            *)
(* (alopex docs/single-file-convergence.md) with the #920 changes of the  *)
(* design document alopex-db/docs design/storage-layer-boundaries-        *)
(* design.md r16:                                                          *)
(*                                                                         *)
(*  - reads stay in X.alopex after open (no rehydrate copy, D13(A)); the   *)
(*    sidecar X.alopex.d/ holds lsm.wal, sst/, checkpoint.meta and a       *)
(*    manifest that names the live tables;                                 *)
(*  - Flush: table file synced -> manifest -> checkpoint.meta -> WAL       *)
(*    reclaim (the shipped checkpoint order, lsm/mod.rs checkpoint_locked, *)
(*    with the manifest step of RocksDB flush / MinLogNumberToKeep);       *)
(*  - Compaction publishes its output by replacing the manifest;           *)
(*  - close appends the tables that are not yet in X.alopex, then          *)
(*    Metadata + SectionIndex, syncs, then the footer, syncs (CouchDB      *)
(*    commit_data, OpenBSD btree.c, LMDB mdb_txn_commit), and removes      *)
(*    lsm.wal (shipped D8 prune order).                                    *)
(*                                                                         *)
(* Rule names (R-...) are the design document's names, one to one.        *)
(* Data: writes are (key, timestamp, put|del); a reader shows, per key,   *)
(* the write with the largest timestamp, and nothing if it is a delete.    *)
(* A bulk-ingested table stores its rows with timestamp 0; its real        *)
(* timestamp lives in the WAL record (FileIngest) and in the manifest.     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Keys,           \* keys a session may write
    MaxTs,          \* last commit timestamp
    MaxTab,         \* table ids 1..MaxTab
    InitKind,       \* "x": X.alopex closed by v0.8.17; "v2": a v0.8.17 sidecar
                    \* (version-2 lsm.wal) left by a kill; "fresh": no X.alopex yet
    MaxKill,        \* process kills (page cache survives)
    MaxPower,       \* power losses (only synced bytes survive)
    MaxOpens,       \* bound on new-version opens
    MaxOld,         \* bound on v0.8.17 write sessions on a version-2 sidecar
    Ingest,         \* TRUE: bulk ingestion (FileIngest) is explored
    Compact,        \* TRUE: compaction in the sidecar is explored
    \* rule switches; TRUE in the safe configs, one switched off per unsafe config
    RFence,         \* R-FENCE: the new lsm.wal carries a version v0.8.17 rejects
    RFenceOrder,    \* R-FENCE: manifest first, lsm.wal published last
    RMigIgnoreMan,  \* R-MIG: with a version-2 lsm.wal any manifest is ignored
    RManifest,      \* R-MAN: the live set is the manifest, replaced in one step
    RFlushOrder,    \* R-FLUSH: manifest before checkpoint.meta
    RReclaimLast,   \* R-FLUSH: WAL reclaim after checkpoint.meta
    RLocByFooter,   \* R-A-APPEND: a table the chosen footer lists is in X.alopex
    RSync1,         \* R-A-SYNC1: "idx" = sync after Metadata+SectionIndex (r16),
                    \* "sec" = sync after the sections only (r15), "none"
    RBaseFallback,  \* R-A-OPEN: end footer, else the footer at the manifest's L
    ROpenSync,      \* R-A-OPEN: sync X.alopex before recording its end as L
    RRerecord,      \* R-A-OPEN: record the end as L when the end footer was used
    RSyncBeforePrune, \* R-PRUNE: lsm.wal is removed only after X.alopex is synced
    RWalFmtOld,     \* R-VER: the appended Metadata records wal_format_version 2
    RMaterialize    \* R-MAT: an appended ingested table carries its real timestamps

ASSUME InitKind \in {"x", "v2", "fresh"} /\ RSync1 \in {"idx", "sec", "none"}

Tab == 1..MaxTab
TS == 0..MaxTs
W(k, t, o) == [k |-> k, ts |-> t, op |-> o, tab |-> 0]       \* a write or a table row
Ref(k, t, tb) == [k |-> k, ts |-> t, op |-> "ing", tab |-> tb] \* a FileIngest WAL record

Sec(t, m) == [r |-> "sec", t |-> t, mat |-> m, live |-> {}, v |-> 0]
Idx(L) == [r |-> "idx", t |-> 0, mat |-> FALSE, live |-> L, v |-> 0]
Foot(L, v) == [r |-> "foot", t |-> 0, mat |-> FALSE, live |-> L, v |-> v]
Junk == [r |-> "junk", t |-> 0, mat |-> FALSE, live |-> {}, v |-> 0]
NoMan == [ex |-> FALSE, live |-> {}, inX |-> {}, L |-> 0]

VARIABLES
    alive, phase,   \* process up; "run","fence","rerec","mig", close phases
    opened,         \* commits accepted
    nextTs, nextTab,
    acked,          \* writes acknowledged to the client (timestamps are real)
    mem,            \* writes in the MemTable
    pre,            \* ingested tables committed but not yet in the manifest
    vlive,          \* tables of the in-memory version
    locX,           \* tables of vlive that are read from X.alopex
    baseFoot,       \* position of the footer the open chose (0: none)
    flushSeq, fT, fTs, \* the running Flush: remaining steps, table, timestamp
    cmp,            \* the running Compaction: [in, out] or none
    tabItems, tabIng, \* table contents; TRUE = ingested (rows stored with ts 0)
    sst,            \* sst/ files that exist (synced when created)
    man,            \* the manifest on disk
    ckpt,           \* checkpoint.meta
    wal, walVer,    \* lsm.wal records and its version ("none", "v2", "new")
    contC, contD,   \* X.alopex: page cache and media
    placed,         \* sections this close appended: {<<pos, t>>}
    kills, powers, opens, olds, recErr, clean

vars == <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot,
          flushSeq, fT, fTs, cmp, tabItems, tabIng, sst, man, ckpt, wal, walVer,
          contC, contD, placed, kills, powers, opens, olds, recErr, clean>>

----------------------------------------------------------------------------------------
(* reading *)
HasK(S, k) == \E w \in S : w.k = k
Top(S, k) == CHOOSE w \in S : w.k = k /\ \A u \in S : u.k = k => u.ts <= w.ts
View(S) == {<<k, Top(S, k).ts>> : k \in {x \in Keys : HasK(S, x) /\ Top(S, x).op = "put"}}
Expected == View(acked)
\* rows of a table as a reader sees them: with the real timestamp, or with 0
Rows(t, real) == IF tabIng[t] /\ ~real THEN {[w EXCEPT !.ts = 0] : w \in tabItems[t]} ELSE tabItems[t]
RowsOf(T) == UNION {Rows(t, TRUE) : t \in T}
MaxTsOf(S) == IF S = {} THEN 0 ELSE (CHOOSE w \in S : \A u \in S : u.ts <= w.ts).ts

Ids(L) == {e[2] : e \in L}
FooterOK(c, p) == p >= 1 /\ p <= Len(c) /\ c[p].r = "foot"
IdxOK(c, p) == p >= 2 /\ c[p - 1].r = "idx" /\ c[p - 1].live = c[p].live
LiveOK(c, L) == \A e \in L : e[1] <= Len(c) /\ c[e[1]].r = "sec" /\ c[e[1]].t = e[2]
\* a footer is usable if its index and every section it names are intact
\* (a valid footer that names damage is an error, never a reason to fall back: D4)
Usable(c, p) == FooterOK(c, p) /\ IdxOK(c, p) /\ LiveOK(c, c[p].live)
Unique(L) == \A e1, e2 \in L : e1[2] = e2[2] => e1 = e2
\* the reader at rest (no lsm.wal): the footer at the exact end
AtRest(c, oldReader) ==
    IF Len(c) = 0 THEN [res |-> "ok", vis |-> {}]
    ELSE IF Usable(c, Len(c)) /\ (oldReader => c[Len(c)].v <= 2)
    THEN [res |-> "ok",
          vis |-> View(UNION {Rows(e[2], c[e[1]].mat) : e \in c[Len(c)].live})]
    ELSE [res |-> "err", vis |-> {}]
\* R-A-OPEN: with lsm.wal, the footer at the end, else the one at the manifest's L
FooterPos(c) ==
    IF Usable(c, Len(c)) THEN Len(c)
    ELSE IF FooterOK(c, Len(c)) THEN 0                \* valid footer, damage: error
    ELSE IF RBaseFallback /\ man.L > 0 /\ Usable(c, man.L) THEN man.L
    ELSE 0
\* the v0.8.17 reader (read-only here): lsm.wal decides (the shipped one-line rule)
OldRead ==
    IF walVer = "none" THEN AtRest(contC, TRUE)
    ELSE IF walVer = "new" /\ RFence THEN [res |-> "err", vis |-> {}]
    ELSE [res |-> "ok",
          vis |-> View(UNION {Rows(t, FALSE) : t \in sst} \cup {w \in wal : w.ts > ckpt /\ w.op # "ing"})]

----------------------------------------------------------------------------------------
Init ==
    /\ alive = FALSE /\ phase = "run" /\ opened = FALSE
    /\ mem = {} /\ pre = {} /\ vlive = {} /\ locX = {} /\ baseFoot = 0
    /\ flushSeq = <<>> /\ fT = 0 /\ fTs = 0 /\ cmp = [in |-> {}, out |-> 0]
    /\ tabIng = [t \in Tab |-> FALSE]
    /\ placed = {} /\ kills = 0 /\ powers = 0 /\ opens = 0 /\ olds = 0
    /\ recErr = FALSE /\ clean = (InitKind # "v2")
    /\ IF InitKind = "fresh"
       THEN /\ nextTs = 1 /\ nextTab = 1 /\ acked = {}
            /\ tabItems = [t \in Tab |-> {}]
            /\ contC = <<>> /\ contD = <<>>
            /\ sst = {} /\ man = NoMan /\ ckpt = 0 /\ wal = {} /\ walVer = "none"
       ELSE /\ nextTs = 2 /\ nextTab = 2 /\ acked = {W(CHOOSE k \in Keys : TRUE, 1, "put")}
            /\ tabItems = [t \in Tab |-> IF t = 1 THEN acked ELSE {}]
            /\ contC = <<Sec(1, TRUE), Idx({<<1, 1>>}), Foot({<<1, 1>>}, 2)>> /\ contD = contC
            /\ man = NoMan /\ ckpt = 0 /\ wal = {}
            \* v0.8.17 rehydrated table 1 into sst/ (same file id) and was killed
            /\ sst = IF InitKind = "v2" THEN {1} ELSE {}
            /\ walVer = IF InitKind = "v2" THEN "v2" ELSE "none"

----------------------------------------------------------------------------------------
(* open *)
Fail == /\ recErr' = TRUE /\ opens' = opens + 1
        /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot,
                       flushSeq, fT, fTs, cmp, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                       contC, contD, placed, kills, powers, olds, clean>>
Replay == {w \in wal : w.ts > ckpt}
ResetProc == /\ flushSeq' = <<>> /\ fT' = 0 /\ fTs' = 0 /\ cmp' = [in |-> {}, out |-> 0]
             /\ placed' = {} /\ clean' = FALSE

\* no lsm.wal: open X.alopex in place (one-line rule), then R-FENCE
OpenNoWal ==
    /\ ~alive /\ ~recErr /\ opens < MaxOpens /\ walVer = "none"
    /\ LET r == AtRest(contC, FALSE) IN
       IF r.res = "err" THEN Fail
       ELSE /\ alive' = TRUE /\ phase' = "fence" /\ opened' = FALSE /\ opens' = opens + 1
            /\ vlive' = IF Len(contC) = 0 THEN {} ELSE Ids(contC[Len(contC)].live)
            /\ locX' = IF Len(contC) = 0 THEN {} ELSE Ids(contC[Len(contC)].live)
            /\ baseFoot' = Len(contC)
            /\ mem' = {} /\ pre' = {}
            /\ ResetProc
            /\ UNCHANGED <<nextTs, nextTab, acked, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                           contC, contD, kills, powers, olds, recErr>>
\* R-FENCE: manifest (live tables of X.alopex, L = its length) first, then a new
\* lsm.wal of a version v0.8.17 rejects (temp, sync, rename, directory sync)
FenceMan ==
    /\ alive /\ phase = "fence" /\ (RFenceOrder \/ walVer = "new")
    /\ ~(man.ex /\ man.live = vlive /\ man.inX = locX /\ man.L = Len(contC))
    /\ man' = [ex |-> TRUE, live |-> vlive, inX |-> locX, L |-> Len(contC)]
    /\ IF RFenceOrder THEN UNCHANGED <<phase, opened>> ELSE phase' = "run" /\ opened' = TRUE
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>
FenceWal ==
    /\ alive /\ phase = "fence" /\ walVer = "none"
    /\ (RFenceOrder => (man.ex /\ man.live = vlive /\ man.inX = locX /\ man.L = Len(contC)))
    /\ walVer' = "new" /\ wal' = {}
    /\ IF RFenceOrder THEN phase' = "run" /\ opened' = TRUE ELSE UNCHANGED <<phase, opened>>
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>

\* lsm.wal of the new version: R-A-OPEN, the manifest's set, WAL replay
OpenWal ==
    /\ ~alive /\ ~recErr /\ opens < MaxOpens /\ walVer = "new"
    /\ LET p == FooterPos(contC)
           F == IF p = 0 THEN {} ELSE contC[p].live
           noX == Len(contC) = 0 /\ man.L = 0
           set == IF RManifest THEN man.live ELSE Ids(F) \cup sst
           lx == IF RLocByFooter THEN Ids(F) \cap set ELSE man.inX \cap set
           rp == Replay
           ing == {w.tab : w \in {u \in rp : u.op = "ing"}}
           ok == /\ man.ex
                 /\ (p > 0 \/ noX)
                 /\ lx \subseteq Ids(F)
                 /\ (set \ lx) \subseteq sst
                 /\ ing \subseteq sst
       IN IF ~ok THEN Fail
          ELSE /\ alive' = TRUE /\ opens' = opens + 1
               /\ vlive' = set /\ locX' = lx /\ baseFoot' = p
               /\ mem' = {w \in rp : w.op # "ing"} /\ pre' = ing
               /\ IF RRerecord /\ p > 0 /\ p = Len(contC) /\ p # man.L
                  THEN phase' = "rerec" /\ opened' = FALSE
                  ELSE phase' = "run" /\ opened' = TRUE
               /\ ResetProc
               /\ UNCHANGED <<nextTs, nextTab, acked, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                              contC, contD, kills, powers, olds, recErr>>
\* R-A-OPEN: before the end becomes the base, sync X.alopex (SQLite wal.c syncs the
\* WAL before a checkpoint copies what it read), then record L = end in the manifest
Rerecord ==
    /\ alive /\ phase = "rerec"
    /\ contD' = IF ROpenSync THEN contC ELSE contD
    /\ man' = [man EXCEPT !.L = baseFoot, !.inX = locX]
    /\ phase' = "run" /\ opened' = TRUE
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, placed, kills, powers, opens, olds, recErr, clean>>

\* lsm.wal of version 2 (a v0.8.17 sidecar): the shipped recovery (sst/ listing
\* and WAL replay), then R-MIG: Flush, manifest, new lsm.wal by rename
OpenV2 ==
    /\ ~alive /\ ~recErr /\ opens < MaxOpens /\ walVer = "v2"
    /\ LET set == IF ~RMigIgnoreMan /\ man.ex THEN man.live ELSE sst
       IN /\ alive' = TRUE /\ opens' = opens + 1 /\ phase' = "mig" /\ opened' = FALSE
          /\ vlive' = set /\ locX' = {} /\ baseFoot' = 0
          /\ mem' = Replay /\ pre' = {}
          /\ ResetProc
          /\ UNCHANGED <<nextTs, nextTab, acked, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                         contC, contD, kills, powers, olds, recErr>>
MigMan ==
    /\ alive /\ phase = "mig" /\ mem = {} /\ flushSeq = <<>> /\ ~(man.ex /\ man.live = vlive /\ man.L = Len(contC))
    /\ man' = [ex |-> TRUE, live |-> vlive, inX |-> {}, L |-> Len(contC)]
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>
MigWal ==
    /\ alive /\ phase = "mig" /\ mem = {} /\ flushSeq = <<>> /\ man.ex /\ man.live = vlive /\ man.L = Len(contC)
    /\ walVer' = "new" /\ wal' = {}
    /\ phase' = "run" /\ opened' = TRUE
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>

\* v0.8.17 opens a version-2 sidecar, commits one write, checkpoints (table
\* synced, checkpoint.meta, WAL reclaim) and is killed: the shipped behavior
OldSession ==
    /\ ~alive /\ ~recErr /\ walVer = "v2" /\ olds < MaxOld /\ nextTs <= MaxTs /\ nextTab <= MaxTab
    /\ \E k \in Keys, o \in {"put", "del"} :
         LET w == W(k, nextTs, o) IN
         /\ acked' = acked \cup {w}
         /\ tabItems' = [tabItems EXCEPT ![nextTab] = {u \in wal : u.ts > ckpt /\ u.op # "ing"} \cup {w}]
    /\ sst' = sst \cup {nextTab} /\ ckpt' = nextTs /\ wal' = {}
    /\ nextTs' = nextTs + 1 /\ nextTab' = nextTab + 1 /\ olds' = olds + 1
    /\ UNCHANGED <<alive, phase, opened, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp, tabIng,
                   man, walVer, contC, contD, placed, kills, powers, opens, recErr, clean>>

----------------------------------------------------------------------------------------
(* running *)
Idle == alive /\ opened /\ phase = "run" /\ flushSeq = <<>> /\ cmp.out = 0
Write ==
    /\ Idle /\ nextTs <= MaxTs
    /\ \E k \in Keys, o \in {"put", "del"} :
         LET w == W(k, nextTs, o) IN
         /\ wal' = wal \cup {w} /\ acked' = acked \cup {w} /\ mem' = mem \cup {w}
    /\ nextTs' = nextTs + 1
    /\ UNCHANGED <<alive, phase, opened, nextTab, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>
\* bulk ingestion: the table is synced first, then the commit record (FileIngest)
\* is written and synced; the rows are stored with timestamp 0
IngestCommit ==
    /\ Ingest /\ Idle /\ nextTs <= MaxTs /\ nextTab <= MaxTab
    /\ \E k \in Keys :
         /\ tabItems' = [tabItems EXCEPT ![nextTab] = {W(k, nextTs, "put")}]
         /\ acked' = acked \cup {W(k, nextTs, "put")}
         /\ wal' = wal \cup {Ref(k, nextTs, nextTab)}
    /\ tabIng' = [tabIng EXCEPT ![nextTab] = TRUE]
    /\ sst' = sst \cup {nextTab} /\ pre' = pre \cup {nextTab}
    /\ nextTs' = nextTs + 1 /\ nextTab' = nextTab + 1
    /\ UNCHANGED <<alive, phase, opened, mem, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   man, ckpt, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>

\* R-FLUSH: table synced -> manifest -> checkpoint.meta -> WAL reclaim
FlushSteps ==
    IF ~RReclaimLast THEN <<"reclaim", "man", "ckpt">>
    ELSE IF RFlushOrder THEN <<"man", "ckpt", "reclaim">> ELSE <<"ckpt", "man", "reclaim">>
FlushStart ==
    /\ alive /\ opened /\ phase \in {"run", "close"} /\ flushSeq = <<>> /\ cmp.out = 0
    /\ (mem # {} \/ pre # {}) /\ (mem # {} => nextTab <= MaxTab)
    /\ IF mem # {}
       THEN /\ tabItems' = [tabItems EXCEPT ![nextTab] = mem] /\ sst' = sst \cup {nextTab}
            /\ fT' = nextTab /\ nextTab' = nextTab + 1
       ELSE UNCHANGED <<tabItems, sst, fT, nextTab>>
    /\ fTs' = nextTs - 1 /\ flushSeq' = FlushSteps
    /\ UNCHANGED <<alive, phase, opened, nextTs, acked, mem, pre, vlive, locX, baseFoot, cmp, tabIng,
                   man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>
\* the v2 migration flushes the replayed writes the same way
MigFlushStart ==
    /\ alive /\ phase = "mig" /\ flushSeq = <<>> /\ mem # {} /\ nextTab <= MaxTab
    /\ tabItems' = [tabItems EXCEPT ![nextTab] = mem] /\ sst' = sst \cup {nextTab}
    /\ fT' = nextTab /\ nextTab' = nextTab + 1
    /\ fTs' = nextTs - 1 /\ flushSeq' = FlushSteps
    /\ UNCHANGED <<alive, phase, opened, nextTs, acked, mem, pre, vlive, locX, baseFoot, cmp, tabIng,
                   man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>
NewT == IF fT = 0 THEN {} ELSE {fT}
FlushMan ==
    /\ alive /\ flushSeq # <<>> /\ Head(flushSeq) = "man"
    /\ vlive' = vlive \cup NewT \cup pre
    /\ man' = IF RManifest /\ phase # "mig" THEN [man EXCEPT !.live = vlive \cup NewT \cup pre] ELSE man
    /\ mem' = {} /\ pre' = {} /\ flushSeq' = Tail(flushSeq) /\ fT' = IF Len(flushSeq) = 1 THEN 0 ELSE fT
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, locX, baseFoot, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>
FlushCkpt ==
    /\ alive /\ flushSeq # <<>> /\ Head(flushSeq) = "ckpt"
    /\ ckpt' = fTs /\ flushSeq' = Tail(flushSeq) /\ fT' = IF Len(flushSeq) = 1 THEN 0 ELSE fT
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, fTs, cmp,
                   tabItems, tabIng, sst, man, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>
FlushReclaim ==
    /\ alive /\ flushSeq # <<>> /\ Head(flushSeq) = "reclaim"
    /\ wal' = {w \in wal : w.ts > fTs}
    /\ flushSeq' = Tail(flushSeq) /\ fT' = IF Len(flushSeq) = 1 THEN 0 ELSE fT
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>

\* Compaction of two tables (R-MAN: output synced, then the manifest replaced;
\* without R-MAN the set is the sst/ listing and inputs are deleted one by one).
\* A delete is dropped only if no other source can hold an older write of its key.
Merge(a, b, others) ==
    LET S == RowsOf({a, b}) IN
    {Top(S, k) : k \in {x \in Keys : HasK(S, x) /\ (Top(S, x).op = "put" \/ HasK(others, x))}}
CompactStart ==
    /\ Compact /\ Idle /\ nextTab <= MaxTab
    /\ \E a, b \in vlive :
         /\ a < b /\ ~tabIng[a] /\ ~tabIng[b]
         /\ (~RManifest => {a, b} \subseteq sst \ locX)
         /\ tabItems' = [tabItems EXCEPT ![nextTab] = Merge(a, b, RowsOf(vlive \ {a, b}) \cup RowsOf(pre) \cup mem)]
         /\ cmp' = [in |-> {a, b}, out |-> nextTab]
    /\ sst' = sst \cup {nextTab} /\ nextTab' = nextTab + 1
    /\ UNCHANGED <<alive, phase, opened, nextTs, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs,
                   tabIng, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>
CompactPublish ==
    /\ alive /\ cmp.out # 0
    /\ vlive' = (vlive \ cmp.in) \cup {cmp.out} /\ locX' = locX \ cmp.in
    /\ IF RManifest
       THEN /\ man' = [man EXCEPT !.live = (man.live \ cmp.in) \cup {cmp.out}]
            /\ sst' = sst \ cmp.in /\ cmp' = [in |-> {}, out |-> 0]
       ELSE \* the listing is the set: delete one input; the next step deletes the other
            /\ \E i \in cmp.in : sst' = sst \ {i} /\ cmp' = [in |-> cmp.in \ {i}, out |-> IF cmp.in = {i} THEN 0 ELSE cmp.out]
            /\ UNCHANGED man
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, baseFoot, flushSeq, fT, fTs,
                   tabItems, tabIng, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>

----------------------------------------------------------------------------------------
(* close *)
CloseBegin ==
    /\ Idle
    /\ phase' = "close"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>
Flushed == alive /\ phase = "close" /\ mem = {} /\ pre = {} /\ flushSeq = <<>>
\* R-A-APPEND: append, at the current end, every live table that is not in X.alopex
AppSec ==
    /\ (Flushed \/ (alive /\ phase = "sec")) /\ baseFoot > 0
    /\ \E t \in vlive \ (locX \cup Ids(placed)) :
          /\ contC' = Append(contC, Sec(t, RMaterialize \/ ~tabIng[t]))
          /\ placed' = placed \cup {<<Len(contC) + 1, t>>}
    /\ phase' = "sec"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contD, kills, powers, opens, olds, recErr, clean>>
NewLive == {e \in (IF baseFoot = 0 THEN {} ELSE contC[baseFoot].live) : e[2] \in vlive /\ (RLocByFooter => e[2] \in locX)} \cup placed
AppSync1 ==
    /\ (Flushed \/ (alive /\ phase = "sec")) /\ baseFoot > 0 /\ vlive \subseteq (locX \cup Ids(placed))
    /\ contD' = IF RSync1 = "sec" THEN contC ELSE contD
    /\ phase' = "idx"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, placed, kills, powers, opens, olds, recErr, clean>>
\* R-A-FOOT: Metadata + SectionIndex, then (R-A-SYNC1) sync, then the footer
AppIdx ==
    /\ alive /\ phase = "idx"
    /\ contC' = Append(contC, Idx(NewLive))
    /\ phase' = "idxsync"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contD, placed, kills, powers, opens, olds, recErr, clean>>
AppIdxSync ==
    /\ alive /\ phase = "idxsync"
    /\ contD' = IF RSync1 = "idx" THEN contC ELSE contD
    /\ phase' = "foot"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, placed, kills, powers, opens, olds, recErr, clean>>
AppFoot ==
    /\ alive /\ phase = "foot"
    /\ contC' = Append(contC, Foot(contC[Len(contC)].live, IF RWalFmtOld THEN 2 ELSE 3))
    /\ phase' = "sync2"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contD, placed, kills, powers, opens, olds, recErr, clean>>
Sync2 ==
    /\ alive /\ phase = "sync2"
    /\ contD' = IF RSyncBeforePrune THEN contC ELSE contD
    /\ phase' = "pruneWal"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, placed, kills, powers, opens, olds, recErr, clean>>
\* R-A-REWRITE: the shipped full convergence (temp, sync, rename, directory sync)
RECURSIVE SetToSeq(_)
SetToSeq(S) ==
    IF S = {} THEN <<>>
    ELSE LET m == CHOOSE x \in S : \A y \in S : x <= y IN <<m>> \o SetToSeq(S \ {m})
AppRewrite ==
    /\ Flushed /\ vlive # {}
    /\ LET q == SetToSeq(vlive)
           n == Len(q)
           L == {<<j, q[j]>> : j \in 1..n}
           c == [j \in 1..n |-> Sec(q[j], RMaterialize \/ ~tabIng[q[j]])] \o <<Idx(L), Foot(L, IF RWalFmtOld THEN 2 ELSE 3)>>
       IN contC' = c /\ contD' = c
    /\ phase' = "pruneWal"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, placed, kills, powers, opens, olds, recErr, clean>>
\* R-PRUNE: lsm.wal removed (the commit point of the close), then the rest (D8)
PruneWal ==
    /\ alive /\ phase = "pruneWal"
    /\ walVer' = "none" /\ wal' = {}
    /\ phase' = "pruneRest"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, contC, contD, placed, kills, powers, opens, olds, recErr, clean>>
PruneRest ==
    /\ alive /\ phase = "pruneRest"
    /\ sst' = {} /\ man' = NoMan /\ ckpt' = 0
    /\ alive' = FALSE /\ opened' = FALSE /\ phase' = "run" /\ clean' = TRUE
    /\ mem' = {} /\ pre' = {} /\ vlive' = {} /\ locX' = {} /\ placed' = {}
    /\ UNCHANGED <<nextTs, nextTab, acked, baseFoot, flushSeq, fT, fTs, cmp, tabItems, tabIng,
                   wal, walVer, contC, contD, kills, powers, opens, olds, recErr>>

----------------------------------------------------------------------------------------
(* faults: separate budgets for kills and power losses *)
Down == /\ alive' = FALSE /\ opened' = FALSE /\ phase' = "run"
        /\ mem' = {} /\ pre' = {} /\ vlive' = {} /\ locX' = {} /\ placed' = {}
        /\ flushSeq' = <<>> /\ fT' = 0 /\ cmp' = [in |-> {}, out |-> 0] /\ clean' = FALSE
Kill ==
    /\ alive /\ kills < MaxKill
    /\ Down /\ kills' = kills + 1
    /\ UNCHANGED <<nextTs, nextTab, acked, baseFoot, fTs, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                   contC, contD, powers, opens, olds, recErr>>
\* power loss: of the unsynced tail of X.alopex, a prefix of records survives and
\* any of them may be torn; WAL, manifest, checkpoint.meta and table files are
\* written with sync (and rename + directory sync) before they are relied on
PowerTail(d, c) ==
    {d \o [j \in 1..k |-> IF m[j] THEN c[Len(d) + j] ELSE Junk] :
        k \in 0..(Len(c) - Len(d)), m \in [1..(Len(c) - Len(d)) -> BOOLEAN]}
Power ==
    /\ powers < MaxPower /\ (alive \/ contC # contD)
    /\ Down /\ powers' = powers + 1
    /\ \E c \in PowerTail(contD, contC) : contC' = c /\ contD' = c
    /\ UNCHANGED <<nextTs, nextTab, acked, baseFoot, fTs, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                   kills, opens, olds, recErr>>

Next ==
    \/ OpenNoWal \/ FenceMan \/ FenceWal \/ OpenWal \/ Rerecord \/ OpenV2 \/ MigFlushStart \/ MigMan \/ MigWal
    \/ OldSession \/ Write \/ IngestCommit \/ FlushStart \/ FlushMan \/ FlushCkpt \/ FlushReclaim
    \/ CompactStart \/ CompactPublish
    \/ CloseBegin \/ AppSec \/ AppSync1 \/ AppIdx \/ AppIdxSync \/ AppFoot \/ Sync2 \/ AppRewrite
    \/ PruneWal \/ PruneRest \/ Kill \/ Power

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------------------
(* properties *)
\* every acknowledged write is what the running process shows (after any open)
AckedSurvive == alive => View(RowsOf(vlive) \cup RowsOf(pre) \cup mem) = Expected
\* an open never fails (no media damage is injected)
RecoverOpens == ~recErr
\* v0.8.17 either refuses or shows exactly the acknowledged writes; it never shows other data
OldNeverWrong == ~alive => (OldRead.res = "err" \/ OldRead.vis = Expected)
\* without lsm.wal, the new version reads X.alopex alone and shows the acknowledged writes
NewReadsAtRest == (~alive /\ walVer = "none") => (AtRest(contC, FALSE).res = "ok" /\ AtRest(contC, FALSE).vis = Expected)
TypeOK == /\ walVer \in {"none", "v2", "new"} /\ nextTs \in 1..(MaxTs + 1) /\ nextTab \in 1..(MaxTab + 1)
          /\ vlive \subseteq Tab /\ sst \subseteq Tab /\ ckpt \in TS
\* after a clean close, only X.alopex is left
SingleFileAtRest == (clean /\ ~alive) => (walVer = "none" /\ sst = {} /\ ~man.ex)
\* after a clean close, v0.8.17 reads X.alopex and shows the acknowledged writes
OldReadsAtRest == (clean /\ ~alive) => (OldRead.res = "ok" /\ OldRead.vis = Expected)
\* the footer at the end of X.alopex names each table at most once
UniqueRest == FooterOK(contC, Len(contC)) => Unique(contC[Len(contC)].live)
=========================================================================================
