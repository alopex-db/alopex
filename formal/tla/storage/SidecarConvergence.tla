------------------------------ MODULE SidecarConvergence ------------------------------
(***************************************************************************)
(* FM-STORAGE-003 r17: the v0.8.8 sidecar + convergence method            *)
(* (alopex docs/single-file-convergence.md) with the #920 changes of the  *)
(* design document alopex-db/docs design/storage-layer-boundaries-        *)
(* design.md r17:                                                          *)
(*                                                                         *)
(*  - reads stay in X.alopex after open (no rehydrate copy, D13(A)); the   *)
(*    sidecar X.alopex.d/ holds lsm.wal, sst/, checkpoint.meta and a       *)
(*    manifest that names the live tables;                                 *)
(*  - Flush: table file synced -> manifest -> checkpoint.meta -> WAL       *)
(*    reclaim (the shipped checkpoint order, lsm/mod.rs checkpoint_locked, *)
(*    with the manifest step of RocksDB flush / MinLogNumberToKeep);       *)
(*  - Compaction publishes its output by replacing the manifest and        *)
(*    deletes its inputs once that name is durable (R-PUB);                *)
(*  - close appends the tables that are not yet in X.alopex, then          *)
(*    Metadata + SectionIndex, syncs, then the footer, syncs (CouchDB      *)
(*    commit_data, OpenBSD btree.c, LMDB mdb_txn_commit); close succeeds   *)
(*    there; lsm.wal is removed, the parent directory synced, then the     *)
(*    rest (shipped D8 prune order and prune_sidecar);                     *)
(*  - r17: each published name has a cache value and a media value; a     *)
(*    rename or unlink is durable after its directory sync (SyncDir);      *)
(*    open makes the names it observed durable (R-PUB, RocksDB             *)
(*    LogAndApplyForRecovery); a failing sync stops the writer (ErrStop,   *)
(*    shipped poison); open removes its own X.alopex.tmp (R-STAGE).        *)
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
    RMaterialize,   \* R-MAT: an appended ingested table carries its real timestamps
    MaxErr,         \* I/O errors at a sync (the writer stops: shipped poison)
    ROpenDirSync,   \* R-PUB: open makes the names it observed durable before commits
    RKeepInputs,    \* R-PUB: compaction inputs are deleted only after the manifest is durable
    RPruneOrder,    \* R-PRUNE: the rest of the sidecar goes only after the lsm.wal unlink is durable
    RStage          \* R-STAGE: open removes its own X.alopex.tmp left by an interrupted rewrite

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
    kills, powers, opens, olds, recErr, clean,
    \* names: the cache value above is what the same OS shows; these are what
    \* the media holds (a rename or unlink is durable after its directory sync)
    manD, ckptD, walVerD, walD, walGen, walGenD,
    pend,           \* names this process published whose directory sync is pending
    xNameD, xPrevC, xPrevD, \* X.alopex name durable; the old inode while it is not
    tmp,            \* X.alopex.tmp exists
    errs

vars == <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot,
          flushSeq, fT, fTs, cmp, tabItems, tabIng, sst, man, ckpt, wal, walVer,
          contC, contD, placed, kills, powers, opens, olds, recErr, clean,
          manD, ckptD, walVerD, walD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, errs>>
nameVars == <<manD, ckptD, walVerD, walD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, errs>>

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
    /\ manD = man /\ ckptD = ckpt /\ walVerD = walVer /\ walD = wal /\ walGen = 0 /\ walGenD = 0
    /\ pend = {} /\ xNameD = TRUE /\ xPrevC = <<>> /\ xPrevD = <<>> /\ tmp = FALSE /\ errs = 0

\* every step of a process waits for the directory sync of what it published
\* (the shipped replace_file returns only after sync_dir) and stops after an error
Calm == pend = {} /\ phase # "stop"
\* the WAL file the media name points to is the one the cache name points to
WalSame == walGenD = walGen
OpenNames == IF ROpenDirSync THEN {"man", "ckpt", "wal", "x"} ELSE {}

----------------------------------------------------------------------------------------
(* open *)
Fail == /\ recErr' = TRUE /\ opens' = opens + 1
        /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot,
                       flushSeq, fT, fTs, cmp, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                       contC, contD, placed, kills, powers, olds, clean, nameVars>>
Replay == {w \in wal : w.ts > ckpt}
ResetProc == /\ flushSeq' = <<>> /\ fT' = 0 /\ fTs' = 0 /\ cmp' = [in |-> {}, out |-> 0]
             /\ placed' = {} /\ clean' = FALSE
\* R-PUB: the names this open observed are made durable before it accepts
\* commits (RocksDB DB::Open re-records the recovered state, LogAndApplyForRecovery);
\* R-STAGE: its own staging file from an interrupted rewrite is removed
OpenNameStep ==
    /\ pend' = OpenNames
    /\ tmp' = IF RStage THEN FALSE ELSE tmp
    /\ UNCHANGED <<manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, errs>>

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
            /\ ResetProc /\ OpenNameStep
            /\ UNCHANGED <<nextTs, nextTab, acked, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                           contC, contD, kills, powers, olds, recErr>>
\* R-FENCE: manifest (live tables of X.alopex, L = its length) first, then a new
\* lsm.wal of a version v0.8.17 rejects (temp, sync, rename, directory sync)
FenceMan ==
    /\ alive /\ Calm /\ phase = "fence" /\ (RFenceOrder \/ walVer = "new")
    /\ ~(man.ex /\ man.live = vlive /\ man.inX = locX /\ man.L = Len(contC))
    /\ man' = [ex |-> TRUE, live |-> vlive, inX |-> locX, L |-> Len(contC)]
    /\ pend' = {"man"}
    /\ IF RFenceOrder THEN UNCHANGED <<phase, opened>> ELSE phase' = "run" /\ opened' = TRUE
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>
FenceWal ==
    /\ alive /\ Calm /\ phase = "fence" /\ walVer = "none"
    /\ (RFenceOrder => (man.ex /\ man.live = vlive /\ man.inX = locX /\ man.L = Len(contC)))
    /\ walVer' = "new" /\ wal' = {} /\ walGen' = walGen + 1 /\ pend' = {"wal"}
    /\ IF RFenceOrder THEN phase' = "run" /\ opened' = TRUE ELSE UNCHANGED <<phase, opened>>
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>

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
               /\ ResetProc /\ OpenNameStep
               /\ UNCHANGED <<nextTs, nextTab, acked, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                              contC, contD, kills, powers, olds, recErr>>
\* R-A-OPEN: before the end becomes the base, sync X.alopex (SQLite wal.c syncs the
\* WAL before a checkpoint copies what it read), then record L = end in the manifest
Rerecord ==
    /\ alive /\ Calm /\ phase = "rerec"
    /\ contD' = IF ROpenSync THEN contC ELSE contD
    /\ man' = [man EXCEPT !.L = baseFoot, !.inX = locX]
    /\ pend' = {"man"}
    /\ phase' = "run" /\ opened' = TRUE
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>

\* lsm.wal of version 2 (a v0.8.17 sidecar): the shipped recovery (sst/ listing
\* and WAL replay), then R-MIG: Flush, manifest, new lsm.wal by rename
OpenV2 ==
    /\ ~alive /\ ~recErr /\ opens < MaxOpens /\ walVer = "v2"
    /\ LET set == IF ~RMigIgnoreMan /\ man.ex THEN man.live ELSE sst
       IN /\ alive' = TRUE /\ opens' = opens + 1 /\ phase' = "mig" /\ opened' = FALSE
          /\ vlive' = set /\ locX' = {} /\ baseFoot' = 0
          /\ mem' = Replay /\ pre' = {}
          /\ ResetProc /\ OpenNameStep
          /\ UNCHANGED <<nextTs, nextTab, acked, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                         contC, contD, kills, powers, olds, recErr>>
MigMan ==
    /\ alive /\ Calm /\ phase = "mig" /\ mem = {} /\ flushSeq = <<>> /\ ~(man.ex /\ man.live = vlive /\ man.L = Len(contC))
    /\ man' = [ex |-> TRUE, live |-> vlive, inX |-> {}, L |-> Len(contC)]
    /\ pend' = {"man"}
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>
MigWal ==
    /\ alive /\ Calm /\ phase = "mig" /\ mem = {} /\ flushSeq = <<>> /\ man.ex /\ man.live = vlive /\ man.L = Len(contC)
    /\ walVer' = "new" /\ wal' = {} /\ walGen' = walGen + 1 /\ pend' = {"wal"}
    /\ phase' = "run" /\ opened' = TRUE
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>

\* v0.8.17 opens a version-2 sidecar, commits one write, checkpoints (table
\* synced, checkpoint.meta, WAL reclaim) and is killed: the shipped behavior,
\* each name made durable before the next step
OldSession ==
    /\ ~alive /\ ~recErr /\ walVer = "v2" /\ olds < MaxOld /\ nextTs <= MaxTs /\ nextTab <= MaxTab
    /\ \E k \in Keys, o \in {"put", "del"} :
         LET w == W(k, nextTs, o) IN
         /\ acked' = acked \cup {w}
         /\ tabItems' = [tabItems EXCEPT ![nextTab] = {u \in wal : u.ts > ckpt /\ u.op # "ing"} \cup {w}]
    /\ sst' = sst \cup {nextTab} /\ ckpt' = nextTs /\ wal' = {}
    /\ ckptD' = nextTs /\ walD' = IF WalSame THEN {} ELSE walD
    /\ nextTs' = nextTs + 1 /\ nextTab' = nextTab + 1 /\ olds' = olds + 1
    /\ UNCHANGED <<alive, phase, opened, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp, tabIng,
                   man, walVer, contC, contD, placed, kills, powers, opens, recErr, clean,
                   manD, walVerD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, errs>>

----------------------------------------------------------------------------------------
(* running *)
Idle == alive /\ opened /\ Calm /\ phase = "run" /\ flushSeq = <<>> /\ cmp = [in |-> {}, out |-> 0]
Write ==
    /\ Idle /\ nextTs <= MaxTs
    /\ \E k \in Keys, o \in {"put", "del"} :
         LET w == W(k, nextTs, o) IN
         /\ wal' = wal \cup {w} /\ acked' = acked \cup {w} /\ mem' = mem \cup {w}
         /\ walD' = IF WalSame THEN wal \cup {w} ELSE walD
    /\ nextTs' = nextTs + 1
    /\ UNCHANGED <<alive, phase, opened, nextTab, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, errs>>
\* bulk ingestion: the table is synced first, then the commit record (FileIngest)
\* is written and synced; the rows are stored with timestamp 0
IngestCommit ==
    /\ Ingest /\ Idle /\ nextTs <= MaxTs /\ nextTab <= MaxTab
    /\ \E k \in Keys :
         /\ tabItems' = [tabItems EXCEPT ![nextTab] = {W(k, nextTs, "put")}]
         /\ acked' = acked \cup {W(k, nextTs, "put")}
         /\ wal' = wal \cup {Ref(k, nextTs, nextTab)}
         /\ walD' = IF WalSame THEN wal \cup {Ref(k, nextTs, nextTab)} ELSE walD
    /\ tabIng' = [tabIng EXCEPT ![nextTab] = TRUE]
    /\ sst' = sst \cup {nextTab} /\ pre' = pre \cup {nextTab}
    /\ nextTs' = nextTs + 1 /\ nextTab' = nextTab + 1
    /\ UNCHANGED <<alive, phase, opened, mem, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   man, ckpt, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, errs>>

\* R-FLUSH: table synced -> manifest -> checkpoint.meta -> WAL reclaim
FlushSteps ==
    IF ~RReclaimLast THEN <<"reclaim", "man", "ckpt">>
    ELSE IF RFlushOrder THEN <<"man", "ckpt", "reclaim">> ELSE <<"ckpt", "man", "reclaim">>
FlushStart ==
    /\ alive /\ opened /\ Calm /\ phase \in {"run", "close"} /\ flushSeq = <<>> /\ cmp = [in |-> {}, out |-> 0]
    /\ (mem # {} \/ pre # {}) /\ (mem # {} => nextTab <= MaxTab)
    /\ IF mem # {}
       THEN /\ tabItems' = [tabItems EXCEPT ![nextTab] = mem] /\ sst' = sst \cup {nextTab}
            /\ fT' = nextTab /\ nextTab' = nextTab + 1
       ELSE UNCHANGED <<tabItems, sst, fT, nextTab>>
    /\ fTs' = nextTs - 1 /\ flushSeq' = FlushSteps
    /\ UNCHANGED <<alive, phase, opened, nextTs, acked, mem, pre, vlive, locX, baseFoot, cmp, tabIng,
                   man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars>>
\* the v2 migration flushes the replayed writes the same way
MigFlushStart ==
    /\ alive /\ Calm /\ phase = "mig" /\ flushSeq = <<>> /\ mem # {} /\ nextTab <= MaxTab
    /\ tabItems' = [tabItems EXCEPT ![nextTab] = mem] /\ sst' = sst \cup {nextTab}
    /\ fT' = nextTab /\ nextTab' = nextTab + 1
    /\ fTs' = nextTs - 1 /\ flushSeq' = FlushSteps
    /\ UNCHANGED <<alive, phase, opened, nextTs, acked, mem, pre, vlive, locX, baseFoot, cmp, tabIng,
                   man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars>>
NewT == IF fT = 0 THEN {} ELSE {fT}
FlushMan ==
    /\ alive /\ Calm /\ flushSeq # <<>> /\ Head(flushSeq) = "man"
    /\ vlive' = vlive \cup NewT \cup pre
    /\ man' = IF RManifest /\ phase # "mig" THEN [man EXCEPT !.live = vlive \cup NewT \cup pre] ELSE man
    /\ pend' = IF RManifest /\ phase # "mig" THEN {"man"} ELSE {}
    /\ mem' = {} /\ pre' = {} /\ flushSeq' = Tail(flushSeq) /\ fT' = IF Len(flushSeq) = 1 THEN 0 ELSE fT
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, locX, baseFoot, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>
FlushCkpt ==
    /\ alive /\ Calm /\ flushSeq # <<>> /\ Head(flushSeq) = "ckpt"
    /\ ckpt' = fTs /\ pend' = {"ckpt"} /\ flushSeq' = Tail(flushSeq) /\ fT' = IF Len(flushSeq) = 1 THEN 0 ELSE fT
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, fTs, cmp,
                   tabItems, tabIng, sst, man, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>
FlushReclaim ==
    /\ alive /\ Calm /\ flushSeq # <<>> /\ Head(flushSeq) = "reclaim"
    /\ wal' = {w \in wal : w.ts > fTs}
    /\ walD' = IF WalSame THEN {w \in wal : w.ts > fTs} ELSE walD
    /\ flushSeq' = Tail(flushSeq) /\ fT' = IF Len(flushSeq) = 1 THEN 0 ELSE fT
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, errs>>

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
                   tabIng, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars>>
CompactPublish ==
    /\ alive /\ Calm /\ cmp.out # 0
    /\ vlive' = (vlive \ cmp.in) \cup {cmp.out} /\ locX' = locX \ cmp.in
    /\ IF RManifest
       THEN /\ man' = [man EXCEPT !.live = (man.live \ cmp.in) \cup {cmp.out}]
            /\ pend' = {"man"} /\ cmp' = [in |-> cmp.in, out |-> 0] /\ UNCHANGED sst
       ELSE \* the listing is the set: delete one input; the next step deletes the other
            /\ \E i \in cmp.in : sst' = sst \ {i} /\ cmp' = [in |-> cmp.in \ {i}, out |-> IF cmp.in = {i} THEN 0 ELSE cmp.out]
            /\ UNCHANGED <<man, pend>>
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, baseFoot, flushSeq, fT, fTs,
                   tabItems, tabIng, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>
\* R-PUB: the inputs are deleted only once the manifest that drops them is durable
\* (RocksDB keeps them in quarantine when the MANIFEST/CURRENT write fails,
\* version_set.cc L6696-6709, L6750-6760); sst/ is its own directory, so the
\* deletion is taken as durable at once
CompactDel ==
    /\ alive /\ phase # "stop" /\ cmp.out = 0 /\ cmp.in # {}
    /\ (RKeepInputs => pend = {})
    /\ sst' = sst \ cmp.in /\ cmp' = [in |-> {}, out |-> 0]
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs,
                   tabItems, tabIng, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars>>

----------------------------------------------------------------------------------------
(* close *)
CloseBegin ==
    /\ Idle
    /\ phase' = "close"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars>>
Flushed == alive /\ Calm /\ phase = "close" /\ mem = {} /\ pre = {} /\ flushSeq = <<>>
\* R-A-APPEND: append, at the current end, every live table that is not in X.alopex
AppSec ==
    /\ (Flushed \/ (alive /\ phase = "sec")) /\ baseFoot > 0
    /\ \E t \in vlive \ (locX \cup Ids(placed)) :
          /\ contC' = Append(contC, Sec(t, RMaterialize \/ ~tabIng[t]))
          /\ placed' = placed \cup {<<Len(contC) + 1, t>>}
    /\ phase' = "sec"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contD, kills, powers, opens, olds, recErr, clean, nameVars>>
NewLive == {e \in (IF baseFoot = 0 THEN {} ELSE contC[baseFoot].live) : e[2] \in vlive /\ (RLocByFooter => e[2] \in locX)} \cup placed
AppSync1 ==
    /\ (Flushed \/ (alive /\ phase = "sec")) /\ baseFoot > 0 /\ vlive \subseteq (locX \cup Ids(placed))
    /\ contD' = IF RSync1 = "sec" THEN contC ELSE contD
    /\ phase' = "idx"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, placed, kills, powers, opens, olds, recErr, clean, nameVars>>
\* R-A-FOOT: Metadata + SectionIndex, then (R-A-SYNC1) sync, then the footer
AppIdx ==
    /\ alive /\ phase = "idx"
    /\ contC' = Append(contC, Idx(NewLive))
    /\ phase' = "idxsync"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars>>
AppIdxSync ==
    /\ alive /\ phase = "idxsync"
    /\ contD' = IF RSync1 = "idx" THEN contC ELSE contD
    /\ phase' = "foot"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, placed, kills, powers, opens, olds, recErr, clean, nameVars>>
AppFoot ==
    /\ alive /\ phase = "foot"
    /\ contC' = Append(contC, Foot(contC[Len(contC)].live, IF RWalFmtOld THEN 2 ELSE 3))
    /\ phase' = "sync2"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars>>
\* close returns success here (X.alopex complete and durable); pruning is Drop's
Sync2 ==
    /\ alive /\ phase = "sync2"
    /\ contD' = IF RSyncBeforePrune THEN contC ELSE contD
    /\ phase' = "pruneWal"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, placed, kills, powers, opens, olds, recErr, clean, nameVars>>
\* R-A-REWRITE: the shipped full convergence, split into its steps: X.alopex.tmp
\* written and synced (write_container), rename, directory sync (replace_file)
RECURSIVE SetToSeq(_)
SetToSeq(S) ==
    IF S = {} THEN <<>>
    ELSE LET m == CHOOSE x \in S : \A y \in S : x <= y IN <<m>> \o SetToSeq(S \ {m})
RwCont ==
    LET q == SetToSeq(vlive)
        n == Len(q)
        L == {<<j, q[j]>> : j \in 1..n}
    IN [j \in 1..n |-> Sec(q[j], RMaterialize \/ ~tabIng[q[j]])] \o <<Idx(L), Foot(L, IF RWalFmtOld THEN 2 ELSE 3)>>
RwTmp ==
    /\ Flushed /\ vlive # {}
    /\ tmp' = TRUE /\ phase' = "rwren"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, errs>>
RwRename ==
    /\ alive /\ phase = "rwren"
    /\ xPrevC' = (IF xNameD THEN contC ELSE xPrevC)
    /\ xPrevD' = (IF xNameD THEN contD ELSE xPrevD)
    /\ contC' = RwCont /\ contD' = RwCont /\ tmp' = FALSE /\ xNameD' = FALSE /\ pend' = {"x"}
    /\ phase' = "pruneWal"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, errs>>
\* R-PRUNE: lsm.wal removed once X.alopex and its name are durable, then the rest
\* after that removal is durable (shipped prune_sidecar: unlink, parent sync, rest)
PruneWal ==
    /\ alive /\ phase = "pruneWal" /\ (RSyncBeforePrune => pend = {})
    /\ walVer' = "none" /\ pend' = {"wal"}
    /\ phase' = "pruneRest"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>
PruneRest ==
    /\ alive /\ phase = "pruneRest" /\ (RPruneOrder => pend = {})
    /\ sst' = {} /\ man' = NoMan /\ ckpt' = 0 /\ manD' = NoMan /\ ckptD' = 0
    /\ alive' = FALSE /\ opened' = FALSE /\ phase' = "run" /\ clean' = TRUE /\ pend' = {}
    /\ mem' = {} /\ pre' = {} /\ vlive' = {} /\ locX' = {} /\ placed' = {}
    /\ UNCHANGED <<nextTs, nextTab, acked, baseFoot, flushSeq, fT, fTs, cmp, tabItems, tabIng,
                   wal, walVer, contC, contD, kills, powers, opens, olds, recErr,
                   walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>

----------------------------------------------------------------------------------------
(* directory sync, I/O errors, faults *)
\* the directory sync of what this process published: success makes the names durable
SyncDir ==
    /\ alive /\ phase # "stop" /\ pend # {}
    /\ manD' = IF "man" \in pend THEN man ELSE manD
    /\ ckptD' = IF "ckpt" \in pend THEN ckpt ELSE ckptD
    /\ walVerD' = IF "wal" \in pend THEN walVer ELSE walVerD
    /\ walD' = IF "wal" \in pend THEN wal ELSE walD
    /\ walGenD' = IF "wal" \in pend THEN walGen ELSE walGenD
    /\ xNameD' = IF "x" \in pend THEN TRUE ELSE xNameD
    /\ xPrevC' = IF "x" \in pend THEN <<>> ELSE xPrevC
    /\ xPrevD' = IF "x" \in pend THEN <<>> ELSE xPrevD
    /\ pend' = {}
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   walGen, tmp, errs>>
\* an I/O error at a sync: the writer stops (shipped poison) and keeps everything;
\* what the cache shows stays as it is, the media keeps its older state
SyncPoint == pend # {} \/ phase \in {"idxsync", "sync2", "rwren", "rerec"}
ErrStop ==
    /\ alive /\ phase # "stop" /\ errs < MaxErr /\ SyncPoint
    /\ phase' = "stop" /\ opened' = FALSE /\ errs' = errs + 1
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp>>
Down == /\ alive' = FALSE /\ opened' = FALSE /\ phase' = "run"
        /\ mem' = {} /\ pre' = {} /\ vlive' = {} /\ locX' = {} /\ placed' = {}
        /\ flushSeq' = <<>> /\ fT' = 0 /\ cmp' = [in |-> {}, out |-> 0] /\ clean' = FALSE
        /\ pend' = {}
\* a stopped writer ends (its handle is dropped): like a kill, but not a fault
StopEnd ==
    /\ alive /\ phase = "stop"
    /\ Down
    /\ UNCHANGED <<nextTs, nextTab, acked, baseFoot, fTs, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                   contC, contD, kills, powers, opens, olds, recErr,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>
Kill ==
    /\ alive /\ kills < MaxKill
    /\ Down /\ kills' = kills + 1
    /\ UNCHANGED <<nextTs, nextTab, acked, baseFoot, fTs, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                   contC, contD, powers, opens, olds, recErr,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>
\* power loss: of the unsynced tail of X.alopex, a prefix of records survives and
\* any of them may be torn; names fall back to what the media holds (a rename or
\* unlink not yet directory-synced is undone, so an undone rename of X.alopex
\* brings back the old inode and may bring back X.alopex.tmp)
PowerTail(d, c) ==
    {d \o [j \in 1..k |-> IF m[j] THEN c[Len(d) + j] ELSE Junk] :
        k \in 0..(Len(c) - Len(d)), m \in [1..(Len(c) - Len(d)) -> BOOLEAN]}
Unsynced == \/ alive \/ contC # contD \/ man # manD \/ ckpt # ckptD \/ walVer # walVerD
            \/ walGen # walGenD \/ wal # walD \/ ~xNameD \/ tmp
Power ==
    /\ powers < MaxPower /\ Unsynced
    /\ Down /\ powers' = powers + 1
    /\ IF xNameD
       THEN \E c \in PowerTail(contD, contC) : contC' = c /\ contD' = c
       ELSE \E c \in PowerTail(xPrevD, xPrevC) : contC' = c /\ contD' = c
    /\ man' = manD /\ ckpt' = ckptD /\ walVer' = walVerD /\ wal' = walD /\ walGen' = walGenD
    /\ xNameD' = TRUE /\ xPrevC' = <<>> /\ xPrevD' = <<>>
    /\ tmp' \in (IF tmp \/ ~xNameD THEN BOOLEAN ELSE {FALSE})
    /\ UNCHANGED <<nextTs, nextTab, acked, baseFoot, fTs, tabItems, tabIng, sst,
                   kills, opens, olds, recErr, manD, ckptD, walVerD, walD, walGenD, errs>>

Next ==
    \/ OpenNoWal \/ FenceMan \/ FenceWal \/ OpenWal \/ Rerecord \/ OpenV2 \/ MigFlushStart \/ MigMan \/ MigWal
    \/ OldSession \/ Write \/ IngestCommit \/ FlushStart \/ FlushMan \/ FlushCkpt \/ FlushReclaim
    \/ CompactStart \/ CompactPublish \/ CompactDel
    \/ CloseBegin \/ AppSec \/ AppSync1 \/ AppIdx \/ AppIdxSync \/ AppFoot \/ Sync2 \/ RwTmp \/ RwRename
    \/ PruneWal \/ PruneRest \/ SyncDir \/ ErrStop \/ StopEnd \/ Kill \/ Power

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------------------
(* properties *)
AckedSurvive == alive => View(RowsOf(vlive) \cup RowsOf(pre) \cup mem) = Expected
\* recovery never gives up on a state the design produces
RecoverOpens == ~recErr
OldNeverWrong == ~alive => (OldRead.res = "err" \/ OldRead.vis = Expected)
NewReadsAtRest == (~alive /\ walVer = "none") => (AtRest(contC, FALSE).res = "ok" /\ AtRest(contC, FALSE).vis = Expected)
TypeOK == /\ walVer \in {"none", "v2", "new"} /\ nextTs \in 1..(MaxTs + 1) /\ nextTab \in 1..(MaxTab + 1)
          /\ pend \subseteq {"man", "ckpt", "wal", "x"}
\* after a clean close: X.alopex alone, no sidecar, no staging file
SingleFileAtRest == (clean /\ ~alive) => (walVer = "none" /\ sst = {} /\ ~man.ex /\ ~tmp)
OldReadsAtRest == (clean /\ ~alive) => (OldRead.res = "ok" /\ OldRead.vis = Expected)
UniqueRest == FooterOK(contC, Len(contC)) => Unique(contC[Len(contC)].live)
\* close has returned success: X.alopex on the media, copied alone, reads the
\* acknowledged state, whatever becomes of the sidecar afterwards
UnitCopyAfterClose ==
    (alive /\ phase \in {"pruneWal", "pruneRest"} /\ "x" \notin pend)
        => (AtRest(contD, FALSE).res = "ok" /\ AtRest(contD, FALSE).vis = Expected)
=========================================================================================
