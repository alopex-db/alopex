------------------------------ MODULE SidecarConvergence ------------------------------
(***************************************************************************)
(* FM-STORAGE-003 r19: the v0.8.8 sidecar + convergence method            *)
(* (alopex docs/single-file-convergence.md) with the #920 changes of the  *)
(* design document alopex-db/docs design/storage-layer-boundaries-        *)
(* design.md r19:                                                          *)
(*                                                                         *)
(*  - reads stay in X.alopex after open (no rehydrate copy, D13(A)); the   *)
(*    sidecar X.alopex.d/ holds lsm.wal, sst/, checkpoint.meta and a       *)
(*    manifest that names the live tables;                                 *)
(*  - Flush: table file synced -> manifest (live set and flushed position  *)
(*    in one record, like RocksDB's log number in the same MANIFEST edit)  *)
(*    -> checkpoint.meta -> WAL reclaim; replay starts after the larger of *)
(*    the two positions;                                                   *)
(*  - R-FENCE starts the positions from the footer's converged position    *)
(*    (shipped finish_rehydrate); open derives the next position from the  *)
(*    records (shipped recovery: max(replay, checkpoint) + 1);             *)
(*  - Compaction publishes its output by replacing the manifest and        *)
(*    deletes its inputs once that name is durable (R-PUB);                *)
(*  - close and converge() hold the commit lock (shipped commit_lock),     *)
(*    append the tables that are not yet in X.alopex, then Metadata +      *)
(*    SectionIndex and the footer, then one sync (R-PRUNE); a rewrite      *)
(*    renames X.alopex.tmp and syncs the directory. close returns success  *)
(*    only then; converge() first records the new end as L in the          *)
(*    manifest and returns once that is durable, and the process goes on   *)
(*    (r19: ReturnAfterDurable); after close, Drop                         *)
(*    removes lsm.wal only if X.alopex is still current (shipped D6), else *)
(*    converges again; then the rest (shipped D8 order);                   *)
(*  - with lsm.wal, open uses only footer positions the sidecar recorded   *)
(*    (L, or the target of a recorded rewrite), never the bytes at the end;*)
(*  - an ingestion whose commit record failed to sync is undecided: its    *)
(*    table is kept until recovery replays or drops the record;            *)
(*  - each published name has a cache value and a media value; a rename    *)
(*    or unlink is durable after its directory sync (SyncDir); open makes  *)
(*    the names it observed durable (R-PUB); a failing sync stops the      *)
(*    writer (shipped poison); open removes its own X.alopex.tmp (R-STAGE).*)
(*                                                                         *)
(* Rule names (R-...) are the design document's names, one to one.        *)
(* Data: writes are (key, timestamp, put|del); the timestamp is the WAL    *)
(* position (shipped: commit_ts = lsn). A reader shows, per key, the write *)
(* with the largest timestamp, and nothing if it is a delete. A bulk-      *)
(* ingested table stores its rows with timestamp 0; its real timestamp     *)
(* lives in the WAL record (FileIngest) and in the manifest.               *)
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
    Conv,           \* TRUE: converge() while running is explored
    Forge,          \* TRUE: an appended section may end in footer-shaped bytes
    MaxErr,         \* I/O errors at a sync (the writer stops: shipped poison)
    \* rule switches; TRUE in the safe configs, one switched off per unsafe config
    RFence,         \* R-FENCE: the new lsm.wal carries a version v0.8.17 rejects
    RFenceOrder,    \* R-FENCE: manifest first, lsm.wal published last
    RInitPos,       \* R-SEQ: R-FENCE starts the positions at the footer's converged position
    RMigIgnoreMan,  \* R-MIG: with a version-2 lsm.wal any manifest is ignored
    RManifest,      \* R-MAN: the live set is the manifest, replaced in one step
    RApplied,       \* R-SEQ: the manifest records the flushed position with the set
    RFlushOrder,    \* R-FLUSH: manifest before checkpoint.meta
    RReclaimLast,   \* R-FLUSH: WAL reclaim after checkpoint.meta
    RLocByFooter,   \* R-A-APPEND: a table the chosen footer lists is in X.alopex
    RSync1,         \* comparison only (r17's R-A-SYNC1, removed in r18): "idx" = sync
                    \* after Metadata+SectionIndex, "sec" = after the sections, "none";
                    \* every r18 config sets "none"
    RAtL,           \* R-A-OPEN: with lsm.wal, only recorded footer positions are used
    RRerecord,      \* R-A-OPEN: an adopted footer not at L is recorded as L before commits
    RSyncBeforePrune, \* R-PRUNE: lsm.wal is removed only after X.alopex is synced
    RPruneOrder,    \* R-PRUNE: the rest of the sidecar goes only after the lsm.wal unlink is durable
    RDropCurrent,   \* R-PRUNE: Drop removes lsm.wal only while X.alopex is current
    RCommitLock,    \* R-ADMIT: close and converge() hold the commit lock
    RConverge,      \* R-CONV: converge() writes X.alopex before it returns
    RWalFmtOld,     \* R-VER: the appended Metadata records wal_format_version 2
    RMaterialize,   \* R-MAT: an appended ingested table carries its real timestamps
    ROpenDirSync,   \* R-PUB: open makes the names it observed durable before commits
    RKeepInputs,    \* R-PUB: replaced tables are deleted only after the manifest is durable
    RKeepUnc,       \* R-UNC: the table of an undecided ingestion is kept until recovery decides
    RDecideDurable, \* R-UNC: recovery decides an undecided record only once lsm.wal holding it is synced
    RStage,         \* R-STAGE: open removes its own X.alopex.tmp left by an interrupted rewrite
    RReturnDurable  \* R-PRUNE, R-CONV, §3.3.1: close returns once X.alopex and its name are
                    \* durable; converge() once L names the new end durably

ASSUME InitKind \in {"x", "v2", "fresh"} /\ RSync1 \in {"idx", "sec", "none"}

Tab == 1..MaxTab
W(k, t, o) == [k |-> k, ts |-> t, op |-> o, tab |-> 0]       \* a write or a table row
Ref(k, t, tb) == [k |-> k, ts |-> t, op |-> "ing", tab |-> tb] \* a FileIngest WAL record

\* a record of X.alopex; ff: an appended section whose last bytes have the shape
\* of a footer (user data can make the tail of a torn append look like one)
Sec(t, m, f) == [r |-> "sec", t |-> t, mat |-> m, live |-> {}, v |-> 0, ts |-> 0, ff |-> f]
Idx(L) == [r |-> "idx", t |-> 0, mat |-> FALSE, live |-> L, v |-> 0, ts |-> 0, ff |-> FALSE]
\* a footer with its wal_sequence_number s (the converged position)
Foot(L, v, s) == [r |-> "foot", t |-> 0, mat |-> FALSE, live |-> L, v |-> v, ts |-> s, ff |-> FALSE]
Junk == [r |-> "junk", t |-> 0, mat |-> FALSE, live |-> {}, v |-> 0, ts |-> 0, ff |-> FALSE]
\* the manifest: live set, tables read from X.alopex, footer location L,
\* flushed position ap, and the target footer of a rewrite in progress
NoMan == [ex |-> FALSE, live |-> {}, inX |-> {}, L |-> 0, ap |-> 0, rw |-> 0, rwF |-> Junk]
Max2(a, b) == IF a >= b THEN a ELSE b

VARIABLES
    alive, phase,   \* process up; "run","fence","rerec","mig", close phases, "stop"
    opened,         \* commits accepted
    nextTs, nextTab,
    acked,          \* writes acknowledged to the client
    unc,            \* writes whose result is not known (in flight, or a failed sync)
    mem,            \* writes in the MemTable
    pre,            \* ingested tables committed but not yet in the manifest
    vlive,          \* tables of the in-memory version
    locX,           \* tables of vlive that are read from X.alopex
    baseFoot,       \* position of the footer the process works from (0: none)
    flushSeq, fT, fTs, \* the running Flush: remaining steps, table, position
    cmp,            \* the running Compaction: [in, out]
    cv,             \* the running close steps belong to converge()
    csAck,          \* what was acknowledged when close or converge() returned
    ret,            \* "close" or "conv" from that return until the next convergence; else "no"
    tabItems, tabIng, \* table contents; TRUE = ingested (rows stored with ts 0)
    sst,            \* sst/ files that exist (synced when created)
    man,            \* the manifest
    ckpt,           \* checkpoint.meta
    wal, walVer,    \* lsm.wal records and its version ("none", "v2", "new")
    contC, contD,   \* X.alopex: page cache and media
    placed,         \* sections this close appended: {<<pos, t>>}
    kills, powers, opens, olds, recErr, clean,
    \* names: the values above are what the same OS shows; these are what the
    \* media holds (a rename or unlink is durable after its directory sync)
    manD, ckptD, walVerD, walD, walGen, walGenD,
    pend,           \* names this process published whose directory sync is pending
    xNameD, xPrevC, xPrevD, \* X.alopex name durable; the old inode while it is not
    tmp,            \* X.alopex.tmp exists
    errs

vars == <<alive, phase, opened, nextTs, nextTab, acked, unc, mem, pre, vlive, locX, baseFoot,
          flushSeq, fT, fTs, cmp, cv, csAck, ret, tabItems, tabIng, sst, man, ckpt, wal, walVer,
          contC, contD, placed, kills, powers, opens, olds, recErr, clean,
          manD, ckptD, walVerD, walD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, errs>>
nameVars == <<manD, ckptD, walVerD, walD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, errs>>
txVars == <<unc, cv, csAck, ret>>

----------------------------------------------------------------------------------------
(* reading *)
HasK(S, k) == \E w \in S : w.k = k
Top(S, k) == CHOOSE w \in S : w.k = k /\ \A u \in S : u.k = k => u.ts <= w.ts
View(S) == {<<k, Top(S, k).ts>> : k \in {x \in Keys : HasK(S, x) /\ Top(S, x).op = "put"}}
\* the acknowledged writes plus any of the undecided ones (a commit whose result
\* was not returned may or may not survive: shipped release/v0.8.17 L210-211)
ExpOK(vis) == \E S \in SUBSET unc : vis = View(acked \cup S)
Rows(t, real) == IF tabIng[t] /\ ~real THEN {[w EXCEPT !.ts = 0] : w \in tabItems[t]} ELSE tabItems[t]
RowsOf(T) == UNION {Rows(t, TRUE) : t \in T}
MaxTsOf(S) == IF S = {} THEN 0 ELSE (CHOOSE w \in S : \A u \in S : u.ts <= w.ts).ts

Ids(L) == {e[2] : e \in L}
\* footer-shaped bytes at p: a footer, or the tail of a section that looks like one
FooterOK(c, p) == p >= 1 /\ p <= Len(c) /\ (c[p].r = "foot" \/ (c[p].r = "sec" /\ c[p].ff))
IdxOK(c, p) == p >= 2 /\ c[p].r = "foot" /\ c[p - 1].r = "idx" /\ c[p - 1].live = c[p].live
LiveOK(c, L) == \A e \in L : e[1] <= Len(c) /\ c[e[1]].r = "sec" /\ c[e[1]].t = e[2]
Usable(c, p) == FooterOK(c, p) /\ IdxOK(c, p) /\ LiveOK(c, c[p].live)
Unique(L) == \A e1, e2 \in L : e1[2] = e2[2] => e1 = e2
Conv0(c) == IF Len(c) = 0 THEN 0 ELSE c[Len(c)].ts
\* the reader at rest (no lsm.wal): the footer at the exact end
AtRest(c, oldReader) ==
    IF Len(c) = 0 THEN [res |-> "ok", vis |-> {}]
    ELSE IF Usable(c, Len(c)) /\ (oldReader => c[Len(c)].v <= 2)
    THEN [res |-> "ok",
          vis |-> View(UNION {Rows(e[2], c[e[1]].mat) : e \in c[Len(c)].live})]
    ELSE [res |-> "err", vis |-> {}]
\* R-A-OPEN with lsm.wal. r18: only positions the sidecar recorded: the target of
\* a recorded rewrite if X.alopex is exactly that file, else L; a damaged footer
\* at L is an error (D4). r17 (RAtL off): the end footer if usable, an error if
\* the end is footer-shaped but not usable, else the footer at L
FooterPos(c) ==
    IF RAtL
    THEN IF man.rw > 0 /\ Len(c) = man.rw /\ c[man.rw] = man.rwF /\ Usable(c, man.rw) THEN man.rw
         ELSE IF man.L > 0 /\ Usable(c, man.L) THEN man.L
         ELSE 0
    ELSE IF Usable(c, Len(c)) THEN Len(c)
         ELSE IF FooterOK(c, Len(c)) THEN 0
         ELSE IF man.L > 0 /\ Usable(c, man.L) THEN man.L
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
    /\ unc = {} /\ cv = FALSE /\ csAck = {} /\ ret = "no"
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
            /\ contC = <<Sec(1, TRUE, FALSE), Idx({<<1, 1>>}), Foot({<<1, 1>>}, 2, 1)>> /\ contD = contC
            /\ man = NoMan /\ wal = {}
            \* v0.8.17 rehydrated table 1 into sst/ (same file id), wrote
            \* checkpoint.meta = the converged position (finish_rehydrate) and was killed
            /\ sst = IF InitKind = "v2" THEN {1} ELSE {}
            /\ ckpt = IF InitKind = "v2" THEN 1 ELSE 0
            /\ walVer = IF InitKind = "v2" THEN "v2" ELSE "none"
    /\ manD = man /\ ckptD = ckpt /\ walVerD = walVer /\ walD = wal /\ walGen = 0 /\ walGenD = 0
    /\ pend = {} /\ xNameD = TRUE /\ xPrevC = <<>> /\ xPrevD = <<>> /\ tmp = FALSE /\ errs = 0

\* every step of a process waits for the directory sync of what it published
\* (the shipped replace_file returns only after sync_dir) and stops after an error
Calm == pend = {} /\ phase # "stop"
WalSame == walGenD = walGen
OpenNames == IF ROpenDirSync THEN {"man", "ckpt", "wal", "x"} ELSE {}

----------------------------------------------------------------------------------------
(* open *)
Fail == /\ recErr' = TRUE /\ opens' = opens + 1
        /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot,
                       flushSeq, fT, fTs, cmp, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                       contC, contD, placed, kills, powers, olds, clean, nameVars, txVars>>
\* replay starts after the larger of checkpoint.meta and the manifest's flushed
\* position (RocksDB: logs below the MANIFEST's log number are already recovered)
Start == IF RApplied THEN Max2(ckpt, man.ap) ELSE ckpt
Replay == {w \in wal : w.ts > Start}
ResetProc == /\ flushSeq' = <<>> /\ fT' = 0 /\ fTs' = 0 /\ cmp' = [in |-> {}, out |-> 0]
             /\ placed' = {} /\ clean' = FALSE /\ cv' = FALSE
\* recovery decides an undecided commit: committed iff its record is replayed
Decide(rp) == /\ acked' = acked \cup {u \in unc : \E w \in rp : w.ts = u.ts}
              /\ unc' = {}
\* R-PUB: the names this open observed are made durable before it accepts
\* commits (RocksDB DB::Open re-records the recovered state); R-STAGE: its own
\* staging file from an interrupted rewrite is removed
OpenNameStep ==
    /\ pend' = OpenNames
    /\ tmp' = IF RStage THEN FALSE ELSE tmp
    /\ UNCHANGED <<manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, errs>>

\* no lsm.wal: open X.alopex in place (one-line rule), then R-FENCE; the next
\* position follows the footer's converged position (shipped finish_rehydrate)
OpenNoWal ==
    /\ ~alive /\ ~recErr /\ opens < MaxOpens /\ walVer = "none"
    /\ LET r == AtRest(contC, FALSE) IN
       IF r.res = "err" THEN Fail
       ELSE /\ alive' = TRUE /\ phase' = "fence" /\ opened' = FALSE /\ opens' = opens + 1
            /\ vlive' = IF Len(contC) = 0 THEN {} ELSE Ids(contC[Len(contC)].live)
            /\ locX' = IF Len(contC) = 0 THEN {} ELSE Ids(contC[Len(contC)].live)
            /\ baseFoot' = Len(contC)
            /\ nextTs' = Conv0(contC) + 1
            /\ mem' = {} /\ pre' = {}
            /\ Decide({}) /\ csAck' = csAck /\ ret' = ret
            /\ ResetProc /\ OpenNameStep
            /\ UNCHANGED <<nextTab, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                           contC, contD, kills, powers, olds, recErr>>
\* R-FENCE: manifest (live tables of X.alopex, L = its length; R-SEQ: flushed
\* position = the footer's converged position) and checkpoint.meta at that
\* position first, then a new lsm.wal of a version v0.8.17 rejects
FenceDone ==
    /\ man.ex /\ man.live = vlive /\ man.inX = locX /\ man.L = Len(contC) /\ man.rw = 0
    /\ (RInitPos => (ckpt = nextTs - 1 /\ (RApplied => man.ap = nextTs - 1)))
FenceMan ==
    /\ alive /\ Calm /\ phase = "fence" /\ (RFenceOrder \/ walVer = "new") /\ ~FenceDone
    /\ man' = [ex |-> TRUE, live |-> vlive, inX |-> locX, L |-> Len(contC),
               ap |-> IF RInitPos /\ RApplied THEN nextTs - 1 ELSE 0, rw |-> 0, rwF |-> Junk]
    /\ ckpt' = IF RInitPos THEN nextTs - 1 ELSE ckpt
    /\ pend' = {"man", "ckpt"}
    /\ IF RFenceOrder THEN UNCHANGED <<phase, opened>> ELSE phase' = "run" /\ opened' = TRUE
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>
FenceWal ==
    /\ alive /\ Calm /\ phase = "fence" /\ walVer = "none"
    /\ (RFenceOrder => FenceDone)
    /\ walVer' = "new" /\ wal' = {} /\ walGen' = walGen + 1 /\ pend' = {"wal"}
    /\ IF RFenceOrder THEN phase' = "run" /\ opened' = TRUE ELSE UNCHANGED <<phase, opened>>
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGenD, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>

\* lsm.wal of the new version: R-A-OPEN, the manifest's set, WAL replay; the
\* next position is max(replay, flushed, checkpoint) + 1 (shipped recovery)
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
               /\ nextTs' = Max2(Start, MaxTsOf(rp)) + 1
               \* R-PUB: a replayed record is decided once the open's sync made it durable
               /\ IF ROpenDirSync /\ RDecideDurable THEN UNCHANGED <<acked, unc>> ELSE Decide(rp)
               /\ csAck' = csAck /\ ret' = ret
               /\ IF RRerecord /\ p > 0 /\ p # man.L
                  THEN phase' = "rerec" /\ opened' = FALSE
                  ELSE phase' = "run" /\ opened' = TRUE
               /\ ResetProc /\ OpenNameStep
               /\ UNCHANGED <<nextTab, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                              contC, contD, kills, powers, olds, recErr>>
\* R-A-OPEN: a footer the process works from that is not at L (an adopted
\* rewrite target, or the result of close's rewrite) becomes L before the next
\* commit or append: X.alopex synced and its name durable, then L recorded and
\* the rewrite target cleared. After open the process runs; in Drop it converges.
Rerecord ==
    /\ alive /\ Calm /\ phase = "rerec"
    /\ contD' = contC
    /\ man' = [man EXCEPT !.L = baseFoot, !.inX = locX, !.rw = 0, !.rwF = Junk]
    /\ pend' = {"man"}
    /\ phase' = (IF opened THEN "close" ELSE "run") /\ opened' = TRUE
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>

\* lsm.wal of version 2 (a v0.8.17 sidecar): the shipped recovery (sst/ listing,
\* WAL replay after checkpoint.meta, next = max(replay, checkpoint) + 1), then
\* R-MIG: Flush, manifest, new lsm.wal by rename
OpenV2 ==
    /\ ~alive /\ ~recErr /\ opens < MaxOpens /\ walVer = "v2"
    /\ LET set == IF ~RMigIgnoreMan /\ man.ex THEN man.live ELSE sst
           rp == {w \in wal : w.ts > ckpt}
       IN /\ alive' = TRUE /\ opens' = opens + 1 /\ phase' = "mig" /\ opened' = FALSE
          /\ vlive' = set /\ locX' = {} /\ baseFoot' = 0
          /\ mem' = rp /\ pre' = {}
          /\ nextTs' = Max2(ckpt, MaxTsOf(rp)) + 1
          /\ Decide({}) /\ csAck' = csAck /\ ret' = ret
          /\ ResetProc /\ OpenNameStep
          /\ UNCHANGED <<nextTab, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                         contC, contD, kills, powers, olds, recErr>>
MigMan ==
    /\ alive /\ Calm /\ phase = "mig" /\ mem = {} /\ flushSeq = <<>> /\ ~(man.ex /\ man.live = vlive /\ man.L = Len(contC))
    /\ man' = [ex |-> TRUE, live |-> vlive, inX |-> {}, L |-> Len(contC),
               ap |-> IF RApplied THEN nextTs - 1 ELSE 0, rw |-> 0, rwF |-> Junk]
    /\ pend' = {"man"}
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>
MigWal ==
    /\ alive /\ Calm /\ phase = "mig" /\ mem = {} /\ flushSeq = <<>> /\ man.ex /\ man.live = vlive /\ man.L = Len(contC)
    /\ walVer' = "new" /\ wal' = {} /\ walGen' = walGen + 1 /\ pend' = {"wal"}
    /\ phase' = "run" /\ opened' = TRUE
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGenD, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>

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
                   manD, walVerD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>

----------------------------------------------------------------------------------------
(* running *)
Idle == alive /\ opened /\ Calm /\ phase = "run" /\ flushSeq = <<>> /\ cmp = [in |-> {}, out |-> 0]
\* R-ADMIT: a commit takes the commit lock; close and converge() hold it from
\* their start until they return (shipped converge takes commit_lock), so a
\* commit is admitted while running, or after close returned (shipped: the
\* store stays usable after close, and Drop converges again)
Admit ==
    /\ alive /\ opened /\ Calm /\ flushSeq = <<>> /\ cmp = [in |-> {}, out |-> 0]
    /\ IF RCommitLock
       THEN phase \in {"run", "pruneWal"}
       ELSE phase \in {"run", "close", "sec", "idx", "idxsync", "foot", "sync2", "pruneWal"}
\* a commit: the record is appended and synced, then applied and acknowledged
\* under the commit lock (shipped commit_write_set holds commit_lock through the
\* WAL sync and the MemTable apply); a kill between the two leaves a record that
\* was never acknowledged, which ExpOK does not require
Write ==
    /\ Admit /\ nextTs <= MaxTs
    /\ \E k \in Keys, o \in {"put", "del"} :
         LET w == W(k, nextTs, o) IN
         /\ wal' = wal \cup {w} /\ acked' = acked \cup {w} /\ mem' = mem \cup {w}
         /\ walD' = IF WalSame THEN wal \cup {w} ELSE walD
    /\ nextTs' = nextTs + 1
    /\ UNCHANGED <<alive, phase, opened, nextTab, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>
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
                   manD, ckptD, walVerD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>
\* the sync of the commit record fails after the record was written: the result
\* is unknown and the writer stops (shipped poison); R-UNC: the table stays until
\* recovery replays the record or finds it absent (as shipped overflow keeps the
\* spool a record refers to: wal-overflow-format L57-63)
IngestFail ==
    /\ Ingest /\ Idle /\ errs < MaxErr /\ nextTs <= MaxTs /\ nextTab <= MaxTab
    /\ \E k \in Keys :
         /\ tabItems' = [tabItems EXCEPT ![nextTab] = {W(k, nextTs, "put")}]
         /\ unc' = {W(k, nextTs, "put")}
         /\ wal' = wal \cup {Ref(k, nextTs, nextTab)}
    /\ tabIng' = [tabIng EXCEPT ![nextTab] = TRUE]
    /\ sst' = IF RKeepUnc THEN sst \cup {nextTab} ELSE sst
    /\ nextTs' = nextTs + 1 /\ nextTab' = nextTab + 1
    /\ phase' = "stop" /\ opened' = FALSE /\ errs' = errs + 1
    /\ UNCHANGED <<alive, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp, cv, csAck, ret,
                   man, ckpt, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp>>

\* R-FLUSH: table synced -> manifest (set + flushed position) -> checkpoint.meta -> WAL reclaim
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
                   man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars, txVars>>
\* the v2 migration flushes the replayed writes the same way
MigFlushStart ==
    /\ alive /\ Calm /\ phase = "mig" /\ flushSeq = <<>> /\ mem # {} /\ nextTab <= MaxTab
    /\ tabItems' = [tabItems EXCEPT ![nextTab] = mem] /\ sst' = sst \cup {nextTab}
    /\ fT' = nextTab /\ nextTab' = nextTab + 1
    /\ fTs' = nextTs - 1 /\ flushSeq' = FlushSteps
    /\ UNCHANGED <<alive, phase, opened, nextTs, acked, mem, pre, vlive, locX, baseFoot, cmp, tabIng,
                   man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars, txVars>>
NewT == IF fT = 0 THEN {} ELSE {fT}
FlushMan ==
    /\ alive /\ Calm /\ flushSeq # <<>> /\ Head(flushSeq) = "man"
    /\ vlive' = vlive \cup NewT \cup pre
    /\ man' = IF RManifest /\ phase # "mig"
              THEN [man EXCEPT !.live = vlive \cup NewT \cup pre, !.ap = IF RApplied THEN fTs ELSE man.ap]
              ELSE man
    /\ pend' = IF RManifest /\ phase # "mig" THEN {"man"} ELSE {}
    /\ mem' = {} /\ pre' = {} /\ flushSeq' = Tail(flushSeq) /\ fT' = IF Len(flushSeq) = 1 THEN 0 ELSE fT
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, locX, baseFoot, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>
FlushCkpt ==
    /\ alive /\ Calm /\ flushSeq # <<>> /\ Head(flushSeq) = "ckpt"
    /\ ckpt' = fTs /\ pend' = {"ckpt"} /\ flushSeq' = Tail(flushSeq) /\ fT' = IF Len(flushSeq) = 1 THEN 0 ELSE fT
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, fTs, cmp,
                   tabItems, tabIng, sst, man, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>
FlushReclaim ==
    /\ alive /\ Calm /\ flushSeq # <<>> /\ Head(flushSeq) = "reclaim"
    /\ wal' = {w \in wal : w.ts > fTs}
    /\ walD' = IF WalSame THEN {w \in wal : w.ts > fTs} ELSE walD
    /\ flushSeq' = Tail(flushSeq) /\ fT' = IF Len(flushSeq) = 1 THEN 0 ELSE fT
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>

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
                   tabIng, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars, txVars>>
CompactPublish ==
    /\ alive /\ Calm /\ cmp.out # 0
    /\ vlive' = (vlive \ cmp.in) \cup {cmp.out} /\ locX' = locX \ cmp.in
    /\ IF RManifest
       THEN /\ man' = [man EXCEPT !.live = (man.live \ cmp.in) \cup {cmp.out}]
            /\ pend' = {"man"} /\ cmp' = [in |-> cmp.in, out |-> 0] /\ UNCHANGED sst
       ELSE /\ \E i \in cmp.in : sst' = sst \ {i} /\ cmp' = [in |-> cmp.in \ {i}, out |-> IF cmp.in = {i} THEN 0 ELSE cmp.out]
            /\ UNCHANGED <<man, pend>>
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, baseFoot, flushSeq, fT, fTs,
                   tabItems, tabIng, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>
\* R-PUB: the inputs are deleted only once the manifest that drops them is
\* durable (RocksDB keeps them when the MANIFEST/CURRENT write fails,
\* version_set.cc L6696-6709, L6750-6760); sst/ is its own directory, so the
\* deletion is taken as durable at once
CompactDel ==
    /\ alive /\ phase # "stop" /\ cmp.out = 0 /\ cmp.in # {}
    /\ (RKeepInputs => pend = {})
    /\ sst' = sst \ cmp.in /\ cmp' = [in |-> {}, out |-> 0]
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs,
                   tabItems, tabIng, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars, txVars>>

----------------------------------------------------------------------------------------
(* close and converge(); both hold the commit lock until they return *)
CloseBegin ==
    /\ Idle
    /\ phase' = "close" /\ cv' = FALSE /\ ret' = "no"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   nameVars, unc, csAck>>
\* R-CONV: converge() runs the close steps and returns once X.alopex holds what
\* was acknowledged (shipped contract); RConverge off: it only marks and returns
CvBegin ==
    /\ Conv /\ Idle
    /\ cv' = TRUE
    /\ IF RConverge THEN phase' = "close" /\ csAck' = csAck /\ ret' = "no"
                    ELSE phase' = "rebase" /\ csAck' = acked /\ ret' = "conv"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   nameVars, unc>>
Flushed == alive /\ Calm /\ phase = "close" /\ mem = {} /\ pre = {} /\ flushSeq = <<>>
\* where close or converge() returns: Drop's pruning, or converge's re-basing
Ret == IF cv THEN "rebase" ELSE "pruneWal"
\* the return of close (and, with RReturnDurable off, the early return of
\* converge() that r18 modelled): csAck is what X.alopex must hold from here on
RetAt(durable) ==
    IF (~cv /\ durable) \/ (~RReturnDurable /\ RConverge)
    THEN csAck' = acked /\ ret' = (IF cv THEN "conv" ELSE "close")
    ELSE UNCHANGED <<csAck, ret>>
\* the durable manifest already names the current end as L, with nothing to re-base:
\* converge() has nothing to write (R-CONV)
CvSettled == man = manD /\ man.L = Len(contC) /\ man.inX = vlive /\ man.rw = 0 /\ man.rwF = Junk
\* shipped D6: nothing changed since the chosen footer, which is durable: no write.
\* converge() then writes nothing at all and returns here; close goes on to Drop's pruning
CloseNoop ==
    /\ Flushed /\ baseFoot > 0 /\ baseFoot = Len(contC) /\ placed = {}
    /\ vlive = Ids(contC[baseFoot].live) /\ vlive = locX /\ contD = contC
    /\ IF cv /\ RConverge /\ CvSettled
       THEN /\ phase' = "run" /\ cv' = FALSE /\ csAck' = acked /\ ret' = "conv"
       ELSE /\ phase' = Ret /\ RetAt(TRUE) /\ UNCHANGED cv
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   nameVars, unc>>
\* R-A-APPEND: append, at the current end, every live table that is not in X.alopex
AppSec ==
    /\ (Flushed \/ (alive /\ phase = "sec")) /\ baseFoot > 0
    /\ \E t \in vlive \ (locX \cup Ids(placed)), f \in (IF Forge THEN BOOLEAN ELSE {FALSE}) :
          /\ contC' = Append(contC, Sec(t, RMaterialize \/ ~tabIng[t], f))
          /\ placed' = placed \cup {<<Len(contC) + 1, t>>}
    /\ phase' = "sec"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contD, kills, powers, opens, olds, recErr, clean, nameVars, txVars>>
NewLive == {e \in (IF baseFoot = 0 THEN {} ELSE contC[baseFoot].live) : e[2] \in vlive /\ (RLocByFooter => e[2] \in locX)} \cup placed
AppSync1 ==
    /\ (Flushed \/ (alive /\ phase = "sec")) /\ baseFoot > 0 /\ vlive \subseteq (locX \cup Ids(placed))
    /\ contD' = IF RSync1 = "sec" THEN contC ELSE contD
    /\ phase' = "idx"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, placed, kills, powers, opens, olds, recErr, clean, nameVars, txVars>>
\* R-A-FOOT: Metadata + SectionIndex, then the footer (RSync1 only for comparison)
AppIdx ==
    /\ alive /\ phase = "idx"
    /\ contC' = Append(contC, Idx(NewLive))
    /\ phase' = "idxsync"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars, txVars>>
AppIdxSync ==
    /\ alive /\ phase = "idxsync"
    /\ contD' = IF RSync1 = "idx" THEN contC ELSE contD
    /\ phase' = "foot"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, placed, kills, powers, opens, olds, recErr, clean, nameVars, txVars>>
\* the footer carries the converged position (everything up to nextTs - 1 is flushed)
AppFoot ==
    /\ alive /\ phase = "foot"
    /\ contC' = Append(contC, Foot(contC[Len(contC)].live, IF RWalFmtOld THEN 2 ELSE 3, nextTs - 1))
    /\ phase' = "sync2"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contD, placed, kills, powers, opens, olds, recErr, clean, nameVars, txVars>>
\* R-PRUNE (1): after the footer X.alopex is synced; close returns success here
\* (X.alopex complete and durable); converge() goes on to record L (R-CONV)
Sync2 ==
    /\ alive /\ phase = "sync2"
    /\ contD' = IF RSyncBeforePrune THEN contC ELSE contD
    /\ phase' = Ret /\ RetAt(TRUE)
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, placed, kills, powers, opens, olds, recErr, clean,
                   nameVars, unc, cv>>
\* R-A-REWRITE: the shipped full convergence, split into its steps: the target
\* footer recorded in the manifest (R-A-OPEN), X.alopex.tmp written and synced
\* (write_container), rename, directory sync (replace_file)
RECURSIVE SetToSeq(_)
SetToSeq(S) ==
    IF S = {} THEN <<>>
    ELSE LET m == CHOOSE x \in S : \A y \in S : x <= y IN <<m>> \o SetToSeq(S \ {m})
RwCont ==
    LET q == SetToSeq(vlive)
        n == Len(q)
        L == {<<j, q[j]>> : j \in 1..n}
    IN [j \in 1..n |-> Sec(q[j], RMaterialize \/ ~tabIng[q[j]], FALSE)]
         \o <<Idx(L), Foot(L, IF RWalFmtOld THEN 2 ELSE 3, nextTs - 1)>>
RwTmp ==
    /\ Flushed /\ vlive # {}
    /\ tmp' = TRUE /\ phase' = "rwren"
    /\ man' = [man EXCEPT !.rw = Len(RwCont), !.rwF = RwCont[Len(RwCont)]] /\ pend' = {"man"}
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, errs, txVars>>
RwRename ==
    /\ alive /\ Calm /\ phase = "rwren"
    /\ xPrevC' = (IF xNameD THEN contC ELSE xPrevC)
    /\ xPrevD' = (IF xNameD THEN contD ELSE xPrevD)
    /\ contC' = RwCont /\ contD' = RwCont /\ tmp' = FALSE /\ xNameD' = FALSE /\ pend' = {"x"}
    /\ phase' = IF RReturnDurable THEN "rwsync" ELSE Ret
    /\ IF RReturnDurable THEN UNCHANGED <<csAck, ret>> ELSE RetAt(TRUE)
    /\ baseFoot' = Len(RwCont) /\ locX' = vlive
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, errs, unc, cv>>
\* R-PRUNE (1), R-A-REWRITE: close returns once the rename is durable (the
\* directory sync of "x" has run)
RwSynced ==
    /\ alive /\ Calm /\ phase = "rwsync" /\ xNameD
    /\ phase' = Ret /\ RetAt(TRUE)
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   nameVars, unc, cv>>
\* R-CONV: converge() goes on running: the new end becomes L once X.alopex and
\* its name are durable; the sst/ copies of tables now read from X.alopex are
\* deleted only after that manifest is durable (R-PUB)
Rebase ==
    /\ alive /\ Calm /\ phase = "rebase"
    /\ IF RConverge
       THEN /\ man' = [man EXCEPT !.L = Len(contC), !.inX = vlive, !.rw = 0, !.rwF = Junk]
            /\ pend' = {"man"}
            /\ baseFoot' = Len(contC) /\ locX' = vlive /\ placed' = {}
       ELSE UNCHANGED <<man, pend, baseFoot, locX, placed>>
    /\ phase' = "cvret"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, ckpt, wal, walVer, contC, contD, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>
\* R-CONV: converge() returns once the manifest that names the new end as L is durable
CvRet ==
    /\ alive /\ Calm /\ phase = "cvret"
    /\ phase' = "run" /\ cv' = FALSE
    /\ IF RReturnDurable /\ RConverge THEN csAck' = acked /\ ret' = "conv" ELSE UNCHANGED <<csAck, ret>>
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   nameVars, unc>>
RebaseDel ==
    /\ Conv /\ alive /\ phase = "run" /\ (RKeepInputs => pend = {}) /\ (sst \cap locX) # {}
    /\ sst' = sst \ locX
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   nameVars, txVars>>
\* R-PRUNE (Drop): lsm.wal removed once X.alopex and its name are durable and
\* X.alopex is still current (shipped D6: Drop converges again if a commit came
\* after close; first L is recorded if close rewrote), then the rest after
\* that removal is durable (shipped prune_sidecar)
DropReconverge ==
    /\ alive /\ Calm /\ phase = "pruneWal" /\ (mem # {} \/ pre # {})
    /\ phase' = IF RAtL /\ RRerecord /\ baseFoot # man.L THEN "rerec" ELSE "close"
    /\ ret' = "no"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   nameVars, unc, cv, csAck>>
PruneWal ==
    /\ alive /\ phase = "pruneWal" /\ (RSyncBeforePrune => pend = {})
    /\ (RDropCurrent => (mem = {} /\ pre = {}))
    /\ walVer' = "none" /\ pend' = {"wal"}
    /\ phase' = "pruneRest"
    /\ UNCHANGED <<alive, opened, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs, txVars>>
PruneRest ==
    /\ alive /\ phase = "pruneRest" /\ (RPruneOrder => pend = {})
    /\ sst' = {} /\ man' = NoMan /\ ckpt' = 0 /\ manD' = NoMan /\ ckptD' = 0
    /\ alive' = FALSE /\ opened' = FALSE /\ phase' = "run" /\ clean' = TRUE /\ pend' = {}
    /\ mem' = {} /\ pre' = {} /\ vlive' = {} /\ locX' = {} /\ placed' = {} /\ cv' = FALSE /\ ret' = "no"
    /\ UNCHANGED <<nextTs, nextTab, acked, unc, csAck, baseFoot, flushSeq, fT, fTs, cmp, tabItems, tabIng,
                   wal, walVer, contC, contD, kills, powers, opens, olds, recErr,
                   walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>

----------------------------------------------------------------------------------------
(* directory sync, I/O errors, faults *)
\* the sync of what this process published; when it includes lsm.wal, an undecided record left by an earlier process is decided
\* (committed iff the now durable lsm.wal holds it)
SyncDir ==
    /\ alive /\ phase # "stop" /\ pend # {}
    /\ IF "wal" \in pend
       THEN /\ acked' = acked \cup {u \in unc : \E w \in wal : w.ts = u.ts} /\ unc' = {}
       ELSE UNCHANGED <<acked, unc>>
    /\ manD' = IF "man" \in pend THEN man ELSE manD
    /\ ckptD' = IF "ckpt" \in pend THEN ckpt ELSE ckptD
    /\ walVerD' = IF "wal" \in pend THEN walVer ELSE walVerD
    /\ walD' = IF "wal" \in pend THEN wal ELSE walD
    /\ walGenD' = IF "wal" \in pend THEN walGen ELSE walGenD
    /\ xNameD' = IF "x" \in pend THEN TRUE ELSE xNameD
    /\ xPrevC' = IF "x" \in pend THEN <<>> ELSE xPrevC
    /\ xPrevD' = IF "x" \in pend THEN <<>> ELSE xPrevD
    /\ pend' = {}
    /\ UNCHANGED <<alive, phase, opened, nextTs, nextTab, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   walGen, tmp, errs, cv, csAck, ret>>
\* an I/O error at a sync: the writer stops (shipped poison) and keeps everything
SyncPoint == pend # {} \/ phase \in {"idxsync", "sync2", "rwren", "rerec"}
ErrStop ==
    /\ alive /\ phase # "stop" /\ errs < MaxErr /\ SyncPoint
    /\ phase' = "stop" /\ opened' = FALSE /\ errs' = errs + 1
    /\ UNCHANGED <<alive, nextTs, nextTab, acked, mem, pre, vlive, locX, baseFoot, flushSeq, fT, fTs, cmp,
                   tabItems, tabIng, sst, man, ckpt, wal, walVer, contC, contD, placed, kills, powers, opens, olds, recErr, clean,
                   manD, ckptD, walVerD, walD, walGen, walGenD, pend, xNameD, xPrevC, xPrevD, tmp, txVars>>
Down == /\ alive' = FALSE /\ opened' = FALSE /\ phase' = "run"
        /\ mem' = {} /\ pre' = {} /\ vlive' = {} /\ locX' = {} /\ placed' = {}
        /\ flushSeq' = <<>> /\ fT' = 0 /\ cmp' = [in |-> {}, out |-> 0] /\ clean' = FALSE
        /\ pend' = {} /\ cv' = FALSE /\ ret' = "no"
StopEnd ==
    /\ alive /\ phase = "stop"
    /\ Down
    /\ UNCHANGED <<nextTs, nextTab, acked, unc, csAck, baseFoot, fTs, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                   contC, contD, kills, powers, opens, olds, recErr,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>
Kill ==
    /\ alive /\ kills < MaxKill
    /\ Down /\ kills' = kills + 1
    /\ UNCHANGED <<nextTs, nextTab, acked, unc, csAck, baseFoot, fTs, tabItems, tabIng, sst, man, ckpt, wal, walVer,
                   contC, contD, powers, opens, olds, recErr,
                   manD, ckptD, walVerD, walD, walGen, walGenD, xNameD, xPrevC, xPrevD, tmp, errs>>
\* power loss: of the unsynced tail of X.alopex a prefix of records survives and
\* any of them may be torn; names fall back to what the media holds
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
    /\ UNCHANGED <<nextTs, nextTab, acked, unc, csAck, baseFoot, fTs, tabItems, tabIng, sst,
                   kills, opens, olds, recErr, manD, ckptD, walVerD, walD, walGenD, errs>>

Next ==
    \/ OpenNoWal \/ FenceMan \/ FenceWal \/ OpenWal \/ Rerecord \/ OpenV2 \/ MigFlushStart \/ MigMan \/ MigWal
    \/ OldSession \/ Write \/ IngestCommit \/ IngestFail
    \/ FlushStart \/ FlushMan \/ FlushCkpt \/ FlushReclaim
    \/ CompactStart \/ CompactPublish \/ CompactDel
    \/ CloseBegin \/ CvBegin \/ CloseNoop \/ AppSec \/ AppSync1 \/ AppIdx \/ AppIdxSync \/ AppFoot \/ Sync2
    \/ RwTmp \/ RwRename \/ RwSynced \/ Rebase \/ CvRet \/ RebaseDel \/ DropReconverge \/ PruneWal \/ PruneRest
    \/ SyncDir \/ ErrStop \/ StopEnd \/ Kill \/ Power

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------------------
(* properties *)
TypeOK == /\ walVer \in {"none", "v2", "new"} /\ nextTs \in 1..(MaxTs + 1) /\ nextTab \in 1..(MaxTab + 1)
          /\ pend \subseteq {"man", "ckpt", "wal", "x"} /\ Cardinality(unc) <= 1
          /\ ret \in {"no", "close", "conv"}
\* while running, the in-memory state holds what was acknowledged
AckedSurvive == alive => ExpOK(View(RowsOf(vlive) \cup RowsOf(pre) \cup mem))
\* recovery never gives up on a state the design produces
RecoverOpens == ~recErr
OldNeverWrong == ~alive => (OldRead.res = "err" \/ ExpOK(OldRead.vis))
NewReadsAtRest == (~alive /\ walVer = "none") => (AtRest(contC, FALSE).res = "ok" /\ ExpOK(AtRest(contC, FALSE).vis))
\* after a clean close: X.alopex alone, no sidecar, no staging file
SingleFileAtRest == (clean /\ ~alive) => (walVer = "none" /\ sst = {} /\ ~man.ex /\ ~tmp)
OldReadsAtRest == (clean /\ ~alive) => (OldRead.res = "ok" /\ ExpOK(OldRead.vis))
UniqueRest == FooterOK(contC, Len(contC)) /\ contC[Len(contC)].r = "foot" => Unique(contC[Len(contC)].live)
\* close or converge() returned success: X.alopex on the media, copied alone,
\* reads what was acknowledged when it returned
UnitCopyAfterClose ==
    (alive /\ ret # "no" /\ "x" \notin pend)
        => (AtRest(contD, FALSE).res = "ok" /\ AtRest(contD, FALSE).vis = View(csAck))
\* r18: positions never go back: the next commit is after every acknowledged one
MonoTs == alive => nextTs > MaxTsOf(acked)
\* r18: a table is owned once (by the manifest's set or by a replayed FileIngest
\* record, never both); a row is in the MemTable or in a table, not both
NoDoubleOwn == (alive /\ phase # "mig") => (pre \cap vlive = {} /\ mem \cap RowsOf(vlive) = {})
\* r19: success is returned only once it holds: X.alopex's name is durable, and
\* for converge() the durable manifest names the end of X.alopex as L
ReturnAfterDurable ==
    (alive /\ ret # "no") => (xNameD /\ "x" \notin pend /\ (ret = "conv" => manD.L = Len(contC)))
=========================================================================================
