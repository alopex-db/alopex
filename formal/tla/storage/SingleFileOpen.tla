------------------------------ MODULE SingleFileOpen ------------------------------
(***************************************************************************)
(* FM-STORAGE-002: which process may write X.alopex, how a legacy v0.8    *)
(* layout becomes the current format, and which names exist when no       *)
(* process runs. Models design rules O1-O10 of alopex-db/docs              *)
(* design/storage-layer-boundaries-design.md (r12).                        *)
(*                                                                         *)
(* One migration protocol. A rollback journal X.alopex-journal (SQLite's  *)
(* rollback-journal pattern) is written and synced before X.alopex        *)
(* changes. Then either the legacy container is adopted in place (an area *)
(* is appended after its old end and the first sector, which holds the    *)
(* 64-byte header, is rewritten) or the legacy directory is copied into   *)
(* X.alopex.new and renamed onto X.alopex. The commit point is the point  *)
(* where v0.8.17 itself retires a sidecar: X.alopex.d/lsm.wal is unlinked *)
(* and X.alopex.d/ synced. Without a live sidecar, the commit point of an *)
(* adoption is the deletion of the journal.                               *)
(*                                                                         *)
(* An old v0.8.8-v0.8.17 binary may run at the same time. It opens and    *)
(* flocks only X.alopex.lock (created if missing, never unlinked), without *)
(* waiting. With a live sidecar (lsm.wal exists) it runs on the sidecar    *)
(* and never reads X.alopex. Otherwise it discards a dead sidecar, creates *)
(* an empty one and rebuilds it from a container whose header it accepts  *)
(* and whose footer is at the end of the file, or fails there. It         *)
(* acknowledges an update after syncing its WAL; at close it writes a new *)
(* container through a temp file renamed onto X.alopex, then retires the  *)
(* sidecar. Each of its steps is durable when it finishes.                *)
(*                                                                         *)
(* Names: "X" = X.alopex, "Xnew" = X.alopex.new, "Xd" = X.alopex.d/. Each *)
(* name has what processes see (names) and what is on media (namesD);    *)
(* likewise X.alopex.lock, the journal, lsm.wal, and the first sector,    *)
(* appended area and length of the container at X. A power loss keeps or *)
(* drops each unsynced change (a rename as a whole) and may tear the      *)
(* first sector and the journal. Inode numbers are reused once no name    *)
(* and no process refers to them; cg[i] tells apart the files that had    *)
(* number i (the design compares the legacy section index and footer).    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Procs,      \* processes of the new version that may open the database
          Start,      \* "LegacyFile", "LegacyBoth", "LegacyDir", "LegacyMarker" or "New"
          MaxOpens,   \* bound on open attempts by new processes
          MaxOld,     \* bound on runs of an old v0.8.8-v0.8.17 binary
          MaxOldW,    \* bound on updates the old binary acknowledges
          MaxPower,   \* bound on power losses
          Unsafe      \* "none" or the name of one rule switched off

Names == {"X", "Xnew", "Xd"}
Extra == {"Xnew", "Xd", "J", "Lk"}     \* names other than X.alopex; J = journal, Lk = lock file
Inodes == 1..6
Gens == 1..6        \* generations of the file X.alopex.lock
Lens == {1, 2}      \* lengths of a legacy container (where its footer ends)
None == 0
Old == "old"

\* LegacyFile:   X = container                       (v0.8.8-v0.8.17, closed cleanly)
\* LegacyBoth:   X = container, Xd = live sidecar    (v0.8.8-v0.8.17, stopped while open;
\*               the sidecar deleted row 0, which the older container still holds)
\* LegacyDir:    Xd only                             (v0.8.8+, never converged)
\* LegacyMarker: X = 0-byte marker, Xd = data        (v0.8.7 and earlier)
\* New:          X = current format
InitNames ==
    CASE Start = "LegacyFile"   -> [n \in Names |-> IF n = "X" THEN 1 ELSE None]
      [] Start = "LegacyBoth"   -> [n \in Names |-> CASE n = "X" -> 1 [] n = "Xd" -> 2 [] OTHER -> None]
      [] Start = "LegacyDir"    -> [n \in Names |-> IF n = "Xd" THEN 2 ELSE None]
      [] Start = "LegacyMarker" -> [n \in Names |-> CASE n = "X" -> 1 [] n = "Xd" -> 2 [] OTHER -> None]
      [] OTHER                  -> [n \in Names |-> IF n = "X" THEN 1 ELSE None]
InitFmt ==
    [i \in Inodes |->
        CASE i = 1 /\ InitNames["X"] = 1 ->
               CASE Start = "LegacyMarker" -> "marker" [] Start = "New" -> "new" [] OTHER -> "container"
          [] i = 2 /\ InitNames["Xd"] = 2 -> "dir"
          [] OTHER -> "none"]
InitLock == IF Start \in {"LegacyFile", "LegacyBoth", "LegacyDir"} THEN 1 ELSE None

VARIABLES
    names, namesD,      \* directory entries: seen by processes / on media
    fmt, cg, flen, dat, nextCg,   \* per inode: kind, content generation, footer end, old-binary updates
    live, liveD,        \* X.alopex.d/lsm.wal exists: seen / on media
    hdr, hdrD,          \* header in the first sector of the container at X ("legacy", "new", "torn")
    sec,                \* the rest of that sector (start of the first legacy table): "ok" or "torn"
    tail, tailD,        \* the area appended after the container's old end exists
    xlen, xlenD,        \* the container's length before the appended area
    tdat, tside,        \* updates the appended area holds; it was built from a live sidecar
    jv, jD,             \* X.alopex-journal: seen / on media ("none", "valid", "garbage")
    jKind, jIno, jCg, jLen, jSide,   \* what the journal records
    lkName, lkNameD,    \* the generation of X.alopex.lock the name refers to: seen / on media
    nextGen, fdGen, lkEx, lkSh,
    st, ph, mode, tgt, newIno, exH, shH, hasLeg,
    old, oldG,          \* the old binary: state and the lock-file generation it opened
    oldAcked, nextU,    \* ghost: updates the old binary acknowledged
    acked,              \* ghost: a write in the current format was acknowledged
    why,                \* ghost: why each extra name may exist ("none", "mig", "old", "normal")
    opens, olds, power, lastExit

vars == <<names, namesD, fmt, cg, flen, dat, nextCg, live, liveD, hdr, hdrD, sec, tail, tailD,
          xlen, xlenD, tdat, tside, jv, jD, jKind, jIno, jCg, jLen, jSide, lkName, lkNameD, nextGen,
          fdGen, lkEx, lkSh, st, ph, mode, tgt, newIno, exH, shH, hasLeg, old, oldG, oldAcked, nextU,
          acked, why, opens, olds, power, lastExit>>

Files == <<fmt, cg, flen, dat, nextCg>>
XState == <<hdr, hdrD, sec, tail, tailD, xlen, xlenD, tdat, tside>>
JRec == <<jKind, jIno, jCg, jLen, jSide>>
LockFile == <<lkName, lkNameD, nextGen, fdGen, lkEx, lkSh>>
Locks == <<exH, shH, lkEx, lkSh, hasLeg, newIno>>
OldBin == <<old, oldG, oldAcked, nextU>>
Ghost == <<acked, why, opens, olds, power, lastExit>>

(* ---------------- what an opener reads ---------------- *)

Lost == [k |-> "lost", d |-> {}]
Leg(d) == [k |-> "legacy", d |-> d]
Cur(d) == [k |-> "new", d |-> d]

\* v0.8.17's rule (mod.rs L831-865): a sidecar that holds lsm.wal is the data.
LiveSide(nm, lv) == nm["Xd"] # None /\ lv

\* O7: an adoption journal belongs to the file at X when the inode number
\* and the legacy section index and footer (per-section CRC32) match. A copy
\* journal belongs to a current-format file at X.
Ident(nm) ==
    LET i == nm["X"] IN
    /\ i # None
    /\ IF jKind = "adopt"
         THEN fmt[i] = "container" /\ jIno = i /\ (jCg = cg[i] \/ Unsafe = "no_journal_ident")
         ELSE fmt[i] = "new"

\* A container without a journal of its own: a legacy header needs its
\* first sector intact and its footer at the end of the file; a new header
\* needs the appended area, which holds the sidecar's set when it was
\* built from a live sidecar, else refers to the legacy tables in place.
Plain(i, h, t, xl) ==
    IF h = "legacy" /\ sec = "ok" /\ ~t /\ xl = flen[i] THEN Leg(dat[i])
    ELSE IF h = "new" /\ t
      THEN Cur(IF tside /\ Unsafe # "keep_container_rows" THEN tdat ELSE dat[i] \cup tdat)
    ELSE Lost

\* What a rollback leaves: the saved first sector, the file cut to the
\* saved length. Readable only if that length is where the footer of the
\* content at X ends.
RolledBack(i) == IF jLen = flen[i] THEN Leg(dat[i]) ELSE Lost

View(nm, h, t, xl, j, lv) ==
    IF LiveSide(nm, lv) THEN Leg(dat[nm["Xd"]])
    ELSE IF nm["X"] = None THEN Lost
    ELSE LET i == nm["X"] IN
         CASE fmt[i] = "container" ->
                IF j = "valid" /\ jKind = "adopt" /\ Ident(nm) /\ ~jSide THEN RolledBack(i)
                ELSE Plain(i, h, t, xl)
           [] fmt[i] = "new"    -> Cur(dat[i])
           [] fmt[i] = "marker" -> IF nm["Xd"] # None THEN Leg(dat[nm["Xd"]]) ELSE Lost
           [] OTHER             -> Lost

CurView == View(names, hdr, tail, xlen, jv, live)        \* a process that opens now
DurView == View(namesD, hdrD, tailD, xlenD, jD, liveD)    \* an opener after a power loss now

(* ---------------- inode numbers ---------------- *)

Held == {tgt[p] : p \in {q \in Procs : st[q] # "idle"}} \cup {newIno[p] : p \in Procs}
        \cup {i \in Inodes : exH[i] # {} \/ shH[i] # {}}
FreeIno == Inodes \ ({names[n] : n \in Names} \cup {namesD[n] : n \in Names} \cup Held \cup {None})
Alloc == IF FreeIno = {} THEN None ELSE CHOOSE i \in FreeIno : \A k \in FreeIno : i <= k

NewFile(i, kind, d, len) ==
    /\ fmt' = [fmt EXCEPT ![i] = kind]
    /\ cg' = [cg EXCEPT ![i] = nextCg]
    /\ flen' = [flen EXCEPT ![i] = len]
    /\ dat' = [dat EXCEPT ![i] = d]
    /\ nextCg' = nextCg + 1

(* ---------------- new-version open ---------------- *)

\* O1: the lock target is X.alopex, else the legacy directory.
Target == IF names["X"] # None THEN names["X"] ELSE names["Xd"]
WStates == {"osync", "decide", "clean", "rollback", "adopt", "copy", "rw", "closing"}
Writers == {p \in Procs : st[p] \in WStates /\ mode[p] = "rw"}
Active == {p \in Procs : st[p] \in WStates \cup {"ro"}}

Exists(n, nm, j, lk) ==
    CASE n = "J" -> j # "none" [] n = "Lk" -> lk # None [] OTHER -> nm[n] # None
\* When writes start, X.alopex.new and the journal (which only a migration
\* makes) must be gone: if one still exists it was left behind by mistake
\* and loses its excuse. X.alopex.lock and X.alopex.d/ can be made at any
\* time by an old binary or by another opener's O9; SingleFileAtRest covers
\* them.
WhyAtWrite(nm, nmD, j, jd, lk, lkD) ==
    [n \in Extra |-> IF n \in {"Xnew", "J"} /\ (Exists(n, nm, j, lk) \/ Exists(n, nmD, jd, lkD))
                     THEN "normal" ELSE why[n]]

Init ==
    /\ names = InitNames /\ namesD = InitNames
    /\ fmt = InitFmt
    /\ cg = [i \in Inodes |-> IF InitFmt[i] = "none" THEN 0 ELSE i]
    /\ flen = [i \in Inodes |-> 1]
    /\ dat = [i \in Inodes |-> IF i = 1 /\ Start = "LegacyBoth" THEN {0} ELSE {}]
    /\ nextCg = 3
    /\ live = (Start \in {"LegacyBoth", "LegacyDir", "LegacyMarker"}) /\ liveD = live
    /\ hdr = "legacy" /\ hdrD = "legacy" /\ sec = "ok"
    /\ tail = FALSE /\ tailD = FALSE
    /\ xlen = 1 /\ xlenD = 1
    /\ tdat = {} /\ tside = FALSE
    /\ jv = "none" /\ jD = "none"
    /\ jKind = "adopt" /\ jIno = None /\ jCg = 0 /\ jLen = 0 /\ jSide = FALSE
    /\ lkName = InitLock /\ lkNameD = InitLock
    /\ nextGen = 2
    /\ fdGen = [p \in Procs |-> None]
    /\ lkEx = [g \in Gens |-> {}] /\ lkSh = [g \in Gens |-> {}]
    /\ st = [p \in Procs |-> "idle"]
    /\ ph = [p \in Procs |-> 0]
    /\ mode = [p \in Procs |-> "ro"]
    /\ tgt = [p \in Procs |-> None]
    /\ newIno = [p \in Procs |-> None]
    /\ exH = [i \in Inodes |-> {}]
    /\ shH = [i \in Inodes |-> {}]
    /\ hasLeg = [p \in Procs |-> FALSE]
    /\ old = "idle" /\ oldG = None /\ oldAcked = {} /\ nextU = 1
    /\ acked = FALSE
    /\ why = [n \in Extra |-> IF (n = "Xd" /\ InitNames["Xd"] # None) \/ (n = "Lk" /\ InitLock # None)
                              THEN "old" ELSE "none"]
    /\ opens = 0 /\ olds = 0 /\ power = 0
    /\ lastExit = "none"

\* Drop every lock and file descriptor of p.
Release(p) ==
    /\ exH' = [i \in Inodes |-> exH[i] \ {p}]
    /\ shH' = [i \in Inodes |-> shH[i] \ {p}]
    /\ lkEx' = [g \in Gens |-> lkEx[g] \ {p}]
    /\ lkSh' = [g \in Gens |-> lkSh[g] \ {p}]
    /\ hasLeg' = [hasLeg EXCEPT ![p] = FALSE]
    /\ newIno' = [newIno EXCEPT ![p] = None]

\* An open that ends without writing anything: it returns an error.
Abort(p) ==
    /\ st' = [st EXCEPT ![p] = "idle"]
    /\ Release(p)

Begin(p, m) ==
    /\ st[p] = "idle"
    /\ opens < MaxOpens
    /\ Target # None
    /\ st' = [st EXCEPT ![p] = "locking"]
    /\ mode' = [mode EXCEPT ![p] = m]
    /\ tgt' = [tgt EXCEPT ![p] = Target]
    /\ opens' = opens + 1
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, jv, jD, JRec, LockFile, ph, Locks,
                   OldBin, acked, why, olds, power, lastExit>>

\* O2: an exclusive lock for writing, a shared lock for reading, without
\* waiting. If the lock is taken, the open returns Locked (a retry is a new
\* Begin).
Lock(p) ==
    /\ st[p] = "locking"
    /\ LET i == tgt[p]
           free == IF mode[p] = "rw" THEN exH[i] = {} /\ shH[i] = {} ELSE exH[i] = {}
       IN IF free
            THEN /\ IF mode[p] = "rw" THEN exH' = [exH EXCEPT ![i] = {p}] /\ UNCHANGED shH
                                      ELSE shH' = [shH EXCEPT ![i] = shH[i] \cup {p}] /\ UNCHANGED exH
                 /\ st' = [st EXCEPT ![p] = "locked"]
                 /\ UNCHANGED <<lkEx, lkSh, hasLeg, newIno, lastExit>>
            ELSE Abort(p) /\ lastExit' = "other"
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, jv, jD, JRec, lkName, lkNameD, nextGen, fdGen,
                   ph, mode, tgt, OldBin, acked, why, opens, olds, power>>

\* O9: X.alopex.lock is the lock of v0.8.8-v0.8.17. While it exists, a
\* legacy directory exists or the layout is legacy, an old binary could
\* open the database, so a new process also takes that lock.
NeedLegacyLock == CurView.k = "legacy" \/ names["Xd"] # None \/ lkName # None

\* O3: after each lock the target must still be the inode at the name;
\* otherwise unlock everything and lock the new target. O9: when
\* NeedLegacyLock holds, open X.alopex.lock (created if missing), lock it
\* the same way, then recheck again.
Recheck(p) ==
    /\ st[p] = "locked"
    /\ IF Target # tgt[p] /\ Unsafe # "no_recheck"
         THEN /\ st' = [st EXCEPT ![p] = IF Target = None THEN "idle" ELSE "locking"]
              /\ tgt' = [tgt EXCEPT ![p] = Target]
              /\ Release(p)
              /\ lastExit' = IF Target = None THEN "other" ELSE lastExit
         ELSE IF NeedLegacyLock /\ ~hasLeg[p] /\ Unsafe # "no_legacy_lock"
         THEN /\ st' = [st EXCEPT ![p] = "legopen"]
              /\ UNCHANGED <<Locks, tgt, lastExit>>
         ELSE /\ st' = [st EXCEPT ![p] = IF mode[p] = "ro" THEN "ro" ELSE "osync"]
              /\ UNCHANGED <<Locks, tgt, lastExit>>
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, jv, jD, JRec, lkName, lkNameD, nextGen, fdGen,
                   ph, mode, OldBin, acked, why, opens, olds, power>>

\* Opening the name creates a new lock file only when none exists.
LegacyOpen(p) ==
    /\ st[p] = "legopen"
    /\ IF lkName = None
         THEN /\ nextGen \in Gens
              /\ lkName' = nextGen /\ nextGen' = nextGen + 1
              /\ fdGen' = [fdGen EXCEPT ![p] = nextGen]
              /\ why' = [why EXCEPT !["Lk"] = "mig"]
         ELSE /\ fdGen' = [fdGen EXCEPT ![p] = lkName]
              /\ UNCHANGED <<lkName, nextGen, why>>
    /\ st' = [st EXCEPT ![p] = "lockleg"]
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, jv, jD, JRec, lkNameD, lkEx, lkSh, ph, mode, tgt,
                   newIno, exH, shH, hasLeg, OldBin, acked, opens, olds, power, lastExit>>

\* The flock is on the file that was opened, even if it was unlinked since.
LockLegacy(p) ==
    /\ st[p] = "lockleg"
    /\ LET g == fdGen[p]
           free == IF mode[p] = "rw" THEN lkEx[g] = {} /\ lkSh[g] = {} ELSE lkEx[g] = {}
       IN IF free
            THEN /\ IF mode[p] = "rw" THEN lkEx' = [lkEx EXCEPT ![g] = {p}] /\ UNCHANGED lkSh
                                      ELSE lkSh' = [lkSh EXCEPT ![g] = lkSh[g] \cup {p}] /\ UNCHANGED lkEx
                 /\ hasLeg' = [hasLeg EXCEPT ![p] = TRUE]
                 /\ st' = [st EXCEPT ![p] = "locked"]
                 /\ UNCHANGED <<exH, shH, newIno, lastExit>>
            ELSE Abort(p) /\ lastExit' = "other"
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, jv, jD, JRec, lkName, lkNameD, nextGen, fdGen,
                   ph, mode, tgt, OldBin, acked, why, opens, olds, power>>

Goto(p, s, n) == st' = [st EXCEPT ![p] = s] /\ ph' = [ph EXCEPT ![p] = n]

\* What a writer does with the file it locked (O4-O7).
\* O10: before deciding, a writable open syncs X.alopex, X.alopex.d/ and
\* the parent directory, so that it builds only on what is on media (the
\* same reason as F8): a process that exited may have left changes in the
\* page cache that a power loss would undo after this open acts on them.
OpenSync(p) ==
    /\ st[p] = "osync"
    /\ st' = [st EXCEPT ![p] = "decide"]
    /\ IF Unsafe = "no_open_sync"
         THEN UNCHANGED <<namesD, liveD, jD, hdrD, tailD, xlenD, lkNameD>>
         ELSE /\ namesD' = names /\ liveD' = live /\ jD' = jv
              /\ hdrD' = hdr /\ tailD' = tail /\ xlenD' = xlen /\ lkNameD' = lkName
    /\ UNCHANGED <<names, Files, live, hdr, sec, tail, xlen, tdat, tside, jv, JRec, lkName, nextGen,
                   fdGen, Locks, ph, mode, tgt, OldBin, Ghost>>

Decide(p) ==
    /\ st[p] = "decide"
    /\ LET X == names["X"]
           side == LiveSide(names, live)
           legacyX == X # None /\ fmt[X] = "container" /\ Plain(X, hdr, tail, xlen).k = "legacy"
           newX == X # None /\ ((fmt[X] = "container" /\ Plain(X, hdr, tail, xlen).k = "new") \/ fmt[X] = "new")
       IN
       CASE jv = "garbage" ->
              \* O7: a journal that was never completely synced: X.alopex was
              \* not changed yet. Delete it (directory synced).
              /\ jv' = "none" /\ jD' = "none"
              /\ UNCHANGED <<st, ph>>
         [] jv = "valid" /\ ~Ident(names) ->
              \* O7: a journal of another file (the old binary replaced X.alopex).
              /\ jv' = "none" /\ jD' = "none"
              /\ UNCHANGED <<st, ph>>
         [] jv = "valid" /\ jKind = "adopt" /\ jSide /\ ~side ->
              \* lsm.wal is gone: the adoption committed. Finish it.
              /\ Goto(p, "adopt", 8) /\ UNCHANGED <<jv, jD>>
         [] jv = "valid" /\ jKind = "adopt" ->
              \* not committed: roll back first.
              /\ Goto(p, "rollback", 0) /\ UNCHANGED <<jv, jD>>
         [] jv = "valid" /\ jKind = "copy" /\ ~side ->
              \* the copy committed. Finish it.
              /\ Goto(p, "copy", 7) /\ UNCHANGED <<jv, jD>>
         [] jv = "valid" /\ jKind = "copy" ->
              \* the copy did not commit: the sidecar is the data. Copy again.
              /\ Goto(p, "copy", 0) /\ UNCHANGED <<jv, jD>>
         [] jv = "none" /\ legacyX ->
              \* O4: adopt the container in place (with or without a live sidecar).
              /\ Goto(p, "adopt", 0) /\ UNCHANGED <<jv, jD>>
         [] jv = "none" /\ side /\ (X = None \/ fmt[X] \in {"marker", "dir"}) ->
              \* O6: no container: copy the legacy directory.
              /\ Goto(p, "copy", 0) /\ UNCHANGED <<jv, jD>>
         [] jv = "none" /\ ~side /\ newX ->
              \* O5: the current format.
              /\ Goto(p, "clean", 0) /\ UNCHANGED <<jv, jD>>
         [] OTHER ->
              \* A live sidecar beside a current-format file with no journal
              \* that explains it (or no data): fail, delete nothing.
              /\ st' = [st EXCEPT ![p] = "fail"] /\ UNCHANGED <<ph, jv, jD>>
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, JRec, LockFile, mode, tgt, Locks,
                   OldBin, Ghost>>

\* A read of the journal fails (I/O error): the open fails and keeps every
\* name. Unsafe variant: treat it like a journal that was never synced.
JournalReadError(p) ==
    /\ st[p] = "decide"
    /\ jv = "valid"
    /\ IF Unsafe = "delete_unreadable"
         THEN jv' = "none" /\ jD' = "none" /\ UNCHANGED st
         ELSE st' = [st EXCEPT ![p] = "fail"] /\ UNCHANGED <<jv, jD>>
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, JRec, LockFile, ph, mode, tgt, Locks,
                   OldBin, Ghost>>

Fail(p) ==
    /\ st[p] = "fail"
    /\ Abort(p)
    /\ lastExit' = "other"
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, jv, jD, JRec, lkName, lkNameD, nextGen, fdGen,
                   ph, mode, tgt, OldBin, acked, why, opens, olds, power>>

\* The last step of O4 and O6: sync the directory, then writes start.
\* The process keeps only the lock of X.alopex.
StartWrites(p) ==
    /\ IF Unsafe = "no_dir_sync"
         THEN /\ UNCHANGED <<namesD, jD, lkNameD>>
              /\ why' = WhyAtWrite(names, namesD, jv, jD, lkName, lkNameD)
         ELSE /\ namesD' = names /\ jD' = jv /\ lkNameD' = lkName
              /\ why' = WhyAtWrite(names, names, jv, jv, lkName, lkName)
    /\ lkEx' = [g \in Gens |-> lkEx[g] \ {p}]
    /\ lkSh' = [g \in Gens |-> lkSh[g] \ {p}]
    /\ hasLeg' = [hasLeg EXCEPT ![p] = FALSE]
    /\ Goto(p, "rw", 0)

(* ---------------- O5: open of the current format ---------------- *)

\* After O10: remove an X.alopex.new (only a migration makes it; one that
\* stopped, or a power loss before the directory sync at the end of O4,
\* leaves it), sync the directory, then writes start. The process holds the
\* exclusive lock of the current-format X.alopex, so no migration runs.
\* Names an old binary left (an X.alopex.d/ without lsm.wal, X.alopex.lock)
\* are removed by close (O8).
Clean(p) ==
    /\ st[p] = "clean"
    /\ LET nm == IF Unsafe = "keep_leftover" THEN names ELSE [names EXCEPT !["Xnew"] = None]
       IN /\ names' = nm /\ namesD' = nm /\ jD' = jv /\ lkNameD' = lkName
          /\ why' = WhyAtWrite(nm, nm, jv, jv, lkName, lkName)
    /\ lkEx' = [g \in Gens |-> lkEx[g] \ {p}]
    /\ lkSh' = [g \in Gens |-> lkSh[g] \ {p}]
    /\ hasLeg' = [hasLeg EXCEPT ![p] = FALSE]
    /\ Goto(p, "rw", 0)
    /\ UNCHANGED <<lkName, Files, live, liveD, XState, jv, JRec, nextGen, fdGen, mode, tgt,
                   newIno, exH, shH, OldBin, acked, opens, olds, power, lastExit>>

(* ---------------- O7: rollback of an adoption ---------------- *)

\* 0 write the saved first sector back and cut the file to the saved length
\* 1 sync X.alopex
\* 2 delete the journal and sync the directory
Rollback(p) ==
    /\ st[p] = "rollback"
    /\ CASE ph[p] = 0 ->
              /\ hdr' = "legacy"
              /\ sec' = IF Unsafe = "journal_header_only" THEN sec ELSE "ok"
              /\ tail' = IF Unsafe = "no_truncate" THEN tail ELSE FALSE
              /\ xlen' = IF Unsafe = "no_truncate" THEN xlen ELSE jLen
              /\ ph' = [ph EXCEPT ![p] = 1]
              /\ UNCHANGED <<hdrD, tailD, xlenD, jv, jD, st>>
         [] ph[p] = 1 ->
              /\ hdrD' = hdr /\ tailD' = tail /\ xlenD' = xlen
              /\ ph' = [ph EXCEPT ![p] = 2]
              /\ UNCHANGED <<hdr, sec, tail, xlen, jv, jD, st>>
         [] ph[p] = 2 ->
              /\ jv' = "none" /\ jD' = "none"
              /\ Goto(p, "decide", 0)
              /\ UNCHANGED <<hdr, hdrD, sec, tail, tailD, xlen, xlenD>>
    /\ UNCHANGED <<names, namesD, Files, live, liveD, tdat, tside, JRec, LockFile, mode, tgt, Locks,
                   OldBin, Ghost>>

(* ---------------- O4: adoption of a container in place ---------------- *)

\*   0 write the journal: the saved first sector, the old length, the file's
\*     identity, whether a live sidecar exists
\*   1 sync the journal and the directory
\*   2 append the new area after the old end (checkpoint slots and a first
\*     checkpoint: with a live sidecar, the sidecar's set, reusing a legacy
\*     table only where it is the same table; otherwise the legacy tables)
\*   3 write the new first sector
\*   4 sync X.alopex
\*   5 with a live sidecar: unlink X.alopex.d/lsm.wal (commit point)
\*   6 sync X.alopex.d/
\*   7 (no step)
\*   8 delete the journal (commit point without a live sidecar)
\*   9 remove X.alopex.d/, X.alopex.new and X.alopex.lock
\*  10 sync the directory; writes start
Adopt(p) ==
    /\ st[p] = "adopt"
    /\ LET i == tgt[p] IN
       CASE ph[p] = 0 ->
              /\ IF Unsafe = "no_journal"
                   THEN UNCHANGED <<jv, JRec, why>>
                   ELSE /\ jv' = "valid" /\ jKind' = "adopt" /\ jIno' = i /\ jCg' = cg[i] /\ jLen' = xlen
                        /\ jSide' = LiveSide(names, live)
                        /\ why' = [why EXCEPT !["J"] = "mig"]
              /\ ph' = [ph EXCEPT ![p] = 1]
              /\ UNCHANGED <<names, namesD, live, liveD, XState, jD, lkName, lkNameD, lkEx, lkSh, hasLeg, st>>
         [] ph[p] = 1 ->
              /\ jD' = IF Unsafe = "no_journal_sync" THEN jD ELSE jv
              /\ ph' = [ph EXCEPT ![p] = 2]
              /\ UNCHANGED <<names, namesD, live, liveD, XState, jv, JRec, lkName, lkNameD, lkEx, lkSh, hasLeg,
                             st, why>>
         [] ph[p] = 2 ->
              /\ tail' = TRUE
              /\ tside' = LiveSide(names, live)
              /\ tdat' = IF LiveSide(names, live) THEN dat[names["Xd"]] ELSE {}
              /\ IF Unsafe = "drop_legacy_early"
                   THEN names' = [names EXCEPT !["Xd"] = None] /\ namesD' = [namesD EXCEPT !["Xd"] = None]
                   ELSE UNCHANGED <<names, namesD>>
              /\ ph' = [ph EXCEPT ![p] = 3]
              /\ UNCHANGED <<live, liveD, hdr, hdrD, sec, tailD, xlen, xlenD, jv, jD, JRec, lkName, lkNameD,
                             lkEx, lkSh, hasLeg, st, why>>
         [] ph[p] = 3 ->
              /\ hdr' = "new"
              /\ ph' = [ph EXCEPT ![p] = 4]
              /\ UNCHANGED <<names, namesD, live, liveD, hdrD, sec, tail, tailD, xlen, xlenD, tdat, tside,
                             jv, jD, JRec, lkName, lkNameD, lkEx, lkSh, hasLeg, st, why>>
         [] ph[p] = 4 ->
              /\ IF Unsafe = "no_sync_before_commit"
                   THEN UNCHANGED <<hdrD, tailD>>
                   ELSE hdrD' = hdr /\ tailD' = tail
              /\ ph' = [ph EXCEPT ![p] = IF jSide /\ jv = "valid" /\ Unsafe # "journal_commit" THEN 5 ELSE 8]
              /\ UNCHANGED <<names, namesD, live, liveD, hdr, sec, tail, xlen, xlenD, tdat, tside, jv, jD, JRec,
                             lkName, lkNameD, lkEx, lkSh, hasLeg, st, why>>
         [] ph[p] = 5 ->
              /\ live' = FALSE
              /\ ph' = [ph EXCEPT ![p] = 6]
              /\ UNCHANGED <<names, namesD, liveD, XState, jv, jD, JRec, lkName, lkNameD, lkEx, lkSh, hasLeg,
                             st, why>>
         [] ph[p] = 6 ->
              /\ liveD' = IF Unsafe = "no_side_sync" THEN liveD ELSE live
              /\ ph' = [ph EXCEPT ![p] = 8]
              /\ UNCHANGED <<names, namesD, live, XState, jv, jD, JRec, lkName, lkNameD, lkEx, lkSh, hasLeg,
                             st, why>>
         [] ph[p] = 8 ->
              /\ jv' = "none"
              /\ ph' = [ph EXCEPT ![p] = 9]
              /\ UNCHANGED <<names, namesD, live, liveD, XState, jD, JRec, lkName, lkNameD, lkEx, lkSh, hasLeg,
                             st, why>>
         [] ph[p] = 9 ->
              /\ names' = [names EXCEPT !["Xd"] = None, !["Xnew"] = None]
              /\ lkName' = None
              /\ ph' = [ph EXCEPT ![p] = 10]
              /\ UNCHANGED <<namesD, live, liveD, XState, jv, jD, JRec, lkNameD, lkEx, lkSh, hasLeg, st, why>>
         [] ph[p] = 10 ->
              /\ StartWrites(p)
              /\ UNCHANGED <<names, live, liveD, XState, jv, JRec, lkName>>
    /\ UNCHANGED <<Files, nextGen, fdGen, mode, tgt, newIno, exH, shH, OldBin, acked, opens, olds,
                   power, lastExit>>

(* ---------------- O6: copy of a legacy directory ---------------- *)

\*   0 build the current format under X.alopex.new from the legacy directory,
\*     sync it and the directory, lock it
\*   1 write the journal (a copy)
\*   2 sync the journal and the directory
\*   3 rename X.alopex.new onto X.alopex
\*   4 sync the directory
\*   5 unlink X.alopex.d/lsm.wal (commit point)
\*   6 sync X.alopex.d/
\*   7 delete the journal
\*   8 remove X.alopex.d/ and X.alopex.lock; keep only the lock of X.alopex
\*   9 sync the directory; writes start
Copy(p) ==
    /\ st[p] = "copy"
    /\ CASE ph[p] = 0 ->
              /\ Alloc # None
              /\ LET n == Alloc IN
                 /\ names' = [names EXCEPT !["Xnew"] = n]
                 /\ namesD' = [namesD EXCEPT !["Xnew"] = n]
                 /\ NewFile(n, "new", dat[names["Xd"]], 1)
                 /\ newIno' = [newIno EXCEPT ![p] = n]
                 /\ exH' = IF Unsafe = "no_lock_new" THEN exH ELSE [exH EXCEPT ![n] = {p}]
              /\ why' = [why EXCEPT !["Xnew"] = "mig"]
              /\ ph' = [ph EXCEPT ![p] = 1]
              /\ UNCHANGED <<live, liveD, jv, jD, JRec, lkName, lkNameD, lkEx, lkSh, hasLeg, shH, st, tgt>>
         [] ph[p] = 1 ->
              /\ jv' = "valid" /\ jKind' = "copy" /\ jSide' = TRUE
              /\ why' = [why EXCEPT !["J"] = "mig"]
              /\ ph' = [ph EXCEPT ![p] = 2]
              /\ UNCHANGED <<names, namesD, Files, live, liveD, jD, jIno, jCg, jLen, lkName, lkNameD, Locks, st, tgt>>
         [] ph[p] = 2 ->
              /\ jD' = jv
              /\ ph' = [ph EXCEPT ![p] = 3]
              /\ UNCHANGED <<names, namesD, Files, live, liveD, jv, JRec, lkName, lkNameD, Locks, st, tgt, why>>
         [] ph[p] = 3 ->
              /\ names["Xnew"] = newIno[p]
              /\ names' = [names EXCEPT !["X"] = newIno[p], !["Xnew"] = None]
              /\ ph' = [ph EXCEPT ![p] = 4]
              /\ UNCHANGED <<namesD, Files, live, liveD, jv, jD, JRec, lkName, lkNameD, Locks, st, tgt, why>>
         [] ph[p] = 4 ->
              /\ namesD' = IF Unsafe = "no_rename_sync" THEN namesD ELSE names
              /\ ph' = [ph EXCEPT ![p] = 5]
              /\ UNCHANGED <<names, Files, live, liveD, jv, jD, JRec, lkName, lkNameD, Locks, st, tgt, why>>
         [] ph[p] = 5 ->
              /\ live' = FALSE
              /\ ph' = [ph EXCEPT ![p] = 6]
              /\ UNCHANGED <<names, namesD, Files, liveD, jv, jD, JRec, lkName, lkNameD, Locks, st, tgt, why>>
         [] ph[p] = 6 ->
              /\ liveD' = IF Unsafe = "no_side_sync" THEN liveD ELSE live
              /\ ph' = [ph EXCEPT ![p] = 7]
              /\ UNCHANGED <<names, namesD, Files, live, jv, jD, JRec, lkName, lkNameD, Locks, st, tgt, why>>
         [] ph[p] = 7 ->
              /\ jv' = "none"
              /\ ph' = [ph EXCEPT ![p] = 8]
              /\ UNCHANGED <<names, namesD, Files, live, liveD, jD, JRec, lkName, lkNameD, Locks, st, tgt, why>>
         [] ph[p] = 8 ->
              /\ names' = [names EXCEPT !["Xd"] = None]
              /\ lkName' = None
              /\ IF newIno[p] # None
                   THEN /\ exH' = [i \in Inodes |-> IF i = newIno[p] THEN exH[i] ELSE exH[i] \ {p}]
                        /\ tgt' = [tgt EXCEPT ![p] = newIno[p]]
                        /\ newIno' = [newIno EXCEPT ![p] = None]
                   ELSE UNCHANGED <<exH, tgt, newIno>>
              /\ ph' = [ph EXCEPT ![p] = 9]
              /\ UNCHANGED <<namesD, Files, live, liveD, jv, jD, JRec, lkNameD, lkEx, lkSh, hasLeg, shH, st, why>>
         [] ph[p] = 9 ->
              /\ StartWrites(p)
              /\ UNCHANGED <<names, Files, live, liveD, jv, JRec, lkName, tgt, exH, shH, newIno>>
    /\ UNCHANGED <<XState, nextGen, fdGen, mode, OldBin, acked, opens, olds, power, lastExit>>

\* Unsafe variant: remove the legacy directory before the commit point.
DropEarly(p) ==
    /\ Unsafe = "drop_legacy_early"
    /\ st[p] = "copy" /\ ph[p] \in 3..5
    /\ names' = [names EXCEPT !["Xd"] = None]
    /\ namesD' = [namesD EXCEPT !["Xd"] = None]
    /\ UNCHANGED <<Files, live, liveD, XState, jv, jD, JRec, LockFile, st, ph, mode, tgt, Locks,
                   OldBin, Ghost>>

(* ---------------- writes, close, faults ---------------- *)

\* A writer acknowledges a write in the current format (FM-STORAGE-001
\* makes it durable inside X.alopex before the acknowledgement).
Write(p) ==
    /\ st[p] = "rw"
    /\ ~acked
    /\ acked' = TRUE
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, jv, jD, JRec, LockFile, st, ph, mode, tgt, Locks,
                   OldBin, why, opens, olds, power, lastExit>>

\* O8 (writers only): close checkpoints inside X.alopex (FM-STORAGE-001).
\* Then, if the layout is the current format and no live sidecar exists:
\* when X.alopex.lock exists, try it exclusively without waiting; on success
\* remove an X.alopex.d/ without lsm.wal and X.alopex.lock; on failure (an
\* old binary holds it) leave both, the next writer's close removes them. When no
\* X.alopex.lock exists, remove an X.alopex.d/ without lsm.wal (an old
\* binary that locked an unlinked lock file left it). Sync the directory.
Tidy(p) ==
    /\ mode[p] = "rw" /\ Unsafe # "keep_old_lock"
    /\ CurView.k = "new" /\ ~LiveSide(names, live)
    /\ IF lkName # None THEN lkEx[lkName] \subseteq {p} /\ lkSh[lkName] \subseteq {p}
                        ELSE names["Xd"] # None

Close(p) ==
    /\ st[p] \in {"rw", "ro"}
    /\ IF Tidy(p)
         THEN /\ names' = [names EXCEPT !["Xd"] = None]
              /\ lkName' = None
              /\ st' = [st EXCEPT ![p] = "closing"]
              \* it keeps the lock on the unlinked lock file until it exits
              /\ lkEx' = IF lkName # None THEN [lkEx EXCEPT ![lkName] = {p}] ELSE lkEx
              \* ghost: any other exit before Closing overwrites "tidy"
              /\ lastExit' = "tidy"
              /\ UNCHANGED <<exH, shH, lkSh, hasLeg, newIno>>
         ELSE /\ Abort(p)
              /\ lastExit' = IF mode[p] = "rw" THEN "clean" ELSE "other"
              /\ UNCHANGED <<names, lkName>>
    /\ UNCHANGED <<namesD, Files, live, liveD, XState, jv, jD, JRec, lkNameD, nextGen, fdGen, ph, mode, tgt,
                   OldBin, acked, why, opens, olds, power>>

Closing(p) ==
    /\ st[p] = "closing"
    /\ namesD' = names /\ lkNameD' = lkName
    /\ Abort(p)
    \* SingleFileAtRest promises one file only if nothing else exited (an old
    \* binary may have made X.alopex.lock) after this close began to tidy.
    /\ lastExit' = IF lastExit = "tidy" THEN "clean" ELSE lastExit
    /\ UNCHANGED <<names, Files, live, liveD, XState, jv, jD, JRec, lkName, nextGen, fdGen, ph, mode, tgt,
                   OldBin, acked, why, opens, olds, power>>

\* A process exit at any point: the OS drops its locks; names and the page
\* cache stay.
Crash(p) ==
    /\ st[p] # "idle"
    /\ Abort(p)
    /\ lastExit' = "crash"
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, jv, jD, JRec, lkName, lkNameD, nextGen, fdGen,
                   ph, mode, tgt, OldBin, acked, why, opens, olds, power>>

(* ---------------- an old v0.8.8-v0.8.17 binary ---------------- *)

\* lock.rs: open X.alopex.lock, creating it when the name is absent.
OldOpenLock ==
    /\ old = "idle"
    /\ olds < MaxOld
    /\ LET g == IF lkName = None THEN nextGen ELSE lkName IN
       /\ g \in Gens
       /\ IF lkName = None
            THEN /\ lkName' = g /\ lkNameD' = g /\ nextGen' = nextGen + 1
                 /\ why' = [why EXCEPT !["Lk"] = "old"]
            ELSE UNCHANGED <<lkName, lkNameD, nextGen, why>>
       /\ oldG' = g
    /\ old' = "opened"
    /\ olds' = olds + 1
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, jv, jD, JRec, fdGen, lkEx, lkSh, st, ph, mode,
                   tgt, Locks, oldAcked, nextU, acked, opens, power, lastExit>>

\* flock without waiting; if it is taken the open fails and the binary
\* exits (the lock file stays).
OldFlock ==
    /\ old = "opened"
    /\ IF lkEx[oldG] = {} /\ lkSh[oldG] = {}
         THEN /\ lkEx' = [lkEx EXCEPT ![oldG] = {Old}]
              /\ old' = "locked"
              /\ UNCHANGED lastExit
         ELSE /\ old' = "idle"
              /\ lastExit' = "old"
              /\ UNCHANGED lkEx
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, jv, jD, JRec, lkName, lkNameD, nextGen, fdGen,
                   lkSh, st, ph, mode, tgt, newIno, exH, shH, hasLeg, oldG, oldAcked, nextU, acked, why,
                   opens, olds, power>>

\* mod.rs L831-865: a live sidecar is the data; with a 0-byte marker the
\* directory is the data. Otherwise discard a dead sidecar, create an empty
\* one, and rebuild it from a container whose header it accepts and whose
\* footer is at the end of the file (reader.rs L155-174; it ignores
\* X.alopex-journal); else fail there, leaving the empty sidecar.
OldStart ==
    /\ old = "locked"
    /\ LET X == names["X"] IN
       CASE LiveSide(names, live) \/ (X # None /\ fmt[X] = "marker" /\ names["Xd"] # None) ->
              /\ old' = "rw"
              /\ live' = TRUE /\ liveD' = TRUE
              /\ UNCHANGED <<names, namesD, Files, why>>
         [] X # None /\ fmt[X] \in {"container", "new"} /\ Alloc # None ->
              LET d == Alloc
                  ok == fmt[X] = "container" /\ hdr = "legacy" /\ sec = "ok" /\ ~tail /\ xlen = flen[X]
              IN
              /\ names' = [names EXCEPT !["Xd"] = d]
              /\ namesD' = [namesD EXCEPT !["Xd"] = d]
              /\ NewFile(d, "dir", IF ok THEN dat[X] ELSE {}, 1)
              /\ live' = ok /\ liveD' = ok
              /\ old' = IF ok THEN "rw" ELSE "failing"
              /\ why' = [why EXCEPT !["Xd"] = "old"]
         [] OTHER ->
              /\ old' = "failing"
              /\ UNCHANGED <<names, namesD, Files, live, liveD, why>>
    /\ UNCHANGED <<XState, jv, jD, JRec, LockFile, st, ph, mode, tgt, Locks, oldG, oldAcked,
                   nextU, acked, opens, olds, power, lastExit>>

\* It acknowledges an update once its WAL in the sidecar is synced.
OldWrite ==
    /\ old = "rw"
    /\ nextU <= MaxOldW
    /\ names["Xd"] # None
    /\ dat' = [dat EXCEPT ![names["Xd"]] = dat[names["Xd"]] \cup {nextU}]
    /\ oldAcked' = oldAcked \cup {nextU}
    /\ nextU' = nextU + 1
    /\ UNCHANGED <<names, namesD, fmt, cg, flen, nextCg, live, liveD, XState, jv, jD, JRec, LockFile, st, ph,
                   mode, tgt, Locks, old, oldG, acked, why, opens, olds, power, lastExit>>

\* container.rs L297, L385, L591-616: at close it writes a new container to
\* a temp file, syncs it, renames it onto X.alopex, syncs the directory;
\* then unlinks lsm.wal, syncs, and removes the sidecar.
OldClose ==
    /\ old = "rw"
    /\ names["Xd"] # None
    /\ Alloc # None
    /\ LET n == Alloc IN
       \E len \in Lens :
         /\ NewFile(n, "container", dat[names["Xd"]], len)
         /\ names' = [names EXCEPT !["X"] = n, !["Xd"] = None]
         /\ namesD' = [namesD EXCEPT !["X"] = n, !["Xd"] = None]
         /\ xlen' = len /\ xlenD' = len
    /\ live' = FALSE /\ liveD' = FALSE
    /\ hdr' = "legacy" /\ hdrD' = "legacy" /\ sec' = "ok" /\ tail' = FALSE /\ tailD' = FALSE
    /\ tdat' = {} /\ tside' = FALSE
    /\ old' = "idle" /\ lkEx' = [g \in Gens |-> lkEx[g] \ {Old}]
    /\ lastExit' = "old"
    /\ UNCHANGED <<jv, jD, JRec, lkName, lkNameD, nextGen, fdGen, lkSh, st, ph, mode, tgt, newIno, exH, shH,
                   hasLeg, oldG, oldAcked, nextU, acked, why, opens, olds, power>>

\* It exits after a failed open, or stops at any point while it runs.
OldExit ==
    /\ old \in {"opened", "locked", "rw", "failing"}
    /\ old' = "idle" /\ lkEx' = [g \in Gens |-> lkEx[g] \ {Old}]
    /\ lastExit' = "old"
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, jv, jD, JRec, lkName, lkNameD, nextGen, fdGen,
                   lkSh, st, ph, mode, tgt, newIno, exH, shH, hasLeg, oldG, oldAcked, nextU, acked, why,
                   opens, olds, power>>

(* ---------------- power loss ---------------- *)

Pick(d, v) == IF d = v THEN {d} ELSE {d, v}

\* Every process stops. Each unsynced change is kept or dropped; the rename
\* of X.alopex.new onto X.alopex is kept or dropped as a whole; an unsynced
\* first sector may be torn (the header and the start of the first legacy
\* table with it), and so may an unsynced journal.
PowerLoss ==
    /\ power < MaxPower
    /\ \E h \in (IF hdr = hdrD THEN {hdrD} ELSE {hdrD, hdr, "torn"}),
          t \in Pick(tailD, tail),
          xl \in Pick(xlenD, xlen),
          j \in (IF jv = jD THEN {jD} ELSE {jD, jv} \cup (IF jv = "valid" THEN {"garbage"} ELSE {})),
          lv \in Pick(liveD, live),
          lk \in Pick(lkNameD, lkName),
          rx \in (IF names["X"] = namesD["X"] /\ names["Xnew"] = namesD["Xnew"] THEN {TRUE} ELSE BOOLEAN),
          xd \in Pick(namesD["Xd"], names["Xd"]) :
         LET nm == [n \in Names |-> CASE n = "Xd" -> xd
                                      [] OTHER -> IF rx THEN names[n] ELSE namesD[n]]
         IN
         /\ names' = nm /\ namesD' = nm
         /\ hdr' = h /\ hdrD' = h
         /\ sec' = IF h = "torn" THEN "torn" ELSE sec
         /\ tail' = t /\ tailD' = t
         /\ xlen' = xl /\ xlenD' = xl
         /\ jv' = j /\ jD' = j
         /\ live' = lv /\ liveD' = lv
         /\ lkName' = lk /\ lkNameD' = lk
    /\ st' = [p \in Procs |-> "idle"]
    /\ newIno' = [p \in Procs |-> None]
    /\ exH' = [i \in Inodes |-> {}]
    /\ shH' = [i \in Inodes |-> {}]
    /\ lkEx' = [g \in Gens |-> {}] /\ lkSh' = [g \in Gens |-> {}]
    /\ hasLeg' = [p \in Procs |-> FALSE]
    /\ old' = "idle"
    /\ lastExit' = IF (\E p \in Procs : st[p] # "idle") \/ old # "idle" THEN "crash" ELSE lastExit
    /\ power' = power + 1
    /\ UNCHANGED <<Files, tdat, tside, JRec, nextGen, fdGen, ph, mode, tgt, oldG, oldAcked,
                   nextU, acked, why, opens, olds>>

Next ==
    \/ \E p \in Procs :
        \/ Begin(p, "rw") \/ Begin(p, "ro") \/ Lock(p) \/ Recheck(p) \/ LegacyOpen(p) \/ LockLegacy(p)
        \/ OpenSync(p) \/ Decide(p) \/ JournalReadError(p) \/ Fail(p) \/ Clean(p) \/ Rollback(p) \/ Adopt(p)
        \/ Copy(p) \/ DropEarly(p) \/ Write(p) \/ Close(p) \/ Closing(p) \/ Crash(p)
    \/ OldOpenLock \/ OldFlock \/ OldStart \/ OldWrite \/ OldClose \/ OldExit
    \/ PowerLoss

Spec == Init /\ [][Next]_vars

(* ---------------- properties ---------------- *)

TypeOK ==
    /\ names \in [Names -> Inodes \cup {None}] /\ namesD \in [Names -> Inodes \cup {None}]
    /\ hdr \in {"legacy", "new", "torn"} /\ hdrD \in {"legacy", "new", "torn"} /\ sec \in {"ok", "torn"}
    /\ tail \in BOOLEAN /\ tailD \in BOOLEAN /\ live \in BOOLEAN /\ liveD \in BOOLEAN
    /\ jv \in {"none", "valid", "garbage"} /\ jD \in {"none", "valid", "garbage"}
    /\ st \in [Procs -> {"idle", "locking", "locked", "legopen", "lockleg", "osync", "decide", "fail", "clean",
                         "rollback", "adopt", "copy", "rw", "ro", "closing"}]
    /\ old \in {"idle", "opened", "locked", "rw", "failing"}
    /\ why \in [Extra -> {"none", "mig", "old", "normal"}]
    /\ lastExit \in {"none", "clean", "crash", "old", "other", "tidy"}

\* One process at a time writes the database.
OneWriter == Cardinality(Writers) <= 1
\* A writer holds the exclusive lock of the file it works on.
WriterHoldsLock == \A p \in Writers : p \in exH[tgt[p]]
\* A writer writes the file that X.alopex names, never an unlinked one.
WriterOnLiveFile == \A p \in Procs : st[p] = "rw" => tgt[p] = names["X"]
\* No reader shares the live file with a writer.
NoReaderBesideWriter ==
    \A p, q \in Procs : (st[p] = "rw" /\ st[q] = "ro") => tgt[q] # tgt[p]
\* While an old binary runs on the data, no new process reads or writes it.
OldAlone == old = "rw" => Active = {}
\* An old binary writes only while the layout is legacy: never after the
\* commit point (the reviewer's NoOldRWAfterPublication).
OldOnlyOnLegacy == old = "rw" => CurView.k = "legacy"
\* The data can always be read: by a process that opens now, and by one
\* that opens after a power loss at this moment.
DataReachable == CurView.k # "lost" /\ DurView.k # "lost"
\* An acknowledged write in the current format is never rolled back.
AckedSurvive == acked => (CurView.k = "new" /\ DurView.k = "new")
\* Every update the old binary acknowledged is in what either opener reads.
OldAckedReadable == oldAcked \subseteq CurView.d /\ oldAcked \subseteq DurView.d
\* A row the live sidecar deleted does not come back from the older container.
NoResurrection == 0 \notin CurView.d /\ 0 \notin DurView.d
\* When no process runs and the last one to exit was a writer of the new
\* version that closed cleanly, only X.alopex exists, on media too. (A
\* reader, an open that failed and an old binary promise nothing about
\* names: while legacy names exist they may add X.alopex.lock, as v0.8.17
\* does, and the next writer's close removes them.)
AtRest == (\A p \in Procs : st[p] = "idle") /\ old = "idle"
SingleFileAtRest ==
    (AtRest /\ lastExit = "clean")
        => /\ names["X"] # None /\ names["Xnew"] = None /\ names["Xd"] = None
           /\ namesD = names /\ jv = "none" /\ jD = "none" /\ lkName = None /\ lkNameD = None
\* The next open never finds a live v0.8.17 sidecar beside a new-format
\* X.alopex without a journal that explains it (an open that must fail).
NewFmt(nm, h) == nm["X"] # None /\ (fmt[nm["X"]] = "new" \/ (fmt[nm["X"]] = "container" /\ h = "new"))
NoStrandedSidecar ==
    /\ ~(LiveSide(names, live) /\ NewFmt(names, hdr) /\ jv # "valid")
    /\ ~(LiveSide(namesD, liveD) /\ NewFmt(namesD, hdrD) /\ jD # "valid")
\* When no process runs, every other name that exists was left by a
\* migration that stopped before its end, or made by an old binary.
LeftoversExplained ==
    AtRest => \A n \in Extra : (Exists(n, names, jv, lkName) \/ Exists(n, namesD, jD, lkNameD))
                                  => why[n] \in {"mig", "old"}
=============================================================================
