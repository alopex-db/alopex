------------------------------ MODULE SingleFileOpen ------------------------------
(***************************************************************************)
(* FM-STORAGE-002: which process may write X.alopex, how a legacy v0.8    *)
(* layout becomes the current format, and which names exist when no       *)
(* process runs. Models design rules O1-O9 of alopex-db/docs               *)
(* design/storage-layer-boundaries-design.md (r11).                        *)
(*                                                                         *)
(* A legacy single-file container (v0.8.8-v0.8.17) is adopted in place:   *)
(* its tables stay where they are, a new area is appended after its old   *)
(* end, and the 64-byte header at offset 0 is rewritten. A rollback       *)
(* journal X.alopex-journal (the SQLite rollback-journal pattern) holds   *)
(* the old length, the old header and the container's inode; deleting it *)
(* is the commit point. A legacy directory without a container is copied *)
(* into X.alopex.new and renamed onto X.alopex.                           *)
(*                                                                         *)
(* An old v0.8.8-v0.8.17 binary may run at the same time. It locks only   *)
(* X.alopex.lock, runs on a live sidecar X.alopex.d/ or rebuilds one from *)
(* a readable container, and at close writes a new container through a   *)
(* temp file renamed onto X.alopex and removes the sidecar. It leaves     *)
(* X.alopex.lock on disk. A lock file is modeled by generation: a flock  *)
(* is on the file a process opened, which may since have been unlinked,  *)
(* and opening the name when it is absent creates a new file.             *)
(*                                                                         *)
(* Names: "X" = X.alopex, "Xnew" = X.alopex.new, "Xd" = X.alopex.d/.       *)
(* The header and appended area of the container at X, and the journal,   *)
(* are modeled as page cache and media. Power loss may keep, drop or tear *)
(* every unsynced change to them.                                         *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Procs,      \* processes of the new version that may open the database
          Start,      \* "LegacyFile", "LegacyBoth", "LegacyDir", "LegacyMarker" or "New"
          MaxOpens,   \* bound on open attempts by new processes
          MaxOld,     \* bound on open attempts by an old v0.8.8-v0.8.17 process
          MaxPower,   \* bound on power losses
          Unsafe      \* "none" or the name of one rule switched off

Names == {"X", "Xnew", "Xd"}
Inodes == 1..9
Gens == 1..6        \* generations of X.alopex.lock
None == 0
Old == "old"

\* LegacyFile:   X = container                       (v0.8.8-v0.8.17, closed cleanly)
\* LegacyBoth:   X = container, Xd = live sidecar    (v0.8.8-v0.8.17, stopped while open)
\* LegacyDir:    Xd only                             (v0.8.8+, never converged)
\* LegacyMarker: X = 0-byte marker, Xd = data        (v0.8.7 and earlier)
\* New:          X = current format
InitNames ==
    CASE Start = "LegacyFile"   -> [n \in Names |-> IF n = "X" THEN 1 ELSE None]
      [] Start = "LegacyBoth"   -> [n \in Names |-> CASE n = "X" -> 1 [] n = "Xd" -> 2 [] OTHER -> None]
      [] Start = "LegacyDir"    -> [n \in Names |-> IF n = "Xd" THEN 2 ELSE None]
      [] Start = "LegacyMarker" -> [n \in Names |-> CASE n = "X" -> 3 [] n = "Xd" -> 2 [] OTHER -> None]
      [] OTHER                  -> [n \in Names |-> IF n = "X" THEN 4 ELSE None]
InitFmt == [i \in Inodes |-> CASE i = 1 -> "container" [] i = 2 -> "dir"
                                [] i = 3 -> "marker" [] i = 4 -> "new" [] OTHER -> "none"]

VARIABLES
    names, fmt, nextIno,
    live,           \* the sidecar holds a WAL, so v0.8.17 treats it as the data
    hdr, hdrD,      \* header of the container at X: page cache / media ("legacy", "new", "torn")
    tail, tailD,    \* area appended after that container's old end: page cache / media
    jv, jD,         \* X.alopex-journal: what processes see / media ("none", "valid", "garbage")
    jIno,           \* the container inode the journal records
    lkName,         \* the generation of X.alopex.lock that the name refers to, or None
    nextGen,        \* the generation a new X.alopex.lock gets
    fdGen,          \* the generation of X.alopex.lock each new process opened
    lkEx, lkSh,     \* holders of the flock on each generation of X.alopex.lock
    st, ph, mode, tgt, newIno, exH, shH, hasLeg,
    old,            \* the old process: "idle" or "rw"
    acked,          \* ghost: a write in the current format was acknowledged
    opens, olds, power, lastExit

vars == <<names, fmt, nextIno, live, hdr, hdrD, tail, tailD, jv, jD, jIno,
          lkName, nextGen, fdGen, lkEx, lkSh,
          st, ph, mode, tgt, newIno, exH, shH, hasLeg, old, acked, opens, olds, power, lastExit>>

Disk == <<hdr, hdrD, tail, tailD, jv, jD, jIno>>
LegLock == <<lkName, nextGen, fdGen, lkEx, lkSh>>

(* ---------------- what an opener can read ---------------- *)

\* The legacy data as v0.8.17 reads it: a live sidecar wins, else the container.
LegacyOk(n) == live => n["Xd"] # None

\* The container without a journal of its own: a legacy header needs the
\* old footer at the end of the file; a new header needs the appended area.
Plain(n, h, t) ==
    CASE h = "legacy" -> IF ~t /\ LegacyOk(n) THEN "legacy" ELSE "lost"
      [] h = "new"    -> IF t THEN "new" ELSE "lost"
      [] OTHER        -> "lost"

\* O7: a valid journal that records this container means the adoption did
\* not commit: read the legacy data with the old length and header kept in
\* the journal. Any other journal is ignored: one that is not valid was
\* never synced, and one for another inode is stale.
ContainerView(n, h, t, j) ==
    IF j = "valid" /\ jIno = n["X"]
      THEN IF LegacyOk(n) THEN "legacy" ELSE "lost"
      ELSE Plain(n, h, t)

View(n, h, t, j) ==
    IF n["X"] = None
      THEN IF n["Xd"] # None THEN "legacy" ELSE "lost"
      ELSE CASE fmt[n["X"]] = "container" -> ContainerView(n, h, t, j)
             [] fmt[n["X"]] = "new"       -> "new"
             [] fmt[n["X"]] = "marker"    -> IF n["Xd"] # None THEN "legacy" ELSE "lost"
             [] OTHER                     -> "lost"

CurView == View(names, hdr, tail, jv)      \* what a process that opens now reads
DurView == View(names, hdrD, tailD, jD)    \* what an opener reads after power loss now

(* ---------------- new-version open ---------------- *)

\* O1: the lock target is X.alopex, else the legacy directory.
Target == IF names["X"] # None THEN names["X"] ELSE names["Xd"]
Writers == {p \in Procs : st[p] \in {"rollback", "adopt", "build", "built", "renamed", "rw"}
                          \/ (st[p] = "decide" /\ mode[p] = "rw")}
Active == {p \in Procs : st[p] \in {"decide", "rollback", "adopt", "build", "built",
                                    "renamed", "rw", "ro"}}

Init ==
    /\ names = InitNames
    /\ fmt = InitFmt
    /\ nextIno = 5
    /\ live = (Start \in {"LegacyBoth", "LegacyDir", "LegacyMarker"})
    /\ hdr = "legacy" /\ hdrD = "legacy"
    /\ tail = FALSE /\ tailD = FALSE
    /\ jv = "none" /\ jD = "none" /\ jIno = None
    /\ lkName = IF Start \in {"LegacyFile", "LegacyBoth", "LegacyDir"} THEN 1 ELSE None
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
    /\ old = "idle"
    /\ acked = FALSE
    /\ opens = 0 /\ olds = 0 /\ power = 0
    /\ lastExit = "none"

Begin(p, m) ==
    /\ st[p] = "idle"
    /\ opens < MaxOpens
    /\ Target # None
    /\ st' = [st EXCEPT ![p] = "locking"]
    /\ mode' = [mode EXCEPT ![p] = m]
    /\ tgt' = [tgt EXCEPT ![p] = Target]
    /\ opens' = opens + 1
    /\ UNCHANGED <<names, fmt, nextIno, live, Disk, LegLock, ph, newIno, exH, shH, hasLeg,
                   old, acked, olds, power, lastExit>>

\* O2: an exclusive lock for writing, a shared lock for reading; wait otherwise.
Lock(p) ==
    /\ st[p] = "locking"
    /\ LET i == tgt[p] IN
       IF mode[p] = "rw"
         THEN /\ exH[i] = {} /\ shH[i] = {}
              /\ exH' = [exH EXCEPT ![i] = {p}]
              /\ UNCHANGED shH
         ELSE /\ exH[i] = {}
              /\ shH' = [shH EXCEPT ![i] = shH[i] \cup {p}]
              /\ UNCHANGED exH
    /\ st' = [st EXCEPT ![p] = "locked"]
    /\ UNCHANGED <<names, fmt, nextIno, live, Disk, LegLock, ph, mode, tgt, newIno, hasLeg,
                   old, acked, opens, olds, power, lastExit>>

Release(p) ==
    /\ exH' = [i \in Inodes |-> exH[i] \ {p}]
    /\ shH' = [i \in Inodes |-> shH[i] \ {p}]
    /\ lkEx' = [g \in Gens |-> lkEx[g] \ {p}]
    /\ lkSh' = [g \in Gens |-> lkSh[g] \ {p}]
    /\ hasLeg' = [hasLeg EXCEPT ![p] = FALSE]

\* O9: X.alopex.lock is the lock of v0.8.8-v0.8.17. While it exists, a
\* legacy directory exists or the layout is legacy, an old binary could
\* open the database, so a new process also takes that lock.
NeedLegacyLock == CurView = "legacy" \/ names["Xd"] # None \/ lkName # None

\* O3: after each lock, the target must still be the inode at the name;
\* otherwise unlock everything and lock the new target.
\* O9: when NeedLegacyLock holds, open X.alopex.lock (created if missing),
\* lock it the same way, then recheck again.
Recheck(p) ==
    /\ st[p] = "locked"
    /\ IF Target # tgt[p] /\ Unsafe # "no_recheck"
         THEN /\ st' = [st EXCEPT ![p] = IF Target = None THEN "idle" ELSE "locking"]
              /\ tgt' = [tgt EXCEPT ![p] = Target]
              /\ Release(p)
         ELSE IF NeedLegacyLock /\ ~hasLeg[p] /\ Unsafe # "no_legacy_lock"
         THEN /\ st' = [st EXCEPT ![p] = "legopen"]
              /\ UNCHANGED <<exH, shH, lkEx, lkSh, hasLeg, tgt>>
         ELSE /\ st' = [st EXCEPT ![p] = IF mode[p] = "ro" THEN "ro" ELSE "decide"]
              /\ UNCHANGED <<exH, shH, lkEx, lkSh, hasLeg, tgt>>
    /\ UNCHANGED <<names, fmt, nextIno, live, Disk, lkName, nextGen, fdGen, ph, mode, newIno,
                   old, acked, opens, olds, power, lastExit>>

\* Opening the name creates a new lock file only when none exists.
LegacyOpen(p) ==
    /\ st[p] = "legopen"
    /\ IF lkName = None
         THEN /\ nextGen \in Gens
              /\ lkName' = nextGen /\ nextGen' = nextGen + 1
              /\ fdGen' = [fdGen EXCEPT ![p] = nextGen]
         ELSE /\ fdGen' = [fdGen EXCEPT ![p] = lkName]
              /\ UNCHANGED <<lkName, nextGen>>
    /\ st' = [st EXCEPT ![p] = "lockleg"]
    /\ UNCHANGED <<names, fmt, nextIno, live, Disk, lkEx, lkSh, ph, mode, tgt, newIno, exH, shH,
                   hasLeg, old, acked, opens, olds, power, lastExit>>

\* The flock is on the file that was opened, even if it was unlinked since.
LockLegacy(p) ==
    /\ st[p] = "lockleg"
    /\ LET g == fdGen[p] IN
       IF mode[p] = "rw"
         THEN /\ lkEx[g] = {} /\ lkSh[g] = {}
              /\ lkEx' = [lkEx EXCEPT ![g] = {p}] /\ UNCHANGED lkSh
         ELSE /\ lkEx[g] = {}
              /\ lkSh' = [lkSh EXCEPT ![g] = lkSh[g] \cup {p}] /\ UNCHANGED lkEx
    /\ hasLeg' = [hasLeg EXCEPT ![p] = TRUE]
    /\ st' = [st EXCEPT ![p] = "locked"]
    /\ UNCHANGED <<names, fmt, nextIno, live, Disk, lkName, nextGen, fdGen, ph, mode, tgt, newIno,
                   exH, shH, old, acked, opens, olds, power, lastExit>>

\* What a writer does with the file it locked.
Decide(p) ==
    /\ st[p] = "decide"
    /\ LET i == tgt[p] IN
       CASE fmt[i] = "container" /\ jv = "valid" /\ (jIno = i \/ Unsafe = "no_journal_ident") ->
              \* O7: a hot journal of this container is rolled back first.
              /\ st' = [st EXCEPT ![p] = "rollback"] /\ ph' = [ph EXCEPT ![p] = 0]
              /\ UNCHANGED <<names, live, Disk, LegLock, hasLeg>>
         [] fmt[i] = "container" /\ (jv = "garbage" \/ (jv = "valid" /\ jIno # i)) ->
              \* O7: a journal that is not valid, or that records another
              \* inode, is deleted (directory synced) without a rollback.
              /\ jv' = "none" /\ jD' = "none" /\ jIno' = None
              /\ UNCHANGED <<names, live, hdr, hdrD, tail, tailD, LegLock, hasLeg, st, ph>>
         [] fmt[i] = "container" /\ jv = "none" /\ hdr = "legacy" /\ ~tail ->
              \* O4: adopt the container in place.
              /\ st' = [st EXCEPT ![p] = "adopt"] /\ ph' = [ph EXCEPT ![p] = 0]
              /\ UNCHANGED <<names, live, Disk, LegLock, hasLeg>>
         [] fmt[i] \in {"dir", "marker"} ->
              \* O6: a legacy directory has no container to adopt: copy it.
              /\ st' = [st EXCEPT ![p] = "build"]
              /\ UNCHANGED <<names, live, Disk, LegLock, hasLeg, ph>>
         [] (fmt[i] = "container" /\ jv = "none" /\ hdr = "new" /\ tail) \/ fmt[i] = "new" ->
              \* O5: sync the directory first, so that a journal deleted by an
              \* earlier process stays deleted; then leftovers of an
              \* interrupted import go, under the lock, and writes start.
              /\ jD' = IF Unsafe = "no_open_dir_sync" THEN jD ELSE jv
              /\ names' = [names EXCEPT !["Xnew"] = None, !["Xd"] = None]
              /\ live' = FALSE
              /\ lkName' = None
              /\ st' = [st EXCEPT ![p] = "rw"]
              /\ UNCHANGED <<hdr, hdrD, tail, tailD, jv, jIno, nextGen, fdGen, lkEx, lkSh, hasLeg, ph>>
         [] OTHER -> FALSE
    /\ UNCHANGED <<fmt, nextIno, mode, tgt, newIno, exH, shH, old, acked, opens, olds, power, lastExit>>

(* ---------------- O7: rollback of a hot journal ---------------- *)

\* Write the old header back and cut the file to its old length, sync the
\* file, then delete the journal and sync the directory. Applied to another
\* inode than the journal records, this destroys that file.
Rollback(p) ==
    /\ st[p] = "rollback"
    /\ CASE ph[p] = 0 ->
              /\ hdr' = IF jIno = tgt[p] THEN "legacy" ELSE "torn"
              /\ tail' = IF Unsafe = "no_truncate" THEN tail ELSE FALSE
              /\ ph' = [ph EXCEPT ![p] = 1]
              /\ UNCHANGED <<hdrD, tailD, jv, jD, jIno, st>>
         [] ph[p] = 1 ->
              /\ hdrD' = hdr /\ tailD' = tail
              /\ ph' = [ph EXCEPT ![p] = 2]
              /\ UNCHANGED <<hdr, tail, jv, jD, jIno, st>>
         [] ph[p] = 2 ->
              /\ jv' = "none" /\ jD' = "none" /\ jIno' = None
              /\ st' = [st EXCEPT ![p] = "decide"]
              /\ UNCHANGED <<hdr, hdrD, tail, tailD, ph>>
    /\ UNCHANGED <<names, fmt, nextIno, live, LegLock, mode, tgt, newIno, exH, shH, hasLeg,
                   old, acked, opens, olds, power, lastExit>>

(* ---------------- O4: in-place adoption of a container ---------------- *)

\* In this order:
\*   0 write the journal (old length, old header, the container's inode)
\*   1 sync the journal and its directory
\*   2 append the new area after the old end (checkpoint slots and a first
\*     checkpoint listing the legacy tables where they are; with a live
\*     sidecar also the tables only the sidecar holds and its replayed WAL)
\*   3 write the new header at offset 0
\*   4 sync X.alopex
\*   5 delete the journal: the commit point
\*   6 sync the directory, then remove the legacy sidecar and any
\*     X.alopex.new left by an interrupted copy (O6)
\*   7 unlink X.alopex.lock while holding it; writes start
Adopt(p) ==
    /\ st[p] = "adopt"
    /\ CASE ph[p] = 0 ->
              /\ IF Unsafe = "no_journal" THEN UNCHANGED <<jv, jIno>>
                                         ELSE jv' = "valid" /\ jIno' = tgt[p]
              /\ ph' = [ph EXCEPT ![p] = 1]
              /\ UNCHANGED <<names, live, hdr, hdrD, tail, tailD, jD, lkName, st>>
         [] ph[p] = 1 ->
              /\ jD' = IF Unsafe = "no_journal_sync" THEN jD ELSE jv
              /\ ph' = [ph EXCEPT ![p] = 2]
              /\ UNCHANGED <<names, live, hdr, hdrD, tail, tailD, jv, jIno, lkName, st>>
         [] ph[p] = 2 ->
              /\ tail' = TRUE
              /\ names' = IF Unsafe = "drop_legacy_early" THEN [names EXCEPT !["Xd"] = None] ELSE names
              /\ ph' = [ph EXCEPT ![p] = 3]
              /\ UNCHANGED <<live, hdr, hdrD, tailD, jv, jD, jIno, lkName, st>>
         [] ph[p] = 3 ->
              /\ hdr' = "new"
              /\ ph' = [ph EXCEPT ![p] = 4]
              /\ UNCHANGED <<names, live, hdrD, tail, tailD, jv, jD, jIno, lkName, st>>
         [] ph[p] = 4 ->
              /\ IF Unsafe = "no_sync_before_commit"
                   THEN UNCHANGED <<hdrD, tailD>>
                   ELSE hdrD' = hdr /\ tailD' = tail
              /\ ph' = [ph EXCEPT ![p] = 5]
              /\ UNCHANGED <<names, live, hdr, tail, jv, jD, jIno, lkName, st>>
         [] ph[p] = 5 ->
              /\ jv' = "none"
              /\ ph' = [ph EXCEPT ![p] = 6]
              /\ UNCHANGED <<names, live, hdr, hdrD, tail, tailD, jD, jIno, lkName, st>>
         [] ph[p] = 6 ->
              /\ jD' = IF Unsafe = "no_dir_sync" THEN jD ELSE jv
              /\ names' = [names EXCEPT !["Xd"] = None, !["Xnew"] = None]
              /\ live' = FALSE
              /\ ph' = [ph EXCEPT ![p] = 7]
              /\ UNCHANGED <<hdr, hdrD, tail, tailD, jv, jIno, lkName, st>>
         [] ph[p] = 7 ->
              /\ lkName' = None
              /\ st' = [st EXCEPT ![p] = "rw"]
              /\ UNCHANGED <<names, live, hdr, hdrD, tail, tailD, jv, jD, jIno, ph>>
    /\ UNCHANGED <<fmt, nextIno, nextGen, fdGen, lkEx, lkSh, mode, tgt, newIno, exH, shH, hasLeg,
                   old, acked, opens, olds, power, lastExit>>

(* ---------------- O6: copy of a legacy directory ---------------- *)

\* Build the current format under X.alopex.new and lock it before it gets
\* the real name. The legacy files are only read.
Build(p) ==
    /\ st[p] = "build"
    /\ nextIno \in Inodes
    /\ LET n == nextIno IN
       /\ names' = [names EXCEPT !["Xnew"] = n]
       /\ fmt' = [fmt EXCEPT ![n] = "new"]
       /\ newIno' = [newIno EXCEPT ![p] = n]
       /\ exH' = IF Unsafe = "no_lock_new" THEN exH ELSE [exH EXCEPT ![n] = {p}]
    /\ nextIno' = nextIno + 1
    /\ st' = [st EXCEPT ![p] = "built"]
    /\ UNCHANGED <<live, Disk, LegLock, ph, shH, mode, tgt, hasLeg, old, acked, opens, olds, power, lastExit>>

\* The commit point is the rename onto X.alopex (file and directory synced).
Rename(p) ==
    /\ st[p] = "built"
    /\ names["Xnew"] = newIno[p]
    /\ names' = [names EXCEPT !["X"] = newIno[p], !["Xnew"] = None]
    /\ st' = [st EXCEPT ![p] = "renamed"]
    /\ UNCHANGED <<fmt, nextIno, live, Disk, LegLock, ph, mode, tgt, newIno, exH, shH, hasLeg,
                   old, acked, opens, olds, power, lastExit>>

\* Unsafe variant: remove the legacy directory before the commit point.
DropEarly(p) ==
    /\ Unsafe = "drop_legacy_early"
    /\ st[p] = "built"
    /\ names' = [names EXCEPT !["Xd"] = None]
    /\ UNCHANGED <<fmt, nextIno, live, Disk, LegLock, st, ph, mode, tgt, newIno, exH, shH, hasLeg,
                   old, acked, opens, olds, power, lastExit>>

\* After the commit point the legacy directory and X.alopex.lock are
\* removed; the writer keeps only the lock of the new file.
Finish(p) ==
    /\ st[p] = "renamed"
    /\ names' = [names EXCEPT !["Xd"] = None]
    /\ live' = FALSE
    /\ lkName' = None
    /\ exH' = [i \in Inodes |-> IF i = newIno[p] THEN {p} ELSE exH[i] \ {p}]
    /\ tgt' = [tgt EXCEPT ![p] = newIno[p]]
    /\ st' = [st EXCEPT ![p] = "rw"]
    /\ UNCHANGED <<fmt, nextIno, Disk, nextGen, fdGen, lkEx, lkSh, ph, mode, newIno, shH, hasLeg,
                   old, acked, opens, olds, power, lastExit>>

(* ---------------- writes, close, faults ---------------- *)

\* A writer acknowledges a write in the current format (FM-STORAGE-001
\* makes it durable inside X.alopex before the acknowledgement).
Write(p) ==
    /\ st[p] = "rw"
    /\ ~acked
    /\ acked' = TRUE
    /\ UNCHANGED <<names, fmt, nextIno, live, Disk, LegLock, st, ph, mode, tgt, newIno, exH, shH,
                   hasLeg, old, opens, olds, power, lastExit>>

\* O8: close checkpoints inside X.alopex (FM-STORAGE-001). Then, if
\* X.alopex.lock exists while the layout is the current format and no
\* legacy directory exists, the process locks X.alopex.lock exclusively
\* without waiting and, if that succeeds, unlinks it. Then unlock.
CanDropLegacyLock(p) ==
    /\ lkName # None /\ CurView = "new" /\ names["Xd"] = None
    /\ lkEx[lkName] \subseteq {p} /\ lkSh[lkName] \subseteq {p}

Close(p) ==
    /\ st[p] \in {"rw", "ro"}
    /\ st' = [st EXCEPT ![p] = "idle"]
    /\ Release(p)
    /\ lkName' = IF CanDropLegacyLock(p) /\ Unsafe # "keep_old_lock" THEN None ELSE lkName
    /\ lastExit' = IF mode[p] = "rw" THEN "clean" ELSE lastExit
    /\ UNCHANGED <<names, fmt, nextIno, live, Disk, nextGen, fdGen, ph, mode, tgt, newIno, old, acked,
                   opens, olds, power>>

\* A process crash: the OS drops its locks; names and the page cache stay.
\* Any process may have created X.alopex.lock, so any crash may leave it.
Crash(p) ==
    /\ st[p] # "idle"
    /\ st' = [st EXCEPT ![p] = "idle"]
    /\ Release(p)
    /\ lastExit' = "crash"
    /\ UNCHANGED <<names, fmt, nextIno, live, Disk, lkName, nextGen, fdGen, ph, mode, tgt, newIno,
                   old, acked, opens, olds, power>>

(* ---------------- an old v0.8.8-v0.8.17 process ---------------- *)

\* It creates and locks X.alopex.lock and nothing else. With a live
\* sidecar it runs on it; else it rebuilds a sidecar from a container whose
\* header it accepts and whose footer is at the end; else its open fails.
OldOpen ==
    /\ old = "idle"
    /\ olds < MaxOld
    /\ LET g == IF lkName = None THEN nextGen ELSE lkName IN
       /\ g \in Gens
       /\ lkEx[g] = {} /\ lkSh[g] = {}
       /\ lkName' = g
       /\ nextGen' = IF lkName = None THEN nextGen + 1 ELSE nextGen
       /\ olds' = olds + 1
       /\ lastExit' = "old"
       /\ CASE live /\ names["Xd"] # None ->
                 /\ old' = "rw" /\ lkEx' = [lkEx EXCEPT ![g] = {Old}]
                 /\ UNCHANGED <<names, fmt, nextIno, live>>
            [] names["X"] # None /\ fmt[names["X"]] = "container" /\ hdr = "legacy" /\ ~tail
                 /\ nextIno \in Inodes ->
                 /\ names' = [names EXCEPT !["Xd"] = nextIno]
                 /\ fmt' = [fmt EXCEPT ![nextIno] = "dir"]
                 /\ nextIno' = nextIno + 1
                 /\ live' = TRUE
                 /\ old' = "rw" /\ lkEx' = [lkEx EXCEPT ![g] = {Old}]
            [] OTHER ->
                 /\ UNCHANGED <<names, fmt, nextIno, live, old, lkEx>>
    /\ UNCHANGED <<Disk, fdGen, lkSh, st, ph, mode, tgt, newIno, exH, shH, hasLeg, acked, opens, power>>

\* At close it converges: a new container is written to a temp file,
\* synced, renamed onto X.alopex (directory synced), and the sidecar removed.
OldClose ==
    /\ old = "rw"
    /\ nextIno \in Inodes
    /\ names' = [names EXCEPT !["X"] = nextIno, !["Xd"] = None]
    /\ fmt' = [fmt EXCEPT ![nextIno] = "container"]
    /\ nextIno' = nextIno + 1
    /\ live' = FALSE
    /\ hdr' = "legacy" /\ hdrD' = "legacy" /\ tail' = FALSE /\ tailD' = FALSE
    /\ old' = "idle" /\ lkEx' = [g \in Gens |-> lkEx[g] \ {Old}]
    /\ UNCHANGED <<jv, jD, jIno, lkName, nextGen, fdGen, lkSh, st, ph, mode, tgt, newIno, exH, shH, hasLeg, acked,
                   opens, olds, power, lastExit>>

OldCrash ==
    /\ old = "rw"
    /\ old' = "idle" /\ lkEx' = [g \in Gens |-> lkEx[g] \ {Old}]
    /\ UNCHANGED <<names, fmt, nextIno, live, Disk, lkName, nextGen, fdGen, lkSh, st, ph, mode, tgt, newIno, exH, shH,
                   hasLeg, acked, opens, olds, power, lastExit>>

\* Power loss: every process stops; each unsynced change to the header,
\* the appended area or the journal is kept or dropped, and the header and
\* the journal may be torn. Other name changes are synced in their step.
PowerLoss ==
    /\ power < MaxPower
    /\ \E h \in (IF hdr = hdrD THEN {hdrD} ELSE {hdrD, hdr, "torn"}),
          t \in (IF tail = tailD THEN {tailD} ELSE {tailD, tail}),
          j \in (IF jv = jD THEN {jD}
                 ELSE {jD, jv} \cup (IF jv = "valid" THEN {"garbage"} ELSE {})) :
         /\ hdr' = h /\ hdrD' = h
         /\ tail' = t /\ tailD' = t
         /\ jv' = j /\ jD' = j
    /\ st' = [p \in Procs |-> "idle"]
    /\ exH' = [i \in Inodes |-> {}]
    /\ shH' = [i \in Inodes |-> {}]
    /\ lkEx' = [g \in Gens |-> {}] /\ lkSh' = [g \in Gens |-> {}]
    /\ hasLeg' = [p \in Procs |-> FALSE]
    /\ old' = "idle"
    /\ lastExit' = IF \E p \in Procs : st[p] # "idle" THEN "crash" ELSE lastExit
    /\ power' = power + 1
    /\ UNCHANGED <<names, fmt, nextIno, live, jIno, lkName, nextGen, fdGen, ph, mode, tgt, newIno, acked, opens, olds>>

Next ==
    \/ \E p \in Procs :
        \/ Begin(p, "rw") \/ Begin(p, "ro") \/ Lock(p) \/ Recheck(p) \/ LegacyOpen(p) \/ LockLegacy(p)
        \/ Decide(p) \/ Rollback(p) \/ Adopt(p) \/ Build(p) \/ Rename(p) \/ DropEarly(p)
        \/ Finish(p) \/ Write(p) \/ Close(p) \/ Crash(p)
    \/ OldOpen \/ OldClose \/ OldCrash
    \/ PowerLoss

Spec == Init /\ [][Next]_vars

(* ---------------- properties ---------------- *)

TypeOK ==
    /\ names \in [Names -> Inodes \cup {None}]
    /\ hdr \in {"legacy", "new", "torn"} /\ hdrD \in {"legacy", "new", "torn"}
    /\ tail \in BOOLEAN /\ tailD \in BOOLEAN
    /\ jv \in {"none", "valid", "garbage"} /\ jD \in {"none", "valid", "garbage"}
    /\ st \in [Procs -> {"idle", "locking", "locked", "legopen", "lockleg", "decide", "rollback", "adopt",
                         "build", "built", "renamed", "rw", "ro"}]
    /\ old \in {"idle", "rw"}
    /\ lastExit \in {"none", "clean", "crash", "old"}

\* One process at a time writes the database.
OneWriter == Cardinality(Writers) <= 1
\* A writer writes the file that X.alopex names, never an unlinked one.
WriterOnLiveFile == \A p \in Procs : st[p] = "rw" => tgt[p] = names["X"]
\* No reader shares the live file with a writer.
NoReaderBesideWriter ==
    \A p, q \in Procs : (st[p] = "rw" /\ st[q] = "ro") => tgt[q] # tgt[p]
\* While an old process runs, no new process reads or writes the database.
OldAlone == old = "rw" => Active = {}
\* The data can always be read: by a process that opens now, and by one
\* that opens after a power loss at this moment.
DataReachable == CurView # "lost" /\ DurView # "lost"
\* An acknowledged write is never rolled back: once one exists, both views
\* are the current format.
AckedSurvive == acked => (CurView = "new" /\ DurView = "new")
\* When no process runs and the last process to open the database was a
\* writer of the new version that closed cleanly, only X.alopex exists.
SingleFileAtRest ==
    ((\A p \in Procs : st[p] = "idle") /\ old = "idle" /\ lastExit = "clean")
        => /\ names["X"] # None /\ names["Xnew"] = None /\ names["Xd"] = None
           /\ jv = "none" /\ lkName = None
\* After a crash, besides X.alopex only X.alopex.new, a legacy directory,
\* X.alopex.lock and the journal can exist, the journal only beside a
\* container.
CrashLeftovers ==
    /\ names["Xd"] # None => fmt[names["Xd"]] = "dir"
    /\ jv # "none" => (names["X"] # None /\ fmt[names["X"]] = "container")
=============================================================================
