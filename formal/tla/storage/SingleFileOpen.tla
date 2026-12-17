------------------------------ MODULE SingleFileOpen ------------------------------
(***************************************************************************)
(* FM-STORAGE-002: which process may write X.alopex, how a legacy v0.8    *)
(* layout becomes the current format, and which names exist when no       *)
(* process runs. Models design rules O1-O10 of alopex-db/docs              *)
(* design/storage-layer-boundaries-design.md (r13).                        *)
(*                                                                         *)
(* The outward contract of the storage layer (P1-P3): whenever no process *)
(* runs, however the last one ended (close, error, crash, power loss),    *)
(* the new version has left no name of its own beside X.alopex, and,     *)
(* unless a v0.8.x directory still holds the data, X.alopex alone holds   *)
(* every acknowledged write. So everything a migration or a recovery      *)
(* needs is inside X.alopex: there is no journal file and no temp file.   *)
(*                                                                         *)
(* A legacy container is adopted in place: a preparing record (MR0, with  *)
(* the legacy length L) is appended after L and synced, then the new area *)
(* is appended and synced, then a prepared record (MR1, with the root and *)
(* the image of the first sector unit) is appended and synced. Without a  *)
(* live sidecar the adoption commits when MR1 is on media; with one it    *)
(* commits where v0.8.17 itself retires a sidecar (lsm.wal unlinked and   *)
(* X.alopex.d/ synced). Only then is the first sector rewritten. Before   *)
(* the commit, an opener cuts the file back to L. A directory-only legacy *)
(* layout is built in place in X.alopex (created if absent): the body,    *)
(* then the header, then the commit at lsm.wal.                           *)
(*                                                                         *)
(* An old v0.8.8-v0.8.17 binary may run at the same time. It opens and    *)
(* flocks only X.alopex.lock (created if missing, never unlinked), without *)
(* waiting. With a live sidecar (lsm.wal exists) it runs on the sidecar    *)
(* and never reads X.alopex; with X.alopex absent or shorter than a       *)
(* header and a footer it runs on X.alopex.d/. Otherwise it discards the  *)
(* directory, rebuilds it from a container whose header it accepts and    *)
(* whose footer is at the end of the file, or fails there. It never       *)
(* writes X.alopex in place: at close it writes a new container through a *)
(* temp file renamed onto X.alopex, then retires the sidecar.             *)
(*                                                                         *)
(* Names: "X" = X.alopex, "Xd" = X.alopex.d/; X.alopex.lock is lkName.    *)
(* Each has what processes see and what is on media. A power loss keeps   *)
(* or drops each unsynced change, may tear the first sector, and leaves   *)
(* an unsynced append whole, cut, or with holes.                          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Procs,      \* processes of the new version that may open the database
          Start,      \* "LegacyFile", "LegacyFileNoLock", "LegacyBoth", "LegacyDir", "LegacyMarker" or "New"
          MaxOpens,   \* bound on open attempts by new processes
          MaxOld,     \* bound on runs of an old v0.8.8-v0.8.17 binary
          MaxOldW,    \* bound on updates the old binary acknowledges
          MaxPower,   \* bound on power losses
          Unsafe      \* "none" or the name of one rule switched off

Names == {"X", "Xd"}
Extra == {"Xd", "Lk"}     \* names other than X.alopex; Lk = X.alopex.lock
Inodes == 1..5
Gens == 1..5        \* generations of the file X.alopex.lock
None == 0
Old == "old"

\* LegacyFile:       X = container, X.alopex.lock           (v0.8.8-v0.8.17, closed cleanly)
\* LegacyFileNoLock: X = container                          (restored from a backup, which skips lock files)
\* LegacyBoth:       X = container, Xd = live sidecar, lock (v0.8.8-v0.8.17, stopped while open;
\*                   the sidecar deleted row 0, which the older container still holds)
\* LegacyDir:        Xd only, lock                          (v0.8.8+, never converged)
\* LegacyMarker:     X = 0-byte marker, Xd = data, no lock  (v0.8.6, v0.8.7)
\* New:              X = current format
InitNames ==
    CASE Start \in {"LegacyFile", "LegacyFileNoLock", "New"} -> [n \in Names |-> IF n = "X" THEN 1 ELSE None]
      [] Start = "LegacyDir" -> [n \in Names |-> IF n = "Xd" THEN 2 ELSE None]
      [] OTHER -> [n \in Names |-> IF n = "X" THEN 1 ELSE 2]
InitFmt ==
    [i \in Inodes |->
        CASE i = 1 /\ InitNames["X"] = 1 ->
               CASE Start = "LegacyMarker" -> "marker" [] Start = "New" -> "new" [] OTHER -> "container"
          [] i = 2 /\ InitNames["Xd"] = 2 -> "dir"
          [] OTHER -> "none"]
InitLock == IF Start \in {"LegacyFile", "LegacyBoth", "LegacyDir"} THEN 1 ELSE None

\* What the end of the container at X holds after its legacy length L:
\*   "none"    nothing (the footer of the legacy container is at the end)
\*   "short"   MR0, whole or cut (L is found from the self-describing legacy footer)
\*   "area"    MR0 on media and part of the new area after it
\*   "prep"    MR0, the whole area and MR1 on media
\*   "bad"     area blocks but no MR0 (L cannot be found)
\*   "badprep" MR1 but not the whole area
Tails == {"none", "short", "area", "prep", "bad", "badprep"}

VARIABLES
    names, namesD,      \* directory entries: seen by processes / on media
    fmt, dat, nextU0,   \* per inode: kind, the rows it holds (old-binary updates)
    live, liveD,        \* X.alopex.d/lsm.wal exists: seen / on media
    hdr, hdrD,          \* header of the file at X: "legacy", "new", "torn", "none"
    sec,                \* the rest of the first sector unit (start of a legacy table): "ok", "torn"
    tl, tlD,            \* what follows L in the container at X (Tails), or the body of a built file
    tdat, tdatD,        \* rows the appended area or the built body holds
    tside, tsideD,      \* it was built from a live sidecar (its identity is recorded)
    lkName, lkNameD,    \* the generation of X.alopex.lock the name refers to: seen / on media
    nextGen, fdGen, lkEx, lkSh,
    st, ph, mode, tgt, exH, shH, hasLeg,
    old, oldG,          \* the old binary: state and the lock-file generation it opened
    oldAcked, nextU,    \* ghost: updates the old binary acknowledged
    acked,              \* ghost: a write in the current format was acknowledged
    why,                \* ghost: who made each extra name ("none", "old", "leg")
    opens, olds, power, lastExit,
    rdDir               \* ghost: a reader opened while a live v0.8.x directory was the data

vars == <<names, namesD, fmt, dat, nextU0, live, liveD, hdr, hdrD, sec, tl, tlD, tdat, tdatD, tside, tsideD,
          lkName, lkNameD, nextGen, fdGen, lkEx, lkSh, st, ph, mode, tgt, exH, shH, hasLeg,
          old, oldG, oldAcked, nextU, acked, why, opens, olds, power, lastExit, rdDir>>

Files == <<fmt, dat, nextU0>>
XState == <<hdr, hdrD, sec, tl, tlD, tdat, tdatD, tside, tsideD>>
LockFile == <<lkName, lkNameD, nextGen, fdGen, lkEx, lkSh>>
Locks == <<exH, shH, lkEx, lkSh, hasLeg>>
OldBin == <<old, oldG, oldAcked, nextU>>
Ghost == <<acked, why, opens, olds, power, lastExit, rdDir>>

(* ---------------- what an opener of the new version reads ---------------- *)

Lost == [k |-> "lost", d |-> {}]
Leg(d) == [k |-> "legacy", d |-> d]
Cur(d) == [k |-> "new", d |-> d]

\* v0.8.17's rule (container.rs L232-235, mod.rs L840-843): a sidecar that
\* holds lsm.wal is the data, whatever X.alopex holds.
LiveSide(nm, lv) == nm["Xd"] # None /\ lv

\* The sidecar is the one the prepared record was built from: the recorded
\* file list and lsm.wal length and hash match.
SameSide(nm, d) == nm["Xd"] # None /\ dat[nm["Xd"]] = d

\* O7: what the new version reads. Nothing but X.alopex is consulted unless
\* a live sidecar exists. A container: its tail decides (MR1 = roll
\* forward, else the legacy bytes up to L, the first sector untouched); a
\* built file: its header and body; X absent or a marker beside no live
\* sidecar: refuse (v0.8.17 would read the directory, but such a directory
\* is not left at rest by any v0.8.x, see the design).
View(nm, h, t, d, sd, lv) ==
    IF LiveSide(nm, lv) THEN Leg(dat[nm["Xd"]])
    ELSE IF nm["X"] = None THEN Lost
    ELSE LET i == nm["X"] IN
         CASE fmt[i] = "container" ->
                CASE t = "prep" ->
                       IF sec = "torn" /\ Unsafe = "header_image_only" THEN Lost
                       ELSE Cur(IF sd /\ Unsafe # "keep_container_rows" THEN d ELSE dat[i] \cup d)
                  [] t \in {"none", "short", "area"} ->
                       IF h = "legacy" /\ sec = "ok" THEN Leg(dat[i]) ELSE Lost
                  [] OTHER -> Lost
           [] fmt[i] = "built" -> IF h = "new" /\ t = "area" THEN Cur(d) ELSE Lost
           [] fmt[i] = "new"   -> Cur(dat[i])
           [] OTHER            -> Lost

CurView == View(names, hdr, tl, tdat, tside, live)          \* a process that opens now
DurView == View(namesD, hdrD, tlD, tdatD, tsideD, liveD)    \* an opener after a power loss now

\* What v0.8.17 accepts as a container (reader.rs L135-174): its header and
\* its footer at the end of the file.
OldReadable(i) == fmt[i] = "container" /\ hdr = "legacy" /\ sec = "ok" /\ tl = "none"

(* ---------------- inode numbers ---------------- *)

Held == {tgt[p] : p \in {q \in Procs : st[q] # "idle"}} \cup {i \in Inodes : exH[i] # {} \/ shH[i] # {}}
FreeIno == Inodes \ ({names[n] : n \in Names} \cup {namesD[n] : n \in Names} \cup Held \cup {None})
Alloc == IF FreeIno = {} THEN None ELSE CHOOSE i \in FreeIno : \A k \in FreeIno : i <= k

NewFile(i, kind, d) ==
    /\ fmt' = [fmt EXCEPT ![i] = kind]
    /\ dat' = [dat EXCEPT ![i] = d]
    /\ UNCHANGED nextU0

(* ---------------- new-version open ---------------- *)

\* O1: the lock target is X.alopex, else the legacy directory.
Target == IF names["X"] # None THEN names["X"] ELSE names["Xd"]
WStates == {"osync", "decide", "trunc", "adopt", "build", "rw", "closing"}
\* Processes not yet counted as writers: a writer without
\* X.alopex.lock checks before its first write (O5) and again at O4 step 2,
\* and counts from then on; before that it has written only MR0.
Unchecked(p) == ~hasLeg[p] /\ (st[p] \in {"osync", "decide", "trunc"} \/ (st[p] = "adopt" /\ ph[p] \in 0..2))
Writers == {p \in Procs : st[p] \in WStates /\ mode[p] = "rw" /\ ~Unchecked(p)}
Active == {p \in Procs : st[p] \in WStates \cup {"ro"}}

Exists(n, nm, lk) == IF n = "Lk" THEN lk # None ELSE nm[n] # None

Init ==
    /\ names = InitNames /\ namesD = InitNames
    /\ fmt = InitFmt
    /\ dat = [i \in Inodes |-> IF i = 1 /\ Start = "LegacyBoth" THEN {0} ELSE {}]
    /\ nextU0 = 0
    /\ live = (Start \in {"LegacyBoth", "LegacyDir", "LegacyMarker"}) /\ liveD = live
    /\ hdr = (IF Start = "New" THEN "new" ELSE "legacy") /\ hdrD = hdr /\ sec = "ok"
    /\ tl = "none" /\ tlD = "none"
    /\ tdat = {} /\ tdatD = {} /\ tside = FALSE /\ tsideD = FALSE
    /\ lkName = InitLock /\ lkNameD = InitLock
    /\ nextGen = 2
    /\ fdGen = [p \in Procs |-> None]
    /\ lkEx = [g \in Gens |-> {}] /\ lkSh = [g \in Gens |-> {}]
    /\ st = [p \in Procs |-> "idle"]
    /\ ph = [p \in Procs |-> 0]
    /\ mode = [p \in Procs |-> "ro"]
    /\ tgt = [p \in Procs |-> None]
    /\ exH = [i \in Inodes |-> {}]
    /\ shH = [i \in Inodes |-> {}]
    /\ hasLeg = [p \in Procs |-> FALSE]
    /\ old = "idle" /\ oldG = None /\ oldAcked = {} /\ nextU = 1
    /\ acked = FALSE
    /\ why = [n \in Extra |-> IF (n = "Xd" /\ InitNames["Xd"] # None) \/ (n = "Lk" /\ InitLock # None)
                              THEN "old" ELSE "none"]
    /\ opens = 0 /\ olds = 0 /\ power = 0
    /\ lastExit = "none"
    /\ rdDir = [p \in Procs |-> FALSE]

\* Drop every lock of p.
Release(p) ==
    /\ exH' = [i \in Inodes |-> exH[i] \ {p}]
    /\ shH' = [i \in Inodes |-> shH[i] \ {p}]
    /\ lkEx' = [g \in Gens |-> lkEx[g] \ {p}]
    /\ lkSh' = [g \in Gens |-> lkSh[g] \ {p}]
    /\ hasLeg' = [hasLeg EXCEPT ![p] = FALSE]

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
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, LockFile, ph, exH, shH, hasLeg,
                   OldBin, acked, why, olds, rdDir, power, lastExit>>

\* O2: an exclusive lock for writing, a shared lock for reading, without
\* waiting. If the lock is taken, the open returns Locked.
Lock(p) ==
    /\ st[p] = "locking"
    /\ LET i == tgt[p]
           free == IF mode[p] = "rw" THEN exH[i] = {} /\ shH[i] = {} ELSE exH[i] = {}
       IN IF free
            THEN /\ IF mode[p] = "rw" THEN exH' = [exH EXCEPT ![i] = {p}] /\ UNCHANGED shH
                                      ELSE shH' = [shH EXCEPT ![i] = shH[i] \cup {p}] /\ UNCHANGED exH
                 /\ st' = [st EXCEPT ![p] = "locked"]
                 /\ UNCHANGED <<lkEx, lkSh, hasLeg, lastExit>>
            ELSE Abort(p) /\ lastExit' = "other"
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, lkName, lkNameD, nextGen, fdGen,
                   ph, mode, tgt, OldBin, acked, why, opens, olds, rdDir, power>>

\* O9: X.alopex.lock is the lock of v0.8.8-v0.8.17. If it exists, the new
\* process opens it (never creating it) and takes the same kind of lock.
\* It creates it only while a live v0.8.x directory is the data: there
\* v0.8.17 never reads X.alopex, so its own lock is the only way to keep
\* it out. A legacy container without X.alopex.lock is kept from v0.8.17
\* by MR0 instead (O4 step 2).
DirData == LiveSide(names, live)
NeedLegacyLock == lkName # None \/ (DirData /\ Unsafe # "no_dir_lock")

\* A writer that holds no X.alopex.lock (none existed when it opened) is
\* not protected from an old binary that starts later: until its preparing
\* record is on media, v0.8.17 may create X.alopex.lock, run on a sidecar
\* and rename a new container onto X.alopex. So before each step that
\* writes, until O4 step 2 has passed, it checks that no X.alopex.lock and
\* no live sidecar exist and that X.alopex is still the file it locked.
Stale(p) == ~hasLeg[p] /\ (lkName # None \/ LiveSide(names, live) \/ Target # tgt[p])

\* O3: after each lock the target must still be the inode at the name;
\* otherwise unlock everything and lock the new target. Then O9, and O3
\* again.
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
              /\ rdDir' = [rdDir EXCEPT ![p] = (mode[p] = "ro" /\ DirData)]
              /\ UNCHANGED <<Locks, tgt, lastExit>>
    /\ (Target # tgt[p] /\ Unsafe # "no_recheck") \/ (NeedLegacyLock /\ ~hasLeg[p] /\ Unsafe # "no_legacy_lock")
         => UNCHANGED rdDir
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, lkName, lkNameD, nextGen, fdGen,
                   ph, mode, OldBin, acked, why, opens, olds, power>>

LegacyOpen(p) ==
    /\ st[p] = "legopen"
    /\ IF lkName # None
         THEN /\ fdGen' = [fdGen EXCEPT ![p] = lkName]
              /\ st' = [st EXCEPT ![p] = "lockleg"]
              /\ UNCHANGED <<lkName, nextGen, why>>
         ELSE IF DirData /\ Unsafe # "no_dir_lock"
         THEN /\ nextGen \in Gens
              /\ lkName' = nextGen /\ nextGen' = nextGen + 1
              /\ fdGen' = [fdGen EXCEPT ![p] = nextGen]
              /\ why' = [why EXCEPT !["Lk"] = "leg"]
              /\ st' = [st EXCEPT ![p] = "lockleg"]
         ELSE \* the name went away meanwhile: check again
              /\ st' = [st EXCEPT ![p] = "locked"]
              /\ UNCHANGED <<lkName, nextGen, fdGen, why>>
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, lkNameD, lkEx, lkSh, ph, mode, tgt,
                   exH, shH, hasLeg, OldBin, acked, opens, olds, rdDir, power, lastExit>>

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
                 /\ UNCHANGED <<exH, shH, lastExit>>
            ELSE Abort(p) /\ lastExit' = "other"
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, lkName, lkNameD, nextGen, fdGen,
                   ph, mode, tgt, OldBin, acked, why, opens, olds, rdDir, power>>

Goto(p, s, n) == st' = [st EXCEPT ![p] = s] /\ ph' = [ph EXCEPT ![p] = n]

\* O10: before deciding, a writable open syncs X.alopex, X.alopex.d/ and
\* the parent directory, so that it builds only on what is on media.
OpenSync(p) ==
    /\ st[p] = "osync"
    /\ st' = [st EXCEPT ![p] = "decide"]
    /\ IF Unsafe = "no_open_sync"
         THEN UNCHANGED <<namesD, liveD, hdrD, tlD, tdatD, tsideD, lkNameD>>
         ELSE /\ namesD' = names /\ liveD' = live /\ hdrD' = hdr /\ tlD' = tl
              /\ tdatD' = tdat /\ tsideD' = tside /\ lkNameD' = lkName
    /\ UNCHANGED <<names, Files, live, hdr, sec, tl, tdat, tside, lkName, nextGen,
                   fdGen, Locks, ph, mode, tgt, OldBin, Ghost>>

\* O7: what a writable open does with what it finds. Read-only opens act on
\* nothing: they read CurView.
Decide(p) ==
    /\ st[p] = "decide"
    /\ (~Stale(p) \/ Unsafe = "no_stale_check")
    /\ LET X == names["X"]
           side == LiveSide(names, live)
       IN
       CASE X # None /\ fmt[X] = "container" ->
              CASE tl = "none" /\ hdr = "legacy" /\ sec = "ok" ->
                     \* O4: adopt the container in place
                     Goto(p, "adopt", 0)
                [] tl \in {"short", "area"} ->
                     \* an adoption stopped before its commit: cut back to L
                     Goto(p, "trunc", 0)
                [] tl = "prep" /\ side ->
                     IF tside /\ (SameSide(names, tdat) \/ Unsafe = "no_side_ident")
                       THEN Goto(p, "adopt", 7)     \* commit at lsm.wal
                       ELSE Goto(p, "trunc", 0)     \* the sidecar changed: redo
                [] tl = "prep" /\ ~side ->
                     Goto(p, "adopt", 9)             \* committed: roll forward
                [] OTHER -> Goto(p, "fail", 0)
         [] side /\ (X = None \/ fmt[X] \in {"marker", "built"}) ->
              IF X # None /\ fmt[X] = "built" /\ hdr = "new" /\ tl = "area" /\ tside
                 /\ (SameSide(names, tdat) \/ Unsafe = "no_side_ident")
                THEN Goto(p, "build", 4)             \* prepared: commit at lsm.wal
                ELSE Goto(p, "build", 0)             \* O6: (re)build in place
         [] ~side /\ X # None /\ fmt[X] = "built" /\ hdr = "new" /\ tl = "area" ->
              Goto(p, "build", 6)                    \* committed: finish
         [] ~side /\ X # None /\ fmt[X] = "new" ->
              Goto(p, "rw", 0)                       \* O5: the current format
         [] OTHER -> Goto(p, "fail", 0)
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, LockFile, mode, tgt, Locks,
                   OldBin, Ghost>>

\* A stale writer returns Locked; the caller opens again.
DecideStale(p) ==
    /\ st[p] = "decide"
    /\ Stale(p) /\ Unsafe # "no_stale_check"
    /\ Goto(p, "fail", 0)
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, LockFile, mode, tgt, Locks,
                   OldBin, Ghost>>

Fail(p) ==
    /\ st[p] = "fail"
    /\ Abort(p)
    /\ lastExit' = "other"
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, lkName, lkNameD, nextGen, fdGen,
                   ph, mode, tgt, OldBin, acked, why, opens, olds, rdDir, power>>

\* Writes start: the process keeps only the lock of X.alopex.
StartWrites(p) ==
    /\ exH' = [i \in Inodes |-> IF i = tgt[p] THEN exH[i] ELSE exH[i] \ {p}]
    /\ lkEx' = [g \in Gens |-> lkEx[g] \ {p}]
    /\ lkSh' = [g \in Gens |-> lkSh[g] \ {p}]
    /\ hasLeg' = [hasLeg EXCEPT ![p] = FALSE]
    /\ Goto(p, "rw", 0)

\* Remove the names v0.8.x left (X.alopex.d/ and X.alopex.lock) and sync the
\* parent directory. X.alopex.lock goes only if no one else holds it.
DropLegacy(p) ==
    /\ names' = [names EXCEPT !["Xd"] = None]
    /\ lkName' = IF lkName # None /\ lkEx[lkName] \subseteq {p} /\ lkSh[lkName] \subseteq {p}
                 THEN None ELSE lkName
    /\ namesD' = [names EXCEPT !["Xd"] = None]
    /\ lkNameD' = lkName'

(* ---------------- cutting an unfinished adoption back to L ---------------- *)

\* 0 truncate X.alopex to L (the MR0 found by a backward scan, or the
\*   self-describing legacy footer when MR0 itself was cut)
\* 1 sync X.alopex; decide again (a writer that started without
\*   X.alopex.lock and found it taken returns Locked instead)
Trunc(p) ==
    /\ st[p] = "trunc"
    /\ CASE ph[p] = 0 /\ ~hasLeg[p] /\ Target # tgt[p] /\ Unsafe # "no_stale_check" ->
              \* X.alopex was replaced: what it wrote is in an unlinked file
              /\ Abort(p) /\ lastExit' = "other"
              /\ UNCHANGED <<ph, tl, tdat, tside, tlD, tdatD, tsideD>>
         [] ph[p] = 0 ->
              /\ tl' = "none" /\ tdat' = {} /\ tside' = FALSE
              /\ ph' = [ph EXCEPT ![p] = 1]
              /\ UNCHANGED <<st, tlD, tdatD, tsideD, lastExit, exH, shH, lkEx, lkSh, hasLeg>>
         [] ph[p] = 1 /\ ~hasLeg[p] /\ Target # tgt[p] /\ Unsafe # "no_stale_check" ->
              /\ Abort(p) /\ lastExit' = "other"
              /\ UNCHANGED <<ph, tl, tdat, tside, tlD, tdatD, tsideD>>
         [] ph[p] = 1 ->
              /\ tlD' = tl /\ tdatD' = tdat /\ tsideD' = tside
              /\ UNCHANGED <<tl, tdat, tside>>
              /\ IF ~hasLeg[p] /\ (lkName # None \/ LiveSide(names, live) \/ Target # tgt[p]) /\ Unsafe # "no_stale_check"
                   THEN Abort(p) /\ UNCHANGED ph /\ lastExit' = "other"
                   ELSE Goto(p, "decide", 0) /\ UNCHANGED <<lastExit, exH, shH, lkEx, lkSh, hasLeg>>
    /\ UNCHANGED <<names, namesD, Files, live, liveD, hdr, hdrD, sec, lkName, lkNameD, nextGen, fdGen,
                   mode, tgt, OldBin, acked, why, opens, olds, rdDir, power>>

(* ---------------- O4: adoption of a container in place ---------------- *)

\*   0 append MR0 at P = L rounded up to a block: L, the legacy footer, the
\*     identity of the source (with a live sidecar: its file list, the
\*     length and hash of lsm.wal)
\*   1 sync X.alopex
\*   2 if the open did not hold X.alopex.lock: if it exists now, or a live
\*     sidecar exists, or X.alopex is another file, cut back to L and
\*     return Locked (an old binary has run since the open began)
\*   3 append the new area (checkpoint slots and the first checkpoint;
\*     with a live sidecar, the sidecar's tables and its replayed WAL)
\*   4 sync X.alopex
\*   5 append MR1 (root, image of the first sector unit, identity)
\*   6 sync X.alopex (commit point without a live sidecar)
\*   7 with a live sidecar: unlink X.alopex.d/lsm.wal
\*   8 sync X.alopex.d/ (commit point with a live sidecar)
\*   9 write the first sector unit from MR1
\*  10 sync X.alopex
\*  11 remove X.alopex.d/ and X.alopex.lock, sync the directory; writes start
Adopt(p) ==
    /\ st[p] = "adopt"
    /\ LET side == LiveSide(names, live) IN
       \* O5 was checked by Decide in an earlier step: v0.8.17 may start in
       \* between, which is why step 2 checks again
       CASE ph[p] \in {0, 1} /\ tgt[p] # names["X"] ->
              \* X.alopex was replaced since the open (v0.8.17 closed by rename):
              \* MR0 and its sync go to the unlinked file and change nothing
              /\ ph' = [ph EXCEPT ![p] = ph[p] + 1]
              /\ UNCHANGED <<names, namesD, live, liveD, XState, lkName, lkNameD, st, Locks, lastExit>>
         [] ph[p] = 0 ->
              /\ tl' = "short"
              /\ ph' = [ph EXCEPT ![p] = 1]
              /\ UNCHANGED <<names, namesD, live, liveD, hdr, hdrD, sec, tlD, tdat, tdatD, tside, tsideD,
                             lkName, lkNameD, st, Locks, lastExit>>
         [] ph[p] = 1 ->
              /\ IF Unsafe = "no_mr0_sync" THEN UNCHANGED tlD ELSE tlD' = tl
              /\ ph' = [ph EXCEPT ![p] = 2]
              /\ UNCHANGED <<names, namesD, live, liveD, hdr, hdrD, sec, tl, tdat, tdatD, tside, tsideD,
                             lkName, lkNameD, st, Locks, lastExit>>
         [] ph[p] = 2 ->
              /\ IF ~hasLeg[p] /\ Unsafe # "no_mr_recheck"
                    /\ (lkName # None \/ side \/ Target # tgt[p])
                   THEN Goto(p, "trunc", 0)
                   ELSE ph' = [ph EXCEPT ![p] = 3] /\ UNCHANGED st
              /\ UNCHANGED <<names, namesD, live, liveD, XState, lkName, lkNameD, Locks, lastExit>>
         [] ph[p] = 3 ->
              /\ tl' = "area"
              /\ tside' = side
              /\ tdat' = IF side THEN dat[names["Xd"]] ELSE {}
              /\ IF Unsafe = "drop_legacy_early"
                   THEN names' = [names EXCEPT !["Xd"] = None] /\ namesD' = [namesD EXCEPT !["Xd"] = None]
                   ELSE UNCHANGED <<names, namesD>>
              /\ ph' = [ph EXCEPT ![p] = 4]
              /\ UNCHANGED <<live, liveD, hdr, hdrD, sec, tlD, tdatD, tsideD, lkName, lkNameD, st, Locks,
                             lastExit>>
         [] ph[p] = 4 ->
              /\ IF Unsafe = "no_area_sync" THEN UNCHANGED <<tlD, tdatD, tsideD>>
                 ELSE tlD' = tl /\ tdatD' = tdat /\ tsideD' = tside
              /\ ph' = [ph EXCEPT ![p] = 5]
              /\ UNCHANGED <<names, namesD, live, liveD, hdr, hdrD, sec, tl, tdat, tside, lkName, lkNameD,
                             st, Locks, lastExit>>
         [] ph[p] = 5 ->
              /\ tl' = "prep"
              /\ IF Unsafe = "header_before_commit" THEN hdr' = "new" ELSE UNCHANGED hdr
              /\ ph' = [ph EXCEPT ![p] = 6]
              /\ UNCHANGED <<names, namesD, live, liveD, hdrD, sec, tlD, tdat, tdatD, tside, tsideD,
                             lkName, lkNameD, st, Locks, lastExit>>
         [] ph[p] = 6 ->
              /\ IF Unsafe = "header_before_commit" THEN hdrD' = hdr ELSE UNCHANGED hdrD
              /\ IF Unsafe \in {"no_prep_sync", "header_before_commit"} THEN UNCHANGED <<tlD, tdatD, tsideD>>
                 ELSE tlD' = tl /\ tdatD' = tdat /\ tsideD' = tside
              /\ ph' = [ph EXCEPT ![p] = IF tside THEN 7 ELSE 9]
              /\ UNCHANGED <<names, namesD, live, liveD, hdr, sec, tl, tdat, tside, lkName, lkNameD,
                             st, Locks, lastExit>>
         [] ph[p] = 7 ->
              /\ live' = FALSE
              /\ ph' = [ph EXCEPT ![p] = 8]
              /\ UNCHANGED <<names, namesD, liveD, XState, lkName, lkNameD, st, Locks, lastExit>>
         [] ph[p] = 8 ->
              /\ liveD' = IF Unsafe = "no_side_sync" THEN liveD ELSE live
              /\ ph' = [ph EXCEPT ![p] = 9]
              /\ UNCHANGED <<names, namesD, live, XState, lkName, lkNameD, st, Locks, lastExit>>
         [] ph[p] = 9 ->
              /\ hdr' = "new"
              /\ sec' = IF Unsafe = "header_image_only" THEN sec ELSE "ok"
              /\ ph' = [ph EXCEPT ![p] = 10]
              /\ UNCHANGED <<names, namesD, live, liveD, hdrD, tl, tlD, tdat, tdatD, tside, tsideD,
                             lkName, lkNameD, st, Locks, lastExit>>
         [] ph[p] = 10 ->
              /\ hdrD' = hdr
              /\ ph' = [ph EXCEPT ![p] = 11]
              /\ UNCHANGED <<names, namesD, live, liveD, hdr, sec, tl, tlD, tdat, tdatD, tside, tsideD,
                             lkName, lkNameD, st, Locks, lastExit>>
         [] ph[p] = 11 ->
              /\ IF Unsafe = "keep_leftover" THEN UNCHANGED <<names, namesD, lkName, lkNameD>>
                 ELSE DropLegacy(p)
              /\ StartWrites(p)
              /\ UNCHANGED <<live, liveD, XState, shH, lastExit>>
    /\ UNCHANGED <<Files, nextGen, fdGen, mode, tgt, OldBin, acked, why, opens, olds, rdDir, power>>

(* ---------------- O6: a legacy directory built in place ---------------- *)

\*   0 X.alopex absent: create it empty (a 0-byte marker to v0.8.17) and
\*     lock it; else truncate it to 0. Write the body: the sidecar's tables,
\*     its replayed WAL, the checkpoint slots and the first checkpoint, which
\*     records the identity of the sidecar
\*   1 sync X.alopex and the parent directory
\*   2 write the header
\*   3 sync X.alopex
\*   4 unlink X.alopex.d/lsm.wal
\*   5 sync X.alopex.d/ (commit point)
\*   6 remove X.alopex.d/ and X.alopex.lock, sync the directory; writes start
Build(p) ==
    /\ st[p] = "build"
    /\ CASE ph[p] = 0 ->
              /\ LiveSide(names, live)
              /\ IF names["X"] = None
                   THEN /\ Alloc # None
                        /\ LET n == Alloc IN
                           /\ names' = [names EXCEPT !["X"] = n]
                           /\ exH' = [exH EXCEPT ![n] = {p}]
                           /\ tgt' = [tgt EXCEPT ![p] = n]
                           /\ NewFile(n, "built", {})
                   ELSE /\ NewFile(names["X"], "built", {})
                        /\ UNCHANGED <<names, exH, tgt>>
              /\ hdr' = "none" /\ sec' = "ok"
              /\ tl' = "area" /\ tdat' = dat[names["Xd"]] /\ tside' = TRUE
              /\ ph' = [ph EXCEPT ![p] = 1]
              /\ UNCHANGED <<namesD, live, liveD, hdrD, tlD, tdatD, tsideD, lkName, lkNameD, st,
                             shH, lkEx, lkSh, hasLeg>>
         [] ph[p] = 1 ->
              /\ hdrD' = hdr /\ tlD' = tl /\ tdatD' = tdat /\ tsideD' = tside
              /\ IF Unsafe = "no_dir_sync_x" THEN UNCHANGED namesD ELSE namesD' = names
              /\ ph' = [ph EXCEPT ![p] = 2]
              /\ UNCHANGED <<names, Files, live, liveD, hdr, sec, tl, tdat, tside, lkName, lkNameD, st, tgt,
                             exH, shH, lkEx, lkSh, hasLeg>>
         [] ph[p] = 2 ->
              /\ hdr' = "new"
              /\ ph' = [ph EXCEPT ![p] = 3]
              /\ UNCHANGED <<names, namesD, Files, live, liveD, hdrD, sec, tl, tlD, tdat, tdatD, tside, tsideD,
                             lkName, lkNameD, st, tgt, exH, shH, lkEx, lkSh, hasLeg>>
         [] ph[p] = 3 ->
              /\ hdrD' = hdr
              /\ ph' = [ph EXCEPT ![p] = 4]
              /\ UNCHANGED <<names, namesD, Files, live, liveD, hdr, sec, tl, tlD, tdat, tdatD, tside, tsideD,
                             lkName, lkNameD, st, tgt, exH, shH, lkEx, lkSh, hasLeg>>
         [] ph[p] = 4 ->
              /\ live' = FALSE
              /\ ph' = [ph EXCEPT ![p] = 5]
              /\ UNCHANGED <<names, namesD, Files, liveD, XState, lkName, lkNameD, st, tgt,
                             exH, shH, lkEx, lkSh, hasLeg>>
         [] ph[p] = 5 ->
              /\ liveD' = IF Unsafe = "no_side_sync" THEN liveD ELSE live
              /\ ph' = [ph EXCEPT ![p] = 6]
              /\ UNCHANGED <<names, namesD, Files, live, XState, lkName, lkNameD, st, tgt,
                             exH, shH, lkEx, lkSh, hasLeg>>
         [] ph[p] = 6 ->
              /\ IF Unsafe = "keep_leftover" THEN UNCHANGED <<names, namesD, lkName, lkNameD>>
                 ELSE DropLegacy(p)
              /\ StartWrites(p)
              /\ UNCHANGED <<Files, live, liveD, XState, tgt, shH>>
    /\ UNCHANGED <<nextGen, fdGen, mode, OldBin, acked, why, opens, olds, rdDir, power, lastExit>>

\* Unsafe variant: remove the legacy directory before the commit point.
DropEarly(p) ==
    /\ Unsafe = "drop_legacy_early"
    /\ st[p] = "build" /\ ph[p] \in 1..4
    /\ names' = [names EXCEPT !["Xd"] = None]
    /\ namesD' = [namesD EXCEPT !["Xd"] = None]
    /\ UNCHANGED <<Files, live, liveD, XState, LockFile, st, ph, mode, tgt, Locks, OldBin, Ghost>>

(* ---------------- writes, close, faults ---------------- *)

\* A writer acknowledges a write in the current format (FM-STORAGE-001
\* makes it durable inside X.alopex before the acknowledgement).
Write(p) ==
    /\ st[p] = "rw"
    /\ mode[p] = "rw"
    /\ ~acked
    /\ acked' = TRUE
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, LockFile, st, ph, mode, tgt, Locks,
                   OldBin, why, opens, olds, rdDir, power, lastExit>>

\* O8 (writers only): close checkpoints inside X.alopex (FM-STORAGE-001).
\* Then, if the layout is the current format and no live sidecar exists:
\* when X.alopex.lock exists, try it exclusively without waiting; on success
\* remove an X.alopex.d/ without lsm.wal and X.alopex.lock; on failure (an
\* old binary holds it) leave both. When no X.alopex.lock exists, remove an
\* X.alopex.d/ without lsm.wal. Sync the directory.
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
              /\ lastExit' = "tidy"
              /\ UNCHANGED <<exH, shH, lkSh, hasLeg>>
         ELSE /\ Abort(p)
              /\ lastExit' = IF mode[p] = "rw" THEN "clean" ELSE "other"
              /\ UNCHANGED <<names, lkName>>
    /\ UNCHANGED <<namesD, Files, live, liveD, XState, lkNameD, nextGen, fdGen, ph, mode, tgt,
                   OldBin, acked, why, opens, olds, rdDir, power>>

Closing(p) ==
    /\ st[p] = "closing"
    /\ namesD' = names /\ lkNameD' = lkName
    /\ Abort(p)
    /\ lastExit' = IF lastExit = "tidy" THEN "clean" ELSE lastExit
    /\ UNCHANGED <<names, Files, live, liveD, XState, lkName, nextGen, fdGen, ph, mode, tgt,
                   OldBin, acked, why, opens, olds, rdDir, power>>

\* A process exit at any point (an error that stops it, or a kill): the OS
\* drops its locks; names and the page cache stay.
Crash(p) ==
    /\ st[p] # "idle"
    /\ Abort(p)
    /\ lastExit' = "crash"
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, lkName, lkNameD, nextGen, fdGen,
                   ph, mode, tgt, OldBin, acked, why, opens, olds, rdDir, power>>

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
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, fdGen, lkEx, lkSh, st, ph, mode,
                   tgt, exH, shH, hasLeg, oldAcked, nextU, acked, opens, power, lastExit, rdDir>>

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
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, lkName, lkNameD, nextGen, fdGen,
                   lkSh, st, ph, mode, tgt, exH, shH, hasLeg, oldG, oldAcked, nextU, acked, why,
                   opens, olds, rdDir, power>>

\* mod.rs L831-865: a live sidecar is the data; with X.alopex absent or
\* shorter than a header and a footer (a 0-byte marker) the directory is
\* the data (it creates lsm.wal there). Otherwise discard the directory,
\* create an empty one and rebuild it from a container whose header it
\* accepts and whose footer is at the end of the file; else fail there,
\* leaving the empty directory. It reads X.alopex and never writes it.
OldStart ==
    /\ old = "locked"
    /\ LET X == names["X"] IN
       CASE LiveSide(names, live) \/ (names["Xd"] # None /\ (X = None \/ fmt[X] = "marker")) ->
              /\ old' = "rw"
              /\ live' = TRUE /\ liveD' = TRUE
              /\ UNCHANGED <<names, namesD, Files, why>>
         [] names["Xd"] = None /\ (X = None \/ fmt[X] = "marker") /\ Alloc # None ->
              \* nothing to restore: an empty directory becomes the database
              /\ names' = [names EXCEPT !["Xd"] = Alloc]
              /\ namesD' = [namesD EXCEPT !["Xd"] = Alloc]
              /\ NewFile(Alloc, "dir", {})
              /\ live' = TRUE /\ liveD' = TRUE
              /\ old' = "rw"
              /\ why' = [why EXCEPT !["Xd"] = "old"]
         [] X # None /\ fmt[X] \in {"container", "built", "new"} /\ Alloc # None ->
              LET d == Alloc
                  ok == OldReadable(X)
              IN
              /\ names' = [names EXCEPT !["Xd"] = d]
              /\ namesD' = [namesD EXCEPT !["Xd"] = d]
              /\ NewFile(d, "dir", IF ok THEN dat[X] ELSE {})
              /\ live' = ok /\ liveD' = ok
              /\ old' = IF ok THEN "rw" ELSE "failing"
              /\ why' = [why EXCEPT !["Xd"] = "old"]
         [] OTHER ->
              /\ old' = "failing"
              /\ UNCHANGED <<names, namesD, Files, live, liveD, why>>
    /\ UNCHANGED <<XState, LockFile, st, ph, mode, tgt, Locks, oldG, oldAcked,
                   nextU, acked, opens, olds, rdDir, power, lastExit>>

\* It acknowledges an update once its WAL in the sidecar is synced.
OldWrite ==
    /\ old = "rw"
    /\ nextU <= MaxOldW
    /\ names["Xd"] # None
    /\ dat' = [dat EXCEPT ![names["Xd"]] = dat[names["Xd"]] \cup {nextU}]
    /\ oldAcked' = oldAcked \cup {nextU}
    /\ nextU' = nextU + 1
    /\ UNCHANGED <<names, namesD, fmt, nextU0, live, liveD, XState, LockFile, st, ph,
                   mode, tgt, Locks, old, oldG, acked, why, opens, olds, rdDir, power, lastExit>>

\* container.rs L290-296, L591-616: at close it writes a new container to
\* a temp file, syncs it, renames it onto X.alopex, syncs the directory;
\* then unlinks lsm.wal, syncs, and removes the sidecar.
OldClose ==
    /\ old = "rw"
    /\ names["Xd"] # None
    /\ Alloc # None
    /\ LET n == Alloc IN
         /\ NewFile(n, "container", dat[names["Xd"]])
         /\ names' = [names EXCEPT !["X"] = n, !["Xd"] = None]
         /\ namesD' = [namesD EXCEPT !["X"] = n, !["Xd"] = None]
    /\ live' = FALSE /\ liveD' = FALSE
    /\ hdr' = "legacy" /\ hdrD' = "legacy" /\ sec' = "ok"
    /\ tl' = "none" /\ tlD' = "none" /\ tdat' = {} /\ tdatD' = {} /\ tside' = FALSE /\ tsideD' = FALSE
    /\ old' = "idle" /\ lkEx' = [g \in Gens |-> lkEx[g] \ {Old}]
    /\ lastExit' = "old"
    /\ UNCHANGED <<lkName, lkNameD, nextGen, fdGen, lkSh, st, ph, mode, tgt, exH, shH,
                   hasLeg, oldG, oldAcked, nextU, acked, why, opens, olds, rdDir, power>>

\* It exits after a failed open, or stops at any point while it runs.
OldExit ==
    /\ old \in {"opened", "locked", "rw", "failing"}
    /\ old' = "idle" /\ lkEx' = [g \in Gens |-> lkEx[g] \ {Old}]
    /\ lastExit' = "old"
    /\ UNCHANGED <<names, namesD, Files, live, liveD, XState, lkName, lkNameD, nextGen, fdGen,
                   lkSh, st, ph, mode, tgt, exH, shH, hasLeg, oldG, oldAcked, nextU, acked, why,
                   opens, olds, rdDir, power>>

(* ---------------- power loss ---------------- *)

Pick(d, v) == IF d = v THEN {d} ELSE {d, v}

\* An unsynced append or truncation of the container's tail. Every block
\* that reached media is either whole or fails its checksum; blocks reach
\* media in any order.
TailOut(d, v) ==
    IF d = v THEN {d}
    ELSE {d, v}
         \cup (IF d = "none" /\ v \in {"area", "prep"} THEN {"short", "bad"} ELSE {})
         \cup (IF d \in {"none", "short"} /\ v = "prep" THEN {"area", "badprep"} ELSE {})
         \cup (IF d \in {"short", "area", "prep"} /\ v \in {"none", "short"} THEN {"none", "short"} ELSE {})

\* Every process stops. Each unsynced change is kept or dropped; an unsynced
\* first sector may be torn (the header and the start of the first legacy
\* table with it).
PowerLoss ==
    /\ power < MaxPower
    /\ \E h \in (IF hdr = hdrD THEN {hdrD} ELSE {hdrD, hdr, "torn"}),
          t \in TailOut(tlD, tl),
          lv \in Pick(liveD, live),
          lk \in Pick(lkNameD, lkName),
          x \in Pick(namesD["X"], names["X"]),
          xd \in Pick(namesD["Xd"], names["Xd"]) :
         LET nm == [n \in Names |-> IF n = "X" THEN x ELSE xd]
             keepOld == t = tlD
         IN
         /\ names' = nm /\ namesD' = nm
         /\ hdr' = h /\ hdrD' = h
         /\ sec' = CASE h = "torn" -> "torn" [] h = "new" -> sec [] OTHER -> "ok"
         /\ tl' = t /\ tlD' = t
         /\ tdat' = (IF keepOld THEN tdatD ELSE tdat) /\ tdatD' = tdat'
         /\ tside' = (IF keepOld THEN tsideD ELSE tside) /\ tsideD' = tside'
         /\ live' = lv /\ liveD' = lv
         /\ lkName' = lk /\ lkNameD' = lk
    /\ st' = [p \in Procs |-> "idle"]
    /\ exH' = [i \in Inodes |-> {}]
    /\ shH' = [i \in Inodes |-> {}]
    /\ lkEx' = [g \in Gens |-> {}] /\ lkSh' = [g \in Gens |-> {}]
    /\ hasLeg' = [p \in Procs |-> FALSE]
    /\ old' = "idle"
    /\ lastExit' = IF (\E p \in Procs : st[p] # "idle") \/ old # "idle" THEN "crash" ELSE lastExit
    /\ power' = power + 1
    /\ UNCHANGED <<Files, nextGen, fdGen, ph, mode, tgt, oldG, oldAcked,
                   nextU, acked, why, opens, olds, rdDir>>

Next ==
    \/ \E p \in Procs :
        \/ Begin(p, "rw") \/ Begin(p, "ro") \/ Lock(p) \/ Recheck(p) \/ LegacyOpen(p) \/ LockLegacy(p)
        \/ OpenSync(p) \/ Decide(p) \/ DecideStale(p) \/ Fail(p) \/ Trunc(p) \/ Adopt(p) \/ Build(p) \/ DropEarly(p)
        \/ Write(p) \/ Close(p) \/ Closing(p) \/ Crash(p)
    \/ OldOpenLock \/ OldFlock \/ OldStart \/ OldWrite \/ OldClose \/ OldExit
    \/ PowerLoss

Spec == Init /\ [][Next]_vars

(* ---------------- properties ---------------- *)

TypeOK ==
    /\ names \in [Names -> Inodes \cup {None}] /\ namesD \in [Names -> Inodes \cup {None}]
    /\ hdr \in {"legacy", "new", "torn", "none"} /\ hdrD \in {"legacy", "new", "torn", "none"}
    /\ sec \in {"ok", "torn"}
    /\ tl \in Tails /\ tlD \in Tails
    /\ live \in BOOLEAN /\ liveD \in BOOLEAN /\ tside \in BOOLEAN /\ tsideD \in BOOLEAN
    /\ st \in [Procs -> {"idle", "locking", "locked", "legopen", "lockleg", "osync", "decide", "fail", "trunc",
                         "adopt", "build", "rw", "ro", "closing"}]
    /\ old \in {"idle", "opened", "locked", "rw", "failing"}
    /\ why \in [Extra -> {"none", "old", "leg"}]
    /\ lastExit \in {"none", "clean", "crash", "old", "other", "tidy"}

\* One process at a time writes the database.
OneWriter == Cardinality(Writers) <= 1
\* A writer holds the exclusive lock of the file it works on.
WriterHoldsLock == \A p \in Writers : p \in exH[tgt[p]]
\* A writer writes the file that X.alopex names, never an unlinked one.
WriterOnLiveFile ==
    \A p \in Writers : (st[p] \in {"rw", "adopt", "trunc"} \/ (st[p] = "build" /\ ph[p] >= 1)) => tgt[p] = names["X"]
\* No reader shares the live file with a writer.
NoReaderBesideWriter ==
    \A p, q \in Procs : (st[p] = "rw" /\ st[q] = "ro") => tgt[q] # tgt[p]
\* While an old binary writes, no new process writes the current format,
\* takes a migration past the point where it checks for v0.8.17, or reads
\* the directory v0.8.17 writes. (A new reader may read a container file
\* while v0.8.17 runs: v0.8.17 never writes that file in place.)
OldAlone ==
    old = "rw" =>
        \A p \in Procs :
            /\ st[p] \notin {"rw", "closing", "build"}
            /\ ~(st[p] = "adopt" /\ ph[p] >= 3)
            /\ (st[p] = "ro" => (tgt[p] # names["Xd"] /\ ~rdDir[p]))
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
\* The next open never finds a live v0.8.17 sidecar beside a committed
\* current-format X.alopex (an open that must fail).
NoStrandedSidecar ==
    LET Stranded(nm, h, lv) ==
            LiveSide(nm, lv) /\ nm["X"] # None
            /\ ((fmt[nm["X"]] = "container" /\ h = "new") \/ fmt[nm["X"]] = "new")
    IN ~Stranded(names, hdr, live) /\ ~Stranded(namesD, hdrD, liveD)

AtRest == (\A p \in Procs : st[p] = "idle") /\ old = "idle"

\* P1: when no process runs, however the last one ended, no name exists
\* that the new version made for itself. An extra name is one v0.8.x made,
\* or X.alopex.lock made by the new version while a live v0.8.x directory
\* was the data (O9).
NoOwnNamesAtRest ==
    AtRest => \A n \in Extra : (Exists(n, names, lkName) \/ Exists(n, namesD, lkNameD))
                                  => why[n] \in {"old", "leg"}
\* P2: when no process runs and no live v0.8.x directory holds the data,
\* X.alopex read alone gives everything (what the opener reads, and it is
\* not lost), now and after a power loss.
XOnly(nm, h, t, d, sd) == View([nm EXCEPT !["Xd"] = None], h, t, d, sd, FALSE)
XAloneAtRest ==
    AtRest =>
        /\ ~LiveSide(names, live) => (XOnly(names, hdr, tl, tdat, tside) = CurView /\ CurView.k # "lost")
        /\ ~LiveSide(namesD, liveD) => (XOnly(namesD, hdrD, tlD, tdatD, tsideD) = DurView /\ DurView.k # "lost")
\* When the last process to exit was a writer of the new version that
\* closed cleanly, only X.alopex exists, on media too.
SingleFileAtRest ==
    (AtRest /\ lastExit = "clean")
        => /\ names["X"] # None /\ names["Xd"] = None
           /\ namesD = names /\ lkName = None /\ lkNameD = None
=============================================================================
