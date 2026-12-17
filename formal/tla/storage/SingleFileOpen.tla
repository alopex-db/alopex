------------------------------ MODULE SingleFileOpen ------------------------------
(***************************************************************************)
(* FM-STORAGE-002: which process may write X.alopex, how a legacy v0.8    *)
(* layout becomes the r10 format, and which names exist when no process   *)
(* runs. Models design rules O1-O6 of alopex-db/docs                       *)
(* design/storage-layer-boundaries-design.md (r10).                        *)
(* Names: "X" = X.alopex, "Xnew" = X.alopex.new, "Xd" = X.alopex.d/.        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Procs,      \* processes that may open the database
          Start,      \* "LegacyFile", "LegacyDir", "LegacyBoth" or "New"
          MaxOpens,   \* bound on open attempts
          Unsafe      \* "none" or the name of one rule switched off

Names == {"X", "Xnew", "Xd"}
Inodes == 1..6
None == 0

InitNames ==
    CASE Start = "LegacyFile" -> [n \in Names |-> IF n = "X" THEN 1 ELSE None]
      [] Start = "LegacyDir"  -> [n \in Names |-> IF n = "Xd" THEN 2 ELSE None]
      [] Start = "LegacyBoth" -> [n \in Names |-> CASE n = "X" -> 1 [] n = "Xd" -> 2 [] OTHER -> None]
      [] OTHER                -> [n \in Names |-> IF n = "X" THEN 3 ELSE None]
InitFmt == [i \in Inodes |-> CASE i \in {1, 2} -> "legacy" [] i = 3 -> "new" [] OTHER -> "none"]

VARIABLES names, fmt, nextIno, st, mode, tgt, newIno, exH, shH, opens, lastExit

vars == <<names, fmt, nextIno, st, mode, tgt, newIno, exH, shH, opens, lastExit>>

\* O1: the lock target is X.alopex, else the legacy directory.
Target == IF names["X"] # None THEN names["X"] ELSE names["Xd"]
Writers == {p \in Procs : st[p] \in {"build", "built", "renamed", "rw"}}
Holds(p) == {i \in Inodes : p \in exH[i] \/ p \in shH[i]}

Init ==
    /\ names = InitNames
    /\ fmt = InitFmt
    /\ nextIno = 4
    /\ st = [p \in Procs |-> "idle"]
    /\ mode = [p \in Procs |-> "ro"]
    /\ tgt = [p \in Procs |-> None]
    /\ newIno = [p \in Procs |-> None]
    /\ exH = [i \in Inodes |-> {}]
    /\ shH = [i \in Inodes |-> {}]
    /\ opens = 0
    /\ lastExit = "none"

Begin(p, m) ==
    /\ st[p] = "idle"
    /\ opens < MaxOpens
    /\ Target # None
    /\ st' = [st EXCEPT ![p] = "locking"]
    /\ mode' = [mode EXCEPT ![p] = m]
    /\ tgt' = [tgt EXCEPT ![p] = Target]
    /\ opens' = opens + 1
    /\ UNCHANGED <<names, fmt, nextIno, newIno, exH, shH, lastExit>>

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
    /\ UNCHANGED <<names, fmt, nextIno, mode, tgt, newIno, opens, lastExit>>

Release(p) ==
    /\ exH' = [i \in Inodes |-> exH[i] \ {p}]
    /\ shH' = [i \in Inodes |-> shH[i] \ {p}]

\* O3: after locking, the target must still be the inode at the name;
\* otherwise unlock and start again.
Recheck(p) ==
    /\ st[p] = "locked"
    /\ IF Target = tgt[p] \/ Unsafe = "no_recheck"
         THEN \/ /\ mode[p] = "ro"
                 /\ st' = [st EXCEPT ![p] = "ro"]
                 /\ UNCHANGED <<names, exH, shH>>
              \/ /\ mode[p] = "rw" /\ fmt[tgt[p]] = "new"
                 \* O5: leftovers of an interrupted import go, under the lock.
                 /\ names' = [names EXCEPT !["Xnew"] = None, !["Xd"] = None]
                 /\ st' = [st EXCEPT ![p] = "rw"]
                 /\ UNCHANGED <<exH, shH>>
              \/ /\ mode[p] = "rw" /\ fmt[tgt[p]] = "legacy"
                 /\ st' = [st EXCEPT ![p] = "build"]
                 /\ UNCHANGED <<names, exH, shH>>
         ELSE /\ st' = [st EXCEPT ![p] = "idle"]
              /\ Release(p)
              /\ UNCHANGED names
    /\ UNCHANGED <<fmt, nextIno, mode, tgt, newIno, opens, lastExit>>

\* O4: build the r10 file under X.alopex.new and lock it before it gets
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
    /\ UNCHANGED <<shH, mode, tgt, opens, lastExit>>

\* O4: the commit point is the rename onto X.alopex (file and directory synced).
Rename(p) ==
    /\ st[p] = "built"
    /\ names["Xnew"] = newIno[p]
    /\ names' = [names EXCEPT !["X"] = newIno[p], !["Xnew"] = None]
    /\ st' = [st EXCEPT ![p] = "renamed"]
    /\ UNCHANGED <<fmt, nextIno, mode, tgt, newIno, exH, shH, opens, lastExit>>

\* Unsafe variant: remove the legacy directory before the commit point.
DropEarly(p) ==
    /\ Unsafe = "drop_legacy_early"
    /\ st[p] = "built"
    /\ names' = [names EXCEPT !["Xd"] = None]
    /\ UNCHANGED <<fmt, nextIno, st, mode, tgt, newIno, exH, shH, opens, lastExit>>

\* O5: after the commit point the legacy directory is removed; the writer
\* keeps only the lock of the new file.
Finish(p) ==
    /\ st[p] = "renamed"
    /\ names' = [names EXCEPT !["Xd"] = None]
    /\ exH' = [i \in Inodes |-> IF i = newIno[p] THEN {p} ELSE exH[i] \ {p}]
    /\ tgt' = [tgt EXCEPT ![p] = newIno[p]]
    /\ st' = [st EXCEPT ![p] = "rw"]
    /\ UNCHANGED <<fmt, nextIno, mode, newIno, shH, opens, lastExit>>

\* O6: close checkpoints inside X.alopex (FM-STORAGE-001) and unlocks.
Close(p) ==
    /\ st[p] \in {"rw", "ro"}
    /\ st' = [st EXCEPT ![p] = "idle"]
    /\ Release(p)
    /\ lastExit' = IF mode[p] = "rw" THEN "clean" ELSE lastExit
    /\ UNCHANGED <<names, fmt, nextIno, mode, tgt, newIno, opens>>

\* A crash at any step: the OS drops the process's locks; names stay.
Crash(p) ==
    /\ st[p] # "idle"
    /\ st' = [st EXCEPT ![p] = "idle"]
    /\ Release(p)
    /\ lastExit' = IF mode[p] = "rw" THEN "crash" ELSE lastExit
    /\ UNCHANGED <<names, fmt, nextIno, mode, tgt, newIno, opens>>

Next ==
    \E p \in Procs :
        \/ Begin(p, "rw") \/ Begin(p, "ro") \/ Lock(p) \/ Recheck(p)
        \/ Build(p) \/ Rename(p) \/ DropEarly(p) \/ Finish(p) \/ Close(p) \/ Crash(p)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ names \in [Names -> Inodes \cup {None}]
    /\ st \in [Procs -> {"idle", "locking", "locked", "build", "built", "renamed", "rw", "ro"}]
    /\ lastExit \in {"none", "clean", "crash"}

\* One process at a time writes the database.
OneWriter == Cardinality(Writers) <= 1
\* A writer writes the file that X.alopex names, never an unlinked one.
WriterOnLiveFile == \A p \in Procs : st[p] = "rw" => tgt[p] = names["X"]
\* No reader shares the live file with a writer.
NoReaderBesideWriter ==
    \A p, q \in Procs : (st[p] = "rw" /\ st[q] = "ro") => tgt[q] # tgt[p]
\* The data is always reachable: either X.alopex is in the r10 format, or
\* every legacy name is still there unchanged.
DataReachable ==
    \/ names["X"] # None /\ fmt[names["X"]] = "new"
    \/ /\ names["X"] = InitNames["X"]
       /\ names["Xd"] = InitNames["Xd"]
\* When no process runs and the last writer closed cleanly, only X.alopex exists.
SingleFileAtRest ==
    ((\A p \in Procs : st[p] = "idle") /\ lastExit = "clean")
        => (names["X"] # None /\ names["Xnew"] = None /\ names["Xd"] = None)
\* After a crash, nothing besides X.alopex, X.alopex.new and the legacy
\* directory can exist, and the legacy directory only if it existed at start.
CrashLeftovers == names["Xd"] # None => names["Xd"] = InitNames["Xd"]
=============================================================================
