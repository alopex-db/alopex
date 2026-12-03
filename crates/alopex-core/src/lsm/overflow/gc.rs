//! Only the exclusive LSM owner may collect after durable checkpoint/WAL
//! reclamation or complete recovery reconciliation. Unknown names remain charged.

use super::*;

pub(super) use disk::garbage::Reference;
use disk::garbage::{identity, retired};

fn collectible(name: &str, checkpoint: u64) -> bool {
    identity(name).is_some_and(|((_, lsn), extension)| {
        extension == "tmp" || (extension == "spool" && lsn <= checkpoint)
    })
}

pub(super) fn collect(directory: &Path, checkpoint: u64) -> Result<()> {
    collect_matching(directory, |name| collectible(name, checkpoint))
}

// Only called after complete v3 replay, activation, and SST discovery succeed.
// The sorted reference index is bounded by the configured replay budget; a
// directory scan needs no file list or payload allocation.
pub(super) fn collect_recovered(directory: &Path, references: &[Reference]) -> Result<()> {
    collect_matching(directory, |name| {
        identity(name).is_some_and(|(reference, extension)| {
            extension == "tmp"
                || (extension == "spool" && references.binary_search(&reference).is_err())
        })
    })
}

fn collect_matching(directory: &Path, predicate: impl Fn(&str) -> bool) -> Result<()> {
    // Validate the entire directory before deleting anything, including symlinks.
    disk::directory_usage(directory)?;
    let mut changed = false;
    let mut failure = None;
    for entry in fs::read_dir(directory)? {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                failure = Some(error.into());
                break;
            }
        };
        let should_collect = entry
            .file_name()
            .to_str()
            .is_some_and(|name| retired(name).is_some() || predicate(name));
        if !should_collect {
            continue;
        }
        if let Err(error) = fault(5) {
            failure = Some(error);
            break;
        }
        #[cfg(windows)]
        let removed = disk::garbage::remove(&entry.path()).map_err(Error::from);
        #[cfg(not(windows))]
        let removed = fs::remove_file(entry.path()).map_err(Error::from);
        match removed {
            Ok(()) => changed = true,
            Err(error) => {
                failure = Some(error);
                break;
            }
        }
    }
    if failure.is_none() {
        failure = fault(6).err();
    }
    #[cfg(not(windows))]
    if changed {
        if let Err(error) = disk::sync_dir(directory) {
            if failure.is_none() {
                failure = Some(error);
            }
        }
    }
    #[cfg(windows)]
    let _deleted_any = changed;
    failure.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]
        #[test]
        fn sealed_gc_obeys_inclusive_checkpoint(lsn in 1u64..20, checkpoint in 0u64..20) {
            let name = format!("{}-{lsn:016x}.spool", "01".repeat(16));
            prop_assert_eq!(collectible(&name, checkpoint), lsn <= checkpoint);
            prop_assert!(collectible(&name.replace(".spool", ".tmp"), checkpoint));
        }
    }

    #[test]
    fn foreign_or_malformed_names_are_never_collected() {
        for name in [
            "other.tmp",
            "../../foo.spool",
            "ééééééééééééééééééééééééé.spool",
            "00000000000000000000000000000000-0000000000000001.spool",
            "01010101010101010101010101010101-0000000000000000.spool",
            "01010101010101010101010101010101-0000000000000001.other",
        ] {
            assert!(!collectible(name, u64::MAX));
        }
    }
}
