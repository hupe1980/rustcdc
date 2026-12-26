//! Durability primitives shared by everything that commits by creating or renaming a file.

use std::path::{Path, PathBuf};

use crate::core::Result;

/// fsync the parent directory of `file_path` so a preceding rename is durable.
///
/// Without this, a `rename` that returned `Ok` can still be lost on ext4/xfs if the
/// machine loses power before the directory entry reaches disk — the file the caller
/// just committed simply is not there on restart.
///
/// No-op on non-Unix platforms. Windows cannot open a directory through the ordinary
/// file API: `File::open` on one fails with `ERROR_ACCESS_DENIED` unless the handle is
/// created with `FILE_FLAG_BACKUP_SEMANTICS`, which `std` does not expose. Windows also
/// does not need it — `MoveFileEx` commits the directory entry itself.
pub fn fsync_parent_directory(file_path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        let parent = match file_path.parent() {
            None => return Ok(()),
            // A bare file name lives in the working directory.
            Some(parent) if parent.as_os_str().is_empty() => Path::new("."),
            Some(parent) => parent,
        };

        let directory = std::fs::File::open(parent).map_err(crate::core::Error::from)?;
        directory.sync_all().map_err(crate::core::Error::from)?;
    }
    #[cfg(not(unix))]
    let _ = file_path;

    Ok(())
}

/// Run `create`, then fsync the directory entry of `file_path` and of every parent directory
/// that did not exist before it. An existing file costs nothing.
///
/// Syncing the file alone keeps its bytes, not its name: after a power loss a new file can be
/// gone while the checkpoint that relies on it is there.
pub fn create_durably<T>(file_path: &Path, create: impl FnOnce() -> Result<T>) -> Result<T> {
    let missing: Vec<PathBuf> = file_path
        .ancestors()
        .take_while(|path| !path.as_os_str().is_empty() && !path.exists())
        .map(Path::to_path_buf)
        .collect();
    let created = create()?;
    for path in &missing {
        fsync_parent_directory(path)?;
    }
    Ok(created)
}

/// End the last line of `file` if a crash cut it off, so what is appended next is a line of its
/// own. The cut line stays, for whoever wants to see it. `file` must be open for reading and
/// appending.
pub fn end_last_line(file: &mut std::fs::File) -> Result<()> {
    use std::io::{Read as _, Seek as _, SeekFrom, Write as _};

    if file.metadata()?.len() == 0 {
        return Ok(());
    }
    let mut last = [0];
    file.seek(SeekFrom::End(-1))?;
    file.read_exact(&mut last)?;
    if last != *b"\n" {
        file.write_all(b"\n")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{create_durably, fsync_parent_directory};

    #[test]
    fn a_bare_file_name_syncs_the_working_directory() {
        fsync_parent_directory(std::path::Path::new("events.jsonl")).expect("the directory syncs");
    }

    #[test]
    fn missing_parents_are_created_and_synced() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("a/b/events.jsonl");
        for _ in 0..2 {
            create_durably(&path, || {
                std::fs::create_dir_all(path.parent().expect("parent"))?;
                Ok(std::fs::File::create(&path)?)
            })
            .expect("created");
        }
        assert!(path.is_file());
    }
}
