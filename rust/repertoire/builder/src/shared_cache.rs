//! One writer per cache file, any number of readers.
//!
//! A cache file (the lookups' cache) has one writer at a time: the process
//! holding an exclusive OS lock on `<file>.lock` (released by the OS when the process ends, so a
//! crash leaves no stale lock). Before this, a second process on the same cache was refused, so two
//! jobs that share a cache (a scoring run beside a build) could not run at once.
//!
//! A process that cannot take the lock is a **reader**: it reads the cache as it stands (only whole,
//! valid records; it never cuts or rewrites the file) and writes what it adds to a **side file** of
//! its own, `<stem>.side-<pid>-<nanos>.<ext>`, locked the same way for its lifetime. Readers also
//! read the side files they find, so they reuse each other's work. The next process that opens the
//! cache as its writer merges every side file whose owner has gone (its lock is free) into the
//! cache and deletes it; a side file still locked is read but left for a later writer.
use anyhow::{Context, Result};
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};

/// `<file>.lock`
pub fn lock_path(file: &Path) -> PathBuf {
    let mut s = file.as_os_str().to_owned();
    s.push(".lock");
    PathBuf::from(s)
}

/// The exclusive lock on `<file>.lock` if free (held while the returned handle lives).
pub fn try_lock(file: &Path) -> Result<Option<File>> {
    let lp = lock_path(file);
    let lock = OpenOptions::new().create(true).truncate(false).write(true).open(&lp).with_context(|| format!("open {}", lp.display()))?;
    match lock.try_lock() {
        Ok(()) => Ok(Some(lock)),
        Err(std::fs::TryLockError::WouldBlock) => Ok(None),
        Err(std::fs::TryLockError::Error(e)) => Err(e).with_context(|| format!("lock {}", lp.display())),
    }
}

fn stem_ext(file: &Path) -> (String, String) {
    let stem = file.file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
    let ext = file.extension().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
    (stem, ext)
}

/// The side files of `file` present now (any owner), in name order.
pub fn side_files(file: &Path) -> Result<Vec<PathBuf>> {
    let dir = file.parent().unwrap_or(Path::new("."));
    let (stem, ext) = stem_ext(file);
    let (pre, post) = (format!("{stem}.side-"), format!(".{ext}"));
    let mut out = Vec::new();
    let rd = match std::fs::read_dir(dir) {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(out),
        Err(e) => return Err(e).with_context(|| format!("list {}", dir.display())),
    };
    for e in rd {
        let e = e?;
        let name = e.file_name().to_string_lossy().into_owned();
        if name.starts_with(&pre) && name.ends_with(&post) && name.len() > pre.len() + post.len() {
            out.push(e.path());
        }
    }
    out.sort();
    Ok(out)
}

/// A new side file name for this process and its lock (the file itself is not created).
pub fn new_side(file: &Path) -> Result<(PathBuf, File)> {
    let (stem, ext) = stem_ext(file);
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
    let side = file.with_file_name(format!("{stem}.side-{}-{nanos}.{ext}", std::process::id()));
    let lock = try_lock(&side)?.with_context(|| format!("{} is locked", side.display()))?;
    Ok((side, lock))
}

/// Delete a merged side file and its lock file (the lock handle is dropped first).
pub fn remove_side(side: &Path, lock: File) {
    if let Err(e) = std::fs::remove_file(side) {
        eprintln!("cache: could not delete the merged side file {} ({e}); a later writer merges it again", side.display());
    }
    drop(lock);
    let _ = std::fs::remove_file(lock_path(side));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn side_files_are_found_and_locked() {
        let dir = std::env::temp_dir().join(format!("shared-cache-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let main = dir.join("c.bin");
        let w = try_lock(&main).unwrap();
        assert!(w.is_some());
        // a second handle (another process, as far as the OS is concerned) cannot take it
        assert!(try_lock(&main).unwrap().is_none());
        let (side, lock) = new_side(&main).unwrap();
        std::fs::write(&side, b"x").unwrap();
        std::fs::write(dir.join("c.side-.bin"), b"").unwrap(); // not a side file (no id)
        std::fs::write(dir.join("other.side-1-2.bin"), b"").unwrap();
        assert_eq!(side_files(&main).unwrap(), vec![side.clone()]);
        assert!(try_lock(&side).unwrap().is_none(), "the owner holds its side file");
        drop(lock);
        let l2 = try_lock(&side).unwrap().expect("free once the owner is gone");
        remove_side(&side, l2);
        assert!(side_files(&main).unwrap().is_empty());
        drop(w);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
