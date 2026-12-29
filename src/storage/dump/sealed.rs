//! Sealed dump files. A dump is written in the clear beside its destination first, because its
//! header is filled in last, and then sealed into place.

use std::fs;
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};

use super::manager::DumpEncryptionSecret;
use super::verify::{is_sealed_backup, TempDecryptedFile};
use crate::crypto::backup_keys::{BackupKeyring, HEAD_LEN};
use crate::{Error, Result};

/// A dump being written in the clear. Dropping it removes the file.
pub(super) struct Stage {
    file: TempDecryptedFile,
    secret: DumpEncryptionSecret,
}

impl Stage {
    /// An empty stage for a dump that goes to `output`.
    pub fn new(output: &Path, secret: DumpEncryptionSecret) -> Result<Self> {
        let file = private_beside(output, "stage").map_err(|e| {
            Error::storage(format!(
                "Failed to create a temporary file beside {}: {e}",
                output.display()
            ))
        })?;
        Ok(Self { file, secret })
    }

    /// A stage that starts with what `output` already holds, opened with `keys`.
    pub fn continuing(output: &Path, keys: BackupKeyring) -> Result<Self> {
        let stage = Self::new(output, DumpEncryptionSecret::Keyring(keys.clone()))?;
        if output.exists() {
            if is_sealed_backup(output)? {
                fs::write(stage.path(), keys.open(&fs::read(output)?)?)?;
            } else {
                // Not `fs::copy`, which would give the stage the permissions of `output`.
                std::io::copy(&mut fs::File::open(output)?, &mut fs::File::create(stage.path())?)?;
            }
        }
        Ok(stage)
    }

    pub fn path(&self) -> &Path {
        &self.file.path
    }

    /// Seal the stage into `output` and return the file's size. `now` is the keyring the database has at
    /// this moment, when the backup is sealed under the database's own keys: a file it does not open is
    /// never written.
    pub fn seal_into(&self, output: &Path, now: Option<BackupKeyring>) -> Result<u64> {
        let clear = fs::read(self.path())?;
        let sealed = match &self.secret {
            DumpEncryptionSecret::Keyring(keys) => keys.seal(&clear)?,
            DumpEncryptionSecret::Dek(key) => BackupKeyring::from_key(*key).seal(&clear)?,
            DumpEncryptionSecret::Passphrase(passphrase) => {
                crate::crypto::envelope::seal_backup_stream(&clear, None, Some(passphrase))?
            }
        };
        drop(clear);
        let failed = |e| Error::storage(format!("Failed to write encrypted dump {}: {e}", output.display()));
        // A file already there is replaced only once the new one is complete and known to open.
        let new = NewFile::beside(output);
        fs::write(new.path(), &sealed).map_err(failed)?;
        if let Some(now) = now {
            read_dump_head(new.path(), Some(&now)).map_err(|e| {
                Error::storage(format!(
                    "the backup was not written, the database's key does not open it (was the key rotated \
                     meanwhile? then run the backup again): {e}"
                ))
            })?;
        }
        new.put_in_place(output).map_err(failed)?;
        Ok(sealed.len() as u64)
    }
}

/// A file that takes the place of another once it is complete. Dropping it before that removes it.
pub struct NewFile(TempDecryptedFile);

impl NewFile {
    /// The name of a new file for `output`, beside it; nothing is created yet.
    pub fn beside(output: &Path) -> Self {
        let output = fs::canonicalize(output).unwrap_or_else(|_| output.to_path_buf());
        Self(TempDecryptedFile {
            path: beside(&output, "seal"),
            _lock: None,
        })
    }

    pub fn path(&self) -> &Path {
        &self.0.path
    }

    /// Replace `output`, keeping the permissions and, as far as this user may, the owner it had. An
    /// `output` that cannot be renamed over is written in place: a device, a pipe, or a file mounted there.
    pub fn put_in_place(&self, output: &Path) -> std::io::Result<()> {
        let output = fs::canonicalize(output).unwrap_or_else(|_| output.to_path_buf());
        fs::File::open(self.path())?.sync_all()?;
        let present = fs::metadata(&output).ok();
        if present.as_ref().is_none_or(fs::Metadata::is_file) {
            if let Some(present) = present {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    let _ = std::os::unix::fs::chown(self.path(), Some(present.uid()), Some(present.gid()));
                }
                fs::set_permissions(self.path(), present.permissions())?;
            }
            match fs::rename(self.path(), &output) {
                Err(e) if matches!(e.kind(), ErrorKind::ResourceBusy | ErrorKind::CrossesDevices) => {}
                done => return done,
            }
        }
        write_over(self.path(), &output)
    }
}

/// Copy `new` into the existing file `output`, which stays the same file.
fn write_over(new: &Path, output: &Path) -> std::io::Result<()> {
    let mut file = fs::OpenOptions::new().write(true).truncate(true).open(output)?;
    std::io::copy(&mut fs::File::open(new)?, &mut file)?;
    if file.metadata()?.is_file() {
        file.sync_all()?;
    }
    Ok(())
}

/// A new empty file beside `output` for content in the clear: only its owner may read it, and it stays
/// locked until it is dropped, which tells it from one that a killed process left ([`remove_abandoned`]).
pub(super) fn private_beside(output: &Path, what: &str) -> std::io::Result<TempDecryptedFile> {
    let path = beside(output, what);
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let file = options.open(&path)?;
    #[cfg(unix)]
    try_lock(&file);
    Ok(TempDecryptedFile {
        path,
        _lock: Some(file),
    })
}

#[cfg(unix)]
fn try_lock(file: &fs::File) -> bool {
    use std::os::unix::io::AsRawFd;
    // SAFETY: `file` keeps the descriptor open for the call.
    unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) == 0 }
}

/// Younger files are left alone: their process may be about to lock them.
#[cfg(unix)]
const ABANDONED_AFTER: std::time::Duration = std::time::Duration::from_secs(3600);

/// Remove the temporary files beside `output` whose process was killed: most hold a dump in the clear.
/// The lock decides, and for a file of a release up to 5.5.0, which takes none, the process id in its name.
#[cfg(unix)]
fn remove_abandoned(output: &Path) {
    let dir = output.parent().filter(|dir| !dir.as_os_str().is_empty());
    let Ok(entries) = fs::read_dir(dir.unwrap_or(Path::new("."))) else {
        return;
    };
    for entry in entries.flatten() {
        let Some(pid) = entry.file_name().to_str().and_then(pid_of_temporary) else {
            continue;
        };
        let old = entry.metadata().is_ok_and(|m| {
            m.is_file()
                && m.modified()
                    .is_ok_and(|at| at.elapsed().is_ok_and(|age| age > ABANDONED_AFTER))
        });
        // SAFETY: signal 0 only asks whether the process exists.
        let gone = pid == std::process::id()
            || unsafe { libc::kill(pid as libc::pid_t, 0) } != 0
                && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
        if old && gone && fs::File::open(entry.path()).is_ok_and(|file| try_lock(&file)) {
            let removed = fs::remove_file(entry.path());
            tracing::warn!(
                "temporary file {} of a dump or restore that was killed: removed: {}",
                entry.path().display(),
                removed.is_ok()
            );
        }
    }
}

/// The process id in a name that [`beside`] made.
#[cfg(unix)]
fn pid_of_temporary(name: &str) -> Option<u32> {
    let (what, rest) = name
        .strip_prefix(".heliodump-")?
        .strip_suffix(".tmp")?
        .split_once('-')?;
    let (pid, _) = rest.split_once('-')?;
    matches!(what, "stage" | "seal" | "dec").then(|| pid.parse().ok())?
}

fn beside(output: &Path, what: &str) -> PathBuf {
    #[cfg(unix)]
    remove_abandoned(output);
    output.with_file_name(format!(
        ".heliodump-{what}-{}-{}.tmp",
        std::process::id(),
        uuid::Uuid::new_v4()
    ))
}

/// The first 64 KiB of a dump in the clear, opened with `keys` when it is sealed. An error says which key
/// it needs, without reading the rest of it.
pub fn read_dump_head(path: &Path, keys: Option<&BackupKeyring>) -> Result<Vec<u8>> {
    let mut head = Vec::new();
    fs::File::open(path)?.take(HEAD_LEN as u64).read_to_end(&mut head)?;
    if !crate::crypto::is_sealed_backup_stream(&head) {
        return Ok(head);
    }
    let Some(keys) = keys else {
        return Err(Error::storage(
            "the backup is encrypted (HBAK0001) and no key was given: name the configuration of the database it was \
             made from with `--config`",
        ));
    };
    keys.first_chunk(&head)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// A key-encryption key rotated while the dump was written: nothing is reported as a backup, and the
    /// backup that was there stays.
    #[test]
    fn a_backup_the_database_cannot_open_is_not_written() {
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("t.heliodump");
        let keys = BackupKeyring::from_key([1; 32]);
        let write = |rows: &[u8], now: &BackupKeyring| {
            let stage = Stage::new(&output, DumpEncryptionSecret::Keyring(keys.clone())).unwrap();
            fs::write(stage.path(), rows).unwrap();
            stage.seal_into(&output, Some(now.clone()))
        };
        let rotated = BackupKeyring::from_key([2; 32]);
        let refused = write(b"rows", &rotated).unwrap_err().to_string();
        assert!(refused.contains("was not written"), "{refused}");
        assert!(refused.contains(&rotated.fingerprint()), "{refused}");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);

        write(b"first", &keys).unwrap();
        write(b"second", &rotated).unwrap_err();
        assert_eq!(read_dump_head(&output, Some(&keys)).unwrap(), b"first");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    /// Content in the clear is for its owner alone, also when it starts from a file others may read.
    #[cfg(unix)]
    #[test]
    fn the_stage_is_private_and_the_backup_keeps_its_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("t.heliodump");
        fs::write(&output, b"clear").unwrap();
        fs::set_permissions(&output, fs::Permissions::from_mode(0o644)).unwrap();
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        let keys = BackupKeyring::from_key([1; 32]);
        let stage = Stage::continuing(&output, keys.clone()).unwrap();
        assert_eq!(fs::read(stage.path()).unwrap(), b"clear");
        assert_eq!(mode(stage.path()), 0o600);
        stage.seal_into(&output, Some(keys.clone())).unwrap();
        assert_eq!(mode(&output), 0o644);
        let sealed = Stage::continuing(&output, keys.clone()).unwrap();
        assert_eq!(mode(sealed.path()), 0o600);
        let opened = super::super::verify::decrypt_to_temp(&output, &DumpEncryptionSecret::Keyring(keys)).unwrap();
        assert_eq!(mode(&opened.path), 0o600);
    }

    #[cfg(unix)]
    #[test]
    fn what_a_killed_process_left_is_removed_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("t.heliodump");
        // Beyond the largest process id, so nobody's.
        let gone = u32::try_from(i32::MAX).unwrap();
        let file = |what: &str, pid: u32, hours: u64| {
            let path = dir.path().join(format!(".heliodump-{what}-{pid}-{hours}.tmp"));
            let file = fs::File::create(&path).unwrap();
            let age = std::time::Duration::from_secs(hours * 3600);
            file.set_modified(std::time::SystemTime::now() - age).unwrap();
            (path, file)
        };
        let removed = [file("stage", gone, 2).0, file("dec", std::process::id(), 2).0];
        let (locked, lock) = file("stage", std::process::id(), 3);
        assert!(try_lock(&lock));
        let kept = [
            file("stage", gone, 0).0,
            file("stage", std::os::unix::process::parent_id(), 2).0,
            file("other", gone, 2).0,
            locked,
        ];
        let stage = Stage::new(&output, DumpEncryptionSecret::Dek([1; 32])).unwrap();
        assert!(stage.path().exists());
        for path in &removed {
            assert!(!path.exists(), "{}", path.display());
        }
        for path in &kept {
            assert!(path.exists(), "{}", path.display());
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_file_that_cannot_be_renamed_over_is_written_in_place() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let (new, output) = (dir.path().join("new"), dir.path().join("output"));
        fs::write(&new, b"new").unwrap();
        fs::write(&output, b"longer than the new one").unwrap();
        let inode = fs::metadata(&output).unwrap().ino();
        write_over(&new, &output).unwrap();
        assert_eq!(fs::read(&output).unwrap(), b"new");
        assert_eq!(fs::metadata(&output).unwrap().ino(), inode);
    }
}
