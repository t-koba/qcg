//! Windows handle verification for evidence capture and diagnostic replay only.
//!
//! Covers both workspace and separately bound package roots; other Windows
//! filesystem operations keep the documented best-effort checks.

use camino::{Utf8Component, Utf8Path, Utf8PathBuf};
use std::ffi::OsString;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::windows::{ffi::OsStringExt as _, fs::OpenOptionsExt as _, io::AsRawHandle as _};
use std::path::PathBuf;
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    FILE_LIST_DIRECTORY, FILE_NAME_NORMALIZED, FILE_READ_ATTRIBUTES, FILE_SHARE_READ,
    FILE_SHARE_WRITE, FILE_TYPE_DISK, GetFileType, GetFinalPathNameByHandleW, VOLUME_NAME_DOS,
};

pub(super) struct Root {
    path: Utf8PathBuf,
    _handle: File,
}

impl Root {
    pub(super) fn open(configured: &Utf8Path) -> io::Result<Self> {
        // The configured root may intentionally be a directory junction. Resolve
        // that trust-boundary choice first, then open and verify the ordinary
        // canonical directory rather than rejecting the root reparse point.
        let canonical = Utf8PathBuf::from_path_buf(
            dunce::canonicalize(configured)
                .map_err(|_| io::Error::other("source evidence root unavailable"))?,
        )
        .map_err(|_| io::Error::other("non-UTF-8 workspace root"))?;
        let handle = open_entry(&canonical, true).map_err(io::Error::other)?;
        let opened = final_path(&handle)?;
        if dunce::simplified(&opened) != dunce::simplified(canonical.as_std_path()) {
            return Err(io::Error::other("workspace root changed while opening"));
        }
        let path = Utf8PathBuf::from_path_buf(opened)
            .map_err(|_| io::Error::other("non-UTF-8 workspace root"))?;
        Ok(Self {
            path,
            _handle: handle,
        })
    }

    pub(super) fn relative_target<'a>(&self, target: &'a Utf8Path) -> Option<&'a Utf8Path> {
        let root = self.path.as_std_path();
        let target = target.as_std_path();
        // The resolver may strip the verbatim prefix from short DOS paths.
        target
            .strip_prefix(root)
            .or_else(|_| target.strip_prefix(dunce::simplified(root)))
            .ok()
            .and_then(Utf8Path::from_path)
    }

    pub(super) fn open_file(&self, relative: &Utf8Path) -> io::Result<File> {
        let mut components = relative.components().peekable();
        let mut expected = self.path.clone();
        // Win32 opens are path-based. Keep verified ancestors open while opening
        // and checking the next component. Delete sharing stays denied so a
        // verified root or ancestor name cannot be renamed or deleted during
        // resolution; write sharing is allowed so ordinary concurrent writers
        // are not blocked. Allowing writes does not weaken the path proof:
        // identity is the normalized handle path plus the reparse check, and
        // callers digest the exact bytes read.
        let mut parents = Vec::new();
        while let Some(component) = components.next() {
            let Utf8Component::Normal(name) = component else {
                break;
            };
            expected.push(name);
            if !expected.starts_with(&self.path) {
                break;
            }
            let directory = components.peek().is_some();
            let file = open_entry(&expected, directory)?;
            if final_path(&file)? != expected.as_std_path() {
                return Err(io::Error::other(
                    "workspace evidence opened a different path",
                ));
            }
            if !directory {
                return Ok(file);
            }
            parents.push(file);
        }
        Err(io::Error::other("invalid workspace evidence path"))
    }
}

fn open_entry(path: &Utf8Path, directory: bool) -> io::Result<File> {
    let mut options = OpenOptions::new();
    // Deny delete renames/deletes of a verified ancestor while it is held
    // open; allow concurrent read and write handles to ordinary files and
    // directories. Write sharing cannot rename the held name, and content
    // is digest-checked by the caller, so the root/path proof is unchanged.
    options.share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE);
    if directory {
        options
            // A metadata-only open does not enforce share restrictions.
            .access_mode(FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT);
    } else {
        options
            .read(true)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path)?;
    // SAFETY: the borrowed handle is live for the duration of the query.
    let kind = unsafe { GetFileType(file.as_raw_handle()) };
    if kind != FILE_TYPE_DISK {
        return Err(io::Error::other("workspace evidence is not a disk file"));
    }
    use std::os::windows::fs::MetadataExt as _;
    let metadata = file.metadata().map_err(io::Error::other)?;
    if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || !(if directory {
            metadata.is_dir()
        } else {
            metadata.is_file()
        })
    {
        return Err(io::Error::other("unexpected workspace evidence file type"));
    }
    Ok(file)
}

fn final_path(file: &File) -> io::Result<PathBuf> {
    let handle = file.as_raw_handle();
    let flags = FILE_NAME_NORMALIZED | VOLUME_NAME_DOS;
    // SAFETY: the handle is borrowed, and a null buffer with size zero queries
    // the required capacity (including the terminating NUL).
    let capacity = unsafe { GetFinalPathNameByHandleW(handle, std::ptr::null_mut(), 0, flags) };
    if capacity == 0 {
        return Err(io::Error::other(io::Error::last_os_error()));
    }
    let mut path = vec![0; capacity as usize];
    // SAFETY: the buffer has `capacity` writable UTF-16 code units.
    let len = unsafe { GetFinalPathNameByHandleW(handle, path.as_mut_ptr(), capacity, flags) };
    if len == 0 {
        return Err(io::Error::other(io::Error::last_os_error()));
    }
    if len >= capacity {
        return Err(io::Error::other("workspace evidence handle path changed"));
    }
    Ok(PathBuf::from(OsString::from_wide(&path[..len as usize])))
}
