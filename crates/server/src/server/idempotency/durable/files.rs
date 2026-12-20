use super::diagnostic::{InvalidFile, StoreError, StoreIo};
use camino::Utf8Path;
use std::fs::File;
use std::io;

/// No-follow leaf opens relative to pinned immediate parents on Unix/Windows.
/// Ancestors of that parent, including the configured store, must stay trusted.
/// Create via O_EXCL then open existing: avoids macOS racing-create ENOENT.
/// Bounded retry on deletion churn; links and persistent churn fail closed.
pub(super) fn open_no_follow(
    path: &camino::Utf8Path,
    read: bool,
    write: bool,
    create: bool,
    create_new: bool,
) -> io::Result<File> {
    if create && !create_new {
        return open_no_follow_or_create(path, read, write);
    }
    open_anchored(path, read, write, create_new).map(|opened| opened.file)
}
/// A lock is a read-write no-follow open; `create` materializes a missing file.
pub(super) fn open_lock(path: &camino::Utf8Path, create: bool) -> Result<File, StoreError> {
    open_no_follow(path, true, true, create, false).at("open_lock", path)
}
/// Evidence and journals are read through the same no-follow opener.
pub(super) fn open_read(path: &camino::Utf8Path) -> io::Result<File> {
    open_no_follow(path, true, false, false, false)
}
fn open_no_follow_or_create(path: &camino::Utf8Path, read: bool, write: bool) -> io::Result<File> {
    let mut last_error = io::Error::from(io::ErrorKind::NotFound);
    for _ in 0..8 {
        let opened = match open_no_follow(path, read, write, true, true) {
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                open_no_follow(path, read, write, false, false)
            }
            result => result,
        };
        match opened {
            // Deleted during either creation or the existing-file open: retry.
            Err(error) if error.kind() == io::ErrorKind::NotFound => last_error = error,
            result => return result,
        }
    }
    Err(last_error)
}
fn file_parts(path: &camino::Utf8Path) -> io::Result<(&camino::Utf8Path, &str)> {
    match (path.parent(), path.file_name()) {
        (Some(dir), Some(name))
            if !["", ".", ".."].contains(&name) && !name.contains(['\0', '/', '\\', ':']) =>
        {
            Ok((dir, name))
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unsafe idempotency path",
        )),
    }
}
#[cfg(unix)]
fn pin_parent(dir: &camino::Utf8Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt as _;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(dir)
}
#[derive(Debug)]
pub(super) struct AnchoredFile {
    pub(super) file: File,
    #[cfg(any(unix, windows))]
    pub(super) parent: File,
}
pub(super) fn create_stage(tmp: &Utf8Path) -> io::Result<AnchoredFile> {
    open_anchored(tmp, false, true, true)
}
fn open_anchored(
    path: &camino::Utf8Path,
    read: bool,
    write: bool,
    create_new: bool,
) -> io::Result<AnchoredFile> {
    if !read && !write {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "open requires read or write",
        ));
    }
    let (dir, name) = file_parts(path)?;
    #[cfg(unix)]
    let parent = pin_parent(dir)?;
    #[cfg(unix)]
    let file = {
        use std::os::fd::{AsRawFd as _, FromRawFd as _};
        let name = std::ffi::CString::new(name)?;
        let mut flags = libc::O_CLOEXEC | libc::O_NOFOLLOW;
        flags |= match (read, write) {
            (true, true) => libc::O_RDWR,
            (true, false) => libc::O_RDONLY | libc::O_NONBLOCK,
            _ => libc::O_WRONLY,
        };
        if create_new {
            flags |= libc::O_CREAT | libc::O_EXCL;
        }
        let fd = unsafe {
            libc::openat(
                parent.as_raw_fd(),
                name.as_ptr(),
                flags,
                0o644 as libc::c_uint,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // Own the descriptor before any fallible handle inspection.
        unsafe { File::from_raw_fd(fd) }
    };
    #[cfg(windows)]
    let parent = windows_io::pin_parent(dir)?;
    #[cfg(windows)]
    let file = {
        use windows_sys::Wdk::Storage::FileSystem::{FILE_CREATE, FILE_OPEN};
        use windows_sys::Win32::Storage::FileSystem::{FILE_GENERIC_READ, FILE_GENERIC_WRITE};
        let access =
            if read { FILE_GENERIC_READ } else { 0 } | if write { FILE_GENERIC_WRITE } else { 0 };
        let disposition = if create_new { FILE_CREATE } else { FILE_OPEN };
        windows_io::open_at(&parent, name, access, disposition)?
    };
    #[cfg(not(any(unix, windows)))]
    let file = {
        // Unsupported platforms retain the best-effort path check, not a race-safe guarantee.
        let _ = (dir, name);
        let file = std::fs::OpenOptions::new()
            .read(read)
            .write(write)
            .create_new(create_new)
            .truncate(false)
            .open(path)?;
        if !std::fs::symlink_metadata(path)?.is_file() {
            return Err(io::Error::other(InvalidFile(
                "idempotency path is not a regular file",
            )));
        }
        file
    };
    if !file.metadata()?.is_file() {
        return Err(io::Error::other(InvalidFile(
            "idempotency handle is not a regular file",
        )));
    }
    Ok(AnchoredFile {
        file,
        #[cfg(any(unix, windows))]
        parent,
    })
}
#[cfg(windows)]
pub(super) mod windows_io {
    use super::{File, InvalidFile, io};
    use std::os::windows::{
        fs::{MetadataExt as _, OpenOptionsExt as _},
        io::{AsRawHandle as _, FromRawHandle as _},
    };
    use std::{mem, ptr};
    use windows_sys::{
        Wdk::{Foundation::OBJECT_ATTRIBUTES, Storage::FileSystem::*},
        Win32::{
            Foundation::{OBJ_CASE_INSENSITIVE, RtlNtStatusToDosError, UNICODE_STRING},
            Storage::FileSystem::*,
            System::IO::IO_STATUS_BLOCK,
        },
    };
    pub(super) fn status(status: i32) -> io::Result<()> {
        if status < 0 {
            Err(io::Error::from_raw_os_error(
                unsafe { RtlNtStatusToDosError(status) } as i32,
            ))
        } else {
            Ok(())
        }
    }
    pub(in crate::server::idempotency::durable) fn pin_parent(
        dir: &camino::Utf8Path,
    ) -> io::Result<File> {
        let file = std::fs::OpenOptions::new()
            .access_mode(FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE) // Synchronous parent anchor, not target access.
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(dir)?;
        let meta = file.metadata()?;
        if !meta.is_dir() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::other(InvalidFile(
                "parent is not a plain directory",
            )));
        }
        Ok(file)
    }
    pub(in crate::server::idempotency::durable) fn open_at(
        dir: &File,
        name: &str,
        access: u32,
        creation: u32,
    ) -> io::Result<File> {
        let mut name: Vec<u16> = name.encode_utf16().collect();
        let bytes = u16::try_from(name.len() * 2)
            .map_err(|_| io::Error::other(InvalidFile("NT name too long")))?;
        let mut name = UNICODE_STRING {
            Length: bytes,
            MaximumLength: bytes,
            Buffer: name.as_mut_ptr(),
        };
        let attributes = OBJECT_ATTRIBUTES {
            Length: mem::size_of::<OBJECT_ATTRIBUTES>() as u32,
            RootDirectory: dir.as_raw_handle(),
            ObjectName: &mut name,
            Attributes: OBJ_CASE_INSENSITIVE,
            ..Default::default()
        };
        let mut handle = ptr::null_mut();
        // A single validated component relative to the verified directory; never follow a leaf reparse point.
        status(unsafe {
            NtCreateFile(
                &mut handle,
                access | SYNCHRONIZE | FILE_READ_ATTRIBUTES,
                &attributes,
                &mut IO_STATUS_BLOCK::default(),
                ptr::null(),
                FILE_ATTRIBUTE_NORMAL,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                creation,
                FILE_OPEN_REPARSE_POINT | FILE_NON_DIRECTORY_FILE | FILE_SYNCHRONOUS_IO_NONALERT,
                ptr::null(),
                0,
            )
        })?;
        // SAFETY: successful synchronous NtCreateFile transferred one owned, non-inheritable handle.
        let file = unsafe { File::from_raw_handle(handle) };
        let meta = file.metadata()?;
        if !meta.is_file() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::other(InvalidFile(
                "idempotency leaf is not a plain file",
            )));
        }
        Ok(file)
    }
    pub(super) fn identity(file: &File) -> io::Result<(u64, [u8; 16])> {
        let mut info = FILE_ID_INFO::default();
        if unsafe {
            GetFileInformationByHandleEx(
                file.as_raw_handle(),
                FileIdInfo,
                ptr::from_mut(&mut info).cast(),
                mem::size_of_val(&info) as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok((info.VolumeSerialNumber, info.FileId.Identifier))
    }
    pub(super) fn remove(file: &File) -> io::Result<()> {
        let info = FILE_DISPOSITION_INFO { DeleteFile: true };
        if unsafe {
            SetFileInformationByHandle(
                file.as_raw_handle(),
                FileDispositionInfo,
                ptr::from_ref(&info).cast(),
                mem::size_of_val(&info) as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    pub(in crate::server::idempotency::durable) fn rename_at(
        file: &File,
        dir: &File,
        name: &str,
    ) -> io::Result<()> {
        // NtSetInformationFile/FileRenameInformation documents RootDirectory for relative names:
        // https://learn.microsoft.com/windows-hardware/drivers/ddi/ntifs/ns-ntifs-_file_rename_information
        let name: Vec<u16> = name.encode_utf16().collect();
        let offset = mem::offset_of!(FILE_RENAME_INFORMATION, FileName);
        let len = (offset + name.len() * 2).max(mem::size_of::<FILE_RENAME_INFORMATION>());
        // Pointer-aligned storage for the native variable-length structure, including its trailing UTF-16 name.
        let mut storage = vec![0usize; len.div_ceil(mem::size_of::<usize>())];
        let info = storage.as_mut_ptr().cast::<FILE_RENAME_INFORMATION>();
        unsafe {
            (*info).Anonymous.ReplaceIfExists = true;
            (*info).RootDirectory = dir.as_raw_handle();
            (*info).FileNameLength = (name.len() * 2) as u32;
            ptr::copy_nonoverlapping(
                name.as_ptr(),
                ptr::addr_of_mut!((*info).FileName).cast::<u16>(),
                name.len(),
            );
            status(NtSetInformationFile(
                file.as_raw_handle(),
                &mut IO_STATUS_BLOCK::default(),
                info.cast(),
                len as u32,
                FileRenameInformation,
            ))
        }
    }
}
/// Rename relative to verified immediate parents, not to mutable leaf paths.
/// As with open_no_follow, ancestors above those parents are a trusted boundary.
pub(super) fn rename_verified(src: &Utf8Path, dst: &Utf8Path) -> io::Result<()> {
    rename_from(src, dst, None)
}

// Keep both original handles live through publication/cleanup to prevent ID reuse.
// The metadata lock serializes leaf changes; never resolve the parent again after checking it.
#[cfg(unix)]
fn verified_source(
    src: &Utf8Path,
    stage: Option<&AnchoredFile>,
) -> io::Result<(File, std::ffi::CString)> {
    use std::os::{fd::AsRawFd as _, unix::fs::MetadataExt as _};
    let (dir, name) = file_parts(src)?;
    let parent = pin_parent(dir)?;
    let name = std::ffi::CString::new(name)?;
    if let Some(stage) = stage {
        let id = |m: std::fs::Metadata| (m.dev(), m.ino());
        let mut stat = std::mem::MaybeUninit::uninit();
        if unsafe {
            libc::fstatat(
                parent.as_raw_fd(),
                name.as_ptr(),
                stat.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: fstatat initialized stat on success.
        let stat = unsafe { stat.assume_init() };
        #[allow(clippy::unnecessary_cast)] // dev_t and ino_t widths vary by Unix target.
        if id(parent.metadata()?) != id(stage.parent.metadata()?)
            || id(stage.file.metadata()?) != (stat.st_dev as u64, stat.st_ino as u64)
        {
            return Err(io::Error::other(InvalidFile("staging identity changed")));
        }
    }
    Ok((parent, name))
}
#[cfg(unix)]
pub(super) fn rename_from(
    src: &Utf8Path,
    dst: &Utf8Path,
    stage: Option<&AnchoredFile>,
) -> io::Result<()> {
    use std::os::fd::AsRawFd as _;
    let (sdir, sname) = verified_source(src, stage)?;
    let (ddir, dname) = file_parts(dst)?;
    let dname = std::ffi::CString::new(dname)?;
    let ddir = pin_parent(ddir)?;
    if unsafe {
        libc::renameat(
            sdir.as_raw_fd(),
            sname.as_ptr(),
            ddir.as_raw_fd(),
            dname.as_ptr(),
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
#[cfg(windows)]
fn verified_source(src: &Utf8Path, stage: Option<&AnchoredFile>) -> io::Result<File> {
    use windows_io::identity;
    use windows_sys::{Wdk::Storage::FileSystem::FILE_OPEN, Win32::Storage::FileSystem::DELETE};
    let (dir, name) = file_parts(src)?;
    let parent = windows_io::pin_parent(dir)?;
    let source = windows_io::open_at(&parent, name, DELETE, FILE_OPEN)?;
    if let Some(stage) = stage
        && (identity(&parent)? != identity(&stage.parent)?
            || identity(&source)? != identity(&stage.file)?)
    {
        return Err(io::Error::other(InvalidFile("staging identity changed")));
    }
    Ok(source)
}
#[cfg(windows)]
pub(super) fn rename_from(
    src: &Utf8Path,
    dst: &Utf8Path,
    stage: Option<&AnchoredFile>,
) -> io::Result<()> {
    let (ddir, dname) = file_parts(dst)?;
    let source = verified_source(src, stage)?;
    windows_io::rename_at(&source, &windows_io::pin_parent(ddir)?, dname)
}
#[cfg(not(any(unix, windows)))]
pub(super) fn rename_from(
    src: &Utf8Path,
    dst: &Utf8Path,
    _stage: Option<&AnchoredFile>,
) -> io::Result<()> {
    // Best effort only on unsupported platforms: pathname rename is not swap-safe.
    std::fs::rename(src.as_std_path(), dst.as_std_path())
}
pub(super) fn unlink_stage(tmp: &Utf8Path, stage: &AnchoredFile) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd as _;
        let (dir, name) = verified_source(tmp, Some(stage))?;
        if unsafe { libc::unlinkat(dir.as_raw_fd(), name.as_ptr(), 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(windows)]
    {
        windows_io::remove(&verified_source(tmp, Some(stage))?)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (tmp, stage);
        Err(io::ErrorKind::Unsupported.into())
    }
}
