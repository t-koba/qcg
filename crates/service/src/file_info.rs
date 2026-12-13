use std::fs::{File, Metadata};
use std::io;

pub(crate) type FileIdentity = (u64, u64);

/// Returns the identity of an open file, using metadata from that same handle on Unix.
pub(crate) fn file_identity(file: &File, metadata: &Metadata) -> io::Result<Option<FileIdentity>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let _ = file;
        let inode = metadata.ino();
        Ok((inode != 0).then_some((metadata.dev(), inode)))
    }
    #[cfg(windows)]
    {
        let _ = metadata;
        Ok(windows_file_info(file)?.0)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (file, metadata);
        Ok(None)
    }
}

#[cfg(windows)]
pub(crate) fn windows_file_info(file: &File) -> io::Result<(Option<FileIdentity>, u32)> {
    let (identity, _, _, links) = windows_file_data(file)?;
    Ok((identity, links))
}

/// Single `GetFileInformationByHandle` call backing journal revisions on Windows:
/// identity, length and last-write time from `BY_HANDLE_FILE_INFORMATION`.
#[cfg(windows)]
pub(crate) fn windows_file_revision(
    file: &File,
) -> io::Result<(Option<FileIdentity>, u64, std::time::SystemTime)> {
    let (identity, len, modified, _) = windows_file_data(file)?;
    Ok((identity, len, modified))
}

#[cfg(windows)]
fn windows_file_data(
    file: &File,
) -> io::Result<(Option<FileIdentity>, u64, std::time::SystemTime, u32)> {
    use std::os::windows::io::AsRawHandle as _;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
    };
    let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::uninit();
    // SAFETY: the handle is live and info is writable storage of the required type.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: success above initialized all fields.
    let info = unsafe { info.assume_init() };
    let index = (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow);
    let identity = (index != 0).then_some((u64::from(info.dwVolumeSerialNumber), index));
    let len = (u64::from(info.nFileSizeHigh) << 32) | u64::from(info.nFileSizeLow);
    let modified = filetime_to_systemtime(
        info.ftLastWriteTime.dwLowDateTime,
        info.ftLastWriteTime.dwHighDateTime,
    )?;
    Ok((identity, len, modified, info.nNumberOfLinks))
}

/// Convert a Windows FILETIME (100ns ticks since 1601-01-01) to `SystemTime`.
/// Ticks before the Unix epoch and unrepresentable results are `InvalidData`;
/// checked arithmetic never wraps.
#[cfg(windows)]
fn filetime_to_systemtime(low: u32, high: u32) -> io::Result<std::time::SystemTime> {
    const TICKS_PER_SECOND: u64 = 10_000_000;
    const EPOCH_DELTA_TICKS: u64 = 116_444_736_000_000_000;
    fn invalid() -> io::Error {
        io::Error::new(io::ErrorKind::InvalidData, "file time out of range")
    }
    let ticks = (u64::from(high) << 32) | u64::from(low);
    let unix_ticks = ticks.checked_sub(EPOCH_DELTA_TICKS).ok_or_else(invalid)?;
    let subsecond_ticks = unix_ticks % TICKS_PER_SECOND;
    let nanos = subsecond_ticks
        .checked_mul(100)
        .and_then(|nanos| u32::try_from(nanos).ok())
        .ok_or_else(invalid)?;
    let secs = unix_ticks / TICKS_PER_SECOND;
    std::time::UNIX_EPOCH
        .checked_add(std::time::Duration::new(secs, nanos))
        .ok_or_else(invalid)
}
