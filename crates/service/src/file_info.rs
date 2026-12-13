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

/// Identity-only path: deliberately never calls [`filetime_to_systemtime`];
/// only [`windows_file_revision`] converts timestamps.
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
    let (identity, len, ticks, _) = windows_file_data(file)?;
    let modified = filetime_to_systemtime((ticks & 0xffff_ffff) as u32, (ticks >> 32) as u32)?;
    Ok((identity, len, modified))
}

#[cfg(windows)]
fn windows_file_data(file: &File) -> io::Result<(Option<FileIdentity>, u64, u64, u32)> {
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
    let ticks = (u64::from(info.ftLastWriteTime.dwHighDateTime) << 32)
        | u64::from(info.ftLastWriteTime.dwLowDateTime);
    Ok((identity, len, ticks, info.nNumberOfLinks))
}

/// Convert a Windows FILETIME (100ns ticks since 1601-01-01) to `SystemTime`.
/// Times on either side of the Unix epoch are supported; only genuinely
/// unrepresentable results are `InvalidData`. Checked arithmetic never
/// wraps or panics.
#[cfg(windows)]
fn filetime_to_systemtime(low: u32, high: u32) -> io::Result<std::time::SystemTime> {
    const TICKS_PER_SECOND: u64 = 10_000_000;
    const EPOCH_DELTA_TICKS: u64 = 116_444_736_000_000_000;
    fn invalid() -> io::Error {
        io::Error::new(io::ErrorKind::InvalidData, "file time out of range")
    }
    fn subsecond_nanos(magnitude_ticks: u64) -> io::Result<u32> {
        (magnitude_ticks % TICKS_PER_SECOND)
            .checked_mul(100)
            .and_then(|nanos| u32::try_from(nanos).ok())
            .ok_or_else(invalid)
    }
    let ticks = (u64::from(high) << 32) | u64::from(low);
    if ticks >= EPOCH_DELTA_TICKS {
        // At or after 1970-01-01: plain subtraction is guarded by the check above.
        let unix_ticks = ticks - EPOCH_DELTA_TICKS;
        let nanos = subsecond_nanos(unix_ticks)?;
        let secs = unix_ticks / TICKS_PER_SECOND;
        std::time::UNIX_EPOCH
            .checked_add(std::time::Duration::new(secs, nanos))
            .ok_or_else(invalid)
    } else {
        // Before 1970-01-01 (FILETIME starts 1601): plain subtraction is
        // guarded by the branch; `SystemTime` itself supports pre-epoch times.
        let pre_ticks = EPOCH_DELTA_TICKS - ticks;
        let nanos = subsecond_nanos(pre_ticks)?;
        let secs = pre_ticks / TICKS_PER_SECOND;
        std::time::UNIX_EPOCH
            .checked_sub(std::time::Duration::new(secs, nanos))
            .ok_or_else(invalid)
    }
}

#[cfg(all(windows, test))]
mod filetime_tests {
    use super::filetime_to_systemtime;
    use std::time::{Duration, UNIX_EPOCH};

    const TICKS_PER_SECOND: u64 = 10_000_000;
    const EPOCH_DELTA_TICKS: u64 = 116_444_736_000_000_000;

    fn split(ticks: u64) -> (u32, u32) {
        ((ticks & 0xffff_ffff) as u32, (ticks >> 32) as u32)
    }

    fn convert(ticks: u64) -> std::time::SystemTime {
        let (low, high) = split(ticks);
        filetime_to_systemtime(low, high).expect("in-range FILETIME must convert")
    }

    #[test]
    fn unix_epoch_exact() {
        assert_eq!(convert(EPOCH_DELTA_TICKS), UNIX_EPOCH);
    }

    #[test]
    fn one_tick_before_epoch() {
        let got = convert(EPOCH_DELTA_TICKS - 1);
        let expected = UNIX_EPOCH
            .checked_sub(Duration::from_nanos(100))
            .expect("100ns before epoch is representable");
        assert_eq!(got, expected);
        assert!(got.duration_since(UNIX_EPOCH).is_err());
    }

    #[test]
    fn pre_epoch_1960() {
        let ticks = EPOCH_DELTA_TICKS - 315_619_200 * TICKS_PER_SECOND;
        let expected = UNIX_EPOCH
            .checked_sub(Duration::from_secs(315_619_200))
            .expect("1960-01-01 is representable");
        assert_eq!(convert(ticks), expected);
    }

    #[test]
    fn filetime_zero_converts() {
        // 1601-01-01, the FILETIME origin.
        let expected = UNIX_EPOCH
            .checked_sub(Duration::from_secs(11_644_473_600))
            .expect("1601-01-01 is representable");
        assert_eq!(convert(0), expected);
    }

    #[test]
    fn post_epoch_round_trips() {
        let ticks = EPOCH_DELTA_TICKS + 1_577_836_800 * TICKS_PER_SECOND;
        let expected = UNIX_EPOCH + Duration::from_secs(1_577_836_800);
        assert_eq!(convert(ticks), expected);
    }

    #[test]
    fn post_epoch_single_tick() {
        let expected = UNIX_EPOCH + Duration::from_nanos(100);
        assert_eq!(convert(EPOCH_DELTA_TICKS + 1), expected);
    }
}
