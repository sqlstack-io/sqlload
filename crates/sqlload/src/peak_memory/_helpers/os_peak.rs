//! The process's peak memory as the OS keeps it.

/// The most memory the process has held resident at once, from its high-water mark (`VmHWM` in `/proc/self/status`), which starts afresh at `exec`. Not `getrusage`'s `ru_maxrss`: Linux carries the high-water mark of the process that spawned this one over the `exec` into it, so a load spawned by a process holding more than it ever does reports that process's peak as its own.
#[cfg(target_os = "linux")]
pub(crate) fn os_peak_bytes() -> Result<u64, String> {
    crate::peak_memory::_helpers::linux::high_water_mark()
}

/// The most memory the process has held resident at once, from `getrusage`'s `ru_maxrss`, in bytes on macOS.
#[cfg(target_os = "macos")]
pub(crate) fn os_peak_bytes() -> Result<u64, String> {
    use nix::sys::resource::{UsageWho, getrusage};
    let usage = getrusage(UsageWho::RUSAGE_SELF).map_err(|error| error.to_string())?;
    u64::try_from(usage.max_rss()).map_err(|error| error.to_string())
}

/// The most memory the process has held in its working set at once.
#[cfg(windows)]
pub(crate) fn os_peak_bytes() -> Result<u64, String> {
    crate::peak_memory::_helpers::windows::peak_working_set()
}

/// Elsewhere the OS gives no figure.
#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
pub(crate) fn os_peak_bytes() -> Result<u64, String> {
    Err(crate::peak_memory::constants::NO_PEAK_MEMORY.to_owned())
}
