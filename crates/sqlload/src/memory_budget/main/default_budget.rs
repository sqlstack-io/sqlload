//! The memory budget a run takes when nothing sets one.

use crate::memory_budget::_helpers::limit::memory_limit;
use crate::memory_budget::_helpers::plan_budget::detected_share;

/// The budget a run takes when `memory_limit` is unset, in bytes: 80% of the Windows job object's memory limit, else of the lowest cgroup limit over the process (cgroup v2's `memory.max` from its group in `/proc/self/cgroup` up to `/sys/fs/cgroup`, else v1's `memory.limit_in_bytes` under `/sys/fs/cgroup/memory`), when below the machine's memory; else 50% of the machine's memory (`MemTotal` in `/proc/meminfo` on Linux, `hw.memsize` from `sysctl` on macOS, `GlobalMemoryStatusEx` on Windows). `None` when neither a limit nor the machine's memory is known, as on other systems. Fails, naming the file or call, when one of them exists but can't be read or holds no number.
pub fn default_budget() -> Result<Option<u64>, String> {
    Ok(memory_limit()?.map(detected_share))
}
