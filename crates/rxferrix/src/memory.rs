//! How much memory this process may use.

/// The memory of this machine, or of the cgroup the process runs in when that is less (Linux).
pub(crate) fn system_memory() -> Option<u64> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let total = std::fs::read_to_string("/proc/meminfo").ok().and_then(|m| {
        let line = m.lines().find(|l| l.starts_with("MemTotal:"))?;
        Some(line.split_whitespace().nth(1)?.parse::<u64>().ok()? * 1024)
    })?;
    let limit = |p: &str| std::fs::read_to_string(p).ok().and_then(|s| s.trim().parse::<u64>().ok());
    // cgroup v2: the least limit of the process's group (`0::/path`) and its ancestors (a capped slice above an
    // uncapped service caps it too; "max" is none); v1: the memory controller's.
    let v2 = std::fs::read_to_string("/proc/self/cgroup").ok().and_then(|c| {
        let path = c.lines().find_map(|l| l.strip_prefix("0::"))?.trim_end_matches('/').to_string();
        let mut groups = vec![String::new()];
        for part in path.split('/').filter(|p| !p.is_empty()) {
            groups.push(format!("{}/{part}", groups.last().unwrap()));
        }
        groups.iter().filter_map(|g| limit(&format!("/sys/fs/cgroup{g}/memory.max"))).min()
    });
    let v1 = limit("/sys/fs/cgroup/memory/memory.limit_in_bytes");
    Some([Some(total), v2, v1].into_iter().flatten().filter(|&b| b > 0).min().unwrap_or(total))
}
