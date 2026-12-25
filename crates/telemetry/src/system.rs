//! Host system metrics and external tool versions for `/stats` and `/status`.

use std::time::Duration;

use tokio::process::Command;
#[cfg(not(windows))]
use tokio::time::sleep;
use tokio::time::timeout;

/// Lightweight host snapshot for the `/status` footer.
#[derive(Debug, Clone, Copy, Default)]
pub struct QuickStatus {
    pub cpu_pct: Option<f64>,
    pub ram_pct: Option<f64>,
    pub disk_free: Option<u64>,
}

/// Snapshot of host resources and tool versions reported by `/stats`.
#[derive(Debug, Clone)]
pub struct SystemStats {
    pub uptime_secs: u64,
    pub os_uptime_secs: Option<u64>,
    pub os: &'static str,
    pub arch: &'static str,
    pub cpu_cores: usize,
    pub cpu_pct: Option<f64>,
    pub disk_total: Option<u64>,
    pub disk_used: Option<u64>,
    pub disk_free: Option<u64>,
    pub disk_pct: Option<f64>,
    pub net_tx_bytes: Option<u64>,
    pub net_rx_bytes: Option<u64>,
    pub mem_total: Option<u64>,
    pub mem_free: Option<u64>,
    pub mem_used: Option<u64>,
    pub ram_pct: Option<f64>,
    pub swap_total: Option<u64>,
    pub swap_pct: Option<f64>,
    pub ffmpeg_version: Option<String>,
    pub node_version: Option<String>,
}

/// Parsed values from Linux `/proc/meminfo` (in bytes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemInfo {
    pub mem_total: u64,
    pub mem_available: u64,
    pub mem_used: u64,
    pub swap_total: u64,
    pub swap_free: u64,
}

/// Parsed values from `df -k /` output (in bytes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskInfo {
    pub total: u64,
    pub used: u64,
    pub free: u64,
}

impl SystemStats {
    /// Collect a fast CPU/RAM/free-disk snapshot for `/status` footers.
    pub async fn quick_status() -> QuickStatus {
        #[cfg(windows)]
        {
            if let Some(w) = read_windows_snapshot().await {
                return QuickStatus {
                    cpu_pct: w.cpu_pct,
                    ram_pct: pct(w.mem_used, w.mem_total),
                    disk_free: (w.disk_free > 0).then_some(w.disk_free),
                };
            }
            QuickStatus::default()
        }
        #[cfg(not(windows))]
        {
            let (mem, disk, cpu_pct) =
                tokio::join!(read_proc_meminfo(), read_df_root(), sample_cpu_percent());
            QuickStatus {
                cpu_pct,
                ram_pct: mem.and_then(|m| pct(m.mem_used, m.mem_total)),
                disk_free: disk.map(|d| d.free),
            }
        }
    }

    /// Collect current host metrics asynchronously with graceful fallbacks.
    pub async fn collect(uptime_secs: u64) -> Self {
        let cpu_cores = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);

        #[cfg(windows)]
        let (win, ffmpeg_version, node_version) = tokio::join!(
            read_windows_snapshot(),
            probe_first_line("ffmpeg", &["-version"], |line| {
                line.split_whitespace().nth(2).map(str::to_owned)
            }),
            probe_first_line("node", &["-v"], |line| {
                let trimmed = line.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_owned())
            }),
        );
        #[cfg(windows)]
        let (mem, disk, os_uptime_secs, cpu_pct, net) = {
            let mem = win.map(|w| MemInfo {
                mem_total: w.mem_total,
                mem_available: w.mem_free,
                mem_used: w.mem_used,
                swap_total: w.swap_total,
                swap_free: w.swap_total.saturating_sub(w.swap_used),
            });
            let disk = win.filter(|w| w.disk_total > 0).map(|w| DiskInfo {
                total: w.disk_total,
                used: w.disk_total.saturating_sub(w.disk_free),
                free: w.disk_free,
            });
            let os_up = win.and_then(|w| w.os_uptime_secs);
            let cpu = win.and_then(|w| w.cpu_pct);
            (mem, disk, os_up, cpu, None::<(u64, u64)>)
        };

        #[cfg(not(windows))]
        let (mem, disk, os_uptime_secs, cpu_pct, net, ffmpeg_version, node_version) = tokio::join!(
            read_proc_meminfo(),
            read_df_root(),
            read_proc_uptime(),
            sample_cpu_percent(),
            read_proc_net_dev(),
            probe_first_line("ffmpeg", &["-version"], |line| {
                line.split_whitespace().nth(2).map(str::to_owned)
            }),
            probe_first_line("node", &["-v"], |line| {
                let trimmed = line.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_owned())
            }),
        );

        let (mem_total, mem_free, mem_used, ram_pct, swap_total, swap_pct) = match mem {
            Some(m) => {
                let ram_pct = pct(m.mem_used, m.mem_total);
                let swap_used = m.swap_total.saturating_sub(m.swap_free);
                let swap_pct = if m.swap_total > 0 {
                    pct(swap_used, m.swap_total)
                } else {
                    Some(0.0)
                };
                (
                    Some(m.mem_total),
                    Some(m.mem_available),
                    Some(m.mem_used),
                    ram_pct,
                    Some(m.swap_total),
                    swap_pct,
                )
            }
            None => (None, None, None, None, None, None),
        };

        let (disk_total, disk_used, disk_free, disk_pct) = match disk {
            Some(d) => (
                Some(d.total),
                Some(d.used),
                Some(d.free),
                pct(d.used, d.total),
            ),
            None => (None, None, None, None),
        };

        let (net_rx_bytes, net_tx_bytes) = match net {
            Some((rx, tx)) => (Some(rx), Some(tx)),
            None => (None, None),
        };

        Self {
            uptime_secs,
            os_uptime_secs,
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            cpu_cores,
            cpu_pct,
            disk_total,
            disk_used,
            disk_free,
            disk_pct,
            net_tx_bytes,
            net_rx_bytes,
            mem_total,
            mem_free,
            mem_used,
            ram_pct,
            swap_total,
            swap_pct,
            ffmpeg_version,
            node_version,
        }
    }
}

fn pct(used: u64, total: u64) -> Option<f64> {
    if total == 0 {
        None
    } else {
        Some((used as f64 / total as f64) * 100.0)
    }
}

/// Parsed values from Windows CIM + `DriveInfo` telemetry probe.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WinSnapshot {
    pub cpu_pct: Option<f64>,
    pub mem_total: u64,
    pub mem_free: u64,
    pub mem_used: u64,
    pub swap_total: u64,
    pub swap_used: u64,
    pub disk_total: u64,
    pub disk_free: u64,
    pub os_uptime_secs: Option<u64>,
}

/// Parse pipe-delimited Windows telemetry line:
/// `cpu|mem_total_kib|mem_free_kib|swap_total_mib|swap_used_mib|disk_total_b|disk_free_b|os_uptime_secs`.
#[must_use]
pub fn parse_windows_snapshot(input: &str) -> Option<WinSnapshot> {
    let line = input.lines().rev().find(|l| l.contains('|'))?;
    let parts: Vec<&str> = line.trim().split('|').collect();
    if parts.len() < 8 {
        return None;
    }
    let cpu_pct = parts[0]
        .trim()
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite() && *v >= 0.0)
        .map(|v| v.min(100.0));
    let mem_total = parts[1].trim().parse::<u64>().ok()?.saturating_mul(1024);
    let mem_free = parts[2].trim().parse::<u64>().ok()?.saturating_mul(1024);
    let swap_total = parts[3]
        .trim()
        .parse::<u64>()
        .unwrap_or(0)
        .saturating_mul(1024 * 1024);
    let swap_used = parts[4]
        .trim()
        .parse::<u64>()
        .unwrap_or(0)
        .saturating_mul(1024 * 1024);
    let disk_total = parts[5].trim().parse::<u64>().unwrap_or(0);
    let disk_free = parts[6].trim().parse::<u64>().unwrap_or(0);
    let os_uptime_secs = parts[7].trim().parse::<u64>().ok();
    Some(WinSnapshot {
        cpu_pct,
        mem_total,
        mem_free,
        mem_used: mem_total.saturating_sub(mem_free),
        swap_total,
        swap_used,
        disk_total,
        disk_free,
        os_uptime_secs,
    })
}

#[cfg(windows)]
const WIN_CACHE_TTL: Duration = Duration::from_secs(5);

#[cfg(windows)]
async fn read_windows_snapshot() -> Option<WinSnapshot> {
    use std::sync::OnceLock;
    use std::time::Instant;
    use tokio::sync::Mutex;

    static CACHE: OnceLock<Mutex<Option<(Instant, WinSnapshot)>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(None));
    let mut guard = cache.lock().await;
    if let Some((ts, snap)) = *guard
        && ts.elapsed() < WIN_CACHE_TTL
    {
        return Some(snap);
    }

    let script = "$os = Get-CimInstance Win32_OperatingSystem; \
$cpu = (Get-CimInstance Win32_Processor | Measure-Object -Property LoadPercentage -Average).Average; \
$pf = Get-CimInstance Win32_PageFileUsage; \
$swT = if ($pf) { ($pf | Measure-Object -Property AllocatedBaseSize -Sum).Sum } else { 0 }; \
$swU = if ($pf) { ($pf | Measure-Object -Property CurrentUsage -Sum).Sum } else { 0 }; \
$drv = [System.IO.DriveInfo]::new((Get-Location).Path); \
$up = [int64]((Get-Date) - $os.LastBootUpTime).TotalSeconds; \
Write-Output ('{0}|{1}|{2}|{3}|{4}|{5}|{6}|{7}' -f $cpu, $os.TotalVisibleMemorySize, $os.FreePhysicalMemory, $swT, $swU, $drv.TotalSize, $drv.AvailableFreeSpace, $up)";

    let output = timeout(
        Duration::from_secs(5),
        Command::new("powershell")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-WindowStyle",
                "Hidden",
                "-Command",
                script,
            ])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .ok()?
    .ok();

    if let Some(out) = output
        && out.status.success()
        && let Some(snap) = parse_windows_snapshot(&String::from_utf8_lossy(&out.stdout))
    {
        *guard = Some((Instant::now(), snap));
        return Some(snap);
    }
    // Fall back to last cached snapshot on transient failure instead of flashing N/A.
    guard.map(|(_, snap)| snap)
}

#[cfg(not(windows))]
async fn read_proc_meminfo() -> Option<MemInfo> {
    let contents = tokio::fs::read_to_string("/proc/meminfo").await.ok()?;
    parse_meminfo(&contents)
}

#[cfg(not(windows))]
async fn read_proc_uptime() -> Option<u64> {
    let contents = tokio::fs::read_to_string("/proc/uptime").await.ok()?;
    parse_uptime(&contents)
}

#[cfg(not(windows))]
async fn read_proc_net_dev() -> Option<(u64, u64)> {
    let contents = tokio::fs::read_to_string("/proc/net/dev").await.ok()?;
    parse_net_dev(&contents)
}

#[cfg(not(windows))]
async fn sample_cpu_percent() -> Option<f64> {
    let first = tokio::fs::read_to_string("/proc/stat").await.ok()?;
    let (total1, idle1) = parse_cpu_stat(&first)?;
    sleep(Duration::from_millis(150)).await;
    let second = tokio::fs::read_to_string("/proc/stat").await.ok()?;
    let (total2, idle2) = parse_cpu_stat(&second)?;
    let total_delta = total2.saturating_sub(total1);
    let idle_delta = idle2.saturating_sub(idle1);
    if total_delta == 0 {
        return Some(0.0);
    }
    let busy = total_delta.saturating_sub(idle_delta);
    Some((busy as f64 / total_delta as f64) * 100.0)
}

#[cfg(not(windows))]
async fn read_df_root() -> Option<DiskInfo> {
    let output = timeout(
        Duration::from_secs(3),
        Command::new("df").args(["-k", "/"]).output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    parse_df_k(&text)
}

async fn probe_first_line<F>(program: &str, args: &[&str], extract: F) -> Option<String>
where
    F: FnOnce(&str) -> Option<String>,
{
    let output = timeout(
        Duration::from_secs(3),
        Command::new(program).args(args).output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let first = stdout.lines().next()?;
    extract(first)
}

/// Parse Linux `/proc/meminfo` contents into bytes.
#[must_use]
pub fn parse_meminfo(input: &str) -> Option<MemInfo> {
    let mut mem_total = None;
    let mut mem_available = None;
    let mut mem_free = None;
    let mut swap_total = 0u64;
    let mut swap_free = 0u64;

    for line in input.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else {
            continue;
        };
        let Some(val_kib) = parts.next().and_then(|v| v.parse::<u64>().ok()) else {
            continue;
        };
        let bytes = val_kib.saturating_mul(1024);
        match key {
            "MemTotal:" => mem_total = Some(bytes),
            "MemAvailable:" => mem_available = Some(bytes),
            "MemFree:" => mem_free = Some(bytes),
            "SwapTotal:" => swap_total = bytes,
            "SwapFree:" => swap_free = bytes,
            _ => {}
        }
    }

    let total = mem_total?;
    let available = mem_available.or(mem_free)?;
    Some(MemInfo {
        mem_total: total,
        mem_available: available,
        mem_used: total.saturating_sub(available),
        swap_total,
        swap_free,
    })
}

/// Parse Linux `/proc/uptime` into whole seconds.
#[must_use]
pub fn parse_uptime(input: &str) -> Option<u64> {
    let first = input.split_whitespace().next()?;
    let secs = first.parse::<f64>().ok()?;
    (secs.is_finite() && secs >= 0.0).then_some(secs as u64)
}

/// Parse the aggregate `cpu` line of Linux `/proc/stat` into `(total, idle)`.
#[must_use]
pub fn parse_cpu_stat(input: &str) -> Option<(u64, u64)> {
    let line = input.lines().find(|l| l.starts_with("cpu "))?;
    let nums: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .filter_map(|v| v.parse::<u64>().ok())
        .collect();
    if nums.len() < 4 {
        return None;
    }
    let total: u64 = nums.iter().copied().sum();
    let idle = nums[3].saturating_add(nums.get(4).copied().unwrap_or(0));
    Some((total, idle))
}

/// Parse Linux `/proc/net/dev` into `(rx_bytes, tx_bytes)`, excluding loopback `lo`.
#[must_use]
pub fn parse_net_dev(input: &str) -> Option<(u64, u64)> {
    let mut rx_total = 0u64;
    let mut tx_total = 0u64;
    let mut found = false;

    for line in input.lines().skip(2) {
        let Some((iface, rest)) = line.split_once(':') else {
            continue;
        };
        if iface.trim() == "lo" {
            continue;
        }
        let cols: Vec<u64> = rest
            .split_whitespace()
            .filter_map(|v| v.parse::<u64>().ok())
            .collect();
        if cols.len() >= 9 {
            rx_total = rx_total.saturating_add(cols[0]);
            tx_total = tx_total.saturating_add(cols[8]);
            found = true;
        }
    }

    found.then_some((rx_total, tx_total))
}

/// Parse `df -k /` stdout (handles wrapped filesystem names across lines).
#[must_use]
pub fn parse_df_k(input: &str) -> Option<DiskInfo> {
    let tokens: Vec<&str> = input
        .lines()
        .skip(1)
        .flat_map(str::split_whitespace)
        .collect();
    if tokens.len() < 4 {
        return None;
    }
    let total_kib = tokens[1].parse::<u64>().ok()?;
    let used_kib = tokens[2].parse::<u64>().ok()?;
    let free_kib = tokens[3].parse::<u64>().ok()?;
    Some(DiskInfo {
        total: total_kib.saturating_mul(1024),
        used: used_kib.saturating_mul(1024),
        free: free_kib.saturating_mul(1024),
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn parses_linux_meminfo() {
        let sample = "\
MemTotal:       16384000 kB
MemFree:         2000000 kB
MemAvailable:    8192000 kB
SwapTotal:       4096000 kB
SwapFree:        3072000 kB
";
        let info = parse_meminfo(sample).unwrap();
        assert_eq!(info.mem_total, 16_384_000 * 1024);
        assert_eq!(info.mem_available, 8_192_000 * 1024);
        assert_eq!(info.mem_used, 8_192_000 * 1024);
        assert_eq!(info.swap_total, 4_096_000 * 1024);
        assert_eq!(info.swap_free, 3_072_000 * 1024);
    }

    #[test]
    fn meminfo_falls_back_to_memfree() {
        let sample = "MemTotal: 1000 kB\nMemFree: 400 kB\n";
        let info = parse_meminfo(sample).unwrap();
        assert_eq!(info.mem_available, 400 * 1024);
        assert_eq!(info.mem_used, 600 * 1024);
    }

    #[test]
    fn parses_df_k_output() {
        let sample = "\
Filesystem     1K-blocks     Used Available Use% Mounted on
/dev/sda1      104857600 41943040  62914560  40% /
";
        let info = parse_df_k(sample).unwrap();
        assert_eq!(info.total, 104_857_600 * 1024);
        assert_eq!(info.used, 41_943_040 * 1024);
        assert_eq!(info.free, 62_914_560 * 1024);
    }

    #[test]
    fn parses_wrapped_df_k_output() {
        let sample = "\
Filesystem     1K-blocks     Used Available Use% Mounted on
/dev/mapper/very-long-vg-root
               102400    20480     81920  20% /
";
        let info = parse_df_k(sample).unwrap();
        assert_eq!(info.total, 102_400 * 1024);
        assert_eq!(info.used, 20_480 * 1024);
        assert_eq!(info.free, 81_920 * 1024);
    }

    #[test]
    fn parses_proc_uptime_cpu_and_net_dev() {
        assert_eq!(parse_uptime("12345.67 45678.90\n"), Some(12345));

        let stat = "cpu  100 10 20 500 50 0 0 0\ncpu0 50 5 10 250 25 0 0 0\n";
        assert_eq!(parse_cpu_stat(stat), Some((680, 550)));

        let net = "\
Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
    lo: 9999 10 0 0 0 0 0 0 9999 10 0 0 0 0 0 0
  eth0: 1024 10 0 0 0 0 0 0 2048 20 0 0 0 0 0 0
  eth1:  512  5 0 0 0 0 0 0  256  4 0 0 0 0 0 0
";
        assert_eq!(parse_net_dev(net), Some((1536, 2304)));
    }

    #[test]
    fn parses_windows_snapshot_line() {
        let snap =
            parse_windows_snapshot("39|16437400|7008356|9216|52|511817687040|306659274752|8131\n")
                .unwrap();
        assert_eq!(snap.cpu_pct, Some(39.0));
        assert_eq!(snap.mem_total, 16_437_400 * 1024);
        assert_eq!(snap.mem_free, 7_008_356 * 1024);
        assert_eq!(snap.mem_used, (16_437_400 - 7_008_356) * 1024);
        assert_eq!(snap.swap_total, 9216 * 1024 * 1024);
        assert_eq!(snap.swap_used, 52 * 1024 * 1024);
        assert_eq!(snap.disk_total, 511_817_687_040);
        assert_eq!(snap.disk_free, 306_659_274_752);
        assert_eq!(snap.os_uptime_secs, Some(8131));

        assert!(parse_windows_snapshot("bad").is_none());
    }
}
