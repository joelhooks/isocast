//! Read-only Linux clock, procfs, scheduling, inhibit and volume queries.

use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use isocast_engine::governor::{Headroom, MemoryPressure};
use isocast_engine::{AwakeGuard, Time, Volume};
use isocast_protocol::api::Machine;

const NANOS_PER_SEC: i128 = 1_000_000_000;
/// Minimum `RLIMIT_RTTIME` (in microseconds) required before switching a
/// thread to `SCHED_RR`, avoiding immediate `SIGXCPU`/`SIGKILL` on tiny limits.
pub(crate) const MIN_RTTIME_US: u64 = 50_000;
const HEADROOM_INTERVAL: Duration = Duration::from_millis(200);

pub(crate) fn monotonic_nanos() -> i128 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: valid writable timespec; CLOCK_MONOTONIC is always supported on Linux.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) } != 0 {
        return 0;
    }
    i128::from(ts.tv_sec) * NANOS_PER_SEC + i128::from(ts.tv_nsec)
}

fn origin_nanos() -> i128 {
    static ORIGIN: OnceLock<i128> = OnceLock::new();
    *ORIGIN.get_or_init(monotonic_nanos)
}

pub fn now() -> Time {
    let elapsed = (monotonic_nanos() - origin_nanos()).max(0);
    Time::from_nanos(i64::try_from(elapsed).unwrap_or(i64::MAX))
}

/// Offset added to a `CLOCK_MONOTONIC` nanosecond timestamp to place it on
/// [`now`]'s timeline without multi-sample bracketing.
pub(crate) fn monotonic_offset_nanos() -> Result<i64> {
    i64::try_from(-origin_nanos()).context("monotonic clock offset overflow")
}

/// Sleep until an absolute `CLOCK_MONOTONIC` deadline on [`now`]'s timeline,
/// retrying on `EINTR` without accumulating relative-sleep drift.
pub fn sleep_until(at: Time) {
    let target = origin_nanos().saturating_add(i128::from(at.as_nanos()));
    if target <= monotonic_nanos() {
        return;
    }
    let sec = target.div_euclid(NANOS_PER_SEC);
    let nsec = target.rem_euclid(NANOS_PER_SEC);
    let Ok(tv_sec) = libc::time_t::try_from(sec) else {
        return;
    };
    let req = libc::timespec {
        tv_sec,
        tv_nsec: nsec as _,
    };
    loop {
        // SAFETY: `req` is normalized (0 <= tv_nsec < 1e9); TIMER_ABSTIME
        // ignores `rmtp` and returns a positive errno directly (not -1).
        let rc = unsafe {
            libc::clock_nanosleep(
                libc::CLOCK_MONOTONIC,
                libc::TIMER_ABSTIME,
                &req,
                std::ptr::null_mut(),
            )
        };
        if rc == libc::EINTR {
            continue;
        }
        if rc != 0 {
            let current = now();
            if at > current {
                std::thread::sleep(at.saturating_since(current));
            }
        }
        break;
    }
}

fn lower_nice(target: libc::c_int) {
    // On Linux, PRIO_PROCESS with who = 0 targets the calling thread only.
    // Never worsen a thread that already runs at a better (lower) nice value,
    // and silently ignore EACCES/EPERM when unprivileged.
    // SAFETY: reads/writes only the calling thread's errno and nice value.
    unsafe {
        let errno = libc::__errno_location();
        *errno = 0;
        let current = libc::getpriority(libc::PRIO_PROCESS, 0);
        if *errno == 0 && current <= target {
            return;
        }
        let _ = libc::setpriority(libc::PRIO_PROCESS, 0, target);
    }
}

pub(crate) fn is_realtime_policy(policy: i32) -> bool {
    matches!(
        policy & !libc::SCHED_RESET_ON_FORK,
        libc::SCHED_FIFO | libc::SCHED_RR
    )
}

pub(crate) fn thread_policy(tid: i32) -> Option<i32> {
    // SAFETY: reads the kernel policy (including RTKit's out-of-process grants).
    let policy = unsafe { libc::sched_getscheduler(tid) };
    (policy >= 0).then_some(policy & !libc::SCHED_RESET_ON_FORK)
}

/// Best-effort `SCHED_RR | SCHED_RESET_ON_FORK` within the caller's existing
/// `RLIMIT_RTPRIO` soft limit, gated on a safe `RLIMIT_RTTIME`. Returns true if
/// the thread is running a realtime policy afterward.
pub(crate) fn try_sched_rr(tid: i32, max_priority: u64) -> bool {
    let Some(policy) = thread_policy(tid) else {
        return false;
    };
    if is_realtime_policy(policy) {
        return true;
    }
    // SAFETY: getrlimit initializes `limit` on success; `tid` is 0 (caller) or
    // a live thread owned by this process.
    unsafe {
        let mut limit = std::mem::MaybeUninit::<libc::rlimit>::uninit();
        if libc::getrlimit(libc::RLIMIT_RTPRIO, limit.as_mut_ptr()) != 0 {
            return false;
        }
        #[allow(clippy::useless_conversion)]
        let rtprio = u64::from(limit.assume_init().rlim_cur);
        let priority = rtprio.min(max_priority) as i32;
        if priority <= 0 || libc::getrlimit(libc::RLIMIT_RTTIME, limit.as_mut_ptr()) != 0 {
            return false;
        }
        #[allow(clippy::useless_conversion)]
        let rttime = u64::from(limit.assume_init().rlim_cur);
        if rttime < MIN_RTTIME_US {
            return false;
        }
        libc::sched_setscheduler(
            tid,
            libc::SCHED_RR | libc::SCHED_RESET_ON_FORK,
            &libc::sched_param {
                sched_priority: priority,
            },
        ) == 0
    }
}

pub fn real_time_thread() {
    lower_nice(-5);
}

pub fn audio_thread() {
    // Stay below PipeWire's data-loop priority (20) when rtprio is allowed;
    // otherwise try a lower nice value and never fail when unprivileged.
    if !try_sched_rr(0, 10) {
        lower_nice(-10);
    }
}

struct InhibitGuard(#[allow(dead_code)] zbus::zvariant::OwnedFd);

/// Best-effort `systemd-logind` sleep/idle inhibitor lock. Holding the returned
/// file descriptor keeps the lock active; dropping it releases the lock.
pub fn keep_awake(reason: &str) -> Option<Box<dyn AwakeGuard>> {
    let reason = reason.replace('\0', " ");
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    // Run the short-lived runtime on its own thread so callers already inside
    // a Tokio runtime cannot panic on nested `block_on`.
    std::thread::Builder::new()
        .name("isocast-inhibit".into())
        .spawn(move || {
            let _ = tx.send(inhibit_logind(&reason));
        })
        .ok()?;
    let fd = rx.recv_timeout(Duration::from_millis(750)).ok().flatten()?;
    Some(Box::new(InhibitGuard(fd)))
}

fn inhibit_logind(reason: &str) -> Option<zbus::zvariant::OwnedFd> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .ok()?;
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_millis(500), async {
            let conn = zbus::Connection::system().await.ok()?;
            let reply = conn
                .call_method(
                    Some("org.freedesktop.login1"),
                    "/org/freedesktop/login1",
                    Some("org.freedesktop.login1.Manager"),
                    "Inhibit",
                    &("sleep:idle", "Isocast", reason, "block"),
                )
                .await
                .ok()?;
            let fd: zbus::zvariant::OwnedFd = reply.body().deserialize().ok()?;
            Some(fd)
        })
        .await
        .ok()
        .flatten()
    })
}

pub fn machine() -> Machine {
    let memory = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|text| {
            text.lines().find_map(|line| {
                line.strip_prefix("MemTotal:")?
                    .split_whitespace()
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
        });
    Machine {
        chip: std::fs::read_to_string("/proc/cpuinfo")
            .ok()
            .and_then(|text| {
                text.lines().find_map(|line| {
                    let (key, value) = line.split_once(':')?;
                    (key.trim() == "model name").then(|| value.trim().to_owned())
                })
            })
            .unwrap_or_else(|| std::env::consts::ARCH.into()),
        memory_gb: memory.map_or(0.0, |kb| kb as f64 / (1024.0 * 1024.0)),
        cores: std::thread::available_parallelism().map_or(0, |cores| cores.get() as u32),
        os: std::fs::read_to_string("/proc/sys/kernel/osrelease")
            .map(|release| format!("Linux {}", release.trim()))
            .unwrap_or_else(|_| "Linux".into()),
        hardware_encoders: Vec::new(),
    }
}

fn free_bytes(bavail: u64, frsize: u64, bsize: u64) -> u64 {
    let unit = if frsize > 0 { frsize } else { bsize };
    bavail.saturating_mul(unit)
}

pub fn volume(path: &Path) -> Result<Volume> {
    let path = CString::new(path.as_os_str().as_bytes()).context("volume.path contains NUL")?;
    let mut info = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: path is NUL-terminated and info has space for one statfs.
    if unsafe { libc::statfs(path.as_ptr(), info.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error()).context("checking recording volume");
    }
    // SAFETY: successful statfs initialized the structure.
    let info = unsafe { info.assume_init() };
    let (file_system, network) = file_system(info.f_type as u64);
    #[allow(clippy::useless_conversion)]
    let frsize = u64::try_from(info.f_frsize).unwrap_or(0);
    #[allow(clippy::useless_conversion)]
    let bsize = u64::try_from(info.f_bsize).unwrap_or(0);
    #[allow(clippy::useless_conversion)]
    let bavail = u64::from(info.f_bavail);
    Ok(Volume {
        free_bytes: free_bytes(bavail, frsize, bsize),
        file_system: file_system.into(),
        network,
    })
}

fn file_system(kind: u64) -> (&'static str, bool) {
    match kind {
        0xef53 => ("ext", false),
        0x9123683e => ("btrfs", false),
        0x58465342 => ("xfs", false),
        0x01021994 => ("tmpfs", false),
        0x6969 => ("nfs", true),
        0xff534d42 | 0xfe534d42 => ("cifs", true),
        0x794c7630 => ("overlayfs", false),
        0x2011bab0 => ("exfat", false),
        0x4d44 => ("vfat", false),
        0x5346544e => ("ntfs3", false),
        0xf2f52010 => ("f2fs", false),
        0x2fc12fc1 => ("zfs", false),
        // FUSE may be a remote transport. Conservatively apply network
        // volume rules to it, but don't label every unknown filesystem remote.
        0x65735546 => ("fuse", true),
        _ => ("unknown", false),
    }
}

fn clock_duration(clock: libc::clockid_t) -> Option<Duration> {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: writes the requested CPU-time clock into `ts`.
    let rc = unsafe { libc::clock_gettime(clock, &mut ts) };
    (rc == 0).then(|| {
        Duration::new(
            ts.tv_sec.max(0) as u64,
            ts.tv_nsec.clamp(0, 999_999_999) as u32,
        )
    })
}

fn process_ticks(text: &str) -> Option<u64> {
    // comm (field 2) may contain spaces and parentheses. Everything after
    // its LAST ')' has fixed columns, starting with state (field 3).
    let fields: Vec<_> = text.rsplit_once(')')?.1.split_whitespace().collect();
    fields
        .get(11)?
        .parse::<u64>()
        .ok()?
        .checked_add(fields.get(12)?.parse::<u64>().ok()?)
}

pub fn process_cpu_seconds() -> Option<f64> {
    if let Some(duration) = clock_duration(libc::CLOCK_PROCESS_CPUTIME_ID) {
        return Some(duration.as_secs_f64());
    }
    let ticks = process_ticks(&std::fs::read_to_string("/proc/self/stat").ok()?)?;
    // SAFETY: sysconf is a read-only process constant query.
    let rate = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    (rate > 0).then_some(ticks as f64 / rate as f64)
}

pub fn thread_cpu_time() -> Option<Duration> {
    clock_duration(libc::CLOCK_THREAD_CPUTIME_ID)
}

/// Returns `(busy, total)` jiffies from `/proc/stat`'s aggregate `cpu ` line.
/// `guest` and `guest_nice` are omitted because Linux includes them in
/// `user` and `nice`.
fn parse_system_cpu_ticks(text: &str) -> Option<(u64, u64)> {
    let line = text.lines().find_map(|l| l.strip_prefix("cpu "))?;
    let mut vals = [0u64; 8];
    let mut count = 0usize;
    for field in line.split_whitespace().take(8) {
        vals[count] = field.parse().ok()?;
        count += 1;
    }
    if count < 4 {
        return None;
    }
    let [user, nice, system, idle, iowait, irq, softirq, steal] = vals;
    let busy = user
        .saturating_add(nice)
        .saturating_add(system)
        .saturating_add(irq)
        .saturating_add(softirq)
        .saturating_add(steal);
    let total = busy.saturating_add(idle).saturating_add(iowait);
    Some((busy, total))
}

pub fn system_cpu_seconds() -> Option<f64> {
    let (busy, _) = parse_system_cpu_ticks(&std::fs::read_to_string("/proc/stat").ok()?)?;
    // SAFETY: sysconf is a read-only process constant query.
    let rate = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    (rate > 0).then_some(busy as f64 / rate as f64)
}

/// Parse Linux PSI (`/proc/pressure/memory`) `avg10` stall percentages.
fn parse_memory_pressure(text: &str) -> Option<MemoryPressure> {
    let avg10 = |prefix: &str| -> Option<f64> {
        let line = text.lines().find_map(|l| l.strip_prefix(prefix))?;
        line.split_whitespace()
            .find_map(|kv| kv.strip_prefix("avg10="))?
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
    };
    let some = avg10("some ")?;
    let full = avg10("full ").unwrap_or(0.0);
    Some(if full >= 20.0 {
        MemoryPressure::Critical
    } else if some >= 10.0 || full >= 5.0 {
        MemoryPressure::Warning
    } else {
        MemoryPressure::Normal
    })
}

struct CpuSample {
    at: Instant,
    busy: u64,
    total: u64,
    percent: Option<f64>,
    memory: Option<MemoryPressure>,
}

pub fn governor_headroom() -> Option<Headroom> {
    static SAMPLE: Mutex<Option<CpuSample>> = Mutex::new(None);
    let mut guard = SAMPLE.lock().unwrap_or_else(|p| p.into_inner());
    let now = Instant::now();
    let refresh = guard
        .as_ref()
        .is_none_or(|s| now.saturating_duration_since(s.at) >= HEADROOM_INTERVAL);
    if refresh
        && let Ok(text) = std::fs::read_to_string("/proc/stat")
        && let Some((busy, total)) = parse_system_cpu_ticks(&text)
    {
        let percent = guard.as_ref().and_then(|prev| {
            let dt = total.checked_sub(prev.total)?;
            let db = busy.checked_sub(prev.busy)?;
            (dt > 0).then(|| (db as f64 * 100.0 / dt as f64).clamp(0.0, 100.0))
        });
        let memory = std::fs::read_to_string("/proc/pressure/memory")
            .ok()
            .and_then(|psi| parse_memory_pressure(&psi));
        let percent = percent.or_else(|| guard.as_ref().and_then(|prev| prev.percent));
        *guard = Some(CpuSample {
            at: now,
            busy,
            total,
            percent,
            memory,
        });
    }
    let sample = guard.as_ref()?;
    let cpu_percent = sample.percent?;
    Some(Headroom {
        age_ms: now.saturating_duration_since(sample.at).as_secs_f64() * 1000.0,
        ready: true,
        encoder_threatened: false,
        pending_frames: 0,
        recovery_ratio: 0.0,
        cpu_percent: Some(cpu_percent),
        thermal_state: 0,
        memory_pressure: sample.memory,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proc_comm_may_contain_parentheses_and_spaces() {
        assert_eq!(
            process_ticks("1 (a ) weird name) S 0 0 0 0 0 0 0 0 0 0 12 34 0"),
            Some(46)
        );
        assert_eq!(process_ticks("broken"), None);
    }

    #[test]
    fn native_queries_are_real() {
        assert!(process_cpu_seconds().is_some());
        assert!(thread_cpu_time().is_some());
        assert!(system_cpu_seconds().is_some());
        assert!(machine().memory_gb > 0.0);
        assert!(volume(Path::new(".")).unwrap().free_bytes > 0);
        let target = now() + Duration::from_millis(2);
        sleep_until(target);
        assert!(now() >= target);
    }

    #[test]
    fn volume_prefers_frsize_and_proc_parsers_work() {
        assert_eq!(free_bytes(10, 4096, 65536), 40960);
        assert_eq!(free_bytes(10, 0, 65536), 655360);
        assert_eq!(
            parse_system_cpu_ticks("cpu  100 20 30 400 50 5 6 7 99 88\ncpu0 1 2 3 4\n"),
            Some((168, 618))
        );
        assert_eq!(parse_system_cpu_ticks("cpu 1 2\n"), None);
        assert_eq!(
            parse_memory_pressure("some avg10=0.00 avg60=0.00\nfull avg10=0.00\n"),
            Some(MemoryPressure::Normal)
        );
        assert_eq!(
            parse_memory_pressure("some avg10=12.50\nfull avg10=0.10\n"),
            Some(MemoryPressure::Warning)
        );
        assert_eq!(
            parse_memory_pressure("some avg10=25.00\nfull avg10=20.00\n"),
            Some(MemoryPressure::Critical)
        );
        // Netmask family mismatch is rejected without reading sockaddr_in.
        // SAFETY: zeroed sockaddr_in and sockaddr are valid for their sa_family.
        unsafe {
            let mut addr: libc::sockaddr_in = std::mem::zeroed();
            addr.sin_family = libc::AF_INET as libc::sa_family_t;
            addr.sin_addr.s_addr = u32::from_ne_bytes([192, 168, 1, 10]);
            let mut bad_mask: libc::sockaddr = std::mem::zeroed();
            bad_mask.sa_family = libc::AF_UNSPEC as libc::sa_family_t;
            assert_eq!(
                crate::network::prefix_from_raw((&raw const addr).cast(), &raw const bad_mask),
                None
            );
            let mut mask: libc::sockaddr_in = std::mem::zeroed();
            mask.sin_family = libc::AF_INET as libc::sa_family_t;
            mask.sin_addr.s_addr = u32::from_ne_bytes([255, 255, 255, 0]);
            assert_eq!(
                crate::network::prefix_from_raw((&raw const addr).cast(), (&raw const mask).cast()),
                Some((std::net::Ipv4Addr::new(192, 168, 1, 10).into(), 24))
            );
        }
    }

    #[test]
    fn local_filesystems_are_not_reported_as_network_shares() {
        for (magic, name) in [
            (0x2011bab0, "exfat"),
            (0x4d44, "vfat"),
            (0x5346544e, "ntfs3"),
            (0xf2f52010, "f2fs"),
            (0x2fc12fc1, "zfs"),
            (0, "unknown"),
        ] {
            assert_eq!(file_system(magic), (name, false));
        }
        for (magic, name) in [
            (0x65735546, "fuse"),
            (0x6969, "nfs"),
            (0xff534d42, "cifs"),
            (0xfe534d42, "cifs"),
        ] {
            assert_eq!(file_system(magic), (name, true));
        }
    }
}
