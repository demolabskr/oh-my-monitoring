//! 리눅스에서 값을 읽는 부분. /proc, /sys, cgroup만 본다.
use crate::{Container, Cpu, Mem, Proc};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::OnceLock;

/// Cpu.parts의 이름: 입출력 대기, 스틸
pub const CPU_PARTS: [&str; 2] = ["iowait", "steal"];

fn read(path: &str) -> String {
    fs::read(path)
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .unwrap_or_default()
}

pub fn hostname() -> String {
    read("/proc/sys/kernel/hostname").trim().to_string()
}

pub fn os_name() -> String {
    read("/etc/os-release")
        .lines()
        .find_map(|l| l.strip_prefix("PRETTY_NAME="))
        .map(|v| v.trim_matches('"').to_string())
        .unwrap_or_default()
}

pub fn kernel() -> String {
    read("/proc/sys/kernel/osrelease").trim().to_string()
}

pub fn uptime() -> u64 {
    let text = read("/proc/uptime");
    text.split_whitespace().next().and_then(|x| x.parse::<f64>().ok()).unwrap_or(0.0) as u64
}

pub fn load() -> Vec<f64> {
    read("/proc/loadavg").split_whitespace().take(3).filter_map(|x| x.parse().ok()).collect()
}

// ---------- CPU ----------

pub fn cpu() -> Vec<Cpu> {
    parse_cpu(&read("/proc/stat"))
}

/// /proc/stat의 cpu 줄들. 첫 항목이 전체, 나머지가 코어별이다.
pub fn parse_cpu(stat: &str) -> Vec<Cpu> {
    stat.lines()
        .take_while(|l| l.starts_with("cpu"))
        .map(|l| {
            let v: Vec<u64> = l
                .split_whitespace()
                .skip(1)
                .map(|x| x.parse().unwrap_or(0))
                .collect();
            let g = |i: usize| v.get(i).copied().unwrap_or(0);
            // guest 시간(9, 10번째)은 이미 user에 들어 있어 더하지 않는다.
            Cpu { total: v.iter().take(8).sum(), idle: g(3) + g(4), parts: [g(4), g(7)] }
        })
        .collect()
}

// ---------- 메모리 ----------

fn meminfo(text: &str, key: &str) -> u64 {
    text.lines()
        .find_map(|l| l.strip_prefix(key)?.strip_prefix(':'))
        .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok())
        .unwrap_or(0)
        * 1024
}

pub fn mem() -> Mem {
    let text = read("/proc/meminfo");
    let get = |key| meminfo(&text, key);
    Mem {
        total: get("MemTotal"),
        avail: get("MemAvailable"),
        swap_total: get("SwapTotal"),
        swap_free: get("SwapFree"),
    }
}

// ---------- 디스크와 네트워크 ----------

fn unescape_mount(s: &str) -> String {
    s.replace("\\040", " ").replace("\\011", "\t").replace("\\134", "\\")
}

/// 실제 장치만, 장치마다 한 번씩. 같은 장치가 여러 곳에 붙어 있으면 먼저 나온 곳을 쓴다.
fn parse_mounts(text: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    text.lines()
        .filter_map(|l| {
            let mut f = l.split_whitespace();
            let (dev, mount, fstype) = (f.next()?, f.next()?, f.next()?);
            let real = dev.starts_with("/dev/")
                && !dev.starts_with("/dev/loop")
                && !matches!(fstype, "squashfs" | "iso9660");
            (real && seen.insert(dev.to_string())).then(|| unescape_mount(mount))
        })
        .collect()
}

#[allow(clippy::unnecessary_cast)] // statvfs 필드 크기가 운영체제마다 다르다.
fn disk_usage(mount: &str) -> Option<Value> {
    let path = CString::new(mount).ok()?;
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(path.as_ptr(), &mut s) } != 0 || s.f_blocks == 0 {
        return None;
    }
    let unit = s.f_frsize as u64;
    Some(json!({
        "mount": mount,
        "total": s.f_blocks as u64 * unit,
        "used": (s.f_blocks as u64).saturating_sub(s.f_bfree as u64) * unit,
        "avail": s.f_bavail as u64 * unit,
    }))
}

/// 물리 디스크의 누적 읽기·쓰기 바이트. 파티션과 dm 장치는 겹쳐 세지 않도록 뺀다.
fn parse_diskstats(text: &str, is_disk: impl Fn(&str) -> bool) -> (u64, u64) {
    text.lines().fold((0, 0), |(r, w), l| {
        let f: Vec<&str> = l.split_whitespace().collect();
        if f.len() < 10 || !is_disk(f[2]) {
            return (r, w);
        }
        let bytes = |i: usize| f[i].parse::<u64>().unwrap_or(0) * 512;
        (r + bytes(5), w + bytes(9))
    })
}

fn is_disk(name: &str) -> bool {
    let virtual_dev = ["loop", "ram", "zram", "dm-", "md", "sr"];
    !virtual_dev.iter().any(|p| name.starts_with(p)) && Path::new("/sys/block").join(name).exists()
}

/// 고른 인터페이스의 누적 수신·송신 바이트.
fn parse_net(text: &str, wanted: impl Fn(&str) -> bool) -> (u64, u64) {
    text.lines().fold((0, 0), |(rx, tx), l| {
        let Some((name, rest)) = l.split_once(':') else { return (rx, tx) };
        if !wanted(name.trim()) {
            return (rx, tx);
        }
        let f: Vec<u64> = rest.split_whitespace().map(|x| x.parse().unwrap_or(0)).collect();
        (rx + f.first().unwrap_or(&0), tx + f.get(8).unwrap_or(&0))
    })
}

/// 물리 랜카드만 센다. 도커의 veth·브리지를 더하면 같은 트래픽을 여러 번 세게 된다.
fn is_nic(name: &str) -> bool {
    Path::new("/sys/class/net").join(name).join("device").exists()
}

pub fn disks() -> Vec<Value> {
    parse_mounts(&read("/proc/mounts")).iter().filter_map(|m| disk_usage(m)).collect()
}

pub fn io() -> (u64, u64) {
    parse_diskstats(&read("/proc/diskstats"), is_disk)
}

pub fn net() -> (u64, u64) {
    parse_net(&read("/proc/net/dev"), is_nic)
}

// ---------- 프로세스와 컨테이너 ----------

fn page_size() -> u64 {
    unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(1) as u64
}

/// /proc/<pid>/stat. 이름에 공백이나 괄호가 들어갈 수 있어 마지막 ')'를 기준으로 자른다.
fn parse_proc(stat: &str) -> Option<Proc> {
    let (open, close) = (stat.find('(')?, stat.rfind(')')?);
    let f: Vec<&str> = stat.get(close + 1..)?.split_whitespace().collect();
    let n = |i: usize| f.get(i).and_then(|x| x.parse::<u64>().ok());
    Some(Proc {
        pid: stat[..open].trim().parse().ok()?,
        name: stat.get(open + 1..close)?.to_string(),
        ticks: n(11)? + n(12)?,
        start: n(19)?,
        rss: n(21)? * page_size(),
        user: String::new(),
    })
}

pub fn procs() -> Vec<Proc> {
    let Ok(dir) = fs::read_dir("/proc") else { return vec![] };
    dir.flatten()
        .filter(|e| e.file_name().to_string_lossy().bytes().all(|b| b.is_ascii_digit()))
        .filter_map(|e| parse_proc(&read(&format!("{}/stat", e.path().display()))))
        .collect()
}

/// 프로세스 주인. 화면에 나갈 것만 묻는다.
pub fn owner(p: &Proc) -> String {
    static USERS: OnceLock<HashMap<u32, String>> = OnceLock::new();
    let Ok(m) = fs::metadata(format!("/proc/{}", p.pid)) else { return String::new() };
    USERS.get_or_init(user_names).get(&m.uid()).cloned().unwrap_or(m.uid().to_string())
}

fn user_names() -> HashMap<u32, String> {
    read("/etc/passwd")
        .lines()
        .filter_map(|l| {
            let mut f = l.split(':');
            let name = f.next()?;
            Some((f.nth(1)?.parse().ok()?, name.to_string()))
        })
        .collect()
}

/// 컨테이너 cgroup(v2)의 누적 CPU 마이크로초와 메모리. 메모리는 docker stats처럼 비활성 파일 캐시를 뺀다.
pub fn container_usage(c: &Container) -> Option<(u64, u64)> {
    let id = &c.id;
    let base = [
        format!("/sys/fs/cgroup/system.slice/docker-{id}.scope"),
        format!("/sys/fs/cgroup/docker/{id}"),
    ]
    .into_iter()
    .find(|p| Path::new(p).exists())?;
    let field = |file: &str, key: &str| {
        read(&format!("{base}/{file}")).lines().find_map(|l| {
            let (k, v) = l.split_once(' ')?;
            if k == key { v.trim().parse::<u64>().ok() } else { None }
        })
    };
    let mem: u64 = read(&format!("{base}/memory.current")).trim().parse().ok()?;
    let cache = field("memory.stat", "inactive_file").unwrap_or(0);
    Some((field("cpu.stat", "usage_usec")?, mem.saturating_sub(cache)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meminfo_reads_exact_key() {
        let t = "MemTotal:  7863284 kB\nMemFree: 1 kB\nMemAvailable:  3762016 kB\nSwapCached: 9 kB\n";
        assert_eq!(meminfo(t, "MemAvailable"), 3762016 * 1024);
        assert_eq!(meminfo(t, "SwapTotal"), 0);
    }

    #[test]
    fn mounts_keep_real_devices_once() {
        let t = "/dev/vda2 / xfs rw 0 0\nproc /proc proc rw 0 0\n/dev/vda2 /bind xfs rw 0 0\n\
                 /dev/loop0 /snap squashfs ro 0 0\n/dev/vdb1 /my\\040data xfs rw 0 0\n";
        assert_eq!(parse_mounts(t), ["/", "/my data"]);
    }

    #[test]
    fn diskstats_counts_whole_disks_only() {
        let t = " 253 0 vda 166864 561 100 600860 958004 881878 200 7220673 0 1 2\n \
                 253 1 vda1 178 1 40 147 78 15 80 3284 0 408 3437\n";
        assert_eq!(parse_diskstats(t, |n| n == "vda"), (100 * 512, 200 * 512));
    }

    #[test]
    fn net_counts_selected_interface_only() {
        let t = "Inter-|   Receive |  Transmit\n face |bytes packets|bytes\n\
                 lo: 9 1 0 0 0 0 0 0 9 1 0 0 0 0 0 0\n  eth0:2699 18 0 0 0 0 0 0 1261 15 0 0 0 0 0 0\n";
        assert_eq!(parse_net(t, |n| n == "eth0"), (2699, 1261));
    }

    #[test]
    fn proc_name_may_contain_spaces_and_parens() {
        let s = "42 (a (b) c) S 1 42 42 0 -1 4194304 10 0 0 0 7 3 0 0 20 0 1 0 555 1000 77 18446744073709551615";
        let p = parse_proc(s).unwrap();
        assert_eq!((p.pid, p.name.as_str(), p.ticks, p.start, p.rss), (42, "a (b) c", 10, 555, 77 * page_size()));
    }
}
