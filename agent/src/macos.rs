//! macOS에서 값을 읽는 부분. 관리자 권한 없이 시스템 함수로 읽고, 프로세스만 /bin/ps에 묻는다.
use crate::{docker_get, ok_body, Container, Cpu, Mem, Proc};
use serde_json::{json, Value};
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::mem::{size_of, zeroed};
use std::process::{Command, Stdio};
use std::ptr::{null, null_mut};
use std::sync::OnceLock;

/// Cpu.parts의 이름. macOS에는 입출력 대기와 스틸이 없다.
pub const CPU_PARTS: [&str; 2] = ["user", "system"];

// ---------- sysctl ----------

fn sysctl_bytes(name: &str) -> Vec<u8> {
    let Ok(name) = CString::new(name) else { return vec![] };
    let mut len = 0;
    unsafe { libc::sysctlbyname(name.as_ptr(), null_mut(), &mut len, null_mut(), 0) };
    let mut buf = vec![0u8; len];
    let r = unsafe { libc::sysctlbyname(name.as_ptr(), buf.as_mut_ptr().cast(), &mut len, null_mut(), 0) };
    buf.truncate(if r == 0 { len } else { 0 });
    buf
}

fn sysctl_text(name: &str) -> String {
    String::from_utf8_lossy(&sysctl_bytes(name)).trim_end_matches('\0').to_string()
}

/// T는 어떤 비트 값이든 되는 C 구조체나 정수여야 한다.
unsafe fn sysctl_value<T>(name: &str) -> Option<T> {
    let b = sysctl_bytes(name);
    (b.len() == size_of::<T>()).then(|| b.as_ptr().cast::<T>().read_unaligned())
}

pub fn hostname() -> String {
    sysctl_text("kern.hostname").trim_end_matches(".local").to_string()
}

pub fn os_name() -> String {
    format!("macOS {}", sysctl_text("kern.osproductversion"))
}

pub fn kernel() -> String {
    sysctl_text("kern.osrelease")
}

pub fn uptime() -> u64 {
    let boot = unsafe { sysctl_value::<libc::timeval>("kern.boottime") }.map_or(0, |t| t.tv_sec as u64);
    if boot == 0 { 0 } else { (crate::now_ms() / 1000).saturating_sub(boot) }
}

pub fn load() -> Vec<f64> {
    let mut v = [0.0; 3];
    unsafe { libc::getloadavg(v.as_mut_ptr(), 3) };
    v.to_vec()
}

// ---------- CPU와 메모리 ----------

#[allow(deprecated)] // 이것 때문에 mach 크레이트를 따로 들이지 않는다.
fn host_port() -> libc::mach_port_t {
    static PORT: OnceLock<libc::mach_port_t> = OnceLock::new();
    *PORT.get_or_init(|| unsafe { libc::mach_host_self() })
}

/// 첫 항목이 전체, 나머지가 코어별이다.
#[allow(deprecated)]
pub fn cpu() -> Vec<Cpu> {
    let (mut count, mut info, mut len) = (0, null_mut(), 0);
    let ok = unsafe {
        libc::host_processor_info(host_port(), libc::PROCESSOR_CPU_LOAD_INFO, &mut count, &mut info, &mut len)
    };
    if ok != 0 || info.is_null() {
        return vec![];
    }
    let cores = unsafe {
        std::slice::from_raw_parts(info.cast::<libc::processor_cpu_load_info>(), count as usize)
    };
    let mut all = vec![Cpu::default()];
    all.extend(cores.iter().map(|c| {
        let t = |i: c_int| c.cpu_ticks[i as usize] as u64;
        let user = t(libc::CPU_STATE_USER) + t(libc::CPU_STATE_NICE);
        let (system, idle) = (t(libc::CPU_STATE_SYSTEM), t(libc::CPU_STATE_IDLE));
        Cpu { total: user + system + idle, idle, parts: [user, system] }
    }));
    all[0] = all.iter().fold(Cpu::default(), |a, c| Cpu {
        total: a.total + c.total,
        idle: a.idle + c.idle,
        parts: [a.parts[0] + c.parts[0], a.parts[1] + c.parts[1]],
    });
    unsafe { libc::vm_deallocate(libc::mach_task_self(), info as usize, len as usize * size_of::<c_int>()) };
    all
}

/// 쓴 양은 활성 상태 보기의 «사용된 메모리»처럼 앱 + 고정 + 압축으로 센다.
pub fn mem() -> Mem {
    let total = unsafe { sysctl_value::<u64>("hw.memsize") }.unwrap_or(0);
    let swap = unsafe { sysctl_value::<libc::xsw_usage>("vm.swapusage") };
    let (swap_total, swap_free) = swap.map_or((0, 0), |s| (s.xsu_total, s.xsu_avail));
    let mut vm: libc::vm_statistics64 = unsafe { zeroed() };
    let mut len = libc::HOST_VM_INFO64_COUNT;
    let ok = unsafe {
        libc::host_statistics64(host_port(), libc::HOST_VM_INFO64, (&raw mut vm).cast(), &mut len)
    };
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(1) as u64;
    let app = (vm.internal_page_count as u64).saturating_sub(vm.purgeable_count as u64);
    let used = (app + vm.wire_count as u64 + vm.compressor_page_count as u64) * page;
    let avail = if ok == 0 { total.saturating_sub(used) } else { total };
    Mem { total, avail, swap_total, swap_free }
}

// ---------- 디스크와 네트워크 ----------

/// 시스템 볼륨(/)과 /Volumes 아래의 디스크. 같은 APFS 공간을 나눠 쓰는 내부 볼륨과 읽기 전용 디스크 이미지는 뺀다.
fn is_shown(mount: &str, dev: &str, flags: u32) -> bool {
    let hidden = (libc::MNT_DONTBROWSE | libc::MNT_RDONLY) as u32;
    dev.starts_with("/dev/") && (mount == "/" || mount.starts_with("/Volumes/") && flags & hidden == 0)
}

pub fn disks() -> Vec<Value> {
    let mut list = null_mut();
    // getmntinfo가 돌려주는 메모리는 시스템이 다시 쓰므로 풀지 않는다.
    let n = unsafe { libc::getmntinfo(&mut list, libc::MNT_NOWAIT) };
    if n <= 0 || list.is_null() {
        return vec![];
    }
    let text = |s: &[c_char]| unsafe { CStr::from_ptr(s.as_ptr()) }.to_string_lossy().into_owned();
    unsafe { std::slice::from_raw_parts(list, n as usize) }
        .iter()
        .filter_map(|m| {
            let mount = text(&m.f_mntonname);
            if !is_shown(&mount, &text(&m.f_mntfromname), m.f_flags) {
                return None;
            }
            // 목록의 값은 오래됐을 수 있어 다시 묻는다.
            let mut s = *m;
            unsafe { libc::statfs(m.f_mntonname.as_ptr(), &mut s) };
            let unit = s.f_bsize as u64;
            // APFS 볼륨은 한 공간을 나눠 쓰므로, 이 볼륨이 쓴 양이 아니라 남지 않은 양을 쓴 양으로 본다.
            (s.f_blocks > 0).then(|| json!({
                "mount": mount,
                "total": s.f_blocks * unit,
                "used": s.f_blocks.saturating_sub(s.f_bavail) * unit,
                "avail": s.f_bavail * unit,
            }))
        })
        .collect()
}

type Cf = *const c_void;

#[link(name = "IOKit", kind = "framework")]
extern "C" {
    fn IOServiceMatching(name: *const c_char) -> *mut c_void;
    fn IOServiceGetMatchingServices(port: u32, matching: *mut c_void, iter: *mut u32) -> c_int;
    fn IOIteratorNext(iter: u32) -> u32;
    fn IORegistryEntryCreateCFProperty(entry: u32, key: Cf, alloc: Cf, options: u32) -> Cf;
    fn IOObjectRelease(object: u32) -> c_int;
}

#[link(name = "CoreFoundation", kind = "framework")]
extern "C" {
    fn CFStringCreateWithCString(alloc: Cf, text: *const c_char, encoding: u32) -> Cf;
    fn CFDictionaryGetValue(dict: Cf, key: Cf) -> Cf;
    fn CFNumberGetValue(number: Cf, kind: isize, out: *mut c_void) -> u8;
    fn CFRelease(object: Cf);
}

/// 계속 쓰는 열쇠 글자라 만들어 두고 풀지 않는다.
fn cf_text(text: &CStr) -> usize {
    const UTF8: u32 = 0x0800_0100;
    unsafe { CFStringCreateWithCString(null(), text.as_ptr(), UTF8) as usize }
}

/// 물리 디스크의 누적 읽기·쓰기 바이트.
pub fn io() -> (u64, u64) {
    static KEYS: OnceLock<[usize; 3]> = OnceLock::new();
    let [stats, read, write] =
        KEYS.get_or_init(|| [c"Statistics", c"Bytes (Read)", c"Bytes (Write)"].map(cf_text)).map(|k| k as Cf);
    let number = |dict: Cf, key: Cf| {
        const SINT64: isize = 4;
        let mut v = 0i64;
        let n = unsafe { CFDictionaryGetValue(dict, key) };
        if !n.is_null() {
            unsafe { CFNumberGetValue(n, SINT64, (&raw mut v).cast()) };
        }
        v as u64
    };
    let (mut sum, mut iter) = ((0, 0), 0);
    unsafe {
        // 찾는 조건은 IOServiceGetMatchingServices가 가져가 푼다.
        if IOServiceGetMatchingServices(0, IOServiceMatching(c"IOBlockStorageDriver".as_ptr()), &mut iter) != 0 {
            return sum;
        }
        loop {
            let disk = IOIteratorNext(iter);
            if disk == 0 {
                break;
            }
            let dict = IORegistryEntryCreateCFProperty(disk, stats, null(), 0);
            if !dict.is_null() {
                sum = (sum.0 + number(dict, read), sum.1 + number(dict, write));
                CFRelease(dict);
            }
            IOObjectRelease(disk);
        }
        IOObjectRelease(iter);
    }
    sum
}

/// 랜카드(en0, en1…)의 누적 수신·송신 바이트. VPN과 가상 브리지는 같은 트래픽을 겹쳐 세므로 뺀다.
pub fn net() -> (u64, u64) {
    let mut mib = [libc::CTL_NET, libc::PF_ROUTE, 0, 0, libc::NET_RT_IFLIST2, 0];
    let mut len = 0;
    let mut buf = vec![];
    unsafe {
        if libc::sysctl(mib.as_mut_ptr(), 6, null_mut(), &mut len, null_mut(), 0) != 0 {
            return (0, 0);
        }
        len += 4096; // 묻는 사이 인터페이스가 늘 수 있다.
        buf.resize(len, 0u8);
        if libc::sysctl(mib.as_mut_ptr(), 6, buf.as_mut_ptr().cast(), &mut len, null_mut(), 0) != 0 {
            return (0, 0);
        }
    }
    buf.truncate(len);
    let (mut sum, mut at) = ((0, 0), 0);
    // 줄마다 앞 두 바이트가 길이, 넷째 바이트가 종류다.
    while at + 4 <= buf.len() {
        let size = u16::from_ne_bytes([buf[at], buf[at + 1]]) as usize;
        if size == 0 {
            break;
        }
        if buf[at + 3] as c_int == libc::RTM_IFINFO2 && at + size_of::<libc::if_msghdr2>() <= buf.len() {
            let m = unsafe { buf.as_ptr().add(at).cast::<libc::if_msghdr2>().read_unaligned() };
            let mut name = [0 as c_char; libc::IF_NAMESIZE];
            let found = unsafe { !libc::if_indextoname(m.ifm_index as u32, name.as_mut_ptr()).is_null() };
            if found && unsafe { CStr::from_ptr(name.as_ptr()) }.to_bytes().starts_with(b"en") {
                let d = m.ifm_data;
                sum = (sum.0 + d.ifi_ibytes, sum.1 + d.ifi_obytes);
            }
        }
        at += size;
    }
    sum
}

// ---------- 프로세스와 컨테이너 ----------

/// 다른 계정의 프로세스는 관리자 권한이 있는 /bin/ps만 읽을 수 있다.
pub fn procs() -> Vec<Proc> {
    let out = Command::new("/bin/ps")
        .args(["-axwwo", "pid=,rss=,time=,user=,ucomm=,comm="])
        .env("LC_ALL", "en_US.UTF-8")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output();
    let Ok(out) = out else { return vec![] };
    String::from_utf8_lossy(&out.stdout).lines().filter_map(parse_proc).collect()
}

/// ps 한 줄. 이름 칸(ucomm)은 16자로 고정돼 있고 공백이 들어갈 수 있다.
fn parse_proc(line: &str) -> Option<Proc> {
    let mut rest = line;
    let mut field = || {
        let s = rest.trim_start();
        let (f, r) = s.split_once(' ')?;
        rest = r;
        Some(f)
    };
    let (pid, rss, time, user) = (field()?, field()?, field()?, field()?);
    let names = rest.trim_start();
    let cut = names.char_indices().nth(16).map_or(names.len(), |(i, _)| i);
    Some(Proc {
        pid: pid.parse().ok()?,
        name: short_name(names[..cut].trim_end(), names[cut..].trim()),
        ticks: centiseconds(time)?,
        start: 0,
        rss: rss.parse::<u64>().ok()? * 1024,
        user: user.to_string(),
    })
}

/// 실행 파일 이름(name)을 쓴다. 16자에서 잘렸으면 경로로 채우고, 버전 번호면(예: 2.1.357) 부른 이름의 첫 낱말을 쓴다.
/// 부른 이름(called)은 프로그램이 다른 정보를 넣어 고쳐 쓸 수 있어 그대로 내보내지 않는다.
fn short_name(name: &str, called: &str) -> String {
    let base = |s: &str| s.rsplit('/').next().unwrap_or("").to_string();
    let better = if name.chars().count() == 16 && called.starts_with('/') {
        Some(base(called)).filter(|full| full.starts_with(name))
    } else if name.starts_with(|c: char| c.is_ascii_digit()) {
        called.split_whitespace().next().map(base).filter(|word| !word.is_empty())
    } else {
        None
    };
    better.unwrap_or_else(|| name.to_string())
}

/// 누적 CPU 시간 «분:초.백분초»(길면 «시:분:초»)를 백분초로. 백분초는 macOS의 시계 단위(_SC_CLK_TCK)와 같다.
fn centiseconds(time: &str) -> Option<u64> {
    let secs = time.split(':').try_fold(0.0, |sum, part| Some(sum * 60.0 + part.parse::<f64>().ok()?))?;
    Some((secs * 100.0).round() as u64)
}

pub fn owner(p: &Proc) -> String {
    p.user.clone()
}

/// 컨테이너는 도커의 가상 머신 안에 있어 도커에 묻는다. 누적 CPU 마이크로초와 메모리.
pub fn container_usage(c: &Container) -> Option<(u64, u64)> {
    if c.state != "running" {
        return None;
    }
    let response = docker_get(&format!("/containers/{}/stats?stream=false&one-shot=true", c.id))?;
    let v: Value = serde_json::from_str(ok_body(&response)?).ok()?;
    let cache = v["memory_stats"]["stats"]["inactive_file"].as_u64().unwrap_or(0);
    let mem = v["memory_stats"]["usage"].as_u64()?.saturating_sub(cache);
    Some((v["cpu_stats"]["cpu_usage"]["total_usage"].as_u64()? / 1000, mem))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ps_line_keeps_names_with_spaces() {
        let p = parse_proc("  501 248832   7:10.97 dev              Google Chrome He /Applications/Google Chrome.app/Contents/Google Chrome Helper").unwrap();
        assert_eq!((p.pid, p.rss, p.ticks, p.user.as_str()), (501, 248832 * 1024, 43097, "dev"));
        assert_eq!(p.name, "Google Chrome Helper");
    }

    #[test]
    fn short_name_never_shows_arguments() {
        assert_eq!(short_name("2.1.357", "claude"), "claude");
        assert_eq!(short_name("zsh", "-zsh"), "zsh");
        assert_eq!(short_name("postgres", "postgres: admin secretdb 10.0.0.1(5)"), "postgres");
    }

    #[test]
    fn only_real_volumes_are_shown() {
        let ro = libc::MNT_RDONLY as u32;
        assert!(is_shown("/", "/dev/disk3s1s1", ro));
        assert!(is_shown("/Volumes/Backups", "/dev/disk6s1", 0));
        assert!(!is_shown("/System/Volumes/Data", "/dev/disk3s5", 0));
        assert!(!is_shown("/Volumes/Installer", "/dev/disk9s1", ro));
        assert!(!is_shown("/Volumes/nas", "//user@nas/share", 0));
    }

    #[test]
    fn this_mac_gives_values() {
        let (cpu, mem) = (cpu(), mem());
        assert!(cpu.len() > 1 && cpu[0].total > 0);
        assert!(mem.avail > 0 && mem.avail < mem.total);
        assert!(io().0 > 0 && net().0 > 0 && uptime() > 0);
        assert!(disks().iter().any(|d| d["mount"] == "/"));
        assert!(procs().iter().any(|p| p.pid == 1 && p.name == "launchd" && p.user == "root"));
    }
}
