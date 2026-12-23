//! 서버 상태를 읽는 에이전트. 포트를 열지 않는다.
//!   omm-agent record           늘 돌면서 1분 평균을 이 서버에 남긴다(systemd 서비스).
//!   omm-agent stream [시각]    시각(밀리초) 뒤의 기록과 실시간 값을 한 줄 JSON으로 출력한다.
//!                              누가 화면을 볼 때만 패널이 SSH로 실행하며, 표준 입력이 닫히면 끝난다.
use omm_record::{now_ms, Metrics, Minute, DAY, MINUTE};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::fs;
use std::io::{Read, Write};
use std::os::unix::{fs::MetadataExt, net::UnixStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// 화면을 보는 동안 값을 보내는 간격
const STREAM_EVERY: Duration = Duration::from_secs(3);
/// 1분 평균을 내려고 값을 읽는 간격
const RECORD_EVERY: Duration = Duration::from_secs(10);
/// 너무 붙은 두 표본은 비율이 튀므로 이만큼은 띄운다.
const MIN_GAP: Duration = Duration::from_millis(500);
/// 컨테이너 목록은 이보다 자주 새로 읽지 않는다.
const DOCKER_EVERY: Duration = Duration::from_secs(9);
const TOP_PROCS: usize = 12;

fn read(path: &str) -> String {
    fs::read(path)
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .unwrap_or_default()
}

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

// ---------- CPU ----------

#[derive(Clone, Copy, Default)]
struct Cpu {
    total: u64,
    idle: u64,
    iowait: u64,
    steal: u64,
}

/// /proc/stat의 cpu 줄들. 첫 항목이 전체, 나머지가 코어별이다.
fn parse_cpu(stat: &str) -> Vec<Cpu> {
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
            Cpu { total: v.iter().take(8).sum(), idle: g(3) + g(4), iowait: g(4), steal: g(7) }
        })
        .collect()
}

fn pct(part: u64, whole: u64) -> f64 {
    if whole == 0 { 0.0 } else { round1((part as f64 / whole as f64 * 100.0).min(100.0)) }
}

fn cpu_busy(prev: Cpu, cur: Cpu) -> f64 {
    let total = cur.total.saturating_sub(prev.total);
    pct(total.saturating_sub(cur.idle.saturating_sub(prev.idle)), total)
}

// ---------- 메모리 ----------

fn meminfo(text: &str, key: &str) -> u64 {
    text.lines()
        .find_map(|l| l.strip_prefix(key)?.strip_prefix(':'))
        .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok())
        .unwrap_or(0)
        * 1024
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

// ---------- 프로세스 ----------

struct Proc {
    pid: u32,
    name: String,
    ticks: u64,
    start: u64,
    rss_pages: u64,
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
        rss_pages: n(21)?,
    })
}

fn list_procs() -> Vec<Proc> {
    let Ok(dir) = fs::read_dir("/proc") else { return vec![] };
    dir.flatten()
        .filter(|e| e.file_name().to_string_lossy().bytes().all(|b| b.is_ascii_digit()))
        .filter_map(|e| parse_proc(&read(&format!("{}/stat", e.path().display()))))
        .collect()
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

// ---------- 도커 ----------

struct Container {
    id: String,
    name: String,
    state: String,
    status: String,
}

/// 도커 소켓에 목록만 묻는다. 도커가 없거나 권한이 없으면 None.
fn docker_list() -> Option<Vec<Container>> {
    let mut s = UnixStream::connect("/var/run/docker.sock").ok()?;
    s.set_read_timeout(Some(Duration::from_secs(1))).ok()?;
    s.set_write_timeout(Some(Duration::from_secs(1))).ok()?;
    // HTTP/1.0이면 응답이 나뉘지 않고(chunked 없음) 끝나면 연결이 닫힌다.
    s.write_all(b"GET /containers/json?all=1 HTTP/1.0\r\nHost: docker\r\n\r\n").ok()?;
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).ok()?;
    parse_docker(&String::from_utf8_lossy(&buf))
}

fn parse_docker(response: &str) -> Option<Vec<Container>> {
    let (head, body) = response.split_once("\r\n\r\n")?;
    if head.split_whitespace().nth(1) != Some("200") {
        return None;
    }
    let list: Vec<Value> = serde_json::from_str(body).ok()?;
    let text = |v: &Value| v.as_str().unwrap_or("").to_string();
    Some(
        list.iter()
            .map(|c| Container {
                id: text(&c["Id"]),
                name: text(&c["Names"][0]).trim_start_matches('/').to_string(),
                state: text(&c["State"]),
                status: text(&c["Status"]),
            })
            .collect(),
    )
}

/// 컨테이너 cgroup(v2)의 누적 CPU 마이크로초와 메모리. 메모리는 docker stats처럼 비활성 파일 캐시를 뺀다.
fn cgroup_usage(id: &str) -> Option<(u64, u64)> {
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

// ---------- 표본 ----------

struct Collector {
    at: Instant,
    cpu: Vec<Cpu>,
    io: (u64, u64),
    net: (u64, u64),
    procs: HashMap<(u32, u64), u64>,
    container_cpu: HashMap<String, u64>,
    containers: Option<Vec<Container>>,
    users: HashMap<u32, String>,
    host: String,
    os: String,
    kernel: String,
    tick_hz: f64,
    page: u64,
    docker_at: Option<Instant>,
}

/// 네 파일만 읽으면 나오는 기본 값. 늘 도는 기록은 이것만 쓴다.
struct Base {
    secs: f64,
    cpu: Value,
    mem: String,
    io: (u64, u64),
    net: (u64, u64),
}

impl Base {
    fn metrics(&self) -> Metrics {
        let (total, avail) = (meminfo(&self.mem, "MemTotal"), meminfo(&self.mem, "MemAvailable"));
        let used = total.saturating_sub(avail) as f64 / total.max(1) as f64 * 100.0;
        let cpu = self.cpu["pct"].as_f64().unwrap_or(0.0);
        [cpu, used, self.net.0 as f64, self.net.1 as f64, self.io.0 as f64, self.io.1 as f64]
    }
}

impl Collector {
    fn new() -> Self {
        let os = read("/etc/os-release")
            .lines()
            .find_map(|l| l.strip_prefix("PRETTY_NAME="))
            .map(|v| v.trim_matches('"').to_string())
            .unwrap_or_default();
        Collector {
            at: Instant::now(),
            cpu: vec![],
            io: (0, 0),
            net: (0, 0),
            procs: HashMap::new(),
            container_cpu: HashMap::new(),
            containers: None,
            users: user_names(),
            host: read("/proc/sys/kernel/hostname").trim().to_string(),
            os,
            kernel: read("/proc/sys/kernel/osrelease").trim().to_string(),
            tick_hz: unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64,
            page: unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(1) as u64,
            docker_at: None,
        }
    }

    fn base(&mut self) -> Base {
        let now = Instant::now();
        let secs = now.duration_since(self.at).as_secs_f64().max(0.001);
        self.at = now;
        let rate = |cur: u64, prev: u64| (cur.saturating_sub(prev) as f64 / secs).round() as u64;

        let cpu = parse_cpu(&read("/proc/stat"));
        if self.cpu.len() != cpu.len() {
            self.cpu = cpu.clone();
        }
        let (prev, cur) = (
            self.cpu.first().copied().unwrap_or_default(),
            cpu.first().copied().unwrap_or_default(),
        );
        let total = cur.total.saturating_sub(prev.total);
        let cores: Vec<f64> =
            self.cpu.iter().zip(&cpu).skip(1).map(|(p, c)| cpu_busy(*p, *c)).collect();
        let cpu_json = json!({
            "pct": cpu_busy(prev, cur),
            "iowait": pct(cur.iowait.saturating_sub(prev.iowait), total),
            "steal": pct(cur.steal.saturating_sub(prev.steal), total),
            "cores": cores,
        });
        self.cpu = cpu;

        let mem = read("/proc/meminfo");
        let io = parse_diskstats(&read("/proc/diskstats"), is_disk);
        let net = parse_net(&read("/proc/net/dev"), is_nic);
        let base = Base {
            secs,
            cpu: cpu_json,
            mem,
            io: (rate(io.0, self.io.0), rate(io.1, self.io.1)),
            net: (rate(net.0, self.net.0), rate(net.1, self.net.1)),
        };
        self.io = io;
        self.net = net;
        base
    }

    fn sample(&mut self) -> Value {
        let Base { secs, cpu, mem, io, net } = self.base();
        let load: Vec<f64> = read("/proc/loadavg")
            .split_whitespace()
            .take(3)
            .filter_map(|x| x.parse().ok())
            .collect();
        let uptime = read("/proc/uptime")
            .split_whitespace()
            .next()
            .and_then(|x| x.parse::<f64>().ok())
            .unwrap_or(0.0) as u64;
        let disks: Vec<Value> =
            parse_mounts(&read("/proc/mounts")).iter().filter_map(|m| disk_usage(m)).collect();

        json!({
            "t": now_ms(),
            "host": self.host, "os": self.os, "kernel": self.kernel, "uptime": uptime,
            "cpu": cpu,
            "load": load,
            "mem": {
                "total": meminfo(&mem, "MemTotal"), "avail": meminfo(&mem, "MemAvailable"),
                "swap_total": meminfo(&mem, "SwapTotal"), "swap_free": meminfo(&mem, "SwapFree"),
            },
            "disks": disks,
            "io": { "read": io.0, "write": io.1 },
            "net": { "rx": net.0, "tx": net.1 },
            "procs": self.top_procs(secs),
            "containers": self.container_rows(secs),
        })
    }

    /// CPU 상위와 메모리 상위를 합친 목록. CPU는 코어 하나를 100%로 센다(top과 같다).
    /// 명령줄 인자에는 비밀값이 섞일 수 있어 프로세스 이름만 보낸다.
    fn top_procs(&mut self, secs: f64) -> Vec<Value> {
        let procs = list_procs();
        let mut seen = HashMap::with_capacity(procs.len());
        let mut rows: Vec<(f64, Proc)> = Vec::with_capacity(procs.len());
        for p in procs {
            let key = (p.pid, p.start);
            let before = self.procs.get(&key).copied().unwrap_or(p.ticks);
            seen.insert(key, p.ticks);
            let used = p.ticks.saturating_sub(before) as f64 / self.tick_hz / secs * 100.0;
            rows.push((round1(used), p));
        }
        self.procs = seen;

        let mut keep = HashSet::new();
        rows.sort_by(|a, b| b.1.rss_pages.cmp(&a.1.rss_pages));
        keep.extend(rows.iter().take(TOP_PROCS).map(|r| r.1.pid));
        rows.sort_by(|a, b| b.0.total_cmp(&a.0)); // 안정 정렬이라 CPU가 같으면 메모리 순서가 남는다.
        keep.extend(rows.iter().take(TOP_PROCS).map(|r| r.1.pid));
        rows.iter()
            .filter(|r| keep.contains(&r.1.pid))
            .map(|(cpu, p)| {
                let user = fs::metadata(format!("/proc/{}", p.pid))
                    .map(|m| self.users.get(&m.uid()).cloned().unwrap_or(m.uid().to_string()))
                    .unwrap_or_default();
                json!({ "pid": p.pid, "name": p.name, "user": user, "cpu": cpu,
                        "rss": p.rss_pages * self.page })
            })
            .collect()
    }

    fn container_rows(&mut self, secs: f64) -> Option<Vec<Value>> {
        if self.docker_at.is_none_or(|t| t.elapsed() >= DOCKER_EVERY) {
            self.docker_at = Some(Instant::now());
            self.containers = docker_list();
        }
        let mut usage = HashMap::new();
        let rows = self.containers.as_ref()?.iter().map(|c| {
            let (cpu, mem) = match cgroup_usage(&c.id) {
                Some((usec, mem)) => {
                    let before = self.container_cpu.get(&c.id).copied().unwrap_or(usec);
                    usage.insert(c.id.clone(), usec);
                    let used = usec.saturating_sub(before) as f64 / 1e6 / secs * 100.0;
                    (Some(round1(used)), Some(mem))
                }
                None => (None, None),
            };
            json!({ "name": c.name, "state": c.state, "status": c.status, "cpu": cpu, "mem": mem })
        });
        let rows = rows.collect();
        self.container_cpu = usage;
        Some(rows)
    }
}

/// 늘 돌면서 1분 평균을 남긴다.
fn record(dir: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dir)?;
    let mut c = Collector::new();
    c.base(); // 첫 값은 비교할 앞 값이 없어 버린다.
    let mut minute = Minute::default();
    let mut pruned_day = 0;
    loop {
        std::thread::sleep(RECORD_EVERY);
        let now = now_ms();
        if let Some(row) = minute.push(now, c.base().metrics()) {
            if let Err(e) = omm_record::append(dir, &[row]) {
                eprintln!("기록을 저장하지 못했습니다: {}: {e}", dir.display());
            }
        }
        if pruned_day != now / DAY {
            omm_record::prune(dir, now);
            pruned_day = now / DAY;
        }
    }
}

/// 밀린 기록을 먼저 보내고 실시간 값을 이어 보낸다. 그 사이 끝난 1분 평균도 함께 보낸다.
fn stream(dir: &Path, since: u64) -> std::io::Result<()> {
    std::thread::spawn(|| {
        let _ = std::io::copy(&mut std::io::stdin(), &mut std::io::sink());
        std::process::exit(0); // 패널이 연결을 놓았다.
    });
    let mut last = since;
    let mut c = Collector::new();
    c.sample();
    std::thread::sleep(MIN_GAP);
    let mut out = std::io::stdout().lock();
    loop {
        // 마지막으로 보낸 것의 다음 1분이 끝났을 때만 파일을 본다.
        if now_ms() >= last.saturating_add(2 * MINUTE) {
            let rows = omm_record::load(dir, last + 1, now_ms());
            for part in rows.chunks(1440) {
                let part: Vec<Value> = part.iter().map(|(t, m)| json!([t, m])).collect();
                writeln!(out, "{}", json!({ "rows": part }))?;
            }
            last = rows.last().map_or(last, |r| r.0);
        }
        writeln!(out, "{}", c.sample())?;
        out.flush()?;
        std::thread::sleep(STREAM_EVERY.saturating_sub(c.at.elapsed()));
    }
}

fn main() {
    let home = std::env::var_os("HOME").map(PathBuf::from).unwrap_or_default();
    let dir = home.join(".local/state/omm-agent");
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let result = match args[..] {
        ["record"] => record(&dir),
        ["stream"] => stream(&dir, 0),
        ["stream", since] if since.parse::<u64>().is_ok() => stream(&dir, since.parse().unwrap_or(0)),
        _ => {
            eprintln!("사용법: omm-agent record | omm-agent stream [밀리초 시각]");
            std::process::exit(2);
        }
    };
    if let Err(e) = result {
        eprintln!("{e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_percent_excludes_idle_and_iowait() {
        let a = parse_cpu("cpu  100 0 100 800 0 0 0 0 50 0\ncpu0 1 0 1 8 0 0 0 0 0 0\nintr 5\n");
        let b = parse_cpu("cpu  150 0 150 880 20 0 0 0 99 0\ncpu0 1 0 1 8 0 0 0 0 0 0\nintr 6\n");
        assert_eq!(a.len(), 2);
        assert_eq!(cpu_busy(a[0], b[0]), 50.0);
        assert_eq!(cpu_busy(a[1], b[1]), 0.0);
    }

    #[test]
    fn base_metrics_follow_record_order() {
        let b = Base {
            secs: 1.0,
            cpu: json!({ "pct": 12.5 }),
            mem: "MemTotal: 200 kB\nMemAvailable: 50 kB\n".into(),
            io: (3, 4),
            net: (1, 2),
        };
        assert_eq!(b.metrics(), [12.5, 75.0, 1.0, 2.0, 3.0, 4.0]);
    }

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
        assert_eq!((p.pid, p.name.as_str(), p.ticks, p.start, p.rss_pages), (42, "a (b) c", 10, 555, 77));
    }

    #[test]
    fn docker_response_needs_ok_status() {
        let ok = "HTTP/1.0 200 OK\r\nA: b\r\n\r\n[{\"Id\":\"x\",\"Names\":[\"/web\"],\"State\":\"running\",\"Status\":\"Up\"}]";
        assert_eq!(parse_docker(ok).unwrap()[0].name, "web");
        assert!(parse_docker("HTTP/1.0 403 Forbidden\r\n\r\n[]").is_none());
    }
}
