//! 서버 상태를 읽는 에이전트. 포트를 열지 않는다.
//!   omm-agent record           늘 돌면서 1분 평균을 이 서버에 남긴다(systemd나 launchd 서비스).
//!   omm-agent stream [시각]    시각(밀리초) 뒤의 기록과 실시간 값을 한 줄 JSON으로 출력한다.
//!                              누가 화면을 볼 때만 패널이 SSH로(맥 자신은 바로) 실행하며, 표준 입력이 닫히면 끝난다.
use omm_record::{now_ms, Metrics, Minute, DAY, MINUTE};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

// 리눅스용 해석은 맥에서도 시험하므로 시험할 때는 늘 넣는다.
#[cfg(any(not(target_os = "macos"), test))]
#[cfg_attr(target_os = "macos", allow(dead_code))]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(not(target_os = "macos"))]
use linux as os;
#[cfg(target_os = "macos")]
use macos as os;

/// 화면을 보는 동안 값을 보내는 간격
const STREAM_EVERY: Duration = Duration::from_secs(3);
/// 1분 평균을 내려고 값을 읽는 간격
const RECORD_EVERY: Duration = Duration::from_secs(10);
/// 너무 붙은 두 표본은 비율이 튀므로 이만큼은 띄운다.
const MIN_GAP: Duration = Duration::from_millis(500);
/// 컨테이너 목록은 이보다 자주 새로 읽지 않는다.
const DOCKER_EVERY: Duration = Duration::from_secs(9);
const TOP_PROCS: usize = 12;

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

// ---------- CPU ----------

#[derive(Clone, Copy, Default)]
struct Cpu {
    total: u64,
    idle: u64,
    /// 운영체제마다 다른 세부 시간 두 가지. 이름은 os::CPU_PARTS.
    parts: [u64; 2],
}

fn pct(part: u64, whole: u64) -> f64 {
    if whole == 0 { 0.0 } else { round1((part as f64 / whole as f64 * 100.0).min(100.0)) }
}

fn cpu_busy(prev: Cpu, cur: Cpu) -> f64 {
    let total = cur.total.saturating_sub(prev.total);
    pct(total.saturating_sub(cur.idle.saturating_sub(prev.idle)), total)
}

#[derive(Clone, Copy, Default)]
struct Mem {
    total: u64,
    avail: u64,
    swap_total: u64,
    swap_free: u64,
}

struct Proc {
    pid: u32,
    name: String,
    ticks: u64,
    start: u64,
    rss: u64,
    /// 목록을 읽을 때 함께 나오는 운영체제에서만 채운다. os::owner로 읽는다.
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    user: String,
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
    parse_docker(&docker_get("/containers/json?all=1")?)
}

fn docker_get(path: &str) -> Option<String> {
    let mut s = UnixStream::connect("/var/run/docker.sock").ok()?;
    s.set_read_timeout(Some(Duration::from_secs(1))).ok()?;
    s.set_write_timeout(Some(Duration::from_secs(1))).ok()?;
    // HTTP/1.0이면 응답이 나뉘지 않고(chunked 없음) 끝나면 연결이 닫힌다.
    write!(s, "GET {path} HTTP/1.0\r\nHost: docker\r\n\r\n").ok()?;
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).ok()?;
    Some(String::from_utf8_lossy(&buf).into_owned())
}

/// 성공한 응답의 본문만 돌려준다.
fn ok_body(response: &str) -> Option<&str> {
    let (head, body) = response.split_once("\r\n\r\n")?;
    (head.split_whitespace().nth(1) == Some("200")).then_some(body)
}

fn parse_docker(response: &str) -> Option<Vec<Container>> {
    let list: Vec<Value> = serde_json::from_str(ok_body(response)?).ok()?;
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

// ---------- 표본 ----------

struct Collector {
    at: Instant,
    cpu: Vec<Cpu>,
    io: (u64, u64),
    net: (u64, u64),
    procs: HashMap<(u32, u64), u64>,
    container_cpu: HashMap<String, u64>,
    containers: Option<Vec<Container>>,
    host: String,
    os: String,
    kernel: String,
    tick_hz: f64,
    docker_at: Option<Instant>,
}

/// 읽기 아주 가벼운 기본 값. 늘 도는 기록은 이것만 쓴다.
struct Base {
    secs: f64,
    cpu: Value,
    mem: Mem,
    io: (u64, u64),
    net: (u64, u64),
}

impl Base {
    fn metrics(&self) -> Metrics {
        let Mem { total, avail, .. } = self.mem;
        let used = total.saturating_sub(avail) as f64 / total.max(1) as f64 * 100.0;
        let cpu = self.cpu["pct"].as_f64().unwrap_or(0.0);
        [cpu, used, self.net.0 as f64, self.net.1 as f64, self.io.0 as f64, self.io.1 as f64]
    }
}

impl Collector {
    fn new() -> Self {
        Collector {
            at: Instant::now(),
            cpu: vec![],
            io: (0, 0),
            net: (0, 0),
            procs: HashMap::new(),
            container_cpu: HashMap::new(),
            containers: None,
            host: os::hostname(),
            os: os::os_name(),
            kernel: os::kernel(),
            tick_hz: unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64,
            docker_at: None,
        }
    }

    fn base(&mut self) -> Base {
        let now = Instant::now();
        let secs = now.duration_since(self.at).as_secs_f64().max(0.001);
        self.at = now;
        let rate = |cur: u64, prev: u64| (cur.saturating_sub(prev) as f64 / secs).round() as u64;

        let cpu = os::cpu();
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
            os::CPU_PARTS[0]: pct(cur.parts[0].saturating_sub(prev.parts[0]), total),
            os::CPU_PARTS[1]: pct(cur.parts[1].saturating_sub(prev.parts[1]), total),
            "cores": cores,
        });
        self.cpu = cpu;

        let (mem, io, net) = (os::mem(), os::io(), os::net());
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
        json!({
            "t": now_ms(),
            "host": self.host, "os": self.os, "kernel": self.kernel, "uptime": os::uptime(),
            "cpu": cpu,
            "load": os::load(),
            "mem": {
                "total": mem.total, "avail": mem.avail,
                "swap_total": mem.swap_total, "swap_free": mem.swap_free,
            },
            "disks": os::disks(),
            "io": { "read": io.0, "write": io.1 },
            "net": { "rx": net.0, "tx": net.1 },
            "procs": self.top_procs(secs),
            "containers": self.container_rows(secs),
        })
    }

    /// CPU 상위와 메모리 상위를 합친 목록. CPU는 코어 하나를 100%로 센다(top과 같다).
    /// 명령줄 인자에는 비밀값이 섞일 수 있어 프로세스 이름만 보낸다.
    fn top_procs(&mut self, secs: f64) -> Vec<Value> {
        let procs = os::procs();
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
        rows.sort_by(|a, b| b.1.rss.cmp(&a.1.rss));
        keep.extend(rows.iter().take(TOP_PROCS).map(|r| r.1.pid));
        rows.sort_by(|a, b| b.0.total_cmp(&a.0)); // 안정 정렬이라 CPU가 같으면 메모리 순서가 남는다.
        keep.extend(rows.iter().take(TOP_PROCS).map(|r| r.1.pid));
        rows.iter()
            .filter(|r| keep.contains(&r.1.pid))
            .map(|(cpu, p)| {
                json!({ "pid": p.pid, "name": p.name, "user": os::owner(p), "cpu": cpu, "rss": p.rss })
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
            let (cpu, mem) = match os::container_usage(c) {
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
    use crate::linux::parse_cpu;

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
            mem: Mem { total: 200, avail: 50, ..Mem::default() },
            io: (3, 4),
            net: (1, 2),
        };
        assert_eq!(b.metrics(), [12.5, 75.0, 1.0, 2.0, 3.0, 4.0]);
    }

    #[test]
    fn docker_response_needs_ok_status() {
        let ok = "HTTP/1.0 200 OK\r\nA: b\r\n\r\n[{\"Id\":\"x\",\"Names\":[\"/web\"],\"State\":\"running\",\"Status\":\"Up\"}]";
        assert_eq!(parse_docker(ok).unwrap()[0].name, "web");
        assert!(parse_docker("HTTP/1.0 403 Forbidden\r\n\r\n[]").is_none());
    }
}
