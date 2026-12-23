//! 설정 파일에 적힌 서버마다 SSH로 에이전트를 실행해 표본을 받고, 지정한 주소에서 화면을 보여 준다.
//! 설정 파일이 바뀌면 다시 켜지 않아도 서버와 워크스페이스 구성이 따라 바뀐다.
mod store;

use serde_json::{json, value::RawValue, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use store::Row;

const PAGE: &str = include_str!("index.html");
const HOUR: u64 = 3_600_000;
const MINUTE: u64 = 60_000;
/// 수집 간격(초): 누가 화면을 보고 있을 때와 아무도 안 볼 때
const WATCHED: u32 = 3;
const IDLE: u32 = 10;
const RETRY: Duration = Duration::from_secs(5);
const CONFIG_CHECK: Duration = Duration::from_secs(2);
/// 새 값이 없어도 이 간격으로 빈 줄을 보내, 떠난 브라우저의 접속이 정리되게 한다.
const HEARTBEAT: Duration = Duration::from_secs(5);
const EVENT_STREAM: &str = "text/event-stream";
const MAX_CONNECTIONS: usize = 64;

/// CPU %, 메모리 %, 수신, 송신, 읽기, 쓰기(초당 바이트)
type Metrics = [f64; 6];

#[derive(Default)]
struct State {
    /// 마지막으로 바뀐 때의 Hub::version
    version: u64,
    connected: bool,
    error: Option<String>,
    latest: Option<Box<RawValue>>,
    latest_at: u64,
    /// 최근 1시간, 받은 그대로(3초 또는 10초 간격)
    fine: VecDeque<(u64, Metrics)>,
    /// 최근 24시간, 1분 평균
    coarse: VecDeque<(u64, Metrics)>,
    minute: (u64, Metrics, u32),
}

impl State {
    /// 1분이 끝났으면 저장할 평균을 돌려준다.
    fn push(&mut self, t: u64, m: Metrics) -> Option<Row> {
        self.fine.push_back((t, m));
        trim(&mut self.fine, t.saturating_sub(HOUR));

        let slot = t / MINUTE * MINUTE;
        let mut finished = None;
        if self.minute.0 != slot {
            finished = self.minute_average();
            self.coarse.extend(finished);
            trim(&mut self.coarse, t.saturating_sub(24 * HOUR));
            self.minute = (slot, [0.0; 6], 0);
        }
        self.minute.1.iter_mut().zip(m).for_each(|(sum, v)| *sum += v);
        self.minute.2 += 1;
        finished
    }

    /// 패널을 켜기 전에 저장해 둔 기록을 앞에 붙인다.
    fn restore(&mut self, saved: Vec<Row>) {
        let first = self.coarse.front().map(|r| r.0).or(self.minute_average().map(|r| r.0));
        for row in saved.into_iter().rev().filter(|r| first.is_none_or(|f| r.0 < f)) {
            self.coarse.push_front(row);
        }
    }

    fn minute_average(&self) -> Option<(u64, Metrics)> {
        let (slot, sum, n) = self.minute;
        (n > 0).then(|| (slot, sum.map(|v| v / n as f64)))
    }

    fn history(&self, range: &str, now: u64) -> Option<Vec<Row>> {
        let fine = |ms: u64| self.fine.iter().filter(move |p| p.0 >= now.saturating_sub(ms)).copied();
        Some(match range {
            "5m" => fine(5 * MINUTE).collect(),
            "1h" => {
                // 패널을 켠 지 1시간이 안 됐으면 앞부분은 저장된 1분 평균으로 채운다.
                let first = self.fine.front().map_or(u64::MAX, |p| p.0);
                let older = |p: &&Row| p.0 >= now.saturating_sub(HOUR) && p.0 < first;
                self.coarse.iter().filter(older).copied().chain(fine(HOUR)).collect()
            }
            "24h" => self.coarse.iter().copied().chain(self.minute_average()).collect(),
            _ => return None,
        })
    }
}

fn rows_json(rows: &[Row]) -> String {
    let row = |(t, m): &Row| {
        let mut v = vec![json!(t)];
        v.extend(m.iter().map(|x| json!((x * 10.0).round() / 10.0)));
        Value::Array(v)
    };
    Value::Array(rows.iter().map(row).collect()).to_string()
}

fn trim(q: &mut VecDeque<(u64, Metrics)>, oldest: u64) {
    while q.front().is_some_and(|p| p.0 < oldest) {
        q.pop_front();
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

fn metrics(v: &Value) -> Option<Metrics> {
    let (total, avail) = (v["mem"]["total"].as_f64()?, v["mem"]["avail"].as_f64()?);
    Some([
        v["cpu"]["pct"].as_f64()?,
        if total > 0.0 { (total - avail) / total * 100.0 } else { 0.0 },
        v["net"]["rx"].as_f64()?,
        v["net"]["tx"].as_f64()?,
        v["io"]["read"].as_f64()?,
        v["io"]["write"].as_f64()?,
    ])
}

// ---------- 설정 ----------

#[derive(Debug, PartialEq)]
struct Workspace {
    name: String,
    /// (SSH 호스트, 화면에 쓸 이름)
    servers: Vec<(String, Option<String>)>,
}

/// SSH 호스트는 명령 인자와 주소창에 그대로 들어가므로 쓸 수 있는 글자를 제한한다.
fn valid_host(h: &str) -> bool {
    !h.is_empty()
        && !h.starts_with('-')
        && h.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-@:/".contains(&b))
}

fn parse_config(text: &str) -> Result<Vec<Workspace>, String> {
    let v: Value = serde_json::from_str(text).map_err(|e| format!("JSON 형식 오류: {e}"))?;
    let list = v["workspaces"].as_array().ok_or("workspaces 목록이 없습니다.")?;
    let (mut names, mut hosts) = (HashSet::new(), HashSet::new());
    list.iter()
        .map(|w| {
            let name = w["name"].as_str().ok_or("이름(name)이 없는 워크스페이스가 있습니다.")?;
            if !names.insert(name) {
                return Err(format!("워크스페이스 이름이 겹칩니다: {name}"));
            }
            let servers = w["servers"].as_array().map_or(&[][..], |a| a).iter().map(|s| {
                let host = s["host"].as_str().unwrap_or("");
                if !valid_host(host) {
                    return Err(format!("쓸 수 없는 SSH 호스트입니다: {host:?}"));
                }
                if !hosts.insert(host) {
                    return Err(format!("서버가 두 번 들어 있습니다: {host}"));
                }
                Ok((host.to_string(), s["name"].as_str().map(String::from)))
            });
            Ok(Workspace { name: name.into(), servers: servers.collect::<Result<_, _>>()? })
        })
        .collect()
}

// ---------- 공유 상태 ----------

struct Server {
    state: State,
    stop: Arc<AtomicBool>,
    /// 연결된 에이전트에게 수집 간격을 알려 주는 통로
    orders: Option<ChildStdin>,
}

#[derive(Default)]
struct Hub {
    /// 무엇이든 바뀔 때마다 1씩 는다. 화면은 마지막으로 받은 번호 뒤의 것만 받는다.
    version: u64,
    layout: Vec<Workspace>,
    layout_version: u64,
    config_error: Option<String>,
    servers: HashMap<String, Server>,
    /// 지금 화면을 열어 둔 브라우저 수
    viewers: usize,
}

impl Hub {
    fn interval(&self) -> u32 {
        if self.viewers > 0 { WATCHED } else { IDLE }
    }

    fn change_viewers(&mut self, viewers: usize) {
        let before = self.interval();
        self.viewers = viewers;
        let interval = self.interval();
        if interval != before {
            for orders in self.servers.values_mut().filter_map(|s| s.orders.as_mut()) {
                let _ = writeln!(orders, "{interval}"); // 끊긴 연결이면 수집 쪽이 알아서 다시 붙는다.
            }
        }
    }

    fn layout_json(&self) -> Value {
        let workspaces: Vec<Value> = self
            .layout
            .iter()
            .map(|w| {
                let servers: Vec<Value> =
                    w.servers.iter().map(|(h, n)| json!({ "host": h, "name": n })).collect();
                json!({ "name": w.name, "servers": servers })
            })
            .collect();
        json!({ "workspaces": workspaces, "error": self.config_error })
    }

    fn server_json(host: &str, s: &State) -> Value {
        json!({
            "host": host,
            "connected": s.connected,
            "error": s.error,
            "t": s.latest_at,
            "now": now_ms(),
            "sample": s.latest,
        })
    }

    /// seen 뒤로 바뀐 것만 SSE 형식으로 만든다.
    fn events_since(&self, seen: u64) -> String {
        let mut out = String::new();
        if self.layout_version > seen {
            out += &format!("event: layout\ndata: {}\n\n", self.layout_json());
        }
        for (host, s) in self.servers.iter().filter(|(_, s)| s.state.version > seen) {
            out += &format!("data: {}\n\n", Self::server_json(host, &s.state));
        }
        out
    }
}

type Shared = Arc<(Mutex<Hub>, Condvar)>;

fn lock(s: &Shared) -> MutexGuard<'_, Hub> {
    s.0.lock().unwrap_or_else(|e| e.into_inner())
}

/// 서버 상태를 바꾸고, 기다리던 화면들을 깨운다. 설정에서 빠진 서버면 아무것도 하지 않는다.
fn update(shared: &Shared, host: &str, stop: &AtomicBool, change: impl FnOnce(&mut State)) {
    let mut guard = lock(shared);
    let hub = &mut *guard;
    if stop.load(Ordering::Relaxed) {
        return;
    }
    let Some(server) = hub.servers.get_mut(host) else { return };
    change(&mut server.state);
    hub.version += 1;
    server.state.version = hub.version;
    drop(guard);
    shared.1.notify_all();
}

/// 새 설정을 적용한다. 남아 있는 서버의 연결과 기록은 그대로 두고, 새로 수집할 서버를 돌려준다.
fn apply_config(
    shared: &Shared,
    config: Result<Vec<Workspace>, String>,
) -> Vec<(String, Arc<AtomicBool>)> {
    let mut guard = lock(shared);
    let hub = &mut *guard;
    let mut added = vec![];
    match config {
        Ok(layout) => {
            let wanted: HashSet<&String> =
                layout.iter().flat_map(|w| w.servers.iter().map(|s| &s.0)).collect();
            hub.servers.retain(|host, s| {
                let keep = wanted.contains(host);
                s.stop.store(!keep, Ordering::Relaxed);
                keep
            });
            for host in wanted {
                if !hub.servers.contains_key(host) {
                    let stop = Arc::new(AtomicBool::new(false));
                    let state = State { version: hub.version + 1, ..Default::default() };
                    hub.servers.insert(host.clone(), Server { state, stop: stop.clone(), orders: None });
                    added.push((host.clone(), stop));
                }
            }
            hub.layout = layout;
            hub.config_error = None;
        }
        // 잘못 고친 설정이면 돌던 구성을 유지하고 화면에 이유를 알린다.
        Err(e) => hub.config_error = Some(e),
    }
    hub.version += 1;
    hub.layout_version = hub.version;
    drop(guard);
    shared.1.notify_all();
    added
}

fn watch_config(shared: Shared, path: String, agent: Arc<str>, data: Option<PathBuf>) {
    let save = data.clone().map(|dir| {
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || store::write_forever(dir, rx));
        tx
    });
    let mut last = None;
    loop {
        let text = std::fs::read_to_string(&path).map_err(|e| format!("{path}: {e}"));
        if last.as_ref() != Some(&text) {
            let config = text.clone().and_then(|t| parse_config(&t));
            if let Err(e) = &config {
                eprintln!("설정을 읽지 못했습니다: {e}");
            }
            for (host, stop) in apply_config(&shared, config) {
                // 외장 디스크가 느리거나 막혀도 실시간 수집은 기다리지 않게 따로 읽는다.
                if let Some(dir) = data.clone() {
                    let (shared, host, stop) = (shared.clone(), host.clone(), stop.clone());
                    thread::spawn(move || {
                        let rows = store::load(&dir, &host, now_ms() - 24 * HOUR, now_ms());
                        update(&shared, &host, &stop, |s| s.restore(rows));
                    });
                }
                let (shared, agent, save) = (shared.clone(), agent.clone(), save.clone());
                let c = Collector { shared, host, agent, stop, save };
                thread::spawn(move || c.run());
            }
            last = Some(text);
        }
        thread::sleep(CONFIG_CHECK);
    }
}

// ---------- 수집 ----------

struct Collector {
    shared: Shared,
    host: String,
    agent: Arc<str>,
    stop: Arc<AtomicBool>,
    save: Option<mpsc::Sender<(String, Row)>>,
}

impl Collector {
    /// 에이전트를 한 번 실행해 끊길 때까지 받는다. 끝난 이유를 돌려준다.
    fn collect_once(&self) -> String {
        let child = Command::new("/usr/bin/ssh")
            .args(["-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10"])
            .args(["-o", "ServerAliveInterval=10", "-o", "ServerAliveCountMax=2"])
            // 매번 거의 같은 글자가 오므로 압축하면 전송량이 10분의 1로 준다.
            .args(["-o", "Compression=yes"])
            .args(["--", &self.host, &format!("exec {}", self.agent)])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn();
        let mut child = match child {
            Ok(c) => c,
            Err(e) => return format!("ssh를 실행하지 못했습니다: {e}"),
        };
        let stderr = child.stderr.take().expect("stderr는 파이프로 열었다");
        let last_error = thread::spawn(move || {
            BufReader::new(stderr).lines().map_while(Result::ok).filter(|l| !l.trim().is_empty()).last()
        });

        let mut orders = child.stdin.take().expect("stdin은 파이프로 열었다");
        {
            let mut hub = lock(&self.shared);
            let _ = writeln!(orders, "{}", hub.interval());
            if let Some(server) = hub.servers.get_mut(&self.host) {
                server.orders = Some(orders);
            }
        }

        let stdout = child.stdout.take().expect("stdout은 파이프로 열었다");
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if self.stop.load(Ordering::Relaxed) {
                break;
            }
            let Ok(value) = serde_json::from_str::<Value>(&line) else { continue };
            let (Some(m), Ok(raw)) = (metrics(&value), RawValue::from_string(line)) else { continue };
            let t = now_ms();
            let mut finished = None;
            update(&self.shared, &self.host, &self.stop, |s| {
                s.connected = true;
                s.error = None;
                s.latest = Some(raw);
                s.latest_at = t;
                finished = s.push(t, m);
            });
            if let (Some(row), Some(save)) = (finished, &self.save) {
                let _ = save.send((self.host.clone(), row));
            }
        }
        let _ = child.kill();
        let _ = child.wait();
        last_error.join().ok().flatten().unwrap_or("서버의 에이전트가 종료됐습니다.".into())
    }

    fn run(&self) {
        while !self.stop.load(Ordering::Relaxed) {
            let reason = self.collect_once();
            if self.stop.load(Ordering::Relaxed) {
                break;
            }
            eprintln!("[{}] {} 연결 끊김: {reason}", now_ms() / 1000, self.host);
            update(&self.shared, &self.host, &self.stop, |s| {
                s.connected = false;
                s.error = Some(reason);
            });
            thread::sleep(RETRY);
        }
    }
}

// ---------- 화면 제공 ----------

fn query_value<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query.split('&').filter_map(|p| p.split_once('=')).find(|(k, _)| *k == key).map(|(_, v)| v)
}

fn respond(
    state: &Shared,
    bind: &str,
    data: Option<&Path>,
    request: &str,
) -> (&'static str, &'static str, String) {
    const TEXT: &str = "text/plain; charset=utf-8";
    const JSON: &str = "application/json";
    let mut lines = request.lines();
    let mut first = lines.next().unwrap_or("").split_whitespace();
    let (method, target) = (first.next().unwrap_or(""), first.next().unwrap_or(""));
    // 다른 사이트가 도메인을 이 주소로 돌려 몰래 읽는 것(DNS 리바인딩)을 막는다.
    let host = lines
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.eq_ignore_ascii_case("host"))
        .map(|(_, v)| v.trim());
    if host != Some(bind) {
        return ("403 Forbidden", TEXT, format!("http://{bind} 로 접속하세요.\n"));
    }
    if method != "GET" {
        return ("405 Method Not Allowed", TEXT, "GET만 받습니다.\n".into());
    }
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    match path {
        "/" => ("200 OK", "text/html; charset=utf-8", PAGE.into()),
        "/api/state" => {
            let hub = lock(state);
            let servers: Vec<Value> =
                hub.servers.iter().map(|(h, s)| Hub::server_json(h, &s.state)).collect();
            let body = json!({ "layout": hub.layout_json(), "servers": servers });
            ("200 OK", JSON, body.to_string())
        }
        "/api/stream" => ("200 OK", EVENT_STREAM, String::new()),
        "/api/history" => {
            let hub = lock(state);
            let Some(server) = query_value(query, "host").and_then(|h| hub.servers.get(h)) else {
                return ("404 Not Found", TEXT, "설정에 없는 서버입니다.\n".into());
            };
            let range = query_value(query, "range").unwrap_or("1h");
            if let Some(rows) = server.state.history(range, now_ms()) {
                return ("200 OK", JSON, rows_json(&rows));
            }
            drop(hub); // 파일을 읽는 동안 수집을 막지 않는다.
            let (days, bucket) = match range {
                "7d" => (7, 10 * MINUTE),
                "30d" => (30, HOUR),
                _ => return ("400 Bad Request", TEXT, "range는 5m, 1h, 24h, 7d, 30d 중 하나입니다.\n".into()),
            };
            let host = query_value(query, "host").unwrap_or("");
            let rows = data.map_or(vec![], |d| store::load(d, host, now_ms() - days * 24 * HOUR, now_ms()));
            ("200 OK", JSON, rows_json(&store::average(&rows, bucket)))
        }
        _ => ("404 Not Found", TEXT, "없는 주소입니다.\n".into()),
    }
}

/// 새 표본이 들어오는 즉시 밀어 준다(SSE). 브라우저가 떠나면 쓰기 오류로 끝난다.
fn push_events(stream: &mut TcpStream, state: &Shared) -> std::io::Result<()> {
    /// 어떻게 끝나든 보는 사람 수를 되돌린다.
    struct Viewer<'a>(&'a Shared);
    impl Drop for Viewer<'_> {
        fn drop(&mut self) {
            let mut hub = lock(self.0);
            let left = hub.viewers - 1;
            hub.change_viewers(left);
        }
    }
    {
        let mut hub = lock(state);
        let viewers = hub.viewers + 1;
        hub.change_viewers(viewers);
    }
    let _viewer = Viewer(state);
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: {EVENT_STREAM}\r\nCache-Control: no-store\r\n\
         X-Content-Type-Options: nosniff\r\nConnection: close\r\n\r\nretry: 2000\n\n"
    )?;
    let mut seen = 0;
    loop {
        let events = {
            let (hub, _) = state
                .1
                .wait_timeout_while(lock(state), HEARTBEAT, |h| h.version == seen)
                .unwrap_or_else(|e| e.into_inner());
            let events = hub.events_since(seen);
            seen = hub.version;
            events
        };
        stream.write_all(if events.is_empty() { b":\n\n" } else { events.as_bytes() })?;
    }
}

fn serve(
    mut stream: TcpStream,
    state: &Shared,
    bind: &str,
    data: Option<&Path>,
) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    let mut request = Vec::new();
    let mut buf = [0u8; 2048];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut buf)?;
        if n == 0 || request.len() > 16_384 {
            return Ok(());
        }
        request.extend_from_slice(&buf[..n]);
    }
    let (status, kind, body) = respond(state, bind, data, &String::from_utf8_lossy(&request));
    if kind == EVENT_STREAM {
        return push_events(&mut stream, state);
    }
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nCache-Control: no-store\r\n\
         X-Content-Type-Options: nosniff\r\nContent-Security-Policy: default-src 'none'; \
         style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src data:\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    )
}

fn arg(name: &str) -> Option<String> {
    let mut args = std::env::args().skip_while(|a| a != name);
    args.next().and_then(|_| args.next())
}

fn main() {
    let (Some(bind), Some(config)) = (arg("--bind"), arg("--config")) else {
        eprintln!("사용법: omm-panel --bind 192.168.1.8:8900 --config servers.json [--data <기록 폴더>] [--agent <원격 경로>]");
        std::process::exit(2);
    };
    let agent = arg("--agent").unwrap_or("~/.local/bin/omm-agent".into());

    let data = arg("--data").map(PathBuf::from);

    // 맥이 켜진 직후에는 랜 주소가 아직 없을 수 있어 생길 때까지 기다린다.
    let listener = loop {
        match TcpListener::bind(&bind) {
            Ok(l) => break l,
            Err(e) => {
                eprintln!("{bind} 을(를) 열지 못해 다시 시도합니다: {e}");
                thread::sleep(RETRY);
            }
        }
    };
    println!("http://{bind} 에서 {config}의 서버들을 보여 줍니다.");

    let state = Shared::default();
    thread::spawn({
        let (state, data) = (state.clone(), data.clone());
        move || watch_config(state, config, agent.into(), data)
    });

    let bind: Arc<str> = bind.into();
    let active = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        let Ok(stream) = stream else {
            thread::sleep(Duration::from_millis(100));
            continue;
        };
        if active.fetch_add(1, Ordering::Relaxed) >= MAX_CONNECTIONS {
            active.fetch_sub(1, Ordering::Relaxed);
            continue;
        }
        let (state, bind, data, active) = (state.clone(), bind.clone(), data.clone(), active.clone());
        thread::spawn(move || {
            let _ = serve(stream, &state, &bind, data.as_deref());
            active.fetch_sub(1, Ordering::Relaxed);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_one_hour_fine_and_minute_averages() {
        let mut s = State::default();
        let start = 1_700_000_040_000 / MINUTE * MINUTE;
        for i in 0..3600u64 {
            s.push(start + i * 2000, [(i % 30) as f64; 6]);
        }
        let now = start + 3599 * 2000;
        assert_eq!(s.fine.len(), 1801);
        let day = s.history("24h", now).unwrap();
        assert_eq!(day.len(), 120);
        assert_eq!(day[0].1[0], 14.5);
        assert_eq!(s.history("5m", now).unwrap().len(), 151);
        assert!(s.history("7d", now).is_none());
    }

    #[test]
    fn restored_rows_fill_time_before_start() {
        let mut s = State::default();
        let start = 1_700_000_040_000 / MINUTE * MINUTE;
        s.push(start + 5_000, [9.0; 6]);
        s.push(start + 65_000, [9.0; 6]);
        s.restore((0..4).map(|i| (start - 2 * MINUTE + i * MINUTE, [1.0; 6])).collect());
        let hour = s.history("1h", start + 65_000).unwrap();
        // 저장분 2개 + 켜진 첫 1분 평균 + 받은 값 2개. 겹치는 저장분은 버린다.
        assert_eq!(hour.iter().map(|r| r.1[0]).collect::<Vec<_>>(), [1.0, 1.0, 9.0, 9.0, 9.0]);
        assert!(hour.is_sorted_by_key(|r| r.0));
    }

    #[test]
    fn config_groups_servers_and_rejects_mistakes() {
        let ok = r#"{"workspaces":[{"name":"운영","servers":[{"host":"a","name":"웹"},{"host":"u@b"}]},{"name":"빈칸"}]}"#;
        let w = parse_config(ok).unwrap();
        assert_eq!(w[0].servers, [("a".into(), Some("웹".into())), ("u@b".into(), None)]);
        assert!(w[1].servers.is_empty());
        let bad = |servers: &str| {
            parse_config(&format!(r#"{{"workspaces":[{{"name":"x","servers":[{servers}]}}]}}"#)).is_err()
        };
        assert!(bad(r#"{"host":"-oProxyCommand=x"}"#));
        assert!(bad(r#"{"host":"a b"}"#));
        assert!(bad(r#"{"host":"a"},{"host":"a"}"#));
        assert!(parse_config("{").is_err());
    }

    fn servers(hosts: &[&str]) -> Result<Vec<Workspace>, String> {
        let servers = hosts.iter().map(|h| (h.to_string(), None)).collect();
        Ok(vec![Workspace { name: "기본".into(), servers }])
    }

    #[test]
    fn config_change_keeps_running_servers() {
        let s = Shared::default();
        let first = apply_config(&s, servers(&["a", "b"]));
        assert_eq!(first.len(), 2);
        let stop_of = |h: &str| first.iter().find(|x| x.0 == h).unwrap().1.clone();
        update(&s, "a", &stop_of("a"), |st| {
            st.push(now_ms(), [1.0; 6]);
        });

        let added = apply_config(&s, servers(&["a", "c"]));
        assert_eq!(added.iter().map(|x| x.0.as_str()).collect::<Vec<_>>(), ["c"]);
        assert!(stop_of("b").load(Ordering::Relaxed) && !stop_of("a").load(Ordering::Relaxed));
        assert_eq!(lock(&s).servers["a"].state.fine.len(), 1);

        assert!(apply_config(&s, Err("오타".into())).is_empty());
        assert_eq!(lock(&s).servers.len(), 2);
        assert_eq!(lock(&s).layout_json()["error"], "오타");
    }

    #[test]
    fn events_carry_only_what_changed() {
        let s = Shared::default();
        let added = apply_config(&s, servers(&["a", "b"]));
        let all = lock(&s).events_since(0);
        assert_eq!((all.matches("event: layout").count(), all.matches("data: ").count()), (1, 3));
        let seen = lock(&s).version;
        assert!(lock(&s).events_since(seen).is_empty());
        let (host, stop) = &added[0];
        update(&s, host, stop, |st| st.connected = true);
        let next = lock(&s).events_since(seen);
        assert_eq!((next.matches("event: layout").count(), next.matches("data: ").count()), (0, 1));
    }

    #[test]
    fn rejects_foreign_host_and_writes() {
        let s = Shared::default();
        let get = |r: &str| respond(&s, "192.168.1.8:8900", None, r).0;
        assert_eq!(get("GET / HTTP/1.1\r\nHost: 192.168.1.8:8900\r\n\r\n"), "200 OK");
        assert_eq!(get("GET / HTTP/1.1\r\nHost: evil.example\r\n\r\n"), "403 Forbidden");
        assert_eq!(get("POST / HTTP/1.1\r\nhost: 192.168.1.8:8900\r\n\r\n"), "405 Method Not Allowed");
        assert_eq!(get("GET /x HTTP/1.1\r\nHost: 192.168.1.8:8900\r\n\r\n"), "404 Not Found");
        apply_config(&s, servers(&["u@b"]));
        let history = |q: &str| get(&format!("GET /api/history?{q} HTTP/1.1\r\nHost: 192.168.1.8:8900\r\n\r\n"));
        assert_eq!(history("host=u@b&range=5m"), "200 OK");
        assert_eq!(history("host=u@b&range=9y"), "400 Bad Request");
        assert_eq!(history("host=u@b&range=30d"), "200 OK");
        assert_eq!(history("host=none&range=5m"), "404 Not Found");
    }

    #[test]
    fn memory_percent_uses_available() {
        let v = json!({"cpu":{"pct":1.0},"mem":{"total":200,"avail":50},
                       "net":{"rx":1,"tx":2},"io":{"read":3,"write":4}});
        assert_eq!(metrics(&v).unwrap(), [1.0, 75.0, 1.0, 2.0, 3.0, 4.0]);
        assert!(metrics(&json!({})).is_none());
    }
}
