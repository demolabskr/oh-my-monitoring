//! 누가 화면을 보는 동안에만 서버마다 SSH로 접속해 밀린 기록과 실시간 값을 받아 보여 준다.
//! 아무도 보지 않으면 연결을 끊는다. 그동안의 기록은 서버의 에이전트가 남긴다.
//! 설정 파일이 바뀌면 다시 켜지 않아도 서버와 워크스페이스 구성이 따라 바뀐다.
mod store;

use omm_record::{now_ms, Metrics, Row, DAY, KEEP_DAYS, MINUTE};
use serde_json::{json, value::RawValue, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::Duration;
use store::Batch;

const PAGE: &str = include_str!("index.html");
const HOUR: u64 = 3_600_000;
const RETRY: Duration = Duration::from_secs(5);
/// 외장 디스크를 이만큼만 기다린다. 막혀 있어도 실시간 값은 보여야 한다.
const DISK_WAIT: Duration = Duration::from_secs(4);
const CONFIG_CHECK: Duration = Duration::from_secs(2);
/// 새 값이 없어도 이 간격으로 빈 줄을 보내, 떠난 브라우저의 접속이 정리되게 한다.
const HEARTBEAT: Duration = Duration::from_secs(5);
const EVENT_STREAM: &str = "text/event-stream";
const MAX_CONNECTIONS: usize = 64;
const MAX_REQUEST: usize = 65_536;

#[derive(Default)]
struct State {
    /// 마지막으로 바뀐 때의 Hub::version
    version: u64,
    connected: bool,
    error: Option<String>,
    latest: Option<Box<RawValue>>,
    latest_at: u64,
    /// 밀린 기록을 다 받은 때. 바뀌면 화면이 그래프를 다시 받는다.
    synced: u64,
    /// 최근 1시간 가운데 화면을 보는 동안 받은 값 그대로
    fine: VecDeque<Row>,
    /// 최근 24시간, 서버가 남긴 1분 평균
    coarse: VecDeque<Row>,
    /// 가지고 있는 마지막 기록. 다음 접속 때 이 뒤의 것만 받는다.
    last_row: u64,
    /// 저장해 둔 기록을 다 읽었는지
    restored: bool,
}

impl State {
    fn push(&mut self, t: u64, m: Metrics) {
        self.fine.push_back((t, m));
        trim(&mut self.fine, t.saturating_sub(HOUR));
    }

    /// 서버가 보낸 기록을 붙이고, 이미 있던 것을 뺀 나머지를 돌려준다.
    fn ingest(&mut self, rows: Vec<Row>) -> Vec<Row> {
        let mut fresh = rows;
        fresh.retain(|r| {
            let new = r.0 > self.last_row;
            self.last_row = self.last_row.max(r.0);
            new
        });
        self.coarse.extend(&fresh);
        trim(&mut self.coarse, self.last_row.saturating_sub(DAY));
        fresh
    }

    /// 패널을 켜기 전에 저장해 둔 기록을 앞에 붙인다.
    fn restore(&mut self, saved: Vec<Row>) {
        self.last_row = self.last_row.max(saved.last().map_or(0, |r| r.0));
        let first = self.coarse.front().map_or(u64::MAX, |r| r.0);
        for row in saved.into_iter().rev().filter(|r| r.0 < first) {
            self.coarse.push_front(row);
        }
        trim(&mut self.coarse, self.last_row.saturating_sub(DAY));
        self.restored = true;
    }

    fn history(&self, range: &str, now: u64) -> Option<Vec<Row>> {
        let recent = |ms: u64| {
            let from = now.saturating_sub(ms);
            // 화면을 보지 않아 받은 값이 없는 때는 1분 평균으로 채운다.
            let covered = |t: u64| self.fine.iter().any(|p| p.0.abs_diff(t) < MINUTE / 2);
            let mut rows: Vec<Row> = self.coarse.iter().filter(|r| r.0 >= from && !covered(r.0)).copied().collect();
            rows.extend(self.fine.iter().filter(|p| p.0 >= from));
            rows.sort_by_key(|r| r.0);
            rows
        };
        Some(match range {
            "5m" => recent(5 * MINUTE),
            "1h" => recent(HOUR),
            "24h" => self.coarse.iter().filter(|r| r.0 >= now.saturating_sub(DAY)).copied().collect(),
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

fn trim(q: &mut VecDeque<Row>, oldest: u64) {
    while q.front().is_some_and(|p| p.0 < oldest) {
        q.pop_front();
    }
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

/// 에이전트가 보낸 `{"rows": [[시각, [값 6개]], …]}`
fn sent_rows(v: &Value) -> Option<Vec<Row>> {
    let row = |r: &Value| {
        let mut m = [0.0; 6];
        for (i, x) in m.iter_mut().enumerate() {
            *x = r[1][i].as_f64()?;
        }
        Some((r[0].as_u64()?, m))
    };
    Some(v["rows"].as_array()?.iter().filter_map(row).collect())
}

// ---------- 설정 ----------

#[derive(Debug, PartialEq)]
struct Workspace {
    name: String,
    /// (SSH 호스트, 화면에 쓸 이름)
    servers: Vec<(String, Option<String>)>,
}

/// 패널이 도는 이 맥 자신. SSH를 거치지 않고 에이전트를 바로 실행한다.
const THIS_MAC: &str = "localhost";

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

/// 화면에서 고친 배치를 설정에 적용한 새 글을 만든다. 자리만 바꿀 수 있고 서버를 더하거나 뺄 수는 없다.
/// 화면에는 로그인이 없으므로, 접속할 SSH 대상을 여기서 바꿀 수 있으면 안 된다.
fn rearrange(config: &str, wanted: &str) -> Result<String, (&'static str, String)> {
    let bad = |e: &str| ("400 Bad Request", e.to_string());
    let changed = || ("409 Conflict", "그사이 서버 구성이 바뀌었습니다. 창을 닫고 다시 열어 주세요.".to_string());
    parse_config(config).map_err(|e| ("409 Conflict", format!("servers.json을 먼저 고쳐야 합니다. {e}")))?;
    let mut config: Value = serde_json::from_str(config).map_err(|_| changed())?;
    let wanted: Value = serde_json::from_str(wanted).map_err(|_| bad("JSON 형식이 아닙니다."))?;
    let wanted = wanted["workspaces"].as_array().ok_or_else(|| bad("workspaces 목록이 없습니다."))?;

    // 이름이나 직접 적어 둔 다른 항목이 사라지지 않게 원래 값을 그대로 옮긴다.
    let (mut spaces, mut servers) = (HashMap::new(), HashMap::new());
    for mut w in config["workspaces"].as_array_mut().map(std::mem::take).unwrap_or_default() {
        for s in w["servers"].as_array_mut().map(std::mem::take).unwrap_or_default() {
            servers.insert(s["host"].as_str().unwrap_or("").to_string(), s);
        }
        spaces.insert(w["name"].as_str().unwrap_or("").to_string(), w);
    }
    let mut result = vec![];
    for w in wanted {
        let name = w["name"].as_str().unwrap_or("").trim();
        if name.is_empty() || name.chars().count() > 40 || name.chars().any(char::is_control) {
            return Err(bad("워크스페이스 이름은 1~40자로 써 주세요."));
        }
        let hosts = w["hosts"].as_array().ok_or_else(|| bad("hosts 목록이 없습니다."))?;
        let list = hosts.iter().map(|h| h.as_str().and_then(|h| servers.remove(h)).ok_or_else(changed));
        let list = list.collect::<Result<Vec<_>, _>>()?;
        if !list.is_empty() {
            // from은 이름을 바꾸기 전의 이름이다.
            let mut space = spaces.remove(w["from"].as_str().unwrap_or(name)).unwrap_or_else(|| json!({}));
            space["name"] = name.into();
            space["servers"] = list.into();
            result.push(space);
        }
    }
    if !servers.is_empty() {
        return Err(changed());
    }
    config["workspaces"] = result.into();
    let text = format!("{config:#}\n");
    parse_config(&text).map_err(|e| bad(&e))?;
    Ok(text)
}

fn save_layout(path: &str, wanted: &str) -> Result<(), (&'static str, String)> {
    static SAVING: Mutex<()> = Mutex::new(());
    let _one_at_a_time = SAVING.lock().unwrap_or_else(|e| e.into_inner());
    let failed = |e: std::io::Error| ("500 Internal Server Error", format!("servers.json을 고치지 못했습니다: {e}"));
    let text = rearrange(&std::fs::read_to_string(path).map_err(failed)?, wanted)?;
    // 쓰다가 멈춰도 설정이 반쪽만 남지 않게 새 파일로 쓴 뒤 바꿔 넣는다.
    let new = format!("{path}.web");
    std::fs::write(&new, text).and_then(|_| std::fs::rename(&new, path)).map_err(failed)
}

// ---------- 공유 상태 ----------

struct Server {
    state: State,
    stop: Arc<AtomicBool>,
    /// 연결된 에이전트의 표준 입력. 버리면 에이전트가 끝나고 연결도 끊긴다.
    link: Option<ChildStdin>,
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
    /// 마지막 사람이 떠나면 모든 서버와의 연결을 놓는다.
    fn change_viewers(&mut self, viewers: usize) {
        self.viewers = viewers;
        if viewers == 0 {
            for server in self.servers.values_mut() {
                server.link = None;
                server.state.connected = false;
                server.state.error = None;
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
            "synced": s.synced,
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
                    hub.servers.insert(host.clone(), Server { state, stop: stop.clone(), link: None });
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
                        let rows = store::load(&dir, &host, KEEP_DAYS);
                        update(&shared, &host, &stop, |s| s.restore(rows));
                    });
                } else {
                    update(&shared, &host, &stop, |s| s.restored = true);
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
    save: Option<mpsc::Sender<Batch>>,
}

impl Collector {
    /// since 뒤의 기록과 실시간 값을 연결이 끝날 때까지 받는다. 끝난 이유를 돌려준다.
    fn collect_once(&self, since: u64) -> String {
        let run = format!("exec {} stream {since}", self.agent);
        let mut command;
        if self.host == THIS_MAC {
            command = Command::new("/bin/sh");
            command.args(["-c", &run]);
        } else {
            command = Command::new("/usr/bin/ssh");
            command
                .args(["-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10"])
                .args(["-o", "ServerAliveInterval=10", "-o", "ServerAliveCountMax=2"])
                // 매번 거의 같은 글자가 오므로 압축하면 전송량이 10분의 1로 준다.
                .args(["-o", "Compression=yes"])
                .args(["--", &self.host, &run]);
        }
        let child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn();
        let mut child = match child {
            Ok(c) => c,
            Err(e) => return format!("에이전트에 접속하는 명령을 실행하지 못했습니다: {e}"),
        };
        let stderr = child.stderr.take().expect("stderr는 파이프로 열었다");
        let last_error = thread::spawn(move || {
            BufReader::new(stderr).lines().map_while(Result::ok).filter(|l| !l.trim().is_empty()).last()
        });

        let link = child.stdin.take();
        {
            let mut hub = lock(&self.shared);
            // 접속하는 사이 모두 떠났으면 link를 여기서 버려 바로 끝낸다.
            if hub.viewers > 0 && !self.stop.load(Ordering::Relaxed) {
                if let Some(server) = hub.servers.get_mut(&self.host) {
                    server.link = link;
                }
            }
        }

        let stdout = child.stdout.take().expect("stdout은 파이프로 열었다");
        let mut synced = false;
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if self.stop.load(Ordering::Relaxed) {
                break;
            }
            let Ok(value) = serde_json::from_str::<Value>(&line) else { continue };
            if let Some(rows) = sent_rows(&value) {
                self.keep(rows, !synced);
                continue;
            }
            let (Some(m), Ok(raw)) = (metrics(&value), RawValue::from_string(line)) else { continue };
            let t = now_ms();
            update(&self.shared, &self.host, &self.stop, |s| {
                s.connected = true;
                s.error = None;
                s.latest = Some(raw);
                s.latest_at = t;
                s.push(t, m);
                if !synced {
                    s.synced = t; // 에이전트는 밀린 기록을 먼저 보내므로 첫 표본이 오면 다 받은 것이다.
                }
            });
            synced = true;
        }
        let _ = child.kill();
        let _ = child.wait();
        last_error.join().ok().flatten().unwrap_or("서버의 에이전트가 종료됐습니다.".into())
    }

    /// 받은 기록을 메모리와 외장에 둔다. wait이면 다 써서 화면이 읽을 수 있을 때까지 잠깐 기다린다.
    fn keep(&self, rows: Vec<Row>, wait: bool) {
        let mut fresh = vec![];
        update(&self.shared, &self.host, &self.stop, |s| fresh = s.ingest(rows));
        let Some(save) = self.save.as_ref().filter(|_| !fresh.is_empty()) else { return };
        let (tx, rx) = mpsc::channel();
        let batch = Batch { host: self.host.clone(), rows: fresh, done: wait.then_some(tx) };
        if save.send(batch).is_ok() && wait {
            let _ = rx.recv_timeout(DISK_WAIT);
        }
    }

    fn run(&self) {
        let stopped = || self.stop.load(Ordering::Relaxed);
        let restoring = |h: &mut Hub| !stopped() && h.servers.get(&self.host).is_some_and(|s| !s.state.restored);
        drop(self.shared.1.wait_timeout_while(lock(&self.shared), DISK_WAIT, restoring));
        loop {
            // 누가 화면을 열 때까지 접속하지 않는다.
            let hub = self.shared.1.wait_while(lock(&self.shared), |h| h.viewers == 0 && !stopped());
            let hub = hub.unwrap_or_else(|e| e.into_inner());
            let since = hub.servers.get(&self.host).map_or(0, |s| s.state.last_row);
            drop(hub);
            if stopped() {
                return;
            }
            let reason = self.collect_once(since);
            let mut hub = lock(&self.shared);
            if stopped() {
                return;
            }
            // 우리가 놓은 연결이면 link가 이미 비어 있다.
            let broken = hub.servers.get_mut(&self.host).is_some_and(|s| s.link.take().is_some());
            drop(hub);
            if broken {
                eprintln!("[{}] {} 연결 끊김: {reason}", now_ms() / 1000, self.host);
            }
            update(&self.shared, &self.host, &self.stop, |s| {
                s.connected = false;
                s.error = broken.then_some(reason);
            });
            if broken {
                thread::sleep(RETRY);
            }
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
    config: &str,
    request: &str,
) -> (&'static str, &'static str, Vec<u8>) {
    const TEXT: &str = "text/plain; charset=utf-8";
    const JSON: &str = "application/json";
    let (head, body) = request.split_once("\r\n\r\n").unwrap_or((request, ""));
    let mut lines = head.lines();
    let mut first = lines.next().unwrap_or("").split_whitespace();
    let (method, target) = (first.next().unwrap_or(""), first.next().unwrap_or(""));
    // 다른 사이트가 도메인을 이 주소로 돌려 몰래 읽는 것(DNS 리바인딩)을 막는다.
    let headers: Vec<_> = lines.filter_map(|l| l.split_once(':')).collect();
    let header = |name: &str| headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.trim());
    if header("host") != Some(bind) {
        return ("403 Forbidden", TEXT, format!("http://{bind} 로 접속하세요.\n").into());
    }
    if (method, target) == ("POST", "/api/layout") {
        // 다른 사이트가 이 화면을 보는 브라우저를 시켜 배치를 바꾸는 것(CSRF)을 막는다.
        if header("origin").and_then(|o| o.strip_prefix("http://")) != Some(bind) {
            return ("403 Forbidden", TEXT, "이 화면에서만 배치를 바꿀 수 있습니다.\n".into());
        }
        return match save_layout(config, body) {
            Ok(()) => ("200 OK", TEXT, "저장했습니다.\n".into()),
            Err((status, why)) => (status, TEXT, why.into()),
        };
    }
    if method != "GET" {
        return ("405 Method Not Allowed", TEXT, "GET만 받습니다.\n".into());
    }
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    match path {
        "/" => ("200 OK", "text/html; charset=utf-8", PAGE.into()),
        "/manifest.webmanifest" => ("200 OK", "application/manifest+json", include_bytes!("app/manifest.json").into()),
        "/favicon.svg" => ("200 OK", "image/svg+xml", include_bytes!("app/favicon.svg").into()),
        "/icon.svg" => ("200 OK", "image/svg+xml", include_bytes!("app/icon.svg").into()),
        "/icon-512.png" => ("200 OK", "image/png", include_bytes!("app/icon-512.png").into()),
        "/api/state" => {
            let hub = lock(state);
            let servers: Vec<Value> =
                hub.servers.iter().map(|(h, s)| Hub::server_json(h, &s.state)).collect();
            let body = json!({ "layout": hub.layout_json(), "servers": servers });
            ("200 OK", JSON, body.to_string().into())
        }
        "/api/stream" => ("200 OK", EVENT_STREAM, vec![]),
        "/api/history" => {
            let hub = lock(state);
            let Some(server) = query_value(query, "host").and_then(|h| hub.servers.get(h)) else {
                return ("404 Not Found", TEXT, "설정에 없는 서버입니다.\n".into());
            };
            let range = query_value(query, "range").unwrap_or("1h");
            if let Some(rows) = server.state.history(range, now_ms()) {
                return ("200 OK", JSON, rows_json(&rows).into());
            }
            drop(hub); // 파일을 읽는 동안 수집을 막지 않는다.
            let (days, bucket) = match range {
                "7d" => (7, 10 * MINUTE),
                "30d" => (30, HOUR),
                _ => return ("400 Bad Request", TEXT, "range는 5m, 1h, 24h, 7d, 30d 중 하나입니다.\n".into()),
            };
            let host = query_value(query, "host").unwrap_or("");
            let rows = data.map_or(vec![], |d| store::load(d, host, days));
            ("200 OK", JSON, rows_json(&store::average(&rows, bucket)).into())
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
    state.1.notify_all(); // 기다리던 수집 쪽이 접속을 시작한다.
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

/// 머리글과, Content-Length만큼의 본문이 모두 왔는지
fn complete(request: &[u8]) -> bool {
    let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") else { return false };
    let head = String::from_utf8_lossy(&request[..end]);
    let length = head.lines().filter_map(|l| l.split_once(':')).find(|(k, _)| k.eq_ignore_ascii_case("content-length"));
    let length = length.and_then(|(_, v)| v.trim().parse::<usize>().ok()).unwrap_or(0);
    request.len() - end - 4 >= length
}

fn serve(
    mut stream: TcpStream,
    state: &Shared,
    bind: &str,
    data: Option<&Path>,
    config: &str,
) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    let mut request = Vec::new();
    let mut buf = [0u8; 2048];
    while !complete(&request) {
        let n = stream.read(&mut buf)?;
        if n == 0 || request.len() > MAX_REQUEST {
            return Ok(());
        }
        request.extend_from_slice(&buf[..n]);
    }
    let (status, kind, body) = respond(state, bind, data, config, &String::from_utf8_lossy(&request));
    if kind == EVENT_STREAM {
        return push_events(&mut stream, state);
    }
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nCache-Control: no-store\r\n\
         X-Content-Type-Options: nosniff\r\nContent-Security-Policy: default-src 'none'; \
         style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; manifest-src 'self'\r\n\
         Connection: close\r\n\r\n",
        body.len()
    )?;
    stream.write_all(&body)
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
        let (state, data, config) = (state.clone(), data.clone(), config.clone());
        move || watch_config(state, config, agent.into(), data)
    });

    let (bind, config): (Arc<str>, Arc<str>) = (bind.into(), config.into());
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
        let config = config.clone();
        thread::spawn(move || {
            let _ = serve(stream, &state, &bind, data.as_deref(), &config);
            active.fetch_sub(1, Ordering::Relaxed);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unwatched_time_is_filled_with_minute_averages() {
        let mut s = State::default();
        let start = 1_700_000_040_000 / MINUTE * MINUTE;
        let rows = |from: u64, to: u64| (from..to).map(|i| (start + i * MINUTE, [1.0; 6])).collect::<Vec<_>>();
        s.restore(rows(0, 5));
        assert_eq!(s.last_row, start + 4 * MINUTE);
        assert_eq!(s.ingest(rows(3, 10)), rows(5, 10)); // 겹친 것은 버린다.
        // 8분 40초부터 11분까지 화면을 봤다.
        (0..=46).for_each(|i| s.push(start + 8 * MINUTE + 40_000 + i * 3_000, [9.0; 6]));
        s.ingest(rows(10, 13));
        let hour = s.history("1h", start + 13 * MINUTE).unwrap();
        assert!(hour.is_sorted_by_key(|r| r.0));
        assert_eq!(hour.iter().filter(|r| r.1[0] == 9.0).count(), 47);
        // 화면을 본 9분, 10분, 11분의 평균만 빠진다.
        assert_eq!(hour.iter().filter(|r| r.1[0] == 1.0).count(), 10);
        assert_eq!(s.history("5m", start + 13 * MINUTE).unwrap().len(), 49);
        assert_eq!(s.history("24h", start + 13 * MINUTE).unwrap().len(), 13);
        assert!(s.history("7d", start).is_none());
    }

    #[test]
    fn old_values_are_dropped() {
        let mut s = State::default();
        s.ingest((0..3000).map(|i| (i * MINUTE, [0.0; 6])).collect());
        (0..3600).for_each(|i| s.push(i * 2000, [0.0; 6]));
        assert_eq!((s.coarse.len(), s.fine.len()), (1441, 1801));
    }

    #[test]
    fn reads_rows_sent_by_agent() {
        let v = json!({"rows": [[60_000, [1.5, 2, 3, 4, 5, 6]], ["x"], [120_000, [0, 0, 0, 0, 0, 0]]]});
        assert_eq!(sent_rows(&v).unwrap(), [(60_000, [1.5, 2.0, 3.0, 4.0, 5.0, 6.0]), (120_000, [0.0; 6])]);
        assert!(sent_rows(&json!({"cpu": {}})).is_none());
    }

    #[test]
    fn last_viewer_leaving_clears_connection() {
        let s = Shared::default();
        let added = apply_config(&s, servers(&["a"]));
        update(&s, "a", &added[0].1, |st| st.connected = true);
        lock(&s).change_viewers(1);
        assert!(lock(&s).servers["a"].state.connected);
        lock(&s).change_viewers(0);
        assert!(!lock(&s).servers["a"].state.connected);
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

    #[test]
    fn web_can_only_rearrange_known_servers() {
        let file = r#"{"workspaces":[{"name":"가","메모":1,"servers":[{"host":"a","name":"웹"},{"host":"b"}]},{"name":"나","servers":[{"host":"c"}]}]}"#;
        let to = |w: &str| rearrange(file, &format!(r#"{{"workspaces":[{w}]}}"#));
        // 순서를 바꾸고, 새 워크스페이스로 분리하고, 비게 된 «나»는 없앤다.
        let text = to(r#"{"name":"가","hosts":["c","a"]},{"name":"나","hosts":[]},{"name":" 새것 ","hosts":["b"]}"#).unwrap();
        let names: Vec<_> = parse_config(&text).unwrap().into_iter().map(|w| (w.name, w.servers)).collect();
        assert_eq!(names[0], ("가".into(), vec![("c".into(), None), ("a".into(), Some("웹".into()))]));
        assert_eq!(names[1], ("새것".into(), vec![("b".into(), None)]));
        assert_eq!(names.len(), 2);
        assert!(text.contains("메모"));
        // 두 이름을 맞바꿔도 직접 적어 둔 항목은 원래 워크스페이스를 따라간다.
        let text = to(r#"{"from":"가","name":"나","hosts":["a","b"]},{"from":"나","name":"가","hosts":["c"]}"#).unwrap();
        let v: Value = serde_json::from_str(&text).unwrap();
        assert_eq!((&v["workspaces"][0]["name"], &v["workspaces"][0]["메모"]), (&json!("나"), &json!(1)));
        assert_eq!((&v["workspaces"][1]["name"], &v["workspaces"][1]["메모"]), (&json!("가"), &Value::Null));

        let status = |w: &str| to(w).unwrap_err().0;
        assert_eq!(status(r#"{"name":"가","hosts":["a","b","c","evil"]}"#), "409 Conflict");
        assert_eq!(status(r#"{"name":"가","hosts":["a","b"]}"#), "409 Conflict");
        assert_eq!(status(r#"{"name":"가","hosts":["a","b","c","a"]}"#), "409 Conflict");
        assert_eq!(status(r#"{"name":" ","hosts":["a","b","c"]}"#), "400 Bad Request");
        assert_eq!(status(r#"{"name":"다","hosts":["a","b"]},{"name":"다","hosts":["c"]}"#), "400 Bad Request");
        assert_eq!(rearrange("{", "{}").unwrap_err().0, "409 Conflict");
    }

    #[test]
    fn waits_for_the_whole_body() {
        assert!(!complete(b"GET / HTTP/1.1\r\nHost: a\r\n"));
        assert!(complete(b"GET / HTTP/1.1\r\nHost: a\r\n\r\n"));
        assert!(!complete(b"POST / HTTP/1.1\r\ncontent-length: 4\r\n\r\nabc"));
        assert!(complete(b"POST / HTTP/1.1\r\nContent-Length: 4\r\n\r\nabcd"));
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
        let get = |r: &str| respond(&s, "192.168.1.8:8900", None, "/없는/servers.json", r).0;
        assert_eq!(get("GET / HTTP/1.1\r\nHost: 192.168.1.8:8900\r\n\r\n"), "200 OK");
        assert_eq!(get("GET / HTTP/1.1\r\nHost: evil.example\r\n\r\n"), "403 Forbidden");
        assert_eq!(get("POST / HTTP/1.1\r\nhost: 192.168.1.8:8900\r\n\r\n"), "405 Method Not Allowed");
        assert_eq!(get("GET /icon-512.png HTTP/1.1\r\nHost: 192.168.1.8:8900\r\n\r\n"), "200 OK");
        assert_eq!(get("GET /x HTTP/1.1\r\nHost: 192.168.1.8:8900\r\n\r\n"), "404 Not Found");
        let save = |origin: &str| get(&format!("POST /api/layout HTTP/1.1\r\nHost: 192.168.1.8:8900\r\n{origin}\r\n{{}}"));
        assert_eq!(save(""), "403 Forbidden");
        assert_eq!(save("Origin: http://evil.example\r\n"), "403 Forbidden");
        assert_eq!(save("Origin: http://192.168.1.8:8900\r\n"), "500 Internal Server Error"); // 통과했지만 파일이 없다.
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
