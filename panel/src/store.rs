//! 서버에서 받아 온 기록을 외장 저장소의 <폴더>/<서버>/에 남긴다.
use omm_record::{append, now_ms, prune, Row, DAY, KEEP_DAYS};
use std::collections::VecDeque;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, Sender};

/// 외장이 빠져 있는 동안 메모리에 들고 있을 최대 줄 수(서버 한 대의 30일치보다 조금 많다)
const MAX_PENDING: usize = 50_000;

/// 저장할 기록. done은 다 쓰면 버려져서, 기다리는 쪽이 끝난 것을 안다.
pub struct Batch {
    pub host: String,
    pub rows: Vec<Row>,
    pub done: Option<Sender<()>>,
}

fn server_dir(root: &Path, host: &str) -> PathBuf {
    root.join(host.replace(['/', ':'], "_"))
}

fn save(root: &Path, batch: &Batch) -> io::Result<()> {
    let dir = server_dir(root, &batch.host);
    // 상위 폴더는 만들지 않는다. 외장이 빠졌을 때 내장에 가짜 폴더가 생기지 않게 하기 위해서다.
    if !dir.is_dir() {
        fs::create_dir(&dir)?;
    }
    append(&dir, &batch.rows)
}

pub fn load(root: &Path, host: &str, days: u64) -> Vec<Row> {
    let now = now_ms();
    omm_record::load(&server_dir(root, host), now - days.min(KEEP_DAYS) * DAY, now)
}

/// 화면에서 뺀 서버의 기록도 기간이 지나면 지우고, 빈 폴더가 되면 폴더도 지운다.
fn prune_all(root: &Path, now: u64) {
    for server in fs::read_dir(root).into_iter().flatten().flatten() {
        // 링크된 폴더는 건드리지 않는다.
        if server.file_type().is_ok_and(|t| t.is_dir()) && prune(&server.path(), now) {
            let _ = fs::remove_dir(server.path()); // 비어 있을 때만 지워진다.
        }
    }
}

/// 긴 기간은 구간 평균으로 줄여 그린다.
pub fn average(rows: &[Row], bucket: u64) -> Vec<Row> {
    rows.chunk_by(|a, b| a.0 / bucket == b.0 / bucket)
        .map(|part| {
            let mut sum = [0.0; 6];
            part.iter().for_each(|r| sum.iter_mut().zip(r.1).for_each(|(s, v)| *s += v));
            (part[0].0 / bucket * bucket, sum.map(|s| s / part.len() as f64))
        })
        .collect()
}

/// 들어오는 기록을 차례로 쓴다. 외장이 없으면 들고 있다가 다음 기록이 올 때 함께 쓴다.
pub fn write_forever(root: PathBuf, incoming: Receiver<Batch>) {
    let mut pending: VecDeque<Batch> = VecDeque::new();
    let mut failing = false;
    let mut pruned_day = 0;
    for batch in incoming {
        pending.push_back(batch);
        let today = now_ms() / DAY;
        if pruned_day != today && root.is_dir() {
            prune_all(&root, now_ms());
            pruned_day = today;
        }
        while let Some(batch) = pending.front_mut() {
            match save(&root, batch) {
                Ok(()) => {
                    pending.pop_front();
                    if std::mem::take(&mut failing) {
                        eprintln!("기록 저장을 다시 시작했습니다: {}", root.display());
                    }
                }
                Err(e) => {
                    batch.done = None;
                    if !std::mem::replace(&mut failing, true) {
                        eprintln!("기록을 저장하지 못해 메모리에 두고 다시 시도합니다: {}: {e}", root.display());
                    }
                    break;
                }
            }
        }
        while pending.iter().map(|b| b.rows.len()).sum::<usize>() > MAX_PENDING {
            pending.pop_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prune_removes_only_expired_records() {
        let root = std::env::temp_dir().join(format!("omm-prune-{}", std::process::id()));
        for d in ["live", "gone"] {
            fs::create_dir_all(root.join(d)).unwrap();
        }
        // 2026-12-23 기준으로 30일 전은 2026-11-23이다.
        let files = ["live/2026-11-22.csv", "live/2026-11-23.csv", "live/2026-12-23.csv",
                     "live/memo.csv", "live/2020-01-01.txt", "gone/2025-01-01.csv", "2020-01-01.csv"];
        files.iter().for_each(|f| fs::write(root.join(f), "x").unwrap());
        prune_all(&root, 20_810 * DAY + 5);
        let left: Vec<bool> = files.iter().map(|f| root.join(f).exists()).collect();
        let gone_dir = root.join("gone").exists();
        fs::remove_dir_all(&root).unwrap();
        assert_eq!(left, [false, true, true, true, true, false, true]);
        assert!(!gone_dir);
    }

    #[test]
    fn saves_per_server_but_never_creates_the_root() {
        let root = std::env::temp_dir().join(format!("omm-store-{}", std::process::id()));
        let t = now_ms() / DAY * DAY;
        let rows = vec![(t - DAY, [1.0; 6]), (t - DAY + 60_000, [2.0; 6])];
        let batch = Batch { host: "ssh://u@a:22".into(), rows, done: None };
        assert!(save(&root, &batch).is_err());
        fs::create_dir(&root).unwrap();
        save(&root, &batch).unwrap();
        let (name, back) = (root.join("ssh___u@a_22").is_dir(), load(&root, "ssh://u@a:22", 7));
        fs::remove_dir_all(&root).unwrap();
        assert!(name);
        assert_eq!(back, batch.rows);
        assert_eq!(average(&back, DAY), [(t - DAY, [1.5; 6])]);
    }
}
