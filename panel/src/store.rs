//! 1분 평균을 외장 저장소에 남긴다. <폴더>/<서버>/<날짜>.csv, 날짜는 UTC 기준.
//! 한 줄은 시각(초), CPU %, 메모리 %, 수신, 송신, 읽기, 쓰기(초당 바이트)다.
use crate::Metrics;
use std::collections::VecDeque;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::Receiver;

pub type Row = (u64, Metrics);
const DAY: u64 = 86_400_000;
/// 이보다 오래된 날짜의 파일은 지운다.
const KEEP_DAYS: u64 = 30;
/// 외장이 빠져 있는 동안 메모리에 들고 있을 최대 줄 수(서버 한 대로 약 일주일)
const MAX_PENDING: usize = 10_000;

/// 1970년부터 센 날수를 연-월-일로 바꾼다(그레고리력).
fn date(days: u64) -> String {
    let z = days + 719_468;
    let (era, doe) = (z / 146_097, z % 146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    format!("{year:04}-{month:02}-{:02}", doy - (153 * mp + 2) / 5 + 1)
}

fn server_dir(root: &Path, host: &str) -> PathBuf {
    root.join(host.replace(['/', ':'], "_"))
}

fn append(root: &Path, host: &str, (t, m): &Row) -> io::Result<()> {
    let dir = server_dir(root, host);
    // 상위 폴더는 만들지 않는다. 외장이 빠졌을 때 내장에 가짜 폴더가 생기지 않게 하기 위해서다.
    if !dir.is_dir() {
        fs::create_dir(&dir)?;
    }
    let line = format!(
        "{},{:.1},{:.1},{:.0},{:.0},{:.0},{:.0}\n",
        t / 1000, m[0], m[1], m[2], m[3], m[4], m[5]
    );
    let path = dir.join(date(t / DAY) + ".csv");
    fs::OpenOptions::new().create(true).append(true).open(path)?.write_all(line.as_bytes())
}

/// 보관 기간이 지난 `연-월-일.csv`만 지운다. 이름이 다른 파일과 링크된 폴더는 건드리지 않는다.
/// 화면에서 뺀 서버의 기록도 기간이 지나면 지워지고, 빈 폴더가 되면 폴더도 지운다.
fn prune(root: &Path, now: u64) {
    let oldest = date(now / DAY - KEEP_DAYS) + ".csv";
    let is_record = |name: &str| {
        name.len() == oldest.len()
            && name.bytes().zip(oldest.bytes()).all(|(a, b)| {
                if b.is_ascii_digit() { a.is_ascii_digit() } else { a == b }
            })
    };
    for server in fs::read_dir(root).into_iter().flatten().flatten() {
        if !server.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        let mut removed = false;
        for file in fs::read_dir(server.path()).into_iter().flatten().flatten() {
            let name = file.file_name();
            // 연-월-일은 글자 순서가 곧 날짜 순서다.
            if name.to_str().is_some_and(|n| is_record(n) && n < oldest.as_str()) {
                removed |= fs::remove_file(file.path()).is_ok();
            }
        }
        if removed {
            let _ = fs::remove_dir(server.path()); // 비어 있을 때만 지워진다.
        }
    }
}

fn parse(line: &str) -> Option<Row> {
    let mut f = line.split(',').map(|x| x.parse::<f64>().ok());
    let t = f.next()?? as u64 * 1000;
    let mut m = [0.0; 6];
    for v in &mut m {
        *v = f.next()??;
    }
    Some((t, m))
}

/// from부터 to까지의 기록. 없는 날과 깨진 줄은 건너뛴다.
pub fn load(root: &Path, host: &str, from: u64, to: u64) -> Vec<Row> {
    let dir = server_dir(root, host);
    (from / DAY..=to / DAY)
        .filter_map(|d| fs::read_to_string(dir.join(date(d) + ".csv")).ok())
        .flat_map(|text| text.lines().filter_map(parse).collect::<Vec<_>>())
        .filter(|r| r.0 >= from && r.0 <= to)
        .collect()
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
pub fn write_forever(root: PathBuf, incoming: Receiver<(String, Row)>) {
    let mut pending: VecDeque<(String, Row)> = VecDeque::new();
    let mut failing = false;
    let mut pruned_day = 0;
    for item in incoming {
        pending.push_back(item);
        let now = crate::now_ms();
        if pruned_day != now / DAY && root.is_dir() {
            prune(&root, now);
            pruned_day = now / DAY;
        }
        while let Some((host, row)) = pending.front() {
            match append(&root, host, row) {
                Ok(()) => {
                    pending.pop_front();
                    if std::mem::take(&mut failing) {
                        eprintln!("기록 저장을 다시 시작했습니다: {}", root.display());
                    }
                }
                Err(e) => {
                    if !std::mem::replace(&mut failing, true) {
                        eprintln!("기록을 저장하지 못해 메모리에 두고 다시 시도합니다: {}: {e}", root.display());
                    }
                    break;
                }
            }
        }
        while pending.len() > MAX_PENDING {
            pending.pop_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_match_calendar() {
        assert_eq!(date(0), "1970-01-01");
        assert_eq!(date(19_782), "2024-02-29");
        assert_eq!(date(20_810), "2026-12-23");
    }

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
        prune(&root, 20_810 * DAY + 5);
        let left: Vec<bool> = files.iter().map(|f| root.join(f).exists()).collect();
        let gone_dir = root.join("gone").exists();
        fs::remove_dir_all(&root).unwrap();
        assert_eq!(left, [false, true, true, true, true, false, true]);
        assert!(!gone_dir);
    }

    #[test]
    fn saves_across_days_and_reads_back() {
        let root = std::env::temp_dir().join(format!("omm-test-{}", std::process::id()));
        let late = 20_811 * DAY - 60_000;
        assert!(append(&root, "a", &(late, [0.0; 6])).is_err(), "저장 폴더를 스스로 만들면 안 된다");
        fs::create_dir(&root).unwrap();
        for i in 0..3 {
            append(&root, "ssh://u@a:22", &(late + i * 60_000, [i as f64, 50.0, 1e6, 0.0, 0.0, 7.0])).unwrap();
        }
        fs::write(root.join("ssh___u@a_22/2026-12-22.csv"), "깨진 줄\n1,2\n").unwrap();
        let rows = load(&root, "ssh://u@a:22", late - DAY, late + DAY);
        fs::remove_dir_all(&root).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[2], (late + 120_000, [2.0, 50.0, 1e6, 0.0, 0.0, 7.0]));
        let avg = average(&rows, DAY);
        assert_eq!((avg.len(), avg[1].1[0]), (2, 1.5));
    }
}
