//! 1분 평균 기록. 폴더 안에 <날짜>.csv로 남기며 날짜는 UTC 기준이다.
//! 한 줄은 시각(초), CPU %, 메모리 %, 수신, 송신, 읽기, 쓰기(초당 바이트)다.
use std::fmt::Write as _;
use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// CPU %, 메모리 %, 수신, 송신, 읽기, 쓰기(초당 바이트)
pub type Metrics = [f64; 6];
/// 시각(밀리초)과 값
pub type Row = (u64, Metrics);
pub const MINUTE: u64 = 60_000;
pub const DAY: u64 = 86_400_000;
/// 이보다 오래된 날짜의 파일은 지운다.
pub const KEEP_DAYS: u64 = 30;

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

/// 표본을 모아 1분이 끝날 때마다 평균을 내준다.
#[derive(Default)]
pub struct Minute {
    slot: u64,
    sum: Metrics,
    n: u32,
}

impl Minute {
    pub fn push(&mut self, t: u64, m: Metrics) -> Option<Row> {
        let slot = t / MINUTE * MINUTE;
        let mut finished = None;
        if self.slot != slot {
            finished = (self.n > 0).then(|| (self.slot, self.sum.map(|v| v / self.n as f64)));
            *self = Minute { slot, ..Default::default() };
        }
        self.sum.iter_mut().zip(m).for_each(|(sum, v)| *sum += v);
        self.n += 1;
        finished
    }
}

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

pub fn append(dir: &Path, rows: &[Row]) -> io::Result<()> {
    for day in rows.chunk_by(|a, b| a.0 / DAY == b.0 / DAY) {
        let mut text = String::new();
        for (t, m) in day {
            let _ = writeln!(
                text,
                "{},{:.1},{:.1},{:.0},{:.0},{:.0},{:.0}",
                t / 1000, m[0], m[1], m[2], m[3], m[4], m[5]
            );
        }
        let path = dir.join(date(day[0].0 / DAY) + ".csv");
        fs::OpenOptions::new().create(true).append(true).open(path)?.write_all(text.as_bytes())?;
    }
    Ok(())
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

/// from부터 to까지의 기록을 시간 순서로. 없는 날, 깨진 줄, 겹쳐 쓴 줄은 건너뛴다.
pub fn load(dir: &Path, from: u64, to: u64) -> Vec<Row> {
    // 보관 기간보다 앞은 파일이 없으므로 찾지 않는다.
    let first = (from / DAY).max((to / DAY).saturating_sub(KEEP_DAYS));
    let mut last = 0;
    (first..=to / DAY)
        .filter_map(|d| fs::read_to_string(dir.join(date(d) + ".csv")).ok())
        .flat_map(|text| text.lines().filter_map(parse).collect::<Vec<_>>())
        .filter(|r| {
            let fresh = r.0 >= from && r.0 <= to && r.0 > last;
            if fresh {
                last = r.0;
            }
            fresh
        })
        .collect()
}

/// 보관 기간이 지난 `연-월-일.csv`만 지운다. 이름이 다른 파일은 건드리지 않는다. 지운 것이 있으면 참.
pub fn prune(dir: &Path, now: u64) -> bool {
    let oldest = date((now / DAY).saturating_sub(KEEP_DAYS)) + ".csv";
    let is_record = |name: &str| {
        name.len() == oldest.len()
            && name.bytes().zip(oldest.bytes()).all(|(a, b)| {
                if b.is_ascii_digit() { a.is_ascii_digit() } else { a == b }
            })
    };
    let mut removed = false;
    for file in fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = file.file_name();
        // 연-월-일은 글자 순서가 곧 날짜 순서다.
        if name.to_str().is_some_and(|n| is_record(n) && n < oldest.as_str()) {
            removed |= fs::remove_file(file.path()).is_ok();
        }
    }
    removed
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
    fn minute_gives_average_when_it_ends() {
        let mut m = Minute::default();
        assert!(m.push(10 * MINUTE + 1, [1.0; 6]).is_none());
        assert!(m.push(10 * MINUTE + 10_000, [3.0; 6]).is_none());
        assert_eq!(m.push(11 * MINUTE, [9.0; 6]), Some((10 * MINUTE, [2.0; 6])));
    }

    #[test]
    fn saves_across_days_and_reads_back_in_order() {
        let dir = std::env::temp_dir().join(format!("omm-record-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let late = 20_811 * DAY - MINUTE;
        let rows: Vec<Row> =
            (0..3).map(|i| (late + i * MINUTE, [i as f64, 50.0, 1e6, 0.0, 0.0, 7.0])).collect();
        append(&dir, &rows).unwrap();
        append(&dir, &rows[1..]).unwrap(); // 같은 기록을 다시 써도 한 번만 읽힌다.
        fs::write(dir.join("2026-12-22.csv"), "깨진 줄\n1,2\n").unwrap();
        let (all, after) = (load(&dir, 0, late + DAY), load(&dir, late + 1, late + DAY));
        fs::remove_dir_all(&dir).unwrap();
        assert_eq!(all, rows);
        assert_eq!(after, rows[1..]);
    }
}
