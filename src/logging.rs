//! 日志

use std::{
    fmt, fs,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
    time::SystemTime,
};

use chrono::{DateTime, Duration, NaiveDate, Utc};
use tracing::Dispatch;
use tracing_appender::{
    non_blocking::WorkerGuard,
    rolling::{RollingFileAppender, Rotation},
};
use tracing_subscriber::fmt::{format::Writer, time::FormatTime, writer::MakeWriterExt};

/// 日志文件名前缀。
pub(crate) const PREFIX: &str = "download_engine_";
/// 日志文件扩展名。
const SUFFIX: &str = "jsonl";
/// 保留30天的日志。
const RETENTION_DAYS: i64 = 30;
// 每次清理优先保留最新日志，当天正在写入的文件不截断。
const MAX_LOG_BYTES: u64 = 32 * 1024 * 1024;

/// 服务初始化时创建日志会话，销毁时取出并释放。
static LOG: Mutex<Option<LogSession>> = Mutex::new(None);

struct LogSession {
    /// 日志调度器。
    dispatch: Dispatch,
    /// 持有后台写盘线程的守卫，释放时尝试刷完队列中的日志。
    _worker: WorkerGuard,
    /// 文件清理按日期计算，空白日期也计入保留期。
    retention: Retention,
    /// 最近一次尝试清理日志的日期。
    cleaned_on: Option<NaiveDate>,
}

struct Retention {
    /// 位于 Documents 下的应用日志目录。
    directory: PathBuf,
}

impl Retention {
    /// 删除早于保留边界的日志，只处理前缀、日期和扩展名都匹配的普通文件。
    fn prune(&self, date: NaiveDate) -> io::Result<()> {
        let cutoff = date - Duration::days(RETENTION_DAYS - 1);
        let mut files = Vec::new();
        for entry in fs::read_dir(&self.directory)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let day = name
                .strip_prefix(PREFIX)
                .and_then(|name| name.strip_prefix('.'))
                .and_then(|name| name.rsplit_once('.'))
                .filter(|(_, extension)| *extension == SUFFIX)
                .map(|(date, _)| date)
                .and_then(|day| NaiveDate::parse_from_str(day, "%Y-%m-%d").ok());
            if let Some(day) = day {
                files.push((day, entry.path(), entry.metadata()?.len()));
            }
        }
        files.sort_unstable_by_key(|(day, ..)| std::cmp::Reverse(*day));
        let mut bytes = 0u64;
        for (day, path, size) in files {
            bytes = bytes.saturating_add(size);
            if day < cutoff || (day < date && bytes > MAX_LOG_BYTES) {
                fs::remove_file(path)?;
            }
        }
        Ok(())
    }
}

/// 统一使用 UTC，日志时间与轮转日期对应。
struct LogTime;

impl FormatTime for LogTime {
    fn format_time(&self, writer: &mut Writer<'_>) -> fmt::Result {
        let now = DateTime::<Utc>::from(SystemTime::now());
        write!(writer, "{}", now.format("%Y-%m-%d %H:%M:%S"))
    }
}

/// 启用 UTC 每日轮转和后台写盘，打开失败时输出诊断信息。
pub(crate) fn open(directory: &Path) {
    let retention = Retention {
        directory: directory.join("application/logs"),
    };
    let appender = RollingFileAppender::builder()
        .rotation(Rotation::DAILY)
        .filename_prefix(PREFIX)
        .filename_suffix(SUFFIX)
        .build(&retention.directory);
    match appender {
        Ok(appender) => {
            // 审计队列满时施加背压，避免静默丢掉操作记录。
            let (writer, worker) = tracing_appender::non_blocking::NonBlockingBuilder::default()
                .lossy(false)
                .finish(appender);
            let subscriber = tracing_subscriber::fmt()
                .json()
                .flatten_event(true)
                .with_timer(LogTime)
                .with_max_level(tracing::Level::INFO)
                .with_target(false)
                .with_file(true)
                .with_line_number(true)
                // 文件异步写入，同时将同一条 JSON 日志输出到原生控制台。
                .with_writer(writer.and(io::stderr))
                .finish();
            *LOG.lock().unwrap_or_else(|error| error.into_inner()) = Some(LogSession {
                dispatch: Dispatch::new(subscriber),
                _worker: worker,
                retention,
                cleaned_on: None,
            });
        }
        Err(error) => {
            let _ = writeln!(io::stderr().lock(), "无法打开日志：{error}");
        }
    }
}

/// 结束日志会话，等待后台写盘守卫处理未写完的日志。
pub(crate) fn close() {
    LOG.lock().unwrap_or_else(|error| error.into_inner()).take();
}

/// 为执行入口取得当前会话的订阅器。
pub(crate) fn dispatch() -> Dispatch {
    static FALLBACK: OnceLock<Dispatch> = OnceLock::new();
    let date = DateTime::<Utc>::from(SystemTime::now()).date_naive();
    let mut log = LOG.lock().unwrap_or_else(|error| error.into_inner());
    if let Some(log) = log.as_mut() {
        // 清理失败也只报告一次，避免每轮调度都扫描目录并打印错误。
        if log.cleaned_on != Some(date) {
            log.cleaned_on = Some(date);
            if let Err(error) = log.retention.prune(date) {
                let _ = writeln!(io::stderr().lock(), "清理日志失败：{error}");
            }
        }
        return log.dispatch.clone();
    }
    FALLBACK
        .get_or_init(|| {
            Dispatch::new(
                tracing_subscriber::fmt()
                    .with_timer(LogTime)
                    .with_max_level(tracing::Level::WARN)
                    .with_writer(io::stderr)
                    .finish(),
            )
        })
        .clone()
}

/// 为同步入口绑定订阅器，业务代码可直接使用 tracing 宏。
pub(crate) fn with_logging<T>(work: impl FnOnce() -> T) -> T {
    tracing::dispatcher::with_default(&dispatch(), work)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_active_file_when_log_budget_is_exceeded() {
        let temp = tempfile::tempdir().unwrap();
        let retention = Retention {
            directory: temp.path().to_owned(),
        };
        let today = temp.path().join(format!("{PREFIX}.2026-01-02.{SUFFIX}"));
        let old = temp.path().join(format!("{PREFIX}.2026-01-01.{SUFFIX}"));
        let other = temp.path().join("log_2026-01-01.txt");
        fs::File::create(&today)
            .unwrap()
            .set_len(MAX_LOG_BYTES + 1)
            .unwrap();
        fs::write(&old, b"old").unwrap();
        fs::write(&other, b"app").unwrap();
        retention
            .prune(NaiveDate::from_ymd_opt(2026, 1, 2).unwrap())
            .unwrap();
        assert!(today.exists() && other.exists());
        assert!(!old.exists());
    }

    #[test]
    fn prunes_files_older_than_thirty_calendar_days() {
        let temp = tempfile::tempdir().unwrap();
        let retention = Retention {
            directory: temp.path().to_owned(),
        };
        let date = |day| NaiveDate::from_ymd_opt(2026, 1, day).unwrap();
        let oldest = temp.path().join(format!("{PREFIX}.2026-01-01.{SUFFIX}"));
        fs::write(&oldest, []).unwrap();
        let boundary = temp.path().join(format!("{PREFIX}.2026-01-02.{SUFFIX}"));
        fs::write(&boundary, []).unwrap();
        retention.prune(date(30)).unwrap();
        assert!(oldest.exists());
        retention.prune(date(31)).unwrap();
        assert!(!oldest.exists());
        assert!(boundary.exists());
    }
}
