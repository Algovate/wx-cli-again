use std::io::Write;
use std::thread;
use std::time::Duration;

use anyhow::{bail, Result};
use serde_json::Value;

use crate::ipc::{PollStart, Request};

use super::{
    incremental_state::Checkpoint,
    output,
    transport::{send_poll, DaemonResponseError},
};

pub fn cmd_watch(interval_ms: u64, limit: usize, json: bool, jsonl: bool) -> Result<()> {
    if limit == 0 {
        bail!("批次大小必须为正数");
    }
    let interval = Duration::from_millis(interval_ms.max(200));
    let checkpoint = Checkpoint::open("watch")?;
    let mut start = checkpoint.begin(|| {
        let now = chrono::Utc::now().timestamp();
        if let Some(per_chat) = checkpoint.legacy("watch_state.json")? {
            Ok(PollStart::FromTime {
                since: now - 86400,
                per_chat,
            })
        } else {
            Ok(PollStart::FromNow { started_at: now })
        }
    })?;
    eprintln!(
        "监听本地消息分片（空闲轮询 {}ms），Ctrl+C 退出",
        interval.as_millis()
    );

    let mut previous_coverage = None;
    loop {
        let page = match send_poll(Request::PollMessages {
            start: start.clone(),
            limit,
            with_meta: false,
            debug_source: false,
        }) {
            Ok(page) => page,
            Err(error) if error.downcast_ref::<DaemonResponseError>().is_none() => {
                eprintln!("[wx] 监听连接失败，稍后重试：{error}");
                thread::sleep(interval);
                continue;
            }
            Err(error) => return Err(error),
        };
        let coverage = serde_json::to_value(&page.coverage)?;
        if previous_coverage.as_ref() != Some(&coverage) {
            output::report_coverage(&page.coverage);
            previous_coverage = Some(coverage);
        }
        let unchanged =
            matches!(&start, PollStart::Resume(previous) if previous == &page.next_state);
        if !page.messages.is_empty() || !unchanged {
            checkpoint.write_and_commit(
                &mut std::io::stdout().lock(),
                &page.next_state,
                |output| {
                    if page.messages.is_empty() {
                        return Ok(());
                    }
                    if jsonl {
                        output::write_jsonl(output, &page.messages)
                    } else if json {
                        serde_json::to_writer_pretty(&mut *output, &page.messages)?;
                        output.write_all(b"\n")?;
                        Ok(())
                    } else {
                        write_summaries(output, &page.messages)
                    }
                },
            )?;
        }
        start = PollStart::Resume(page.next_state);
        if !page.has_more {
            thread::sleep(interval);
        }
    }
}

fn write_summaries(output: &mut dyn Write, rows: &[Value]) -> Result<()> {
    for row in rows {
        let time = row["time"].as_str().unwrap_or_default();
        let chat = row["chat"].as_str().unwrap_or_default();
        let sender = row["sender"].as_str().unwrap_or_default();
        let content: String = row["content"]
            .as_str()
            .unwrap_or_default()
            .chars()
            .take(80)
            .collect();
        if sender.is_empty() {
            writeln!(output, "{time} [{chat}] {content}")?;
        } else {
            writeln!(output, "{time} [{chat}] {sender}: {content}")?;
        }
    }
    Ok(())
}
