use anyhow::{bail, Result};
use sha2::{Digest, Sha256};

use crate::ipc::{BackfillRange, Request};

use super::{history, incremental_state::Checkpoint, output, transport::send_poll};

pub fn cmd_backfill(
    since: &str,
    until: &str,
    chat: Option<String>,
    limit: usize,
    jsonl: bool,
) -> Result<()> {
    let range = BackfillRange {
        since: since
            .parse::<i64>()
            .map(Ok)
            .unwrap_or_else(|_| history::parse_time(since))?,
        until: until
            .parse::<i64>()
            .ok()
            .map(Ok)
            .unwrap_or_else(|| history::parse_time_end(until))?,
        chat,
    };
    if range.since > range.until {
        bail!("回补起始时间晚于结束时间");
    }
    if limit == 0 {
        bail!("批次大小必须为正数");
    }
    let hash = Sha256::digest(serde_json::to_vec(&range)?);
    let checkpoint = Checkpoint::open(&format!("backfill-{hash:x}"))?;
    let mut cursor = checkpoint.load()?;
    loop {
        let page = send_poll(Request::BackfillMessages {
            range: range.clone(),
            cursor,
            limit,
        })?;
        checkpoint.write_and_commit(&mut std::io::stdout().lock(), &page.next_state, |output| {
            if page.messages.is_empty() {
                return Ok(());
            }
            if jsonl {
                output::write_jsonl(output, &page.messages)
            } else {
                serde_yaml::to_writer(output, &page.messages)?;
                Ok(())
            }
        })?;
        if !page.has_more {
            output::report_coverage(&page.coverage);
            if !page.coverage.complete() {
                bail!("回补有覆盖缺口，恢复分片后可用相同参数继续");
            }
            return checkpoint.clear();
        }
        cursor = Some(page.next_state);
    }
}
