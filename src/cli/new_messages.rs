use anyhow::{bail, Result};
use serde_json::json;

use crate::ipc::{PollStart, Request};

use super::{
    incremental_state::Checkpoint,
    output::{self, OutputOpts},
    transport::send_poll,
};

pub fn cmd_new_messages(limit: usize, opts: OutputOpts) -> Result<()> {
    if limit == 0 {
        bail!("批次大小必须为正数");
    }
    let checkpoint = Checkpoint::open("new-messages")?;
    let start = checkpoint.begin(|| {
        Ok(PollStart::FromTime {
            since: chrono::Utc::now().timestamp() - 86400,
            per_chat: checkpoint.legacy("last_check.json")?.unwrap_or_default(),
        })
    })?;
    let (with_meta, debug_source) = opts.request_flags();
    let page = send_poll(Request::PollMessages {
        start,
        limit,
        with_meta,
        debug_source,
    })?;
    output::report_coverage(&page.coverage);
    let data = json!({
        "count": page.messages.len(),
        "messages": page.messages,
        "new_state": page.next_state.reported_timestamps,
        "has_more": page.has_more,
        "meta": page.meta,
    });
    checkpoint.write_and_commit(&mut std::io::stdout().lock(), &page.next_state, |output| {
        if opts.json {
            serde_json::to_writer_pretty(&mut *output, &data)?;
            output.write_all(b"\n")?;
        } else {
            serde_yaml::to_writer(output, &data)?;
        }
        Ok(())
    })
}
