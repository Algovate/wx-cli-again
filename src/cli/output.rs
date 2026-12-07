use chrono::{Local, TimeZone};
use serde_json::Value;
use std::io::Write;

use anyhow::Result;

/// 输出格式
pub enum Fmt {
    Yaml,
    Json,
}

#[derive(Clone, Copy, Debug)]
pub struct OutputOpts {
    pub json: bool,
    pub with_meta: bool,
    pub debug_source: bool,
}

impl OutputOpts {
    pub fn request_flags(self) -> (bool, bool) {
        (self.with_meta || self.debug_source, self.debug_source)
    }
}

/// 默认 YAML，--json 时输出 JSON
pub fn resolve(json: bool) -> Fmt {
    if json {
        Fmt::Json
    } else {
        Fmt::Yaml
    }
}

pub fn print_value(value: &serde_json::Value, fmt: &Fmt) -> anyhow::Result<()> {
    match fmt {
        Fmt::Json => println!("{}", serde_json::to_string_pretty(value)?),
        Fmt::Yaml => print!("{}", serde_yaml::to_string(value)?),
    }
    Ok(())
}

pub fn print_response(data: &serde_json::Value, opts: &OutputOpts) -> anyhow::Result<()> {
    print_value(data, &resolve(opts.json))
}

pub(super) fn report_coverage(coverage: &crate::ipc::Coverage) {
    for (label, values) in [
        ("缺少密钥的分片", &coverage.unknown_shards),
        ("暂时不可读取的来源", &coverage.unreadable_sources),
        ("无法确认增量游标的来源", &coverage.cursor_gaps),
    ] {
        if !values.is_empty() {
            eprintln!("[wx] {label}：{}", values.join(", "));
        }
    }
}

pub(super) fn write_jsonl(output: &mut dyn Write, rows: &[Value]) -> Result<()> {
    for row in rows {
        serde_json::to_writer(&mut *output, row)?;
        output.write_all(b"\n")?;
    }
    Ok(())
}

pub fn emit_warnings(data: &serde_json::Value) {
    for line in warning_lines(data) {
        eprintln!("[wx] 警告：{}", line);
    }
}

pub fn warning_lines(data: &serde_json::Value) -> Vec<String> {
    let mut lines = Vec::new();
    let meta = match data.get("meta") {
        Some(v) if v.is_object() => v,
        _ => return lines,
    };

    let unknown_shards: Vec<String> = meta
        .get("unknown_shards")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();

    if !unknown_shards.is_empty() {
        lines.push(format!(
            "磁盘上发现 daemon 不认识的分片 {}，结果可能不完整；请在本机 Terminal 运行 {}",
            unknown_shards.join(", "),
            crate::config::RECOMMENDED_KEY_EXTRACT_HINT
        ));
    }

    let status = meta.get("status").and_then(|v| v.as_str()).unwrap_or("");
    if status == "possibly_stale" || status == "possibly_stale_unknown_shards" {
        let session_ts = meta.get("session_last_timestamp").and_then(|v| v.as_i64());
        let chat_ts = meta.get("chat_latest_timestamp").and_then(|v| v.as_i64());
        if let (Some(session_ts), Some(chat_ts)) = (session_ts, chat_ts) {
            let subject = data
                .get("chat")
                .and_then(|v| v.as_str())
                .or_else(|| data.get("username").and_then(|v| v.as_str()))
                .unwrap_or("当前查询");
            lines.push(format!(
                "session.db 显示 '{}' 最新到 {}，但本次扫描只到 {}，结果可能过期或不完整。",
                subject,
                fmt_meta_ts(session_ts),
                fmt_meta_ts(chat_ts),
            ));
        }
    }

    lines
}

pub fn warning_block_text(data: &serde_json::Value) -> Option<String> {
    let lines = warning_lines(data);
    if lines.is_empty() {
        return None;
    }
    Some(
        lines
            .into_iter()
            .map(|line| format!("[wx] 警告：{}", line))
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

pub fn warning_block_markdown(data: &serde_json::Value) -> Option<String> {
    let lines = warning_lines(data);
    if lines.is_empty() {
        return None;
    }
    let mut out = String::from("> [!WARNING]\n");
    for line in lines {
        out.push_str("> ");
        out.push_str(&line);
        out.push('\n');
    }
    Some(out)
}

fn fmt_meta_ts(ts: i64) -> String {
    Local
        .timestamp_opt(ts, 0)
        .single()
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_else(|| ts.to_string())
}
