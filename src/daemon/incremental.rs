use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use super::{
    cache::{CacheMode, DbCache},
    meta::discover_unknown_shards,
    query,
};
use crate::ipc::{
    BackfillRange, Coverage, CursorState, PollPage, PollStart, RowAnchor, SourceCursor,
};

const VERSION: u32 = 2;

pub(crate) fn account_id(path: &Path) -> Result<String> {
    let path = path.canonicalize().context("无法确认微信数据库账号目录")?;
    Ok(digest("wx-account-v1", &[&path.to_string_lossy()]))
}

fn digest(domain: &str, fields: &[&str]) -> String {
    let mut hash = Sha256::new();
    hash.update(domain);
    for field in fields {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    format!("{:x}", hash.finalize())
}

#[derive(PartialEq, Eq)]
struct SourceIdentity {
    generation: String,
    file: String,
}

fn source_identity(path: &Path) -> Result<SourceIdentity> {
    // Hash the encrypted source header, never the header of a cached copy.
    let mut handle = std::fs::File::open(path)?;
    let mut salt = [0_u8; 16];
    handle.read_exact(&mut salt)?;
    let metadata = handle.metadata()?;
    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::MetadataExt;
        format!("{}:{}", metadata.dev(), metadata.ino())
    };
    #[cfg(not(unix))]
    let file = metadata
        .created()
        .map(|created| format!("{created:?}"))
        .unwrap_or_default();
    Ok(SourceIdentity {
        generation: format!("{:x}", Sha256::digest(salt)),
        file,
    })
}

struct Message {
    source: String,
    username: String,
    anchor: RowAnchor,
    event_id: String,
    kind: i64,
    sender: i64,
    content: Vec<u8>,
    compression: i64,
    id_to_user: Arc<HashMap<i64, String>>,
}

type PageKey = (usize, i64, String);
type Candidates = BTreeMap<PageKey, Message>;

impl Message {
    fn render(self, names: &query::Names, nicknames: &HashMap<String, String>) -> Value {
        let chat_type = query::chat_type_of(&self.username, names);
        let is_group = chat_type == "group";
        let content = query::decompress_message(&self.content, self.compression);
        let sender = query::sender_label(
            self.sender,
            &content,
            is_group,
            &self.username,
            &self.id_to_user,
            &names.map,
            nicknames,
        );
        let sender_id = query::sender_username(
            self.sender,
            &content,
            is_group,
            &self.username,
            &self.id_to_user,
        );
        let mut value = json!({
            "event_id": self.event_id, "local_id": self.anchor.local_id,
            "chat": names.display(&self.username), "username": self.username,
            "is_group":is_group, "chat_type": chat_type, "timestamp": self.anchor.timestamp,
            "time": query::fmt_time(self.anchor.timestamp, "%Y-%m-%d %H:%M"),
            "sender": sender, "type": query::fmt_type(self.kind),
            "content": query::fmt_content(self.anchor.local_id, self.kind, &content, is_group),
        });
        query::attach_type_fields(&mut value, self.kind, &content);
        query::add_sender_identity(&mut value, is_group, &sender_id, &names.map, nicknames);
        if let Some(url) = query::appmsg_url_for_message(self.kind, &content) {
            value["url"] = url.into();
        }
        value
    }
}

pub async fn poll(
    db: &DbCache,
    names: &query::Names,
    start: PollStart,
    range: Option<BackfillRange>,
    limit: usize,
    with_meta: bool,
    debug_source: bool,
) -> Result<PollPage> {
    if limit == 0 || limit >= i64::MAX as usize {
        bail!("批次大小必须为正数");
    }
    if range
        .as_ref()
        .is_some_and(|range| range.since > range.until)
    {
        bail!("回补起始时间晚于结束时间");
    }
    let (mut state, baseline) = start_poll(account_id(db.db_dir())?, start, range)?;

    let mut coverage = Coverage {
        unknown_shards: discover_unknown_shards(db.db_dir(), &names.msg_db_keys),
        ..Coverage::default()
    };
    if std::fs::read_dir(db.db_dir().join("message")).is_err() {
        coverage.unreadable_sources.push("message".into());
    }
    let mut tables = names.md5_to_uname.clone();
    for user in state.per_chat.keys() {
        tables
            .entry(format!("{:x}", md5::compute(user.as_bytes())))
            .or_insert_with(|| user.clone());
    }
    let only_table = backfill_table(&state, names, &tables)?;

    let mut candidates = Candidates::new();
    let mut scanned = 0;
    let mut modes = HashMap::new();
    let mut paths = HashMap::new();
    let mut seen = BTreeSet::new();
    for rel_key in &names.msg_db_keys {
        let path = db.source_path(rel_key);
        let identity = match source_identity(&path) {
            Ok(value) => value,
            Err(_) => {
                coverage.unreadable_sources.push(rel_key.clone());
                continue;
            }
        };
        let mut conn = match db.open_online_query_conn(rel_key).await {
            Ok(Some(connection)) => connection,
            _ => {
                coverage.unreadable_sources.push(rel_key.clone());
                continue;
            }
        };

        let shard = rel_key.replace('\\', "/");
        let batch = tokio::task::block_in_place(|| -> Result<_> {
            let tx = conn.transaction()?;
            let scan = MessageScan {
                state: &state,
                baseline,
                limit,
            };
            let rows = scan.shard(&tx, &shard, &identity, &tables, only_table.as_ref())?;
            tx.commit()?;
            anyhow::ensure!(source_identity(&path)? == identity, "消息分片已被替换");
            Ok(rows)
        });
        let page = match batch {
            Ok(result) => result,
            Err(_) => {
                coverage.unreadable_sources.push(shard);
                continue;
            }
        };
        scanned += 1;
        if with_meta || debug_source {
            modes.insert(shard.clone(), CacheMode::Online.as_str().to_owned());
        }
        if debug_source {
            paths.insert(shard, path.to_string_lossy().into_owned());
        }
        seen.extend(page.seen);
        state.sources.extend(page.cursors);
        coverage.unreadable_sources.extend(page.unreadable);
        coverage.cursor_gaps.extend(page.gaps);
        for (key, value) in page.candidates {
            push_candidate(&mut candidates, key, value, limit);
        }
    }
    for source in state.sources.keys() {
        if !seen.contains(source)
            && !coverage.unreadable_sources.iter().any(|shard| {
                source
                    .strip_prefix(shard.as_str())
                    .is_some_and(|suffix| suffix.starts_with('/'))
            })
        {
            coverage.cursor_gaps.push(source.clone());
        }
    }

    if state.backfill_username.is_none() {
        if let Some(BackfillTable { table, username }) = only_table {
            if seen
                .iter()
                .any(|source| source.rsplit('/').next() == Some(table.as_str()))
            {
                state.backfill_username = Some(username);
            } else if coverage.complete() {
                bail!("找不到会话，请检查名称或使用 username");
            }
        }
    }

    let has_more = candidates.len() > limit;
    if has_more {
        candidates.pop_last();
    }
    let hits = candidates
        .values()
        .filter_map(|row| row.source.rsplit_once('/').map(|(shard, _)| shard))
        .collect::<HashSet<_>>()
        .len();
    let groups = candidates
        .values()
        .filter(|row| row.username.contains("@chatroom"))
        .map(|row| row.username.clone())
        .collect();
    let group_nicknames = query::load_group_nickname_maps(db, groups)
        .await
        .unwrap_or_default();
    let empty = HashMap::new();
    let mut messages = Vec::with_capacity(candidates.len());
    let mut latest = HashMap::<String, i64>::new();
    for (_, row) in candidates {
        if let Some(cursor) = state.sources.get_mut(&row.source) {
            cursor.anchor = Some(row.anchor.clone());
        }
        if let Some((shard, _)) = row.source.rsplit_once('/') {
            let timestamp = latest.entry(shard.to_owned()).or_default();
            *timestamp = (*timestamp).max(row.anchor.timestamp);
        }
        let timestamp = state
            .reported_timestamps
            .entry(row.username.clone())
            .or_insert(row.anchor.timestamp);
        *timestamp = (*timestamp).max(row.anchor.timestamp);
        let nicknames = group_nicknames.get(&row.username).unwrap_or(&empty);
        messages.push(row.render(names, nicknames));
    }
    messages.sort_by_key(|message| message["timestamp"].as_i64().unwrap_or_default());
    let mut meta = serde_json::to_value(query::meta_for_global_query(
        scanned,
        hits,
        coverage.unknown_shards.clone(),
        false,
        with_meta,
        debug_source,
        Some(modes),
        Some(paths),
    ))?;
    if with_meta || debug_source {
        meta["per_shard_latest"] = json!(latest);
    }
    if !coverage.cursor_gaps.is_empty() || !coverage.unreadable_sources.is_empty() {
        if coverage.unknown_shards.is_empty() {
            meta["status"] = json!("possibly_stale");
        }
    }
    meta["coverage"] = serde_json::to_value(&coverage)?;
    Ok(PollPage {
        messages,
        next_state: state,
        has_more,
        coverage,
        meta,
    })
}

fn start_poll(
    account: String,
    start: PollStart,
    range: Option<BackfillRange>,
) -> Result<(CursorState, bool)> {
    let (since, per_chat, baseline) = match start {
        PollStart::Resume(state) => {
            if state.version != VERSION || state.account != account || state.range != range {
                bail!("增量游标版本、账号或回补范围与当前请求不一致");
            }
            return Ok((state, false));
        }
        PollStart::FromTime { since, per_chat } => (since, per_chat, false),
        PollStart::FromNow { started_at } => (started_at, BTreeMap::new(), true),
    };
    Ok((
        CursorState {
            version: VERSION,
            account,
            since,
            reported_timestamps: per_chat.clone(),
            per_chat,
            range,
            backfill_username: None,
            sources: BTreeMap::new(),
        },
        baseline,
    ))
}

struct BackfillTable {
    table: String,
    username: String,
}

fn backfill_table(
    state: &CursorState,
    names: &query::Names,
    tables: &HashMap<String, String>,
) -> Result<Option<BackfillTable>> {
    let username = if let Some(username) = &state.backfill_username {
        username.clone()
    } else {
        let Some(chat) = state.range.as_ref().and_then(|range| range.chat.as_deref()) else {
            return Ok(None);
        };
        if names.map.contains_key(chat) || tables.values().any(|name| name == chat) {
            chat.to_owned()
        } else {
            let mut matches = names
                .map
                .iter()
                .filter(|(_, display)| *display == chat)
                .map(|(user, _)| user);
            match (matches.next(), matches.next()) {
                (Some(user), None) => user.clone(),
                (Some(_), Some(_)) => bail!("会话名称不唯一，请使用 username"),
                (None, _) => chat.to_owned(),
            }
        }
    };
    Ok(Some(BackfillTable {
        table: format!("Msg_{:x}", md5::compute(username.as_bytes())),
        username,
    }))
}

#[derive(Default)]
struct ShardPage {
    cursors: BTreeMap<String, SourceCursor>,
    candidates: Candidates,
    unreadable: Vec<String>,
    gaps: Vec<String>,
    seen: BTreeSet<String>,
}

struct MessageScan<'a> {
    state: &'a CursorState,
    baseline: bool,
    limit: usize,
}

impl MessageScan<'_> {
    fn shard(
        &self,
        conn: &Connection,
        shard: &str,
        identity: &SourceIdentity,
        names: &HashMap<String, String>,
        only_table: Option<&BackfillTable>,
    ) -> Result<ShardPage> {
        let id_to_user = Arc::new(query::load_id2u(conn));
        let shard_names: HashMap<_, _> = id_to_user
            .values()
            .map(|user| (format!("{:x}", md5::compute(user.as_bytes())), user))
            .collect();
        let mut stmt =
            conn.prepare("SELECT name, sql FROM sqlite_master WHERE type='table' ORDER BY name")?;
        let tables = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })?;
        let mut page = ShardPage::default();
        for table in tables {
            let (table, ddl) = table?;
            if !query::msg_table_re().is_match(&table)
                || only_table.is_some_and(|filter| table != filter.table)
            {
                continue;
            }
            let source = format!("{shard}/{table}");
            page.seen.insert(source.clone());
            let username = only_table
                .map(|filter| filter.username.as_str())
                .or_else(|| names.get(&table[4..]).map(String::as_str))
                .or_else(|| shard_names.get(&table[4..]).map(|user| user.as_str()))
                .unwrap_or(&table);
            let order_verified = ddl.as_deref().is_some_and(|schema| {
                schema
                    .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
                    .any(|token| token.eq_ignore_ascii_case("autoincrement"))
            });
            let local_id_is_integer_key: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1)
             WHERE name='local_id' AND upper(type)='INTEGER' AND pk=1)",
                [&table],
                |row| row.get(0),
            )?;
            if !order_verified || !local_id_is_integer_key {
                page.gaps.push(source);
                continue;
            }
            match self.table(conn, &table, &source, identity, username, &id_to_user) {
                Ok(Some((cursor, rows))) => {
                    page.cursors.insert(source, cursor);
                    for (key, value) in rows {
                        push_candidate(&mut page.candidates, key, value, self.limit);
                    }
                }
                Ok(None) => page.gaps.push(source),
                Err(_) => page.unreadable.push(source),
            }
        }
        Ok(page)
    }

    fn table(
        &self,
        conn: &Connection,
        table: &str,
        source: &str,
        identity: &SourceIdentity,
        username: &str,
        id_to_user: &Arc<HashMap<i64, String>>,
    ) -> Result<Option<(SourceCursor, Candidates)>> {
        let state = self.state;
        let existing = state.sources.get(source);
        let mut cursor = if let Some(cursor) = existing {
            if cursor.generation != identity.generation || cursor.file_identity != identity.file {
                return Ok(None);
            }
            if let Some(anchor) = &cursor.anchor {
                let Some(current) = read_anchor(conn, table, anchor.local_id)? else {
                    return Ok(None);
                };
                // The server ID may be assigned after a local send. Time can also
                // change on confirmation. Only compare already assigned server IDs.
                let assigned = |row: &RowAnchor| row.server_id.filter(|id| *id != 0);
                if let (Some(previous), Some(current)) = (assigned(anchor), assigned(&current)) {
                    if previous != current {
                        return Ok(None);
                    }
                }
            }
            cursor.clone()
        } else {
            let ceiling = conn.query_row(
                &format!("SELECT coalesce(max(local_id), 0) FROM [{table}]"),
                [],
                |row| row.get(0),
            )?;
            SourceCursor {
                generation: identity.generation.clone(),
                file_identity: identity.file.clone(),
                ceiling,
                anchor: None,
            }
        };
        if self.baseline {
            cursor.anchor = read_anchor(conn, table, cursor.ceiling)?;
            return Ok(Some((cursor, Candidates::new())));
        }

        let last = cursor.anchor.as_ref().map_or(0, |anchor| anchor.local_id);
        let lower = state.per_chat.get(username).copied().unwrap_or(state.since);
        let filter = if state.range.is_some() {
            "create_time >= ?3 AND create_time <= ?4 AND local_id <= ?2"
        } else {
            "(local_id > ?2 OR create_time >= ?3) AND ?4 IS NULL"
        };
        let mut stmt = conn.prepare(&format!(
        "SELECT local_id, server_id, create_time, local_type, real_sender_id, message_content, WCDB_CT_message_content
         FROM [{table}] WHERE local_id > ?1 AND {filter} ORDER BY local_id LIMIT ?5",
    ))?;
        let until = state.range.as_ref().map(|range| range.until);
        let mut rows = stmt.query(params![
            last,
            cursor.ceiling,
            lower,
            until,
            (self.limit + 1) as i64
        ])?;
        let mut result = Candidates::new();
        while let Some(row) = rows.next()? {
            let anchor = RowAnchor {
                local_id: row.get(0)?,
                server_id: row.get(1)?,
                timestamp: row.get(2)?,
            };
            let event_id = digest(
                "wx-event-v1",
                &[
                    &state.account,
                    source,
                    &identity.generation,
                    &anchor.local_id.to_string(),
                ],
            );
            result.insert(
                (result.len(), anchor.timestamp, source.to_owned()),
                Message {
                    source: source.to_owned(),
                    username: username.to_owned(),
                    anchor,
                    event_id,
                    kind: row.get(3)?,
                    sender: row.get(4)?,
                    content: query::get_content_bytes(row, 5),
                    compression: row.get::<_, Option<i64>>(6)?.unwrap_or_default(),
                    id_to_user: Arc::clone(id_to_user),
                },
            );
        }
        // With no eligible rows, every row through this snapshot's current upper
        // bound has been considered. Save the scanned position for cold tables.
        if result.is_empty() {
            let upper = if state.range.is_some() {
                cursor.ceiling
            } else {
                i64::MAX
            };
            let scanned_through: Option<i64> = conn.query_row(
                &format!("SELECT max(local_id) FROM [{table}] WHERE local_id <= ?1"),
                [upper],
                |row| row.get(0),
            )?;
            if let Some(scanned_through) = scanned_through.filter(|id| *id > last) {
                cursor.anchor = read_anchor(conn, table, scanned_through)?;
            }
        }
        Ok(Some((cursor, result)))
    }
}

fn read_anchor(conn: &Connection, table: &str, local_id: i64) -> Result<Option<RowAnchor>> {
    Ok(conn
        .query_row(
            &format!("SELECT local_id, server_id, create_time FROM [{table}] WHERE local_id=?1"),
            [local_id],
            |row| {
                Ok(RowAnchor {
                    local_id: row.get(0)?,
                    server_id: row.get(1)?,
                    timestamp: row.get(2)?,
                })
            },
        )
        .optional()?)
}

fn push_candidate(candidates: &mut Candidates, key: PageKey, row: Message, limit: usize) {
    candidates.insert(key, row);
    if candidates.len() > limit + 1 {
        candidates.pop_last();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backfill_pages_across_many_tables_and_long_chats() {
        let conn = Connection::open_in_memory().unwrap();
        for table_index in 0..52 {
            let table = format!("Msg_{table_index:032x}");
            conn.execute_batch(&format!(
                "CREATE TABLE [{table}] (
                    local_id INTEGER PRIMARY KEY AUTOINCREMENT, server_id INTEGER,
                    local_type INTEGER, create_time INTEGER, real_sender_id INTEGER,
                    message_content TEXT, WCDB_CT_message_content INTEGER
                 );"
            ))
            .unwrap();
            let count = if table_index == 0 { 84 } else { 1 };
            for row_index in 0..count {
                conn.execute(
                    &format!("INSERT INTO [{table}] VALUES (NULL, NULL, 1, ?1, 0, 'fixture', 0)"),
                    [200 + row_index % 2],
                )
                .unwrap();
            }
            conn.execute_batch(&format!(
                "INSERT INTO [{table}] VALUES
                    (NULL, NULL, 1, 199, 0, 'outside', 0),
                    (NULL, NULL, 1, 202, 0, 'outside', 0)"
            ))
            .unwrap();
        }
        let mut state = CursorState {
            version: VERSION,
            account: "test".into(),
            since: 200,
            per_chat: BTreeMap::new(),
            reported_timestamps: BTreeMap::new(),
            backfill_username: None,
            range: Some(BackfillRange {
                since: 200,
                until: 201,
                chat: None,
            }),
            sources: BTreeMap::new(),
        };
        let mut ids = HashSet::new();
        let limit = 6;
        loop {
            let scan = MessageScan {
                state: &state,
                baseline: false,
                limit,
            };
            let page = scan
                .shard(
                    &conn,
                    "message/message_0.db",
                    &SourceIdentity {
                        generation: "fixture".into(),
                        file: "fixture".into(),
                    },
                    &HashMap::new(),
                    None,
                )
                .unwrap();
            assert_eq!(page.seen.len(), 52);
            assert!(page.unreadable.is_empty());
            assert!(page.gaps.is_empty());
            state.sources.extend(page.cursors);
            let mut rows = page.candidates;
            let has_more = rows.len() > limit;
            if has_more {
                rows.pop_last();
            }
            for (_, row) in rows {
                assert!((200..=201).contains(&row.anchor.timestamp));
                assert!(ids.insert(row.event_id), "backfill emitted a row twice");
                state.sources.get_mut(&row.source).unwrap().anchor = Some(row.anchor);
            }
            if !has_more {
                break;
            }
        }
        assert_eq!(ids.len(), 135);
    }
}
