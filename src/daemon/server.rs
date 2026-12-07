use anyhow::Result;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use super::cache::DbCache;
use super::query::Names;
use crate::ipc::{Request, Response};

/// 启动 IPC server（Unix socket / Windows named pipe）
pub async fn serve(db: Arc<DbCache>, names: Arc<tokio::sync::RwLock<Arc<Names>>>) -> Result<()> {
    #[cfg(unix)]
    serve_unix(db, names).await?;
    #[cfg(windows)]
    serve_windows(db, names).await?;
    Ok(())
}

#[cfg(unix)]
async fn serve_unix(db: Arc<DbCache>, names: Arc<tokio::sync::RwLock<Arc<Names>>>) -> Result<()> {
    use tokio::net::UnixListener;
    let sock_path = crate::config::sock_path();

    // 删除旧 socket 文件
    if sock_path.exists() {
        let _ = tokio::fs::remove_file(&sock_path).await;
    }

    let listener = UnixListener::bind(&sock_path)?;
    // 设置权限 0600
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o600))?;
    }

    eprintln!("[server] 监听 {}", sock_path.display());

    loop {
        let (stream, _) = listener.accept().await?;
        let db2 = Arc::clone(&db);
        let names2 = Arc::clone(&names);

        tokio::spawn(async move {
            if let Err(e) = handle_connection_unix(stream, db2, names2).await {
                eprintln!("[server] 连接处理错误: {}", e);
            }
        });
    }
}

#[cfg(unix)]
async fn handle_connection_unix(
    stream: tokio::net::UnixStream,
    db: Arc<DbCache>,
    names: Arc<tokio::sync::RwLock<Arc<Names>>>,
) -> Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut lines = BufReader::new(reader).lines();

    let line = match lines.next_line().await? {
        Some(l) => l,
        None => return Ok(()),
    };

    // 解析请求
    let req: Request = match serde_json::from_str(&line) {
        Ok(r) => r,
        Err(e) => {
            let resp = Response::err(format!("JSON 解析错误: {}", e));
            writer.write_all(resp.to_json_line()?.as_bytes()).await?;
            return Ok(());
        }
    };

    let resp = dispatch(req, &db, &names).await;
    writer.write_all(resp.to_json_line()?.as_bytes()).await?;
    Ok(())
}

#[cfg(windows)]
async fn serve_windows(
    db: Arc<DbCache>,
    names: Arc<tokio::sync::RwLock<Arc<Names>>>,
) -> Result<()> {
    use interprocess::local_socket::{tokio::prelude::*, GenericNamespaced, ListenerOptions};

    // interprocess 的 GenericNamespaced 在 Windows 上会自动拼接 `\\.\pipe\` 前缀，
    // 这里必须传相对名；client 端用 `\\.\pipe\wx-cli-daemon` 直接打开可以对上
    let name = "wx-cli-daemon".to_ns_name::<GenericNamespaced>()?;
    let opts = ListenerOptions::new().name(name);
    let listener = opts.create_tokio()?;

    eprintln!("[server] 监听 \\\\.\\pipe\\wx-cli-daemon");

    loop {
        let conn = listener.accept().await?;
        let db2 = Arc::clone(&db);
        let names2 = Arc::clone(&names);

        tokio::spawn(async move {
            if let Err(e) = handle_connection_windows(conn, db2, names2).await {
                eprintln!("[server] 连接处理错误: {}", e);
            }
        });
    }
}

#[cfg(windows)]
async fn handle_connection_windows(
    conn: interprocess::local_socket::tokio::Stream,
    db: Arc<DbCache>,
    names: Arc<tokio::sync::RwLock<Arc<Names>>>,
) -> Result<()> {
    let (reader, mut writer) = tokio::io::split(conn);
    let mut lines = BufReader::new(reader).lines();

    let line = match lines.next_line().await? {
        Some(l) => l,
        None => return Ok(()),
    };

    let req: Request = match serde_json::from_str(&line) {
        Ok(r) => r,
        Err(e) => {
            let resp = Response::err(format!("JSON 解析错误: {}", e));
            writer.write_all(resp.to_json_line()?.as_bytes()).await?;
            return Ok(());
        }
    };

    let resp = dispatch(req, &db, &names).await;
    writer.write_all(resp.to_json_line()?.as_bytes()).await?;
    Ok(())
}

fn poll_response(result: Result<crate::ipc::PollPage>) -> Response {
    match result.and_then(|page| Ok(serde_json::to_value(page)?)) {
        Ok(page) => Response::ok(page),
        Err(error) => Response::err(error.to_string()),
    }
}

async fn dispatch(req: Request, db: &DbCache, names: &tokio::sync::RwLock<Arc<Names>>) -> Response {
    use super::query;
    use crate::ipc::Request::*;

    // 取 guard → O(1) clone Arc → 立即 drop 锁。后续 await 期间不持有锁，
    // 多个并发 IPC 请求可以真正并行。Names 本身不可变（由 daemon 启动时
    // 一次性构建），共享 Arc 即可。
    let names_arc: Arc<Names> = {
        let guard = names.read().await;
        Arc::clone(&*guard)
    };

    match req {
        Ping => Response::ok(serde_json::json!({ "pong": true })),
        Sessions {
            limit,
            with_meta,
            debug_source,
        } => match query::q_sessions(db, &names_arc, limit, with_meta, debug_source).await {
            Ok(v) => Response::ok(v),
            Err(e) => Response::err(e.to_string()),
        },
        History {
            chat,
            limit,
            offset,
            since,
            until,
            after_ts,
            before_ts,
            msg_type,
            with_meta,
            debug_source,
        } => {
            match query::q_history(
                db,
                &names_arc,
                &chat,
                limit,
                offset,
                since,
                until,
                after_ts,
                before_ts,
                msg_type,
                with_meta,
                debug_source,
            )
            .await
            {
                Ok(v) => Response::ok(v),
                Err(e) => Response::err(e.to_string()),
            }
        }
        Search {
            keyword,
            chats,
            limit,
            since,
            until,
            msg_type,
            with_meta,
            debug_source,
        } => {
            match query::q_search(
                db,
                &names_arc,
                &keyword,
                chats,
                limit,
                since,
                until,
                msg_type,
                with_meta,
                debug_source,
            )
            .await
            {
                Ok(v) => Response::ok(v),
                Err(e) => Response::err(e.to_string()),
            }
        }
        Contacts { query, limit } => {
            match query::q_contacts(&names_arc, query.as_deref(), limit).await {
                Ok(v) => Response::ok(v),
                Err(e) => Response::err(e.to_string()),
            }
        }
        Unread {
            limit,
            filter,
            with_meta,
            debug_source,
        } => match query::q_unread(db, &names_arc, limit, filter, with_meta, debug_source).await {
            Ok(v) => Response::ok(v),
            Err(e) => Response::err(e.to_string()),
        },
        Members { chat } => match query::q_members(db, &names_arc, &chat).await {
            Ok(v) => Response::ok(v),
            Err(e) => Response::err(e.to_string()),
        },
        NewMessages {
            state,
            limit,
            with_meta,
            debug_source,
        } => {
            match query::q_new_messages(db, &names_arc, state, limit, with_meta, debug_source).await
            {
                Ok(v) => Response::ok(v),
                Err(e) => Response::err(e.to_string()),
            }
        }
        PollMessages {
            start,
            limit,
            with_meta,
            debug_source,
        } => poll_response(
            super::incremental::poll(db, &names_arc, start, None, limit, with_meta, debug_source)
                .await,
        ),
        BackfillMessages {
            range,
            cursor,
            limit,
        } => {
            let start = cursor.map(crate::ipc::PollStart::Resume).unwrap_or(
                crate::ipc::PollStart::FromTime {
                    since: range.since,
                    per_chat: Default::default(),
                },
            );
            poll_response(
                super::incremental::poll(db, &names_arc, start, Some(range), limit, false, false)
                    .await,
            )
        }
        Favorites {
            limit,
            fav_type,
            query,
        } => match query::q_favorites(db, limit, fav_type, query).await {
            Ok(v) => Response::ok(v),
            Err(e) => Response::err(e.to_string()),
        },
        Stats {
            chat,
            since,
            until,
            with_meta,
            debug_source,
        } => {
            match query::q_stats(db, &names_arc, &chat, since, until, with_meta, debug_source).await
            {
                Ok(v) => Response::ok(v),
                Err(e) => Response::err(e.to_string()),
            }
        }
        SnsNotifications {
            limit,
            since,
            until,
            include_read,
        } => {
            match query::q_sns_notifications(db, &names_arc, limit, since, until, include_read)
                .await
            {
                Ok(v) => Response::ok(v),
                Err(e) => Response::err(e.to_string()),
            }
        }
        SnsFeed {
            limit,
            since,
            until,
            user,
        } => match query::q_sns_feed(db, &names_arc, limit, since, until, user.as_deref()).await {
            Ok(v) => Response::ok(v),
            Err(e) => Response::err(e.to_string()),
        },
        SnsSearch {
            keyword,
            limit,
            since,
            until,
            user,
        } => {
            match query::q_sns_search(
                db,
                &names_arc,
                &keyword,
                limit,
                since,
                until,
                user.as_deref(),
            )
            .await
            {
                Ok(v) => Response::ok(v),
                Err(e) => Response::err(e.to_string()),
            }
        }
        Timeline {
            limit,
            offset,
            since,
            until,
            after_ts,
            msg_type,
            with_meta,
            debug_source,
        } => {
            match query::q_timeline(
                db,
                &names_arc,
                limit,
                offset,
                since,
                until,
                after_ts,
                msg_type,
                with_meta,
                debug_source,
            )
            .await
            {
                Ok(v) => Response::ok(v),
                Err(e) => Response::err(e.to_string()),
            }
        }
        ReloadConfig => match reload_config(db, names).await {
            Ok(v) => Response::ok(v),
            Err(e) => Response::err(e.to_string()),
        },
        BizArticles {
            limit,
            account,
            since,
            until,
            unread,
        } => {
            match query::q_biz_articles(db, &names_arc, limit, account, since, until, unread).await
            {
                Ok(v) => Response::ok(v),
                Err(e) => Response::err(e.to_string()),
            }
        }
        Attachments {
            chat,
            kinds,
            limit,
            offset,
            since,
            until,
            with_meta,
            debug_source,
        } => {
            match query::q_attachments(
                db,
                &names_arc,
                &chat,
                kinds,
                limit,
                offset,
                since,
                until,
                with_meta,
                debug_source,
            )
            .await
            {
                Ok(v) => Response::ok(v),
                Err(e) => Response::err(e.to_string()),
            }
        }
        Extract {
            attachment_id,
            output,
            overwrite,
        } => match query::q_extract(db, &names_arc, &attachment_id, &output, overwrite).await {
            Ok(v) => Response::ok(v),
            Err(e) => Response::err(e.to_string()),
        },
    }
}

/// 重新加载 all_keys.json，并刷新 Names（msg_db_keys / contact 显示名）。
async fn reload_config(
    db: &DbCache,
    names: &tokio::sync::RwLock<Arc<Names>>,
) -> Result<serde_json::Value> {
    use super::{collect_db_keys, extract_keys, is_biz_msg_db_key, is_msg_db_key};
    use crate::config;

    let cfg = config::load_config()?;
    let keys_content = tokio::fs::read_to_string(&cfg.keys_file)
        .await
        .map_err(|e| anyhow::anyhow!("读取密钥文件 {:?} 失败: {}", cfg.keys_file, e))?;
    let keys_raw: serde_json::Value = serde_json::from_str(&keys_content)?;
    let all_keys = extract_keys(&keys_raw);
    let key_count = all_keys.len();
    db.replace_keys(all_keys.clone()).await;

    let msg_db_keys = collect_db_keys(&all_keys, is_msg_db_key);
    let biz_msg_db_keys = collect_db_keys(&all_keys, is_biz_msg_db_key);

    let names_raw = super::query::load_names(db).await.unwrap_or_else(|e| {
        eprintln!("[server] reload: 加载联系人失败: {}", e);
        Names {
            map: Default::default(),
            md5_to_uname: Default::default(),
            msg_db_keys: Vec::new(),
            biz_msg_db_keys: Vec::new(),
            verify_flags: Default::default(),
        }
    });
    let mut new_names = names_raw;
    new_names.msg_db_keys = msg_db_keys.clone();
    new_names.biz_msg_db_keys = biz_msg_db_keys;
    let contact_count = new_names.map.len();
    {
        let mut guard = names.write().await;
        *guard = Arc::new(new_names);
    }

    eprintln!(
        "[server] ReloadConfig: keys={} msg_shards={} contacts={}",
        key_count,
        msg_db_keys.len(),
        contact_count
    );

    Ok(serde_json::json!({
        "reloaded": true,
        "keys": key_count,
        "msg_shards": msg_db_keys.len(),
        "contacts": contact_count,
    }))
}

#[cfg(test)]
mod incremental_tests {
    use super::*;
    use serde_json::{json, Value};

    #[tokio::test(flavor = "multi_thread")]
    async fn poll_keeps_all_rows_at_same_timestamp() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("wx-poll-test-{}-{nonce}", std::process::id()));
        let shard = "message/message_0.db";
        let db_dir = root.join("db_storage");
        std::fs::create_dir_all(db_dir.join("message")).unwrap();
        let key = "12".repeat(32);
        let conn = rusqlite::Connection::open(db_dir.join(shard)).unwrap();
        let chat = "fixture";
        let table = format!("Msg_{:x}", md5::compute(chat));
        conn.execute_batch(&format!(
            "PRAGMA key = \"x'{key}'\";
            CREATE TABLE [{table}] (
                local_id INTEGER PRIMARY KEY AUTOINCREMENT, server_id INTEGER,
                local_type INTEGER, create_time INTEGER, real_sender_id INTEGER,
                message_content TEXT, WCDB_CT_message_content INTEGER
            );
            INSERT INTO [{table}] VALUES
                (1, 101, 1, 200, 0, 'first', 0),
                (2, 102, 1, 200, 0, 'second', 0),
                (3, NULL, 1, 200, 0, 'third', 0);"
        ))
        .unwrap();
        drop(conn);

        let db = DbCache::with_dirs(
            db_dir.clone(),
            root.join("cache"),
            root.join("mtimes.json"),
            [(shard.to_string(), key.clone())].into(),
        )
        .await
        .unwrap();
        let names = tokio::sync::RwLock::new(Arc::new(Names {
            map: Default::default(),
            md5_to_uname: [(table[4..].to_string(), chat.to_string())].into(),
            msg_db_keys: vec![shard.into()],
            biz_msg_db_keys: vec![],
            verify_flags: Default::default(),
        }));
        let mut start = json!({"from_time":{"since":199,"per_chat":{}}});
        let mut third_id = Value::Null;
        for (index, message) in ["first", "second", "third"].into_iter().enumerate() {
            let req = serde_json::from_value(json!({
                "cmd":"poll_messages", "start":start, "limit":1
            }))
            .expect("daemon accepts incremental polling");
            let response = dispatch(req, &db, &names).await;
            assert!(response.ok, "{:?}", response.error);
            assert_eq!(response.data["messages"][0]["content"], message);
            assert_eq!(response.data["has_more"], index < 2);
            if index == 2 {
                third_id = response.data["messages"][0]["event_id"].clone();
            }
            start = json!({"resume":response.data["next_state"]});
        }
        let latest_checkpoint = start["resume"].clone();
        let conn = rusqlite::Connection::open(db_dir.join(shard)).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA key = \"x'{key}'\";
             UPDATE [{table}] SET server_id=103, create_time=202 WHERE local_id=3;
             INSERT INTO [{table}] VALUES (4, 104, 1, 198, 0, 'late', 0);"
        ))
        .unwrap();
        let request = serde_json::from_value(json!({
            "cmd":"poll_messages", "start":start, "limit":1
        }))
        .unwrap();
        let late = dispatch(request, &db, &names).await;
        assert_eq!(late.data["messages"][0]["content"], "late");
        let request = serde_json::from_value(json!({
            "cmd":"backfill_messages",
            "range":{"since":198,"until":198,"chat":"fixture"},
            "cursor":null,"limit":1
        }))
        .unwrap();
        let backfill = dispatch(request, &db, &names).await;
        assert!(backfill.ok, "{:?}", backfill.error);
        assert_eq!(
            backfill.data["messages"][0]["event_id"],
            late.data["messages"][0]["event_id"]
        );
        assert_eq!(backfill.data["has_more"], false);
        assert_eq!(backfill.data["coverage"]["cursor_gaps"], json!([]));

        let request = serde_json::from_value(json!({
            "cmd":"backfill_messages",
            "range":{"since":202,"until":202,"chat":"fixture"},
            "cursor":null,"limit":1
        }))
        .unwrap();
        let acknowledged = dispatch(request, &db, &names).await;
        assert_eq!(acknowledged.data["messages"][0]["event_id"], third_id);

        {
            let mut guard = names.write().await;
            Arc::make_mut(&mut guard)
                .map
                .insert("fixture".into(), "alias".into());
        }
        let range = json!({"since":200,"until":200,"chat":"alias"});
        let request = serde_json::from_value(json!({
            "cmd":"backfill_messages", "range":range, "cursor":null, "limit":1
        }))
        .unwrap();
        let alias = dispatch(request, &db, &names).await;
        assert!(alias.ok, "{:?}", alias.error);
        assert_eq!(alias.data["messages"][0]["content"], "first");
        {
            let mut guard = names.write().await;
            let names = Arc::make_mut(&mut guard);
            names.map.clear();
            names.map.insert("other_user".into(), "alias".into());
        }
        let request = serde_json::from_value(json!({
            "cmd":"backfill_messages", "range":range, "cursor":alias.data["next_state"], "limit":1
        }))
        .unwrap();
        let through_rename = dispatch(request, &db, &names).await;
        assert!(through_rename.ok, "{:?}", through_rename.error);
        assert_eq!(through_rename.data["messages"][0]["content"], "second");

        conn.execute_batch(&format!("DELETE FROM [{table}] WHERE local_id=3"))
            .unwrap();
        drop(conn);
        let request = serde_json::from_value(json!({
            "cmd":"poll_messages", "start":{"resume":latest_checkpoint}, "limit":1
        }))
        .unwrap();
        let gap = dispatch(request, &db, &names).await;
        assert_eq!(gap.data["messages"], json!([]));
        assert_eq!(
            gap.data["coverage"]["cursor_gaps"],
            json!([format!("{shard}/{table}")])
        );
        assert_eq!(gap.data["next_state"], latest_checkpoint);
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }
}
