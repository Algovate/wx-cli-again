#![cfg(unix)]

use std::fs;
use std::io::{BufRead, BufReader};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection};
use serde_json::{json, Value};

struct TestRoot(PathBuf);

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wx(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_wx"));
    command
        .current_dir(root)
        .env("HOME", root)
        .env_remove("SUDO_USER")
        .env_remove("WX_DAEMON_MODE");
    command
}

fn start_daemon(root: &Path) -> Running {
    let daemon = Running(
        wx(root)
            .env("WX_DAEMON_MODE", "1")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while UnixStream::connect(root.join(".wx-cli/daemon.sock")).is_err() {
        assert!(Instant::now() < deadline, "daemon startup timed out");
        std::thread::sleep(Duration::from_millis(30));
    }
    daemon
}

fn checked_output(root: &Path, args: &[&str]) -> Vec<u8> {
    let output = wx(root).args(args).output().unwrap();
    assert!(
        output.status.success(),
        "wx {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn write_config(root: &Path, config: &Value, filename: &str) {
    fs::write(root.join(filename), serde_json::to_vec(config).unwrap()).unwrap();
}

fn message_db(root: &Path, shard: &str, key: &str, table: &str) -> Connection {
    let path = root.join("db_storage").join(shard);
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(&format!(
        "PRAGMA key = \"x'{key}'\";
        CREATE TABLE Name2Id(user_name TEXT);
        INSERT INTO Name2Id VALUES ('fixture');
        CREATE TABLE [{table}] (
            local_id INTEGER PRIMARY KEY AUTOINCREMENT,
            server_id INTEGER, local_type INTEGER, create_time INTEGER, real_sender_id INTEGER,
            message_content TEXT, WCDB_CT_message_content INTEGER
        );"
    ))
    .unwrap();
    conn
}

fn message(conn: &Connection, table: &str, time: i64, content: &str) {
    conn.execute(
        &format!("INSERT INTO [{table}] VALUES (NULL, NULL, 1, ?1, 0, ?2, 0)"),
        params![time, content],
    )
    .unwrap();
}

fn json_lines(stdout: &[u8]) -> Vec<Value> {
    BufReader::new(stdout)
        .lines()
        .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
        .collect()
}

#[test]
fn cli_migrates_recovers_shards_drains_watch_and_backfills_independently() {
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    // Keep the Unix socket path within sockaddr_un limits on macOS.
    let root = TestRoot(PathBuf::from(format!(
        "/tmp/wx-it-{}-{}",
        std::process::id(),
        nonce.subsec_nanos()
    )));
    fs::create_dir_all(root.0.join("db_storage/message")).unwrap();
    fs::create_dir_all(root.0.join(".wx-cli")).unwrap();
    let table = format!("Msg_{:x}", md5::compute("fixture"));
    let ts = 1_800_000_000_i64;
    let first_shard = "message/message_0.db";
    let second_shard = "message/message_1.db";
    let key = "12".repeat(32);
    write_config(
        &root.0,
        &json!({"db_dir": root.0.join("db_storage")}),
        "config.json",
    );
    write_config(&root.0, &json!({first_shard: key}), "all_keys.json");
    let first = message_db(&root.0, first_shard, &key, &table);
    let second = message_db(&root.0, second_shard, &key, &table);
    message(&first, &table, ts, "first");
    message(&first, &table, ts, "second");
    message(&second, &table, ts, "previously unreadable");
    let v1 = json!({"sessions":{"fixture": ts}});
    write_config(&root.0, &v1, ".wx-cli/last_check.json");
    write_config(&root.0, &v1, ".wx-cli/watch_state.json");

    let daemon = start_daemon(&root.0);
    let run_new = || {
        serde_json::from_slice::<Value>(&checked_output(
            &root.0,
            &["new-messages", "-n", "1", "--json"],
        ))
        .unwrap()
    };
    let page_one = run_new();
    assert_eq!(page_one["messages"][0]["content"], "first");
    assert_eq!(page_one["has_more"], true);
    assert_eq!(
        page_one["meta"]["coverage"]["unknown_shards"],
        json!([second_shard])
    );
    let page_two = run_new();
    assert_eq!(page_two["messages"][0]["content"], "second");
    assert_eq!(page_two["has_more"], false);

    let mut watch = Running(
        wx(&root.0)
            .args(["watch", "--interval", "10000", "-n", "1", "--jsonl"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let stdout = watch.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let watched_first: Value =
        serde_json::from_str(&rx.recv_timeout(Duration::from_secs(5)).unwrap()).unwrap();
    let watched_second: Value =
        serde_json::from_str(&rx.recv_timeout(Duration::from_secs(5)).unwrap()).unwrap();
    assert_eq!(
        watched_first["event_id"],
        page_one["messages"][0]["event_id"]
    );
    assert_eq!(
        watched_second["event_id"],
        page_two["messages"][0]["event_id"]
    );
    drop(watch);
    reader.join().unwrap();

    let time = ts.to_string();
    let backfill_args = [
        "backfill", "--since", &time, "--until", &time, "-n", "1", "--jsonl",
    ];
    let partial = wx(&root.0).args(backfill_args).output().unwrap();
    assert!(!partial.status.success());
    assert_eq!(json_lines(&partial.stdout).len(), 2);

    drop(daemon);
    fs::remove_file(root.0.join(".wx-cli/daemon.sock")).unwrap();
    write_config(
        &root.0,
        &json!({first_shard: key, second_shard: key}),
        "all_keys.json",
    );
    let _daemon = start_daemon(&root.0);
    let restored = run_new();
    assert_eq!(restored["messages"][0]["content"], "previously unreadable");
    assert_eq!(restored["meta"]["coverage"]["unknown_shards"], json!([]));
    let resumed = json_lines(&checked_output(&root.0, &backfill_args));
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0]["event_id"], restored["messages"][0]["event_id"]);
    assert_ne!(resumed[0]["event_id"], page_one["messages"][0]["event_id"]);
    assert_eq!(run_new()["count"], 0);
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(root.0.join(".wx-cli/last_check.json")).unwrap())
            .unwrap(),
        v1
    );

    drop(first);
    let source = root.0.join("db_storage").join(first_shard);
    let replacement = source.with_extension("replacement");
    fs::copy(&source, &replacement).unwrap();
    fs::rename(&replacement, &source).unwrap();
    let replaced = run_new();
    assert_eq!(replaced["count"], 0);
    assert_eq!(
        replaced["meta"]["coverage"]["cursor_gaps"],
        json!([format!("{first_shard}/{table}")])
    );

    // The retained v1 state has a later cursor for the same chat on account A.
    // It must not hide rows on a second account.
    drop(_daemon);
    fs::remove_file(root.0.join(".wx-cli/daemon.sock")).unwrap();
    let account_b = root.0.join("account-b");
    fs::create_dir_all(account_b.join("db_storage/message")).unwrap();
    let other = message_db(&account_b, first_shard, &key, &table);
    message(&other, &table, chrono::Utc::now().timestamp(), "account B");
    write_config(
        &root.0,
        &json!({"db_dir": account_b.join("db_storage")}),
        "config.json",
    );
    write_config(&root.0, &json!({first_shard:key}), "all_keys.json");
    let _account_b_daemon = start_daemon(&root.0);
    assert_eq!(run_new()["messages"][0]["content"], "account B");
}

#[test]
fn watch_retries_a_dropped_ipc_response_and_keeps_the_start() {
    use std::io::Write;
    use std::os::unix::net::UnixListener;

    let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let root = TestRoot(PathBuf::from(format!(
        "/tmp/wx-retry-{}-{}",
        std::process::id(),
        nonce.subsec_nanos()
    )));
    fs::create_dir_all(root.0.join("db_storage")).unwrap();
    fs::create_dir_all(root.0.join(".wx-cli")).unwrap();
    write_config(
        &root.0,
        &json!({"db_dir": root.0.join("db_storage")}),
        "config.json",
    );
    let listener = UnixListener::bind(root.0.join(".wx-cli/daemon.sock")).unwrap();
    listener.set_nonblocking(true).unwrap();
    let state_dir = root.0.join(".wx-cli/state");
    let fake = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut first_start = None;
        loop {
            let (mut client, _) = match listener.accept() {
                Ok(conn) => conn,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "poll retry timed out");
                    std::thread::sleep(Duration::from_millis(20));
                    continue;
                }
                Err(error) => panic!("{error}"),
            };
            client
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut line = String::new();
            BufReader::new(&client).read_line(&mut line).unwrap();
            let request: Value = serde_json::from_str(&line).unwrap();
            if request["cmd"] == "ping" {
                client.write_all(b"{\"ok\":true,\"pong\":true}\n").unwrap();
                continue;
            }
            assert_eq!(request["cmd"], "poll_messages");
            if first_start.is_none() {
                first_start = Some(request["start"].clone());
                continue; // Disconnect after receiving the request, before replying.
            }
            assert_eq!(first_start.as_ref(), Some(&request["start"]));
            let account = fs::read_dir(state_dir)
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .file_name();
            let response = json!({
                "ok":true, "messages":[{"content":"retried","event_id":"test-event"}],
                "next_state":{"version":2,"account":account.to_str().unwrap(),"since":100,
                              "per_chat":{},"range":null,"sources":{}},
                "coverage":{"unknown_shards":[],"unreadable_sources":[],"cursor_gaps":[]},
                "has_more":false,"meta":{}
            });
            writeln!(client, "{response}").unwrap();
            break;
        }
    });
    let mut watch = Running(
        wx(&root.0)
            .args(["watch", "--interval", "200", "--jsonl"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let stdout = watch.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let _ = tx.send(BufReader::new(stdout).lines().next().transpose());
    });
    let output = rx
        .recv_timeout(Duration::from_secs(6))
        .unwrap()
        .unwrap()
        .unwrap();
    drop(watch);
    fake.join().unwrap();
    reader.join().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&output).unwrap()["event_id"],
        "test-event"
    );
}
