# wx-cli-again 可靠增量消息改造计划

> 按任务逐步实现，每个任务独立验证。使用 `executing-plans` 或 `subagent-driven-development` 执行，复选框用于记录进度。

**目标** 让 `wx new-messages` 和 `wx watch` 在分页、重启和分片恢复后继续读取消息，并提供可恢复的历史回补。

**架构** 保留 Rust CLI、现有 daemon 和本地 IPC。daemon 负责发现来源、分页和返回建议游标，CLI 持有各自的持久状态，并在输出成功后提交。历史回补复用消息读取逻辑和事件 ID，使用独立进度。

**技术栈** Rust、Clap、Serde、Tokio、rusqlite/SQLCipher、现有 Unix socket 和 Windows named pipe。

**规格** 本文件的全局约束和验收条件。以本地 `main` 的 `077a54c` 为审查基线，实施时以实际分支 HEAD 重新核对入口。

## 全局约束

- 本期覆盖现有微信 4.x 聊天分片，以及 macOS、Linux、Windows 的 CLI 状态管理。朋友圈、公众号、媒体与其它查询维持原有行为。
- `new-messages` 保留默认 YAML、`--json` 和现有字段。`watch` 保留单行摘要和 `--json` 批次数组。新机器输出通过显式的 `watch --jsonl` 开启，与 `--json` 互斥。
- 保留旧 `new_messages` IPC 请求供旧 CLI 调用。新 CLI 使用新增的 `poll_messages` 请求。旧 daemon 无法识别时，明确提示用同一版本重启 daemon，保留本地状态。禁止静默降级到有漏读行为的旧增量协议。
- stdout 写入并 flush 成功才提交游标。这个边界允许中断后重发，消费者用 `event_id` 去重。stdout flush 无法证明下游已处理。进程生命周期之外的消息仍受本地微信数据库保留期约束。
- v2 状态按账号隔离，`watch`、`new-messages` 和回补各自独立。状态只含定位和进度信息、无消息正文，默认诊断不输出绝对数据路径。状态损坏应报错并保留原文件。
- 技术验证使用授权的本地微信样本或合成 SQLite fixture。保留 `origin` 为 Algovate fork、`upstream` 用于跟踪更新。现有 `AGENTS.md` 的旧发布地址与实际 remote 不一致，发版前核对仓库和发布配置，计划期间无发布操作。

## 验收条件

1. 同一消息表内三条同秒消息，批次上限为 1 时依次返回三条。已存在的表补写一条更早时间的消息时，只要来源游标字段仍按插入递增，就可以读到。
2. 历史分片缺 key、暂时打不开或表读失败时，受影响范围的进度保持原值。恢复后继续读；来源已替换、游标锚点消失或顺序字段不可验证时，显示缺口并等待显式恢复。
3. `watch` 在 mtime 不变时也能拉完积压，并在短暂 IPC 错误后重试。输出失败、状态提交失败或进程在提交前退出时，从最后持久进度重来。
4. v1 中已有游标的会话从原游标对应的秒开始，边界记录允许重发。既有配置和两条命令的 CLI 形状仍可用。v1 状态无法证明更早数据完整，旧文件保留用于回退。损坏状态或账号不匹配不得被当成首次启动。
5. 回补覆盖两个时间端点，支持续跑。实时与回补扫描同一行得到同一事件 ID。无法覆盖的来源可被调用方识别，回补后实时游标原样保留。

## 任务 1 · 查证消息表顺序和来源身份

**涉及文件** `src/daemon/query.rs`、`src/daemon/mod.rs`、`src/daemon/shard_meta.rs`。产出记录在本计划实施结果中。

- [ ] 用脱敏 schema 样本确认各平台 `Msg_*` 表的 `local_id` 主键、插入分配规则及分片迁移行为。对一个增量写入样本检查新行 ID 是否总大于已读取 ID，同时记录是否有旧 ID 回填或复用。保留查询结果摘要，不保存聊天内容。
- [ ] 用合成数据复现当前同秒截断和迟到时间戳两类问题。覆盖不同分片同时有相同 `local_id`。
- [ ] 首选每个账号、相对分片、表单独维护递增 `local_id`。验证游标位置的行锚点和来源身份，生成 ID 时用版本化编码和已有 SHA-256，输入为账号标识、相对分片、表、行身份。锚点使用已验证的稳定行字段，避免绝对路径和正文。
- [ ] 若某类表无法证实存在可增量扫描的插入顺序，先将该类来源标为覆盖不完整，并记录支持矩阵。若常用消息表普遍无法满足，回到设计评审，决定是否需要区间重扫和持久去重。时间戳只用于过滤与显示排序。

## 任务 2 · 新增 daemon 分页协议

**涉及文件** `src/ipc.rs`、`src/daemon/server.rs`、`src/daemon/query.rs`。将增量查询放在 `src/daemon/incremental.rs` 并由 `src/daemon/mod.rs` 注册，复用已有连接、消息解码与群成员身份拼装。

**接口** `Request::PollMessages { start: PollStart, limit: usize, with_meta: bool, debug_source: bool }`。`PollStart` 包含 `Resume(CursorState)`、`FromTime { since: i64, per_chat: BTreeMap<String, i64> }`、`FromNow { started_at: i64 }`。新 daemon 返回 `PollPage { messages, next_state, has_more, coverage }`，每条消息带 `event_id`。`CursorState` 含 `version`、账号标识、初始时间边界和各来源的游标与锚点。`coverage` 报告 `unknown_shards`、`unreadable_sources` 和 `cursor_gaps`。

- [ ] 添加会失败的 DAO 测试 `poll_keeps_all_rows_at_same_timestamp`、`poll_reads_late_timestamp`、`poll_preserves_unreadable_source`、`poll_reports_replaced_source`。使用两个表或分片，并断言空页、完整页和缺口的区别。补旧 IPC 请求/响应快照测试。
- [ ] 从已知聊天分片和消息表枚举来源，使用 `session.db` 作命名、排序或性能提示。可读来源的覆盖判定由消息库自身决定。表内按已验证的插入顺序取数据，跨表合并时只比较各来源的队首，避免越过本表尚未返回的行。全局限额后，只为实际纳入输出的行推进游标。
- [ ] `has_more` 表示还有可继续读的行，可通过多取一条判定。暂不可读的分片通过 `coverage` 表达，避免 `watch` 因缺 key 一直空转。分片恢复后使用其原游标或初始边界。拒绝 `limit=0`。
- [ ] 验证 `cargo test --locked poll_`，并用包含多个冷分片的 fixture 记录空闲轮次与积压轮次的打开连接数。避免每轮逐会话重复打开同一分片；内存按页控制。

## 任务 3 · 接入两条 CLI 命令，迁移并持久化状态

**涉及文件** `src/cli/new_messages.rs`、`src/cli/watch.rs`、`src/cli/output.rs`、`src/cli/transport.rs`、`src/cli/mod.rs`。新增 `src/cli/incremental_state.rs` 管理加载、并发和写入。

- [ ] 为 `legacy_state_replays_boundary_second`、`failed_stdout_leaves_checkpoint`、`failed_commit_keeps_previous_file`、`concurrent_consumer_cannot_advance_same_state`、`watch_drains_without_mtime_change`、`watch_retries_ipc_error` 加测试。覆盖旧 `watch --json` 和新增 `--jsonl` 的输出形状。
- [ ] 保留 `last_check.json`、`watch_state.json`。首次加载从 v1 时间戳的包含边界读取，并对未记录会话沿用现有首次窗口策略。无旧状态时，`new-messages` 延续最近 24 小时的启动窗口；`watch` 对可读表建立启动快照，对暂不可读的来源保留启动时间作为恢复边界。记录覆盖缺口，并说明边界秒可能重读。
- [ ] 把 v2 状态放到 `~/.wx-cli/state/<account-id>/`。在加载、消费和提交期间持有同一账号、同一消费模式的进程锁。用同目录临时文件、同步与目标平台的原子替换提交。实际提交失败时退出或显式报错，保留上一份完整状态。为 Windows 替换已存在文件运行测试。
- [ ] `new-messages` 单次返回一页。`watch` 在 `has_more=true` 时立即续拉，空闲时按现有间隔轮询；mtime 只参与唤醒优化。IPC 暂时出错时带间隔重试。人类诊断走 stderr；JSONL 每条消息一行，覆盖缺口写到 stderr。`new-messages` 在现有响应上新增 `has_more` 和 `meta.coverage`，保留旧 `new_state` 的字段类型。
- [ ] 运行 `cargo test --locked`、`cargo check --locked`，以及仓库要求的 Linux 和 Windows target check。用模拟 daemon 从 CLI 入口核对分页、旧 daemon 提示、输出失败与重启复读。交互和跨平台行为需有实际运行记录。

## 任务 4 · 实现有边界的独立回补

**涉及文件** `src/ipc.rs`、`src/daemon/incremental.rs`、`src/daemon/server.rs`、`src/cli/mod.rs`、新增 `src/cli/backfill.rs`、`README.md`。

**接口** `Request::BackfillMessages { since: i64, until: i64, chat: Option<String>, cursor: Option<BackfillCursor>, limit: usize }` 返回与实时分页相同的消息和覆盖信息，另带独立的 `BackfillCursor`。该游标绑定范围、会话和账号，保存各来源的扫描位置以及可读来源首次扫描时的行上界。

- [ ] 加测试 `backfill_pages_across_all_sources`、`backfill_keeps_live_state_untouched`、`backfill_and_live_share_event_id`、`backfill_reports_incomplete_coverage`。Fixture 放超过 48 个会话及单会话超过 80 条的记录，并包含时间边界秒。
- [ ] 提供 `wx backfill --since <time> --until <time> [--chat <conversation>] [--limit <page-size>] [--jsonl]`。`--since`、`--until` 均必填且含边界。重复运行相同的标准化时间范围及会话过滤时按独立状态续跑。`--limit` 控制每页大小，命令可连续拉完。已完成的相同范围再次执行时从头生成一次新回补，未完成则续跑。读取复用任务 2 的分片枚举、行身份与分页逻辑，避免现有 `timeline` 的会话截断。缺分片无法完成时，保留可恢复状态并返回非零退出码。
- [ ] 文档覆盖旧状态升级、崩溃重发、缺 key、源替换、如何回补、以及 stdout 的交付边界。对比同一 SQLite fixture 的 SQL 计数与回补输出唯一事件数，检查实时状态文件字节完全相同。
- [ ] 在目标平台用可授权样本做升级演练。记录兼容性、覆盖范围和已知缺口，再决定 fork 的首个发布版本。

## 发布边界

任务 1–3 完成后即可交付第一版可靠增量，任务 4 独立交付回补。继续使用本地 IPC。文件监听优化、SSE、Webhook 和 Copilot 迁移另设里程碑，由实际接入方的需求决定。Wevent 保持维护模式，待回补和依赖它的消费者迁移验收后再评估归档。


## 实施记录

- 增量和回补只推进 SQLCipher 在线连接读取的已提交快照。原有查询继续保留解密缓存回退。
- 旧游标按文件迁移一次，每份文件绑定首次迁移它的账号。初始化边界先按账号持久化，首次提交中断时复用原始起点。
- 回补持久化已解析的会话 username。事件 ID 采用账号、分片、表、数据库盐和 local ID。源文件身份独立校验，发送确认更新 server ID 或时间不改变事件 ID。
- 合成 SQLCipher 数据验证了增量分页、跨账号状态隔离、缺分片恢复、回补隔离和别名变化。真实微信数据库的跨平台写入顺序仍需采样验证，原生 Windows 验证仍待运行。
