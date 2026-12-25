# Offline reliability checks

Run from the source checkout. No step below needs Telegram credentials, a real chat, an OMP session, or a running daemon.

| Question | Check | What it cannot tell you |
| --- | --- | --- |
| Will the configuration parse without silently ignoring a setting? | Use the built binary with `--lint -c PATH`. This resolves the configured local executable but does no runtime preparation. | Whether the runtime can write, authenticate, or connect. |
| Are retained deliveries backing up? | `python3 tools/ops/queue_report.py DB --json --fail-on-attention` separates scheduled retries, overdue pending entries and recent failures/uncertainty. | Whether a specific message was delivered. A delay is not permission to replay a task. |
| Does a slow preview still disappear after local completion? | `just test -run '^TestReaderAheadLocalCompletionCleansEveryLatePreview$' -count=12` | Delivery from a real Telegram client. The transport is synthetic. |
| Does the direct worker receive its parent's death signal? | On Linux, `just test -run '^TestParentDeathSignalsDirectChild$' -count=5` exercises both RPC and ACP. | Containment of a complete descendant tree. The service does not promise that. |

The plain-text report uses UTC, counts and short next steps without color or terminal controls. Use `--json` for automation; field names and exit codes do not depend on the display. A clean snapshot is not a connectivity test.

## Implementation decisions

- **Database reads.** The [SQLite URI documentation](https://sqlite.org/uri.html) distinguishes read-only access from immutable mode. The report uses `mode=ro`, not `immutable=1`: an active [WAL database](https://sqlite.org/wal.html) changes. A single [read transaction](https://sqlite.org/isolation.html) spans both queues. The [Python SQLite authorizer](https://docs.python.org/3/library/sqlite3.html#sqlite3.Connection.set_authorizer) restricts report queries to state/timing columns. The reader never selects payloads, chat IDs, or paths. Schemas 28 and 29; JSON report version 2 includes aged in-flight and all retained uncertainty counts. Aggregate figures still disclose volumes and should be shared deliberately.
- **UI ownership.** A presentation epoch owns its button and message IDs. The same inbox can be accepted while its previous initial send is still waiting for an ID. Rebuilding that inbox preserves its shared replacement boundary but not those old controls. Both late identities must obey the boundary, in either order. A genuinely different inbox must not inherit it. The existing [Go mutex](https://pkg.go.dev/sync#Mutex) serializes recording an identity and assigning its replacement. Failure to commit a terminal result is not a deletion authorization. Schema 29 records explicit UI-only completion/cancellation in the same transaction as terminal state and preview retirement. Late identities are registered with their known replacement boundary transactionally, and a durable UI receipt survives restart. A known uncertain result or ordinary terminal row is never sufficient authorization to discard an unretired preview.
- **Linux fixture cleanup.** A [child subreaper](https://man7.org/linux/man-pages/man2/PR_SET_CHILD_SUBREAPER.2const.html) can wait for orphaned descendants it adopts; that is not automatic termination. The per-thread [children file](https://man7.org/linux/man-pages/man5/proc_tid_children.5.html) depends on kernel configuration and is not a robust inventory. Each synthetic family now observes a release marker in its own temporary directory, then the controller checks [wait semantics](https://man7.org/linux/man-pages/man2/wait.2.html) until it has no children. The test still independently requires the real direct child to die of SIGTERM **before** releasing the remaining fixture processes. No production process is discovered or signaled by this cleanup.

## 中文摘要

- 配置预检不写入目录或扩展, 也不验证网络和身份认证.
- 只读队列报告使用同一快照, 只汇总状态与时间. 等待时间长不表示可以重发.
- 同一任务在 RPC 确认前后可以收到两个预览回执. 两个回执共享替换边界, 但不复用旧按钮或消息标识.
- Linux 测试只保证直接子进程收到终止信号. 其余测试子进程通过专用临时目录协作退出并由控制器回收, 不表示生产环境具备完整进程树隔离.
