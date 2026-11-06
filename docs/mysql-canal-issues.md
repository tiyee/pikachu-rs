# mysql-canal 兼容性问题记录

## CDC-001 · 含 SAVEPOINT 的 InnoDB 事务导致订阅退出

**当前状态**　普通 InnoDB 保存点场景已在 `mysql-canal 2.2.0` 修复。产品回归同时核对已提交行、已撤销行和下一笔事务的回调。[2.2.0 实库验证](mysql-compatibility.md)

**影响版本**　`pikachu-rs 0.1.0` / `mysql-canal 2.1.0`。当时测试的 13 个 MySQL 版本均复现此问题。[2.1.0 历史报告](mysql-compatibility-2.1.0.md)

**复现**　在运行消费者前创建表，并配置任务订阅该表的 INSERT。上游使用 InnoDB、ROW 和 MINIMAL。消费者就绪后，在同一 MySQL 会话执行：

```sql
START TRANSACTION;
INSERT INTO items (id, note, qty) VALUES (151, 'keep', 3);
SAVEPOINT s1;
INSERT INTO items (id, note, qty) VALUES (152, 'discard', 3);
ROLLBACK TO SAVEPOINT s1;
COMMIT;
```

**预期**　数据库提交 151、撤销 152。消费者应投递 151 的 INSERT 并继续订阅。

**2.1.0 实测**　消费者收到 binlog 中的保存点语句时退出。这笔事务的两行都没有发送到 webhook，后续标记行也没有送达。普通 COMMIT 与整笔 ROLLBACK 的用例独立通过。关键报错如下：

```text
pikachu-rs: DDL/statement encountered; stop and migrate the schema snapshot: SAVEPOINT `s1`
```

在 5.7.44 和 9.7.4 上又独立读取了源库和 binlog。两次都只查到 `151 / keep`。从事务起点读到的事件顺序均为 `Gtid → BEGIN → Table_map → Write_rows → SAVEPOINT → Xid(COMMIT)`；CDC 退出码为 1，接收端收到 0 个请求。[两次取证的事件位置和原始错误](mysql-compatibility-results.json)

**2.1.0 的运行影响**　进程退出后，Compose 按重启策略重新启动，并取新的当前位点。在新起点前已经提交的变更会跳过。对必须送达的通知，需核对这一窗口的业务写入并处理缺口。

**2.2.0 的处理边界**　如果 MySQL 已从 InnoDB 事务的 binlog 缓存中截掉回滚行，Canal 会识别记录在日志中的 `SAVEPOINT` 和 `RELEASE SAVEPOINT` 标记，在 COMMIT 后交付保留行。如果日志中实际保留了显式 `ROLLBACK TO`（例如某些涉及非事务表的事务），Canal 仍会以 `Error::Statement` 停止交付。区分这两种情况需要看 binlog 中的事件。[2.2.0 的 QUERY 解析](https://github.com/tiyee/mysql-cdc-rs/blob/v2.2.0/crates/mysql-canal/src/protocol/mysql/events/parser.rs) · [MySQL 9.7.4 的事务缓存处理](https://github.com/mysql/mysql-server/blob/mysql-9.7.4/sql/binlog.cc#L2949-L3038)

回归入口为 [savepoint 与 savepoint_nested_release 用例](../tests/mysql_operations.py)。两组用例都要求最终回调的主键、字段与顺序正确，且后续事务的标记继续送达。
