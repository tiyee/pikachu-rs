# MySQL 兼容性实测 · pikachu-rs

## mysql-canal 3.0.1 与 mysql-replication 3.0.1 升级回归

2026-12-19，从升级依赖后的工作区源码构建 Linux/amd64 镜像。全部 9 条默认发行系列各测一个版本，另对 MySQL 26.10.0 关闭 GTID 和校验和复测。10 组配置均采用 ROW 和 MINIMAL，**350 项通过，0 项跳过**。[逐项结果与镜像摘要](mysql-compatibility-results-3.0.1.json)

| MySQL 版本 | GTID | 校验和 | 通过 |
| --- | --- | --- | ---: |
| 5.7.44、8.0.46、8.1.0、8.2.0、8.3.0、8.4.13、9.0.1、9.7.4、26.10.0 | ON | CRC32 | 315/315 |
| 26.10.0 | OFF | NONE | 35/35 |

回归覆盖保存点回滚、跳过停机导入、主键更新和显式 NULL。为保持 webhook 的 `primary_id` 为单个值，服务继续在订阅前拒绝复合主键表。MySQL 8.4.13 另行通过 HTTP 冒烟测试，验证重试复用请求体和幂等键、耗尽重试后继续投递，以及重启跳过停机写入。

## mysql-canal 2.2.1 升级回归

2026-11-19，在 Linux/amd64 上从当前源码构建 Docker 镜像。MySQL 5.7.44 和 26.10.0 均使用 ROW、MINIMAL、GTID ON 和 CRC32，各通过 35/35 项，覆盖保存点回滚、停机导入、主键更新和显式 NULL。MySQL 8.4.13 另行通过 HTTP 重试与耗尽重试后继续投递的冒烟测试。[两组矩阵的逐项结果与镜像摘要](mysql-compatibility-results-2.2.1.json)

## mysql-canal 2.2.0 完整矩阵

2026-11-06，使用 Linux/amd64 Docker 镜像、crates.io 的 `mysql-canal 2.2.0` 和官方 MySQL Community Server 实测。9 条原生发行系列、14 个具体版本共运行 15 组配置，每组 35 个场景，**525 项符合预期，0 项跳过**。其中 MySQL 26.10.0 分别在开启和关闭 GTID 的配置下通过全部用例。[逐项结果、镜像摘要和保存点取证](mysql-compatibility-results-2.2.0.json)

### 版本矩阵

版本取自 `SELECT VERSION()`。每组均核实服务端采用 ROW、MINIMAL 及指定的 GTID 和校验和设置。订阅账号与写入测试数据的账号分离，接收端对每次 webhook 返回 HTTP 204。支持的 MySQL 26 系列以 2.2.0 注册的 **26.10** 为界。[上游默认版本注册表](https://github.com/tiyee/mysql-cdc-rs/blob/v2.2.0/crates/mysql-canal/src/protocol/mysql/version.rs)

| 实际 MySQL 版本 | GTID | binlog 校验和 | 符合预期 |
| --- | --- | --- | ---: |
| 26.10.0 | ON | CRC32 | 35/35 |
| 5.7.44-log | ON | CRC32 | 35/35 |
| 8.0.46 | ON | CRC32 | 35/35 |
| 8.1.0 | ON | CRC32 | 35/35 |
| 8.2.0 | ON | CRC32 | 35/35 |
| 8.3.0 | ON | CRC32 | 35/35 |
| 8.4.13 | ON | CRC32 | 35/35 |
| 9.0.1 | ON | CRC32 | 35/35 |
| 9.7.4 | ON | CRC32 | 35/35 |
| 26.10.0 | OFF | NONE | 35/35 |
| 5.7.22-log | OFF | NONE | 35/35 |
| 8.0.11 | OFF | NONE | 35/35 |
| 8.0.28 | OFF | NONE | 35/35 |
| 8.4.0 | OFF | NONE | 35/35 |
| 9.7.0 | OFF | NONE | 35/35 |

### 验证了什么

- **写入与投递**　断言 INSERT、UPDATE、DELETE、UPSERT、REPLACE、触发器、160 行批量写入、服务端 LOAD DATA INFILE、跨库过滤、同表多任务和 binlog 轮转的回调。
- **MINIMAL 载荷**　显式 NULL 与缺失列分别校验，同时覆盖主键更新、大整数、精确 DECIMAL、文本主键、utf8mb4、二进制、日期时间、JSON 等字段。
- **事务**　普通提交、整笔回滚、保存点回滚、同名保存点重用、嵌套及 RELEASE SAVEPOINT 都要求准确投递最终保留的行，后续事务的标记也必须送达。在 5.7.44 和 26.10.0 的独立取证中，源库保留 151、撤销 152，接收端收到 151 和下一笔事务的 153。26.10.0 的这笔保存点事务还使用了 GTID 标签 `canal22`。[CDC-001 的历史与处理边界](mysql-canal-issues.md)
- **停机导入**　停止消费者，在停机期间提交 16 行，启动同一容器后只收到新写入。
- **保护行为**　每组包含 9 个预期报错退出的场景，分别为 5 类 DDL、FULL 行镜像、无主键、复合主键和事务超过内存预算。测试检查具体错误及投递边界；超限事务必须零部分投递。

## 复测

在 Linux/amd64 Docker 主机上从当前源码构建镜像，再选择要运行的测试。测试器启动独立网络和临时 MySQL，核对源库与回调后清理容器及数据卷。

```sh
docker build -t pikachu-rs:matrix .
# 仅测 MySQL 26.10
python3 tests/mysql_matrix.py --image pikachu-rs:matrix --versions 26.10.0 --output /tmp/mysql-26.json
# 每个已注册系列各测一个版本
python3 tests/mysql_matrix.py --image pikachu-rs:matrix --output /tmp/mysql-series.json
# 关闭 GTID 和校验和的补充测试
python3 tests/mysql_matrix.py --image pikachu-rs:matrix --gtid OFF --checksum NONE \
  --versions 26.10.0 5.7.22 8.0.11 8.0.28 8.4.0 9.7.0 --output /tmp/mysql-patches.json
```

2.1.0 数据和旧版保存点退出的取证保留在[历史报告](mysql-compatibility-2.1.0.md)中。
