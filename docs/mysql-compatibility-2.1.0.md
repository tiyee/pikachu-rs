# 历史兼容性实测 · pikachu-rs 0.1.0 / mysql-canal 2.1.0

使用交付的 `pikachu-rs 0.1.0` Linux/amd64 镜像、crates.io 锁定的 `mysql-canal 2.1.0` 和官方 MySQL Community Server 容器实测。覆盖默认版本适配器的 8 条发行系列，另取其中 5 个较早补丁。每个补丁执行 34 个场景，合计 **429 项符合预期、13 项复现同一个 SAVEPOINT 限制、0 项跳过**。[逐实例原始结果和 binlog 取证](mysql-compatibility-results.json)

## 版本矩阵

服务端版本取自 `SELECT VERSION()`。所有实例均使用 InnoDB、ROW 和 MINIMAL。前 8 行以开启 GTID、使用 CRC32 校验和运行；后 5 行覆盖关闭 GTID 和校验和的配置。每个实例单独创建数据库、消费者和 HTTP 接收端，接收端对回调返回 204。

| 实际 MySQL 版本 | GTID | binlog 校验和 | 符合预期 / 34 | 已知限制 |
| --- | --- | --- | ---: | --- |
| 5.7.44-log | ON | CRC32 | 33 | SAVEPOINT |
| 8.0.46 | ON | CRC32 | 33 | SAVEPOINT |
| 8.1.0 | ON | CRC32 | 33 | SAVEPOINT |
| 8.2.0 | ON | CRC32 | 33 | SAVEPOINT |
| 8.3.0 | ON | CRC32 | 33 | SAVEPOINT |
| 8.4.13 | ON | CRC32 | 33 | SAVEPOINT |
| 9.0.1 | ON | CRC32 | 33 | SAVEPOINT |
| 9.7.4 | ON | CRC32 | 33 | SAVEPOINT |
| 5.7.22-log | OFF | NONE | 33 | SAVEPOINT |
| 8.0.11 | OFF | NONE | 33 | SAVEPOINT |
| 8.0.28 | OFF | NONE | 33 | SAVEPOINT |
| 8.4.0 | OFF | NONE | 33 | SAVEPOINT |
| 9.7.0 | OFF | NONE | 33 | SAVEPOINT |

## 操作和结果

- **行变更**　核对单行与多行 INSERT、批量 UPDATE/DELETE、主键更新、无匹配行、无值变化的 UPDATE、INSERT IGNORE、INSERT SELECT、UPSERT、REPLACE 和触发器产生的实际回调。
- **MINIMAL 与类型**　分别断言缺失字段和显式 SQL NULL；核对有符号和无符号 BIGINT 边界、精确 DECIMAL、文本主键、utf8mb4、二进制、JSON、BIT、ENUM/SET、YEAR 及日期时间在当前 webhook 契约下的值。
- **事务与路由**　验证事务内多次写入提交、整笔回滚、跨库同名表过滤、表和事件过滤、一行投递到两个任务，以及 binlog 轮转后继续订阅。测试使用单个投递 worker，并用后续已提交标记行界定各组回调的结束位置。
- **导入和重启**　运行中分别验证 160 行 INSERT 和服务端 `LOAD DATA INFILE` 导入。另一个用例停止消费者，在停机窗口提交 16 行，启动**同一容器**后仅收到重启后的新写入。较早 8.0 官方镜像默认限制服务端文件访问，复测为一次性 MySQL 容器挂载私有导入目录；CDC 账号使用与部署文档相同的订阅权限。
- **9 个保护行为**　5 类 DDL（ALTER、RENAME、TRUNCATE、DROP、其他数据库的 CREATE）触发预期退出。ALTER 后重启可以读取新增列。另 4 项分别核对 FULL 行镜像、缺失主键、复合主键和事务超过内存上限时的错误；超限事务零部分投递。这 9 项计入“符合预期”，表示错误处理正确。
- **已知事务限制**　所有测试补丁都在读到 `SAVEPOINT s1` 时退出。在 5.7.44 和 9.7.4 的独立复现中，数据库实际保留 151、撤销 152，而这笔事务的 webhook 数为 0。重启从当时的最新位点开始。[复现 SQL、诊断和待修复记录](mysql-canal-issues.md)

## 当时使用的复测命令

以下命令及保存点分类对应 0.1.0 的镜像和测试脚本。当前版本见[兼容性报告](mysql-compatibility.md)。

在有 Docker 的 Linux/amd64 主机、从仓库根目录运行。测试使用独立的内部网络和临时数据卷，默认顺序运行以控制资源占用，完成后移除容器及卷。输入镜像需已构建或已加载。

```sh
docker load -i target/docker/pikachu-rs-0.1.0-linux-amd64.tar
python3 tests/mysql_matrix.py --image pikachu-rs:local --output /tmp/mysql-series.json
python3 tests/mysql_matrix.py --image pikachu-rs:local --gtid OFF --checksum NONE \
  --versions 5.7.22 8.0.11 8.0.28 8.4.0 9.7.0 --output /tmp/mysql-patches.json
```

测试器将准确匹配并核实零部分投递的保存点错误记为 `unsupported`。其他异常、超时或跳过会让命令以非零状态结束。可在 GitHub Actions 手动运行 **MySQL compatibility**，下载本次运行的 JSON 结果。
