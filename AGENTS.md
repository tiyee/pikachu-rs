# pikachu-rs 仓库协作指南

本指南适用于整个仓库。pikachu-rs 是一个 Rust 服务，读取 MySQL 已提交的行变更，按任务配置投递到 HTTP(S) webhook。部署步骤和配置示例见 [README.md](README.md)。

## 修改代码时保留的行为

- **每次启动都从当前已提交位点订阅。** 启动时在同一个短暂全局读锁内取得表结构和位点，进度只保存在内存。用户依赖这个行为跳过停机期间的批量导入。验收时停止消费者、提交导入、启动同一容器，再写入一行；接收端应只看到重启后的新行。
- **按 ROW + MINIMAL 的实际镜像生成 JSON。** 只投递已经提交且匹配任务的行。缺失字段在 JSON 中省略，显式 SQL NULL 输出为 `null`。UPDATE 保留 `old_data`、`new_data`；修改主键时，`primary_id` 使用新值，旧主键保留在 `old_data`。
- **队列满时等待，回调失败按任务重试。** 同一次回调的各次尝试复用请求体和 `Idempotency-Key`。只接受 HTTP 2xx，禁止跟随重定向。耗尽重试后记录失败并继续。依赖回调顺序的测试使用 `worker_count: 1`。
- **沿用 `mysql-canal 2.2.1` 的默认版本注册。** 当前范围是 MySQL 5.7、8.0–8.4、9.0、9.7 和 26.10，订阅表使用 InnoDB 和受支持的单列主键。版本与操作的支持结论以[实库兼容性报告](docs/mysql-compatibility.md)为准。

## 代码入口

| 修改内容 | 文件 |
| --- | --- |
| CLI、启动顺序、信号处理和停机排空 | `src/main.rs` |
| binlog 订阅、表白名单、内存位点和事务处理 | `src/source.rs` |
| webhook 载荷、路由、并发和重试 | `src/sink.rs` 与 `src/sink/tests.rs` |
| YAML 校验、默认值和回调地址解析 | `src/config.rs` |
| 健康检查和投递指标 | `src/metrics.rs` |

配置字段变更时，同步更新相应的示例 YAML 和 README。数据库连接串通过 `database.url_env` 指定的环境变量传入；仓库只提供示例配置。

## 按改动选择验证

Rust 代码改动后，从仓库根目录运行：

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

修改配置后，用示例做离线校验：

```sh
cargo run --locked -- validate --config config-example.yaml --tasks tasks-example.yaml
```

修改复制逻辑、事务边界或字段映射时，在 Linux/amd64 Docker 主机上**先用当前源码构建镜像**，再跑实库矩阵。以下命令覆盖 26.10.0；省略 `--versions` 参数及其值即可覆盖全部原生系列。

```sh
docker build -t pikachu-rs:matrix .
python3 tests/mysql_matrix.py --image pikachu-rs:matrix --versions 26.10.0 --output /tmp/pikachu-matrix.json
```

HTTP 重试和失败后继续投递的端到端用例在 `tests/smoke.py`，所需环境变量见 [README 的验证说明](README.md#验证)。修改打包时，核对静态 musl 二进制可在 `scratch` 镜像中以 UID/GID 10001 运行，并能读取只读挂载的配置。

## 上游问题的处理

发现疑似 `mysql-canal` 缺陷时，先用锁定版本复现。在[上游问题记录](docs/mysql-canal-issues.md)中写明 MySQL 版本及配置、最小 SQL、预期和实际回调、错误日志，以及对重启后投递的影响。按项目约定先记录，修复另行安排。

保留 `CDC-001` 的 InnoDB 保存点回归。提交后应投递已保留的行、跳过保存点回滚的行，并继续投递下一笔事务。订阅退出、超时、部分投递或泄漏回滚行均计为失败。若 binlog 中保留显式 `ROLLBACK TO` 语句，2.2.1 仍会报错退出。
